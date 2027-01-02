(ns kahuna.workload.as-of
  "As-of workload: transactions over several partitions, and reads of many keys
  at a past timestamp through every node.

  A read at timestamp T shows each transaction that committed at or before T,
  complete, and nothing of any other transaction. The answer is the same on
  every node, at any later time.

  `snapshot` checks that one key keeps one answer while a hold protects it. This
  workload checks what that one cannot see: a scan that misses a key or keeps a
  deleted one, a transaction that is visible on one key and not on another, and
  a replica that answers from an incomplete copy after a move. With
  `--follower-reads` a follower gives most of these answers.

  Two operations:

    :txn   set or delete keys of one or more key spaces in one transaction
    :read  read keys at one past timestamp, by one of four server paths:
           :get     one key
           :many    a batch over every key space, which the server splits by
                    partition, so several nodes can answer parts of it
           :bucket  every key of one key space
           :scan    the same, in pages, each page a request of its own

  ## The model is exact

  The commit answer carries the commit timestamp, and each value carries the id
  of the transaction that wrote it. So the one correct answer for a key at T is
  known: the write with the highest commit timestamp at or below T. No snapshot
  hold is needed, because the server keeps every revision by default. Leave
  `--revision-retention` unset.

  ## What is not a violation

  * **A transaction with an unknown outcome.** When the commit request gets no
    clear answer, the transaction can be committed or not. The first read that
    returns one of its values settles it, because a value comes with its commit
    timestamp. From then on its other keys must show it too.
  * **An absent key that an unsettled transaction may have deleted.** Absence
    carries no timestamp. These are counted as `:undecided`.
  * **A delete that found no key.** The server stages nothing for it, so the
    client takes it out of the transaction's writes. A delete in a transaction
    with an unknown outcome is therefore never required, only permitted.
  * **A refused read.** A replica that a snapshot seeded does not have the older
    history, and refuses a timestamp that needs it. A refusal is not an answer.

  A transaction that failed before its commit request was sent cannot commit, so
  it is :fail, and its values must never appear."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]]
            [jepsen.checker.timeline :as timeline]
            [kahuna.client :as kc]
            [kahuna.workload.append :as append]
            [kahuna.workload.snapshot :as snapshot]
            [slingshot.slingshot :refer [try+ throw+]]))

(def groups
  "One Kahuna key space each. A key space is the unit of hash routing, so a
  group lives on one partition. At 8 partitions these four land on four
  different ones; a test holds that."
  [0 1 2 3])

;; The name has a slash in it, and a scan gives it without a trailing slash. Keep
;; both: a server that takes such a prefix for a key looks at another partition.
(defn key-space [group] (str "jepsen/as-of/" group))

(def key-spaces (mapv key-space groups))

;; A key is named "group/index" in the history.

(defn- kv-key [k] (str "jepsen/as-of/" k))

(defn- short-key [kk] (str/replace-first kk "jepsen/as-of/" ""))

(defn- group-of [k] (first (str/split k #"/" 2)))

(defn- group-keys [group key-count]
  (mapv #(str group "/" %) (range key-count)))

;; ---------------------------------------------------------------------------
;; Timestamps to read at
;; ---------------------------------------------------------------------------

(defn timestamp-at
  "The newest commit that this test learned of at least `age` seconds before
  `now`, or the oldest one when none is that old. `commits` is a vector of
  {:t hlc :at nanos} in the order the client learned of them.

  Every timestamp comes from the cluster. The server refuses one that its own
  clock did not reach yet, so the harness must not make them from its clock."
  [commits now age]
  (let [limit (- now (* age 1e9))]
    (:t (or (last (take-while #(<= (:at %) limit) commits))
            (first commits)))))

(defn just-before
  "A timestamp below `t` and above every commit of an earlier millisecond. Read
  there, the transaction that committed at `t` must be completely absent."
  [t]
  {:n 0 :l (dec (:l t)) :c 0})

;; ---------------------------------------------------------------------------
;; Client
;; ---------------------------------------------------------------------------

(defn- stage!
  "Opens a session and stages `writes`. Returns {:tx start-response :writes m},
  where m has only what the server staged. Throws :kahuna/abort on any refusal.

  The keys go in sorted order, so two transactions cannot wait for each other."
  [node coordinator writes http]
  (let [start (kc/post! node "/v1/kv/start-tx-session"
                        {:coordinatorKey     coordinator
                         :timeout            (:timeout http)
                         :lockingType        append/pessimistic
                         :asyncRelease       false
                         :autoCommit         false
                         :readValidation     append/track-and-validate
                         :decisionDurability append/durable
                         :priority           append/priority-normal
                         :readTimestamp      kc/hlc-zero}
                        http)
        type  (kc/kv-response-type (:type start))
        tx-id (:transactionId start)]
    (when-not (= :set type)
      (throw+ {:kahuna/abort type :stage :start}))
    (try+
      {:tx     start
       :writes (reduce
                 (fn [staged [k v]]
                   (let [target (merge {:transactionId  tx-id
                                        :key            (kv-key k)
                                        :durability     kc/persistent
                                        :coordinatorKey coordinator}
                                       (append/op-id))
                         r      (if v
                                  (kc/post! node "/v1/kv/try-set"
                                            (assoc target
                                                   :value           (kc/->b64 v)
                                                   :compareRevision 0
                                                   :expiresMs       0
                                                   :flags           kc/flag-set)
                                            http)
                                  (kc/post! node "/v1/kv/try-delete" target http))
                         type   (kc/kv-response-type (:type r))]
                     (cond
                       (= type (if v :set :deleted))            (assoc staged k v)
                       (and (nil? v) (= :does-not-exist type))  staged
                       :else (throw+ {:kahuna/abort type :stage :write :key k}))))
                 (sorted-map)
                 (into (sorted-map) writes))}
      (catch Object _
        ;; Releases the locks now. Without this they stay until the session
        ;; times out.
        (append/rollback! node coordinator tx-id {:timeout 2000})
        (throw+)))))

(defn- txn! [node commits http op]
  (let [coordinator (str "jepsen/tx/" (java.util.UUID/randomUUID))
        staged      (try+
                      (stage! node coordinator (:writes (:value op)) http)
                      (catch (and (map? %) (contains? % :kahuna/abort)) e
                        {:error [(:stage e) (:kahuna/abort e)]})
                      (catch java.io.IOException e
                        {:error [:stage (.getSimpleName (class e))]}))]
    (if-let [e (:error staged)]
      (assoc op :type :fail :error e)
      (let [op-box (volatile! (assoc-in op [:value :node] node))]
        (snapshot/with-errors op-box
          (let [r    (kc/post! node "/v1/kv/commit-tx-session"
                               {:coordinatorKey  coordinator
                                :transactionId   (:transactionId (:tx staged))
                                :recordAnchorKey (:recordAnchorKey (:tx staged))}
                               http)
                type (kc/kv-response-type (:type r))
                t    (:commitTimestamp r)]
            (cond
              (and (= :committed type) (not (kc/hlc-zero? t)))
              (do (swap! commits conj {:t t :at (System/nanoTime)})
                  (assoc op :type :ok
                            :value {:id (:id (:value op)) :writes (:writes staged)
                                    :t t :node node}))

              (#{:aborted :rolled-back} type)
              (assoc op :type :fail :error [:commit type])

              :else
              (assoc @op-box :type :info :error [:commit type]))))))))

(defn- found
  "What a read returned for the keys it was responsible for: key → [id commit-
  timestamp], and key → nil for a key that was absent."
  [expected-keys items]
  (into (into (sorted-map) (map #(vector % nil)) expected-keys)
        (map (fn [{:keys [key value last-modified]}]
               [(short-key key) [value last-modified]]))
        items))

(defn- read! [node key-count page-size {:keys [via group keys]} t http]
  (case via
    :get
    (let [k (first keys)
          r (kc/kv-get node (kv-key k) (assoc http :read-timestamp t))]
      (case (:type r)
        :get            {:type :get :read {k [(:value r) (:last-modified r)]}}
        :does-not-exist {:type :get :read {k nil}}
        {:type (:type r)}))

    ;; A batch over several partitions can be answered in part. What was
    ;; answered counts, and a node that is cut off gives exactly that.
    :many
    (let [r        (kc/get-many node (map kv-key keys) t http)
          by-type  (group-by :type (:items r))
          absent   (map (comp short-key :key) (:does-not-exist by-type))
          answered (found absent (:get by-type))]
      (cond
        (not= :get (:type r)) {:type (:type r)}
        (empty? answered)     {:type (:type (first (:items r)))}
        :else                 {:type :get :read answered}))

    (:bucket :scan)
    (let [space (key-space group)
          r     (if (= :bucket via)
                  (kc/get-bucket node space t http)
                  (kc/scan-at node space t page-size http))
          twice (->> (:items r) (map :key) frequencies
                     (keep (fn [[k n]] (when (< 1 n) (short-key k)))))]
      (if (= :get (:type r))
        (cond-> {:type :get
                 :read (found (group-keys group key-count) (:items r))}
          (seq twice) (assoc :twice (vec (sort twice))))
        {:type (:type r)}))))

(defrecord AsOfClient [node key-count page-size read-timeout txn-timeout commits]
  client/Client
  (open! [this test n] (assoc this :node n))

  (setup! [this test])

  (invoke! [this test op]
    (case (:f op)
      :txn
      (txn! node commits {:timeout txn-timeout} op)

      :read
      (let [{:keys [age before?] :as v} (:value op)
            t      (some-> (timestamp-at @commits (System/nanoTime) age)
                           (cond-> before? just-before))
            op-box (volatile! (assoc op :value (assoc v :t t :node node)))]
        (if-not t
          (assoc op :type :fail :error :no-commits)
          (snapshot/with-errors op-box
            (let [r (read! node key-count page-size v t {:timeout read-timeout})]
              (if (= :get (:type r))
                (-> @op-box
                    (assoc :type :ok)
                    (update :value merge (dissoc r :type)))
                ;; A read has no effect, so a refused one is a plain failure.
                (assoc @op-box :type :fail :error [:read (:type r)]))))))))

  (teardown! [this test])

  (close! [this test]))

;; ---------------------------------------------------------------------------
;; The model
;; ---------------------------------------------------------------------------

(defn- hlc-max [a b]
  (if (or (nil? a) (neg? (kc/hlc-compare a b))) b a))

(defn transactions
  "id → {:status :ok|:info|:fail, :writes {key value}, :t hlc}. `:t` is there
  for :ok only. A transaction with no completion is :info."
  [history]
  (reduce (fn [m {:keys [type f value]}]
            (if-not (= :txn f)
              m
              (case type
                :invoke (assoc m (str (:id value)) {:status :info :writes (:writes value)})
                :ok     (assoc m (str (:id value)) {:status :ok :writes (:writes value)
                                                    :t (:t value)})
                :fail   (assoc-in m [(str (:id value)) :status] :fail)
                :info   m)))
          {}
          history))

(defn observations
  "One map per key of every answered read: {:key :t :found :op :below-head?}.

  `:below-head?` says that a later write of the key was acknowledged before this
  answer, so the server had to go back in the history of the key. A read at the
  current state of every key tests much less."
  [history]
  (:seen
    (reduce (fn [{:keys [heads] :as acc} {:keys [type f value] :as op}]
              (cond
                (not= :ok type) acc

                (= :txn f)
                (assoc acc :heads (reduce #(update %1 %2 hlc-max (:t value))
                                          heads
                                          (keys (:writes value))))

                (= :read f)
                (update acc :seen into
                        (map (fn [[k found]]
                               {:key k :t (:t value) :found found :op op
                                :below-head? (boolean
                                               (when-let [h (heads k)]
                                                 (pos? (kc/hlc-compare h (:t value)))))}))
                        (:read value))

                :else acc))
            {:heads {} :seen []}
            history)))

(defn- learned-timestamps
  "id → the commit timestamps that reads reported for a transaction with an
  unknown outcome. More than one means that its keys do not agree."
  [txns seen]
  (reduce (fn [m {:keys [key found]}]
            (let [[id t] found
                  txn    (txns id)]
              (if (and (= :info (:status txn)) (= id (get (:writes txn) key)))
                (update m id (fnil conj #{}) t)
                m)))
          {}
          seen))

(defn- versions
  "key → sorted map of commit timestamp → value (nil for a delete), for every
  write that is known to have committed."
  [txns learned]
  (reduce (fn [m [id {:keys [status writes t]}]]
            (let [t      (if (= :ok status) t (first (learned id)))
                  writes (if (= :ok status) writes (filter val writes))]
              (if (or (= :fail status) (nil? t))
                m
                (reduce (fn [m [k v]]
                          (update m k (fnil assoc (sorted-map-by kc/hlc-compare)) t v))
                        m
                        writes))))
          {}
          txns))

(defn- possible-deletes
  "key → the commit timestamps of deletes that may have happened, nil for a
  timestamp that nobody learned."
  [txns learned]
  (reduce (fn [m [id {:keys [status writes]}]]
            (if (= :info status)
              (reduce (fn [m [k v]]
                        (if v m (update m k (fnil conj []) (first (learned id)))))
                      m
                      writes)
              m))
          {}
          txns))

(defn- judge
  "nil for a correct answer, :undecided, or a violation."
  [txns learned versions deletes {:keys [key t found op]}]
  (let [[at expected] (some-> (versions key) (rsubseq <= t) first)
        [id stamp]    found
        txn           (txns id)
        after?        (fn [a b] (or (nil? b) (pos? (kc/hlc-compare a b))))
        problem
        (cond
          (nil? found)
          (when expected
            (if (some #(or (nil? %) (and (after? % at) (not (after? % t))))
                      (deletes key))
              :undecided
              :missing))

          ;; No such transaction, or one that did not write this key.
          (not= id (get (:writes txn) key ::none)) :never-written
          (= :fail (:status txn))                  :aborted
          (after? stamp t)                         :from-the-future
          (if (= :ok (:status txn))
            (not= stamp (:t txn))
            (< 1 (count (learned id))))            :wrong-timestamp
          (not= id expected)                       :stale)]
    (if (or (nil? problem) (= :undecided problem))
      problem
      {:type     problem
       :key      key
       :t        t
       :read     id
       :expected expected
       ;; Another key of the same read shows the transaction that this one
       ;; lacks: the client saw a part of a transaction.
       :torn?    (boolean (and expected
                               (#{:missing :stale} problem)
                               (some #(= expected (first %))
                                     (vals (:read (:value op))))))
       :via      (:via (:value op))
       :node     (:node (:value op))
       :time     (:time op)})))

(def min-evidence
  "Below this many keys read behind their current version, or this many commits
  over more than one key space, the run proved nothing and the verdict is
  :unknown. The same floor as the other workloads."
  25)

(defn checker
  "Fails if any read at a past timestamp was not the exact state at that
  timestamp. The violation types:

    :stale            an older value, while a later commit at or below T exists
    :missing          no value, while a commit at or below T set one
    :never-written    a value that no transaction wrote to this key
    :aborted          a value of a transaction that did not commit
    :from-the-future  a value with a commit timestamp above T
    :wrong-timestamp  a commit timestamp that is not that of the transaction
    :listed-twice     a scan that returned one key two times"
  []
  (reify checker/Checker
    (check [this test history opts]
      (let [txns     (transactions history)
            seen     (observations history)
            learned  (learned-timestamps txns seen)
            versions (versions txns learned)
            deletes  (possible-deletes txns learned)
            verdicts (map #(judge txns learned versions deletes %) seen)
            reads    (filter #(and (= :read (:f %)) (= :ok (:type %))) history)
            twice    (for [op reads, k (:twice (:value op))]
                       {:type :listed-twice :key k :t (:t (:value op))
                        :via (:via (:value op)) :node (:node (:value op))
                        :time (:time op)})
            bad      (into (filterv map? verdicts) twice)
            status   (frequencies (map :status (vals txns)))
            wide     (->> (vals txns)
                          (filter #(and (= :ok (:status %))
                                        (< 1 (count (distinct (map group-of (keys (:writes %))))))))
                          count)
            deep     (count (filter :below-head? seen))]
        {:valid?            (cond
                              (seq bad)                       false
                              (< (min deep wide) min-evidence) :unknown
                              :else                           true)
         :commits           (:ok status 0)
         :commits-over-several-key-spaces wide
         :unknown-outcomes  (:info status 0)
         :settled-by-a-read (count learned)
         :reads             (count reads)
         :reads-by-path     (into (sorted-map) (frequencies (map (comp :via :value) reads)))
         :keys-read         (count seen)
         :keys-below-head   deep
         :undecided         (count (filter #{:undecided} verdicts))
         :insufficient-data (when (< (min deep wide) min-evidence)
                              (str deep " keys read behind their current version and "
                                   wide " commits over several key spaces; need "
                                   min-evidence " of each to call a run clean"))
         :violation-counts  (into (sorted-map) (frequencies (map :type bad)))
         :torn              (count (filter :torn? bad))
         :violations        (take 10 bad)}))))

;; ---------------------------------------------------------------------------
;; Workload
;; ---------------------------------------------------------------------------

(defn- random-writes
  "The writes of transaction `id`: keys of one to three key spaces. The first is
  always a set, so that a read can settle an unknown outcome; one in five of the
  others is a delete."
  [id key-count]
  (let [spread (rand-nth [1 2 2 3])
        ks     (if (= 1 spread)
                 (take 2 (shuffle (group-keys (rand-nth groups) key-count)))
                 (map #(str % "/" (rand-int key-count))
                      (take spread (shuffle groups))))]
    (into (sorted-map (first ks) (str id))
          (map (fn [k] [k (when (pos? (rand-int 5)) (str id))]))
          (rest ks))))

(defn- random-read
  "A read at a timestamp about `age` seconds old. One in three is just below a
  commit and not at it."
  [key-count age]
  (merge {:age age :before? (zero? (rand-int 3))}
         (case (rand-int 4)
           0 {:via :get :keys [(str (rand-nth groups) "/" (rand-int key-count))]}
           1 {:via  :many
              :keys (vec (mapcat #(take 2 (shuffle (group-keys % key-count))) groups))}
           2 {:via :bucket :group (rand-nth groups)}
           3 {:via :scan :group (rand-nth groups)})))

(defn- random-age
  "Most reads are in the seconds around the oldest state that a follower can
  miss: a wrong rule about what a follower may serve shows there. The others go
  back a minute, for a node that was cut off and for a replica that moved."
  []
  (if (pos? (rand-int 4)) (rand 12) (rand 60)))

(defn- generator
  "The first `writers` threads write and the others read. A node that is cut off
  holds each transaction until it times out. With one pool of threads, those
  would leave no thread to read from that node, and its answers matter most."
  [writers key-count]
  (let [ids (atom 0)]
    (gen/reserve writers
                 (fn [_ _] (let [id (swap! ids inc)]
                             {:type :invoke :f :txn
                              :value {:id id :writes (random-writes id key-count)}}))
                 (fn [_ _] {:type :invoke :f :read
                            :value (random-read key-count (random-age))}))))

(defn- final-generator
  "After the heal, each thread reads every key space at the newest commit, and
  then at timestamps from the last minutes of the run. So every node answers for
  every acknowledged write, also a node that joined again during the run."
  [key-count]
  (gen/each-thread
    [(mapv (fn [g] {:type :invoke :f :read
                    :value {:via :bucket :group g :age 0 :before? false}})
           groups)
     (gen/limit 10 (fn [_ _] {:type :invoke :f :read
                              :value (random-read key-count (rand 240))}))]))

(defn workload
  "Options:
    :key-count        keys in each key space (default 5)
    :nodes            one thread per node writes, and the others read
    :concurrency      at least two threads per node, for the reason above
    :page-size        keys per page of a :scan (default 2)
    :read-timeout-ms  (default 2000)
    :txn-timeout-ms   session and request timeout (default 10000)"
  [opts]
  (let [key-count   (:key-count opts 5)
        writers     (count (:nodes opts))
        concurrency (:concurrency opts)]
    (when (and concurrency (< concurrency (* 2 writers)))
      (throw (IllegalArgumentException.
               (str "the as-of workload needs a --concurrency of at least two per node ("
                    (* 2 writers) "), to read from a node while a transaction waits on it"))))
    {:client          (AsOfClient. nil key-count (:page-size opts 2)
                                   (:read-timeout-ms opts 2000)
                                   (:txn-timeout-ms opts 10000)
                                   (atom []))
     ;; Not :key-space. That is what --key-range routes, and it takes one; a
     ;; follower also answers nothing in a range-routed space.
     :key-spaces      key-spaces
     ;; The server paths that a run with --follower-reads must have shown.
     :follower-read-kinds #{"get" "get_many" "bucket" "range"}
     :checker         (checker/compose {:as-of    (checker)
                                        :timeline (timeline/html)})
     :generator       (generator writers key-count)
     :final-generator (final-generator key-count)}))
