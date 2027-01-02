(ns kahuna.workload.as-of-test
  "Controls for the as-of checker and client.

  Each violation type has a history that must fail. The histories that look
  wrong and are legal have the same weight: a transaction whose outcome nobody
  knows is the one place where the model is not exact, and a checker that is too
  strict there makes a correct server red."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [kahuna.client :as kc]
            [kahuna.hash :as hash]
            [kahuna.workload.as-of :as as-of]))

(defn hlc [l] {:n 1 :l l :c 0})

(defn txn
  "A transaction that committed at `t`."
  [id t writes]
  [{:type :invoke :f :txn :value {:id id :writes writes}}
   {:type :ok :f :txn :value {:id id :writes writes :t (hlc t) :node "n1"}}])

(defn txn-end
  "A transaction that ended as `type`, which is :info or :fail."
  [id type writes]
  [{:type :invoke :f :txn :value {:id id :writes writes}}
   {:type type :f :txn :value {:id id :writes writes} :error :test}])

(defn read-at
  "A read at `t`. `found` is key → [id commit-time], or nil for an absent key."
  [t found & [more]]
  [{:type :ok :f :read :time 7
    :value (merge {:via :bucket :t (hlc t) :node "n2"
                   :read (update-vals found (fn [v] (when v [(first v) (hlc (second v))])))}
                  more)}])

(defn check* [& ops]
  (checker/check (as-of/checker) {} (vec (apply concat ops)) {}))

(defn violations [& ops]
  (mapv (juxt :type :key :read :expected) (:violations (apply check* ops))))

;; Enough commits and old reads for a verdict, on keys that no test uses.
(def evidence
  (concat (mapcat #(txn (+ 1000 %) (+ 1000 %) {"8/0" (str (+ 1000 %))
                                               "9/0" (str (+ 1000 %))})
                  (range 30))
          (mapcat #(read-at (+ 1000 %) {"8/0" [(str (+ 1000 %)) (+ 1000 %)]})
                  (range 29))))

(def a (txn 1 10 {"0/0" "1" "1/0" "1"}))
(def b (txn 2 20 {"0/0" "2" "1/0" nil}))

(deftest the-exact-state-at-each-timestamp-passes
  (let [r (check* evidence a b
                  (read-at 9  {"0/0" nil "1/0" nil})
                  (read-at 10 {"0/0" ["1" 10] "1/0" ["1" 10]})
                  (read-at 19 {"0/0" ["1" 10] "1/0" ["1" 10]})
                  (read-at 20 {"0/0" ["2" 20] "1/0" nil})
                  (read-at 99 {"0/0" ["2" 20] "1/0" nil "0/1" nil}))]
    (is (true? (:valid? r)) (pr-str (:violations r)))
    (is (= 32 (:commits r) (:commits-over-several-key-spaces r)))))

(deftest every-wrong-answer-is-caught
  (testing "an older value, and a deleted key that is still there"
    (is (= [[:stale "0/0" "1" "2"] [:stale "1/0" "1" nil]]
           (violations a b (read-at 20 {"0/0" ["1" 10] "1/0" ["1" 10]})))))
  (testing "a key that a scan does not show"
    (is (= [[:missing "0/0" nil "1"]]
           (violations a (read-at 10 {"0/0" nil "1/0" ["1" 10]})))))
  (testing "a later value than the timestamp permits"
    (is (= [[:from-the-future "0/0" "2" "1"]]
           (violations a b (read-at 19 {"0/0" ["2" 20]})))))
  (testing "a value of a transaction that did not commit"
    (is (= [[:aborted "0/0" "3" "1"]]
           (violations a (txn-end 3 :fail {"0/0" "3"}) (read-at 30 {"0/0" ["3" 25]})))))
  (testing "a value from nowhere, and a value under a key that its transaction did not write"
    (is (= [[:never-written "0/0" "77" "1"]]
           (violations a (read-at 30 {"0/0" ["77" 25]}))))
    (is (= [[:never-written "0/3" "1" nil]]
           (violations a (read-at 30 {"0/3" ["1" 10]})))))
  (testing "a value that claims another commit timestamp"
    (is (= [[:wrong-timestamp "0/0" "1" "1"]]
           (violations a (read-at 30 {"0/0" ["1" 11]})))))
  (testing "a scan that lists a key two times"
    (is (= [:listed-twice "0/0"]
           ((juxt :type :key)
            (first (:violations (check* a (read-at 10 {"0/0" ["1" 10]} {:twice ["0/0"]})))))))))

(deftest a-violation-counts-even-without-evidence
  (is (false? (:valid? (check* a (read-at 10 {"0/0" nil}))))))

(deftest a-part-of-a-transaction-is-marked-as-torn
  (let [c (txn 3 30 {"0/0" "3" "1/0" "3"})]
    (testing "one key shows transaction 3 and the other does not"
      (let [r (check* a c (read-at 30 {"0/0" ["3" 30] "1/0" ["1" 10]}))]
        (is (= 1 (:torn r)))
        (is (true? (:torn? (first (:violations r)))))))
    (testing "both keys are old: wrong, and not torn"
      (let [r (check* a c (read-at 30 {"0/0" ["1" 10] "1/0" ["1" 10]}))]
        (is (= {:stale 2} (:violation-counts r)))
        (is (= 0 (:torn r)))))))

(deftest a-transaction-with-an-unknown-outcome
  (let [unknown (txn-end 3 :info {"0/0" "3" "1/0" "3"})]
    (testing "nobody saw it: the old state is correct"
      (is (empty? (violations a unknown (read-at 50 {"0/0" ["1" 10] "1/0" ["1" 10]})))))
    (testing "a read that shows it settles it, for its other keys and for other reads"
      (is (empty? (violations a unknown
                              (read-at 50 {"0/0" ["3" 30]})
                              (read-at 29 {"1/0" ["1" 10]})
                              (read-at 30 {"1/0" ["3" 30]}))))
      (is (= [[:stale "1/0" "1" "3"]]
             (violations a unknown
                         (read-at 30 {"1/0" ["1" 10]})
                         (read-at 50 {"0/0" ["3" 30]})))
          "also when the wrong read came first"))
    (testing "its keys must agree on the commit timestamp"
      (is (= #{:wrong-timestamp}
             (set (map first (violations a unknown
                                         (read-at 50 {"0/0" ["3" 30] "1/0" ["3" 31]})))))))
    (testing "an operation that never completed is the same case"
      (is (empty? (violations a (take 1 unknown)
                              (read-at 50 {"0/0" ["3" 30] "1/0" ["3" 30]})))))))

(deftest a-delete-with-an-unknown-outcome
  (let [unknown (txn-end 3 :info {"0/1" "3" "1/0" nil})
        absent  (fn [t] (read-at t {"1/0" nil}))]
    (testing "it may explain an absent key, and that is counted"
      (let [r (check* evidence a unknown (absent 50))]
        (is (true? (:valid? r)))
        (is (= 1 (:undecided r)))))
    (testing "it is never required: the server stages no delete for an absent key"
      (is (empty? (violations a unknown
                              (read-at 50 {"0/1" ["3" 30] "1/0" ["1" 10]})))))
    (testing "once its timestamp is known, it explains nothing below that"
      (is (= [[:missing "1/0" nil "1"]]
             (violations a unknown (read-at 50 {"0/1" ["3" 30]}) (absent 29)))))
    (testing "nor a key that was set again after it"
      (is (= [[:missing "1/0" nil "4"]]
             (violations a unknown (txn 4 40 {"1/0" "4"})
                         (read-at 50 {"0/1" ["3" 30]}) (absent 50)))))))

(deftest a-run-that-proved-nothing-is-not-a-pass
  (testing "every read was at the current state"
    (let [r (check* (mapcat #(txn % (* 10 %) {"0/0" (str %) "1/0" (str %)}) (range 1 40))
                    (mapcat (fn [_] (read-at 390 {"0/0" ["39" 390]})) (range 60)))]
      (is (= :unknown (:valid? r)))
      (is (= 0 (:keys-below-head r)))))
  (testing "no transaction wrote in two key spaces"
    (let [r (check* (mapcat #(txn % (* 10 %) {"0/0" (str %) "0/1" (str %)}) (range 1 40))
                    (mapcat #(read-at (* 10 %) {"0/0" [(str %) (* 10 %)]}) (range 1 39)))]
      (is (= :unknown (:valid? r)))
      (is (= 38 (:keys-below-head r)))))
  (testing "nothing happened"
    (is (= :unknown (:valid? (check*))))))

;; ---------------------------------------------------------------------------
;; Timestamps and keys
;; ---------------------------------------------------------------------------

(deftest timestamps-come-from-commits
  (let [commits [{:t (hlc 1) :at 1e9} {:t (hlc 2) :at 2e9} {:t (hlc 3) :at 3e9}]]
    (is (= (hlc 3) (as-of/timestamp-at commits 3e9 0)))
    (is (= (hlc 2) (as-of/timestamp-at commits 3.5e9 1)))
    (is (= (hlc 1) (as-of/timestamp-at commits 3e9 60)) "the oldest one when none is that old")
    (is (nil? (as-of/timestamp-at [] 3e9 0))))
  (let [t {:n 2 :l 50 :c 7}]
    (is (neg? (kc/hlc-compare (as-of/just-before t) t)))
    (is (pos? (kc/hlc-compare (as-of/just-before t) {:n 9 :l 48 :c 9})))))

(deftest the-key-spaces-are-on-different-partitions
  ;; With two of them on one partition, fewer transactions need two partitions.
  (is (= 4 (count (set (map #(hash/hash-partition {:hash-algorithm        hash/algorithm
                                                   :hash-pool-size        8
                                                   :hash-partition-offset 1}
                                                  %)
                            as-of/key-spaces))))))

(deftest writes-fit-what-the-checker-needs
  (dotimes [id 200]
    (let [ws (#'as-of/random-writes id 5)]
      (is (<= 2 (count ws) 3))
      (is (some #{(str id)} (vals ws)) "a read must be able to settle the outcome")
      (is (every? #(or (nil? %) (= (str id) %)) (vals ws))))))

;; ---------------------------------------------------------------------------
;; Client
;; ---------------------------------------------------------------------------

(defn- invoke
  "Runs one op against a fake server. `answer` is path → response, or a function
  of the request body. Returns [completion paths-called commits]."
  [answer op]
  (let [calls   (atom [])
        commits (atom [{:t (hlc 10) :at 0}])
        c       (as-of/map->AsOfClient {:node "n1" :key-count 2 :page-size 2
                                        :read-timeout 100 :txn-timeout 100
                                        :commits commits})]
    (with-redefs [kc/post! (fn [_ path body & _]
                             (swap! calls conj path)
                             (let [r (get answer path {:type 0})]
                               (if (fn? r) (r body) r)))]
      (let [r (client/invoke! c {} (assoc op :type :invoke))]
        [r @calls @commits]))))

(def start "/v1/kv/start-tx-session")
(def put "/v1/kv/try-set")
(def delete "/v1/kv/try-delete")
(def commit "/v1/kv/commit-tx-session")
(def rollback "/v1/kv/rollback-tx-session")

(def a-txn {:f :txn :value {:id 5 :writes {"0/0" "5" "1/0" nil}}})
(def committed {:type 8 :commitTimestamp (hlc 42)})

(deftest a-commit-keeps-its-timestamp-and-only-the-staged-writes
  (let [[r _ commits] (invoke {start {:type 0 :transactionId (hlc 1)}
                               delete {:type 4} commit committed} a-txn)]
    (is (= :ok (:type r)))
    (is (= {:id 5 :writes {"0/0" "5" "1/0" nil} :t (hlc 42) :node "n1"} (:value r)))
    (is (= (hlc 42) (:t (last commits))) "later reads can use it"))
  (testing "a delete that found no key is not a write"
    (let [[r] (invoke {start {:type 0} delete {:type 103} commit committed} a-txn)]
      (is (= {"0/0" "5"} (:writes (:value r)))))))

(deftest a-transaction-that-never-asked-to-commit-has-failed
  (doseq [[why answer] {"refused write"  {put {:type 101}}
                        "refused start"  {start {:type 101}}
                        "no answer"      {put (fn [_] (throw (java.net.SocketTimeoutException.)))}
                        "no JSON answer" {put {:type nil}}}]
    (let [[r calls] (invoke answer a-txn)]
      (is (= :fail (:type r)) why)
      (is (not (some #{commit} calls)) why)))
  (testing "and its locks are released"
    (let [[_ calls] (invoke {put {:type 101}} a-txn)]
      (is (= rollback (last calls))))))

(deftest a-commit-without-a-clear-answer-is-indeterminate
  (doseq [[why answer] {"no answer"    (fn [_] (throw (java.net.SocketTimeoutException.)))
                        "must retry"   {:type 101}
                        "no timestamp" {:type 8 :commitTimestamp kc/hlc-zero}}]
    (let [[r] (invoke {delete {:type 4} commit answer} a-txn)]
      (is (= :info (:type r)) why)
      (is (= 5 (:id (:value r))) why)))
  (testing "an abort is a decision"
    (is (= :fail (:type (first (invoke {delete {:type 4} commit {:type 102}} a-txn)))))))

(defn- item [k v & [type]]
  {:key (str "jepsen/as-of/" k) :value (when v (kc/->b64 v)) :lastModified (hlc 9) :type (or type 3)})

(defn- read-op [m] {:f :read :value (merge {:age 0 :before? false} m)})

(deftest a-scan-answers-for-every-key-of-its-key-space
  (testing "a key that is not in the answer is absent"
    (let [[r] (invoke {"/v1/kv/get-by-bucket" {:type 3 :items [(item "2/1" "4")]}}
                      (read-op {:via :bucket :group 2}))]
      (is (= :ok (:type r)))
      (is (= (hlc 10) (:t (:value r))))
      (is (= {"2/0" nil "2/1" ["4" (hlc 9)]} (:read (:value r))))))
  (testing "the pages of one scan are one answer"
    (let [page (fn [{:keys [cursor]}]
                 (if cursor
                   {:type 3 :items [(item "2/1" "4")] :hasMore false}
                   {:type 3 :items [(item "2/0" "3")] :hasMore true :nextCursor "x"}))
          [r calls] (invoke {"/v1/kv/get-by-range" page} (read-op {:via :scan :group 2}))]
      (is (= 2 (count calls)))
      (is (= {"2/0" ["3" (hlc 9)] "2/1" ["4" (hlc 9)]} (:read (:value r))))
      (is (nil? (:twice (:value r))))))
  (testing "a key on two pages is reported"
    (let [page (fn [{:keys [cursor]}]
                 {:type 3 :items [(item "2/0" "3")] :hasMore (nil? cursor) :nextCursor "x"})
          [r]  (invoke {"/v1/kv/get-by-range" page} (read-op {:via :scan :group 2}))]
      (is (= ["2/0"] (:twice (:value r))))))
  (testing "a refused page fails the scan: its keys are not absent"
    (let [page (fn [{:keys [cursor]}]
                 (if cursor
                   {:type 101}
                   {:type 3 :items [(item "2/0" "3")] :hasMore true :nextCursor "x"}))
          [r]  (invoke {"/v1/kv/get-by-range" page} (read-op {:via :scan :group 2}))]
      (is (= :fail (:type r)))
      (is (nil? (:read (:value r)))))))

(deftest a-batch-counts-for-the-keys-that-were-answered
  (let [[r] (invoke {"/v1/kv/try-get-many"
                     {:type 3 :items [(item "1/0" nil 103) (item "0/0" "3") (item "2/0" nil 101)]}}
                    (read-op {:via :many :keys ["0/0" "1/0" "2/0"]}))]
    (is (= :ok (:type r)))
    (is (= {"0/0" ["3" (hlc 9)] "1/0" nil} (:read (:value r)))
        "2/0 was refused: it is neither absent nor present"))
  (testing "a batch with no answer at all is a failure"
    (is (= :fail (:type (first (invoke {"/v1/kv/try-get-many"
                                        {:type 3 :items [(item "0/0" nil 101)]}}
                                       (read-op {:via :many :keys ["0/0"]}))))))))

(deftest a-point-read
  (let [get* (fn [answer] (first (invoke {"/v1/kv/try-get" answer}
                                         (read-op {:via :get :keys ["0/1"]}))))]
    (is (= {"0/1" ["3" (hlc 9)]}
           (:read (:value (get* {:type 3 :value (kc/->b64 "3") :lastModified (hlc 9)})))))
    (is (= {"0/1" nil} (:read (:value (get* {:type 103})))))
    (is (= [:read :snapshot-too-old] (:error (get* {:type 116}))))))
