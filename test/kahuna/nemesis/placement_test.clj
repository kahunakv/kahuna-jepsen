(ns kahuna.nemesis.placement-test
  "Controls for what the placement nemesis actually emits.

  The generator is the whole fault: whatever it does not emit is not tested,
  however healthy the run looks afterwards. `--placement-nodes-out 0` exists so
  a profile can keep the replication-factor overrides — which still drive add,
  seed, promote and retire — while dropping the decommission, and the thing to
  guard is that 'drop the decommission' does not quietly become 'drop the
  fault'."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.generator :as gen]
            [jepsen.generator.context :as context]
            [jepsen.nemesis :as n]
            [kahuna.db :as kdb]
            [kahuna.hash :as hash]
            [kahuna.nemesis.placement :as placement]))

(def ^:private gen #'placement/fault-generator)

(defn- ops
  "The first n op names the generator would emit."
  [nodes-out n]
  (mapv :f (take n (gen nodes-out))))

(deftest zero-nodes-out-drops-the-roster-churn
  (let [fs (set (ops 0 40))]
    (testing "no node ever leaves the roster"
      (is (not (contains? fs :decommission)))
      (is (not (contains? fs :recommission))))

    (testing "the overrides still run, so the fault is not a no-op"
      ;; This is the half that matters. A profile that drops the drain and
      ;; emits nothing at all would pass its vacuity gate on a technicality
      ;; and prove nothing about replica movement.
      (is (contains? fs :set-rf))
      (is (contains? fs :clear-rf)))))

(deftest zero-nodes-out-alternates-raise-and-clear
  (testing "an override is always cleared before the next is raised"
    ;; Two :set-rf in a row would leave the second with nothing to do: the
    ;; nemesis holds one override per partition.
    (is (= [:set-rf :clear-rf :set-rf :clear-rf :set-rf :clear-rf]
           (ops 0 6)))))

(deftest one-node-out-is-the-leave-rejoin-cycle
  (testing "unchanged from before the zero case existed"
    (is (= [:decommission :set-rf :clear-rf :recommission]
           (ops 1 4)))))

(deftest three-nodes-out-walks-the-roster-down-and-back
  (testing "three leaves before anything rejoins — the scale-down scenario"
    (let [fs (ops 3 12)]
      (is (= [:decommission :set-rf :clear-rf
              :decommission :set-rf :clear-rf
              :decommission :set-rf :clear-rf
              :recommission :recommission :recommission]
             fs))
      (testing "every node that left comes back in the same pass"
        (is (= (count (filter #{:decommission} fs))
               (count (filter #{:recommission} fs))))))))

(deftest negative-nodes-out-is-treated-as-zero
  (testing "a nonsense value degrades to overrides-only, not to a crash"
    ;; The CLI validates this, but the generator is called from tests and from
    ;; a test map that may have been merged from several sources.
    (is (= [:set-rf :clear-rf] (ops -2 2)))))

;; ---------------------------------------------------------------------------
;; Where a decommission is aimed, and when the first one may fire
;; ---------------------------------------------------------------------------

(def ^:private test-map {:nodes ["n1" "n2" "n3" "n4" "n5" "n6"]})

(defn- replicas
  "A placement view with the given endpoints as voters (plus optional
  learners) of one partition, other partitions elsewhere."
  [pid voters & [learners]]
  {:partitions {pid {:replicas (concat (map (fn [n] {:endpoint (str n ":8082") :role :voter}) voters)
                                       (map (fn [n] {:endpoint (str n ":8082") :role :learner}) learners))}
                9   {:replicas [{:endpoint "n6:8082" :role :voter}]}}})

(deftest decommission-prefers-a-voter-of-the-written-partition
  (let [placement (replicas 3 ["n1" "n2" "n3"])]
    (testing "every draw is one of the partition's voters"
      (dotimes [_ 50]
        (let [t (placement/decommission-target test-map placement #{3} #{})]
          (is (contains? #{"n1" "n2" "n3"} (:node t)))
          (is (= 3 (:partition t)))
          (is (= :written-partition-host (:reason t))))))))

(deftest decommission-skips-nodes-already-out-and-learners
  (let [placement (replicas 3 ["n1" "n2"] ["n5"])]
    (dotimes [_ 50]
      (let [t (placement/decommission-target test-map placement #{3} #{"n1"})]
        (testing "n1 is out, n5 is only a learner: n2 is the one voter left"
          (is (= "n2" (:node t)))
          (is (= :written-partition-host (:reason t))))))))

(deftest decommission-falls-back-to-any-node-with-a-reason
  (testing "no written partition known: random, and says so"
    (dotimes [_ 20]
      (let [t (placement/decommission-target test-map (replicas 3 ["n1"]) nil #{"n1"})]
        (is (contains? #{"n2" "n3" "n4" "n5" "n6"} (:node t)))
        (is (= :written-partition-unknown (:reason t)))
        (is (nil? (:partition t))))))

  (testing "written partition known but every voter is out: random, and says so"
    (dotimes [_ 20]
      (let [t (placement/decommission-target test-map (replicas 3 ["n1" "n2"]) #{3} #{"n1" "n2"})]
        (is (contains? #{"n3" "n4" "n5" "n6"} (:node t)))
        (is (= :no-eligible-host (:reason t))))))

  (testing "no placement view at all behaves like no written partition"
    (let [t (placement/decommission-target test-map nil #{3} #{})]
      (is (some? (:node t)))
      (is (= :no-eligible-host (:reason t)))))

  (testing "nothing eligible at all: nil, not an exception"
    (is (nil? (placement/decommission-target test-map (replicas 3 ["n1"]) #{3}
                                             (set (:nodes test-map)))))))

(deftest decommission-covers-every-written-partition
  (testing "a key-range space spread over two partitions draws from both"
    (let [placement {:partitions {2 {:replicas [{:endpoint "n1:8082" :role :voter}]}
                                  5 {:replicas [{:endpoint "n4:8082" :role :voter}]}}}
          drawn     (set (repeatedly 100 #(:node (placement/decommission-target
                                                   test-map placement #{2 5} #{}))))]
      (is (= #{"n1" "n4"} drawn)))))

(deftest written-partitions-covers-every-key-space
  (let [rule {:hash-algorithm hash/algorithm :hash-pool-size 8 :hash-partition-offset 1}]
    (with-redefs [kdb/routing (fn [_ _] rule)]
      (is (= {:partitions (set (map #(hash/hash-partition rule %) ["a/0" "a/1"])) :via :hash}
             (placement/written-partitions (assoc test-map :key-spaces ["a/0" "a/1"]))))
      (is (nil? (placement/written-partitions test-map)) "a lock workload writes no keys"))
    (testing "a range-routed space gives its descriptors"
      (with-redefs [kdb/routing (fn [_ space]
                                  (assoc rule :key-spaces
                                         [{:key-space space
                                           :ranges [{:partition-id 4} {:partition-id 9}]}]))]
        (is (= {:partitions #{4 9} :via :ranges}
               (placement/written-partitions (assoc test-map :key-spaces ["a"]))))))))

(defn- first-op-time
  "The :time, in seconds, of the first op a generator schedules at ctx time 0."
  [g]
  (let [test (assoc test-map :concurrency 2)
        ctx  (context/context test)
        [op] (gen/op g test ctx)]
    (/ (:time op) 1e9)))

(deftest warmup-delays-the-first-op-without-blocking
  (testing "the first fault is scheduled at the warm-up, not at zero"
    (is (= 30.0 (first-op-time (placement/not-before 30 (gen 3))))))

  (testing "zero is exactly the old behaviour"
    (is (= 0.0 (first-op-time (placement/not-before 0 (gen 3))))))

  (testing "an op already later than the warm-up keeps its own time"
    (let [test (assoc test-map :concurrency 2)
          ctx  (assoc (context/context test) :time (long 90e9))
          [op] (gen/op (placement/not-before 30 (gen 3)) test ctx)]
      (is (= 90.0 (/ (:time op) 1e9)))))

  (testing "the delayed op is still the decommission — nothing is dropped"
    (let [test (assoc test-map :concurrency 2)
          ctx  (context/context test)
          [op] (gen/op (placement/not-before 30 (gen 3)) test ctx)]
      (is (= :decommission (:f op))))))

;; ---------------------------------------------------------------------------
;; The settle window: the sampler keeps looking after the final heal
;; ---------------------------------------------------------------------------
;;
;; The checker's stalled-move property reads only the samples taken after the
;; `:placement-settle` marker, and it needs those samples to span at least the
;; bound. Both of those are this package's job, so what is pinned here is the
;; shape of its final generator and the arithmetic that sizes the window.

(def ^:private settle-opts
  "RF 3, sampling every 3 s, a 1 s placement pass and a two-pass bound: a 2 s
  bound and a 14 s window."
  {:replication-factor 3
   :placement-sample-interval 3
   :placement-pass-interval 1000
   :stalled-move-passes 2})

(deftest the-settle-window-is-the-bound-plus-four-sample-intervals
  (is (= 14.0 (placement/settle-window settle-opts)))
  (testing "at the defaults it is ten 5 s passes plus four 3 s samples"
    (is (= 62.0 (placement/settle-window {})))))

(deftest the-final-generator-opens-with-the-settle-marker
  ;; The marker must be the first thing emitted once the fault packages have
  ;; healed, or the first settled samples would be read as pre-heal and the
  ;; window would come up short of the bound.
  (let [test (assoc test-map :concurrency 2)
        ctx  (context/context test)
        [op] (gen/op (:final-generator (placement/sampler-package settle-opts))
                     test ctx)]
    (is (= :placement-settle (:f op)))
    (is (= :info (:type op)))))

(deftest the-settle-marker-records-the-bound-and-window-in-force
  ;; A history explains its own verdict: the bound the checker will apply and
  ;; the window the sampler promised are both on the marker's completion.
  (let [s  (placement/sampler settle-opts)
        op (n/invoke! s test-map {:type :info :f :placement-settle})]
    (is (= {:bound-secs 2.0 :window-secs 14.0} (:value op)))))

(deftest sampling-is-off-at-full-replication-settle-window-included
  ;; RF 0 has no replica sets to watch, so the package must stay the no-op it
  ;; always was -- a settle window on a legacy job would add a minute to every
  ;; run in the matrix for nothing.
  (let [pkg (placement/sampler-package {:replication-factor 0})]
    (is (nil? (:generator pkg)))
    (is (nil? (:final-generator pkg)))
    (is (nil? (:nemesis pkg)))))

;; ---------------------------------------------------------------------------
;; Settling a leave that answered Timeout
;; ---------------------------------------------------------------------------
;;
;; The HTTP answer `Timeout` means the removal may still commit, and in this
;; suite it often does. The nemesis re-reads the roster later and decides what
;; the node now is; `settle-outcome` is that decision, isolated from the HTTP
;; and SSH it is fed by. The two real cases it must tell apart are the
;; 2026-10-30 nightly (n6: dropped by the roster, hosting nothing -- the leave
;; finished late) and the 2026-10-27 nightly (n3: dropped by the roster while
;; still leading six ranges -- evicted, Kommander a2233ad0).

(def ^:private roster-with-n3
  {:version 19 :members #{"n1:8082" "n2:8082" "n3:8082" "n4:8082"}})

(def ^:private roster-without-n3
  {:version 24 :members #{"n1:8082" "n2:8082" "n4:8082"}})

(defn- table
  "n3's own placement table, hosting `hosted` partitions."
  [hosted]
  {:endpoint "n3:8082"
   :hosted-count hosted
   :partitions (into {} (for [pid (range 1 (inc (max hosted 1)))]
                          [pid {:hosted-locally (< (dec pid) hosted) :replicas []}]))})

(deftest a-timed-out-leave-that-committed-late-is-settled-as-left
  (is (= :left-late (placement/settle-outcome "n3" 18 roster-without-n3
                                              {:role "NotMember"} (table 0)))))

(deftest a-node-dropped-while-still-hosting-is-stranded-not-left
  ;; Stopping it would hand its ranges a new leader and hide the defect.
  (is (= :stranded (placement/settle-outcome "n3" 18 roster-without-n3
                                             {:role "NotMember"} (table 6))))
  (testing "the per-partition flag alone is enough"
    (is (= :stranded (placement/settle-outcome
                       "n3" 18 roster-without-n3 {:role "NotMember"}
                       {:hosted-count 0
                        :partitions {8 {:hosted-locally true :replicas []}}})))))

(deftest a-leave-still-in-the-roster-stays-pending-unless-rolled-back
  (is (= :pending (placement/settle-outcome "n3" 18 roster-with-n3 {:role "Leaving"} (table 6))))
  (testing "the node's own role unreadable: still pending"
    (is (= :pending (placement/settle-outcome "n3" 18 roster-with-n3 nil (table 6)))))
  (testing "a Voter in a roster newer than the answer's: nothing is in flight"
    (is (= :rolled-back (placement/settle-outcome "n3" 18 roster-with-n3 {:role "Voter"} (table 6))))))

(deftest a-voter-at-the-answers-own-roster-version-proves-nothing
  ;; 2026-10-30, n1: the Timeout answer carried version 6, and the Leaving
  ;; commit landed 40 s later. For those 40 s every roster named n1 a Voter at
  ;; version 6. Calling that rolled back would forget the node, and its late
  ;; removal would then leave it running outside the roster, frozen table and
  ;; all -- the exact shape this settlement exists to close.
  (let [same-version (assoc roster-with-n3 :version 18)]
    (is (= :pending (placement/settle-outcome "n3" 18 same-version {:role "Voter"} (table 6)))))
  (testing "no version on the answer: never concluded rolled back"
    (is (= :pending (placement/settle-outcome "n3" nil roster-with-n3 {:role "Voter"} (table 6))))))

(deftest a-leave-nobody-can-judge-is-unknown
  (testing "no member answered for the roster"
    (is (= :unknown (placement/settle-outcome "n3" 18 nil {:role "NotMember"} (table 0)))))
  (testing "out of the roster, but the node's own table is unreadable"
    ;; A wrong :left-late is a kill wearing a leave's name, so this waits.
    (is (= :unknown (placement/settle-outcome "n3" 18 roster-without-n3 nil nil)))))

;; ---------------------------------------------------------------------------
;; A rejoin needs a quorum, and it blocks the thread that can restore one
;; ---------------------------------------------------------------------------

(deftest a-quorum-is-a-strict-majority-of-the-roster
  (is (placement/quorum-up? ["n1" "n2" "n3" "n4" "n5"] ["n1" "n2" "n3"]))
  (is (not (placement/quorum-up? ["n1" "n2" "n3" "n4" "n5"] ["n1" "n2"])))
  (testing "half of an even roster is not enough"
    (is (not (placement/quorum-up? ["n1" "n2" "n3" "n4"] ["n1" "n2"]))))
  (testing "nobody answered for the roster"
    (is (not (placement/quorum-up? nil [])))))

(defn- rejoin-ops
  "Runs `steps` against the nemesis on a six-node cluster that n6 leaves at the
  first :decommission. A step is an op's :f, or a function to call between ops.
  `down` is an atom with the nodes `kill` holds down.
  Returns `{:values [op-value …] :joins n}`, where `:joins` counts the calls
  that would have blocked the nemesis thread."
  [down steps]
  (let [test    {:nodes ["n1" "n2" "n3" "n4" "n5" "n6"] :replication-factor 3}
        members (atom (set (map kdb/endpoint (:nodes test))))
        joins   (atom 0)
        nem     (placement/nemesis {})]
    (with-redefs [kdb/up?         (fn [node] (not (@down node)))
                  kdb/membership  (fn [node] (when-not (@down node)
                                               {:version 1 :role "Voter" :members @members}))
                  kdb/placement   (constantly {:partitions {}})
                  placement/written-partitions  (constantly nil)
                  placement/decommission-target (constantly {:node "n6" :reason :test})
                  placement/act!  (fn [_ node f]
                                    (condp = f
                                      kdb/decommission! (do (swap! members disj (kdb/endpoint node))
                                                            {:left true :outcome "Committed"})
                                      kdb/join!         (do (swap! joins inc)
                                                            (swap! members conj (kdb/endpoint node))
                                                            :joined)))]
      {:values (mapv (fn [step]
                       (if (fn? step)
                         (step)
                         (:value (n/invoke! nem test {:type :info :f step}))))
                     steps)
       :joins  @joins})))

(deftest a-rejoin-waits-for-the-next-turn-while-kill-holds-the-quorum-down
  ;; 2026-12-31, 12:04:08: n1, n2 and n3 were down, n5 was told to rejoin, and
  ;; the :start :all for the three ran only after the rejoin gave up at 12:05:39.
  (let [down (atom #{})
        {[_ _ skipped _ joined after] :values joins :joins}
        (rejoin-ops down [:decommission
                          #(reset! down #{"n1" "n2" "n3"})
                          :recommission
                          #(reset! down #{})
                          :recommission
                          :recommission])]
    (is (= {:node "n6" :skipped :no-quorum :out ["n6"]
            :members ["n1" "n2" "n3" "n4" "n5"] :up ["n4" "n5"]}
           (select-keys skipped [:node :skipped :out :members :up])))
    (is (= {:node "n6" :join :joined} (select-keys joined [:node :join])))
    (is (= :nobody-out (:skipped after)))
    (is (= 1 joins) "only the second attempt reached join!")))

(deftest a-rejoin-goes-ahead-with-a-minority-down
  (let [{[_ joined] :values} (rejoin-ops (atom #{"n1" "n2"})
                                         [:decommission :recommission])]
    (is (= :joined (:join joined)) "three of the five members answer")))

(deftest a-rejoin-is-skipped-when-no-member-answers
  (let [down (atom #{})
        {[_ _ skipped] :values joins :joins}
        (rejoin-ops down [:decommission
                          #(reset! down #{"n1" "n2" "n3" "n4" "n5"})
                          :recommission])]
    (is (= :no-quorum (:skipped skipped)))
    (is (= 0 joins))))
