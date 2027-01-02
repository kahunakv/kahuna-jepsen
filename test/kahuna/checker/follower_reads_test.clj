(ns kahuna.checker.follower-reads-test
  "Controls for the follower-read checker. The case that matters most is the
  quiet one: a run in which the leaders answered everything has no wrong answer
  in it, and it must not pass."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [kahuna.checker.follower-reads :as fr]))

(def test-map {:nodes ["n1" "n2"] :follower-reads true})

(defn counters
  ([served] (counters served {}))
  ([served suspended]
   {:served {"get" served} :declined {"not_closed" 3}
    :suspended suspended :closed-lag-ms 3000}))

(defn sample [by-node]
  {:type :info :process :nemesis :f :follower-read-sample :value by-node})

(defn check* [& by-nodes]
  (checker/check (fr/checker) test-map (map sample by-nodes) {}))

(deftest reads-served-by-followers-pass
  (let [r (check* {"n1" (counters 10) "n2" (counters 0)}
                  {"n1" (counters 30) "n2" (counters 12)})]
    (is (true? (:valid? r)))
    (is (= 42 (:served r)) "the last reading, not the sum of the readings")
    (is (= {"n1" 30 "n2" 12} (:served-by-node r)))
    (is (= {"not_closed" 6} (:declined r)))))

(deftest a-run-that-only-the-leaders-answered-is-not-a-pass
  (let [r (check* {"n1" (counters 0) "n2" (counters 24)})]
    (is (= :unknown (:valid? r)))
    (is (= :vacuous (:cause r)))))

(deftest a-server-without-the-counters-is-unmeasured
  (testing "no node reported them, and no sample at all"
    (is (= [:unknown :unmeasured]
           ((juxt :valid? :cause) (check* {"n1" nil "n2" nil}))))
    (is (= [:unknown :unmeasured]
           ((juxt :valid? :cause) (check*))))))

(deftest a-restart-does-not-take-back-what-was-counted
  (testing "20, then a kill, then 15 more from zero"
    (is (= 35 (fr/counter-total [5 20 0 15]))))
  (testing "a tag that the new process has not counted yet is zero, not absent"
    (let [r (check* {"n1" (counters 20)}
                    {"n1" nil}
                    {"n1" {:served {} :declined {} :suspended {} :closed-lag-ms 0}}
                    {"n1" (counters 15)})]
      (is (= 35 (:served r)))
      (is (true? (:valid? r))))))

(deftest a-commit-below-the-closed-timestamp-fails-the-run
  (doseq [reason ["commit_below_closed" "entry_time_went_down"]]
    (let [r (check* {"n1" (counters 100) "n2" (counters 100 {reason 1})})]
      (is (false? (:valid? r)) reason)
      (is (= [{:type (keyword reason) :node "n2" :count 1}] (:violations r)))))
  (testing "even when too few reads were served to prove anything else"
    (is (false? (:valid? (check* {"n1" (counters 0 {"commit_below_closed" 1})}))))))

(deftest another-admission-lag-is-reported-and-not-a-violation
  (let [r (check* {"n1" (counters 100 {"unbounded_commit" 2})})]
    (is (true? (:valid? r)))
    (is (= {"unbounded_commit" 2} (:suspended r)))))

(deftest no-claim-without-the-flag
  (is (= {:valid? true :follower-reads false}
         (checker/check (fr/checker) {:nodes ["n1"]} [] {}))))

(deftest a-workload-can-ask-for-each-kind-of-read
  (let [check (fn [served]
                (checker/check (fr/checker)
                               (assoc test-map :follower-read-kinds #{"get" "bucket"})
                               [(sample {"n1" {:served served :declined {} :suspended {}
                                               :closed-lag-ms 3000}})]
                               {}))]
    (is (true? (:valid? (check {"get" 25 "bucket" 25}))))
    (testing "many reads of one kind say nothing about the other"
      (is (= [:unknown :vacuous ["bucket"]]
             ((juxt :valid? :cause :missing-kinds) (check {"get" 500 "bucket" 24}))))
      (is (= ["bucket"] (:missing-kinds (check {"get" 500})))))))
