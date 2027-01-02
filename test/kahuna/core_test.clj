(ns kahuna.core-test
  "Controls for the CLI's fault parsing.

  `--faults` decides what the nemesis does, and the test's *name* is built from
  the parsed set — store/ is keyed by that string. So a parse that quietly
  produces the wrong set does not just run the wrong test, it files the result
  under the wrong name, which is how this suite has been misled before."
  (:require [clojure.test :refer [deftest is testing]]
            [kahuna.core :as core]))

(deftest parse-faults-handles-the-two-keywords
  (testing "'all' is every fault, not a fault literally named :all"
    (is (= core/all-faults (core/parse-faults "all"))))

  (testing "'none' is the empty set, which is what a control run needs"
    (is (= #{} (core/parse-faults "none"))))

  (testing "'none' is not parsed as a fault named :none"
    ;; The failure this guards is silent: #{:none} passes every `some #{:x}`
    ;; check as false, so the run would behave correctly and be named wrongly.
    (is (not (contains? (core/parse-faults "none") :none)))))

(deftest parse-faults-reads-an-explicit-list
  (is (= #{:partition :kill} (core/parse-faults "partition,kill")))
  (is (= #{:range} (core/parse-faults "range"))))

(deftest every-parsed-fault-is-a-real-fault
  (testing "the words the matrix uses all exist in all-faults"
    ;; Catches a fault renamed in one place and not the other: the nemesis
    ;; package would no-op and the run would still be named for it.
    (doseq [s ["partition" "kill" "pause" "membership" "placement" "range"]]
      (is (contains? core/all-faults (first (core/parse-faults s)))
          (str s " is not in all-faults")))))

(deftest follower-reads-needs-the-admission-lag
  (let [opts {:workload :snapshot :nodes ["n1" "n2" "n3"] :faults #{:partition}
              :tarball "target/kahuna.tar.gz" :time-limit 1}]
    (testing "the server would refuse to start, so the harness says it first"
      (is (thrown-with-msg? IllegalArgumentException #"--commit-admission-lag-ms"
                            (core/kahuna-test (assoc opts :follower-reads true)))))
    (testing "and the run is named for it"
      (is (= "kahuna-snapshot-partition-fr"
             (:name (core/kahuna-test (assoc opts :follower-reads true
                                                  :commit-admission-lag-ms 2000)))))
      (is (= "kahuna-snapshot-partition" (:name (core/kahuna-test opts)))))))

(deftest the-as-of-workload-names-every-key-space-it-writes
  (let [opts {:workload :as-of :nodes ["n1" "n2" "n3"] :faults #{:partition :range}
              :tarball "target/kahuna.tar.gz" :time-limit 1 :concurrency 6
              :key-range true}
        t    (core/kahuna-test opts)]
    (is (= 4 (count (:key-spaces t))))
    (testing "and cannot be range-routed, which takes one key space"
      (is (= "kahuna-as-of-partition" (:name t)))
      (is (nil? (:key-space t))))
    (testing "a workload with one key space names that one"
      (is (= ["jepsen/snapshot"]
             (:key-spaces (core/kahuna-test (assoc opts :workload :snapshot))))))
    (testing "one thread per node would let a waiting transaction block every read"
      (is (thrown-with-msg? IllegalArgumentException #"at least two per node"
                            (core/kahuna-test (assoc opts :concurrency 5)))))))
