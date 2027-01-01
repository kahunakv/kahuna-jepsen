(ns kahuna.db-test
  "Controls for which process starts a node that left the roster.

  The `kill` fault starts every node, also one that another nemesis
  decommissioned and wiped. Until 2027-01-01 it started that node as an
  ordinary member, so the later rejoin found a running process, never applied
  --join-existing, and timed out. Most nightlies ran with a node that could not
  come back, and the job stayed green until the placement gate missed
  its evidence."
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen [control :as c]
                    [db :as db]]
            [kahuna.client :as kc]
            [kahuna.db :as kdb]))

(defn- local-exec
  "Stands in for `jepsen.control/exec`: runs the command, escaped as Jepsen
  escapes it, in a shell on this machine. The state file is read and written by
  real commands, so a quoting or redirection mistake fails here."
  [& args]
  (let [{:keys [exit out err]} (shell/sh "bash" "-c" (str/join " " (map c/escape args)))]
    (when-not (zero? exit)
      (throw (ex-info "command failed" {:args args :exit exit :err err})))
    (str/trim-newline out)))

(defn- with-node
  "Calls `(f starts voter?)` against a stand-in for one node: a temporary
  directory for its files, and no server process. `starts` collects the `join?`
  flag of every process start, and `voter?` is an atom that decides what
  `await-voter!` answers."
  [f]
  (let [tmp    (.toFile (java.nio.file.Files/createTempDirectory
                          "kahuna-db-test" (make-array java.nio.file.attribute.FileAttribute 0)))
        path   #(str (io/file tmp %))
        starts (atom [])
        voter? (atom true)]
    (try
      (with-redefs [c/exec           local-exec
                    kdb/rejoin-file  (path "rejoin-state")
                    kdb/data-dir     (path "storage/data")
                    kdb/wal-dir      (path "storage/wal")
                    kdb/start!       (fn ([_ _] (swap! starts conj false))
                                         ([_ _ join?] (swap! starts conj join?)))
                    kdb/await-up!    (constantly true)
                    kdb/await-voter! (fn [_] @voter?)]
        (f starts voter?))
      (finally
        (run! io/delete-file (reverse (file-seq tmp)))))))

(defn- kill-fault-start
  "What the `kill` fault's :start does to one node."
  []
  (db/start! (kdb/db "unused.tar.gz") {:nodes ["n1"]} "n1"))

(deftest an-ordinary-member-is-started-plainly
  (with-node
    (fn [starts _]
      (let [r (kill-fault-start)]
        (is (= [false] @starts))
        (is (true? (:started r)))
        (is (not (contains? r :rejoin-state)))))))

(deftest the-kill-fault-does-not-start-a-node-that-left-the-roster
  (with-node
    (fn [starts _]
      (kdb/wipe-data! {} "n1")
      (is (= {:started false :rejoin-state :out} (kill-fault-start)))
      (is (= [] @starts) "no process, so the rejoin is free to start one"))))

(deftest a-completed-rejoin-makes-the-node-an-ordinary-member-again
  (with-node
    (fn [starts _]
      (kdb/wipe-data! {} "n1")
      (kill-fault-start)
      (is (= :joined (kdb/join! {} "n1")))
      (is (nil? (kdb/rejoin-state)))
      (kill-fault-start)
      (is (= [true false] @starts)
          "the rejoin starts it with --join-existing, the next kill without"))))

(deftest a-rejoin-that-timed-out-is-restarted-as-a-join
  ;; The node may be a learner, or not admitted at all. A plain start fits
  ;; neither, and leaving it down would make one slow join cost the run a node.
  (with-node
    (fn [starts voter?]
      (reset! voter? false)
      (kdb/wipe-data! {} "n1")
      (is (= :join-timeout (kdb/join! {} "n1")))
      (let [r (kill-fault-start)]
        (is (true? (:started r)))
        (is (= :joining (:rejoin-state r))))
      (is (= [true true] @starts))
      (testing "and the next attempt can still complete it"
        (reset! voter? true)
        (is (= :joined (kdb/join! {} "n1")))
        (is (nil? (kdb/rejoin-state)))))))

(deftest the-state-survives-the-wipe-that-sets-it
  (with-node
    (fn [_ _]
      (kdb/wipe-data! {} "n1")
      (is (.isDirectory (io/file kdb/data-dir)))
      (is (= :out (kdb/rejoin-state))))))

;; ---------------------------------------------------------------------------
;; Follower reads
;; ---------------------------------------------------------------------------

(deftest follower-read-flags-appear-only-when-asked-for
  (let [args  #(set (kdb/start-args (merge {:nodes ["n1" "n2" "n3"]} %) "n1"))
        lag   :--commit-admission-lag-ms
        reads :--follower-reads]
    (is (not-any? (args {}) [lag reads]))
    (is (every? (args {:follower-reads true :commit-admission-lag-ms 2000}) [lag 2000 reads]))
    (testing "the lag alone, which changes the writes and not the reads"
      (is ((args {:commit-admission-lag-ms 2000}) lag))
      (is (not ((args {:commit-admission-lag-ms 2000}) reads))))))

(deftest follower-read-counters-are-read-from-the-dashboard-rows
  ;; The rows are what a three-node Kahuna ad6b32f3 answered on 2027-01-01, with
  ;; the follower-read metrics added to the endpoint's list.
  (let [lag      {:source "kahuna" :metric "kahuna.kv.replica_read.closed_lag_ms"
                  :tags "" :kind "Gauge" :count 1 :last 3186}
        declined {:source "kahuna" :metric "kahuna.kv.replica_read.declined_total"
                  :tags "reason=not_closed" :kind "Counter" :count 1}
        served   {:source "kahuna" :metric "kahuna.kv.replica_read.served_total"
                  :tags "kind=get" :kind "Counter" :count 4}
        other    {:source "kahuna" :metric "kahuna.kv.write.admitted"
                  :tags "class=direct" :kind "Counter" :count 9}
        counters #(with-redefs [kc/dashboard-metrics (constantly %)]
                    (kdb/follower-read-counters "n1"))]
    (is (= {:served {"get" 4} :declined {"not_closed" 1} :suspended {} :closed-lag-ms 3186}
           (counters [lag declined served other])))
    (testing "a node that served nothing was measured"
      (is (= {:served {} :declined {} :suspended {} :closed-lag-ms 3186}
             (counters [lag other]))))
    (testing "a build that does not list the metrics was not"
      (is (nil? (counters [other])))
      (is (nil? (counters nil))))
    (testing "neither was a node that is down"
      (is (nil? (with-redefs [kc/dashboard-metrics
                              (fn [_] (throw (java.net.ConnectException. "refused")))]
                  (kdb/follower-read-counters "n1")))))))
