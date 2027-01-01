(ns kahuna.nemesis.follower-reads
  "Samples every node's follower-read counters into the history.

  A follower that declines a read forwards it to the leader, and the client gets
  the same answer with nothing to tell the two apart. A run with
  `--follower-reads` can therefore pass without one read served by a follower.
  The server counts both outcomes, and these samples are what lets
  `kahuna.checker.follower-reads` tell such a run from one that tested something.

  The counters belong to the process, so a killed node starts again at zero.
  That is why they are read on a timer and not only at the end."
  (:require [jepsen [generator :as gen]
                    [nemesis :as n]]
            [kahuna.db :as kdb]))

(defn sampler
  "A nemesis whose only operation reads the counters of every node. An
  unreachable node contributes nil. It waits for nothing else, for the reason
  `kahuna.nemesis.health` gives."
  []
  (reify n/Nemesis
    (setup! [this test] this)

    (invoke! [this test op]
      (assoc op :value
             (into (sorted-map)
                   (map (fn [node] [node (kdb/follower-read-counters node)]))
                   (:nodes test))))

    (teardown! [this test])

    n/Reflection
    (fs [this] #{:follower-read-sample})))

(defn sampler-package
  "A sampling package, shaped for `nc/compose-packages`. Disabled unless the run
  has follower reads on.

  The final sample runs after the heal and after the last client operation, so a
  run that kills nothing gets exact totals. Absent from `:perf`, like the other
  samplers: this is an observation, not a fault."
  [opts]
  (if-not (:follower-reads opts)
    {:generator nil :final-generator nil :nemesis nil :perf #{}}
    {:generator       (->> (repeat {:type :info, :f :follower-read-sample})
                           (gen/stagger 5))
     :final-generator (gen/once {:type :info, :f :follower-read-sample})
     :nemesis         (sampler)
     :perf            #{}}))
