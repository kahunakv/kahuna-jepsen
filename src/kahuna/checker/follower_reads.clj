(ns kahuna.checker.follower-reads
  "Checks that a run with `--follower-reads` had reads served by followers, and
  that no node saw a commit break the rule those reads depend on.

  This does not check the answers. A follower's answer is a read like any other,
  and the workload's own checker judges it.

  A follower serves a read at T when its *closed timestamp* for the partition is
  at or above T: a promise that no commit at or below it is still to come. The
  server watches that promise and counts each time it is broken, as
  `suspended_total` with one of the reasons in `broken-promises`. Kahuna's
  follower reads guide says those two must stay at zero, because a read served
  before that moment may have missed the commit. No client can see that, so it
  fails the run here."
  (:require [jepsen.checker :as checker]
            [kahuna.db :as kdb]))

(def min-served
  "Below this many reads served by followers, the run proved nothing about them
  and the verdict is :unknown. Same floor as the snapshot workload's
  `min-protected-reads`, and for the same reason."
  25)

(def broken-promises
  "The suspension reasons that mean a follower read may have missed a commit.
  The third reason the server has, `unbounded_commit`, means that some node runs
  with another admission lag. That is a fault of the harness, and it is reported
  without a verdict."
  #{"commit_below_closed" "entry_time_went_down"})

(defn- samples
  "The per-node maps of every completed sample, in history order."
  [history]
  (->> history
       (filter #(and (= :follower-read-sample (:f %)) (map? (:value %))))
       (map :value)))

(defn counter-total
  "The total of a counter over its successive `readings` on one node.

  A reading below the one before it means that the process restarted and counts
  from zero again. What a process counted after its last reading is lost, so
  across a restart the total is a lower bound."
  [readings]
  (:total (reduce (fn [{:keys [total last]} n]
                    {:total (+ total (if (< n last) n (- n last)))
                     :last  n})
                  {:total 0 :last 0}
                  readings)))

(defn- totals
  "tag → total for the counter family `k` of one node's readings. A tag that is
  absent from a reading has not been counted by that process yet, so it is 0."
  [readings k]
  (into (sorted-map)
        (map (fn [tag]
               [tag (counter-total (map #(get-in % [k tag] 0) readings))]))
        (distinct (mapcat (comp keys k) readings))))

(defn checker
  "A jepsen checker for follower reads.

  * `:valid? true` — followers served at least `min-served` reads, and as many of
    each kind in the test's `:follower-read-kinds`.
  * `:valid? false` — a node saw a commit at or below its closed timestamp, or an
    entry time that went down.
  * `:valid? :unknown` — nothing was proven. `:cause :unmeasured` means that no
    node reported the counters: the server build does not have them in
    `/v1/dashboard/metrics`, or no node answered. `:cause :vacuous` means that
    the leaders served almost everything, or every read of the kinds in
    `:missing-kinds`. Look at `:declined` for the reason.

  Without `--follower-reads` this makes no claim."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (if-not (kdb/follower-reads? test)
        {:valid? true :follower-reads false}
        (let [by-node   (into (sorted-map)
                              (for [node (:nodes test)
                                    :let [rs (keep #(get % node) (samples history))]
                                    :when (seq rs)]
                                [node rs]))
              family    (fn [k] (into (sorted-map)
                                      (map (fn [[node rs]] [node (totals rs k)]))
                                      by-node))
              across    (fn [per-node] (into (sorted-map)
                                             (apply merge-with + (vals per-node))))
              served    (family :served)
              total     (reduce + 0 (mapcat vals (vals served)))
              suspended (family :suspended)
              by-kind   (across served)
              missing   (vec (sort (remove #(<= min-served (get by-kind % 0))
                                           (:follower-read-kinds test))))
              broken    (for [[node reasons] suspended
                              [reason n]     reasons
                              :when (and (broken-promises reason) (pos? n))]
                          {:type (keyword reason) :node node :count n})
              base      {:served         total
                         :served-by-node (into (sorted-map)
                                               (map (fn [[node ks]]
                                                      [node (reduce + 0 (vals ks))]))
                                               served)
                         :served-by-kind by-kind
                         :declined       (across (family :declined))
                         :suspended      (across suspended)
                         :max-closed-lag-ms
                         (reduce max 0 (keep :closed-lag-ms (mapcat val by-node)))}]
          (cond
            (seq broken)
            (assoc base :valid? false :violations (vec broken))

            (empty? by-node)
            (assoc base :valid? :unknown :cause :unmeasured)

            (or (< total min-served) (seq missing))
            (cond-> (assoc base :valid? :unknown :cause :vacuous :min-served min-served)
              (seq missing) (assoc :missing-kinds missing))

            :else
            (assoc base :valid? true)))))))
