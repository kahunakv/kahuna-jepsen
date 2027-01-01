(ns kahuna.db
  "Installs, starts, stops, kills and pauses Kahuna.Server on each node.

  Kahuna is a .NET application. Rather than install a .NET runtime on every
  Jepsen node, we ship a *self-contained* publish as a tarball built on the
  host (see scripts/build-tarball.sh) and upload it. The tarball must contain a
  `Kahuna.Server` executable and `certificate.pfx` at its root."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [db :as db]
                    [util :as util]]
            [jepsen.control.util :as cu]
            [kahuna.client :as kc]
            [slingshot.slingshot :refer [try+ throw+]]))

(def dir      "/opt/kahuna")
(def binary   (str dir "/Kahuna.Server"))
(def logfile  (str dir "/kahuna.log"))
(def pidfile  (str dir "/kahuna.pid"))
(def data-dir (str dir "/storage/data"))
(def wal-dir  (str dir "/storage/wal"))

(def rejoin-file
  "Holds this node's rejoin state while it is out of the roster; see
  `rejoin-state`. Under `dir`, so teardown removes it, and outside the storage
  directories, so a wipe does not."
  (str dir "/rejoin-state"))

(def raft-port
  "Raft/replication port. Also the HTTPS API port — Kahuna binds both from the
  same --https-ports/--raft-port pair, which is why the nemesis's network
  faults hit replication and client HTTPS traffic together. Client traffic in
  these tests goes over plain HTTP on kahuna.client/http-port instead."
  8082)

(defn node-id
  "Kahuna wants a small integer node id. Jepsen node names are conventionally
  n1..n5, so derive the id from the trailing digits, falling back to position in
  the node list."
  [test node]
  (if-let [n (re-find #"\d+$" (name node))]
    (Long/parseLong n)
    (inc (.indexOf ^java.util.List (vec (:nodes test)) node))))

(defn endpoint
  "This node's Raft endpoint, `host:port` — the identity every placement replica
  and roster member is named by. The placement table speaks endpoints, the rest
  of the harness speaks node names, and `endpoint->node` maps back."
  [node]
  (str (name node) ":" raft-port))

(defn endpoint->node
  "Inverse of `endpoint` over a test's node list, or nil for an endpoint that
  belongs to no known node. Returns nil rather than guessing: a replica on an
  endpoint this test does not know about is a finding, not a parsing problem."
  [test ep]
  (first (filter #(= ep (endpoint %)) (:nodes test))))

(defn peers
  "The --initial-cluster seed list: every node *except* this one, as host:port.
  docker/local.yml in the Kahuna repo excludes self, so we do too."
  [test node]
  (->> (:nodes test)
       (remove #(= % node))
       (map endpoint)))

(defn replication-factor
  "The test's configured replication factor, or 0 for full replication. 0 is not
  merely 'off': it is the legacy mode in which every voter hosts every range and
  replica sets are empty, and it must stay byte-identical to the pre-placement
  behaviour."
  [test]
  (or (:replication-factor test) 0))

(defn placed?
  "Is this test running with per-partition placement? Everything placement-shaped
  — the RF server flags, the placement nemesis, the placement checker's claims —
  keys off this and degrades to a no-op when it is false, so an RF-0 run is
  unchanged by any of it."
  [test]
  (pos? (replication-factor test)))

(defn follower-reads?
  "May a follower answer a read at a past timestamp in this test? The server
  flag, the sampler and the checker all key off this."
  [test]
  (boolean (:follower-reads test)))

(defn follower-read-args
  "Follower-read flags for one node's command line, empty unless a run asks.

  The admission lag is the bound that makes follower reads sound: a commit whose
  timestamp trails the log by more than the lag is refused. It changes every
  write, so it can be set without follower reads, to tell the two apart. The
  server refuses to start with follower reads and no lag."
  [test]
  (concat
    (when-let [ms (:commit-admission-lag-ms test)]
      [:--commit-admission-lag-ms ms])
    (when (follower-reads? test)
      [:--follower-reads])))

(defn zone
  "This node's zone, or nil when `--zones` is 0. Zones are assigned round-robin
  over the node list so consecutive nodes land in different zones — with 6 nodes
  and 3 zones that is two nodes per zone, and the planner then spreads each
  range's three replicas one per zone, which is the placement a zone outage is
  supposed to survive."
  [test node]
  (let [zones (:zones test 0)]
    (when (pos? zones)
      (str "z" (mod (.indexOf ^java.util.List (vec (:nodes test)) node) zones)))))

(defn placement-args
  "Replication-factor flags for one node's command line.

  Empty at RF 0, which is the point: a run that does not ask for placement must
  produce exactly the command line it produced before placement existed.

  Booleans are passed as bare switches rather than `--flag true`. CommandLineParser
  treats a `bool` option as a switch, and every placement flag defaults to false,
  so presence means on and absence means off. The operations guide writes
  `--raft-enable-placement-rebalancer true`; the switch form is what the rest of
  this file already uses (`--raft-allow-insecure-certificate-validation`) and it
  cannot be mis-tokenized."
  [test node]
  (when (placed? test)
    (concat
      [:--raft-replication-factor (replication-factor test)]
      ;; On unless explicitly disabled. Initial placement lands either way; this
      ;; is the switch for *ongoing* moves — repairing under-replicated ranges,
      ;; trimming over-replication, smoothing skew. Without it the placement
      ;; nemesis can change targets all day and nothing will ever move, which is
      ;; the quietest possible way for this whole suite to test nothing.
      (when (:rebalancer test true) [:--raft-enable-placement-rebalancer])
      ;; Load reports are enabled automatically whenever a factor is set; asking
      ;; for them explicitly costs nothing and makes the intent legible in `ps`.
      [:--raft-enable-load-reports]
      ;; How often the P0 leader runs a placement pass. Left at the server
      ;; default unless asked: the pass is what drives in-flight transitions and
      ;; plans moves, and it used to run only when the leader balancer was on —
      ;; which this harness never enables, so no pass ever ran and no replica
      ;; ever moved. That is now decoupled; the flag is here so a profile can
      ;; bound convergence speed rather than to switch anything on.
      (when-let [n (:placement-pass-interval test)]
        [:--raft-placement-pass-interval n])
      (when-let [n (:max-replica-moves-per-pass test)]
        [:--raft-max-replica-moves-per-pass n])
      (when-let [n (:max-concurrent-replica-transfers test)]
        [:--raft-max-concurrent-replica-transfers n])
      ;; Budgeted apart from transfers on purpose: restoring durability after a
      ;; node loss must not queue behind cosmetic skew-spreading moves.
      (when-let [n (:max-concurrent-replica-repairs test)]
        [:--raft-max-concurrent-replica-repairs n])
      (when-let [n (:replica-count-deadband test)]
        [:--raft-replica-count-deadband n])
      ;; How long a graceful leave waits for this node's replicas to be
      ;; evacuated before giving up and restoring it to a voter. Worth bounding
      ;; in a chaos profile: the nemesis blocks on the call, so at the server's
      ;; 120 s default one decommission can eat a quarter of a 900 s run.
      (when-let [n (:decommission-drain-timeout test)]
        [:--raft-decommission-drain-timeout n])
      (when-let [z (zone test node)]
        [:--raft-zone z]))))

(def compaction-args
  "Forces the Raft WAL floor to advance fast enough that a replica added
  mid-run is *below* it and must be seeded by a whole-partition snapshot rather
  than by log backfill.

  Three knobs, and all three are needed. `--raft-compact-every-operations`
  decides how often compaction runs, but compaction cannot discard anything the
  PITR floor still protects, and that floor sits at `now − pitr-window −
  base-snapshot-interval` — an hour and a half back by default, which no Jepsen
  run ever reaches. At the defaults, therefore, every learner catches up from
  the log and `PartitionStateTransfer` is never entered: a profile whose
  checkpoints never fire silently validates nothing about snapshot seeding.

  ## The operation count is per partition, and that is the whole calibration

  `RaftWriteAhead` is constructed per partition and decrements its counter once
  per committed operation *on that partition*. So the threshold is not divided
  by the cluster's write rate, it is divided by the write rate **per Raft
  group** — and `--partitions 8` splits the traffic eight ways before this knob
  ever sees it.

  This was originally 200, which is above what a low-write workload reaches on
  any single partition inside a run: the `lock` job commits roughly 640
  operations over 600 s, or ~80 per partition, so compaction never ran once, no
  floor ever advanced, and every learner backfilled from the log. Four of five
  placement jobs failed on `:missing [:seeding]` for that reason alone, while
  `append` — whose 2PC writes several entries per transaction across
  participants — was the only workload that reached the threshold and the only
  one that produced a snapshot seed.

  20 is chosen to clear the lowest-traffic partition in the matrix by a wide
  margin. Precision is not needed and would be false: a *fresh* learner starts
  below the floor as soon as compaction has run even once on its partition, so
  the requirement is only that the threshold be small enough to fire early
  rather than that it hit any particular value.

  The cost is that these settings destroy the point-in-time recovery window, so
  they belong to a chaos profile and nowhere near a real deployment."
  [:--raft-compact-every-operations 20
   :--raft-compact-number-entries   20
   :--pitr-window                   1
   :--base-snapshot-interval        1])

;; ---------------------------------------------------------------------------
;; Key-range routing
;; ---------------------------------------------------------------------------

(defn key-space
  "The key space this test's workload stores its keys in, or nil for a workload
  whose state is not key/value keys at all (locks, sequences).

  A *key space* is a key's prefix up to — and excluding — its last `/`, which is
  the same boundary Kommander hashes on. So `jepsen/register/4` lives in
  `jepsen/register`. It is the unit key-range routing is opted into, so a
  workload that cannot name one cannot be range-routed."
  [test]
  (:key-space test))

(defn key-ranged?
  "Is this test running its workload's key space under key-range routing?

  Everything range-shaped — the registration step, the range nemesis, the range
  checker's claims — keys off this and degrades to a no-op when it is false, so
  a run without `--key-range` is unchanged by any of it."
  [test]
  (boolean (and (:key-range test) (key-space test))))

(defn range-args
  "Split/merge policy flags for one node's command line, rendered only for the
  knobs a run actually set.

  All four exist on the server with defaults that are right for production and
  wrong for a 300 s chaos run: auto-split fires at 1000 sampled keys and the
  sampler runs once a minute, so nothing splits by itself inside a run. The
  nemesis does not need any of them — it forces splits through
  `POST /v1/ranges/split`, which is deterministic — but a profile that wants to
  exercise the *automatic* splitter has to be able to reach them.

  `when-let` rather than `when`, because 0 is a meaningful value for two of
  these (it disables the checker outright) and 0 is truthy in Clojure, so it
  renders correctly. `--range-collection-interval` is shared with the key-value
  collector, prepared-intent recovery and range-lock renewal — the server floors
  it at the phase-two commit timeout and refuses to start below that, so
  lowering it to make splits fire sooner is not free."
  [test]
  (concat
    (when-let [n (:range-split-threshold test)]      [:--range-split-threshold n])
    (when-let [n (:range-split-min-range-size test)] [:--range-split-min-range-size n])
    (when-let [n (:range-merge-min-size test)]       [:--range-merge-min-size n])
    (when-let [n (:range-collection-interval test)]  [:--range-collection-interval n])))

(defn membership-faults?
  "Is the membership nemesis enabled for this test? Governs whether nodes are
  started with --graceful-leave-on-shutdown, which is a *start* flag: a node
  booted without it will never shrink the roster no matter how politely it is
  asked to stop."
  [test]
  (boolean (some #{:membership} (:faults test))))

(defn start-args
  "Mirrors docker/DockerfileLocal's entrypoint from the Kahuna repo, with paths
  and cluster wiring substituted for this node.

  `join?` starts the node with --join-existing, which makes it request
  membership from the seeds in --initial-cluster (as a Learner, auto-promoted
  to Voter once caught up) instead of booting as a static-discovery member.
  Only meaningful for a node that has *left* the roster."
  ([test node] (start-args test node false))
  ([test node join?]
   (concat
    [:--raft-nodename    (name node)
     :--raft-nodeid      (node-id test node)
     :--raft-host        (name node)
     :--raft-port        raft-port
     :--http-ports       kc/http-port
     :--https-ports      raft-port
     :--https-certificate (str dir "/certificate.pfx")
     :--initial-cluster-partitions (:partitions test 3)]
    [:--initial-cluster] (peers test node)
    [:--storage          :rocksdb
     :--storage-path     data-dir
     :--storage-revision :v1
     :--wal-storage      :rocksdb
     :--wal-path         wal-dir
     :--wal-revision     :v3
     :--raft-allow-insecure-certificate-validation
     ;; The server skips --http-ports when --https-certificate is set, unless
     ;; this opt-in is given. The client talks cleartext HTTP to kc/http-port.
     :--allow-plaintext-listener]
    ;; Durability knob: with --disable-wal-sync-writes a node that is SIGKILLed
    ;; may lose acknowledged writes, which is a legitimate finding only if you
    ;; are testing that configuration on purpose. Default here is to fsync.
    (when (:disable-wal-sync-writes test)
      [:--disable-wal-sync-writes])
    ;; Persisted MVCC revision retention. The server default is 0 — keep every
    ;; revision forever — which means a snapshot read that misses the bounded
    ;; in-memory archive is always rescued from disk. That makes a snapshot
    ;; hold nearly unfalsifiable: history it failed to protect would still be
    ;; there. Setting a finite retention (and a cleanup interval short enough
    ;; that a sweep runs during the test, rather than the 300 s default that a
    ;; 300 s run never reaches) is what turns reclamation into a real force for
    ;; the floor to hold back. See src/kahuna/workload/snapshot.clj.
    (when-let [n (:revision-retention test)]
      (when (pos? n) [:--persistent-revision-retention-count n]))
    (when-let [s (:revision-cleanup-interval test)]
      [:--persistent-revision-cleanup-interval s])
    ;; Safe to set unconditionally alongside the other faults: it only fires
    ;; from StopAsync, which a SIGKILL never reaches. The :kill fault therefore
    ;; still models a crash, not a polite departure.
    (when (membership-faults? test)
      [:--graceful-leave-on-shutdown])
    (placement-args test node)
    (range-args test)
    (follower-read-args test)
    (when (:force-compaction test) compaction-args)
    (when join?
      [:--join-existing]))))

(def server-env
  "Environment for the server process.

  `DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS` is a performance knob carried
  over from the Kahuna repo's own entrypoint.

  The `Logging__Console__*` vars make the .NET console logger stamp every
  record. Without them `kahuna.log` carries no time at all — the `simple`
  formatter writes `info: Category[id]` and the message, and nothing else — so
  a server event cannot be lined up against a Jepsen operation. Findings from
  this suite then stay circumstantial no matter how good the history is: see
  the kahuna feature `89b6d6a3`, where two stability violations could not be
  matched to the leadership changes that most likely caused them.

  `WebApplication.CreateBuilder` binds these under
  `Logging:Console:FormatterOptions`, and it adds environment variables to
  configuration *after* `appsettings.json`, so they win over the file.

  UTC rather than local time. The store directory name and the CI runner are
  both UTC, and the trailing `Z` states it on every line instead of leaving a
  reader to infer it. A local run in another zone will differ from
  `jepsen.log`'s wall clock by that offset."
  {:DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS 1
   :Logging__Console__FormatterName "simple"
   :Logging__Console__FormatterOptions__TimestampFormat "yyyy-MM-dd'T'HH:mm:ss.fff'Z' "
   :Logging__Console__FormatterOptions__UseUtcTimestamp "true"})

(defn start!
  ([test node] (start! test node false))
  ([test node join?]
   (c/su
     (cu/start-daemon!
       {:chdir   dir
        :logfile logfile
        :pidfile pidfile
        :env     server-env}
       binary
       (start-args test node join?)))))

(def process-pattern
  "pgrep -f pattern matching the server process — and deliberately NOT matching
  the kill pipeline that carries it.

  `grepkill!` expands to `pgrep -f <pattern> | xargs kill -SIG`, so the
  pipeline's own command line contains the pattern verbatim. With a plain
  \"Kahuna.Server\" the pipeline matches itself: `kill -kill` SIGKILLs its own
  xargs and exits 137 (which crashed a CI run after the history was complete
  but before analysis), and `kill -stop` would SIGSTOP the pipeline and hang.

  The bracket makes the two strings differ while matching the same process:
  the regex `Kahuna[.]Server` matches the real process's `Kahuna.Server`, but
  the literal text `Kahuna[.]Server` in the pipeline's own command line does
  not match it."
  "Kahuna[.]Server")

(defn kill-stragglers!
  "SIGKILLs any Kahuna.Server left running. Tolerates failure: the nemesis
  cheerfully kills a node that is already dead, and that must never abort a
  test that has a complete history waiting to be analyzed."
  []
  (try+
    (c/su (cu/grepkill! :kill process-pattern))
    (catch Object _ nil)))

(defn stop!
  [test node]
  (c/su (cu/stop-daemon! binary pidfile))
  (kill-stragglers!))

(def graceful-stop-timeout-s
  "Seconds to wait for a SIGTERMed node to exit before SIGKILLing it.

  Must clear the *host's* shutdown budget, not just the leave's. Kahuna sets no
  HostOptions.ShutdownTimeout, so .NET's 30 s default applies to all hosted
  services; ReplicationService.StopAsync spends up to 10 s of it inside
  LeaveCluster. A SIGKILL before that budget is exhausted truncates the leave
  and the roster never shrinks — which is what a 20 s timeout did here, and it
  looked exactly like a server-side bug."
  45)

(defn graceful-stop!
  "SIGTERMs the server and waits for it to exit, so its shutdown hook can run.

  `jepsen.control.util/stop-daemon!` cannot be used here: it sends SIGKILL
  outright, which skips StopAsync entirely — the very hook that commits
  RemoveMember. The kill -9 at the end is only a backstop for a node that hangs
  past the timeout; reaching it means the leave did not commit.

  Returns :left if the process exited on its own, :killed if it had to be
  SIGKILLed, and :not-running if there was nothing to stop."
  [_test _node]
  (c/su
    (keyword
      (c/exec :bash :-c
        (str "pid=$(cat " pidfile " 2>/dev/null); "
             "if [ -z \"$pid\" ] || ! kill -0 \"$pid\" 2>/dev/null; then "
             "  echo not-running; exit 0; fi; "
             "kill -TERM \"$pid\" 2>/dev/null; "
             "for _ in $(seq 1 " graceful-stop-timeout-s "); do "
             "  kill -0 \"$pid\" 2>/dev/null || break; sleep 1; done; "
             "if kill -0 \"$pid\" 2>/dev/null; then "
             "  kill -9 \"$pid\" 2>/dev/null; echo killed; "
             "else echo left; fi; "
             "rm -f " pidfile)))))

(defn rejoin-state
  "Where this node is between leaving the roster and being a voter again:

  * `:out` — it left and was wiped. It stays down until `join!` starts it.
  * `:joining` — `join!` started it with --join-existing, and it was not yet a
    voter when last checked.
  * nil — an ordinary member.

  Kept in a file on the node because two nemeses need it and share nothing
  else: the placement and membership nemeses take a node out, and the `kill`
  fault's `:start :all` starts every node. A plain start of a wiped node boots
  a static-discovery member that no roster names. It never initializes, and
  while it runs, `join!` cannot start the node with --join-existing:
  start-stop-daemon finds the process and does nothing. Each such rejoin held
  the nemesis thread for the whole `await-voter!` timeout, with every other
  fault stopped (2027-01-01 nightly: three rejoins, 270 s of a 600 s run)."
  []
  (case (str/trim (c/su (c/exec :bash :-c (str "cat " rejoin-file
                                               " 2>/dev/null || true"))))
    ""        nil
    "out"     :out
    "joining" :joining))

(defn set-rejoin-state!
  "Records this node's rejoin state; nil makes it an ordinary member again."
  [state]
  (c/su
    (if state
      (c/exec :echo (name state) :> rejoin-file)
      (c/exec :rm :-f rejoin-file))))

(defn wipe-data!
  "Deletes this node's RocksDB data and WAL, so the next start is a genuinely
  fresh member rather than one carrying a log from a membership epoch it is no
  longer part of.

  Rejoining *with* the old log is a different scenario, and not obviously a
  supported one — see FINDINGS.md. Testing it by accident would manufacture
  findings this suite could not defend.

  Marks the node `:out` first, so that only `join!` can start it again (see
  `rejoin-state`)."
  [_test _node]
  (set-rejoin-state! :out)
  (c/su
    (c/exec :rm :-rf data-dir wal-dir)
    (c/exec :mkdir :-p data-dir wal-dir)))

(defn up?
  "Is this node answering API requests? Checks the status explicitly: the client
  returns a map even for error responses, so `some?` would always be true."
  [node]
  (try+
    (= 200 (:status (kc/cluster-membership node)))
    (catch Object _ false)))

(defn await-cluster!
  "Blocks until `node` serves the membership endpoint. Cluster formation is
  asynchronous (static discovery plus a Raft election per partition), so tests
  that start hammering immediately will otherwise see a burst of
  leader-not-found responses that says nothing interesting."
  [node]
  (util/await-fn (fn [] (or (up? node)
                            (throw (RuntimeException. "not up yet"))))
                 {:log-message (str "Waiting for Kahuna on " node)
                  :timeout     120000
                  :interval    1000}))

(def start-ready-timeout-ms
  "How long a restarted node gets to open its HTTP port before the nemesis
  stops waiting.

  Kept short on purpose. Whatever the nemesis waits for here it is *not*
  applying faults, so a long wait quietly rewrites the fault schedule — at 60 s
  a 300 s run managed 5 nemesis windows instead of ~20. The port opens in 1-3 s
  in practice; this only needs to cover a slow start, not a broken one."
  15000)

(defn ready?
  "Can `node` serve requests? Reads /v1/cluster/health.

  This is the signal the harness spent three wrong attempts approximating:
  `up?` answers a second after launch and means only 'listening'; a real KV
  probe conflates this node being initialised with the whole cluster being
  serviceable. The server now reports it directly — initialization complete
  *and* a serving role in the roster."
  [node]
  (try+
    (true? (:ready (kc/cluster-health node)))
    (catch Object _ false)))

(defn follower-read-counters
  "What `node`'s process counted about follower reads since it started:

      {:served    {\"get\" 41}            reads it answered without leading
       :declined  {\"not_closed\" 7}      reads it left to the leader, by reason
       :suspended {}                     times a partition stopped serving them
       :closed-lag-ms 3185}              how old a read must be to be served

  nil when the node does not answer, and when it reports no follower-read metric
  at all. The server publishes the lag for as long as the feature is on, so a
  node without it is one that cannot be measured, not one that served nothing."
  [node]
  (let [prefix "kahuna.kv.replica_read."
        rows   (try+ (kc/dashboard-metrics node) (catch Object _ nil))
        named  (group-by :metric rows)
        family (fn [metric]
                 (into {}
                       (map (fn [{:keys [tags count]}]
                              [(second (str/split tags #"=" 2)) count]))
                       (named (str prefix metric))))]
    (when-let [lag (first (named (str prefix "closed_lag_ms")))]
      {:served        (family "served_total")
       :declined      (family "declined_total")
       :suspended     (family "suspended_total")
       :closed-lag-ms (:last lag)})))

(defn await-up!
  "Blocks until `node`'s HTTP port answers, up to `timeout` ms. Returns true, or
  false on timeout — never throws, because a node that fails to come back is a
  result the nemesis records, not an error that should abort a test whose
  history is still worth analysing.

  Note this waits for the port, NOT for readiness, even though `ready?` now
  exists. Readiness depends on the cluster: `IsInitialized` requires the
  partition map from the P0 leader, so a node cannot become ready while a
  partition or a majority kill is still in force. Since the nemesis calls
  `start!` with other faults still active, waiting for readiness here would
  block each start until those cleared — which is exactly what happened when
  this waited on a KV probe: a 300 s run fell from ~20 nemesis windows to 5,
  none recovered. A nemesis that is waiting is a nemesis that is not applying
  faults.

  Readiness is instead *sampled* — see `kahuna.nemesis.health` — so it is
  observed without being waited on."
  ([node] (await-up! node start-ready-timeout-ms))
  ([node timeout]
   (try+
     (util/await-fn (fn [] (or (up? node)
                               (throw (RuntimeException. "not up yet"))))
                    {:log-message (str "Waiting for Kahuna on " node)
                     :timeout     timeout
                     :interval    500})
     true
     (catch Object _ false))))

(defn membership
  "The roster as seen by `node`: {:version long :members #{endpoint} :role str},
  or nil if the node cannot be reached.

  Read from /v1/cluster/membership, which is GET-only — the roster is *changed*
  through the process lifecycle (--join-existing,
  --graceful-leave-on-shutdown), never through this endpoint."
  [node]
  (try+
    ;; `normalize` flattens the JSON body to the top level and adds :status, so
    ;; the fields are at the top, not under a :body key.
    (let [r (kc/cluster-membership node)]
      (when (= 200 (:status r))
        {:version (:membershipVersion r)
         :members (set (map :endpoint (:members r)))
         :role    (:localRole r)}))
    (catch Object _ nil)))

(defn voter?
  "Has `node` been committed to the roster as a Voter? This is the readiness
  signal membership operations need, and it is strictly stronger than `up?`:
  a node answers HTTP while it is still catching up as a Learner, and for
  several seconds at boot before the system partition even has a leader."
  [node]
  (= "Voter" (:role (membership node))))

(defn await-voter!
  "Blocks until `node` is a committed Voter. Returns true, or false on timeout —
  never throws, because a join that does not finish is a result the nemesis
  must record, not an error that aborts a test mid-history."
  ([node] (await-voter! node 90000))
  ([node timeout]
   (try+
     (util/await-fn (fn [] (or (voter? node)
                               (throw (RuntimeException. "not a voter yet"))))
                    {:log-message (str "Waiting for " node " to become a Voter")
                     :timeout     timeout
                     :interval    1000})
     true
     (catch Object _ false))))

(defn cluster-formed?
  "Does the whole cluster agree on a roster containing every node, with this
  node a Voter? Cheap precondition for a membership operation: removing a node
  from a cluster that has not finished forming tests nothing, and the departing
  node cannot commit its own removal because there is no leader to commit it."
  [test]
  (let [expected (count (:nodes test))]
    (every? (fn [node]
              (when-let [m (membership node)]
                (and (= "Voter" (:role m))
                     (= expected (count (:members m))))))
            (:nodes test))))

(defn leave!
  "Removes `node` from the cluster: stop it gracefully so its shutdown hook
  commits RemoveMember(self), then wipe its state so the next start is a fresh
  member. Runs in the caller's c/on-nodes context.

  Returns the graceful-stop outcome (:left, :killed or :not-running). Whether
  the roster actually shrank is checked by the caller against a *surviving*
  node — the departing node's own opinion is worthless, and an unverified
  :left is exactly how a no-op nemesis passes for a working one."
  [test node]
  (let [outcome (graceful-stop! test node)]
    (kill-stragglers!)
    (wipe-data! test node)
    outcome))

(defn placement
  "The committed placement table as seen by `node`, or nil if it cannot answer.
  A thin pass-through to the client so nemeses and checkers have one place to
  reach for it."
  [node]
  (try+
    (kc/cluster-placement node)
    (catch Object _ nil)))

(defn routing
  "The routing rule and, for `key-space`, its descriptors as seen by `node`, or
  nil if it cannot answer. Pass-through to the client, like `placement`."
  [node key-space]
  (try+
    (kc/routing-metadata node key-space)
    (catch Object _ nil)))

(defn cluster-placement
  "Every node's view of the placement table: {node → placement-or-nil}.

  All of them are asked, not one: the committed map is cluster-wide, so
  disagreement between two nodes at the same generation is a finding, and a
  single-node read could never see it. Probes go out from the control node over
  HTTP, so a node that is down contributes nil rather than an exception."
  [test]
  (into (sorted-map)
        (map (fn [node] [node (placement node)]))
        (:nodes test)))

(defn placement-sample
  "Every node's view of the placement table, each stamped with the node's own
  committed roster role: {node → placement-or-nil}, where a placement carries
  `:roster-role` (\"Voter\", \"Learner\", \"Leaving\" or \"NotMember\") and
  `:roster-version` when the node answered /v1/cluster/membership as well.

  The stamp is what lets a checker tell a lagging member from a node that is
  no longer in the roster. A member that lags still receives the committed map
  and catches up; a node the roster has dropped receives nothing, so its table
  is frozen at the moment it left and stays that way for as long as the
  process runs. A decommission whose HTTP call timed out and whose removal then
  committed anyway leaves exactly such a node behind (the 2026-10-30 nightly),
  and its frozen table was the only view of a partition the live cluster had
  merged away. From the table alone the two cases look the same, and the stale
  view read as a stalled move.

  Two round trips per node. A node that answers neither contributes nil; a node
  that answers only the placement read contributes an unstamped table, which
  the checker treats as a member's."
  [test]
  (into (sorted-map)
        (map (fn [node]
               [node (when-let [p (placement node)]
                       (if-let [m (membership node)]
                         (assoc p :roster-role (:role m) :roster-version (:version m))
                         p))]))
        (:nodes test)))

(defn ranges
  "The range-descriptor map as seen by `node`, or nil if it cannot answer. A
  thin pass-through to the client so the range nemesis and checker have one
  place to reach for it."
  [node]
  (try+
    (kc/range-map node)
    (catch Object _ nil)))

(defn cluster-ranges
  "Every node's view of the range map: {node → range-map-or-nil}.

  All of them are asked for the same reason `cluster-placement` asks all of
  them: the descriptors are replicated, so two nodes describing one descriptor
  differently is a finding a single-node read could never see. A node that is
  down contributes nil rather than an exception."
  [test]
  (into (sorted-map)
        (map (fn [node] [node (ranges node)]))
        (:nodes test)))

(defn key-space-view
  "What one node's range map says about `space`: `{:routing-mode :descriptors}`,
  or nil when the node has never heard of it."
  [view space]
  (get-in view [:key-spaces space]))

(defn key-range-live?
  "Does `node` route `space` by key range *and* have somewhere to route to?

  Both halves are needed and neither implies the other. A registered space with
  zero descriptors routes by key range with nothing underneath it, and every
  write to it throws; a space with descriptors on a node that has not yet
  reconciled its registry still hashes. Only the conjunction means the node can
  serve the space."
  [node space]
  (let [v (key-space-view (ranges node) space)]
    (boolean (and (= "KeyRange" (:routing-mode v))
                  (seq (:descriptors v))))))

(defn register-key-range!
  "Registers `space` for key-range routing on **every** node, returning
  {node → result}.

  Every node, not one, and the reason is in the server's own contract: the seed
  descriptor is a single replicated meta-partition write, but the routing-mode
  flip is node-local. Seeding via one node does converge everywhere — each node
  reconciles its registry against the descriptors it applies — but only after
  the descriptor replicates. Registering everywhere collapses that window
  instead of racing it, and each call is idempotent (`AlreadySeeded`).

  Never throws: a node that refuses or cannot be reached is recorded, and
  `await-key-range!` is what decides whether the cluster ended up usable."
  [test space]
  (into (sorted-map)
        (map (fn [node]
               [node (try+
                       (kc/register-key-range! node space {})
                       (catch Object o
                         {:success false :outcome :unreachable :reason (str o)}))]))
        (:nodes test)))

(defn await-key-range!
  "Blocks until every node routes `space` by key range with at least one
  descriptor. Returns true, or false on timeout.

  This is a precondition, not an observation, and it is worth waiting for: a
  cluster where some nodes range-route a space and others hash it serves one key
  from two partitions. Writes would then diverge silently, and the *workload's*
  checker would report the result — a linearizability violation manufactured
  entirely by the harness's own setup."
  ([test space] (await-key-range! test space 60000))
  ([test space timeout]
   (try+
     (util/await-fn
       (fn []
         (or (every? #(key-range-live? % space) (:nodes test))
             (throw (RuntimeException. "key range not established on every node"))))
       {:log-message (str "Waiting for key space " space " to be key-range routed")
        :timeout     timeout
        :interval    1000})
     true
     (catch Object _ false))))

(defn await-cluster-ready!
  "Blocks until every node reports `/v1/cluster/health` ready, or the timeout
  passes. Returns true, or false on timeout — never throws.

  Stronger than the `await-cluster!` that `setup!` already does, and the
  difference is what a key-range registration needs. `await-cluster!` waits for
  `/v1/cluster/membership` to answer, which means the node is *listening*; a
  node answers that about a second after launch and then refuses real work until
  initialization completes. The seed descriptor is a replicated write forwarded
  to the meta partition's leader, so registering before that partition has one
  fails immediately — which is exactly what a first CI run did, 13 seconds after
  the cluster started, with all six nodes refusing inside 230 ms."
  ([test] (await-cluster-ready! test 120000))
  ([test timeout]
   (try+
     (util/await-fn
       (fn []
         (or (every? ready? (:nodes test))
             (throw (RuntimeException. "cluster not ready yet"))))
       {:log-message "Waiting for every node to report ready"
        :timeout     timeout
        :interval    1000})
     true
     (catch Object _ false))))

(def key-range-setup-timeout-ms
  "How long to keep trying to establish key-range routing before failing setup."
  120000)

(def key-range-attempt-timeout-ms
  "How long one registration attempt is given to converge before it is
  re-issued. Short, because the thing being waited on is a single replicated
  write: if it committed it lands well inside this, and if it did not, waiting
  longer is waiting for something that is never coming."
  15000)

(defn establish-key-range!
  "Puts `space` under key-range routing cluster-wide, or fails the DB setup.

  Registration is **re-issued**, not merely waited on, and that distinction is
  the whole function. `RegisterKeyRangeAsync` does two things: it flips this
  node's routing mode, which is local and always succeeds, and it seeds the
  whole-space descriptor, which is a replicated write forwarded to the meta
  partition's leader. When the second half fails the node answers
  `Indeterminate` — mode flipped, no descriptor — and the server's advice is to
  re-read the map, because a seed that committed on the leader may simply not
  have replicated here yet. But a seed that was never accepted at all produces
  the identical state, and no amount of polling a GET will conjure a descriptor
  for it. Only another write will. A first CI run failed exactly this way: all
  six nodes `Indeterminate`, then sixty seconds of polling for a descriptor that
  no one had ever committed.

  Aborting is deliberate, and it is the opposite of how this suite treats a
  mid-run failure — there, a node that does not come back is a result the
  nemesis records. Setup is different: a run that could not establish key-range
  routing cannot split a range, so its history would be labelled `-kr` while
  testing hash routing. `:jepsen.db/setup-failed` is jepsen's own signal for
  this and buys three whole teardown/setup cycles before the test gives up."
  [test space]
  (when-not (await-cluster-ready! test)
    (warn "not every node reported ready; attempting key-range registration anyway"))
  (let [deadline (+ (System/currentTimeMillis) key-range-setup-timeout-ms)]
    (loop [attempt 1]
      (let [results (register-key-range! test space)]
        ;; The HTTP status is logged alongside the outcome on purpose. The
        ;; outcome is the useful half, but it is also the half that goes blank
        ;; if response parsing ever regresses — and when it did, a run reported
        ;; six `:no-answer`s and gave no hint that six 409s were sitting behind
        ;; them.
        (info "key-range registration for" space "attempt" attempt ":"
              (into (sorted-map)
                    (map (fn [[n r]]
                           [n [(or (:outcome r) :no-answer) (:http-status r)]]))
                    results))
        (cond
          (await-key-range! test space key-range-attempt-timeout-ms)
          (do (info "key space" space "is key-range routed cluster-wide") true)

          (< (System/currentTimeMillis) deadline)
          (recur (inc attempt))

          :else
          (throw+ {:type         :jepsen.db/setup-failed
                   :message      (str "key space " space
                                      " is not key-range routed on every node")
                   :key-space    space
                   :attempts     attempt
                   :registration results
                   :ranges       (cluster-ranges test)}))))))

(defn decommission!
  "Removes `node` from the roster the way an operator would: commit the removal
  through `POST /v1/cluster/leave`, *then* stop the process and wipe its state.

  This is strictly better than the SIGTERM-and-wait leave in
  `kahuna.nemesis.membership`, and the difference is diagnostic rather than
  cosmetic. The endpoint answers with the consensus outcome, so a removal that
  did not happen says `NoLeader` or `RefusedInsufficientVoters` instead of
  looking exactly like one that did. That is what lets this run *combined* with
  `partition` and `kill`: it does not need a fully-formed cluster as a
  precondition, because it can tell afterwards whether it got one.

  The process is stopped only when the removal actually committed. A node still
  in the roster that has been killed is a `kill` fault wearing a leave's name,
  and this nemesis would then be silently doing something other than what its
  history says. `DrainTimedOut` is exactly that case and is why the rule is
  `:left`, not 'the call returned': on a drain timeout the node is *restored to
  a voter* and keeps serving, so stopping it would be a kill.

  The call now blocks for as long as the drain takes — a graceful leave
  evacuates this node's replicas onto survivors before committing — so it is the
  slowest thing this nemesis does. `--decommission-drain-timeout` bounds it.

  Returns {:left bool :drained bool :outcome str ...} — the leave result, plus
  :stopped and :wiped when the process was taken down. `:drained` is worth
  reading alongside `:left`: it says durability was preserved by evacuating the
  replicas rather than left to post-hoc repair, and it is legitimately false at
  full replication where no range names a node individually. Runs in the
  caller's c/on-nodes context, but talks to the node over HTTP."
  [test node]
  (let [result (try+
                 (kc/cluster-leave! node {})
                 (catch Object o
                   {:left false :outcome :unreachable :reason (str o)}))]
    (if (:left result)
      (do (stop! test node)
          (wipe-data! test node)
          (assoc result :stopped true :wiped true))
      (assoc result :stopped false :wiped false))))

(defn join!
  "Adds `node` back: start it with --join-existing so it requests membership
  from its seeds as a Learner and is promoted once caught up. Runs in the
  caller's c/on-nodes context.

  Waits for promotion to Voter, not merely for the HTTP port to answer. A node
  answers /v1/cluster/membership within a second of starting and can spend a
  further minute as a Learner; returning at the first 200 would report a join
  as complete while the cluster was still one voter short.

  The node stays `:joining` after a timeout (see `rejoin-state`), so a `kill`
  that lands before the next attempt restarts it with --join-existing too. That
  is safe if the join did commit in the meantime: the leader answers a join
  request from a current member with success."
  [test node]
  (set-rejoin-state! :joining)
  (start! test node true)
  (if (await-voter! node)
    (do (set-rejoin-state! nil)
        :joined)
    :join-timeout))

(defn db
  "A Kahuna DB. `tarball` is a path on the *control node* to the self-contained
  publish produced by scripts/build-tarball.sh."
  [tarball]
  (reify
    db/DB
    (setup! [this test node]
      (info node "installing Kahuna from" tarball)
      (c/su
        (c/exec :mkdir :-p dir data-dir wal-dir)
        (c/upload tarball "/tmp/kahuna.tar.gz")
        (c/exec :tar :xzf "/tmp/kahuna.tar.gz" :-C dir)
        (c/exec :chmod :+x binary))
      (start! test node)
      (await-cluster! node))

    (teardown! [this test node]
      (info node "tearing down Kahuna")
      (stop! test node)
      (c/su (c/exec :rm :-rf dir)))

    ;; One-time, cluster-wide setup, run on the first node after *every* node's
    ;; setup! has returned. Key-range registration has to happen here and not in
    ;; setup!: setup! runs concurrently on all nodes, and seeding a whole-space
    ;; descriptor from six nodes at once against a cluster that has not finished
    ;; electing a meta-partition leader is a race with nothing to gain.
    db/Primary
    (primaries [this test]
      [(first (:nodes test))])

    (setup-primary! [this test node]
      (when (key-ranged? test)
        (establish-key-range! test (key-space test))))

    db/LogFiles
    (log-files [this test node]
      {logfile "kahuna.log"})

    ;; Required by jepsen.nemesis.combined's :kill fault
    db/Process
    (start! [this test node]
      ;; Waits for the HTTP port, so the :start op's COMPLETION means "this
      ;; node is at least listening" rather than "the daemon was spawned".
      ;;
      ;; :port-open-ms is named for exactly what it measures and no more. It is
      ;; NOT time-to-ready — see `await-up!` for why that is not observable
      ;; from here — so nothing downstream may subtract it from recovery and
      ;; call the remainder consensus latency.
      ;;
      ;; The caller is the :kill fault, which starts every node and does not
      ;; know that another nemesis took one out of the roster. That node is not
      ;; its to start; see `rejoin-state`.
      (let [state (rejoin-state)]
        (if (= :out state)
          {:started false :rejoin-state :out}
          (let [t0    (System/nanoTime)
                _     (start! test node (= :joining state))
                open? (await-up! node)
                ms    (long (/ (- (System/nanoTime) t0) 1e6))]
            (when-not open?
              (warn node "did not answer within" start-ready-timeout-ms "ms of starting"))
            (cond-> {:started      true
                     :port-open    open?
                     :port-open-ms ms}
              state (assoc :rejoin-state state))))))

    (kill! [this test node]
      ;; Same self-kill hazard as stop!: the nemesis happily kills a node it
      ;; already killed, and that must not crash the test.
      (kill-stragglers!)
      :killed)

    ;; Required by jepsen.nemesis.combined's :pause fault
    db/Pause
    (pause! [this test node]
      (c/su (cu/grepkill! :stop process-pattern))
      :paused)

    (resume! [this test node]
      (c/su (cu/grepkill! :cont process-pattern))
      :resumed)))
