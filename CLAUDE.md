# replicare

`replicare` is an open-source, high-performance data replication daemon. You install it
somewhere, point it at a **source** database and one or more **target** databases, and it:

1. performs an **initial copy** of the selected data, then
2. continuously replicates **deltas** — inserts, updates, and deletes — keeping the targets
   converged with the source.

It is written in **Go** and ships as a single static binary. Postgres is the first supported
engine; **MySQL and Redis are planned** and the architecture must accommodate them from day one.

> This document is the durable context for all future sessions. Read it fully before making
> architectural decisions. If you change a decision here, update this file in the same change.

---

## 1. Guiding principles (the non-negotiables)

These came directly from the project owner and shape every other decision:

1. **No privileged change stream — ever.** We assume we will **not** have access to the
   Postgres WAL, the MySQL binlog, or a durable Redis change feed. CDC must work with ordinary,
   grantable privileges. (This is the single most important constraint — see §3.)
2. **No full superuser required.** The daemon must run with the *least* privileges that still
   allow it to install its capture machinery and read data. Document the exact grants needed.
3. **Highly performant.** Parallel initial copy, batched delta apply, minimal overhead on the
   source. Performance is a feature, not an afterthought.
4. **Deeply observable.** Extensive structured logs **and** telemetry: initial-copy progress,
   replication lag, queue depth, throughput, errors, per-table state. An operator should always
   be able to answer "what is it doing right now and how far behind is it?"
5. **Engine-agnostic core.** Postgres is first, but MySQL and Redis are coming. The replication
   pipeline, state management, observability, and config must be engine-neutral; engine
   specifics live behind driver interfaces.
6. **Source databases may be very old.** A source Postgres might be many major versions behind
   the target. All source-side SQL (trigger functions, capture tables, introspection queries)
   must stay **conservative and version-tolerant**. The target is typically newer, so
   target-side apply may use modern features (e.g. `INSERT ... ON CONFLICT`).
7. **Faithful transport — never transform.** replicare moves each value **verbatim** and lets the
   target's own input function validate it. It **never** coerces, truncates, casts, or "repairs"
   data to fit — that is exactly how silent corruption happens. On a value/type error we fail
   **loudly**, never mangle. This is a hard product promise: **no value-transform capability
   exists, even as an opt-in.** (See §4.2.)

### 1.1 Before shipping anything that runs in the background or for long (mandatory checklist)

Added after production kept finding the same kind of gap (a check that ran for 40 minutes with
no way to see it, `status` timing out on 820 tables, an ETA that went silent). Every new background
job, long-running operation or operator command must answer all of these **before it is built**,
and the **PR description answers each one** so the owner can see the answers before merging:

1. **Is it visible while it runs?** A log line when it starts, and **progress at least once a
   minute** (what it is on, how far) in the logs **and** a metric/dashboard panel, and `status`
   where it fits. Silence between "started" and "done" is a bug.
2. **What is logged when it ends or fails**, with the table/object named and the reason.
3. **What happens on restart** — does it resume, start over, or lose its place?
4. **What load does it put on each database**, and what paces it?
5. **How does it behave at production size**: 820 tables; a 32 GB table; an 11 GB table of
   270 KB rows; a busy source; a target that is behind. Time limits per query, not per command.
6. **How does the operator stop it, skip it, or turn it off**, and what does the dashboard show
   when it is off?
7. **Does every query it adds to the dashboard work on a real Prometheus** (extra labels such as
   `__replica__`, `cluster`, `k8s_*`: always aggregate `by (...)` the labels a panel shows)?

---

## 2. Project facts

| Thing | Value |
|---|---|
| Name | `replicare` |
| License | **MIT** |
| Language | **Go 1.23+** |
| Go module path | `github.com/rudimk/replicare` (placeholder; may be renamed/moved to an org later) |
| Postgres driver | **`jackc/pgx` v5** (fast, native `COPY` + batch support) |
| Target Postgres | 12+ recommended (apply path may assume `ON CONFLICT`, i.e. 9.5+) |
| Source Postgres | Best-effort back to old majors (9.x and older where feasible) — keep source SQL conservative |
| Distribution | Single static binary + sample `systemd` unit (Helm chart is a *future* goal; YAML config would be injected via chart values) |
| Config | **YAML config file** (primary), with env-var overrides. Secrets may be inline in YAML (with env override); per-connection TLS configurable |

---

## 3. CDC strategy — capture-and-reconcile (NOT change-stream)

Because we never get a privileged/durable change stream, **every engine** uses the same
high-level pattern:

> **Capture changes with grantable mechanisms → reconcile by re-reading current source state →
> apply idempotently to targets → checkpoint progress. Never trust a change feed we don't own.**

### 3.1 Postgres (and MySQL): trigger-based CDC (Bucardo-style)

We use **triggers**, modeled on how **Bucardo** works:

- In a dedicated schema on the **source** (e.g. `replicare`), create per-table **delta tables**
  and **AFTER INSERT/UPDATE/DELETE triggers**.
- The trigger records **only the changed row's primary key** (plus op type, a sequence/txid, and
  a timestamp) into the delta table. **It does NOT store the full row image** — this keeps
  trigger overhead and storage minimal. *(Decision: PK-only capture.)*
- **PK updates are a special case:** an `UPDATE` that changes the key (`OLD.pk <> NEW.pk`) must
  enqueue **both** keys — the **old** PK (so the target row under the old key is deleted) and the
  **new** PK (so the row is upserted under the new key). Effectively a PK change = delete(old) +
  upsert(new). This is also why keyset copy chunking can treat PKs as immutable (§4.1): any PK
  mutation is reconciled through the delta layer.
- At sync time, the daemon reads new delta rows, **re-reads the current values of those PKs from
  the live source table** (a JOIN back to the real table), and applies them to the target. For
  deletes, the PK in the delta is sufficient. This is **self-healing**: we always copy the
  latest value, so transient intermediate states don't matter and overlapping copy/stream
  windows reconcile naturally.
- A **per-target `track` table** records which deltas have been confirmed applied (needed for
  fan-out), so consumed deltas can be safely purged to control bloat. See **§3.3** for the full
  sequencing/consumption model and the commit-order hazard it avoids.

**Implications to keep in mind:**
- This **writes to the source** (delta tables + triggers). That is inherent to trigger CDC and
  must be documented as a requirement, not a surprise.
- Every replicated table **must have a primary key or usable unique key**. *(Decision: tables
  without one are **skipped with a loud warning** surfaced in logs and telemetry. A future option
  may let the user designate identity columns explicitly.)*
- Keep trigger functions and capture-table DDL in **broadly compatible PL/pgSQL / SQL** so they
  work against old source servers.
- **Installing capture must never stall the application (decision, from a production incident).**
  Adding/replacing a trigger locks the user's table, and while that lock request *waits* (behind a
  VACUUM, a migration, or an app session left idle in transaction) Postgres queues **every new
  query on that table behind it** — a restart once froze all queries on a busy table for minutes.
  So: (1) a restart **does not touch a trigger that is already correct** (checked in `pg_trigger`:
  name, function, AFTER ROW I/U/D, enabled, WHEN guard iff cluster) — the function body is
  `CREATE OR REPLACE`d, which needs no lock on the user's table. **Since 0.12.0 a restart skips a
  table whose capture is wholly in place** (`capturesInPlace`, one catalog query for every table:
  registry key columns, delta/track tables + autovacuum reloptions, function body/language/
  security/search_path, trigger state, origin register tables) — no per-table round trips at all
  (820 tables over a slow link took minutes); any read error → install everything as before; (2) every install/remove
  transaction runs with a **short lock wait** (`lock_timeout` 2s; `statement_timeout` before 9.3),
  then backs off and retries, and after a bounded number of attempts **fails loud** naming the table
  instead of ever parking a lock request in front of the application. **MySQL** has the same hazard
  through metadata locks (default `lock_wait_timeout` is a year) and applies the same rule: a trigger
  whose stored body already matches is left alone; trigger DDL runs on a pinned connection with
  `lock_wait_timeout = 2`, retried then loud; and the `replicare` database is only `CREATE`d when
  missing (even `CREATE DATABASE IF NOT EXISTS` waits behind any open app transaction that wrote a
  captured table, because its trigger holds a lock on that database).

**MySQL** will use the same trigger-based approach (we assume **no binlog access**, just as we
assume no WAL access for Postgres). It is the MySQL implementation of the same `Source` interface.

### 3.2 Redis: SCAN-based snapshot + reconciliation scans

Redis has no privileged durable change feed we can rely on. Findings on hosted providers:

- **ElastiCache:** keyspace notifications are supported (enable `notify-keyspace-events` via a
  custom parameter group).
- **Redis Cloud / Enterprise:** generally enableable, but in **clustered** databases events are
  **node-local** (must subscribe per shard).
- **Universal problem:** keyspace notifications are **fire-and-forget Pub/Sub** — events are
  **lost on disconnect, with no persistence or replay**, and they carry only the key + event
  type, **not the value**.

Therefore, for Redis:
- **Source of truth = `SCAN`-based snapshot + periodic incremental reconciliation scans.** This
  works on every provider with ordinary privileges and is crash/restart-safe.
- **Keyspace notifications are an OPTIONAL low-latency accelerator** where available, used to
  reduce lag between reconciliation passes — but **never relied on for correctness**. A missed
  notification is always caught by the next reconciliation scan.

**Implemented (v1, `internal/engine/redis`, plan `.sisyphus/redis-plan.md`):**
- **Transport = `DUMP` → `RESTORE … REPLACE`, value-faithful** — RDB-serialized bytes moved
  verbatim over a private length-prefixed binary framing (`{key, ttl, flags, dump}`); the target
  re-encodes, so it is *value*-faithful, not *byte*-faithful across a version gap. Six native types +
  TTL; STREAM groups/PEL preserved.
- **Second write route: ordinary commands, only when the target refuses `RESTORE` (decision by the
  owner, reversing "never reconstructs, no exception"; one-way syncs).** The key's *structure* is
  rebuilt (`SET`/`RPUSH`/`SADD`/`ZADD`/`HSET`/`XADD`…), every value inside it byte for byte; §1.7 still
  holds: nothing is coerced, truncated or altered. `RESTORE` stays the default and is untouched.
  - **Choice (`route.go`)**: no config. `Sink.askRoute` sends every master a `RESTORE` with a payload
    that is not a DUMP payload (nothing can be written) and reads the reply; only a refusal of the
    *command* (`commandRefused`: NOPERM on the command, unknown/disabled command, also inside an
    EXECABORT) switches. OOM, READONLY, MISCONF, NOPERM on a key and network errors never do. The write
    commands are asked about queued in a MULTI that is DISCARDed; one every key needs being refused →
    pre-flight BLOCK. A refusal mid-run re-asks, switches and re-sends the batch; it never switches back
    without a restart.
  - **Read**: still `DUMP` (the sink decodes the payload, `rdb.go`), so one consistent read for any type
    and no new source grants; value + PTTL in one MULTI/EXEC where the source permits it
    (`engine.AtomicKeyReader`). An unknown payload type or bad checksum is an error, never a guess.
  - **Write (`rebuild.go`, `transactions.go`)**: one MULTI … EXEC per key (DEL, build in ≤1000-item /
    1 MiB commands, expiry), single-key so cluster-safe, no temp keys. A MULTI can't follow ASK: a key
    in a slot being moved is retried ~3 s, then reported and written on a later pass.
  - **Refused by name, never dropped** (rest of the batch is still written): module values; hash field
    TTLs below Redis 7.4 / Valkey 9; streams whose counters differ from their content (≥7.0 source)
    below 7.0; consumers with nothing pending below 6.2. **Not carried**: a stream consumer's idle /
    inactive times (no command sets them; WARN `redis.consumer_times` once per stream).
  - **Version gate relaxed to INFO on this route** (the target never parses the source's RDB; what it
    can't hold is refused per key), and **missing-module relaxed to WARN** (loading the module would not
    help without RESTORE, and Redis 8 always reports bundled modules, so a block would rule out every
    older target).
  - **Visible**: `engine.WriteRouter`/`WriteRoute`; `target.write_route` event,
    `replicare_target_write_route_info{sync,target,route}`, `validate`, `plan`, `status`, dashboard.
  - **Active-active needs RESTORE** (its Lua apply calls it): refused → pre-flight BLOCK.
- **Upserts = rolling `SCAN` reconciliation** — every streaming pass re-reads the present keys and
  RESTOREs them (idempotent → convergent). A **bounded pass-boundary state machine** holds the
  live per-shard SCAN cursor across ticks and emits one bounded batch per call: memory is
  **O(batch), never O(keyset)**. **The call after a pass ends returns an empty batch (the pass
  boundary)**, then the next call starts a fresh pass (fixed in 0.7.3: the finishing call used to
  reset and start the next pass at once, so a keyspace smaller than one batch never produced an
  empty batch and a "full pass" never visibly ended; the mesh tests' pass loop hung on it).
  **Active-active members must run the same Redis version** — a newer server's DUMP cannot be
  RESTOREd into an older one and a mesh replicates both ways (pre-flight refuses newer→older);
  the mesh tests run two/three logical DBs on one harness server.
- **Deletes = durable target-vs-source keyspace diff** (§3.3-aligned, the additive optional
  `KeyLister`/`KeyExister` seam, §8.1) — `SCAN` the target, `EXISTS`-check the source **master**
  (a lagging replica would cause false deletes), `DEL` the missing. Every sweep is a full diff, so
  it subsumes the copy→stream cutover orphan window and the restart case with no special-casing.
  **Delete latency is bounded by the sweep interval, not instant.**
- **Notification accelerator** (`InstallCapture`, off by default) — per-master `PSUBSCRIBE` to
  `__keyevent@<db>__:*` feeds a priority dirty-set drained ahead of the rolling scan; a
  subscription gap forces a full reconciliation. Lossy and never trusted.
- **TTL = relative by default** (skew-safe; `PTTL -1`→ no-expiry, `-2`/expired → delete-reconciled);
  `absttl` opt-in from server `TIME`. **Big keys**: DUMP-and-warn above a threshold, block loud
  above a refuse-cap (`MEMORY USAGE`); no incremental transport. **Cluster**: per-master SCAN +
  subscription + delete-sweep; DB 0 only. **Value reads** may use replicas; **delete detection may
  not**.

### 3.3 Delta sequencing & consumption (trigger CDC) — the dirty-key-set model

**The hazard we design around (commit-order ≠ assignment-order):** any value a trigger assigns
*inside* a transaction (a `nextval()` sequence, a `txid`, a timestamp) is fixed when the trigger
**fires**, but the delta row is only **visible** to the daemon when the transaction **commits** —
and transactions commit in a different order than they grab those values. So the naive design
(*"add `seq bigint`, read `WHERE seq > last_seq`, checkpoint `max(seq)`"*) is **broken**: a slow
transaction holding a lower seq that commits *after* the daemon's read is **skipped forever**.
This is why Postgres logical decoding uses commit-order LSN — which we don't have. Postgres'
true commit-order signal (`track_commit_timestamp`) needs a server GUC + restart, the same
privilege class we assume we lack. **Therefore a scalar high-water-mark cursor is never our
correctness mechanism** — only a lag/observability signal.

**The model we use (decisions):**

- **Delta table = a transactional *dirty-key set*, not an ordered log.** Because capture is
  PK-only and we re-read the current value at sync time, we only need to know a PK is **dirty**.
  Multiple changes to the same PK **coalesce** into one re-read (bounded work under churn). On
  re-read: row present → upsert; absent → delete (op type can be derived). Cross-PK ordering is
  irrelevant for convergence.
- **Consumption = set-difference against a per-target `track` table** (Bucardo model). Each pass
  processes `delta MINUS track` for a given target and writes track. An uncommitted delta isn't
  visible yet; a late-committing low-position row is simply "a delta not yet in track" → caught
  next pass, **never skipped**. This sidesteps the commit-order hazard entirely.
- **`track` (and `delta`) live on the *source* DB**, in the `replicare` schema. Consume +
  track-write + delta-purge happen in **one atomic source transaction**, keeping the delta
  lifecycle self-contained. (The external `StateStore` holds copy-progress, lag cursors, and the
  ownership lock — not per-row track state.)
- **Delete-by-`delta_id`, never by PK** — the read-and-clear race: while the daemon processes
  PK X (value V1), the source may UPDATE X→V2, inserting a *new* delta row. Each delta row has a
  unique `delta_id` (bigserial or `ctid`); the daemon deletes only the specific ids it observed,
  so V2's row survives and X is reprocessed → converges. Deleting "all deltas for PK X" would
  lose V2.
- **Crash safety / at-least-once without 2PC:** order is **read deltas → apply to target → only
  then write track / purge deltas on source.** A crash before the final step leaves deltas in
  place → reprocessed → idempotent re-read+upsert → harmless. (When the `StateStore` is the
  target DB, the track-write can even ride the apply transaction.)
- **Purge:** a delta row is deletable once present in **all** targets' track (fan-out safe), and
  **its track rows are deleted with it, in the same statement** (decision, from a production
  incident): a track row only matters while its delta exists and delta ids are never reused.
  Before this, track rows were never deleted, the track table grew by one row per change per
  target forever (7.8M rows / 752 MB on one busy table), and since the purge reads the track
  table it slowed to minutes per run and starved the source application of disk. Leftovers from
  older versions are swept by optional `engine.TrackSweeper` (rows below the oldest queued delta,
  per target, on the `(target, delta_id)` key, 10k ids per statement) **in a background goroutine
  on its own short-lived source connection, never inside a streaming pass** (decision, from a
  production incident: in 0.7.0 the sweep ran inside every `Purge`, i.e. every pass, and on a busy
  source with millions of leftovers each pass waited on large deletes; lag climbed and the
  read-order race below fired on every retry). `Syncer.OpenSource`; rounds every 10 min,
  `track.leftovers_removed` / `track.sweep_failed` events,
  `replicare_track_leftovers_removed_total{sync,target,table}` + a dashboard panel beside purge time. Each Postgres purge statement runs
  under a 30s `statement_timeout`; track tables get the delta tables' aggressive autovacuum; and
  `replicare_delta_purge_seconds{sync,table}` surfaces a slowing purge. MySQL does the same
  (select the batch's ids, then delete deltas + track rows in one transaction).
- **Purge waits for every consumer of the table on that source, not just the caller's target
  (decision, 0.7.5, from a confirmed data-loss bug).** One `Syncer` runs per (job, target), and each
  used to purge with only its own target, so with fan-out, two syncs on one database, a paused sync,
  or a 3+-node mesh, a slower/down/paused target lost changes silently (test: 9 of 10 rows). The
  daemon now computes `Syncer.PurgeTargets` per table (`daemon.purgeTargets`: every sync target and
  cluster edge in the config whose source has the same `config.ConnIdentity`, introspected with its
  own selection; paused jobs count only once they have state in the store) and the purge gates on
  all of them (`reseed.Deps.TargetsFor`). Retention may only sacrifice the caller's own target
  (`RetentionPolicy.Sacrificable`): another job's target may be mid-copy or paused and only its own
  syncer can reseed it. Consumers in a different config/daemon are not seen (documented).
- **`bigserial`/seq column:** kept for **lag metrics and ordering hints only**, never as the
  resume cursor.
- **Key lists in pieces (decision, 0.8.3, from a production stall).** Every statement over a list
  of keys or tables (re-read on the source, delete-absent on the target, MySQL track insert,
  verify's by-key look-up, size/row-estimate catalog look-ups; PG + MySQL) lists at most
  `engine.MaxKeysPerStatement` (500), via `engine.Pieces`. One statement per batch grew with
  `drain_batch`: PG failed to plan a row-value `IN` of ~10k three-column keys (54001 "stack depth
  limit exceeded"), MySQL caps a statement at 65,535 placeholders (1390), and every pass failed on
  that table. Statements in a piece run inside the same transaction where the old one did, so
  semantics are unchanged. MySQL apply staging gets an `INDEX rc_key` on the key columns
  (`stagingKeyIndex`, in the `CREATE TEMPORARY TABLE` since an `ALTER` would commit; skipped for
  TEXT/BLOB keys): the delete-absent `NOT IN (SELECT … FROM stg)` was O(n²) without it (30k
  changes: 94s → 2s). Tests drive 40k-key batches (and a 100k `drain_batch`) on a three-column key (`TestBigBatch*`).
- **A failing group doesn't stop the pass (decision, 0.8.3).** `streamOnce` used to `break` on the
  first component error, so one table's failure held up every component after it. Components are
  FK-independent, so with both endpoints up (`connsUp` on its own pairs) the pass carries on and the error names
  every failed group; a down endpoint still breaks at once (every group would fail). Backlog/lag
  gauges (`publishBacklogs`) are published when `Stream` starts and after a failed pass (source
  reachable), not only after a healthy one, and so is each applied table's last-applied stamp. `cutover` logs only a component whose phase changed.
- **Streaming monitor, cheap backlog, groups side by side (decision, 0.8.4, from a production
  catch-up).** Each pass read every delta table in full twice (`deltaBacklogByRel` in retention's
  `overCapTargets` and again for the gauges): 918k changes on one table, every pass, on a saturated
  disk; and the gauges/progress waited for a pass to end. Now (1) PG `deltaBacklogByRel` counts
  exactly only below `exactBacklogRows` (100k, by `pg_stat_get_live_tuples`); above, oldest = first
  untracked delta by `delta_id` (index walk), rows = live − this target's track rows,
  `DeltaBacklog.Estimated`; (2) `startMonitor` (when `OpenSource` is set) runs on its own source +
  sink every max(30s, 2× last round): `publishBacklogsFrom`, caught-up, `measureDBSizesOn`,
  `RefreshETAs`, and `logStreamProgress` every minute (applied counted live via
  `apply.WithAppliedHook`, "one running for N"); passes skip that work while `monitorOn`;
  (3) `drainComponents` runs components side by side over the apply pool (one pair each, a
  multi-table component also takes free pairs); pool of 1 = old sequential order; a failure with a
  dead pair stops scheduling, running ones finish; (4) no client-side context deadline on queries on
  streaming connections (pgx closes the conn on expiry): PG size/estimate reads use
  `inBoundedRead` (`SET LOCAL statement_timeout 30s`); `reconnectIfDown` before the first pass.
- **Skip empty queues; monitor rounds never cut short (decision, 0.8.5, from the same catch-up).**
  Every pass purged all 820 tables one at a time (lookup, retention check, begin/set/delete/commit:
  ~7 round trips each), and the drain and the monitor read every queue too: 3–4 min of each ~5 min
  pass went on empty queues, mostly network. Optional `engine.ChangePresence` (PG + MySQL:
  registry read + one flat `SELECT EXISTS(…), …` per 200 tables, never a deep UNION) says which
  queues hold a row; `reseed.Enforce` skips empty tables, `drainComponents` skips groups whose
  tables are all empty, `publishBacklogsFrom` reports zero for them. Equivalent by construction
  (nothing to apply/purge, zero backlog, can't be over a cap); a check that fails → everything
  runs. The monitor round has **no client deadline** (a 5-min one cut the first round short, the
  partial backlog was taken as whole, and pgx closed the conn); a cut round returns an error and
  `Telemetry.BacklogRound` samples the catch-up ETA once per **complete** round only;
  catch-up ETA window 30 min (passes apply in lumps longer than 10).
- **Operator reads survive a slow table (decision, 0.8.6, from production).** `status`/`verify`
  read every table over one connection per database with a per-read context deadline; on PG an
  expired deadline makes pgx close the conn, so one slow table (a 32 GB `count(*)`) failed every
  later one with `conn closed`. PG verify reads (`CountRows`, `Fingerprint`, every
  `engine.ChunkVerifier` method) run in `withQueryLimit`: a rolled-back tx with `SET LOCAL
  statement_timeout` = deadline − max(2s, 10%), so the **server** cancels (57014) and the conn
  lives; no deadline → runs directly. And `live` revives an endpoint after a failed read
  (`Enricher.revive`: HealthCheck, else Close + Connect) before the next table; one that can't be
  reopened stops only its own reads. The long-queue backlog estimate counts only track rows whose
  delta is still queued (leftovers from before 0.7.0 made it read low, then jump).
- **No command-wide deadlines in the CLI; paused syncs not read (decision, from production on
  0.8.6).** `status` ran every sync under one 30s context: the first sync's live reads used it up
  and the next sync's state-store read failed the whole command; `capture install` ran 820 tables
  under one 30s context. Now only connect/introspect and each individual read take
  `connectTimeout` (a var for tests); `status` reads each sync's state under its own limit and
  reports a failure per sync (`Report.Error`); `capture` installs under the signal context only.
  `status`/`verify` read only **enabled** syncs (`syncNames`; `--sync` names a paused one on
  purpose; a stderr note lists the skipped). `verify` on Ctrl-C stops at once
  (`VerifyReport.Interrupted`, no revive on a cancelled ctx, exit 130) and prints each table's
  result as it finishes (`VerifyOptions.TableDone`).

**Foreign keys on the target — dependency-ordered apply (decision):** since we apply coalesced,
otherwise-unordered batches, we **topologically sort by the FK graph**: **upserts apply
parent→child, deletes apply child→parent (reverse)**. This ordering is always complete because
apply is scoped to an **FK connected component** (see §8.1) — no edge crosses the unit boundary.
**Dirty-key queues are READ children first (reverse topo order), applied parents first (decision,
from a production incident).** The source enforces its FKs, so a parent's delta commits no later
than any child delta that needs it; reading the child queue first therefore guarantees every
parent a read child row needs is already visible when the parent queue is read. Read parents-first,
a parent+child committed between the two reads left the child in the pass without its parent →
23503 on the target, and on a busy source with long passes it recurred on every retry attempt
until the pass halted (`gatherWork`). It still happens for a parent beyond `drain_batch` (a deep
backlog) — the retry fallback covers that.
**FK cycles and self-references cannot be topo-sorted**, so a **retry fallback** is required: a
row that hits a transient FK violation stays dirty (its delta isn't tracked/purged) and is
retried on a later pass once its dependency lands. This keeps us correct and self-healing without
needing deferrable constraints or elevated target privileges.

### 3.4 Delta purge, retention & source bloat

The delta table is a **high-churn queue table** (trigger inserts + purge deletes) — a classic
Postgres bloat antipattern — and **we are writing it to a source we may not own**, so bounding our
footprint is a first-class concern, not an afterthought.

**Per-table delta tables (decision).** Each replicated table has its **own** delta table (and its
trigger writes only there). This isolates bloat and write contention per table, enables per-table
autovacuum tuning and per-table truncate/partition, and avoids the single-shared-table write
hotspot. (Track tables are per (target, table).)

**Purge mechanism (decision: batched DELETE + aggressive autovacuum, universal; partition+DROP
opt-in on PG≥10).**
- **Baseline (any version):** a throttled, **consumption-gated batched `DELETE`** removes delta
  rows once consumed by **all** targets (present in every target's track / below the min confirmed
  position across targets). Batched + rate-limited to bound transaction churn.
- **Aggressive per-table autovacuum** is set on our delta/track tables at capture-install time via
  owner-level `ALTER TABLE … SET (autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=…,
  autovacuum_vacuum_cost_delay=0, …)` — **no superuser, no global change**; keeps dead-tuple
  cleanup prompt without touching the source's global settings.
- **Optimization (PG≥10, opt-in):** **time-partitioned** delta tables purged by **`DROP`/`TRUNCATE`
  of fully-consumed partitions**. Reclaims space instantly, creates no dead tuples, and **dodges
  the `xmin`-horizon trap** (below). This is the real bloat-proof path where the source is modern.

**The `xmin`-horizon trap (documented risk).** Autovacuum cannot reclaim dead tuples older than the
source's oldest running transaction / held-back `xmin` (long analytics queries, idle-in-transaction
sessions, other slots — none of which we control). Under such conditions the batched-DELETE path
**can bloat regardless of our autovacuum settings.** The partition+`DROP` path avoids this; on old
sources we can only **monitor and surface it loudly** (see telemetry).

**Bounded retention + forced reseed (decision: configurable, bounded default).** A slow or down
target pins the queue (deltas can't purge until all targets consume) → unbounded source growth. To
protect the source: cap delta retention by **age and/or size**. A target exceeding the cap is
marked **"needs reseed"** — its track is reset and a full re-copy is scheduled on recovery — and
deltas beyond the cap are purged. Default **on** with configurable limits; trades a target re-copy
for a protected source. (Single-target is the same logic with one consumer.) Alternatives — pure
alert-only (risks filling the source disk) and hard-stop-the-sync — were rejected as defaults.
**Enforcement runs every drain cycle regardless of target health (M9):** retention purge and
reseed-marking are entirely source-side, so they must run *even when the target is down* — that is
precisely when an unowned source needs protecting. The streaming loop therefore enforces retention
on every pass whether or not the drain succeeded; the actual re-copy (which needs a live target) is
deferred to a healthy pass, so a stalled target bounds the source without blocking on recovery.

**Re-read load & the lag↔load tradeoff.** Consuming re-reads current values for dirty PKs; high
churn → more re-read SELECTs. **Per-PK coalescing** (one re-read per PK per drain pass) bounds it;
a **longer drain interval coalesces more (less source load) but raises lag.** Drain interval, batch
size, and re-read concurrency are configurable, defaulting to conservative source pressure.

**Telemetry (first-class).** Surface per (target, table): **delta backlog** (unconsumed rows/bytes),
**oldest-unconsumed delta age**, estimated **delta dead-tuple/bloat**, **purge rate**, and
**reseed events**. These are the headline signals for "is the source footprint healthy?"

**Target-unreachability must be loud across ALL three channels (decision).** When a target becomes
unreachable (or unhealthy) and its delta backlog starts growing, it must be reflected in **logs,
metrics, AND OTel traces** — not just one:
- **Logs (slog):** structured WARN→ERROR events on connection loss/recovery, with target id, error,
  and current backlog/age; escalating as the backlog grows and as the **retention cap** is
  approached (and a distinct event when a target is marked **needs-reseed**).
- **Metrics (Prometheus):** a target-reachability/up gauge, plus the growing **delta backlog** and
  **oldest-unconsumed-age** series per target — so alerts fire on both "target down" and "backlog
  climbing toward the cap."
- **Traces (OTel):** apply/drain spans for an unreachable target record the failure (span status =
  error, connection-error events/attributes) and carry backlog/age attributes, so the stall and its
  blast radius are visible in the trace timeline.

---

## 4. Initial copy & cutover

- **Triggers/capture are enabled FIRST**, so changes begin queuing into delta tables immediately.
- **Then** the daemon does a **chunked, parallel bulk copy** of each table (Postgres: `COPY`,
  chunked by PK ranges across a worker pool). **Within an FK component, tables are copied in topo
  order (parents first)** so target FK constraints hold during load; **distinct components copy in
  parallel** (see §8.1). Initial copy is chunked, **not** atomic.
- Because capture is already running and apply is idempotent (PK-keyed upsert, re-reading current
  values), **any change during the copy window reconciles automatically** when the delta queue is
  drained. **We do not require a frozen point-in-time snapshot.**
- This deliberately solves the **"the source is too large to snapshot"** problem: there is no
  single long-held snapshot/transaction; copy proceeds in chunks and deltas fill the gaps.
- After bulk copy completes, the daemon transitions the table to **streaming** (drain delta queue
  continuously).

**Skipping the initial copy (`skip_initial_copy`, decision, from a production cutover; Postgres +
MySQL, off by default).** The way back after a cutover is a sync from the new source to the old one,
which at that moment holds the same data, so the copy would rewrite every row for nothing. With the
option on, bring-up (after capture install) marks every table that **has not started copying**
(no progress, not needs-reseed) `Done` with **`CopyProgress.Skipped`** (state store v5,
`copy_progress.skipped`); everything downstream then treats it as an earlier run's finished copy (no
copy, no index deferral, no row estimate, straight to cutover). Correct only if the target matched
the source **when capture was installed** (operator: stop writes → `capture install` → resume
writes → start the sync), so the mark is not trusted: once every table's oldest queued change is
under a minute old, a background goroutine (`startSkipCheck`, own connections via the live verify
path, `daemon.skipCheck`) compares each skipped table with the source row by row (chunked verify +
re-check). Match → `Skipped` cleared (`copy.skip_check_ok`); difference → **ERROR**
`copy.skip_check_drift` with counts + keys, the table keeps streaming but stays marked (status
`skipped`, `replicare_copy_skipped_tables{check}`), re-checked on every start until a reseed copies
it; a check that can't run retries in 5 min. A sampled or target-less report never passes a table.
`verify: false` turns the check off (WARN at skip time); the check runs even after `enabled` is
turned off, for tables skipped earlier. Refused on Redis and on a mesh-member target. **The one-way
cycle check ignores paused syncs** (they move no data), so one config may hold `A→B` and `B→A` with
only one enabled — the cutover/failback layout; both enabled is still refused.

### 4.1 Chunked-copy mechanics

**Chunking (decision: keyset PK-range default, ctid fallback).**
- **Keyset / PK-range** is the default: cut the PK/unique key space into balanced `[lo, hi)`
  ranges and copy each range as `COPY (SELECT … WHERE <range>) TO STDOUT`. Works for any
  comparable key including **composite** keys via row-value comparison
  (`WHERE (k1,k2) > ($1,$2) ORDER BY k1,k2 LIMIT n` — old-PG-safe, uses the multicolumn index)
  and UUID/text/timestamp keys. **Resumable** (the cursor *is* a key) and robust to concurrent
  row movement (PKs are effectively immutable; PK *changes* are reconciled by the delta layer —
  see §3.1).
- **Boundary discovery:** an **index-only scan of the key column collecting every Nth key**
  yields balanced ~N-row ranges regardless of key distribution (cheaper and far less skew-prone
  than equal-width min/max splitting). Ranges are handed to a worker pool.
- **ctid / block-range fallback** (`ctid >= '(p,0)' AND ctid < '(q,0)'`, sized from
  `pg_class.relpages`): for pathological key distributions or very wide composite keys. ctid is
  unstable under concurrent writes — acceptable, since moved/missed rows are reconciled by deltas.
- **Storage-order copy (decision, 0.8.2, from a production migration; Postgres 14+, `copy_order`
  per sync, `auto` by default).** A keyset chunk reads its rows via the key index; when the heap is
  not in key order every row is a random read (production: a 32 GB table with PK
  `(underlying, snap_date, contract)`, `pg_stats.correlation` 0.07, copied at ~250 rows/s, ETA 2
  weeks, the source's disk saturated and app queries waiting minutes). `auto` reads a table in
  **block ranges** instead (`ctid >= '(a,0)' AND ctid < '(b,0)'` = TID Range Scan, PG14+; older →
  key order, never a seq scan per chunk) when it is ordinary (relkind `r`), ≥ 1 GiB, and
  `|correlation|` of the key's first column < 0.9 (no stats → key order); `storage` forces it on
  every ordinary table, `key` turns it off; MySQL/Redis/cluster edges/cyclic components: key order.
  Optional `engine.StorageOrderReader` (`StorageOrder`, `PlanStorageChunks`, `StorageFile`);
  `copy.copyTableStorage`. Chunks are ≥ 1024 blocks (8 MiB), sized by rows/page; last unbounded.
  Correctness: capture is on first, so a row that moves (UPDATE) was changed and is re-read by
  streaming; a row seen twice fails the direct load on its key → the chunk is re-loaded with merge
  (`copy.storage_chunk_retry`, 3 attempts, also covers a deadlock); a **rewrite** (VACUUM FULL,
  CLUSTER, pg_repack, TRUNCATE) moves rows without triggers, so `StorageFile` (relfilenode) is
  checked before every checkpoint and at the end — a change restarts the table from block 0 with
  merge (`copy.storage_rewritten`, ≤5 times, then loud). Progress (state store v8):
  `copy_progress.storage_order/block_watermark/rel_file`, **separate from the key `watermark`**,
  so an older binary reads a storage-order copy as not started and re-copies in key order (safe);
  every write sets all columns, so key-order and storage-order progress clear each other. A copy
  started in storage order keeps it (stats changes never flip it midway); a key-order copy in
  progress that now qualifies restarts in storage order (merge over the copied rows).
- **Native declarative partitions** are copied per-partition as a free chunking win when present.

**Wire format (decision: text/CSV default, binary opt-in).** Stream `COPY … TO STDOUT` (source)
→ `COPY … FROM STDIN` (target) piped via `io.Pipe` so a chunk never fully buffers. **Text/CSV is
the default** for portability across very different PG versions and custom types (old→new).
**Binary** `COPY` is opt-in when source/target versions are close (faster, type-exact, but
brittle across major-version gaps).

**Target load (decision: empty-target direct COPY, delete-range resume).**
- We **never touch the user's target constraints**, primary keys or unique indexes. **Plain
  (non-unique, constraint-free) target indexes are the one exception — see "Deferred target
  indexes" below** (decision reversed for plain indexes in 0.6.0, from a production migration).
- **Fast path:** direct `COPY FROM STDIN` per chunk; mark the chunk complete in the StateStore.
  **Resume without staging:** for any chunk not marked complete, `DELETE FROM target WHERE <pk
  range>` then re-`COPY`. Safe because during a table's initial-copy phase the target table is
  written *only* by the copier (delta apply for that table begins after copy completes), so
  range-delete + re-copy is exclusive and idempotent.
- **Merge path (auto when target non-empty / opt-in):** `COPY` into a `TEMP` staging table then
  `INSERT … ON CONFLICT DO UPDATE`. Privilege-light, idempotent, ~2× write amplification.
- **Cyclic components clear before reload (decision, from a production incident).** A cyclic
  component is one coarse resume unit, so every (re)start re-copies it from scratch. Merging over
  a previous unfinished attempt fails once the source has *moved a unique value between rows*
  (delete + re-create under a new PK with the same `(email, parent)`, or a swap): the upsert is
  keyed on the PK, so the stale target row blocks the new one (23505). So `CopyCyclicComponent`
  first **empties the component's target tables** when any holds rows — `TRUNCATE` if permitted,
  else one statement of data-modifying-CTE `DELETE`s (FK checks fire at statement end, so loops,
  `RESTRICT` and `NOT NULL` cycles are fine). Same principle as the chunk DELETE-range resume.
  **Skipped** (merge as before) for an **active-active member** (its rows are a peer's data) and
  when a **table outside the component references** it (would fail the FK or cascade into data
  we don't own). Postgres error messages now carry the DETAIL line (the offending key).
- **Cyclic copy: direct COPY into empty ranges, chunks over the idle pool (decision, from a
  production slowdown).** The NULL-then-fill copy used to stage every 50k-row chunk into a TEMP
  table and `INSERT … ON CONFLICT` it, on one connection — row-at-a-time inserts, and one disk read
  outstanding at a time once the target's indexes outgrew memory. Now a chunk whose key range is
  **empty on the target** (probed per chunk; the usual case after the clear above) is a plain `COPY`
  straight into the table (safe: only the copier writes a table during its initial copy), and only
  an occupied range (parent re-copy, mesh member, uncleared target) takes staging + upsert. A
  table's chunks, and its pass-2 fill, are shared out over the copy pool's other pairs
  (`engine.ParallelCyclicCopier`; the pool is idle because components copy one at a time). Tables
  still load one at a time in non-cyclic topo order. Parent re-copies from parallel chunks are
  serialized (mutex); a 40P01 deadlock on a chunk is retried. On error no new chunk starts and
  in-flight ones finish — never cancel a pgx query midway (it breaks the connection).
- **Live-source parent skew fetches only the referenced parent rows (decision, from a production
  slowdown).** A child chunk failing on a missing parent (23503) used to re-copy the **whole** parent
  table (and on a grandparent miss, restart that whole re-copy) — minutes per failed chunk on a big
  parent, and it could run out of retries and fall into the syncer's coarse retry, which clears and
  re-copies the whole component. Now `parentFetch` stages from the source only the parent rows the
  chunk points at (`(parentCols) IN (SELECT childCols FROM child WHERE <chunk range>)`, nested one
  level per hop for grandparents) and inserts **only the missing ones** (`ON CONFLICT DO NOTHING`;
  existing rows reach their current value through the delta queue). keepReal / keyless parents still
  fall back to the whole re-copy. The fetch **and the retried chunk read one source snapshot** (`inSourceSnapshot`:
  `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` on the chunk's source conn): the source enforces
  the FK, so every row the chunk holds in that snapshot has its parent in the same snapshot, and the
  retry succeeds first time — on a busy app the tail chunk otherwise kept catching a message for a
  conversation created after the fetch. A transient FK error is not re-run by `copyWhere`'s
  connection retry (re-running cannot help, and a target-side failure mid-COPY makes pgx close the
  source conn): it reconnects and returns at once.
- **Parent fetches never rewrite target rows, and a deadlocked chunk retries (decision, from a
  production crash).** The fetch for a **keepReal** (self-link-kept, one-statement) parent used to
  fall back to the whole-table staged **upsert**. Its `DO UPDATE` row locks on existing parent rows
  crossed the `FOR KEY SHARE` locks that parallel child-chunk `COPY`s take on the same parents (each
  child row's FK check) → 40P01, which the fix path did not retry → daemon exit → restart → the whole
  component re-copied. Now a keepReal parent is fetched like any other, **insert-missing-only**
  (`ON CONFLICT DO NOTHING`), but over the **whole table** in one statement (a new row may point at
  another new row of the same table; the self-FK is checked at statement end). Only keyless parents
  still use the whole re-copy. And a 40P01 anywhere in a chunk's load-or-fix loop
  (`copyRangeWithParentRetry`, `retryOnFK`) backs off and retries instead of failing the copy.

**Deferred target indexes (decision, from a production migration; Postgres, on by default).** A
large first copy into an indexed target spends most of its time maintaining every index row by row
(disk-bound once the indexes outgrow memory). So a Postgres sync takes each table's **plain**
indexes down **just before that table's copy** and builds them again **once the whole sync (per
target) is streaming**:
- **Scope:** plain indexes only (not PK, not unique, not exclusion, not behind any constraint, valid).
  **Never** on a target that is also an active-active member (unset → off there; explicit `true` →
  refused at load), never for a table the role doesn't own (`pg_has_role(owner,'USAGE')`; kept +
  `index.kept` WARN, copy just slower), never partitioned tables/partition indexes. A table is
  deferred whole or not at all. **Only a table the state store says is not copied** is deferred
  (decision, from a production review): a table whose copy progress can't be read keeps its
  indexes (it may be copied already — dropping would cost a full rebuild for nothing), and a cyclic
  component is deferred whole only when one of its tables is known not to be copied.
- **Durability:** the definition (`pg_get_indexdef`, tablespace, comment / CLUSTER / per-column
  statistics as follow-up statements, link flag) is written to the **state store**
  (`replicare_state.deferred_indexes`, v4) **before** the drop, and also logged in full
  (`index.dropped` carries the `CREATE INDEX` text) so a lost state store loses nothing.
- **Drop** = plain `DROP INDEX` with the same 2s `lock_timeout` + backoff + retry as capture install
  (never queue the app); a failed drop just leaves the index (copy slower).
- **Rebuild** = background goroutine started in `Syncer.Stream`, on **two dedicated target
  connections** (`Syncer.OpenSink`; one builds, one polls `pg_stat_progress_create_index`), one
  index at a time, **link-column indexes first** (FK child deletes), `CREATE INDEX CONCURRENTLY`
  with `statement_timeout=0`/`lock_timeout=0` and optional `maintenance_work_mem` /
  `max_parallel_maintenance_workers`; invalid leftovers dropped first; a valid same-name index =
  done; `ANALYZE` per table when its last index is back; failures retried after a minute. It runs
  whenever unbuilt rows exist, **even if the setting was since turned off**. A reseed defers again
  and kicks the rebuilder after; `Syncer.indexMu` keeps a drop from racing a build.
- **Way out:** `replicare indexes restore <config>` (refuses while a daemon holds the sync's lock);
  `status` warns while any are missing; the blank-slate runbook restores before dropping the store.
- **Observable:** `replicare_deferred_indexes{,_built}`, `replicare_index_build_info`,
  `replicare_index_build_phase_progress_ratio`, `index.*` events, dashboard "Index rebuild" row.
- **Privilege:** needs table **ownership** on the target (or membership of the owner role);
  documented as optional (§12). Config: neutral `defer_indexes: {enabled, maintenance_work_mem,
  parallel_workers}` per sync; Postgres-only (explicit `true` on another engine is refused). MySQL
  can implement the same `engine.IndexDeferrer` later.

**FK components (decision: parents-before-children, direct).** Within a component, copy tables in
**topo order (parents first)** so live target constraints hold during load; **chunks within a
table run in parallel, and distinct components run fully in parallel.** Lower peak disk than
stage-all. **Cyclic / self-referential FK initial copy (decision):** handle by case, never by
touching target constraints —
1. **Nullable** cyclic/self-ref FK → **NULL-then-fill two-pass**: insert rows with the FK column(s)
   NULL, then a second pass `UPDATE`s them to the real values once all rows exist.
2. **DEFERRABLE** cyclic FK (nullable or not) → load the component inside one transaction with
   `SET CONSTRAINTS … DEFERRED` (this *defers checking* within the txn; it does **not** alter the
   constraint and needs no special privilege).
3. **`NOT NULL` + non-deferrable** cyclic FK → genuinely unloadable row-by-row without disabling
   constraints (which we won't do). **On Postgres, pre-flight detects this and fails loud**,
   instructing the user to make the FK `DEFERRABLE` or break the cycle. We never insert NULL into a
   `NOT NULL` column and never corrupt.
During *streaming*, the §3.3 retry fallback remains the cyclic-dependency mechanism.

**Exception to case 1 — a link column that cannot be emptied (decision, Postgres).** Emptying a
link column (case 1) is only safe if rows that differ *only* by that column stay distinct once it
is NULL. That is false when the column sits in a unique index where empty values count as equal:
a `UNIQUE … NULLS NOT DISTINCT` index (PG15+), or any unique index with an expression (e.g.
`COALESCE(parent, 0)`) or a `WHERE` filter (conservatively). Example: `UNIQUE NULLS NOT DISTINCT
(email, parent)` lets two child accounts share an email under different parents; with `parent`
emptied they become duplicates and the load fails with a duplicate-key error. An ordinary unique
index (NULLs distinct) is fine and keeps the normal two-pass. Detection reads the unique
**indexes** (`pg_index` + `pg_depend`), not just constraints — a bare `CREATE UNIQUE INDEX` throws
the same error — and checks **both source and target** (the target's index is the one that
fires). The schema is never changed; the handling depends on the shape of the loop:
- **Self-reference** (the table points at itself): that column is **kept at its real value** and
  the table is loaded in **one statement** (one `COPY` into an empty target; otherwise one
  staged `INSERT … ON CONFLICT`). A non-deferrable FK is checked at the **end of a statement**, so
  a child row arriving before its parent inside the same statement passes. Because a unique index
  *is* checked row by row, the staged path inserts rows that already exist on the target first
  (`ORDER BY EXISTS(…) DESC`), so a retry over left-over rows cannot clash. Other cyclic columns
  of the same table (links to *other* tables in the loop) still use the two-pass. **Streaming**
  keeps the self-link at its real value too (it is not emptied on new rows); a child that arrives
  before its parent is caught by the normal retry. **Cost:** such a table is copied in one
  statement — unchunked, no parallelism within it, one resume unit — and Postgres queues one FK
  check per row until the statement ends (memory grows with the table). Acceptable for the usual
  account/category-tree tables; a very large one is a known limit.
- **Loop across tables:** one statement cannot load two tables, so there is no safe order without
  emptying the column. **Pre-flight blocks the sync** and asks for the FK to be made `DEFERRABLE`
  (case 2), exactly like case 3. Nothing is loaded wrong.

**MySQL exception (engine-specific, decided in the MySQL plan MM4b; overrides case 3 above for
MySQL only).** InnoDB has **no `DEFERRABLE` constraints**, so case 2 does not exist and case 3's
"defer or break the cycle" instruction has no `DEFERRABLE` escape hatch — refusing all `NOT NULL`
cyclic schemas would bar common MySQL designs. MySQL therefore loads a `NOT NULL` cyclic component
with **`SET FOREIGN_KEY_CHECKS=0` scoped to the load transaction, paired with a MANDATORY PRE-COMMIT
orphan-verification**: after the load, re-enable checks and run an orphan anti-join over the
component's FK edges *inside the still-open transaction*; **any dangling reference rolls the whole
load back with a loud error, so nothing referentially broken is ever committed.** `FOREIGN_KEY_CHECKS=0`
never re-checks on its own (strictly weaker than Postgres deferral, which aborts at COMMIT), so the
pre-commit verification is what restores the loud-before-corrupt promise (§1.7) and is **not optional**.
The `FOREIGN_KEY_CHECKS=0` window is session-local, does not alter the constraint, and is discarded
with the pinned connection. Postgres behavior (case 3, fail loud) is unchanged.

**MySQL streaming apply uses the same mechanism (decided in MM5b).** The generic "streaming → §3.3
retry fallback" note above holds for **acyclic** MySQL components (a transient FK violation, errno
1451/1452, is mapped to a transient error and the identical pass is retried once its cross-pass
dependency lands). It does **not** hold for a MySQL **cyclic `NOT NULL`** component: the neutral
per-pass apply is all-or-nothing, so a mutual cycle throws 1452 on every identical retry → thrash.
So MySQL's component `ApplyTx` runs a **cyclic** drain pass under `SET FOREIGN_KEY_CHECKS=0` with the
**same pre-commit orphan-verification** as initial copy — re-enable checks, anti-join over the
**whole component's** FK edges (not just the pass's dirty tables, since a delete under checks-off can
strand a non-dirty child) inside the open transaction, loud-halt + rollback on any orphan. The
cyclic flag is threaded from the FK-component layer into `BeginApply`; Postgres ignores it (its
`SET CONSTRAINTS ALL DEFERRED` already covers cycles). Acyclic MySQL components keep checks ON.

**Documented defaults (not separately decided):**
- **Per-chunk progress in the Postgres StateStore:** a completed-range watermark plus a sparse set
  of out-of-order completed ranges, so restarts skip finished chunks.
- **Polite-client throttling:** configurable `max_source_connections` / `max_target_connections`,
  chunk size (rows), and concurrent-chunk caps — we may not control the source, so default to
  conservative source pressure.

### 4.2 Type fidelity & faithful transport

**Governing principle (§1.7): replicare is a faithful transporter, not a type translator.** It
moves values verbatim and lets Postgres validate; it never coerces, truncates, casts, repairs, or
otherwise transforms data. **No value-transform capability exists in the product — not even as an
opt-in.** This applies to *both* the initial-copy path and the delta-apply path.

**Verbatim text transport.** With text `COPY`, each value is rendered by the **source** server's
output function and parsed by the **target** server's input function — we are a pipe, never an
interpreter. For the vast majority of types (int, numeric, text, bool, uuid, json/jsonb, arrays,
ranges, inet, …) the text form is **stable across versions and lossless**. If the target can't
parse a value, it errors — the loud failure we want (see error policy below), never a corruption.

**Canonicalize the session, never the data.** A few types have text output that depends on
session GUCs. We pin these on **every source-read and target-write connection** — all are
session-level `SET`s requiring **no special privileges**, and they change *formatting only*:

| GUC | Value | Why |
|---|---|---|
| `DateStyle` | `ISO, YMD` | Unambiguous date text + input order (kills MDY/DMY ambiguity) |
| `TimeZone` | `UTC` | Deterministic `timestamptz` render/parse |
| `extra_float_digits` | `3` | **Critical for old sources (<12):** round-trippable `float4`/`float8`; else precision loss |
| `IntervalStyle` | `postgres` | Stable `interval` text |
| `bytea_output` | `hex` | Consistent `bytea` text (target input accepts both regardless) |
| `client_encoding` | `UTF8` | Well-defined transcoding across DB encodings; invalid bytes → loud error |
| `lc_monetary` | pinned | `money` output is locale-dependent — **warn against `money`**; pin if present |

**Format = text, not CSV** (CSV conflates empty-string vs `NULL`; text's `\N` is unambiguous).

**The delta-apply path must be as faithful as copy.** Re-read→upsert could lose fidelity if values
round-trip through Go's type system in the driver. To preserve the "Postgres parses, we don't
interpret" guarantee, **delta apply also moves values as text** — preferred mechanism: `COPY` the
re-read rows (text) into a `TEMP` staging table, then `INSERT … ON CONFLICT` from it (deletes by
key). This reuses the identical faithful transport; delta batches are small (churn/pass) so
staging overhead is modest. (Alternative: text/simple-protocol parameterized upserts.)

**Anti-breakage mechanics (these are NOT transforms — they're about *which columns* and *how to
address* them, never about altering values):**
- **Explicit, name-matched column lists** — never positional `COPY`. Match source↔target by column
  **name**; reconcile added/dropped/reordered columns explicitly.
- **Exclude `GENERATED … STORED` columns** from the insert list (target regenerates them).
- **Identity columns:** use `OVERRIDING SYSTEM VALUE` so source key values carry over.
- **Never install/alter target types, extensions, or enum labels** — missing ones fail loudly;
  the pre-existing target schema is the user's responsibility.
- **Collation note:** differing text collations affect only read-side chunk ordering, not
  correctness (we apply by exact key).

**The target's own triggers never fire on replicare's writes (decision, 0.7.5, from a production
migration; Postgres, on by default, `target_triggers`).** A target trigger (version/audit row on
insert, `updated_at` stamp, append-only guard) re-does on the target what the source's trigger
already did and replicare copies — duplicate version rows (23505 on the copy), changed values, or
refused writes — so it breaks faithful transport. Before anything is written, each bring-up
(`pipeline.guardTargetTriggers`, optional `engine.TriggerGuard`): ordinary (`O`) triggers are
skipped by **replica mode on replicare's own target connections** (`session_replication_role =
replica`, re-applied on reconnect) when the role may (superuser / rds_superuser / PG15+ `GRANT SET
ON PARAMETER`) and the target holds none of replicare's own capture triggers on those tables (a
chain middle, whose capture must see the writes) — nothing on the target changes; triggers that
still fire (`A`, `R` in replica mode, all without it) are **switched off**, mode saved first
(`replicare_state.disabled_triggers`, state store v6), 2s lock wait + retry like capture install,
`trigger.switched_off` logs the restore statement. Back on (in the saved mode): daemon start with the
sync **paused** (unless another running sync in the config writes to that DB), `replicare triggers
restore`, or the setting turned off. Not owned → refuse the start, listing statements. Side effect
of replica mode (as with PG's own replication): target FK checks and cascades don't run for
replicare's writes. Never on a mesh member. MySQL: no equivalent; triggers fire (documented). Copy
errors now carry the PG DETAIL and CONTEXT lines (`withPgDetail`).

**Checks repair what they find (decision, 0.8.0, from a production migration).** The after-catch-up
check (`Syncer.startSkipCheck`/`runSkipCheck`, chunked verify via `daemon.skipCheck` with
`VerifyOptions.CollectKeys`) no longer only reports drift: every still-differing key is queued on the
source as a change (optional `engine.KeyRequeuer`, PG + MySQL: insert into the table's delta table
as 'U'), so streaming re-reads and rewrites it (present → upsert, absent → delete), and the table is
compared again after `repairWait` (1 min) until it matches; ERROR (`*.drift`) only when the
difference fails to shrink for 3 rounds (the target refuses the rows) or nothing can requeue. It
covers skip_initial_copy tables and **pending checks** (`replicare_state.pending_checks`, state store
v7): the first start that holds a target's triggers back (`replicare_state.trigger_guard`, cleared when
`target_triggers` is off) marks every table with copy progress, if any app trigger would have fired
in an ordinary session (`pipeline.planTriggerChecks`). The check is wired on every one-way sync;
`skip_initial_copy.verify: false` only drops skipped tables from it.

**The regular check (decision, 0.10.0, from production; PG + MySQL, on by default, `check:`).**
Lag/ETA prove streaming is current, not that rows already wrong match. So once a target has
caught up, `Syncer.startRegularCheck` (`pipeline/regular_check.go`) compares **every** table with
the source (same `Syncer.SkipCheck` path = chunked verify on own connections), one table at a
time, each `check.interval` (24h) after its last comparison, and repairs like the one-time check
(requeue → re-compare after `repairWait`; ERROR `check.drift` only when 3 rounds don't shrink it).
Progress per (sync, target, table) in the state store (`replicare_state.table_checks`, v9: result,
rows_different, checked_at, confirmed_at, due_at), so a restart carries on (never-checked first,
then soonest due). Paced: `Syncer.checkMu` serialises it with the one-time check (which keeps its
tables via `oneTimeCheck` until each matches), it waits while `lagOK` is false (oldest queued
change ≥ 1 min, set by monitor/pass), and verify's pause. **Off on a mesh-member target** (explicit
true refused) and on Redis; **both checks skip tables another job in the config writes to on the
same target DB** (`daemon.sharedTargetTables`, `Syncer.CheckShared`: their rows look extra →
repair would delete them). Metrics `replicare_table_check_info{state}` (one series per table),
`_last_ok_timestamp_seconds`, `_rows_different`, `replicare_check_rows_requeued_total`,
`replicare_check_ranges_narrowed_total`; event `check.round_done`; dashboard "Data match" row;
`status` `data match` line (state store only).
**Verify splits a slow range (0.10.0):** a read stopped by the server's time limit is marked
`engine.ErrQueryTimeout` (PG 57014 in `withQueryLimit`; MySQL 3024 via `timed`, whose
`MAX_EXECUTION_TIME` now ends max(2s, 10%) before the deadline), and `live.verifyChunked` retries
the range at half the rows (down to 1; grows back ×2 after a range under ¼ of the limit); the
re-check by key halves its batch the same way. Only a single row over the limit fails the table
(production: `backtest.runs`, ~270 KB/row, 1,000 rows > 30s, never checked).

**Pre-flight compatibility check (decision: block on incompatible, warn on risky).** At sync start,
introspect and classify every source↔target column pair: **identical** / **safe-widening** (ok),
**risky/lossy** (e.g. `int8→int4`, `varchar(50)→varchar(30)`, `timestamp→timestamptz`) → **warn**,
**incompatible or missing type/extension** → **error, refuse to start.** Turns mid-stream failures
into an upfront, actionable report.

**Runtime error policy (decision: halt, loud, observable).** If the target rejects a value at
apply time (type/constraint error), **halt the affected sync/table/component** with error logs +
telemetry and require operator intervention. Nothing is skipped, guessed, or repaired. The
offending row stays **dirty** (its delta is not tracked/purged) and re-applies automatically once
the cause is fixed. No quarantine/dead-letter in v1.

---

## 5. Delivery semantics

- **At-least-once + idempotent apply.** *(Decision.)*
- Applies are **idempotent upserts** keyed on PK (target Postgres uses `INSERT ... ON CONFLICT
  ... DO UPDATE`) and **deletes by PK**.
- **Checkpointed progress** means a crash safely replays from the last confirmed cursor; replays
  are harmless because applies are idempotent.
- Deltas are applied in **batches** for throughput.

---

## 6. Topology — always a user choice

Replication topology is **configured by the user**, never hardcoded:

- **Default / common case: single source → single target.**
- **Supported: fan-out — one source → multiple targets** (per-target cursor tracking in the
  track/cursor mechanism).
- **Shipped: multi-master / active-active** (bidirectional full mesh) for **Postgres, MySQL,
  and Redis** — a `clusters:` block of peer `nodes:`, zero-config **HLC last-write-wins**
  conflict resolution over a hidden `(hlc, node_id)` version register (a `replicare`-schema
  side table on PG/MySQL; a parallel metadata keyspace on Redis, since Redis is
  capture-less), loop suppression, and GC'd tombstones. See `.sisyphus/multi-master-design.md`
  (MM3–MM6). HA leader election (MM8) is still deferred.
- **No node-wide clock row on the write path (decision, 0.9.0, from a production review of a
  4-node plan; PG + MySQL).** The capture trigger used to tick `hlc_state` (`UPDATE … WHERE id = 1`) on
  every captured row, so the row lock serialised every application writer on the node until
  commit, let a long transaction block all writers, created new deadlocks, and made replicare's
  apply (`hlc_observe`) contend with the app. Now: (1) **per-key order comes from the key's own
  register row** — the trigger's register upsert keeps the larger version, `(new) > (stored)` →
  new, else `(stored.phys, stored.log + 1)` (PG `INSERT … AS rc_reg … ON CONFLICT DO UPDATE` with
  CASEs on the old row; MySQL `ON DUPLICATE KEY UPDATE` assigning `rc_hlc_log` first, then
  `rc_hlc_phys = GREATEST(…)`), so a local write always beats every earlier version of that key
  (same ms, clock stepped back, or a peer's version applied there); same-key writers are already
  serialised by the user row lock. (2) **`hlc_state` is a read-only floor for the app**: PG
  `replicare.hlc_now()` (new; one plain `SELECT`, returns phys/logi/node) and MySQL's inline trigger
  read return max((wall ms, 0), (floor.phys, floor.log + 1)). PG `hlc_tick()` is **kept unchanged**
  for trigger functions from older versions (their unconditional stamp needs a strictly increasing
  tick) until the next capture install replaces them. (3) **Only replicare raises the floor**:
  the apply records the max staged version and raises the floor (only if greater; MySQL reads it
  first, since InnoDB locks a row found by key even when the rest of the WHERE is false) as the
  **last statement before COMMIT**, so the holder never waits on anything after taking the lock;
  and the tombstone GC raises it to the largest version it removes (PG: same statement via a
  data-modifying CTE; MySQL: just before the delete), so a re-created key still beats its GC'd
  tombstone. **Trade-off:** versions of *different* keys are no longer strictly ordered (equal in
  one ms; a clock step back can order a later write to B below an earlier one to A) — harmless,
  nothing compares versions across keys (LWW, GC and the floor's max are per key or a max). Floor
  semantics are compatible with the old clock row, so no migration. Tests: `mesh_lock_test.go`
  (PG, on 9.6 and 17) / `mesh_lock_integration_test.go` (MySQL, 5.7 and 8.4). Redis was never
  affected (per-key register in its metadata keyspace, no shared clock).

For one-way replication the source is authoritative (target rows are overwritten/deleted to
match). Active-active resolves concurrent same-key writes by HLC last-write-wins (no user
schema change, no priority-fencing in v1); the policy interface stays open for a future
custom resolver.

**Single-engine syncs — never cross-engine (decision, permanent).** A sync replicates within one
engine only: a Postgres source goes to Postgres target(s), MySQL→MySQL, Redis→Redis. **We never do
cross-engine replication** (e.g. Postgres→Redis). This is a direct consequence of faithful
transport (§1.7): cross-engine would require value/semantic mapping, which we will not do. The
engine is therefore effectively a property of the whole sync; config validation enforces that a
sync's source and all its targets share the same engine.

---

## 7. Schema management — data-only

- **The target schema is assumed to pre-exist.** *(Decision.)* The user creates/migrates target
  tables with their own tooling; `replicare` replicates **data only**.
- **No live DDL replication** in v1. Source schema drift is an operational concern handled by
  re-sync, not by automatic DDL propagation.
- We still **introspect** the source (columns, PK/unique keys, types) to build correct copy and
  apply statements and to validate that the target is compatible.

---

## 8. Process & concurrency model

- **Single long-running daemon** managing **multiple named "syncs"** (a sync = one source → one
  or more targets, with its table selection and tuning). *(Decision.)*
- Each sync runs **goroutine worker pools** for parallel per-table initial copy and parallel
  delta apply.
- One binary, one process, **central observability** across all syncs.
- (Bucardo-style separate controller/worker *processes* were considered and rejected as
  non-idiomatic for Go.)

### 8.1 FK components as scheduling & consistency units

A **sync** is the *user-configured* job (a table selection + source + targets + tuning, with its
own ownership lock and cursor namespace). The **table group** is an *engine-derived* unit: within
each sync, the engine auto-partitions the selected tables into **FK connected components**.

- **Discovery:** build the FK graph (edge = child→parent FK) from **source** catalogs
  (`pg_constraint` / `information_schema`; privilege-light, read-only, works on old servers),
  **over the selected tables only**, treat it as **undirected**, and compute connected
  components. *(Decision: automatic by default.)*
- **Why components are the right unit:** no FK edge ever crosses a component boundary, so
  (a) intra-component **dependency ordering is always complete** (no child stranded from its
  parent), and (b) **distinct components are referentially independent → safe to copy/stream
  fully in parallel.** Components are also the natural progress/lag reporting unit.
- **Ordering within a component:** **upserts apply in topo order (parent→child); deletes apply in
  reverse (child→parent).** Cycles/self-references can't be topo-sorted → handled by the **retry
  fallback** (see §3.3). Initial copy loads a component in topo order (parents first).
- **Streaming apply granularity (decision, refined):** the driving reason **per-table** apply
  exists is that per-table dirty-key batches are cut by each table's *own* delta_id sequence, so a
  child can reference a parent whose delta sits in a **different batch** (a PK-change cascade — e.g.
  a renamed SKU — is the canonical case). A standard target FK is **non-DEFERRABLE**, so
  `SET CONSTRAINTS ALL DEFERRED` is a no-op and the check fires immediately; applying the whole
  component in **one transaction** would then roll the parent back with the transiently-blocked
  child and **livelock** (the same split re-reads forever). Committing **per table** lets the parent
  advance through its own delta queue and the blocked child resolve on a later pass. This holds for
  **both** acyclic and (nullable) cyclic components:
  - An **acyclic** component applies **per table in its own committed transaction**, in two
    FK-ordered phases — **all upserts parent→child, then all deletes child→parent.**
  - A **cyclic** component whose cycle-closing FK columns are **nullable** (the common real-world
    case) applies **per table with NULL-then-fill** — the streaming analogue of the cyclic initial
    copy (§4.1): **phase 1** upserts every table with its cyclic FK columns loaded NULL (parents→
    children, each committed — breaking the cycle so a non-DEFERRABLE check passes, while non-cyclic
    cross-batch deps still resolve by per-table progress); **phase 2** deletes absent (children→
    parents); **phase 3** fills the cyclic FK columns from staging (once every referenced row is
    present). A table is confirmed only after **all** its applicable phases commit. This is the
    Postgres path (`NullFillCyclicSink` / `CyclicFiller`); it needs **no** `DEFERRABLE` FK.
  - The **single-component transaction** path remains only where per-table NULL-fill does not apply:
    an **all-DEFERRABLE** cyclic component (Postgres `SET CONSTRAINTS ALL DEFERRED` genuinely defers
    the cycle) and **MySQL** cyclic (`FOREIGN_KEY_CHECKS=0` + whole-component pre-commit verify).
  In every per-table case the target is still referentially consistent at **pass end** (the phases
  are FK-ordered), but a **parent advances even when a child in the same pass transiently can't
  apply**; a transient FK leaves the table fully dirty for the next pass and the caller
  (`DrainComponentRetrying`) retries. **Scope clarification:** the unit is *the changes in one
  pass*, **not** all rows of the component — so per-pass work scales with **churn per pass**, not
  table size, and stays bounded (no unbounded re-read). **Initial bulk copy is NOT atomic** (it is
  chunked); per-component atomicity is a *streaming* guarantee only, and only on the
  single-transaction paths above.
- **Giant-component problem (must handle):** real schemas often connect almost everything through
  hub tables (`users`, `tenant`, shared lookups), collapsing most of the schema into one giant
  component and erasing parallelism. *(Decision: auto-group by default, but emit a loud warning +
  telemetry when one component dominates the selection, and allow config override — force-split
  hints, or treat the whole selection as a single ordered group.)* Note the giant component also
  makes per-component transactions larger — another reason to surface it.
- **Selection interaction:** components are computed over **selected** tables only. **Warn on FK
  edges pointing to excluded/unreplicated tables** (dangling references — the target must already
  satisfy those parents or apply will fail). Ordering is derived from the **source** FK graph; if
  the target's constraints differ, the retry fallback (§3.3) covers the mismatch.

---

## 9. State storage

The daemon's own operational state — per-table initial-copy progress (which PK-range chunks are
done) and per-target cursors (last confirmed delta sequence per table per target) — is **small,
strongly-consistent, and checkpoint-heavy** (cursors update every applied batch and must be
crash-atomic). It is **not** bulk data.

**Decisions:**
- State lives behind a **pluggable `StateStore` interface**.
- **v1 ships exactly one backend: Postgres.** *(Decision.)* A dedicated schema on a user-pointed
  Postgres database — which may be the **target**, the **source**, or a **separate** Postgres.
  This was chosen over embedded BoltDB/SQLite because an embedded file pins the daemon to local
  disk, which is hostile to Kubernetes (forces a `StatefulSet` + PersistentVolume just to hold a
  few KB, and blocks clean reschedule/scale). Postgres is **zero new infrastructure** (we already
  speak it), works in K8s as just a connection string, gives **transactional checkpoints**, and
  has a Bucardo precedent (central Bucardo Postgres DB).
- **Embedded (BoltDB/SQLite), etcd, and cloud KV (e.g. DynamoDB) are deliberately deferred** —
  addable later via the same interface if a use case demands them.
- **Redis reuses this Postgres StateStore with NO new code** (plan RM3), overloading the neutral
  vocabulary: `TableRef` → a replication *unit* (`redis.db<N>`), key-glob selection, and **coarse
  checkpointing** — a Redis unit's SCAN snapshot is atomic, so `CopyProgress.Watermark` stays nil
  and completion is a single `Done` flag (a SCAN cursor is not durably resumable; a restart
  re-SCANs from cursor 0, idempotent). **Documented wart: a Redis → Redis sync STILL requires a
  Postgres state store** (v1's only backend) even though no data touches Postgres — see
  `docs/redis-statestore.md`.

**Ownership locks never use pool connections (decision, 0.10.4, from production).** `Store.Acquire`
opens a dedicated `pgx.Conn` per lock (closed on release, which also drops the lock); it used to hold
a pooled connection for the sync's lifetime, so N syncs on a pool of N (pgxpool default
max(4, NumCPU)) starved the pool and every state-store call hung for ever, silently, with no
health-check failure. The pool's MaxConns is floored at 10 (`minPoolConns`).

**Concurrency / ownership:** v1 runs a **single active daemon per sync** — Kubernetes restarts it
on failure (e.g. `Deployment` replicas=1 or a `StatefulSet`); the external Postgres state store
lets a restarted/rescheduled pod resume cleanly from the last checkpoint. **HA (active/standby
with leader election) is deferred**, but the `StateStore`/ownership interface must be designed so
leader election can be added later **without a redesign** — the natural mechanism is
`pg_advisory_lock` (a replica acquires the per-sync advisory lock; others stand by), with
cursor-ownership fencing. Do not paint us into a corner that precludes this.

**Bonus property:** because state is in Postgres, when the state store *is* the target database a
cursor advance can ride in the **same transaction** as its apply batch — yielding effectively
exactly-once apply per batch on top of our at-least-once design.

**Do not conflate two different things on the source:** the **delta and track/cursor tables for
trigger CDC necessarily live on the *source* database** (that is where triggers write). The
`StateStore` above is the *daemon's own* operational state (which syncs exist, how far each has
progressed). They are separate concerns even if both happen to be Postgres.

---

## 10. Observability (first-class)

All four are in scope:

- **Prometheus metrics** — `/metrics` endpoint: throughput (rows/s), replication lag, delta
  queue depth, rows copied / total (per table), errors, current phase, per-target cursor age,
  **per-target reachability/up gauge**, **delta backlog & oldest-unconsumed age**.
- **OpenTelemetry** — traces + metrics via OTLP (works with Honeycomb, Tempo, etc.).
- **Structured logging** — Go stdlib **`log/slog`** (JSON/text, leveled, rich context fields).
- **Health/status HTTP API** — live status: phase (initial-copy vs streaming), per-table
  progress %, lag, last error — for dashboards and a CLI `status` command.

**Target unreachability + delta growth is a cross-channel signal (decision).** When a target goes
unreachable and its delta backlog grows, it must be visible in **logs, metrics, AND OTel traces**
simultaneously (see §3.4 for the per-channel breakdown): escalating slog WARN→ERROR with backlog
and proximity-to-retention-cap; a reachability gauge plus climbing backlog/age series; and drain
spans marked error with connection-error events and backlog/age attributes. A degrading target
must never be visible in only one channel.

Treat lag, queue depth, per-table progress, **target reachability, and delta backlog** as the
headline signals.

**The initial copy must be visible too, not only streaming (decision).** From bring-up the daemon
publishes every table's phase (`replicare_table_phase_info`, one series per table), source/target
up and sizes, and a per-table **rows-to-copy estimate** from the source's own statistics (optional
`engine.RowEstimator`: PG `reltuples`, MySQL `TABLE_ROWS`; no scan). **Rows copied** are counted
when committed on the target, on every copy path including the cyclic component copy (a retried
chunk counts once; parent re-copies for live-source skew and the cyclic-column fill pass do not
count). The shipped Grafana dashboard keys its sync/table filters on `replicare_table_phase_info`
— filters fed by streaming-only metrics left every panel empty during a copy.
**ETAs are computed in the daemon, not in PromQL (decision).** `replicare_initial_copy_eta_seconds{sync}`
(work left ÷ the rate it got done over a 10-minute window; **work is weighted by table size** where the
source implements optional `engine.TableSizeEstimator` — PG heap+TOAST via `pg_relation_size`, MySQL
`DATA_LENGTH`, no indexes — as `size × share of estimated rows still to copy`, else plain rows. Rows
alone misled in production: a fast run of small `CreditTransaction` rows said 28 min with 67 GB of
`Message` still to go)
and `replicare_catchup_eta_seconds{sync,target}` (backlog ÷ its shrink rate over the window; `0` when
nothing has waited over a minute, so a steady small backlog is "caught up"). `-1` = not moving
(no copy progress / backlog not shrinking / target down); no series = under a minute of history.
The window ends *now*, not at the last update, and `RefreshETAs` runs on the copy's size ticker, so a
stall shows. A table's phase flips to `streaming` at its component's cutover, so finished tables
leave the copy ETA. Dashboard stat panels show them as durations with value mappings.
**The link-filling pass counts as copy work, and copy stages are logged (decision, from production).**
A cyclic table's pass-2 fill used to be invisible: rows-copied hit 100%, the ETA said nothing, and
nothing was logged, while the pass rewrote 56M `Message` rows. Now the copier reports it through
`engine.CyclicCopyProgress` (`FillPlanned` before pass 1, `FillStarted`/`Filled`/`FillDone`), the
ETA work counts a fill table twice (copy + fill, same weight), `replicare_initial_copy_progress_ratio`
(same measure, capped under 1 until every table streams) drives the overall panel, and
`replicare_link_fill_rows_total/_target` feed a per-table bar gauge. Syncer events
(`copy.component_started`, `copy.link_fill_started/_done`, `copy.transient_retry`, cutover,
`stream.pass_error`) now go to slog as well as the state store's events table.

**The CLI live surface — visibility without Grafana (decision).** Where the daemon must run somewhere a
metrics stack can't reach it (e.g. *inside the source cluster*, the only path to the source
datastores), the shipped binary is the dashboard. Two **read-only** commands read signals that live in
the databases, not just the state store:
- **`replicare status` is LIVE BY DEFAULT** — on top of the state-store phase/lag/reseed view it
  connects to the source and targets and adds live source/target row (Redis: key) counts and the
  per-target delta **backlog** (rows + oldest-unconsumed age). `--no-live` drops back to state-store
  only; `--watch <dur>` refreshes in place. Best-effort: an unreachable endpoint degrades to a
  `live: partial` note, never a failure.
- **`replicare verify`** is a source↔target convergence check: it reports `ok`/`drift-count`/
  `drift-checksum` per table, exit non-zero on drift (the load-harness convergence check, folded into
  the binary). **Chunked by default where the engine supports it (decision, from a production
  migration — one whole-table fingerprint per side timed out and loaded a big source):** optional
  `engine.ChunkVerifier` (Postgres and MySQL): the source picks each range end (`NextKey`, `--chunk-rows`
  10k, key index), both sides hash `(after, upTo]` with the same SQL, a differing range is
  pinpointed row by row (`RangeRowHashes`), and the suspect keys are looked up again **by key**
  after `--recheck-after` (30s) so in-flight rows and collation-order differences aren't drift;
  survivors are reported as missing/extra/different keys (capped, `truncated`). `--pause` between
  ranges (100ms), `--sample n` (TABLESAMPLE start keys, n ranges) for huge DBs, `--table` to
  narrow. No long-held snapshot or scan on the source. Redis falls back to whole-table
  `Fingerprint` (`mode: whole`). **MySQL `--sample` has no `TABLESAMPLE`:** each start key is one
  index lookup at a random value between `MIN` and `MAX` of the key's first column (integers as
  numbers; char/varchar/binary as byte strings, text points kept printable ASCII), else a random
  `OFFSET` in key order (dates, decimals: slower). Every MySQL verify SELECT carries a
  `MAX_EXECUTION_TIME` hint from the context deadline; 5.7-safe (no window functions).
Both go through the optional **`engine.Verifier`** capability (`CountRows` + an order-independent,
column-name-matched `Fingerprint`), implemented per engine (Postgres/MySQL: content hash; Redis:
**content hash by default** — key + type + canonical *logical* value XOR-folded, so it catches
same-key **value drift** as well as missing/extra keys). The Redis value hash uses **type-aware
logical reads** (`GET`/`LRANGE`/`SMEMBERS`/`ZRANGE WITHSCORES`/`HGETALL`/`XRANGE`), **never raw
`DUMP` bytes** — DUMP is not byte-identical across versions for equal values, so hashing it would
false-positive across a version gap; the logical form matches because transport is value-faithful.
**TTL is excluded** (replicated relative → skew-safe, exact remaining differs by design); stream
consumer groups/PEL are not deep-verified in v1 (entries are). Reads are pipelined per SCAN batch
(~2 round-trips per `scanCount` keys), so the deep check stays O(batch); `CountRows` remains a cheap
count-only SCAN for the status path. This is an **additive** operator surface: it installs nothing and is
safe against a source we may not own. The runtime image is **Chainguard `wolfi-base`** (not `scratch`)
so `kubectl exec … -- replicare status <config>` works — and a shell exists for interactive debugging —
without changing the single-static-binary distribution.

**Source activity, the quiet-source warning and `doctor` (decision, 0.11.0, from production).** A
source's writers stopped for hours (its disk was nearly full) while every signal read "caught up,
nothing waiting", and telling that from "replicare is stuck" took an hour of hand-run queries. So:
- **Every connection is named** `engine.ConnName(role, sync, target)` = `replicare/<role>/<sync>/<target>`
  (`engine.ConnConfig.AppName`, `engine.Named`): roles `stream`, `worker` (copy/apply pool),
  `background` (OpenSource/OpenSink: monitor, checks, sweeps, index builds), `status`/`verify`/`check`
  (`live.Enricher.Role`), `doctor`, `capture`, `validate`, `indexes`, `triggers`,
  `reseed-sequences`; state store `replicare/state`, lock conns `replicare/lock/<sync>`. PG: `SET
  application_name` after connecting, failure ignored (never a startup param: pre-9.0 sources would
  refuse the connection), a user-set `application_name` param kept; state store via DSN (it needs
  9.4+). MySQL: `program_name` connection attribute via the `connectionAttributes` DSN param (the
  driver's FormatDSN drops `Config.ConnectionAttributes`). Redis: unnamed (CLIENT SETNAME may need
  an extra ACL grant).
- **Activity record** (`internal/activity`, state store v10 `replicare_state.activity`: changes per
  5-min slot per (sync, target); a 0 slot = streamed, nothing arrived; no slot = not running):
  `Syncer.Activity` (PG/MySQL; not Redis, whose passes re-copy every key) counts applied rows in
  `recordApplied`→`noteChanges`, flushes about once a minute from the monitor tick (or the pass loop
  without a monitor; a minute of only failed passes writes nothing), prunes past 7 days + 1h. Last
  change = newest cursor `last_applied_at` (survives restarts). `replicare_changes_copied_total`,
  `replicare_last_change_copied_timestamp_seconds`; `status` "last change copied" lines; the
  `stream.progress` line adds it after a minute without changes.
- **Quiet warning** (`quiet_warning: {enabled, minimum: 30m}`, PG/MySQL syncs, on by default; explicit
  true refused on Redis; cluster edges off): `activity.Learn` (usual changes/hour, longest zero-slot run
  before the current spell's slot; a gap breaks a run) + `activity.Judge` (quiet > max(minimum, 2×
  longest), needs ≥ 24h of recorded slots). Only while `lagOK` (changes waiting ≠ quiet). WARN
  `source.quiet` (event once, then log every 30 min), INFO `source.active`; `replicare_source_quiet`,
  `replicare_source_longest_quiet_seconds`; dashboard "Source activity" row.
- **`replicare doctor`** (`internal/observability/doctor`: `Collect` → pure `Judge` → `Render`; syncs
  in parallel): optional `engine.Doctor` (`Checkup`, `SampleWrites`; PG only so far): capture state
  from `replicare.captured` + `pg_trigger` (no introspection), queues via `TablesWithChanges` +
  `deltaBacklogByRel` for non-empty queues, sessions >1 min or waiting for a lock (+ `pg_blocking_pids`
  9.6+), connections vs `max_connections` with replicare's by name, unread slots, replica-mode /
  read-only role or database defaults (`pg_db_role_setting`), write samples (`txid_snapshot_xmax`,
  `pg_stat_database`, `pg_stat_user_tables` over the selection, `replicare.delta_seq`) `--watch` (20s)
  apart. All under `inBoundedRead`. Rows written but nothing captured is only a WARN ("run again"):
  write statistics lag (a session reports them every few seconds; before PG15 only on its next statement). Lock holder read from `pg_locks` without taking the lock
  (`Store.LockHolder`). Exit 1 on a PROBLEM.
- **Operator commands for the run-up, the cutover and asking for help (decision, 0.12.0, from
  production):** all read-only, all on connections named for the command.
  - **`replicare plan`** (`internal/plan`: Collect → Render): per sync (paused too) and target, the
    tables, every pre-flight finding (blocks first), capture (`engine.CapturePlanner`, PG: the
    `replicare` schema or CREATE right, per-table USAGE/SELECT/TRIGGER, a pre-created empty schema
    has no registry yet), the copy left (`RowEstimator`/`TableSizeEstimator`, storage order), the
    target's plain indexes dropped and rebuilt (`DeferrableIndexes`), the target's own triggers via
    the pure `pipeline.PlanTriggers` that `guardTargetTriggers` also uses (with restore statements
    and commands), and connections opened vs the server's. Exit 1 when blocked.
  - **`replicare cutover check`** (`internal/cutover`: Collect → pure Judge → Render; reuses
    `doctor.Collect` with `Options.Role`): per target, WAIT / TODO / NOTE / OK items, each step with
    its command; exit 0 when nothing is WAIT. Counters via the reseed dry run, which now reports
    `SequenceColumnReseed.Next` (PG `last_value`/`is_called`, MySQL `SHOW CREATE TABLE`, 0 = unknown)
    and reads MAX under `inBoundedRead`; the way back = a sync in the config from the target's
    `ConnIdentity` to the source's, its capture via `CapturePlan`.
  - **`replicare support-bundle`** (`internal/bundle`): a .tar.gz (README, version, config with
    secrets replaced, per sync doctor text+JSON, status JSON, events over `--since`, state JSON) —
    **never a secret or a value from the user's tables**: `RedactConfig` replaces every key naming a
    password/secret/token/key/credential/auth/headers (keeps `${VAR}` names) and URL passwords;
    `ScrubValues` removes "for example keys …", PG `Key (…)=(…)` and MySQL `Duplicate entry '…'`;
    doctor's session statements → `<redacted>`; copy progress without watermark keys. `--out -`
    writes to stdout (kubectl exec); otherwise temp file + rename, mode 0600.
- **Tables created after a sync started are warned about (decision, 0.12.0, from production).** A
  sync replicates what its selection matched at start; a new table was silently missing until a
  restart. `Syncer.startNewTableWatch` (own source connection via `OpenSource`, optional
  `engine.TableLister`: PG + MySQL, the selection applied exactly as introspection does, under the
  server's read limit) diffs against `Syncer.Selected` 1 min after streaming starts, then every
  5 min: WARN `sync.new_tables` (names; also tables gone) when the list changes and hourly while it
  lasts, `replicare_tables_not_replicated{sync,target}`, dashboard panel. It warns only; picking a
  table up still takes a restart (copy, then stream).
- **The copy pool is open only while there is something to copy (decision, 0.12.0).** Each sync
  kept `pool` pairs (4+4 by default, per target) open for its whole life, idle once streaming.
  `Syncer.OpenWorkers` opens them lazily (`ensureWorkers`: before a component's copy, a reseed, or
  at Stream start when `ApplyConcurrency > 1`), replica mode re-applied; `idleWorkers` closes them
  after bring-up and after each pass when `ApplyConcurrency <= 1`; `DropWorkers` on stop.
  `copy.connections` events.
- **Throughput gauge fixed:** a pass that copies nothing sets it to 0 (it kept the last busy rate,
  and "Inflow vs drain" showed a flow that had stopped); that panel now uses
  `replicare_changes_copied_total`.

---

## 11. Configuration & deployment

- **YAML config** is primary: sources, targets, syncs, table selection, tuning knobs (worker
  counts, batch sizes, copy chunk size), observability endpoints, TLS.
- **Engine-pluggable layout (decision).** Config is a **thin engine-neutral envelope + a typed
  per-engine block**, dispatched through the engine registry (mirrors the `Source`/`Sink`
  decoupling, §5). The neutral layer holds sync wiring, delivery, observability, state store,
  logging, and engine-neutral tuning (pool caps, drain interval, retention). Each engine **owns and
  validates** its own block: connection shape (Postgres/MySQL: host/port/db/sslmode; **Redis:
  cluster/sentinel topology, node addresses, db index**), **selection** (relational: `schema.table`
  globs; **Redis: key patterns**), and engine-specific CDC tuning. Adding MySQL/Redis touches only
  their block — never the neutral schema or the Postgres block. **v1 builds the neutral envelope +
  registry dispatch + the full Postgres block; MySQL/Redis are documented extension points.**
- **Env-var overrides** for any field (container/secret-injection friendly).
- **Secrets:** may be inline in YAML, with env-var override; **per-connection TLS** is
  configurable (`sslmode`-style: disable → verify-full).
- **Table selection:** include/exclude lists with **schema globs** (e.g. `public.*`, exclude
  `*_audit`) for relational engines; **key-pattern selection for Redis**. Selection is part of the
  engine-specific block. *(Decision.)*
- **Per-pipeline pause (`enabled`, decision).** Each `sync` (and `cluster`) carries an optional
  `enabled: true|false` on the **neutral** layer — a pure opt-out (unset/`true` = runs, so all
  pre-existing configs are unchanged). `enabled: false` **pauses** just that pipeline: the daemon
  skips it at startup and does **not** take its ownership lock (`Sync.IsEnabled()` /
  `Cluster.IsEnabled()`, checked before `Acquire` in `daemon.Run`). Pause is **data-loss-free**:
  source capture is left installed, so deltas keep queuing and an unpause (+ restart) drains the
  backlog — at the cost of source-side delta growth while paused (retention enforcement runs in the
  streaming loop, which is skipped), so it is a maintenance/cutover switch, not an indefinite stop.
  It takes effect **at daemon start** (config change + restart / Helm rollout), not a live toggle.
  **A daemon with zero active syncs (every pipeline paused, none configured, or all owned by another
  daemon) does NOT exit** — `daemon.Run` idles on `ctx.Done()` instead of returning, so the process
  stays up serving observability and K8s does not CrashLoop it (returning would exit a Deployment
  container → restart loop). `replicare status` flags paused syncs with a `[PAUSED]` banner.
- **Distribution:** single static binary + sample `systemd` unit now; **Helm chart later**
  (YAML injected via chart values — no rush).
- **Docs site (decision).** User docs are an **mdBook** site served at **replicare.rudimk.com**:
  `book.toml` at the repo root, source **`docs/`** (table of contents in `docs/SUMMARY.md`),
  built on every PR and published to GitHub Pages on push to `main` by
  `.github/workflows/docs.yml` (`task docs:serve` locally). **This file (CLAUDE.md) and the
  `.sisyphus/` plans are never published and never mentioned or linked from the site** — write
  site docs self-contained. **The site is for users only: internal design notes and specs
  (milestones, design reviews, implementation status, "proposed design") never go in `docs/`;
  they live in `.sisyphus/` (e.g. `.sisyphus/multi-master-design.md`,
  `.sisyphus/reseed-state-machine.md`).** What a user needs from a design note is rewritten in
  plain language on a user page (e.g. `docs/failover.md`, which also holds the active-active user docs; the old `active-active.html` redirects there). **Site docs voice:** always
  British spelling for prose, the sentences we write (anything that's a name in code / tech -
  HTTP bearer auth's `Authorization` header, a config key, an API - keeps its own spelling,
  in inline code); page title in Title Case, **every subheading in sentence case**;
  "we" for the project, never "you" or "I". **In this repo's docs the name is always written as
  inline code, `replicare`** (not in URLs, paths or code blocks; a repo-specific rule, not part
  of the general voice). Docs that live next to their code (the Helm chart README, the
  `test/loadgen*` READMEs, `CHANGELOG.md`) are pulled in with `{{#include}}` pages and must use
  absolute links (`https://replicare.rudimk.com/<page>.html`); links from `docs/` to other repo
  files go to GitHub (`https://github.com/rudimk/replicare/blob/main/...`). `internal/docscheck`
  enforces all of it in CI: every page in SUMMARY.md, every link and `#anchor` resolves, no
  mention of CLAUDE.md or the plans, and no internal planning vocabulary (milestone codes such
  as M5c/MM6/RM2/F2, "design note", "milestone", "Momus").

---

## 12. Minimum privileges (document & keep accurate)

**Source (Postgres):**
- `CREATE` on the database to create the `replicare` schema — **or**, to avoid any database-level
  grant, **pre-create the `replicare` schema owned by the daemon role** (the "pre-created schema we
  own" option). The daemon owns that schema, so it freely creates the delta tables, track tables,
  and trigger functions inside it. *(The migration runner only issues `CREATE SCHEMA` when the
  schema is actually absent, because Postgres checks the CREATE-on-database privilege before the
  `IF NOT EXISTS` short-circuit — so a pre-created schema needs no database grant. Verified in M3.)*
- `USAGE` on each schema that contains a replicated table (prerequisite to referencing its tables).
- `TRIGGER` on each replicated table — **enough to install capture** (`CREATE TRIGGER`). **Note the
  asymmetry:** Postgres allows `CREATE TRIGGER` with only the `TRIGGER` privilege, but `DROP TRIGGER`
  requires **table ownership**. So a least-privilege daemon role can install and run capture, but
  fully *uninstalling* the trigger (RemoveCapture) needs table ownership (or the owner's help). All
  other RemoveCapture teardown (dropping our delta/track tables and functions) works with the daemon
  role, since it owns those objects. *(Verified in M3.)*
- `SELECT` on each replicated table.
- **No** superuser, **no** `REPLICATION` attribute, **no** `wal_level` change.

**Target (Postgres):**
- `SELECT, INSERT, UPDATE, DELETE` on the (pre-existing) target tables.
- **Optional, for the target's own triggers (on by default, §4.2):** the right to set
  `session_replication_role` (superuser, rds_superuser, or PG15+ `GRANT SET ON PARAMETER`) so ordinary
  triggers are skipped without changing anything; else (and for `ENABLE ALWAYS` ones) table
  ownership to switch them off. Not needed on a target without triggers on its replicated tables.
- **Optional, for deferred target indexes (on by default, §4.1):** ownership of each target table
  (or membership of the owning role) — true when replicare connects as the user that created the
  target schema. Without it those tables simply keep their indexes during the copy (warned).
- **DR extra (for `reseed-sequences`, and continuously if `sync_sequences: true`):** `UPDATE` on
  each replicated table's owned sequence (or ownership). The counter (sequence `last_value` / MySQL
  `AUTO_INCREMENT`) is schema-object state the data-only path does not replicate (§7), so a promoted
  one-way target must reseed its counters to `max(id)+1` before taking writes or `nextval()` collides
  with replicated rows. `reseed-sequences` is **passive/DR only** and refuses an active-active cluster
  member (there the fix is globally-unique keys, UUID v7 / ULID, not reseeding). The optional
  **`sync_sequences: true`** sync knob keeps this advance running on a lazy interval during streaming
  (same mechanism, same mesh refusal — enforced at config load; so the grant becomes steady-state when
  enabled, but a missing grant is logged/retried, never fatal). MySQL target equivalent: `ALTER`
  on each replicated table. Reads only the target's own `max(id)`; needs no source privilege. See
  `.sisyphus/sequence-reseed-plan.md` and `docs/operations.md` → "Sequences & identity counters".

**Redis (6+ ACL, no admin — presets in `deploy/acl-source-redis.txt` / `acl-target-redis.txt`):**
- **Source:** `SCAN`, `DUMP`, `PTTL`, `EXISTS`, `TYPE`, `MEMORY USAGE`, `INFO` (+ `CLUSTER SHARDS/SLOTS`
  in cluster). Read-only — replicare writes **nothing** to the source. The notification accelerator
  additionally needs `PSUBSCRIBE` and (on self-hosted) `CONFIG SET notify-keyspace-events`
  (privilege-gated; on ElastiCache/managed set it via a parameter group instead).
- **Target:** `RESTORE`, `DEL`, `SCAN`, `EXISTS`, `INFO`, `MODULE LIST` (+ `CLUSTER SHARDS/SLOTS`).
  **`RESTORE` is `@dangerous` and must be granted EXPLICITLY (`+restore`)** — it is the single
  elevated command replicare needs, the one foot-gun; scope the ACL key pattern tightly. **Where it
  can't be granted** (one-way only): `+multi +exec +set +rpush +sadd +zadd +hset +pexpire(at)` and the
  stream commands instead (preset section "WITHOUT RESTORE"; optional `+multi +exec` on the source).
- **No** admin, **no** `REPLICAOF`/`FLUSH*`/`CLUSTER` admin, **no** `notify-keyspace-events` change
  required for correctness (only the optional accelerator).

---

## 13. Suggested layout (proposed — confirm as code lands)

```
cmd/replicare/          # main entrypoint (daemon + CLI: run, status, etc.)
internal/config/        # YAML config + env overrides + validation
internal/engine/        # engine-agnostic Source/Sink interfaces + registry
  postgres/             # pgx-based Source + Sink (trigger CDC, COPY, upsert apply)
  mysql/                # trigger CDC (shipped)
  redis/                # SCAN snapshot + reconciliation + DUMP/RESTORE (shipped)
internal/pipeline/      # sync orchestration: initial copy, delta drain, worker pools
internal/state/         # pluggable StateStore interface; v1 backend = Postgres (advisory-lock ownership)
internal/observability/ # slog, Prometheus, OTel, status HTTP API
  live/                 # operator LIVE CLI surface: `status --live` + `verify` (engine.Verifier + DeltaBacklog); read-only, no-Grafana path
  doctor/               # `replicare doctor`: collect facts → judge (pure) → render
internal/activity/      # source activity: usual changes/hour, longest quiet spell, quiet verdict
internal/plan/          # `replicare plan`: what starting a sync would do and what would stop it
internal/cutover/       # `replicare cutover check`: collect → judge (pure) → render
internal/bundle/        # `replicare support-bundle`: redaction + the .tar.gz
internal/copy/          # chunked bulk copy: keyset/ctid chunking, text COPY pipe, delete-range resume
internal/delta/         # per-table delta+track lifecycle: consume, delete-by-id, batched purge, retention/reseed, autovacuum tuning
internal/apply/         # idempotent batched apply; FK dependency-ordered + retry fallback; text-faithful (staging+upsert)
internal/schema/        # introspection + pre-flight type-compat check; session-GUC canonicalization
```

Core interfaces to define early: `Source` (introspect, install/remove capture, snapshot chunks,
read deltas, re-read by key, advance cursor) and `Sink` (introspect, bulk write, apply
upsert/delete batches). Keeping these clean is what makes MySQL/Redis additive rather than
invasive.

---

## 14. Decision log (quick reference)

| Topic | Decision |
|---|---|
| CDC mechanism | **Trigger-based (Bucardo-style)** for PG & MySQL; assume **no WAL / no binlog**. Redis: **SCAN + reconciliation**, notifications optional accelerator only. |
| Delta capture | **PK-only**, re-read current row at sync time. |
| Capture install locks | **Never stall the app.** Restart skips a trigger that is already correct (no user-table lock); any trigger change runs with a **2s lock wait**, backs off, retries, then fails loud. Never queue the application behind a waiting lock request (§3.1). Same on MySQL (`lock_wait_timeout`, body-compare skip, `replicare` database created only when missing). |
| Delta sequencing | **Dirty-key set**, NOT an ordered log. **No scalar high-water-mark cursor** (commit-order skew). Consume via **`delta MINUS track` set-difference**, **delete-by-`delta_id`**, per-PK coalescing. seq = lag metric only. See §3.3. |
| Purge gating | A delta is purged only when **every consumer of that table on the source** has it (all targets of all syncs + cluster edges on the same DB in the config; paused ones once started); retention sacrifices **only the caller's own target**. Fixed a silent fan-out/pause/3+-mesh data-loss bug (0.7.5, §3.3). |
| Track location | **On the source DB**, atomic with delta consume + purge. StateStore holds copy-progress/lag/ownership only. |
| Crash safety | read → apply to target → then track/purge on source. At-least-once, no 2PC. |
| FK on target | **Dependency-ordered apply** within an FK component: **upserts parent→child, deletes child→parent** **+ retry fallback** for cycles/self-refs/cross-pass deps. **Unique-value reuse within a pass** (row deleted + new row with the same secondary-unique value; 23505 because deletes follow upserts) is a **transient unique clash** (`engine.TransientConstraintError{Unique:true}`, Postgres streaming upsert only): the table's **delete phase still runs** (staging via optional `engine.PresentStager`, no upsert), it is **not confirmed**, next pass retries; the single-txn path runs a separate deletes-only pass. A true swap of a unique value between two live rows in one pass cannot be applied row by row and stays a loud per-pass halt. |
| Table grouping | Sync = user-configured selection; engine **auto-partitions into FK connected components** (over selected tables, from source catalogs). Components = units of ordering, **parallelism**, and consistency. **Auto by default; warn + override on giant component.** See §8.1. |
| Per-component apply | **Per-table committed txns** are the default so a parent advances through its own delta queue even when a cross-batch child transiently can't apply — required for non-DEFERRABLE target FKs, where a single component txn would roll the parent back with the child and livelock under PK-change cascades (§8.1). **Acyclic** component: per table, two FK-ordered phases (all upserts parent→child, then all deletes child→parent). **Cyclic w/ nullable cycle FKs** (Postgres, the common case): per table, **NULL-then-fill** three phases (upsert cyclic cols NULL parent→child, delete child→parent, then fill cyclic cols) — converges under churn with **no `DEFERRABLE`** requirement (`NullFillCyclicSink`/`CyclicFiller`). **Single-component txn** kept only for **all-DEFERRABLE** cyclic (Postgres `SET CONSTRAINTS ALL DEFERRED`) and **MySQL** cyclic (`FOREIGN_KEY_CHECKS=0` + whole-component pre-commit verify). Confirm per table only after all its phases; transient FK → stays dirty, retried. End-of-pass consistent, bounded by churn/pass. Initial copy is chunked (not atomic). |
| Copy chunking | **Keyset PK-range default** (balanced ranges via index-only boundary scan; composite/UUID/text keys OK), **ctid/block-range fallback**; native partitions copied per-partition. **Storage-order copy** (0.8.2, PG14+, `copy_order: auto` default): a ≥1 GiB table with key correlation < 0.9 is read in block ranges (TID range scan) instead; a duplicate re-loads the chunk merging, a rewrite (relfilenode change) restarts the table; block progress separate from the key watermark (state v8, rollback-safe). See §4.1. |
| Copy wire format | **Text/CSV `COPY` default** (cross-version safe), **binary opt-in** for close versions. Streamed source→target via `io.Pipe`. |
| Copy load path | **Empty-target direct COPY**, resume via **DELETE-range + re-COPY**; auto/opt-in **TEMP staging + upsert** when target non-empty. Never touch target constraints / PK / unique indexes. |
| Deferred target indexes | **Postgres, on by default** (`defer_indexes`, per sync): plain target indexes are saved to the state store (+ logged in full) and dropped just before each table's copy, then rebuilt `CONCURRENTLY` one at a time (link columns first, then `ANALYZE`) on dedicated connections once the whole sync streams. Owned tables only; never on a mesh member; restart-safe; reseeds too; `replicare indexes restore` as the way out. See §4.1. |
| Checks repair | The after-catch-up check (skip_initial_copy tables + tables copied while target triggers fired, marked on the first guarded start, state store v7) **queues every differing key on the source** (`engine.KeyRequeuer`) so streaming rewrites it, re-checks until it matches; ERROR only when 3 rounds don't shrink the difference. See §4.2. |
| Regular check | **Every table compared with the source row by row, again and again, and repaired** (PG + MySQL, on by default, `check: {enabled, interval: 24h, pause, chunk_rows}`), once caught up and only while caught up, one table at a time on its own connections, progress in the state store (v9). Off on mesh-member targets; skips tables another job writes on the same target DB. Slow ranges split by themselves (`engine.ErrQueryTimeout`). Dashboard "Data match" row. See §4.2. |
| Target triggers | **The target's own triggers never fire on replicare's writes** (Postgres, on by default, `target_triggers`): ordinary ones skipped via **replica mode on replicare's connections** where permitted and the target isn't also a capture source; the rest **switched off** with modes saved (state store v6) and switched back on when the sync is paused or by `replicare triggers restore`; not owned → refuse the start. Never on a mesh member; MySQL unchanged. See §4.2. |
| Skip initial copy | **`skip_initial_copy` (opt-in, PG + MySQL):** tables not yet started are marked copied (`Skipped`, state store v5) and the sync streams from the capture queue; **after catch-up each is verified row by row** against the source, drift → ERROR + stays marked until reseed; restart-safe. Only correct if capture went on while target == source (documented cutover order). The one-way cycle check **ignores paused syncs**, so a sync and its reverse can share a config with one paused. See §4. |
| Component copy order | **Parents-before-children, direct** within a component; chunks parallel per table; components parallel. |
| Cyclic-FK initial copy | By case: **nullable → NULL-then-fill two-pass** (except a link column in a unique index where empty values collide — `NULLS NOT DISTINCT`, expression or filtered unique, detected from source+target indexes: a **self-reference** keeps it real and loads the table in **one statement**, existing rows first, and streaming keeps it real too; a **cross-table loop** is **blocked at pre-flight** → make it `DEFERRABLE`; never a schema change); **DEFERRABLE → `SET CONSTRAINTS DEFERRED` in one txn** (Postgres); **`NOT NULL` + non-deferrable → Postgres: pre-flight fails loud; MySQL: scoped `FOREIGN_KEY_CHECKS=0` + PRE-COMMIT orphan-verification → loud halt + rollback** (MySQL has no DEFERRABLE; §4.1 "MySQL exception"). Streaming: Postgres + acyclic MySQL use §3.3 retry; **cyclic `NOT NULL` MySQL streaming apply reuses the `FOREIGN_KEY_CHECKS=0` + whole-component pre-commit verify** (cyclic flag threaded into `BeginApply`; MM5b). See §4.1. |
| PK updates | `UPDATE` changing the key enqueues **both** old + new PK (= delete(old) + upsert(new)); lets copy treat PKs as immutable. |
| Type fidelity | **Faithful transport, never transform** (verbatim text, both copy + apply). **No transform capability exists, ever.** See §4.2. |
| Session GUCs | Pin `DateStyle=ISO,YMD`, `TimeZone=UTC`, `extra_float_digits=3`, `IntervalStyle=postgres`, `bytea_output=hex`, `client_encoding=UTF8` on all connections (formatting-only, no privilege). Warn against `money`. |
| Faithful apply | Delta apply moves values as **text** too (preferred: `COPY` to TEMP staging + `INSERT … ON CONFLICT`) to avoid Go-type fidelity loss. |
| Column mechanics | Name-matched explicit column lists; exclude `GENERATED STORED`; `OVERRIDING SYSTEM VALUE` for identity; never install/alter target types/extensions. |
| Pre-flight check | **Block on incompatible / missing type; warn on risky-lossy; ok on identical/widening.** |
| Runtime type error | **Halt the sync, loud + observable**; offending row stays dirty and re-applies after fix. No quarantine in v1. |
| Delta layout | **Per-table delta tables** (isolate bloat/contention; per-table autovacuum + truncate/partition). Track is per (target, table). |
| Delta purge | **Batched consumption-gated DELETE + aggressive per-table autovacuum reloptions** (universal); **time-partition + DROP** opt-in on PG≥10 (bloat-proof, dodges `xmin` horizon). See §3.4. |
| Source bloat protection | **Bounded retention (age/size) + forced reseed** of over-cap targets (configurable, default on). Protects a source we may not own. |
| Lag↔load | Per-PK coalescing; configurable drain interval / batch size / re-read concurrency; conservative source pressure by default. |
| Target-down visibility | Unreachable target + growing delta surfaced across **logs + metrics + OTel traces** simultaneously (§3.4, §10). |
| Schema versioning | Both the Postgres **state-store schema** and the **source `replicare` schema** carry a `schema_version` + an **idempotent in-place migration runner** that **preserves in-flight deltas/cursors** across upgrades. (Source schema lives on a DB we may not own — migrate, never drop-recreate.) |
| Tables without PK/unique | **Skip + loud warning** (telemetry-surfaced). |
| Initial copy vs deltas | **Enable capture first**, then chunked parallel copy; idempotent apply reconciles overlap → **no frozen snapshot needed** (handles huge DBs). |
| Delivery | **At-least-once + idempotent upserts**, checkpointed cursors. |
| Topology | **User choice**: default single→single; **fan-out supported**; **active-active mesh shipped** (PG/MySQL/Redis, `clusters:`, HLC-LWW; .sisyphus/multi-master-design.md). |
| Mesh HLC locking | **No node-wide lock on the write path** (PG + MySQL): the trigger only READS `hlc_state` (a floor: PG `hlc_now()`, MySQL inline `SELECT`) and makes each key's version strictly increasing from **its own register row** (upsert keeps `(stored.phys, stored.log+1)` unless the new reading is greater). Only replicare raises the floor: apply, as the last statement before COMMIT (only when greater), and tombstone GC (to the largest version removed). PG `hlc_tick()` kept unchanged for older trigger bodies. Trade-off: versions of different keys may tie or invert across a clock step back; nothing compares them. See §6. |
| Engine scope | **Never cross-engine.** A sync is **single-engine** (source + all targets share one engine: PG→PG, MySQL→MySQL, Redis→Redis). Follows from faithful transport (§1.7); enforced in config validation. |
| Config model | **Neutral envelope + typed per-engine block, registry-dispatched** (§11). Each engine owns/validates its connection, selection, and CDC tuning. v1: Postgres block only; MySQL/Redis are extension points. |
| Per-pipeline pause | Optional neutral **`enabled: true\|false`** on each `sync`/`cluster` (unset = enabled, pure opt-out). `false` = daemon skips it at startup (no ownership lock); source capture left installed so unpause+restart drains the backlog (data-loss-free), but source deltas grow + retention is paused while off. Start-time only (config change + restart). **Zero active syncs → daemon idles (does NOT exit), so a fully-paused config never CrashLoops; `status` shows `[PAUSED]`.** See §11. |
| Schema | **Target pre-exists; data-only; no live DDL** (v1). |
| Sequence/identity counters | Row **values** (incl. identity ids) replicate faithfully; the sequence **counter** (`last_value` / `AUTO_INCREMENT`) does **not** (data-only, §7). Harmless for a passive replica; on **DR promotion** `nextval()` would collide, so **`replicare reseed-sequences`** advances each replicated table's counter to `max(id)+1` on the promoted target (PG `setval`, MySQL `ALTER … AUTO_INCREMENT`; needs a DR-only sequence `UPDATE`/table `ALTER` grant). **Passive/one-way/DR ONLY** — it refuses an active-active mesh member (same op there = silent LWW data loss). Optional neutral **`sync_sequences: true`** sync knob (default off) keeps that advance running on a lazy interval during streaming (same mechanism + mesh refusal, enforced at config load; grant becomes steady-state when on, missing grant logged/retried not fatal). **Active-active id allocation = globally-unique keys (UUID v7 / ULID)**, never counter-syncing; replicare polices, never allocates — a **mesh pre-flight refuses to bring up a cluster member whose replicated tables use a locally-allocated integer PK/secondary-unique key** (serial/identity/`AUTO_INCREMENT`; pure CI-tested classifier `engine.MeshIDAllocationFindings`, run on cluster edges in `daemon.build`; PG `serial` caught via `Column.DefaultSequence`, distinct from `Identity`). See `.sisyphus/sequence-reseed-plan.md`, `.sisyphus/multi-master-design.md` §5.6/§6.3. |
| Process model | **Single daemon, many syncs, goroutine worker pools.** |
| State store | **Pluggable `StateStore`; v1 = Postgres only** (dedicated schema on target/source/separate PG). Embedded/etcd/cloud-KV deferred. (Delta/track tables always live on source — separate concern.) |
| HA / ownership | **Single active daemon per sync in v1** (K8s restarts handle failure). Leader election (`pg_advisory_lock`) deferred but must remain addable without redesign. |
| Observability | **Prometheus + OpenTelemetry + slog + status HTTP API.** |
| Streaming liveness (`/healthz`) | Fails only when a streaming loop makes **no progress** for `observability.stall_timeout` (2m). Progress = a pass finishing **or work finishing inside one** (each table apply committing, each component retry attempt returning — even a transient FK, since both DBs answered — and each reseed table cleared / chunk copied), carried down via `apply.WithProgress` / `reseed.Deps.Progress`. A long but moving pass on a busy source never trips it (production: 9 restarts in 2.5h when only whole passes counted); a hung query still does. `health.Beat.Mark` ignores unregistered keys, so nothing during bring-up starts the clock on an initial copy. |
| Sync isolation & start-up logs | **One sync (target / cluster edge) failing never stops the others** (0.7.5): `daemon.runWithRetry` logs ERROR `sync.start_failed` with the cause, sets `replicare_sync_start_failed` (cleared at the start of every attempt, not only once it streams — 0.8.1: it used to read failing through a whole initial copy), and retries with a wait doubling 30s→10m (reset once it streams); its `/healthz` key is unregistered while it waits. Only state-store problems (open, ownership lock) still stop the daemon. Start-up stages (`sync.starting`), every pre-flight finding (`preflight.finding`), the table count (`sync.tables_selected`, ERROR on 0 with the reason), capture-install progress, and per-minute `copy.progress` / `stream.progress` lines are logged. |
| Copy ETA measure | The rate is measured on **uncapped** work (rows × the table's bytes per row, so a table copying past a stale row estimate still counts); remaining and the progress ratio stay capped. A never-analysed table (no estimate) is weighed at the average bytes per row, not counted as done. Under 1% done, no ETA for the first 30 min (small-table set-up). |
| Connection names | Every connection is named `replicare/<role>/<sync>/<target>` (PG `application_name` set after connect, failure ignored; MySQL `program_name` attribute); state store `replicare/state`, locks `replicare/lock/<sync>`. See §10. |
| Quiet source | Per-target activity history (state store v10, 5-min slots, 7 days); while caught up, WARN `source.quiet` when no change for > max(`quiet_warning.minimum` 30m, 2× the week's longest quiet spell), after a day of history; PG/MySQL syncs, on by default. "Last change copied" in status/metrics/dashboard. See §10. |
| `replicare doctor` | Read-only one-command diagnosis with a verdict per sync (daemon, capture, queues, last change, live write sample, sessions/locks/connections/slots, recent warnings); optional `engine.Doctor`, PG for now. See §10. |
| Capture on restart | **One catalog query decides which tables' capture is already in place**; only the others are installed (0.12.0, PG). |
| Copy pool | **Opened only while copying** (and for `apply_concurrency > 1`), closed once streaming (0.12.0). |
| New tables | **Warned about, not picked up live**: `sync.new_tables` every 5 min + `replicare_tables_not_replicated`; a restart copies them (0.12.0, PG + MySQL). |
| `plan` / `cutover check` / `support-bundle` | Read-only operator commands: what a start would do and what blocks it; whether a target is ready to take over and each step's command; one shareable file with **no secrets and no table values** (0.12.0). See §10. |
| Operator CLI live surface | **`status` live-by-default** (state store + live source/target counts + per-target delta backlog; `--no-live`, `--watch`) and **`verify`** (read-only source↔target convergence check, exit≠0 on drift; **chunked + key-level re-check on Postgres and MySQL** via optional `engine.ChunkVerifier`, `--sample`/`--table` for big DBs, whole-table elsewhere), both engine-neutral via optional **`engine.Verifier`** (PG/MySQL content hash; Redis **content hash by default** — key+type+canonical logical value, catches value drift; version-gap-safe via logical reads, not DUMP bytes; TTL excluded; pipelined). The no-Grafana path when replicare runs in the source cluster. Runtime image **`wolfi-base`** (not `scratch`) so `kubectl exec … -- replicare status <config>` needs no shell yet one exists. |
| Config/deploy | **YAML (+ env overrides)**, single static binary + systemd; Helm later. Secrets inline+env; TLS per connection. Include/exclude + schema globs for selection. |
| Docs site | **mdBook from `docs/`**, GitHub Pages via `.github/workflows/docs.yml`, at replicare.rudimk.com. **Never publish, mention or link CLAUDE.md or `.sisyphus/`; internal design notes live in `.sisyphus/`, never `docs/` (user pages only, no milestone vocabulary)**; outside-`docs/` files via `{{#include}}` with absolute links; `internal/docscheck` enforces links, anchors and the ban (§11). |
| Stack | Go 1.23+, `pgx` v5, `go-redis` v9, MIT, module `github.com/rudimk/replicare`. |
| Compatibility | **Must read from very old source Postgres**; keep source SQL conservative; target may use modern features. |
| Redis engine fit | **Overload the neutral vocabulary** (`TableRef`→ replication unit, `KeyValues`→ one `[]byte` key, text COPY→ private binary DUMP framing); **single-member acyclic components + a thin `ApplyTx`**; **near-zero neutral edits** — reuse copy/apply/state/config/observability, plus one additive optional `KeyLister`/`KeyExister` delete-reconciliation seam and a `Schema.Capabilities` field. |
| Redis transport | **`DUMP` → `RESTORE … REPLACE`, value-faithful** (not byte-faithful across versions; the target re-encodes); `[]byte` end-to-end. **Only when the target refuses `RESTORE`** (found out by asking, one-way syncs): the key's structure is rebuilt with ordinary commands in one MULTI/EXEC per key, every value inside byte for byte, and what can't be written in full is refused by name. No incremental transport; §1.7 holds (no value is ever altered). See §3.2. |
| Redis CDC | **Upserts = full-keyspace `SCAN` reconciliation** (re-read every pass, idempotent RESTORE; nothing written to the source). **Deletes = durable target-vs-source keyspace diff** via the additive interface; **notifications + optional seen-set = accelerators only** (droppable, never trusted, no reseed trigger). Cutover + restart run a full sweep. |
| Redis pre-flight | **BLOCK newer→older (RDB-version, in pure `Preflight`)**; **BLOCK missing-module (via `Schema.Capabilities` at introspect)**; both relaxed (INFO / WARN) on a target written with ordinary commands, where a key it can't hold is refused by name; BLOCK when a mesh member refuses `RESTORE`, or a one-way target refuses the ordinary commands too; no type-coercion axis. |
| Redis atomicity | **Per-key idempotent apply, NO cross-key / group atomicity** — a deliberate departure from §8.1's per-component transaction (Redis has no such transaction; each RESTORE/DEL is atomic on its own). |
| Redis checkpointing | **Coarse phase** (per-unit snapshot-complete); SCAN cursor **not** durably resumable; `Watermark`/`DeleteRange`/`Lo` are **no-ops**; both the reconciliation scan and the delete sweep hold a live cursor across ticks and emit **O(batch), never O(keyset)** batches. |
| Redis TTL | **RELATIVE by default** (skew-safe; `-1`→ no-expiry, `-2`/expired → delete); `ABSTTL` opt-in from server `TIME`. |
| Redis state store | **Reused Postgres, no new code**; nothing on the source. **A Redis→Redis sync still requires a Postgres state store** (documented wart). |
| Redis cluster | Per-master `SCAN` + subscription + delete-sweep; topology via `CLUSTER SHARDS`/`SLOTS`; parallelism unit = shard; per-key ops sidestep cross-slot; **delete detection master-pinned** (replica lag → false deletes); DB 0 only. |
| Redis privileges | Redis 6+ ACL, no admin; **`+restore` granted explicitly** (`@dangerous`); notification-enable/`PSUBSCRIBE` are privilege-gated extras (`deploy/acl-*-redis.txt`). Without `+restore`: the ordinary write commands instead (§12). |
| Redis non-goals (v1) | **Redis fan-out** (one source → many Redis targets), **Sentinel-hardened failover**, **Dragonfly**, cross-engine — deferred. **Redis active-active IS shipped** (MM6: metadata-keyspace version register, version-guarded Lua apply, tombstone deletes; .sisyphus/multi-master-design.md §5.4). |
| Redis multi-master (MM6) | **Shipped.** Capture-less, so the `(hlc,node,deleted,vhash)` register lives in a **parallel metadata keyspace** (`\x00rc:m:{slot}K`, co-located in K's slot for atomic value+register Lua). Local writes detected by a **logical-value fingerprint** (version-gap-stable, not DUMP bytes); apply is **version-guarded** (loop suppression + LWW in one compare); deletes are **tombstones** (stateless sweep disabled in mesh); tombstone **GC by age**. Metadata excluded from all data ops at `selection.match`. One-way Redis unchanged. Correctness on the local gate (`REPLICARE_REDIS=1`); pure logic in CI. |
| CI vs local (MySQL) | **MySQL runs in CI** (decision, 0.7.3): job `integration-mysql` → `task test:integration:mysql:ci` brings up the 5.7→8.4 MySQL harness + the Postgres harness (state store) and runs `./internal/engine/mysql/...` + `./internal/daemon/...` with `REPLICARE_MYSQL=1`. Before this, MySQL correctness was a local-only gate and never ran on a PR. |
| CI vs local (Redis) | **Standalone Redis runs in CI** (decision, 0.7.3): job `integration-redis` → `task test:integration:redis:ci` brings up the 6.2→7.4 standalone Redis harness + the Postgres harness (state store) and runs `./internal/engine/redis/...` + `./internal/daemon/...` with `REPLICARE_REDIS=1`. The same harness has targets that refuse `RESTORE` (ACL on Redis 7.4 / 8 and Valkey 9, renamed command on Redis 5), so the ordinary-commands route runs in CI too. **Redis Cluster stays a LOCAL gate** (`REPLICARE_REDIS_CLUSTER=1`, a Redis 7.4 and a Valkey 9 cluster; its harness needs host networking + `redis-cli`); the tri-engine daemon test via `task test:integration:tri`. The Postgres job is `integration-postgres`. |

---

## 15. Open questions / future work

- Additional `StateStore` backends beyond Postgres (embedded BoltDB/SQLite, etcd, cloud KV) —
  add behind the interface if/when a use case needs them.
- ~~Initial copy of cyclic / self-referential FK subgroups~~ — **RESOLVED** (§4.1, §14):
  nullable → NULL-then-fill; DEFERRABLE → `SET CONSTRAINTS DEFERRED`; NOT NULL + non-deferrable →
  Postgres: pre-flight fails loud; **MySQL: scoped `FOREIGN_KEY_CHECKS=0` + pre-commit
  orphan-verification → loud halt + rollback** (§4.1 "MySQL exception", decided in the MySQL plan MM4b).
- **Binary-COPY compatibility gate** — how to detect when source/target versions + types are
  close enough to safely enable binary format instead of text.
- HA / active-standby leader election (`pg_advisory_lock` + cursor fencing) — design when HA
  becomes a goal; keep the ownership interface ready for it.
- Multi-master conflict resolution: **HLC last-write-wins shipped** (PG/MySQL/Redis, zero-config);
  a pluggable priority/custom resolver on the open policy interface — design later.
- **Partition+DROP as default on PG≥10** — **RESOLVED (M5c, `.sisyphus/reseed-state-machine.md` §5):**
  **no** — batched-DELETE + aggressive autovacuum is the universal v1 default on every version;
  partition+DROP stays an opt-in, documented optimization for high-churn PG≥10. **M9 kept it
  deferred** (batched-DELETE proven sufficient); the **partition granularity/cadence** numbers are a
  future tuning pass if/when the opt-in path is built. Concrete **retention-cap defaults** are set
  conservatively in M5c (age 24h on, size off).
- ~~**Reseed coordination:** mechanics of marking a target needs-reseed, resetting its track,
  re-running initial copy, and resuming streaming without gaps~~ — **RESOLVED (M5c):** the reseed
  state machine, its no-delta-lost invariant, and crash-safety across the handoff are specified in
  `.sisyphus/reseed-state-machine.md` (§4).
- Optional full-row capture mode (currently PK-only) if a use case demands exact history.
- Re-sync / reseed workflow for schema drift or divergence.
- Helm chart packaging.
