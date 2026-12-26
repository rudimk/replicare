# Troubleshooting

This page collects the problems operators most often run into with `replicare`, from a config
that won't load through to engine-specific errors on MySQL and Redis. For each one, it explains
what's going on and why `replicare` behaves the way it does, then what to do about it.

## The config won't load: exit code 2

Before any pre-flight runs, the config is parsed and structurally validated. Failures at this
stage exit with code 2 and a message naming the problem, and they're usually the first thing a
new user hits:

1. A `${VAR}` is unset and has no default. Set the env var, or give it a
   fallback(`${VAR:-default}`). Env expansion applies to *any* field, not just secrets.
2. An unknown YAML field. Decoding is strict and rejects typos / unknown keys, so check the
   field name against the [configuration reference](configuration.md).
3. An unknown engine, or a missing engine block. `engine: postgres|mysql|redis` has to match a
   typed block that's actually present(`postgres:` / `mysql:` / `redis:`).
4. A sync references a source / target that isn't defined, or crosses engines. A sync is
   single-engine, so its source and all of its targets have to share one engine.

`replicare validate <config>` reports all of these when it loads the config, before it connects
to anything. Exit `2` means a
config / usage problem, while exit `1` means a clean pre-flight BLOCK or a connection
failure(see the [CLI reference](cli.md)).

## `validate` reports BLOCK findings / the daemon refuses to start

Pre-flight blocks on a target type that's incompatible or missing - for example a source
column whose type doesn't exist on the target, a missing enum / extension, or a narrowing that
would lose data. `replicare` never coerces data to fit, so it stops before starting rather than
risk changing a value.

To fix it, create the missing type / extension on the target, or widen the target column, so
that the pair is compatible, then re-run `validate`. Narrowings that are risky but allowed(for
example `int8→int4`) are only warnings, not blocks, but they're still worth heeding.

## No new data is arriving on the target

Run [`replicare doctor`](cli.md#doctor-config---sync-name---watch-dur---json) first. It answers in
one line which of these it is:

1. **`replicare` is behind**: changes are waiting on the source and the oldest has waited minutes.
   The lag and backlog panels show whether it's catching up; `stream.progress` and
   `stream.pass_error` in the logs say what each pass is doing.
2. **No daemon is running the sync**, or **passes aren't finishing**. The logs say why
   (`sync.start_failed`, `stream.pass_error`).
3. **Changes on the source aren't being captured**: a capture trigger is missing or switched off,
   or sessions write in replica mode, which skips triggers. Restarting the sync puts its triggers
   back.
4. **`replicare` is caught up and the source isn't changing.** Nothing is waiting, and nothing was
   written to the tables the sync reads while `doctor` watched. The problem is upstream: whatever
   writes to the source has stopped. `doctor` and the `source.quiet` warning say when the last
   change was copied and what's usual.

In the fourth case, two places on the source say why the writers stopped. Their own logs are the
first. The second is the source server itself: a database that's out of disk space refuses to grow
a table, so the next write fails, and a writer that stops on that error makes no further attempt,
so the server can look idle rather than failing. Check the volume's free space with the database's
host.

To tell `replicare`'s sessions from the application's on a Postgres source, look at
`application_name` in `pg_stat_activity`: every `replicare` connection is named
`replicare/<what it does>/<sync>/<target>`, for example `replicare/stream/warehouse/dst` for
streaming, `replicare/worker/...` for the copy and apply pool, and `replicare/background/...` for
the monitor and checks. On MySQL the same name is the `program_name` connection attribute in
`performance_schema.session_connect_attrs`.

## A table isn't being replicated

There are two usual reasons. The first is that the table has no primary key or usable unique
key; it's skipped with a warning, since it can't be captured. Add a PK / unique key to it, or
exclude it deliberately.

The second is that it isn't matched by the selection. Check the sync's `include`/`exclude`
globs(`schema.table`); `replicare validate` lists the tables it can replicate and the ones it
skipped.

The third is that the table was created after the sync started. A sync replicates the tables its
selection matched when it started; one created later is picked up when the daemon restarts, which
copies it first and then streams it. Every 5 minutes `replicare` looks for such tables and names
them in a `sync.new_tables` warning, the "Tables created since the sync started" panel and
[`cutover check`](cli.md#cutover-check-config---sync-name---target-name---watch-dur---json).
`replicare plan` shows what the restart will copy.

## `capture remove` fails to drop a trigger

Dropping a trigger needs table ownership. Postgres allows `CREATE TRIGGER` with just the
`TRIGGER` privilege, but not `DROP TRIGGER`. Either run the removal as the table owner, or have
the owner drop the `replicare_trg_*` trigger. `replicare`'s own delta / track tables and
functions are dropped without any trouble by the daemon role.

## The source's disk is filling up: delta / `replicare` schema growth

The delta tables on the source are a high-churn queue. If a target is down or slow, its deltas
can't be purged, and the queue grows. `replicare` bounds this with retention: past
`retention.max_age`/`max_bytes`, the lagging target is reseeded and the deltas over the cap are
purged. Check where things stand with:

```sh
replicare status config.yml            # look for needs-reseed / stale cursors
curl :9090/metrics | grep -E 'delta_backlog|oldest_unconsumed|target_up'
```

If the backlog is bounded(retention is firing) but the *physical* delta table still won't
shrink, an idle transaction is pinning the source's `xmin` horizon, so autovacuum can't reclaim
the space. Find it and end it:

```sql
SELECT pid, state, xact_start, query FROM pg_stat_activity
WHERE state = 'idle in transaction' ORDER BY xact_start;
```

`replicare` bounds the *logical* growth regardless, but only ending the idle transaction lets
the source reclaim the space.

## A target is unreachable

A drain against a down target fails, and the failure shows up across every channel at once:
`replicare_target_up=0`, an `ERROR target.unreachable` log, and an errored trace span. Nothing
is lost; the daemon retries on each pass and converges when the target comes back. If it stays
down past the retention cap, it's reseeded once it recovers. The source stays protected in the
meantime, since retention runs even while the target is down.

## A sync halted with a type / constraint error

If the target rejects a value at apply time, `replicare` halts that component loudly rather
than skipping the value or guessing. That's a hard product promise; `replicare` never mangles
data. The offending row stays dirty, and re-applies automatically once the cause is fixed,
which is usually a missing target type / extension or a schema mismatch. Check the ERROR logs /
`replicare_errors_total` for the specific failure.

## "sync owned by another daemon; skipping"

Each sync runs under a single-active lock(in v1), and this means another process already owns
it. That's expected when two daemons run over the same config; only one of them drives each
sync, and the other stands by. If the lock looks stale, make sure the previous daemon actually
exited, since the advisory lock is released on disconnect.

## Traces aren't showing up

Traces are only exported when `observability.otlp_endpoint` is set, and they go to an
OTLP / *gRPC* collector(port 4317 by convention) over plaintext, so point it at a local
collector or sidecar. Metrics(`/metrics`) and the status API work independently of tracing.

## MySQL-specific issues

### The daemon refuses to connect to a MariaDB server

MariaDB isn't supported in v1; it's detected and refused at connect. Use a real MySQL(5.7+)
source and target.

### `validate` blocks on a non-InnoDB table

MyISAM / MEMORY tables turn `BEGIN/COMMIT` into a no-op, which breaks per-component atomicity on
the target and the atomic delta consume on the source. Convert the table to InnoDB.

### `validate` blocks on a target table with a secondary UNIQUE key

MySQL's `INSERT ... ON DUPLICATE KEY UPDATE` has no conflict target, so a secondary unique key
could silently rewrite the wrong row. Pre-flight blocks it rather than risk corruption; remove
the extra unique key, or replicate a table without one.

### A copy halts with "target requires local_infile=ON"

The copy / apply transport is `LOAD DATA LOCAL INFILE`, which needs `local_infile=ON` on the
*target* server. It's a system variable, and not a grant. `replicare` probes it at connect and
halts loudly when it's off, since v1 has no INSERT fallback. Enable it with
`SET GLOBAL local_infile=1` or `local-infile=ON` in my.cnf, and set `local_infile: true` in the
target block.

### The source's `replicare` database keeps growing under a long transaction

InnoDB's history list is the equivalent of Postgres' `xmin` horizon here, so end the
long-running source transaction. See
[Source footprint](operations.md#source-footprint-the-thing-to-watch) for more.

See [the MySQL engine page](mysql.md) for the full requirements and the two operational
wrinkles.

## Redis-specific issues

### `validate` blocks on a newer source and an older target: RDB version

`RESTORE` rejects a payload whose RDB version is higher than the target's maximum, so
`replicare` blocks a newer source / older target pair up front, with an error that mentions the
version gap. Upgrade the target to at least the source's version, or replicate in the other
direction. This doesn't apply to a target that refuses `RESTORE`(see
[Targets that refuse `RESTORE`](redis.md#targets-that-refuse-restore)).

### `validate` blocks because a source module is missing on the target

Module-defined types(RedisJSON, RedisBloom, …) produce opaque `DUMP` payloads that only the
identical module can `RESTORE`. Load the module on the target, or exclude those keys.

### `replicare` says the target is written with ordinary commands instead of `RESTORE`

The target refuses `RESTORE`, so each key is rebuilt with ordinary write commands instead; the
`target.write_route` log event quotes the target's own words. This is fine to run with, at the
cost of more commands on the target. `RESTORE` is an `@dangerous` ACL command and *isn't* in the
usual read-write presets, so if it was simply missed, grant it with `+restore` on the target
role(see
[`../deploy/acl-target-redis.txt`](https://github.com/rudimk/replicare/blob/main/deploy/acl-target-redis.txt))
and restart `replicare`, since it doesn't switch back on its own.

If the sync is *blocked* because the target refuses other commands as well, grant the ones listed
in the "WITHOUT RESTORE" section of the same file. An active-active node always needs `+restore`.

### A Redis sync stops, naming keys that can't be written without `RESTORE`

The key holds something this target has no ordinary command for, such as a module's own type or a
hash whose fields have their own expiry on Redis older than 7.4. The error names each key and says
what's missing. Allow `RESTORE`, upgrade the target, or leave the keys out with `exclude`; there's a
full list in [What it can't write](redis.md#what-it-cant-write).

### A copy refuses on a big key

Above `big_key_refuse_bytes`, `replicare` blocks loudly rather than falling back to a torn,
incremental transport, which wouldn't be faithful. Raise the cap if the key genuinely has to
replicate, or exclude it. Below the cap but above `big_key_warn_bytes`, there's a big-key WARN,
but the copy goes ahead.

### A deleted key still exists on the target

Deletes aren't captured on Redis. They're found by the periodic target-vs-source sweep, so a
source `DEL` only converges once the next sweep completes, which is bounded by
`delete_sweep_interval`. Watch `replicare_delete_reconciliation_lag_seconds`, and shorten
`delete_sweep_interval` for faster delete propagation, at the cost of more scan load on the
source and target. Upserts converge faster, through the rolling reconciliation scan.

### Keyspace notifications missed a change

Notifications are *only* a lossy accelerator; they're fire-and-forget, lost on disconnect, and
node-local in cluster mode. A missed event is always caught by the next reconciliation / sweep,
and on a subscription gap `replicare` forces a full pass. They're never relied on for
correctness, and only cut latency.

### Why does a Redis to Redis sync need Postgres?

It does - `replicare`'s own state store is Postgres regardless of the data engine, since it's
v1's only `StateStore` backend. Point it at any small Postgres; it only holds control-plane
bookkeeping, and Redis writes nothing to its own source. See
[the Redis engine page](redis.md).

### The daemon refuses to connect to Dragonfly

Dragonfly is blocked in v1, since its RDB `DUMP`/`RESTORE` compatibility is unverified. Valkey
and(on a best-effort basis) KeyDB are accepted, and a server outside the Redis family is
refused at connect.

See [the Redis engine page](redis.md) for the full requirements, the two pre-flight gates, and
the operational wrinkles.

## Getting more detail

Set `logging.level: debug` and `logging.format: text` for verbose, readable output while
diagnosing a problem, and use `replicare status --json` for the full machine-readable state.

To ask for help, [`replicare support-bundle`](cli.md#support-bundle-config---sync-name---since-dur---watch-dur---out-file)
writes one file holding the config without its secrets, `doctor`'s report, the state store's view
and the recent events of each sync, with values from the replicated tables left out.
