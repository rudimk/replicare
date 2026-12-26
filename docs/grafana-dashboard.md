# Grafana Dashboard

This page describes `replicare-dashboard.json`, a ready-to-import Grafana dashboard for
`replicare`'s Prometheus metrics, along with how to import it, what each section shows, and how
to read it. The dashboard has a configurable data source; the Prometheus data source it queries
is picked at import time(and can be switched later from the dashboard's Data source dropdown),
so it isn't tied to any one Prometheus.

It assumes `replicare`'s `/metrics` endpoint is already being scraped into Prometheus. See
`deploy/helm/replicare-controller`(the `serviceMonitor` option, or a raw scrape job) for how to
wire that up.

## Importing the dashboard

### Through the Grafana UI

1. Open Dashboards, then New, then Import.
2. Upload `replicare-dashboard.json`(or paste its contents).
3. When prompted, select the Prometheus data source for the `Data source` variable, then click
   Import.

### Through provisioning

For file-based provisioning, drop the JSON into a provisioned dashboards folder and point a
provider at it, for example:

```yaml
# /etc/grafana/provisioning/dashboards/replicare.yaml
apiVersion: 1
providers:
  - name: replicare
    type: file
    options:
      path: /var/lib/grafana/dashboards/replicare
```

The dashboard's data source is a template variable(`${datasource}`), so provisioning doesn't
hard-code one; Grafana resolves it from the variable's current value, which defaults to the
default Prometheus. To pin it, set the `datasource` variable's current value, or pass
`DS_PROMETHEUS` via the import API.

## Variables

| Variable | Meaning |
|---|---|
| Data source(`datasource`) | Which Prometheus data source to query. Chosen at import; can be changed any time. |
| Sync(`sync`) | Filters to one or more syncs(`label_values(replicare_table_phase_info, sync)` - a metric that's present from the moment a sync starts, so the filter works during the initial copy too). Defaults to *All*. |
| Target(`target`) | Filters to one or more targets within the selected syncs. Defaults to *All*. |
| Table(`table`) | Filters the per-table panels to one or more tables(from `replicare_table_phase_info`, so every replicated table is listed from the start). Defaults to *All*. |
| Component(`component`) | Filters the per-component panels to one or more FK components. Defaults to *All*. |

## Panels

The panels are organised into sections(Grafana rows).

### Initial copy

This section sits at the top, since the initial copy is the first thing a new sync does:

| Panel | Query | Reading |
|---|---|---|
| Initial copy (overall) | `replicare_initial_copy_progress_ratio` | How much of the copy is done, weighted by table size and counting the link-filling pass. It stays under 100% until every table has switched to streaming |
| Initial copy ETA | `replicare_initial_copy_eta_seconds` | How long the copy has left, as a duration. `replicare` works it out from how much is still to copy and how fast it went over the last 10 minutes, weighing each table by its size on the source, so a table of large rows isn't made to look quick by a run of small ones. It reads "Not moving" when nothing was copied in that time, "Done" at the end, and "Working it out…" for the first minute, or for the first 30 minutes while less than 1% of the copy is done(the start of a copy is mostly set-up on small tables, which says little about the big ones). The pass that fills in the links for tables linked in a loop counts as extra work for those tables. A guide, not a promise: the row counts are the source's estimates |
| Tables still copying / Tables streaming | `count(replicare_table_phase_info{phase=…})` | How many tables are in each phase; copying reaches 0 once the whole sync is streaming |
| Copy rate (rows/s) | `rate(replicare_rows_copied_total[2m])` | Current copy speed |
| Initial copy progress % (per table) / Rows copied vs target (per table) | `replicare_rows_copied_total` / `replicare_initial_copy_rows_target`, `by (table)` | Which tables have their rows in, and which are still moving |
| Link-filling pass (per table) | `replicare_link_fill_rows_total` / `replicare_link_fill_rows_target`, `by (table)` | For tables linked in a loop: how far the second stage, filling in the links between rows, has got. A table is only finished once its bar is full |

Rows copied only counts rows that have been committed on the target, so a retried chunk is
never counted twice. A table that loads in one statement(a self-referencing table whose link
column can't be emptied) jumps from 0 to done in one step. `replicare_rows_copied_total` restarts
from 0 when the daemon restarts, and a restart re-copies whatever wasn't finished, so the
percentage restarts with it.

### Index rebuild

On a Postgres sync, `replicare` takes the target's plain indexes down for the initial copy and
builds them again once every table is streaming(see
[Target indexes during the first copy](operations.md#target-indexes-during-the-first-copy)).
This row follows that rebuild:

| Panel | Query | Reading |
|---|---|---|
| Indexes built again | `replicare_deferred_indexes_built` / `replicare_deferred_indexes` | The share of the indexes taken down that are back. Empty when none were taken down |
| Indexes still to build | `replicare_deferred_indexes - replicare_deferred_indexes_built` | How many are still missing; it should reach 0 not long after the copy |
| Building now | `replicare_index_build_info` | The index being built, its table, and the stage its build is at. Blank when nothing is building |
| Current stage progress | `replicare_index_build_phase_progress_ratio` | How far through that stage the build is. Sorting and waiting stages read 0% |

Each build reads the table, sorts, writes the index, then reads the table a second time to pick
up rows written meanwhile, so on a big table each index takes a while, and "Current stage
progress" goes round once per stage.

### Syncs, triggers & checks

This row shows whether each sync is running and replicating something, the two things
`replicare` does for a target on its own(keeping the target's own triggers from firing on its
writes, and checking and repairing tables that may differ from the source), and how a Redis target
is written to:

| Panel | Query | Reading |
|---|---|---|
| Syncs failing | `replicare_sync_start_failed` | Syncs that failed to start, or stopped while streaming, and are waiting to be started again; the other syncs keep running. 0 is healthy; the cause is in the `sync.start_failed` log events |
| Tables replicated | `replicare_sync_tables`, `by (sync, target)` | How many tables each sync replicates: the ones its selection matches that have a primary key or unique key. Red at 0, which means the sync replicates nothing; the `sync.tables_selected` log event says why |
| Target triggers held back | `replicare_target_triggers`, by `how` | Skipped: the target's ordinary triggers, skipped for `replicare`'s writes by replica mode, with nothing changed on the target. Switched off: triggers `replicare` switched off while the sync runs, which must be back on before the application writes to the target(see [the target's own triggers](operations.md#the-targets-own-triggers)) |
| Tables to check | `replicare_tables_to_check`, by `state` | Tables waiting to be compared with the source once the sync has caught up, and those being repaired. "Couldn't repair" turns red when a difference stopped shrinking; the `check.drift` log event says which table(see [tables copied while the triggers fired](operations.md#tables-copied-while-the-triggers-fired)) |
| Redis target written with | `replicare_target_write_route_info`, `by (sync, target)` | `RESTORE`, or ordinary commands(amber) when the target refuses `RESTORE`. Empty when no sync writes to Redis(see [targets that refuse `RESTORE`](redis.md#targets-that-refuse-restore)) |

### Source activity

This row says whether changes are arriving from the source at all. When nothing is waiting to be
copied, lag and backlog read healthy whether the source is busy or has stopped; these panels tell
the two apart.

| Panel | Query | Reading |
|---|---|---|
| Since the last change copied | `time() - max by (sync, target) (replicare_last_change_copied_timestamp_seconds)` | How long ago each sync last copied a change. It grows whenever the source sends nothing: normal for a while on a quiet source, a problem when it keeps growing on a busy one. It isn't lag: lag is how long changes wait, this is how long since one arrived |
| Source quiet? | `max by (sync, target) (replicare_source_quiet)` | QUIET(red) when nothing has arrived for longer than usual although the sync is caught up, so the source itself has stopped changing; check what writes to it. Blank for a day after a sync starts, while it learns what's usual, and when [`quiet_warning`](configuration.md#warning-when-the-source-goes-quiet-quiet_warning) is off |
| Longest quiet spell (last 7 days) | `max by (sync, target) (replicare_source_longest_quiet_seconds)` | The longest spell without changes in the last week, before the current one. The warning fires at twice this, or `quiet_warning.minimum`, whichever is longer |
| Tables created since the sync started | `max by (sync, target) (replicare_tables_not_replicated)` | Tables the selection matches that were created on the source after the sync started. They aren't replicated until the daemon restarts, which copies them and then streams them; the `sync.new_tables` log event names them. Orange above 0; blank on Redis |
| Changes copied per minute | `sum by (sync, target) (rate(replicare_changes_copied_total[5m])) * 60` | The flow of changes into each target. A drop to zero that lasts means the source stopped sending changes, or, with a growing backlog, that `replicare` can't keep up; the lag and backlog panels tell which |

### Data match

This row shows the [regular check](configuration.md#checking-the-data-matches-check): every
table compared with the source, row by row, once the target has caught up and again each
`interval` after(24 hours by default). Lag says changes are reaching the target; this row says
the rows themselves match.

| Panel | Query | Reading |
|---|---|---|
| Tables matching the source | `replicare_table_check_info`, `state="ok"` | Tables last found identical to the source, out of all the tables the check has reached. Equal numbers, with nothing under "Tables not confirmed", means every table was confirmed |
| Oldest confirmation | `time() - min(replicare_table_check_last_ok_timestamp_seconds)` | How long ago the least recently confirmed table last matched. With the default interval this stays under a day once every table has been checked |
| Tables not confirmed | `replicare_table_check_info`, by `state` | Not checked yet: the check hasn't reached the table since it was turned on. Repairing: rows that differed are being written again, and the table is compared again a minute later. Differs(red): repairing didn't shrink the difference; the `check.drift` log event says which rows. Couldn't check(amber): the comparison itself failed, which isn't a difference; it's tried again every 5 minutes, and the `check.failed` event says why |
| Checking now | `replicare_check_rows_compared`, by table | The table a check is comparing right now, and the rows compared so far. Empty between tables. The logs carry the same once a minute as `check.progress` |
| Tables not confirmed (which ones) | `replicare_table_check_info{state!="ok"}` | The tables behind the numbers above, with where each one stands |
| Rows found different and written again | `replicare_check_rows_requeued_total`, per table | Rows the check queued to be written again, per hour. Small numbers now and then are rows that changed while being compared; a steady stream on one table means something keeps changing it on the target |

### Source & target

The controller checks both endpoints, and emits their reachability along with two size
figures - one for the whole database, and one for just the replicated tables:

| Panel | Query(source metric) | Reading |
|---|---|---|
| Source up / Targets up | `min(replicare_source_up)` / `min(replicare_target_up)` | `UP`(green) / `DOWN`(red), from the controller's health check of that endpoint |
| Source / Target DB size | `replicare_source_db_bytes` / `replicare_target_db_bytes` | Whole-database on-disk size(Postgres / MySQL). The source usually runs larger, since it carries `replicare`'s capture schema + delta bloat and any unreplicated tables |
| Source / Target replicated size | `replicare_source_replicated_bytes` / `replicare_target_replicated_bytes` | Size of just the replicated tables - the like-for-like comparison; on a caught-up sync the two converge, even when the whole-DB sizes differ |

There are two size figures because the whole-DB gauge counts everything in the database,
including `replicare`'s own `replicare` capture schema on the source and any tables that weren't
selected, so a source that's bigger than its target is normal, and not drift. The
replicated-size gauge only sums the selected tables, with the same function on both sides, so
it's the series to watch for convergence. See
[Whole-DB vs replicated size](operations.md#whole-db-vs-replicated-size).

### Replication lag

This is the headline lag section:

| Panel | Query | Reading |
|---|---|---|
| Max replication lag (SLO) | `max(replicare_replication_lag_seconds)` | Worst lag; green below 30s, amber below 5m, red beyond |
| Catch-up ETA | `replicare_catchup_eta_seconds` | How long until the target has applied every waiting change, as a duration, from the backlog and how fast it shrank over the last 30 minutes(changes are applied in batches, and on a deep backlog one pass can take several minutes, so a shorter look-back swings). "Caught up" means nothing has been waiting longer than a minute; "Not catching up" means the backlog is flat or growing, or the target is unreachable |
| Inflow vs drain (rows/s) | `sum(rate(replicare_changes_copied_total[5m]))` vs that `+ sum(rate(replicare_delta_backlog_rows[5m]))` | Drain is changes copied per second; inflow adds how fast the backlog grows. Inflow above drain means the backlog is growing; both at zero means the source is sending nothing. Before 0.11.0 drain came from the throughput gauge, which kept showing the last busy pass's rate after changes stopped |
| Replication lag / Total backlog | `replicare_replication_lag_seconds`, `sum(replicare_delta_backlog_rows)` | Per-table lag; total rows still to apply |

### Per FK component

These panels are rolled up by the `component` label:

| Panel | Query | Reading |
|---|---|---|
| Replication lag (per component) | `max by (component) (replicare_replication_lag_seconds)` | Which FK component is behind |
| Delta backlog (per component) | `sum by (component) (replicare_delta_backlog_rows)` | Queue depth per component |

### Backlog, throughput & errors

The remaining sections are "Backlog detail (per table)", "Throughput & apply latency" and
"Errors & maintenance". They cover per-table backlog rows / bytes / oldest age; throughput and apply p95;
and the error rate, purge rate and reseeds, using the metrics as they're named. "Delta purge time
(per table)" shows how long each table's last purge on the source took; it should stay well under a
second, and a climbing line means the purge is loading the source. Next to it, "Leftover track rows
cleared (per table)" shows how many track rows left behind by versions before 0.7.0 the background
clean-up has removed from each table since the daemon started, with each table's total in the legend.
A table appears once its first leftovers are removed, and its line then stays flat at its total; a
source that never ran an older version shows nothing. Tables can appear at different times: the
clean-up only removes a table's leftovers while something is waiting in that table's queue, and checks
again every 10 minutes, so a quiet table is cleared on the first round after one of its rows changes.

The Source / Target health and size panels fill in as soon as a sync starts. The lag, backlog
and throughput panels only fill in once tables reach streaming, so during an initial copy
they're expected to read *No data*.

## Things to know

Metrics refresh once per drain pass(the sync's `drain_interval`, 1s by default), so the series
update at that cadence; the dashboard itself auto-refreshes every 30s by default.

The backlog and lag series are the catch-up view. After a burst of churn they rise, then fall
back to baseline as streaming drains the queue. A backlog that keeps climbing while
`Targets up` reads DOWN is the signal we intend for "this target is unreachable and falling
behind".

The dashboard's `uid` is `replicare-overview`, so re-importing the same file updates the
existing dashboard in place, rather than creating a copy.
