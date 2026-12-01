package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/rudimk/replicare/internal/apply"
	"github.com/rudimk/replicare/internal/copy"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/telemetry"
	"github.com/rudimk/replicare/internal/reseed"
	"github.com/rudimk/replicare/internal/state"
)

// Stream runs the continuous streaming phase until ctx is cancelled (CLAUDE.md
// §3.3, §8.1). Each tick drains every FK component (FK-ordered, retrying),
// refreshes the health/backlog signal, and enforces retention (routine purge +
// forced reseed). Because a drain pass checkpoints atomically (apply → confirm),
// cancelling BETWEEN passes is already a clean stop — the current pass finishes,
// then Stream returns ctx.Err(). That is the graceful-shutdown contract the
// daemon relies on (SIGTERM → cancel → drain-in-flight + checkpoint).
//
// A per-tick error is transient by policy: it is surfaced (health signal already
// fired) and the loop continues, so a downed target is retried and a loud halt
// keeps re-firing until the operator fixes the cause — it never silently aborts
// the sync. Only ctx cancellation ends the loop.
func (s *Syncer) Stream(ctx context.Context) error {
	// Build again any target indexes taken down for the initial copy, in the background
	// on connections of its own, while changes stream.
	defer s.startIndexRebuilder(ctx)()
	// Clear track rows left behind by versions before 0.7.0, in the background on a
	// connection of its own, so the deletes never hold up a pass.
	defer s.startTrackSweeper(ctx)()
	// Check the tables that skipped their copy (skip_initial_copy) against the source,
	// in the background on connections of its own, once the target has caught up.
	s.sharedNote(ctx)
	defer s.startSkipCheck(ctx)()
	// Compare every table with the source again and again (the sync's check:), in the
	// background on connections of its own, once the target has caught up; never at the
	// same time as the check above.
	defer s.startRegularCheck(ctx)()
	// Warn about tables the selection matches that were created after the sync started.
	defer s.startNewTableWatch(ctx)()
	// With apply_concurrency above 1 streaming applies over the copy pool, so it stays
	// open (workers.go); otherwise it is closed once the sync streams.
	if s.ApplyConcurrency > 1 && s.OpenWorkers != nil {
		if err := s.ensureWorkers(ctx); err != nil {
			s.log(ctx, "open the copy connections for apply_concurrency (applying on one connection meanwhile)", err)
		}
	}
	interval := s.DrainInterval
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// A connection can be dropped while bring-up finishes (in production one was closed
	// between the capture install and the first pass): check both ends first, so the
	// first pass doesn't fail on it.
	s.reconnectIfDown(ctx)
	// The backlog, lag, sizes and the per-minute progress line come from a monitor on
	// connections of its own, so they show from the start and never wait for a pass
	// (decision, 0.8.4). Without one (no OpenSource), each pass publishes them itself.
	defer s.startMonitor(ctx)()
	if !s.monitorOn.Load() {
		s.noteBacklogs(s.publishBacklogs(ctx))
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			err := s.streamOnce(ctx)
			s.idleWorkers(ctx) // a reseed in the pass may have opened the copy pool
			s.logStreamProgress(ctx)
			if !s.monitorOn.Load() {
				s.tickActivity(ctx)
			}
			// Heartbeat on every completed iteration — success OR handled error —
			// so a liveness probe distinguishes a cycling loop (healthy, even when
			// the target is down and each pass errors) from a wedged one that never
			// returns. A pass that hangs never reaches here, so the probe goes stale.
			if s.Heartbeat != nil {
				s.Heartbeat()
			}
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				s.log(ctx, "stream pass error", err)
			}
		}
	}
}

// StreamOnce runs a single streaming pass: drain every component, refresh health,
// then enforce retention. Exposed so a caller (or test) can drive convergence
// deterministically at a quiescent point instead of on the ticker.
func (s *Syncer) StreamOnce(ctx context.Context) error { return s.streamOnce(ctx) }

func (s *Syncer) streamOnce(ctx context.Context) error {
	// Drain each FK component in one FK-ordered, retrying pass. A failure here
	// (typically a target that went away) does NOT short-circuit the pass: the
	// retention enforcement below is source-side and must still run to protect a
	// source we may not own while the target is down (CLAUDE.md §3.4).
	// Install a pass-scoped accumulator so the drain records per-table confirmed-consumed
	// counts (the "rows last synced" status signal) with no change to the drain itself.
	ctx, readApplied := apply.WithAppliedCounts(ctx)
	// Liveness: mark the heartbeat as work completes inside the pass, not only at its end,
	// so a long but moving pass never reads as stuck (apply/progress.go).
	ctx = apply.WithProgress(ctx, s.Heartbeat)
	// Rows applied are counted as each table commits, so the progress line written during
	// a long pass reports them.
	ctx = apply.WithAppliedHook(ctx, func(_ engine.TableRef, n int) { s.addApplied(n) })
	s.passBegins()
	defer s.passEnds()

	drainStart := time.Now()
	consumed, drainErr := s.drainComponents(ctx, s.applyPool())
	// Apply-batch latency + throughput. A pass that copied nothing sets the throughput
	// to 0: it used to keep the last busy pass's rate, so a source that had stopped
	// sending changes still showed a steady flow on the dashboard (production, 0.10.4).
	if drainErr == nil {
		elapsed := time.Since(drainStart)
		s.Tel.ObserveApplyBatch(s.Name, s.Target, elapsed.Seconds())
		switch {
		case consumed > 0 && elapsed > 0:
			s.Tel.SetThroughput(s.Name, float64(consumed)/elapsed.Seconds())
		case consumed == 0:
			s.Tel.SetThroughput(s.Name, 0)
		}
	}

	// Retention ALWAYS runs (source-side): routine purge of consumed deltas, and —
	// if the backlog is over the cap — sacrifice the laggard target (reset its
	// track, purge the unpinned deltas, flag it needs_reseed). This bounds source
	// growth even during a target outage; the actual re-copy is deferred to a
	// healthy pass below.
	// The purge waits for every target reading each table from this source (PurgeTargets),
	// but the retention caps may only give up on this syncer's own target: another
	// sync's target may be mid-copy or paused, and only its own syncer can reseed it.
	ret := s.Retention
	ret.Sacrificable = []engine.TargetID{s.Target}
	enf, enforceErr := reseed.Enforce(ctx, s.reseedDeps(), s.Name, s.Replicable,
		[]engine.TargetID{s.Target}, ret)
	for tbl, n := range enf.Purged {
		s.Tel.AddPurged(s.Name, tbl, n)
	}
	for tbl, d := range enf.PurgeTook {
		s.Tel.SetPurgeSeconds(s.Name, tbl, d.Seconds())
	}

	// Cluster (multi-master) tombstone GC: reclaim version-register tombstones whose
	// delete every peer has consumed (CLAUDE.md §5.3). Source-side, so it runs every
	// pass alongside retention; a no-op for the one-way path (no register).
	s.gcTombstones(ctx)

	if drainErr != nil {
		// Target unhealthy: the source is now protected (Enforce ran); surface the
		// failure and retry next pass. The needs_reseed flag, if set, persists and
		// is picked up once the target recovers.
		s.Tel.IncError(s.Name, "drain")
		// The backlog and lag are source-side, so they stay visible while passes fail
		// (decision, 0.8.3: they were only published after a pass succeeded, so a sync
		// whose passes all failed showed no lag at all).
		var backlogs map[engine.TableRef]engine.DeltaBacklog
		if !s.monitorOn.Load() && s.sourceReachable(ctx) {
			backlogs = s.publishBacklogs(ctx)
		}
		s.notePass(consumed, backlogs, drainErr)
		// Groups that applied before or after the failing one still record it.
		s.recordApplied(ctx, readApplied())
		s.reportDrainFailure(ctx, drainErr)
		// Distinguish a source-side failure in the up gauges: a bounded ping tells
		// whether the source is reachable (reportDrainFailure already handles the
		// target-reachability signal).
		s.Tel.SetSourceUp(s.Name, s.sourceReachable(ctx))
		// A drain failure may be a dropped connection (network blip, DB failover,
		// idle reap). Health-check both endpoints and reconnect any that are down,
		// so the next pass runs on a live connection instead of erroring forever
		// (Postgres holds a single conn with no auto-redial) — no process restart.
		s.reconnectIfDown(ctx)
		return drainErr
	}
	if enforceErr != nil {
		s.Tel.IncError(s.Name, "retention")
		s.notePass(consumed, nil, enforceErr)
		return enforceErr
	}

	// Healthy pass: refresh per-table backlog + lag gauges and phase, but only emit
	// the escalating retention log once the backlog is actually approaching the cap
	// (half or more) — logging it at proximity 0 every tick is just noise. Refresh
	// the cursor so its age reflects liveness (not a stale cutover timestamp).
	// The monitor, when it runs, reads the backlog on its own connection (and marks the
	// target caught up); the pass only does when there is none.
	var backlogs map[engine.TableRef]engine.DeltaBacklog
	if !s.monitorOn.Load() {
		backlogs = s.publishBacklogs(ctx)
		caught := allCaughtUp(backlogs, s.Replicable)
		s.noteLag(caught)
		if caught {
			s.noteCaughtUp()
		}
	}
	s.notePass(consumed, backlogs, nil)
	s.Tel.SetTargetUp(s.Name, s.Target, true)
	s.Tel.SetSourceUp(s.Name, true) // the drain succeeded, so the source answered
	// The monitor measures both ends when it can open a target connection of its own;
	// otherwise (a cluster edge) the pass still does.
	if !s.monitorOn.Load() || s.OpenSink == nil {
		s.refreshDBSizes(ctx)
	}
	s.touchCursors(ctx)
	// Stamp the last-data-movement signal for any table this pass actually applied rows
	// to (distinct from touchCursors' liveness bump). Reads the pass accumulator.
	s.recordApplied(ctx, readApplied())
	// Continuous sequence syncing (opt-in, one-way/DR only): advance the target's owned
	// counters past the replicated ids on a lazy interval, so a promoted node has nothing
	// to reseed at cutover. Best-effort and throttled; a no-op unless enabled.
	s.syncSequences(ctx)

	// Delete reconciliation (redis-plan §0.4): AFTER the drain, on a healthy pass
	// (you cannot DEL on a down target). A no-op for capture-driven engines
	// (Postgres/MySQL don't implement KeyLister/KeyExister). Best-effort and
	// idempotent — a failed sweep is logged and retried next pass, never aborting
	// streaming.
	if err := s.deleteReconcile(ctx); err != nil {
		s.log(ctx, "delete reconciliation error", err)
	}

	// Reseed the target when either the retention cap forced it (Enforce, above) or
	// an operator flagged it via `replicare reseed` (a cursor marked needs_reseed).
	needReseed := containsTarget(enf.Reseeded, s.Target)
	if !needReseed {
		var err error
		if needReseed, err = s.targetNeedsReseed(ctx); err != nil {
			return err
		}
	}
	if needReseed {
		s.Tel.IncReseed(s.Name, s.Target)
		// A reseed is a full re-copy: its BeforeCopy hook takes the plain indexes down once
		// the tables are emptied, and they are built again once it is done.
		for _, comp := range s.Components {
			if err := reseed.Run(ctx, s.reseedDeps(), s.Name, s.Target, comp.Order, s.ChunkOpts); err != nil {
				return err // the next pass retries the reseed; the rebuild waits for it
			}
		}
		s.kickIndexRebuild()
	}
	return nil
}

// gcTombstones reclaims consumed version-register tombstones on a cluster edge
// (CLAUDE.md §5.3). Best-effort: a GC error is logged and retried next pass, never
// aborting streaming. A no-op unless the source implements TombstoneGC (cluster mode).
func (s *Syncer) gcTombstones(ctx context.Context) {
	if !s.ClusterMode {
		return
	}
	gc, ok := s.Source.(engine.TombstoneGC)
	if !ok {
		return
	}
	for _, t := range s.Replicable {
		if _, err := gc.GCTombstones(ctx, t); err != nil {
			s.log(ctx, "tombstone GC error", err)
		}
	}
}

// recordApplied stamps the last-data-movement signal (last_applied_at + rows) on each
// table that actually applied rows this pass, from the drain's per-table accumulator.
// It targets only the last-applied columns, so it never disturbs the streaming cursor or
// the liveness timestamp. A no-op if the StateStore does not implement the optional
// recorder (keeps the core StateStore interface unchanged), and skips tables with 0 rows
// so a caught-up table keeps its prior last-applied.
func (s *Syncer) recordApplied(ctx context.Context, counts map[engine.TableRef]int) {
	s.noteChanges(counts)
	if len(counts) == 0 {
		return
	}
	rec, ok := s.Store.(interface {
		RecordApplied(context.Context, string, engine.TargetID, engine.TableRef, int64) error
	})
	if !ok {
		return
	}
	for ref, n := range counts {
		if n <= 0 {
			continue
		}
		if err := rec.RecordApplied(ctx, s.Name, s.Target, ref, int64(n)); err != nil {
			s.log(ctx, "record applied-rows", err)
		}
	}
}

// seqSyncInterval throttles continuous sequence syncing: the per-table counter
// advance (setval / ALTER … AUTO_INCREMENT) touches the target, so it runs on this
// lazy cadence rather than every drain pass. The promotion-time `reseed-sequences`
// command is the correctness guarantee; this just keeps the counters warm.
const seqSyncInterval = 60 * time.Second

// syncSequences advances each replicable table's owned identity/serial/AUTO_INCREMENT
// counter on the target to max(id)+1 (the same engine.SequenceReseeder mechanism as the
// `reseed-sequences` command), on a lazy interval, when the sync opted in via
// SyncSequences. It is a passive/DR aid, not a correctness mechanism, so it is:
//   - a no-op unless SyncSequences is set (opt-in);
//   - a no-op in cluster mode (a mesh counter advance is silent data loss — defence in
//     depth; config load already refuses a mesh-member target);
//   - a no-op when the engine's Sink does not implement SequenceReseeder (Redis);
//   - throttled to seqSyncInterval; and
//   - best-effort: a failure (e.g. the DR-only grant is missing) is logged and retried
//     next interval, never aborting the streaming pass.
//
// It runs only on a healthy pass (the caller guarantees the target answered the drain),
// and against a passive replica the applier supplies explicit ids (OVERRIDING SYSTEM
// VALUE), which never advance the sequence, so repeatedly setting it to max(id)+1 is
// idempotent and holds.
func (s *Syncer) syncSequences(ctx context.Context) {
	if !s.SyncSequences || s.ClusterMode {
		return
	}
	reseeder, ok := s.Sink.(engine.SequenceReseeder)
	if !ok {
		return // engine has no owned counters (e.g. Redis) — nothing to sync
	}
	now := time.Now()
	if !s.lastSeqSync.IsZero() && now.Sub(s.lastSeqSync) < seqSyncInterval {
		return
	}
	s.lastSeqSync = now
	for _, t := range s.Replicable {
		if _, err := reseeder.ReseedSequences(ctx, t, false); err != nil {
			s.log(ctx, "sequence sync for "+t.String(), err)
		}
	}
}

// touchCursors refreshes each replicable table's cursor timestamp on a healthy
// pass, so the status API's cursor age reflects streaming liveness rather than a
// frozen cutover time. It preserves every field (a plain Load+Save) so it never
// clobbers an operator-set needs_reseed flag.
func (s *Syncer) touchCursors(ctx context.Context) {
	for _, t := range s.Replicable {
		cur, err := s.Store.LoadCursor(ctx, s.Name, s.Target, t)
		if err != nil {
			continue
		}
		_ = s.Store.SaveCursor(ctx, s.Name, cur)
	}
}

// targetNeedsReseed reports whether any of this target's cursors is flagged
// needs_reseed (an operator-forced reseed via `replicare reseed`).
func (s *Syncer) targetNeedsReseed(ctx context.Context) (bool, error) {
	cursors, err := s.Store.ListCursors(ctx, s.Name)
	if err != nil {
		return false, err
	}
	for _, c := range cursors {
		if c.Target == s.Target && c.NeedsReseed {
			return true, nil
		}
	}
	return false, nil
}

// containsTarget reports whether ts contains t.
func containsTarget(ts []engine.TargetID, t engine.TargetID) bool {
	for _, x := range ts {
		if x == t {
			return true
		}
	}
	return false
}

// reportDrainFailure fires the cross-channel signal for a failed drain: a target
// that no longer answers is flagged unreachable (all channels); a data-level
// failure is left to the apply layer's loud halt and just logged here.
func (s *Syncer) reportDrainFailure(ctx context.Context, cause error) {
	if !targetUnreachable(ctx, s.Sink) {
		s.log(ctx, "drain pass failed (target reachable)", cause)
		return
	}
	var bl engine.DeltaBacklog
	var repr engine.TableRef
	if len(s.Replicable) > 0 {
		repr = s.Replicable[0]
		bl, _ = s.Source.DeltaBacklog(ctx, repr, s.Target)
	}
	s.Tel.TargetUnreachable(ctx, nil, s.Name, s.Target, repr, s.componentOf(repr), bl,
		telemetry.RetentionProximity(bl, s.Retention), cause)
}

// reseedDeps builds the reseed orchestration dependencies from the Syncer.
func (s *Syncer) reseedDeps() reseed.Deps {
	return reseed.Deps{Src: s.Source, Sink: s.Sink, Workers: s.Workers, Store: s.Store,
		OpenWorkers: func(ctx context.Context) ([]copy.Worker, error) {
			if err := s.ensureWorkers(ctx); err != nil {
				return nil, err
			}
			return s.Workers, nil
		},
		TargetsFor: s.purgeTargets,
		BeforeCopy: func(ctx context.Context, tables []engine.TableRef) {
			s.deferIndexesWith(ctx, tables, s.Heartbeat)
		},
		Progress: s.Heartbeat}
}

// log records a streaming-loop event durably (best-effort) so operators see
// transient pass failures without a live metrics scrape.
func (s *Syncer) log(ctx context.Context, msg string, cause error) {
	s.recordEvent(ctx, state.Event{
		Sync: s.Name, Target: string(s.Target), Level: "WARN",
		Event: "stream.pass_error", Message: msg + ": " + cause.Error(),
	})
}

// healthTimeout bounds a HealthCheck / reconnect attempt so a dead socket fails
// fast instead of re-wedging the streaming loop.
const healthTimeout = 10 * time.Second

// dbSizeInterval throttles the source/target DB-size metric: the queries scan
// catalogs, so they run on this cadence rather than every drain pass.
var dbSizeInterval = 30 * time.Second // a var so tests can shorten it

// componentOf returns the FK-component id of a table (the component's first sorted
// member, per CLAUDE.md §8.1), for the per-component metric label. Built once.
func (s *Syncer) componentOf(t engine.TableRef) string {
	// Built once; the monitor and the passes both read it.
	s.compOnce.Do(func() {
		s.compIdx = make(map[engine.TableRef]string)
		for _, c := range s.Components {
			id := ""
			if len(c.Tables) > 0 {
				id = c.Tables[0].String()
			}
			for _, ref := range c.Tables {
				s.compIdx[ref] = id
			}
		}
	})
	return s.compIdx[t]
}

// sourceReachable reports whether the source answers a bounded health-check, for
// the source-up gauge on a failed pass.
func (s *Syncer) sourceReachable(ctx context.Context) bool {
	hctx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()
	return s.Source.HealthCheck(hctx) == nil
}

// refreshDBSizes emits the source/target size gauges when the engine reports them
// (engine.DBSizer — Postgres/MySQL; a no-op otherwise), throttled to
// dbSizeInterval. It emits BOTH figures: the whole-database size (source counts
// replicare's capture schema + delta bloat + unreplicated tables, so it runs
// larger than the target) and the replicated-data size (just the selected tables,
// the apples-to-apples source↔target comparison; CLAUDE.md §3.4). Best-effort: a
// failed size query is skipped, never fatal.
func (s *Syncer) refreshDBSizes(ctx context.Context) {
	now := time.Now()
	if !s.lastDBSize.IsZero() && now.Sub(s.lastDBSize) < dbSizeInterval {
		return
	}
	s.lastDBSize = now
	s.measureDBSizes(ctx)
}

// measureDBSizes queries and emits the size gauges, unthrottled (see refreshDBSizes).
func (s *Syncer) measureDBSizes(ctx context.Context) {
	s.measureDBSizesOn(ctx, s.Source, s.Sink)
}

// measureDBSizesOn emits the size gauges from the given endpoints. No deadline on the
// context: a query given up client-side closes its connection, and these may share the
// streaming connections. The engine bounds them on the server instead (Postgres:
// statement_timeout); a failed query is skipped.
func (s *Syncer) measureDBSizesOn(ctx context.Context, src engine.Source, sink engine.Sink) {
	if sz, ok := src.(engine.DBSizer); ok {
		if b, err := sz.DatabaseSize(ctx); err == nil {
			s.Tel.SetSourceDBBytes(s.Name, b)
		}
		if b, err := sz.ReplicatedSize(ctx, s.Replicable); err == nil {
			s.Tel.SetSourceReplicatedBytes(s.Name, b)
		}
	}
	if sink == nil {
		return
	}
	if sz, ok := sink.(engine.DBSizer); ok {
		if b, err := sz.DatabaseSize(ctx); err == nil {
			s.Tel.SetTargetDBBytes(s.Name, s.Target, b)
		}
		if b, err := sz.ReplicatedSize(ctx, s.Replicable); err == nil {
			s.Tel.SetTargetReplicatedBytes(s.Name, s.Target, b)
		}
	}
}

// reconnectIfDown health-checks the source and target after a failed drain pass
// and reconnects any endpoint whose connection is down. A healthy endpoint is
// left untouched (the drain failure was a data error, handled elsewhere by the
// loud-halt policy). Reconnection is Close + Connect, which for Postgres re-dials
// the single pgx connection and re-applies session GUCs, and for MySQL/Redis
// rebuilds the pooled client. Best-effort and non-fatal: a reconnect that itself
// fails (server still down) is logged and retried on the next pass, so the daemon
// never crash-loops on an outage — it heals when the endpoint returns.
func (s *Syncer) reconnectIfDown(ctx context.Context) {
	if ctx.Err() != nil {
		return // shutting down; don't churn connections
	}
	// Reconnect every connection the drain uses — the primary pair (pool[0], also
	// used for gather/telemetry) and any copy-worker pairs recruited for concurrent
	// apply — so a dropped worker connection heals too, not just the primary.
	for i, c := range s.applyPool() {
		src, sink := c.Src, c.Sink
		s.reconnectEndpoint(ctx, poolRole("source", i), src.HealthCheck, src.Close, src.Connect)
		s.reconnectEndpoint(ctx, poolRole("target", i), sink.HealthCheck, sink.Close, sink.Connect)
	}
}

// applyPool builds the streaming apply connection pool: the primary (source,sink)
// pair plus up to ApplyConcurrency-1 copy-worker pairs (idle during streaming).
// pool[0] is the primary — the connection gather and telemetry also use — so at
// concurrency 1 the pool is exactly today's single pair.
func (s *Syncer) applyPool() []apply.Conn {
	conns := []apply.Conn{{Src: s.Source, Sink: s.Sink}}
	for i := 0; i < len(s.Workers) && len(conns) < s.ApplyConcurrency; i++ {
		conns = append(conns, apply.Conn{Src: s.Workers[i].Src, Sink: s.Workers[i].Sink})
	}
	return conns
}

// poolRole labels a pool endpoint for reconnect logs (primary vs. a worker pair).
func poolRole(kind string, i int) string {
	if i == 0 {
		return kind
	}
	return kind + " worker " + strconv.Itoa(i)
}

func (s *Syncer) reconnectEndpoint(ctx context.Context, role string,
	healthCheck, closeConn, connect func(context.Context) error) {
	hctx, cancel := context.WithTimeout(ctx, healthTimeout)
	healthErr := healthCheck(hctx)
	cancel()
	if healthErr == nil {
		return // connection is alive; the drain failure was not connectivity
	}
	s.log(ctx, "reconnecting "+role+" after health check failed", healthErr)
	_ = closeConn(context.Background())
	cctx, ccancel := context.WithTimeout(ctx, healthTimeout)
	defer ccancel()
	if err := connect(cctx); err != nil {
		s.log(ctx, "reconnect "+role+" failed (will retry next pass)", err)
		return
	}
	s.recordEvent(ctx, state.Event{
		Sync: s.Name, Target: string(s.Target), Level: "WARN",
		Event: "stream.reconnected", Message: role + " connection re-established after failure",
	})
}

// purgeTargets returns the targets a table's queued changes must reach before they are
// deleted: every consumer of the table on this source, always including this syncer's
// own target.
func (s *Syncer) purgeTargets(t engine.TableRef) []engine.TargetID {
	ts := s.PurgeTargets[t]
	for _, tg := range ts {
		if tg == s.Target {
			return ts
		}
	}
	return append(append([]engine.TargetID{}, ts...), s.Target)
}

// publishBacklogs reads every table's delta backlog for this target from the source and
// publishes the backlog and lag gauges (and the escalating retention warning once a
// backlog nears the cap). Source-side only, so it runs before the first pass and after
// a failed one as well as after a healthy one. A table whose backlog can't be read is
// left out of the result.
func (s *Syncer) publishBacklogs(ctx context.Context) map[engine.TableRef]engine.DeltaBacklog {
	backlogs, _ := s.publishBacklogsFrom(ctx, s.Source)
	return backlogs
}

// publishBacklogsFrom is publishBacklogs reading from src. The error is the first read
// that failed, when none succeeded (a dead connection, typically).
func (s *Syncer) publishBacklogsFrom(ctx context.Context, src engine.Source) (map[engine.TableRef]engine.DeltaBacklog, error) {
	backlogs := make(map[engine.TableRef]engine.DeltaBacklog, len(s.Replicable))
	var firstErr error
	// One ETA sample for the whole round, and only if the round read every table it could:
	// a round cut short holds only part of the backlog.
	roundDone := s.Tel.BacklogRound(s.Name, s.Target)
	cut := false
	defer func() { roundDone(!cut) }()
	// Tables with nothing queued have a zero backlog: no need to ask each one
	// (engine.ChangePresence; most tables of a large schema, a few round trips each).
	var present map[engine.TableRef]bool
	if cp, ok := src.(engine.ChangePresence); ok {
		if m, err := cp.TablesWithChanges(ctx, s.Replicable); err == nil {
			present = m
		}
	}
	for _, t := range s.Replicable {
		if ctx.Err() != nil {
			cut = true
			break
		}
		s.Tel.SetPhase(s.Name, t, string(state.PhaseStreaming))
		var bl engine.DeltaBacklog
		var err error
		if has, known := present[t]; !known || has {
			bl, err = src.DeltaBacklog(ctx, t, s.Target)
		}
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		backlogs[t] = bl
		comp := s.componentOf(t)
		s.Tel.SetBacklog(s.Name, s.Target, t, comp, bl)
		s.Tel.SetReplicationLag(s.Name, s.Target, t, comp, bl.OldestAge.Seconds())
		if prox := telemetry.RetentionProximity(bl, s.Retention); prox >= 0.5 {
			s.Tel.RetentionApproaching(ctx, s.Name, s.Target, t, comp, bl, prox)
		}
	}
	if cut || ctx.Err() != nil {
		cut = true
		// Not every table was read: the caller must not take this for the whole backlog
		// (the progress line's total, caught-up). The gauges of the tables read stand.
		return nil, fmt.Errorf("backlog reading stopped after %d of %d tables: %w", len(backlogs), len(s.Replicable), ctx.Err())
	}
	if len(backlogs) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return backlogs, nil
}
