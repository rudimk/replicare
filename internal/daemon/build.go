package daemon

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/copy"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/pipeline"
)

// buildSyncer constructs a connected, ready single-target Syncer from the config
// for one (sync, target) pair: it opens the source, the target, and a copy worker
// pool sized by the sync's connection caps, runs pre-flight (refusing to start on
// a blocking incompatibility, CLAUDE.md §4.2), and maps the neutral tuning knobs.
// The returned cleanup closes every connection it opened; it is also called on a
// mid-construction error so a partial build never leaks connections.
func (d *Daemon) buildSyncer(ctx context.Context, sync *config.Sync, targetName string) (*pipeline.Syncer, func(), error) {
	srcEp := d.cfg.Sources[sync.Source]
	tgtEp := d.cfg.Targets[targetName]
	if srcEp == nil || tgtEp == nil {
		return nil, nil, fmt.Errorf("unknown source %q or target %q", sync.Source, targetName)
	}
	sel := engine.Selection{Include: sync.Include, Exclude: sync.Exclude}
	syncer, cleanup, err := d.buildSyncerCore(ctx, sync.Name, srcEp, tgtEp, sel, sync.Tuning, targetName, false, "", "", sync.SyncsSequences())
	if err != nil {
		return nil, nil, err
	}
	// A queued change is deleted only once every target reading it from this source has
	// it, not just this one (fan-out, other syncs from the same database).
	if syncer.PurgeTargets, err = d.purgeTargets(ctx, syncer.Source, srcEp); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("consumers of source %q: %w", sync.Source, err)
	}
	// Deferred target indexes (one-way syncs only; never a cluster edge). The rebuilder
	// is wired either way, so indexes dropped by an earlier run are still put back after
	// the setting is turned off.
	syncer.DeferIndexes = d.cfg.DefersIndexes(sync, targetName)
	// The order the initial copy reads each table in (one-way syncs only; a cluster edge
	// keeps key order).
	syncer.ChunkOpts.Order = engine.CopyOrder(sync.ReadOrder())
	// The target's own triggers must not fire on replicare's writes (one-way syncs only;
	// never a cluster edge, whose target is a live node).
	syncer.GuardTriggers = d.cfg.GuardsTargetTriggers(sync, targetName)
	syncer.IndexBuild = engine.IndexBuildOptions{
		MaintenanceWorkMem: sync.DeferIndexes.MaintenanceWorkMem,
		ParallelWorkers:    sync.DeferIndexes.ParallelWorkers,
	}
	// skip_initial_copy (one-way syncs only): mark the uncopied tables copied, and check
	// them against the source once the target has caught up unless that is turned off.
	// The check is wired even with skipping turned off, so tables an earlier run skipped
	// are still checked; it does nothing when there are none.
	syncer.SkipInitialCopy = sync.SkipsInitialCopy()
	syncer.VerifySkipped = sync.VerifiesSkippedCopy()
	// The check also covers tables waiting for an automatic check (copied while the
	// target's own triggers fired), so it is wired whatever skip_initial_copy says.
	syncer.SkipCheck = d.skipCheck(sync, targetName, syncer)
	syncer.CheckRepairWait = checkRepairWait
	// The regular check of every table (on by default for Postgres and MySQL; never on a
	// target that is an active-active member).
	syncer.RegularCheck = d.cfg.ChecksRegularly(sync, targetName)
	// The quiet-source warning (Postgres and MySQL; reads and writes only the state store).
	syncer.QuietWarning = d.cfg.WarnsWhenQuiet(sync)
	syncer.QuietMinimum = sync.QuietMinimum()
	syncer.CheckInterval = sync.CheckInterval()
	// Neither check touches a table another job in the config also writes to on this
	// target: its rows would look extra here, and repairing them would delete them.
	if shared, err := d.sharedTargetTables(ctx, syncer.Sink, tgtEp, sync.Name, targetName); err != nil {
		syncer.RegularCheck = false
		d.log.Warn("regular check off for this start: could not work out which target tables other jobs write to",
			"sync", sync.Name, "target", targetName, "error", err)
	} else {
		syncer.CheckShared = shared
	}
	syncer.OpenSink = func(ctx context.Context) (engine.Sink, error) {
		eng, err := engine.Get(tgtEp.Engine)
		if err != nil {
			return nil, err
		}
		s, err := eng.NewSink(engine.Named(tgtEp.Conn.ConnConfig(), engine.ConnName("background", sync.Name, targetName)))
		if err != nil {
			return nil, err
		}
		if err := s.Connect(ctx); err != nil {
			return nil, err
		}
		return s, nil
	}
	return syncer, cleanup, nil
}

// buildClusterEdge constructs a connected Syncer for one directed edge of an
// active-active cluster (source node → target node): the same lifecycle as a one-way
// sync, but in cluster mode — the source installs loop-suppressing origin-aware
// capture and every sink is origin-marking, so replicare's own applies are not
// re-captured and echoed back around the mesh (CLAUDE.md §6). Both endpoints are
// cluster Nodes (each is simultaneously a source and a target).
func (d *Daemon) buildClusterEdge(ctx context.Context, e clusterEdge) (*pipeline.Syncer, func(), error) {
	srcEp := d.cfg.Nodes[e.srcNode]
	tgtEp := d.cfg.Nodes[e.dstNode]
	if srcEp == nil || tgtEp == nil {
		return nil, nil, fmt.Errorf("unknown cluster node %q or %q", e.srcNode, e.dstNode)
	}
	sel := engine.Selection{Include: e.cluster.Include, Exclude: e.cluster.Exclude}
	// A cluster edge never syncs sequences (false): a mesh counter advance is silent data
	// loss (.sisyphus/sequence-reseed-plan.md §5); the knob is one-way only.
	syncer, cleanup, err := d.buildSyncerCore(ctx, e.name(), srcEp, tgtEp, sel, e.cluster.Tuning, e.dstNode, true, srcEp.NodeID, tgtEp.NodeID, false)
	if err != nil {
		return nil, nil, err
	}
	// Every peer reads this node's changes, each on its own edge: a change is deleted
	// only once all of them have it.
	if syncer.PurgeTargets, err = d.purgeTargets(ctx, syncer.Source, srcEp); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("consumers of node %q: %w", e.srcNode, err)
	}
	return syncer, cleanup, nil
}

// buildSyncerCore is the shared build path for a one-way sync target and a cluster
// edge. clusterMode selects loop suppression: the returned Syncer installs origin-
// aware capture and every sink it opened (main + copy pool) is switched to origin
// marking. clusterMode=false is exactly the pre-multi-master path.
func (d *Daemon) buildSyncerCore(ctx context.Context, name string, srcEp, tgtEp *config.Endpoint,
	sel engine.Selection, tuning config.Tuning, targetName string, clusterMode bool, srcNodeID, tgtNodeID string, syncSequences bool) (*pipeline.Syncer, func(), error) {
	eng, err := engine.Get(srcEp.Engine)
	if err != nil {
		return nil, nil, err
	}

	// Track everything we open so a failure (or shutdown) closes it all.
	var closers []func()
	cleanup := func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}
	fail := func(err error) (*pipeline.Syncer, func(), error) {
		cleanup()
		return nil, nil, err
	}

	stage := time.Now()
	d.logStage(ctx, name, targetName, "connecting to the source and the target")
	connName := func(role string) string { return engine.ConnName(role, name, targetName) }
	source, err := d.openSource(ctx, eng, srcEp, connName("stream"), &closers)
	if err != nil {
		return fail(fmt.Errorf("connect source: %w", err))
	}
	sink, err := d.openSink(ctx, eng, tgtEp, connName("stream"), &closers)
	if err != nil {
		return fail(fmt.Errorf("connect target: %w", err))
	}
	if clusterMode {
		if err := enableClusterReads(source, srcNodeID); err != nil {
			return fail(err)
		}
		if err := enableOriginMarking(sink, tgtNodeID); err != nil {
			return fail(err)
		}
	}

	// Copy worker pool: parallel chunks come from having several Source/Sink
	// pairs (a Source/Sink is not concurrency-safe). Sized by the source cap,
	// bounded to at least one and to the target cap. Opened only when a copy or a
	// reseed needs it, and closed once the sync streams (pipeline/workers.go).
	poolN := workerCount(tuning.Pool)
	d.logStage(ctx, name, targetName, fmt.Sprintf("connected (%s); the %d copy connection pairs open when a copy needs them", since(stage), poolN))
	openWorkers := func(ctx context.Context) ([]copy.Worker, error) {
		ws := make([]copy.Worker, 0, poolN)
		failed := func(err error) ([]copy.Worker, error) {
			for _, w := range ws {
				_ = w.Src.Close(context.Background())
				_ = w.Sink.Close(context.Background())
			}
			return nil, err
		}
		for i := 0; i < poolN; i++ {
			src, err := eng.NewSource(engine.Named(srcEp.Conn.ConnConfig(), connName("worker")))
			if err == nil {
				err = src.Connect(ctx)
			}
			if err != nil {
				return failed(fmt.Errorf("connect copy source: %w", err))
			}
			sk, err := eng.NewSink(engine.Named(tgtEp.Conn.ConnConfig(), connName("worker")))
			if err == nil {
				err = sk.Connect(ctx)
			}
			if err != nil {
				_ = src.Close(context.Background())
				return failed(fmt.Errorf("connect copy target: %w", err))
			}
			ws = append(ws, copy.Worker{Src: src, Sink: sk})
			if clusterMode {
				if err := enableClusterReads(src, srcNodeID); err != nil {
					return failed(err)
				}
				if err := enableOriginMarking(sk, tgtNodeID); err != nil {
					return failed(err)
				}
			} else if err := d.useWriteRoute(ctx, name, targetName, src, sk, false); err != nil {
				return failed(err)
			}
			// Engines that filter copy reads by the selection (Redis: a key-glob SCAN)
			// need each copy source to hold the sync's selection before the copy layer
			// introspects it per table (first write wins). Only those engines: for
			// Postgres and MySQL it would be a full re-read of the schema per connection.
			if h, ok := src.(engine.CopySelectionHolder); ok && h.HoldsCopySelection() {
				if _, err := src.Introspect(ctx, sel); err != nil {
					return failed(fmt.Errorf("introspect copy source: %w", err))
				}
			}
		}
		return ws, nil
	}

	// Pre-flight for the topo-ordered components; refuse to start if blocked.
	stage = time.Now()
	d.logStage(ctx, name, targetName, "reading the source's tables")
	srcSchema, err := source.Introspect(ctx, sel)
	if err != nil {
		return fail(fmt.Errorf("introspect source: %w", err))
	}
	d.logStage(ctx, name, targetName, fmt.Sprintf("source: the selection matches %s (%s); reading the target's tables",
		tablesWord(len(srcSchema.Tables)), since(stage)))
	stage = time.Now()
	tgtSchema, err := sink.Introspect(ctx, sel)
	if err != nil {
		return fail(fmt.Errorf("introspect target: %w", err))
	}
	d.logStage(ctx, name, targetName, fmt.Sprintf("target: %s (%s); running pre-flight",
		tablesWord(len(tgtSchema.Tables)), since(stage)))
	srcVer, err := source.ServerVersion(ctx)
	if err != nil {
		return fail(fmt.Errorf("source version: %w", err))
	}
	tgtVer, err := sink.ServerVersion(ctx)
	if err != nil {
		return fail(fmt.Errorf("target version: %w", err))
	}
	report := eng.Preflight(name, srcVer, tgtVer, srcSchema, tgtSchema)
	// Active-active id-allocation policing (CLAUDE.md §6, .sisyphus/multi-master-design.md §5.6, §6.3):
	// only on a cluster edge, refuse to bring up a mesh member whose replicated tables use
	// a locally-allocated integer PK/unique key — that is a silent-data-loss setup under
	// HLC-LWW. The check is pure over the (source) schema; fold its findings into the report
	// so the generic block path and any report consumer see them, then fail with the
	// specific, actionable offenders (the fix is the id strategy, not the target schema).
	if clusterMode {
		if mf := engine.MeshIDAllocationFindings(srcSchema); len(mf) > 0 {
			report.Findings = append(report.Findings, mf...)
			if detail := meshBlockDetail(mf); detail != "" {
				return fail(fmt.Errorf("active-active pre-flight blocked for %q: replicated tables use a locally-allocated integer key, unsafe in a mesh (use UUID v7 / ULID — see Rule 1 at https://replicare.rudimk.com/failover.html#rule-1-use-globally-unique-ids):%s", name, detail))
			}
		}
	}
	d.logPreflight(ctx, name, targetName, len(srcSchema.Tables), sel, report)
	if !clusterMode {
		if err := d.useWriteRoute(ctx, name, targetName, source, sink, true); err != nil {
			return fail(err)
		}
	}
	if report.Blocked() {
		return fail(fmt.Errorf("pre-flight blocked (%d blocking findings); fix them and it starts on its next attempt:%s",
			blockingCount(report), blockedDetail(report)))
	}

	syncer := &pipeline.Syncer{
		Name:             name,
		Source:           source,
		Sink:             sink,
		Target:           engine.TargetID(targetName),
		OpenWorkers:      openWorkers,
		Selection:        sel,
		Selected:         tableRefs(srcSchema),
		Store:            d.store,
		Tel:              d.tel,
		Components:       report.Components,
		Replicable:       report.Replicable,
		ChunkOpts:        engine.ChunkOptions{TargetRows: chunkRows(tuning)},
		DrainBatch:       drainBatch(tuning),
		DrainInterval:    tuning.DrainInterval.Duration(),
		ApplyConcurrency: tuning.ApplyConcurrency,
		Retention:        retentionPolicy(tuning.Retention),
		ClusterMode:      clusterMode,
		NodeID:           srcNodeID,
		SyncSequences:    syncSequences,
		// Record how many changes are copied and when the last one was. Not for Redis:
		// every pass copies every key again, so it never looks quiet.
		Activity: srcEp.Engine == "postgres" || srcEp.Engine == "mysql",
	}
	// Mark the streaming-liveness heartbeat once per pass (runSync registers the
	// key after bring-up); lets /healthz restart a wedged pod.
	key := healthKey(name, targetName)
	syncer.Heartbeat = func() { d.beat.Mark(key) }
	// The leftover-track sweep runs in the background on short-lived connections of its
	// own, never inside a streaming pass.
	syncer.OpenSource = func(ctx context.Context) (engine.Source, error) {
		s, err := eng.NewSource(engine.Named(srcEp.Conn.ConnConfig(), connName("background")))
		if err != nil {
			return nil, err
		}
		if err := s.Connect(ctx); err != nil {
			return nil, err
		}
		return s, nil
	}
	// Closing the sync also closes the copy pool, if a copy or a reseed left it open.
	return syncer, func() { syncer.DropWorkers(context.Background(), "the sync stopped"); cleanup() }, nil
}

// enableOriginMarking switches a cluster member's sink to origin-marking so its
// apply/copy writes carry the loop-suppression marker. The engine must implement
// OriginMarkingSink to be a cluster member (config validation admits only such
// engines), so a missing implementation is a build-time error, not a silent no-op.
func enableOriginMarking(sink engine.Sink, nodeID string) error {
	m, ok := sink.(engine.OriginMarkingSink)
	if !ok {
		return fmt.Errorf("engine sink does not support origin marking (cannot be a cluster member)")
	}
	m.EnableOriginMarking(nodeID)
	return nil
}

// enableClusterReads switches a cluster member's source to version-aware re-read so
// each re-read row carries its mesh version for HLC-LWW. The engine must implement
// ClusterReadSource to be a cluster member.
func enableClusterReads(src engine.Source, nodeID string) error {
	c, ok := src.(engine.ClusterReadSource)
	if !ok {
		return fmt.Errorf("engine source does not support cluster reads (cannot be a cluster member)")
	}
	c.EnableClusterReads(nodeID)
	return nil
}

func (d *Daemon) openSource(ctx context.Context, eng engine.Engine, ep *config.Endpoint, name string, closers *[]func()) (engine.Source, error) {
	s, err := eng.NewSource(engine.Named(ep.Conn.ConnConfig(), name))
	if err != nil {
		return nil, err
	}
	if err := s.Connect(ctx); err != nil {
		return nil, err
	}
	*closers = append(*closers, func() { _ = s.Close(context.Background()) })
	return s, nil
}

func (d *Daemon) openSink(ctx context.Context, eng engine.Engine, ep *config.Endpoint, name string, closers *[]func()) (engine.Sink, error) {
	s, err := eng.NewSink(engine.Named(ep.Conn.ConnConfig(), name))
	if err != nil {
		return nil, err
	}
	if err := s.Connect(ctx); err != nil {
		return nil, err
	}
	*closers = append(*closers, func() { _ = s.Close(context.Background()) })
	return s, nil
}

// retentionPolicy maps the neutral config retention block to the engine policy.
func retentionPolicy(r config.Retention) engine.RetentionPolicy {
	return engine.RetentionPolicy{
		MaxAgeSeconds: int64(r.MaxAge.Duration().Seconds()),
		MaxBytes:      r.MaxBytes.Bytes(),
	}
}

// workerCount sizes the copy pool from the connection caps: at least one pair,
// no more than either cap allows. The main source/sink connection is separate, so
// the pool draws on the remaining budget.
func workerCount(p config.Pool) int {
	n := p.MaxSourceConns - 1
	if p.MaxTargetConns-1 < n {
		n = p.MaxTargetConns - 1
	}
	if n < 1 {
		return 1
	}
	return n
}

// chunkRows / drainBatch pick conservative defaults; per-engine CDC tuning can
// override these later via the engine block (CLAUDE.md §11).
func chunkRows(config.Tuning) int { return 10000 }

// drainBatch is the max dirty deltas applied per table per drain pass. It is the
// per-table streaming throughput ceiling together with drain_interval
// (~drain_batch/drain_interval rows/s per table). Configurable via
// tuning.drain_batch; applyDefaults fills the conservative 1000 default, so a
// zero here (an unvalidated caller) still falls back rather than draining nothing.
func drainBatch(t config.Tuning) int {
	if t.DrainBatch > 0 {
		return t.DrainBatch
	}
	return defaultDrainBatchFallback
}

// defaultDrainBatchFallback mirrors config.defaultDrainBatch for the zero-value
// guard above (the config package owns the canonical default applied at load).
const defaultDrainBatchFallback = 1000

func blockingCount(r *engine.PreflightReport) int {
	n := 0
	for _, f := range r.Findings {
		if f.Severity == engine.SevBlock {
			n++
		}
	}
	return n
}

// meshBlockDetail renders the blocking mesh id-allocation findings as an indented,
// newline-separated list for the startup refusal message; empty when none block.
func meshBlockDetail(findings []engine.Finding) string {
	var b strings.Builder
	for _, f := range findings {
		if f.Severity == engine.SevBlock {
			fmt.Fprintf(&b, "\n  - %s", f.Message)
		}
	}
	return b.String()
}

// tableRefs lists the tables an introspection found.
func tableRefs(sc *engine.Schema) []engine.TableRef {
	out := make([]engine.TableRef, len(sc.Tables))
	for i, t := range sc.Tables {
		out[i] = t.Ref
	}
	return out
}
