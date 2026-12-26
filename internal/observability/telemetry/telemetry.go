// Package telemetry is the cross-channel emitter that enforces replicare's
// hard observability rule (CLAUDE.md §3.4/§10): a degrading target — unreachable
// and/or its delta backlog climbing toward the retention cap — must be visible in
// metrics, logs, AND traces simultaneously, never just one channel. It bundles
// the Prometheus registry, the OTel tracer, an slog logger, and an optional
// durable event sink behind one facade so an emit site fires every channel with a
// single call and they cannot fall out of sync.
package telemetry

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
	"github.com/rudimk/replicare/internal/observability/prom"
	"github.com/rudimk/replicare/internal/observability/tracing"
	"github.com/rudimk/replicare/internal/state"
)

// EventSink persists an operational event (the StateStore's RecordEvent). It is
// optional; a nil sink skips the durable channel.
type EventSink interface {
	RecordEvent(ctx context.Context, e state.Event) error
}

// Telemetry fans one observation out to every channel. Any channel may be nil
// (metrics/events) or defaulted (tracer→noop, log→slog.Default), so the same
// facade works in tests, one-shot CLIs, and the daemon.
type Telemetry struct {
	reg    *prom.Registry
	tracer *tracing.Tracer
	log    *slog.Logger
	events EventSink
	eta    *etaTracker

	// mu guards indexBuild: the label values of each target's index-build info series,
	// so the next update can remove it (one series per target).
	mu         sync.Mutex
	indexBuild map[string][]string
}

// New builds a Telemetry. A nil registry disables metrics; a nil tracer becomes
// a no-op tracer; a nil logger becomes slog.Default; a nil sink skips durable
// events.
func New(reg *prom.Registry, tracer *tracing.Tracer, log *slog.Logger, events EventSink) *Telemetry {
	if tracer == nil {
		tracer = tracing.Noop()
	}
	if log == nil {
		log = slog.Default()
	}
	return &Telemetry{reg: reg, tracer: tracer, log: log, events: events, eta: newETATracker()}
}

// --- Metric emitters (all guard a nil registry) ---

// SetTargetUp sets the per-target reachability gauge (1=up, 0=down).
func (t *Telemetry) SetTargetUp(sync string, target engine.TargetID, up bool) {
	if t.reg == nil {
		return
	}
	v := 0.0
	if up {
		v = 1
	}
	t.reg.Gauge(observability.MetricTargetUp).WithLabelValues(sync, string(target)).Set(v)
}

// SetTargetDBBytes sets the per-target database-size gauge (engines that report
// it — Postgres/MySQL; unset for engines that don't).
func (t *Telemetry) SetTargetDBBytes(sync string, target engine.TargetID, bytes int64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricTargetDBBytes).WithLabelValues(sync, string(target)).Set(float64(bytes))
}

// SetSourceUp sets the per-sync source reachability gauge (1=up, 0=down).
func (t *Telemetry) SetSourceUp(sync string, up bool) {
	if t.reg == nil {
		return
	}
	v := 0.0
	if up {
		v = 1
	}
	t.reg.Gauge(observability.MetricSourceUp).WithLabelValues(sync).Set(v)
}

// SetSourceDBBytes sets the per-sync source database-size gauge (engines that
// report it — Postgres/MySQL; unset for engines that don't).
func (t *Telemetry) SetSourceDBBytes(sync string, bytes int64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricSourceDBBytes).WithLabelValues(sync).Set(float64(bytes))
}

// SetSourceReplicatedBytes sets the per-sync source replicated-data-size gauge:
// just the selected tables, so it is comparable to the target (unlike the
// whole-DB gauge, which also counts replicare's capture schema and unreplicated
// tables). Engines that report it — Postgres/MySQL; unset otherwise.
func (t *Telemetry) SetSourceReplicatedBytes(sync string, bytes int64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricSourceReplicatedBytes).WithLabelValues(sync).Set(float64(bytes))
}

// SetTargetReplicatedBytes sets the per-target replicated-data-size gauge: just
// the selected tables, comparable to the source's replicated-data gauge. Engines
// that report it — Postgres/MySQL; unset otherwise.
func (t *Telemetry) SetTargetReplicatedBytes(sync string, target engine.TargetID, bytes int64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricTargetReplicatedBytes).WithLabelValues(sync, string(target)).Set(float64(bytes))
}

// SetBacklog publishes a target/table's unconsumed-delta backlog gauges. component
// is the table's FK-component id (for per-component rollups; CLAUDE.md §8.1).
func (t *Telemetry) SetBacklog(sync string, target engine.TargetID, table engine.TableRef, component string, bl engine.DeltaBacklog) {
	if t.reg == nil {
		return
	}
	tbl := table.String()
	t.reg.Gauge(observability.MetricDeltaBacklog).WithLabelValues(sync, string(target), tbl, component).Set(float64(bl.Rows))
	t.reg.Gauge(observability.MetricDeltaBacklogBytes).WithLabelValues(sync, string(target), tbl, component).Set(float64(bl.Bytes))
	t.reg.Gauge(observability.MetricDeltaOldestAgeSeconds).WithLabelValues(sync, string(target), tbl, component).Set(bl.OldestAge.Seconds())
	t.etaBacklog(sync, target, table, bl)
}

// AddPurged advances the purged-delta counter.
func (t *Telemetry) AddPurged(sync string, table engine.TableRef, n int64) {
	if t.reg == nil || n <= 0 {
		return
	}
	t.reg.Counter(observability.MetricDeltaPurgedTotal).WithLabelValues(sync, table.String()).Add(float64(n))
}

// AddTrackLeftoversRemoved counts leftover track rows the background sweep removed.
func (t *Telemetry) AddTrackLeftoversRemoved(sync string, target engine.TargetID, table engine.TableRef, n int64) {
	if t == nil || t.reg == nil || n <= 0 {
		return
	}
	t.reg.Counter(observability.MetricTrackLeftoversRemovedTotal).WithLabelValues(sync, string(target), table.String()).Add(float64(n))
}

// SetCopySkipped publishes how many of a target's tables were marked copied without
// being copied, by where their check stands. Every state is set, so a count that
// drops to 0 shows as 0 rather than keeping its old value.
func (t *Telemetry) SetCopySkipped(sync string, target engine.TargetID, pending, ok, drift, off int) {
	if t == nil || t.reg == nil {
		return
	}
	g := t.reg.Gauge(observability.MetricCopySkippedTables)
	g.WithLabelValues(sync, string(target), "pending").Set(float64(pending))
	g.WithLabelValues(sync, string(target), "ok").Set(float64(ok))
	g.WithLabelValues(sync, string(target), "drift").Set(float64(drift))
	g.WithLabelValues(sync, string(target), "off").Set(float64(off))
}

// SetTablesToCheck publishes how many tables wait for an automatic check against the
// source, by where it stands.
func (t *Telemetry) SetTablesToCheck(sync string, target engine.TargetID, pending, repairing, ok, drift int) {
	if t == nil || t.reg == nil {
		return
	}
	g := t.reg.Gauge(observability.MetricTablesToCheck)
	g.WithLabelValues(sync, string(target), "pending").Set(float64(pending))
	g.WithLabelValues(sync, string(target), "repairing").Set(float64(repairing))
	g.WithLabelValues(sync, string(target), "ok").Set(float64(ok))
	g.WithLabelValues(sync, string(target), "drift").Set(float64(drift))
}

// tableCheckStates are the values replicare_table_check_info's state label takes.
var tableCheckStates = []string{"not_checked", "ok", "repairing", "differs", "failed"}

// SetTableCheck publishes where the regular check of one table stands: its state (one
// series per table), the rows that differed at the last comparison, and, once it has
// matched, when it last did (lastOK zero: never).
func (t *Telemetry) SetTableCheck(sync string, target engine.TargetID, table engine.TableRef, st string, rowsDifferent int, lastOK time.Time) {
	if t == nil || t.reg == nil {
		return
	}
	g := t.reg.Gauge(observability.MetricTableCheckInfo)
	for _, other := range tableCheckStates {
		if other != st {
			g.DeleteLabelValues(sync, string(target), table.String(), other)
		}
	}
	g.WithLabelValues(sync, string(target), table.String(), st).Set(1)
	t.reg.Gauge(observability.MetricTableCheckRowsDifferent).WithLabelValues(sync, string(target), table.String()).Set(float64(rowsDifferent))
	if !lastOK.IsZero() {
		t.reg.Gauge(observability.MetricTableCheckLastOK).WithLabelValues(sync, string(target), table.String()).Set(float64(lastOK.Unix()))
	}
}

// SetCheckProgress publishes the rows compared so far in the table being compared now.
func (t *Telemetry) SetCheckProgress(sync string, target engine.TargetID, table engine.TableRef, rows int64) {
	if t == nil || t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricCheckRowsCompared).WithLabelValues(sync, string(target), table.String()).Set(float64(rows))
}

// ClearCheckProgress removes a table's rows-compared series once its comparison ends.
func (t *Telemetry) ClearCheckProgress(sync string, target engine.TargetID, table engine.TableRef) {
	if t == nil || t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricCheckRowsCompared).DeleteLabelValues(sync, string(target), table.String())
}

// AddCheckRequeued counts rows the regular check queued to be written again, and key
// ranges it narrowed because a read ran past the time limit.
func (t *Telemetry) AddCheckRequeued(sync string, target engine.TargetID, table engine.TableRef, rows, narrowed int) {
	if t == nil || t.reg == nil {
		return
	}
	if rows > 0 {
		t.reg.Counter(observability.MetricCheckRowsRequeuedTotal).WithLabelValues(sync, string(target), table.String()).Add(float64(rows))
	}
	if narrowed > 0 {
		t.reg.Counter(observability.MetricCheckRangesNarrowedTotal).WithLabelValues(sync, string(target), table.String()).Add(float64(narrowed))
	}
}

// SetLastChange publishes when the sync last copied a change to the target.
func (t *Telemetry) SetLastChange(sync string, target engine.TargetID, at time.Time) {
	if t == nil || t.reg == nil || at.IsZero() {
		return
	}
	t.reg.Gauge(observability.MetricLastChangeCopied).WithLabelValues(sync, string(target)).Set(float64(at.Unix()))
}

// AddChangesCopied counts changes copied to the target while streaming.
func (t *Telemetry) AddChangesCopied(sync string, target engine.TargetID, n int64) {
	if t == nil || t.reg == nil || n <= 0 {
		return
	}
	t.reg.Counter(observability.MetricChangesCopiedTotal).WithLabelValues(sync, string(target)).Add(float64(n))
}

// SetSourceQuiet publishes the quiet-source warning: judged is false while there is too
// little history (both series are removed), quiet whether no change has arrived for
// longer than usual, longest the longest quiet spell of the last week.
func (t *Telemetry) SetSourceQuiet(sync string, target engine.TargetID, judged, quiet bool, longest time.Duration) {
	if t == nil || t.reg == nil {
		return
	}
	q := t.reg.Gauge(observability.MetricSourceQuiet)
	l := t.reg.Gauge(observability.MetricSourceLongestQuiet)
	if !judged {
		q.DeleteLabelValues(sync, string(target))
		l.DeleteLabelValues(sync, string(target))
		return
	}
	v := 0.0
	if quiet {
		v = 1
	}
	q.WithLabelValues(sync, string(target)).Set(v)
	l.WithLabelValues(sync, string(target)).Set(longest.Seconds())
}

// SetTablesNotReplicated publishes how many tables the selection matches that the sync
// does not replicate because they were created after it started.
func (t *Telemetry) SetTablesNotReplicated(sync string, target engine.TargetID, n int) {
	if t == nil || t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricTablesNotReplicated).WithLabelValues(sync, string(target)).Set(float64(n))
}

// SetSyncStartFailed marks a sync target's start-up as failed and waiting to be retried
// (true), or running (false).
func (t *Telemetry) SetSyncStartFailed(sync, target string, failed bool) {
	if t == nil || t.reg == nil {
		return
	}
	v := 0.0
	if failed {
		v = 1
	}
	t.reg.Gauge(observability.MetricSyncStartFailed).WithLabelValues(sync, target).Set(v)
}

// IncSyncStartFailure counts one failed start-up attempt of a sync target.
func (t *Telemetry) IncSyncStartFailure(sync, target string) {
	if t == nil || t.reg == nil {
		return
	}
	t.reg.Counter(observability.MetricSyncStartFailuresTotal).WithLabelValues(sync, target).Inc()
}

// SetSyncTables publishes how many tables a sync target replicates.
func (t *Telemetry) SetSyncTables(sync, target string, n int) {
	if t == nil || t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricSyncTables).WithLabelValues(sync, target).Set(float64(n))
}

// SetPurgeSeconds records how long a table's last delta purge took.
func (t *Telemetry) SetPurgeSeconds(sync string, table engine.TableRef, seconds float64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricDeltaPurgeSeconds).WithLabelValues(sync, table.String()).Set(seconds)
}

// IncReseed advances the forced-reseed counter for a target.
func (t *Telemetry) IncReseed(sync string, target engine.TargetID) {
	if t.reg == nil {
		return
	}
	t.reg.Counter(observability.MetricReseedTotal).WithLabelValues(sync, string(target)).Inc()
}

// ObserveApplyBatch records an apply-batch duration.
func (t *Telemetry) ObserveApplyBatch(sync string, target engine.TargetID, seconds float64) {
	if t.reg == nil {
		return
	}
	t.reg.Histogram(observability.MetricApplyBatchSeconds).WithLabelValues(sync, string(target)).Observe(seconds)
}

// SetReplicationLag publishes a target/table's replication lag (the age of the
// oldest unconsumed delta, or 0 when caught up).
func (t *Telemetry) SetReplicationLag(sync string, target engine.TargetID, table engine.TableRef, component string, seconds float64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricReplicationLagSeconds).WithLabelValues(sync, string(target), table.String(), component).Set(seconds)
}

// SetDeleteLag publishes how long the last completed delete-reconciliation sweep
// took for a unit — the staleness signal for Redis's capture-less deletes (RM8).
func (t *Telemetry) SetDeleteLag(sync string, target engine.TargetID, table engine.TableRef, seconds float64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricDeleteReconcileLag).WithLabelValues(sync, string(target), table.String()).Set(seconds)
}

// AddDeletes advances the delete-sweep counter for a unit.
func (t *Telemetry) AddDeletes(sync string, target engine.TargetID, table engine.TableRef, n int64) {
	if t.reg == nil || n <= 0 {
		return
	}
	t.reg.Counter(observability.MetricDeletesReconciled).WithLabelValues(sync, string(target), table.String()).Add(float64(n))
}

// SetThroughput publishes the current apply/copy throughput for a sync (rows/sec).
func (t *Telemetry) SetThroughput(sync string, rowsPerSec float64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricThroughputRows).WithLabelValues(sync).Set(rowsPerSec)
}

// SetPhase marks a table's current lifecycle phase (initial_copy/streaming) as an
// info gauge (value 1 on the active phase label).
func (t *Telemetry) SetPhase(sync string, table engine.TableRef, phase string) {
	if t.reg == nil {
		return
	}
	g := t.reg.Gauge(observability.MetricPhaseInfo)
	// Exactly one phase series per table: clear the other phases so a table that moved
	// initial_copy → streaming does not report both.
	for _, other := range tablePhases {
		if other != phase {
			g.DeleteLabelValues(sync, table.String(), other)
		}
	}
	g.WithLabelValues(sync, table.String(), phase).Set(1)
	t.etaPhase(sync, table, phase)
}

// tablePhases are the values replicare_table_phase_info's phase label takes (the
// state.Phase values; listed here to keep telemetry free of a state import).
var tablePhases = []string{"initial_copy", "streaming"}

// SetTargetWriteRoute publishes how a target is written to: 1 on the route in use, 0 on
// the other.
func (t *Telemetry) SetTargetWriteRoute(sync, target, route string) {
	if t.reg == nil {
		return
	}
	g := t.reg.Gauge(observability.MetricTargetWriteRoute)
	for _, r := range []string{engine.RouteRestore, engine.RouteCommands} {
		v := 0.0
		if r == route {
			v = 1
		}
		g.WithLabelValues(sync, target, r).Set(v)
	}
}

// AddRowsCopied advances the initial-copy rows counter for a table.
func (t *Telemetry) AddRowsCopied(sync string, table engine.TableRef, n int64) {
	if t.reg == nil || n <= 0 {
		return
	}
	t.reg.Counter(observability.MetricRowsCopiedTotal).WithLabelValues(sync, table.String()).Add(float64(n))
	t.etaRowsCopied(sync, table, n)
}

// SetRowsCopiedTarget publishes the estimated total rows to copy for a table (the
// progress denominator).
func (t *Telemetry) SetRowsCopiedTarget(sync string, table engine.TableRef, total int64) {
	if t.reg == nil {
		return
	}
	t.reg.Gauge(observability.MetricRowsCopiedTarget).WithLabelValues(sync, table.String()).Set(float64(total))
	t.etaCopyEstimate(sync, table, total)
}

// IncError advances the error counter for a category (e.g. "drain", "apply").
func (t *Telemetry) IncError(sync, category string) {
	if t.reg == nil {
		return
	}
	t.reg.Counter(observability.MetricErrorsTotal).WithLabelValues(sync, category).Inc()
}

// --- Span helper ---

// StartDrainSpan starts a delta-drain span carrying the target/table backlog
// context, so if the drain fails the span already has the blast-radius
// attributes (CLAUDE.md §3.4). The caller ends the span (via TargetReachable /
// TargetUnreachable, or span.End()).
func (t *Telemetry) StartDrainSpan(ctx context.Context, sync string, target engine.TargetID,
	table engine.TableRef, bl engine.DeltaBacklog, proximity float64) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, observability.SpanDeltaDrain,
		tracing.AttrSync(sync), tracing.AttrTarget(string(target)), tracing.AttrTable(table.String()),
		tracing.AttrDeltaBacklog(bl.Rows), tracing.AttrOldestAgeSeconds(bl.OldestAge.Seconds()),
		tracing.AttrRetentionProximity(proximity))
}

// --- Cross-channel emitters ---

// TargetUnreachable fires ALL channels for an unreachable target during a drain
// (CLAUDE.md §3.4): span → error status + error event; metrics → reachability
// gauge 0 + backlog gauges; log → ERROR target.unreachable with backlog/cause;
// durable event. span may be nil (no active drain span).
func (t *Telemetry) TargetUnreachable(ctx context.Context, span trace.Span, sync string,
	target engine.TargetID, table engine.TableRef, component string, bl engine.DeltaBacklog, proximity float64, cause error) {

	if span != nil {
		tracing.Fail(span, cause)
	}
	t.SetTargetUp(sync, target, false)
	t.SetBacklog(sync, target, table, component, bl)
	if t.reg != nil {
		t.etaTargetDown(sync, target)
	}

	t.log.LogAttrs(ctx, slog.LevelError, "target unreachable",
		slog.String("event", observability.EventTargetUnreachable),
		slog.String(observability.AttrSync, sync),
		slog.String(observability.AttrTarget, string(target)),
		slog.String(observability.AttrTable, table.String()),
		slog.Int64(observability.AttrDeltaBacklog, bl.Rows),
		slog.Float64(observability.AttrOldestAgeSeconds, bl.OldestAge.Seconds()),
		slog.Float64(observability.AttrRetentionProx, proximity),
		slog.String(observability.AttrError, cause.Error()))

	t.recordEvent(ctx, state.Event{
		Sync: sync, Target: string(target), Table: table, Level: "ERROR",
		Event: observability.EventTargetUnreachable, Message: cause.Error(),
		Attrs: map[string]any{
			observability.AttrDeltaBacklog:  bl.Rows,
			observability.AttrRetentionProx: proximity,
		},
	})
}

// TargetReachable marks a target healthy again: reachability gauge 1, refreshed
// backlog gauges, and (once, on recovery) an INFO target.recovered log + event.
func (t *Telemetry) TargetReachable(ctx context.Context, sync string, target engine.TargetID,
	table engine.TableRef, component string, bl engine.DeltaBacklog) {
	t.SetTargetUp(sync, target, true)
	t.SetBacklog(sync, target, table, component, bl)
	t.log.LogAttrs(ctx, slog.LevelInfo, "target reachable",
		slog.String("event", observability.EventTargetRecovered),
		slog.String(observability.AttrSync, sync),
		slog.String(observability.AttrTarget, string(target)),
		slog.String(observability.AttrTable, table.String()))
}

// RetentionApproaching publishes backlog gauges and logs the delta backlog's
// proximity to the retention cap at an ESCALATING level — INFO below half, WARN
// past half, ERROR near the cap — so alerts fire on "backlog climbing toward the
// cap" long before a forced reseed (CLAUDE.md §3.4). At WARN and above it also
// records a durable retention.cap_approaching event.
func (t *Telemetry) RetentionApproaching(ctx context.Context, sync string, target engine.TargetID,
	table engine.TableRef, component string, bl engine.DeltaBacklog, proximity float64) {

	t.SetBacklog(sync, target, table, component, bl)
	level := slog.LevelInfo
	switch {
	case proximity >= 0.9:
		level = slog.LevelError
	case proximity >= 0.5:
		level = slog.LevelWarn
	}
	t.log.LogAttrs(ctx, level, "delta backlog approaching retention cap",
		slog.String("event", observability.EventRetentionApproach),
		slog.String(observability.AttrSync, sync),
		slog.String(observability.AttrTarget, string(target)),
		slog.String(observability.AttrTable, table.String()),
		slog.Int64(observability.AttrDeltaBacklog, bl.Rows),
		slog.Float64(observability.AttrOldestAgeSeconds, bl.OldestAge.Seconds()),
		slog.Float64(observability.AttrRetentionProx, proximity))

	if level >= slog.LevelWarn {
		t.recordEvent(ctx, state.Event{
			Sync: sync, Target: string(target), Table: table, Level: levelName(level),
			Event: observability.EventRetentionApproach,
			Attrs: map[string]any{observability.AttrRetentionProx: proximity},
		})
	}
}

// LogEvent writes an operational event to the structured log at its level (INFO when
// unset), so the events a syncer records in the state store show in the logs too.
func (t *Telemetry) LogEvent(ctx context.Context, e state.Event) {
	if t == nil || t.log == nil {
		return
	}
	level := slog.LevelInfo
	switch e.Level {
	case "WARN":
		level = slog.LevelWarn
	case "ERROR":
		level = slog.LevelError
	case "DEBUG":
		level = slog.LevelDebug
	}
	attrs := []slog.Attr{slog.String("event", e.Event), slog.String(observability.AttrSync, e.Sync)}
	if e.Target != "" {
		attrs = append(attrs, slog.String(observability.AttrTarget, e.Target))
	}
	if e.Table != (engine.TableRef{}) {
		attrs = append(attrs, slog.String(observability.AttrTable, e.Table.String()))
	}
	t.log.LogAttrs(ctx, level, e.Message, attrs...)
}

func (t *Telemetry) recordEvent(ctx context.Context, e state.Event) {
	if t.events == nil {
		return
	}
	if err := t.events.RecordEvent(ctx, e); err != nil {
		t.log.Warn("failed to record durable event", "event", e.Event, observability.AttrError, err.Error())
	}
}

func levelName(l slog.Level) string {
	switch {
	case l >= slog.LevelError:
		return "ERROR"
	case l >= slog.LevelWarn:
		return "WARN"
	default:
		return "INFO"
	}
}

// RetentionProximity is the fraction (0..1, clamped) of the nearest ACTIVE
// retention cap the backlog has reached — the max of the age and size ratios.
// Zero when no cap is set. It is the headline "how close to a forced reseed?"
// signal shared by the log escalation and the AttrRetentionProx attribute.
func RetentionProximity(bl engine.DeltaBacklog, ret engine.RetentionPolicy) float64 {
	prox := 0.0
	if ret.MaxAgeSeconds > 0 {
		if r := bl.OldestAge.Seconds() / float64(ret.MaxAgeSeconds); r > prox {
			prox = r
		}
	}
	if ret.MaxBytes > 0 {
		if r := float64(bl.Bytes) / float64(ret.MaxBytes); r > prox {
			prox = r
		}
	}
	if prox > 1 {
		prox = 1
	}
	return prox
}
