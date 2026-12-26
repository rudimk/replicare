package plan

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/pipeline"
	"github.com/rudimk/replicare/internal/state"
)

// Store is what plan reads from the state store (nil: nothing is copied yet as far as
// plan knows).
type Store interface {
	ListCopyProgress(ctx context.Context, sync string) ([]state.CopyProgress, error)
}

// Options tunes a run.
type Options struct {
	// Timeout bounds each connect. Reads on the databases carry their own limits.
	Timeout time.Duration
	// Progress, when set, is told what is happening.
	Progress func(string)
}

// storageOrderMin is the size below which a table is never read in storage order under
// copy_order auto (the source's own rule, here only to skip asking for small tables).
const storageOrderMin = 1 << 30

// Collect works out the plan for one sync. It reads catalogs and statistics on both
// ends and the copy progress in the state store; it changes nothing anywhere.
func Collect(ctx context.Context, cfg *config.Config, store Store, name string, opts Options) SyncPlan {
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	say := func(format string, a ...any) {
		if opts.Progress != nil {
			opts.Progress(fmt.Sprintf("sync %s: ", name) + fmt.Sprintf(format, a...))
		}
	}
	p := SyncPlan{Sync: name}
	var sync *config.Sync
	for _, s := range cfg.Syncs {
		if s.Name == name {
			sync = s
		}
	}
	if sync == nil {
		p.Error = fmt.Sprintf("sync %q is not in the config", name)
		return p
	}
	p.Source, p.Paused = sync.Source, !sync.IsEnabled()
	srcEp := cfg.Sources[sync.Source]
	if srcEp == nil {
		p.Error = fmt.Sprintf("source %q is not in the config", sync.Source)
		return p
	}
	p.Engine = srcEp.Engine
	eng, err := engine.Get(srcEp.Engine)
	if err != nil {
		p.Error = err.Error()
		return p
	}
	sel := engine.Selection{Include: sync.Include, Exclude: sync.Exclude}

	say("reading the source's tables")
	src, err := eng.NewSource(engine.Named(srcEp.Conn.ConnConfig(), engine.ConnName("plan", name, "")))
	if err == nil {
		cctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		err = src.Connect(cctx)
		cancel()
	}
	if err != nil {
		p.Error = "cannot reach the source: " + err.Error()
		return p
	}
	defer func() { _ = src.Close(context.Background()) }()
	srcSchema, err := src.Introspect(ctx, sel)
	if err != nil {
		p.Error = "cannot read the source's tables: " + err.Error()
		return p
	}
	srcVer, err := src.ServerVersion(ctx)
	if err != nil {
		p.Error = "cannot read the source's version: " + err.Error()
		return p
	}
	p.Tables = len(srcSchema.Tables)
	if doc, ok := src.(engine.Doctor); ok {
		if c, err := doc.Checkup(ctx, engine.CheckupRequest{}); err == nil {
			conns := c.Connections
			p.SourceConns = &conns
		}
	}

	var progress []state.CopyProgress
	if store != nil {
		sctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		progress, _ = store.ListCopyProgress(sctx, name)
		cancel()
	}
	pool := workerCount(sync.Tuning.Pool)
	applyPool := 0
	if sync.Tuning.ApplyConcurrency > 1 {
		applyPool = pool
	}
	// Each target runs on source connections of its own: the streaming pair, the
	// monitor, the regular check, and the copy pool while it copies (or for good with
	// apply_concurrency above 1).
	first := true
	for _, tgtName := range sync.Targets {
		say("checking target %s", tgtName)
		tp := targetPlan(ctx, cfg, sync, tgtName, eng, src, srcSchema, srcVer, progress, opts)
		if first && tp.Error == "" {
			// Pre-flight decides which tables are replicable the same way for every target.
			p.Replicable = tp.replicable
			p.Keyless = tp.keyless
			first = false
		}
		streaming := 2 + applyPool // the streaming connection and the monitor
		if tp.RegularCheck {
			streaming++
		}
		p.Opens.Copying += 1 + pool
		p.Opens.Streaming += streaming
		tp.Opens = Opens{Copying: 1 + pool, Streaming: streaming}
		if tp.Indexes.On && len(tp.Indexes.Dropped) > 0 {
			tp.Opens.Streaming += 2 // the index rebuild, while it runs
		}
		p.Targets = append(p.Targets, tp.TargetPlan)
	}

	if cp, ok := src.(engine.CapturePlanner); ok && p.Replicable > 0 {
		say("checking what installing capture needs")
		refs := replicableRefs(srcSchema, p.Keyless)
		if c, err := cp.CapturePlan(ctx, refs); err == nil {
			p.Capture = &c
		}
	}
	p.Blocked = blockers(&p)
	return p
}

// targetResult carries what the sync-level plan takes from the first target.
type targetResult struct {
	TargetPlan
	replicable int
	keyless    []string
}

func targetPlan(ctx context.Context, cfg *config.Config, sync *config.Sync, tgtName string, eng engine.Engine,
	src engine.Source, srcSchema *engine.Schema, srcVer int, progress []state.CopyProgress, opts Options) targetResult {
	tr := targetResult{TargetPlan: TargetPlan{Name: tgtName,
		RegularCheck: cfg.ChecksRegularly(sync, tgtName), QuietWarning: cfg.WarnsWhenQuiet(sync)}}
	ep := cfg.Targets[tgtName]
	if ep == nil {
		tr.Error = fmt.Sprintf("target %q is not in the config", tgtName)
		return tr
	}
	sink, err := eng.NewSink(engine.Named(ep.Conn.ConnConfig(), engine.ConnName("plan", sync.Name, tgtName)))
	if err == nil {
		cctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		err = sink.Connect(cctx)
		cancel()
	}
	if err != nil {
		tr.Error = "cannot reach the target: " + err.Error()
		return tr
	}
	defer func() { _ = sink.Close(context.Background()) }()
	sel := engine.Selection{Include: sync.Include, Exclude: sync.Exclude}
	tgtSchema, err := sink.Introspect(ctx, sel)
	if err != nil {
		tr.Error = "cannot read the target's tables: " + err.Error()
		return tr
	}
	tgtVer, err := sink.ServerVersion(ctx)
	if err != nil {
		tr.Error = "cannot read the target's version: " + err.Error()
		return tr
	}
	tr.WriteRoute = tgtSchema.Capabilities.WriteRoute
	report := eng.Preflight(sync.Name, srcVer, tgtVer, srcSchema, tgtSchema)
	tr.replicable = len(report.Replicable)
	for _, s := range report.Skipped {
		tr.keyless = append(tr.keyless, fmt.Sprintf("%s (%s)", s.Table, s.Reason))
	}
	for _, f := range report.Findings {
		if f.Category == engine.FindingWriteRoute && f.Severity != engine.SevBlock {
			continue // WriteRoute says it
		}
		if f.Severity >= engine.SevWarn {
			tr.Findings = append(tr.Findings, f)
		}
	}
	sort.SliceStable(tr.Findings, func(i, j int) bool { return tr.Findings[i].Severity > tr.Findings[j].Severity })
	tr.Groups = len(report.Components)
	if doc, ok := sink.(engine.Doctor); ok {
		if c, err := doc.Checkup(ctx, engine.CheckupRequest{}); err == nil {
			conns := c.Connections
			tr.Conns = &conns
		}
	}

	// The copy left to do.
	done := map[engine.TableRef]bool{}
	for _, cp := range progress {
		if string(cp.Target) == tgtName && cp.Done {
			done[cp.Table] = true
		}
	}
	tr.Copy.Skip = sync.SkipsInitialCopy()
	var toCopy []engine.TableRef
	for _, t := range report.Replicable {
		if done[t] {
			tr.Copy.Copied++
			continue
		}
		if tr.Copy.Skip {
			continue
		}
		toCopy = append(toCopy, t)
	}
	tr.Copy.ToCopy = len(toCopy)
	sizes := map[engine.TableRef]int64{}
	if est, ok := src.(engine.RowEstimator); ok && len(toCopy) > 0 {
		if rows, err := est.EstimateRows(ctx, toCopy); err == nil {
			for _, n := range rows {
				tr.Copy.Rows += max(n, 0)
			}
		}
	}
	if est, ok := src.(engine.TableSizeEstimator); ok && len(toCopy) > 0 {
		if b, err := est.EstimateTableBytes(ctx, toCopy); err == nil {
			sizes = b
			for _, n := range b {
				tr.Copy.Bytes += n
			}
		}
	}
	if so, ok := src.(engine.StorageOrderReader); ok && sync.ReadOrder() != config.CopyOrderKey {
		pref := engine.CopyOrder(sync.ReadOrder())
		for _, t := range toCopy {
			if pref == engine.CopyOrderAuto && sizes[t] < storageOrderMin {
				continue
			}
			if c, err := so.StorageOrder(ctx, t, pref); err == nil && c.Use {
				tr.Copy.StorageOrder = append(tr.Copy.StorageOrder, fmt.Sprintf("%s (%s)", t, c.Reason))
			}
		}
	}

	// The target's plain indexes during the copy.
	if d, ok := sink.(engine.IndexDeferrer); ok && cfg.DefersIndexes(sync, tgtName) {
		tr.Indexes.On = true
		if len(toCopy) > 0 {
			idx, skips, err := d.DeferrableIndexes(ctx, toCopy)
			if err != nil {
				tr.Indexes.Kept = append(tr.Indexes.Kept, "could not read the target's indexes: "+err.Error())
			}
			for _, x := range idx {
				tr.Indexes.Dropped = append(tr.Indexes.Dropped, fmt.Sprintf("%s: %s", x.Table, x.Name))
			}
			for _, k := range skips {
				tr.Indexes.Kept = append(tr.Indexes.Kept, fmt.Sprintf("%s: %s", k.Table, k.Reason))
			}
		}
	}

	// The target's own triggers.
	if g, ok := sink.(engine.TriggerGuard); ok && cfg.GuardsTargetTriggers(sync, tgtName) {
		tr.Triggers.On = true
		all, err := g.TargetTriggers(ctx, report.Replicable)
		if err == nil {
			var plan pipeline.TriggerPlan
			plan, err = pipeline.PlanTriggers(all, func() (bool, error) { return g.ReplicaModeAllowed(ctx) })
			if err == nil {
				if plan.Replica {
					for _, t := range plan.App {
						if t.Mode == "O" {
							tr.Triggers.Skipped = append(tr.Triggers.Skipped, fmt.Sprintf("%s: %s", t.Table, t.Name))
						}
					}
				} else if plan.Ordinary > 0 {
					tr.Triggers.NoReplicaWhy = "this role may not use replica mode on the target"
					if plan.Capture {
						tr.Triggers.NoReplicaWhy = "the target also holds replicare's own change capture on these tables, which must see replicare's writes"
					}
				}
				for _, t := range plan.Off {
					tr.Triggers.Off = append(tr.Triggers.Off, fmt.Sprintf("%s: %s (back on: %s)", t.Table, t.Name, g.RestoreStatement(t)))
				}
				for _, t := range plan.NotOwned {
					tr.Triggers.NotOwned = append(tr.Triggers.NotOwned, fmt.Sprintf("%s: %s", t.Table, t.Name))
				}
			}
		}
		if err != nil {
			tr.Triggers.NotOwned = append(tr.Triggers.NotOwned, "could not read the target's triggers: "+err.Error())
		}
	}
	return tr
}

// blockers lists what stops the sync from starting.
func blockers(p *SyncPlan) []string {
	var out []string
	if p.Error != "" {
		return []string{p.Error}
	}
	if p.Tables == 0 {
		out = append(out, "the selection matches no table on the source")
	} else if p.Replicable == 0 && len(p.Targets) > 0 && p.Targets[0].Error == "" {
		out = append(out, "none of the tables the selection matches has a primary key or unique key")
	}
	if p.Capture != nil && len(p.Capture.Problems) > 0 {
		out = append(out, fmt.Sprintf("capture can't be installed on the source (%d problems)", len(p.Capture.Problems)))
	}
	for _, t := range p.Targets {
		if t.Error != "" {
			out = append(out, fmt.Sprintf("target %s: %s", t.Name, t.Error))
			continue
		}
		block := 0
		for _, f := range t.Findings {
			if f.Severity == engine.SevBlock {
				block++
			}
		}
		if block > 0 {
			out = append(out, fmt.Sprintf("target %s: %s the start", t.Name, plural(block, "schema difference blocks", "schema differences block")))
		}
		if n := len(t.Triggers.NotOwned); n > 0 {
			out = append(out, fmt.Sprintf("target %s: %s of the target's own triggers would fire on replicare's writes and this role may not switch %s off",
				t.Name, fmt.Sprint(n), plural(n, "it", "them")))
		}
	}
	return out
}

// workerCount is the copy pool's size for a sync (the daemon's rule).
func workerCount(p config.Pool) int {
	n := min(p.MaxSourceConns-1, p.MaxTargetConns-1)
	return max(n, 1)
}

// replicableRefs are the source's tables minus the keyless ones.
func replicableRefs(sc *engine.Schema, keyless []string) []engine.TableRef {
	skip := map[string]bool{}
	for _, k := range keyless {
		skip[strings.SplitN(k, " (", 2)[0]] = true
	}
	var out []engine.TableRef
	for _, t := range sc.Tables {
		if !skip[t.Ref.String()] {
			out = append(out, t.Ref)
		}
	}
	return out
}

// plural writes n with the singular or plural form: "1 table", "2 tables".
func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}
