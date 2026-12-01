package cutover

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/doctor"
)

// Options tunes a run.
type Options struct {
	// Targets narrows the check to these targets (empty: every target of the sync).
	Targets []string
	// Watch is how long the source's writes are watched (0: not watched).
	Watch time.Duration
	// Timeout bounds each connect and each state-store read. Reads on the databases
	// carry the server's own limit.
	Timeout time.Duration
	// Progress, when set, is told what is happening.
	Progress func(string)
}

// role names the check's connections (engine.ConnName).
const role = "cutover"

// Collect gathers the facts about one sync. Nothing it does writes anywhere: the counters
// are read with the reseed's dry run, capture with the capture plan.
func Collect(ctx context.Context, cfg *config.Config, store doctor.Store, name, configPath string, opts Options) *Facts {
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	say := func(format string, a ...any) {
		if opts.Progress != nil {
			opts.Progress(fmt.Sprintf("sync %s: ", name) + fmt.Sprintf(format, a...))
		}
	}
	f := &Facts{Sync: name, ConfigPath: configPath, RegularCheck: map[string]bool{}}
	var sync *config.Sync
	for _, s := range cfg.Syncs {
		if s.Name == name {
			sync = s
		}
	}
	f.Doctor = doctor.Collect(ctx, cfg, store, name, doctor.Options{Watch: opts.Watch, Timeout: opts.Timeout,
		Progress: opts.Progress, Role: role})
	if sync == nil {
		return f
	}
	f.Targets = opts.Targets
	if len(f.Targets) == 0 {
		f.Targets = append([]string(nil), sync.Targets...)
	}
	f.SyncSequences = sync.SyncsSequences()
	for _, t := range f.Targets {
		f.RegularCheck[t] = cfg.ChecksRegularly(sync, t)
	}
	sel := engine.Selection{Include: sync.Include, Exclude: sync.Exclude}

	say("reading the source's tables")
	srcSchema, err := introspect(ctx, cfg.Sources[sync.Source], sel, engine.ConnName(role, name, ""), opts.Timeout, true)
	if err != nil {
		f.TablesError = err.Error()
	} else {
		for _, t := range srcSchema.Tables {
			if t.HasUsableKey() {
				f.Tables = append(f.Tables, t.Ref.String())
			} else {
				f.Keyless = append(f.Keyless, t.Ref.String())
			}
		}
	}

	for _, t := range f.Targets {
		if ctx.Err() != nil {
			return f
		}
		if !f.SyncSequences {
			say("reading target %s's counters", t)
			if s := sequences(ctx, cfg.Targets[t], sel, engine.ConnName(role, name, t), opts.Timeout, say); s != nil {
				if f.Sequences == nil {
					f.Sequences = map[string]*Sequences{}
				}
				f.Sequences[t] = s
			}
		}
		if b := wayBack(ctx, cfg, sync, t, opts.Timeout, say); b != nil {
			if f.Back == nil {
				f.Back = map[string]*Back{}
			}
			f.Back[t] = b
		}
	}
	return f
}

// introspect reads the tables a selection matches on one end (source: true for a
// Source, false for a Sink).
func introspect(ctx context.Context, ep *config.Endpoint, sel engine.Selection, connName string, timeout time.Duration, source bool) (*engine.Schema, error) {
	if ep == nil {
		return nil, fmt.Errorf("not in the config")
	}
	eng, err := engine.Get(ep.Engine)
	if err != nil {
		return nil, err
	}
	cc := engine.Named(ep.Conn.ConnConfig(), connName)
	if source {
		src, err := eng.NewSource(cc)
		if err != nil {
			return nil, err
		}
		if err := connect(ctx, src.Connect, timeout); err != nil {
			return nil, fmt.Errorf("cannot reach it: %w", err)
		}
		defer func() { _ = src.Close(context.Background()) }()
		return src.Introspect(ctx, sel)
	}
	sink, err := eng.NewSink(cc)
	if err != nil {
		return nil, err
	}
	if err := connect(ctx, sink.Connect, timeout); err != nil {
		return nil, fmt.Errorf("cannot reach it: %w", err)
	}
	defer func() { _ = sink.Close(context.Background()) }()
	return sink.Introspect(ctx, sel)
}

func connect(ctx context.Context, fn func(context.Context) error, timeout time.Duration) error {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return fn(cctx)
}

// sequences reads every counter of the target's replicated tables against the largest
// value in its column, with the reseed's dry run (reads only). nil: the engine has no
// counters to reseed.
func sequences(ctx context.Context, ep *config.Endpoint, sel engine.Selection, connName string, timeout time.Duration,
	say func(string, ...any)) *Sequences {
	if ep == nil {
		return &Sequences{Error: "not in the config"}
	}
	eng, err := engine.Get(ep.Engine)
	if err != nil {
		return &Sequences{Error: err.Error()}
	}
	sink, err := eng.NewSink(engine.Named(ep.Conn.ConnConfig(), connName))
	if err != nil {
		return &Sequences{Error: err.Error()}
	}
	if _, ok := sink.(engine.SequenceReseeder); !ok {
		return nil
	}
	if err := connect(ctx, sink.Connect, timeout); err != nil {
		return &Sequences{Error: "cannot reach the target: " + err.Error()}
	}
	defer func() { _ = sink.Close(context.Background()) }()
	schema, err := sink.Introspect(ctx, sel)
	if err != nil {
		return &Sequences{Error: "cannot read the target's tables: " + err.Error()}
	}
	reseeder := sink.(engine.SequenceReseeder)
	s := &Sequences{}
	last := time.Now()
	for i, t := range schema.Tables {
		if ctx.Err() != nil {
			s.Error = "interrupted"
			return s
		}
		if !t.HasUsableKey() {
			continue
		}
		if time.Since(last) > 10*time.Second {
			say("read the counters of %d of %d tables", i, len(schema.Tables))
			last = time.Now()
		}
		r, err := reseeder.ReseedSequences(ctx, t.Ref, true)
		if err != nil {
			s.Unknown = append(s.Unknown, fmt.Sprintf("%s: %v", t.Ref, err))
			continue
		}
		for _, c := range r.Columns {
			s.Checked++
			switch {
			case c.Next == 0:
				s.Unknown = append(s.Unknown, fmt.Sprintf("%s.%s: the counter could not be read", t.Ref, c.Column))
			case c.Next <= c.Max:
				s.Behind = append(s.Behind, fmt.Sprintf("%s.%s: next %d, largest %d", t.Ref, c.Column, c.Next, c.Max))
			}
		}
	}
	return s
}

// wayBack finds the sync that runs from the target back to this sync's source and reads
// how far its capture is installed on the target. nil: there is none in the config.
func wayBack(ctx context.Context, cfg *config.Config, sync *config.Sync, target string, timeout time.Duration,
	say func(string, ...any)) *Back {
	srcID := config.ConnIdentity(cfg.Sources[sync.Source])
	tgtID := config.ConnIdentity(cfg.Targets[target])
	if srcID == "" || tgtID == "" {
		return nil
	}
	var back *config.Sync
	for _, s := range cfg.Syncs {
		if s == sync || config.ConnIdentity(cfg.Sources[s.Source]) != tgtID {
			continue
		}
		for _, t := range s.Targets {
			if config.ConnIdentity(cfg.Targets[t]) == srcID {
				back = s
			}
		}
	}
	if back == nil {
		return nil
	}
	b := &Back{Sync: back.Name, Enabled: back.IsEnabled(), SkipCopy: back.SkipsInitialCopy()}
	ep := cfg.Sources[back.Source]
	eng, err := engine.Get(ep.Engine)
	if err != nil {
		b.CaptureError = err.Error()
		return b
	}
	src, err := eng.NewSource(engine.Named(ep.Conn.ConnConfig(), engine.ConnName(role, back.Name, "")))
	if err != nil {
		b.CaptureError = err.Error()
		return b
	}
	planner, ok := src.(engine.CapturePlanner)
	if !ok {
		return b
	}
	say("checking %s's capture on %s", back.Name, target)
	if err := connect(ctx, src.Connect, timeout); err != nil {
		b.CaptureError = "cannot reach " + target + ": " + err.Error()
		return b
	}
	defer func() { _ = src.Close(context.Background()) }()
	schema, err := src.Introspect(ctx, engine.Selection{Include: back.Include, Exclude: back.Exclude})
	if err != nil {
		b.CaptureError = "cannot read " + target + "'s tables: " + err.Error()
		return b
	}
	var refs []engine.TableRef
	for _, t := range schema.Tables {
		if t.HasUsableKey() {
			refs = append(refs, t.Ref)
		}
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].String() < refs[j].String() })
	p, err := planner.CapturePlan(ctx, refs)
	if err != nil {
		b.CaptureError = err.Error()
		return b
	}
	b.Capture = &p
	return b
}
