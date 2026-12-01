package doctor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/status"
	"github.com/rudimk/replicare/internal/state"
)

// Store is what doctor reads from the state store.
type Store interface {
	status.Reader
	LockHolder(ctx context.Context, sync string) (state.LockHolder, error)
}

// Options tunes a run.
type Options struct {
	// Watch is how long the source's writes are watched (0: not watched).
	Watch time.Duration
	// Timeout bounds each connect and each state-store read. Queries on the databases
	// carry the server's own limit instead: a client-side deadline would close the
	// connection mid-query.
	Timeout time.Duration
	// Progress, when set, is told what is happening ("sync x: watching writes for 20s").
	Progress func(string)
	// Role names the connections (engine.ConnName); "doctor" when empty. Other commands
	// that collect the same facts (cutover check) pass their own.
	Role string
}

func (o Options) role() string {
	if o.Role == "" {
		return "doctor"
	}
	return o.Role
}

// DefaultWatch is how long the source's writes are watched by default: long enough for
// most writes to show in Postgres's write statistics, which lag behind the writes (a
// session reports them every few seconds; before 15, only when it next runs a statement).
const DefaultWatch = 20 * time.Second

// Run checks every sync named, all at the same time, and returns their reports in the
// order given.
func Run(ctx context.Context, cfg *config.Config, store Store, syncs []string, opts Options) []Report {
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	out := make([]Report, len(syncs))
	var wg sync.WaitGroup
	for i, name := range syncs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f := Collect(ctx, cfg, store, name, opts)
			rep := Judge(f)
			rep.Facts = f
			out[i] = rep
		}()
	}
	wg.Wait()
	return out
}

// Collect gathers the facts about one sync. Nothing it does writes anywhere.
func Collect(ctx context.Context, cfg *config.Config, store Store, name string, opts Options) *Facts {
	f := &Facts{Sync: name, Now: time.Now()}
	say := func(format string, a ...any) {
		if opts.Progress != nil {
			opts.Progress(fmt.Sprintf("sync %s: ", name) + fmt.Sprintf(format, a...))
		}
	}
	var sync *config.Sync
	for _, s := range cfg.Syncs {
		if s.Name == name {
			sync = s
		}
	}
	if sync == nil {
		f.StoreError = fmt.Sprintf("sync %q is not in the config", name)
		return f
	}
	f.Paused = !sync.IsEnabled()
	f.SourceName = sync.Source

	say("reading the state store")
	if store != nil {
		reporter := status.NewReporter(store)
		reporter.QuietWarning = cfg.QuietWarningFor
		rctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		rep, err := reporter.Report(rctx, name)
		cancel()
		if err != nil {
			f.StoreError = err.Error()
		} else {
			f.Report = &rep
		}
		lctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		lock, err := store.LockHolder(lctx, name)
		cancel()
		if err != nil {
			f.LockError = err.Error()
		} else {
			f.Lock = &lock
		}
	}

	srcEp := cfg.Sources[sync.Source]
	if srcEp == nil {
		f.SourceError = fmt.Sprintf("source %q is not in the config", sync.Source)
		return f
	}
	f.Engine = srcEp.Engine
	eng, err := engine.Get(srcEp.Engine)
	if err != nil {
		f.SourceError = err.Error()
		return f
	}
	sel := engine.Selection{Include: sync.Include, Exclude: sync.Exclude}
	targets := make([]engine.TargetID, len(sync.Targets))
	for i, t := range sync.Targets {
		targets[i] = engine.TargetID(t)
	}

	say("connecting to the source")
	src, err := eng.NewSource(engine.Named(srcEp.Conn.ConnConfig(), engine.ConnName(opts.role(), name, "")))
	if err == nil {
		cctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		err = src.Connect(cctx)
		cancel()
	}
	if err != nil {
		f.SourceError = err.Error()
		return f
	}
	defer func() { _ = src.Close(context.Background()) }()
	doc, ok := src.(engine.Doctor)
	if !ok {
		f.NoChecks = true
		return f
	}

	// Start watching the source's writes, look at everything else meanwhile, then take
	// the second sample once Watch has passed.
	var watchStart time.Time
	if opts.Watch > 0 {
		before, err := doc.SampleWrites(ctx, sel)
		if err != nil {
			f.WritesError = err.Error()
		} else {
			f.WritesBefore = &before
			watchStart = time.Now()
		}
	}
	say("checking capture and the change queues")
	c, err := doc.Checkup(ctx, engine.CheckupRequest{Selection: sel, Targets: targets})
	if err != nil {
		f.SourceError = err.Error()
		return f
	}
	f.Source = &c
	for _, t := range sync.Targets {
		say("checking target %s", t)
		f.Targets = append(f.Targets, checkTarget(ctx, cfg, name, t, opts))
	}
	if f.WritesBefore != nil {
		if left := opts.Watch - time.Since(watchStart); left > 0 {
			say("watching the source's writes for another %s", left.Round(time.Second))
			select {
			case <-ctx.Done():
				return f
			case <-time.After(left):
			}
		}
		after, err := doc.SampleWrites(ctx, sel)
		if err != nil {
			f.WritesError = err.Error()
		} else {
			f.WritesAfter = &after
			f.Watch = after.At.Sub(f.WritesBefore.At)
		}
	}
	f.Now = time.Now()
	return f
}

func checkTarget(ctx context.Context, cfg *config.Config, sync, name string, opts Options) TargetFacts {
	tf := TargetFacts{Name: name}
	ep := cfg.Targets[name]
	if ep == nil {
		tf.Error = fmt.Sprintf("target %q is not in the config", name)
		return tf
	}
	eng, err := engine.Get(ep.Engine)
	if err != nil {
		tf.Error = err.Error()
		return tf
	}
	sink, err := eng.NewSink(engine.Named(ep.Conn.ConnConfig(), engine.ConnName(opts.role(), sync, name)))
	if err == nil {
		cctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		err = sink.Connect(cctx)
		cancel()
	}
	if err != nil {
		tf.Error = err.Error()
		return tf
	}
	defer func() { _ = sink.Close(context.Background()) }()
	if doc, ok := sink.(engine.Doctor); ok {
		c, err := doc.Checkup(ctx, engine.CheckupRequest{})
		if err != nil {
			tf.Error = err.Error()
			return tf
		}
		tf.Checkup = &c
	}
	return tf
}
