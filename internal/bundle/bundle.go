// Package bundle is `replicare support-bundle`: one file holding what is needed to see
// what replicare was doing, to attach to an issue or send to whoever helps (decision,
// 0.12.0, from production: diagnosing a stalled sync took an hour of pasting logs, query
// results and screenshots one at a time). It only reads, and it leaves out what must not
// be shared: secrets in the config (passwords, tokens, keys, headers, the password in a
// connection string) and key values from the user's tables that some messages carry
// (examples of keys that differ, a database's error detail, the statements other
// sessions run).
//
// A .tar.gz with, under one directory:
//
//	README.txt                 what is in it, when and how it was made, what was left out
//	version.txt                replicare's version
//	config.yml                 the config file, secrets replaced
//	errors.txt                 what could not be read, if anything
//	syncs/<sync>/doctor.txt    `replicare doctor` for the sync (and doctor.json)
//	syncs/<sync>/status.json   the state store's view (`replicare status --no-live --json`)
//	syncs/<sync>/events.json   the events recorded over --since (newest first)
//	syncs/<sync>/state.json    lock holder, cursors, copy progress (no key values),
//	                           checks, deferred indexes, switched-off triggers, activity
package bundle

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rudimk/replicare/internal/buildinfo"
	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/doctor"
	"github.com/rudimk/replicare/internal/observability/status"
	"github.com/rudimk/replicare/internal/state"
)

// Store is what the bundle reads from the state store.
type Store interface {
	doctor.Store
	ListTableChecks(ctx context.Context, sync string) ([]state.TableCheck, error)
	ListChecks(ctx context.Context, sync string) ([]state.PendingCheck, error)
	ListIndexes(ctx context.Context, sync string) ([]state.SavedIndex, error)
	ListTriggers(ctx context.Context, sync string) ([]state.SavedTrigger, error)
	ListActivity(ctx context.Context, sync string, target engine.TargetID, since time.Time) ([]state.ActivityBucket, error)
}

// Options tunes a bundle.
type Options struct {
	// Syncs are the syncs it covers.
	Syncs []string
	// Since is how far back events go (default an hour).
	Since time.Duration
	// Watch is how long doctor watches each source's writes (0: not watched).
	Watch time.Duration
	// Timeout bounds each connect and each state-store read.
	Timeout time.Duration
	// Command is the command line, for the README.
	Command string
	// StoreError says why the state store could not be opened (Store is then nil).
	StoreError string
	// Progress, when set, is told what is happening.
	Progress func(string)
	// Now is the time the bundle is made (tests).
	Now time.Time
}

// maxEvents caps the events per sync.
const maxEvents = 5000

// activityDays is how much activity history goes in (the quiet warning learns from 7).
const activityDays = 8

// Write builds the bundle into w and returns the names of the files in it.
func Write(ctx context.Context, w io.Writer, cfg *config.Config, rawConfig []byte, store Store, opts Options) ([]string, error) {
	if opts.Since <= 0 {
		opts.Since = time.Hour
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	say := func(format string, a ...any) {
		if opts.Progress != nil {
			opts.Progress(fmt.Sprintf(format, a...))
		}
	}
	dir := "replicare-support-" + opts.Now.UTC().Format("20060102-150405")
	b := &builder{dir: dir}
	if opts.StoreError != "" {
		b.fail("state store", opts.StoreError)
	}

	b.add("version.txt", []byte(buildinfo.String()+"\n"))
	if red, err := RedactConfig(rawConfig); err != nil {
		b.fail("config.yml", err.Error())
	} else {
		b.add("config.yml", red)
	}

	// Doctor for every sync at the same time (each watches its source's writes).
	say("running doctor on %d %s", len(opts.Syncs), plural(len(opts.Syncs), "sync", "syncs"))
	facts := make([]*doctor.Facts, len(opts.Syncs))
	var wg sync.WaitGroup
	for i, name := range opts.Syncs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var st doctor.Store
			if store != nil {
				st = store
			}
			facts[i] = doctor.Collect(ctx, cfg, st, name, doctor.Options{Watch: opts.Watch, Timeout: opts.Timeout,
				Progress: opts.Progress, Role: "support-bundle"})
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	for i, name := range opts.Syncs {
		f := facts[i]
		scrubFacts(f)
		rep := doctor.Judge(f)
		rep.Facts = f
		var text bytes.Buffer
		doctor.Render(&text, []doctor.Report{rep})
		b.add("syncs/"+name+"/doctor.txt", text.Bytes())
		b.addJSON("syncs/"+name+"/doctor.json", rep)
		if f.Report != nil {
			r := *f.Report
			scrubReport(&r)
			b.addJSON("syncs/"+name+"/status.json", r)
		}
		if store != nil {
			say("sync %s: reading the state store", name)
			b.stateFiles(ctx, cfg, store, name, opts)
		}
	}
	b.add("README.txt", []byte(readme(opts, b.files, b.errors)))
	if len(b.errors) > 0 {
		b.add("errors.txt", []byte(strings.Join(b.errors, "\n")+"\n"))
	}
	return b.files, b.write(w, opts.Now)
}

type builder struct {
	dir     string
	names   []string
	content map[string][]byte
	files   []string
	errors  []string
}

func (b *builder) add(name string, data []byte) {
	if b.content == nil {
		b.content = map[string][]byte{}
	}
	if _, ok := b.content[name]; !ok {
		b.names = append(b.names, name)
		b.files = append(b.files, name)
	}
	b.content[name] = data
}

func (b *builder) addJSON(name string, v any) {
	// Read by people: <redacted> stays as written, not \u003credacted\u003e.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		b.fail(name, err.Error())
		return
	}
	b.add(name, buf.Bytes())
}

func (b *builder) fail(what, why string) {
	b.errors = append(b.errors, what+": "+ScrubValues(why))
}

// write writes the files as a gzipped tar, README first.
func (b *builder) write(w io.Writer, now time.Time) error {
	sort.SliceStable(b.names, func(i, j int) bool { return b.names[i] == "README.txt" && b.names[j] != "README.txt" })
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: b.dir + "/", Typeflag: tar.TypeDir, Mode: 0o700, ModTime: now}); err != nil {
		return err
	}
	dirs := map[string]bool{}
	for _, name := range b.names {
		// Each folder before what is in it, parents first.
		parts := strings.Split(name, "/")
		for k := 1; k < len(parts); k++ {
			d := strings.Join(parts[:k], "/")
			if dirs[d] {
				continue
			}
			dirs[d] = true
			if err := tw.WriteHeader(&tar.Header{Name: b.dir + "/" + d + "/", Typeflag: tar.TypeDir, Mode: 0o700, ModTime: now}); err != nil {
				return err
			}
		}
		data := b.content[name]
		if err := tw.WriteHeader(&tar.Header{Name: b.dir + "/" + name, Mode: 0o600, Size: int64(len(data)), ModTime: now}); err != nil {
			return err
		}
		if _, err := tw.Write(data); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
}

// stateView is state.json: everything else the state store holds for a sync.
type stateView struct {
	Lock          *state.LockHolder                 `json:"lock,omitempty"`
	Cursors       []state.Cursor                    `json:"cursors,omitempty"`
	CopyProgress  []copyProgress                    `json:"copy_progress,omitempty"`
	TableChecks   []state.TableCheck                `json:"table_checks,omitempty"`
	PendingChecks []state.PendingCheck              `json:"pending_checks,omitempty"`
	Indexes       []state.SavedIndex                `json:"deferred_indexes,omitempty"`
	Triggers      []state.SavedTrigger              `json:"switched_off_triggers,omitempty"`
	Activity      map[string][]state.ActivityBucket `json:"activity,omitempty"`
}

// copyProgress is a table's copy progress without its key values (the watermark and
// the completed ranges are keys from the user's table).
type copyProgress struct {
	Target          engine.TargetID `json:"target"`
	Table           string          `json:"table"`
	Done            bool            `json:"done"`
	Skipped         bool            `json:"skipped,omitempty"`
	Started         bool            `json:"started"`
	CompletedRanges int             `json:"completed_ranges_above_watermark"`
	StorageOrder    bool            `json:"storage_order,omitempty"`
	BlockWatermark  int64           `json:"block_watermark,omitempty"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

func (b *builder) stateFiles(ctx context.Context, cfg *config.Config, store Store, name string, opts Options) {
	read := func(what string, fn func(context.Context) error) {
		rctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
		if err := fn(rctx); err != nil {
			b.fail(fmt.Sprintf("sync %s: %s", name, what), err.Error())
		}
	}
	var v stateView
	read("lock", func(c context.Context) error {
		l, err := store.LockHolder(c, name)
		if err == nil {
			v.Lock = &l
		}
		return err
	})
	read("cursors", func(c context.Context) (err error) { v.Cursors, err = store.ListCursors(c, name); return })
	read("copy progress", func(c context.Context) error {
		ps, err := store.ListCopyProgress(c, name)
		for _, p := range ps {
			v.CopyProgress = append(v.CopyProgress, copyProgress{Target: p.Target, Table: p.Table.String(), Done: p.Done,
				Skipped: p.Skipped, Started: p.Started(), CompletedRanges: len(p.Completed), StorageOrder: p.StorageOrder,
				BlockWatermark: p.BlockWatermark, UpdatedAt: p.UpdatedAt})
		}
		return err
	})
	read("table checks", func(c context.Context) (err error) {
		v.TableChecks, err = store.ListTableChecks(c, name)
		for i := range v.TableChecks {
			v.TableChecks[i].Detail = ScrubValues(v.TableChecks[i].Detail)
		}
		return
	})
	read("pending checks", func(c context.Context) (err error) { v.PendingChecks, err = store.ListChecks(c, name); return })
	read("deferred indexes", func(c context.Context) (err error) { v.Indexes, err = store.ListIndexes(c, name); return })
	read("switched-off triggers", func(c context.Context) (err error) { v.Triggers, err = store.ListTriggers(c, name); return })
	for _, s := range cfg.Syncs {
		if s.Name != name {
			continue
		}
		for _, t := range s.Targets {
			read("activity for "+t, func(c context.Context) error {
				a, err := store.ListActivity(c, name, engine.TargetID(t), opts.Now.Add(-activityDays*24*time.Hour))
				if len(a) > 0 {
					if v.Activity == nil {
						v.Activity = map[string][]state.ActivityBucket{}
					}
					v.Activity[t] = a
				}
				return err
			})
		}
	}
	b.addJSON("syncs/"+name+"/state.json", v)

	var events []status.EventView
	read("events", func(c context.Context) error {
		evs, err := store.RecentEvents(c, name, maxEvents)
		for _, e := range evs {
			if e.CreatedAt.Before(opts.Now.Add(-opts.Since)) {
				continue
			}
			table := ""
			if e.Table.Name != "" {
				table = e.Table.String()
			}
			events = append(events, status.EventView{Level: e.Level, Event: e.Event, Target: e.Target, Table: table,
				Message: ScrubValues(e.Message), CreatedAt: e.CreatedAt})
		}
		return err
	})
	b.addJSON("syncs/"+name+"/events.json", events)
}

// scrubFacts removes what doctor collects that may hold the user's data: the statements
// other sessions run, and key values in error texts.
func scrubFacts(f *doctor.Facts) {
	scrubCheckup := func(c *engine.Checkup) {
		if c == nil {
			return
		}
		for i := range c.Sessions {
			if c.Sessions[i].Query != "" {
				c.Sessions[i].Query = Redacted
			}
		}
	}
	scrubCheckup(f.Source)
	for i := range f.Targets {
		scrubCheckup(f.Targets[i].Checkup)
		f.Targets[i].Error = ScrubValues(f.Targets[i].Error)
	}
	f.SourceError = ScrubValues(f.SourceError)
	f.StoreError = ScrubValues(f.StoreError)
	if f.Report != nil {
		scrubReport(f.Report)
	}
}

func scrubReport(r *status.Report) {
	for i := range r.Events {
		r.Events[i].Message = ScrubValues(r.Events[i].Message)
	}
	for i := range r.Match {
		for j := range r.Match[i].NotOK {
			r.Match[i].NotOK[j] = ScrubValues(r.Match[i].NotOK[j])
		}
	}
	r.Error = ScrubValues(r.Error)
	r.LiveError = ScrubValues(r.LiveError)
}

func readme(opts Options, files, errs []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "replicare support bundle\n\nMade:    %s\nVersion: %s\nCommand: %s\nSyncs:   %s\nEvents:  the last %s (at most %d per sync)\n\n",
		opts.Now.UTC().Format(time.RFC3339), buildinfo.String(), opts.Command, strings.Join(opts.Syncs, ", "), opts.Since, maxEvents)
	b.WriteString(`What was left out:
  - secrets in config.yml: the value of every key naming a password, secret, token,
    key, credential or header, and the password in any connection string. Values set
    through environment variables show the variable's name only. Values the daemon takes
    from environment variables without a ${VAR} in the file are not in the file at all.
  - key values from the replicated tables: examples of keys that differ, the key in a
    database error (Key (...)=(...), Duplicate entry '...'), and the statements other
    sessions were running (doctor shows them; here they read <redacted>).
  - copy progress positions (they are keys from the tables).

Nothing here was written to any database. Read the files before sharing them: names of
schemas, tables, indexes, triggers, hosts and roles are kept, as they are needed to
understand what happened.

Files:
`)
	for _, f := range files {
		fmt.Fprintf(&b, "  %s\n", f)
	}
	if len(errs) > 0 {
		fmt.Fprintf(&b, "  errors.txt (%d %s that could not be read)\n", len(errs), plural(len(errs), "thing", "things"))
	}
	return b.String()
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
