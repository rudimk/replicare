package pipeline

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
	"github.com/rudimk/replicare/internal/state"
)

// Tables created after the sync started (decision, 0.12.0). A sync reads the list of
// tables its selection matches when it starts; a table the application creates later is
// not replicated until the next start, and nothing said so. Now a background round, on a
// source connection of its own, lists the tables the selection matches (one catalog
// query, engine.TableLister) every newTablesEvery and compares them with the ones the
// sync started with: WARN sync.new_tables names each new one (recorded as an event when
// the list changes, and again every hour while it lasts), and
// replicare_tables_not_replicated counts them. Tables dropped since are named too.

var (
	// newTablesFirst is the wait before the first round, newTablesEvery between rounds.
	newTablesFirst = time.Minute
	newTablesEvery = 5 * time.Minute
	// newTablesRepeat is how often a warning still in force is recorded again.
	newTablesRepeat = time.Hour
)

// startNewTableWatch starts the round in the background and returns a func that stops
// it. It does nothing without its own source connections or a selection.
func (s *Syncer) startNewTableWatch(ctx context.Context) func() {
	if s.OpenSource == nil || len(s.Selected) == 0 {
		return func() {}
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.watchNewTables(wctx)
	}()
	return func() { cancel(); <-done }
}

func (s *Syncer) watchNewTables(ctx context.Context) {
	started := make(map[engine.TableRef]bool, len(s.Selected))
	for _, t := range s.Selected {
		started[t] = true
	}
	var lastSaid string
	var lastRecorded time.Time
	wait := newTablesFirst
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = newTablesEvery
		now, err := s.listSelected(ctx)
		if err != nil {
			if ctx.Err() == nil {
				s.logOnly(ctx, "WARN", observability.EventNewTables,
					"could not list the source's tables to look for new ones (tried again in 5 minutes): "+err.Error())
			}
			continue
		}
		if now == nil {
			return // the engine cannot list tables
		}
		var added, gone []string
		seen := make(map[engine.TableRef]bool, len(now))
		for _, t := range now {
			seen[t] = true
			if !started[t] {
				added = append(added, t.String())
			}
		}
		for t := range started {
			if !seen[t] {
				gone = append(gone, t.String())
			}
		}
		sort.Strings(added)
		sort.Strings(gone)
		s.Tel.SetTablesNotReplicated(s.Name, s.Target, len(added))
		if len(added) == 0 && len(gone) == 0 {
			lastSaid = ""
			continue
		}
		msg := newTablesMessage(added, gone)
		switch {
		case msg != lastSaid || time.Since(lastRecorded) >= newTablesRepeat:
			s.recordEvent(ctx, state.Event{Sync: s.Name, Target: string(s.Target), Level: "WARN",
				Event: observability.EventNewTables, Message: msg})
			lastSaid, lastRecorded = msg, time.Now()
		}
	}
}

// listSelected lists the tables the selection matches now, on a source connection of
// its own. Nil, nil: the engine cannot list tables.
func (s *Syncer) listSelected(ctx context.Context) ([]engine.TableRef, error) {
	src, err := s.OpenSource(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = src.Close(context.Background()) }()
	l, ok := src.(engine.TableLister)
	if !ok {
		return nil, nil
	}
	return l.ListTables(ctx, s.Selection)
}

// newTablesMessage says which tables were created or dropped since the sync started.
func newTablesMessage(added, gone []string) string {
	var parts []string
	if len(added) > 0 {
		parts = append(parts, fmt.Sprintf("%s the selection matches %s created after this sync started, so %s not "+
			"replicated: %s. Restarting the sync adds %s (copied first, then streamed; a table needs a primary key or "+
			"unique key)", tablesWord(len(added)), pick(len(added), "was", "were"), pick(len(added), "it is", "they are"),
			strings.Join(added, ", "), pick(len(added), "it", "them")))
	}
	if len(gone) > 0 {
		parts = append(parts, fmt.Sprintf("%s the sync started with no longer %s on the source: %s. Restarting the sync stops expecting %s",
			tablesWord(len(gone)), pick(len(gone), "exists", "exist"), strings.Join(gone, ", "), pick(len(gone), "it", "them")))
	}
	return strings.Join(parts, "; ")
}

func pick(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
