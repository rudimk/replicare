package pipeline

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rudimk/replicare/internal/activity"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
	"github.com/rudimk/replicare/internal/state"
)

// Source activity (decision, 0.11.0, from production). A source's writers stopped for
// hours and every replicare signal read "caught up, nothing waiting": true, but it took
// an hour of hand-run queries to see that nothing was arriving and when it stopped. So a
// streaming sync now records how many changes it copies per slot (internal/activity) and
// when the last one was, publishes "last change copied" (metric, status, progress line),
// and, while the target is caught up, warns when nothing has arrived for longer than
// usual. It reads and writes only the state store: no load on either database.

var (
	// activityFlushEvery is how often the changes counted are added to the state store.
	activityFlushEvery = time.Minute
	// activityLearnEvery is how often the baseline is worked out again.
	activityLearnEvery = 10 * time.Minute
	// quietRepeatEvery is how often a quiet-source warning is logged again while it lasts.
	quietRepeatEvery = 30 * time.Minute
)

// activityState is a syncer's source-activity record.
type activityState struct {
	mu sync.Mutex
	// pending counts changes copied since the last write to the state store; observed
	// says a pass succeeded since then (so a slot with no changes is a real quiet slot).
	pending  int64
	observed bool
	// lastChange is when the last change was copied, lastTable to which table.
	lastChange time.Time
	lastTable  engine.TableRef
	// loaded: lastChange has been read from the state store (once per start).
	loaded bool

	// tick runs one at a time (the stream loop and the monitor both call it).
	tick      sync.Mutex
	lastFlush time.Time
	lastLearn time.Time
	lastPrune time.Time
	base      activity.Baseline
	// quiet: the warning is on; quietLogged is when it was last logged. quietOn mirrors
	// quiet for the progress line, which must not wait for a tick.
	quiet       bool
	quietLogged time.Time
	quietOn     atomic.Bool
}

// noteChanges records the changes one pass copied (per table, from recordApplied).
func (s *Syncer) noteChanges(counts map[engine.TableRef]int) {
	if !s.Activity {
		return
	}
	var total int64
	var top engine.TableRef
	most := 0
	for ref, n := range counts {
		if n <= 0 {
			continue
		}
		total += int64(n)
		if n > most || (n == most && ref.String() < top.String()) {
			top, most = ref, n
		}
	}
	if total == 0 {
		return
	}
	now := time.Now()
	a := &s.act
	a.mu.Lock()
	a.pending += total
	a.lastChange, a.lastTable = now, top
	a.mu.Unlock()
	s.Tel.AddChangesCopied(s.Name, s.Target, total)
	s.Tel.SetLastChange(s.Name, s.Target, now)
}

// notePassOK records that a pass succeeded: a slot it falls in was streamed.
func (s *Syncer) notePassOK() {
	a := &s.act
	a.mu.Lock()
	a.observed = true
	a.mu.Unlock()
}

// lastChange returns when the last change was copied and to which table.
func (s *Syncer) lastChange() (time.Time, engine.TableRef) {
	a := &s.act
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lastChange, a.lastTable
}

// loadLastChange reads when the last change was copied to this target from the state
// store (the newest last-applied stamp of its tables), so a restart keeps it.
func (s *Syncer) loadLastChange(ctx context.Context) {
	a := &s.act
	a.mu.Lock()
	loaded := a.loaded
	a.mu.Unlock()
	if !s.Activity || loaded || s.Store == nil {
		return
	}
	cursors, err := s.Store.ListCursors(ctx, s.Name)
	if err != nil {
		s.activityError(ctx, "read when the last change was copied (tried again next minute)", err)
		return
	}
	var at time.Time
	var table engine.TableRef
	for _, c := range cursors {
		if c.Target == s.Target && c.LastAppliedAt.After(at) {
			at, table = c.LastAppliedAt, c.Table
		}
	}
	a.mu.Lock()
	a.loaded = true
	if at.After(a.lastChange) {
		a.lastChange, a.lastTable = at, table
	}
	a.mu.Unlock()
	s.Tel.SetLastChange(s.Name, s.Target, at)
}

// tickActivity writes the changes counted to the state store about once a minute, works
// out the baseline again every few minutes, and raises or clears the quiet-source
// warning. Called from the stream loop and the monitor; it never waits for itself.
func (s *Syncer) tickActivity(ctx context.Context) {
	if !s.Activity {
		return
	}
	a := &s.act
	if !a.tick.TryLock() {
		return
	}
	defer a.tick.Unlock()
	s.loadLastChange(ctx)
	store, ok := s.Store.(state.ActivityStore)
	if !ok {
		return
	}
	now := time.Now()

	if now.Sub(a.lastFlush) >= activityFlushEvery {
		a.mu.Lock()
		pending, observed := a.pending, a.observed
		a.mu.Unlock()
		if observed || pending > 0 {
			if err := store.AddActivity(ctx, s.Name, s.Target, activity.SlotOf(now), pending); err != nil {
				s.activityError(ctx, "record source activity (tried again next minute)", err)
			} else {
				a.mu.Lock()
				a.pending -= pending
				a.observed = false
				a.mu.Unlock()
				a.lastFlush = now
			}
		} else {
			a.lastFlush = now // every pass failed: the slot was not streamed, record nothing
		}
	}
	if now.Sub(a.lastPrune) >= time.Hour {
		if err := store.PruneActivity(ctx, s.Name, s.Target, now.Add(-activity.Window-time.Hour)); err == nil {
			a.lastPrune = now
		}
	}

	last, table := s.lastChange()
	if now.Sub(a.lastLearn) >= activityLearnEvery {
		rows, err := store.ListActivity(ctx, s.Name, s.Target, now.Add(-activity.Window))
		if err != nil {
			s.activityError(ctx, "read source activity (tried again in a few minutes)", err)
		} else {
			buckets := make([]activity.Bucket, len(rows))
			for i, r := range rows {
				buckets[i] = activity.Bucket{Start: r.Start, Changes: r.Changes}
			}
			a.base = activity.Learn(buckets, last, now)
			a.lastLearn = now
		}
	}
	s.judgeQuiet(ctx, last, table, now)
}

// judgeQuiet raises, repeats or clears the quiet-source warning.
func (s *Syncer) judgeQuiet(ctx context.Context, last time.Time, table engine.TableRef, now time.Time) {
	a := &s.act
	if !s.QuietWarning {
		s.Tel.SetSourceQuiet(s.Name, s.Target, false, false, 0)
		return
	}
	v := activity.Judge(a.base, last, now, s.QuietMinimum)
	// Changes waiting to be copied mean the source is not quiet: whatever holds them up
	// shows in the lag and backlog instead.
	quiet := v.Quiet && s.lagOK.Load()
	s.Tel.SetSourceQuiet(s.Name, s.Target, v.Judged, quiet, a.base.LongestQuiet)
	switch {
	case quiet && (!a.quiet || now.Sub(a.quietLogged) >= quietRepeatEvery):
		msg := quietMessage(a.base, v, last, table)
		if !a.quiet {
			s.recordEvent(ctx, state.Event{Sync: s.Name, Target: string(s.Target), Level: "WARN",
				Event: observability.EventSourceQuiet, Message: msg})
		} else {
			s.logOnly(ctx, "WARN", observability.EventSourceQuiet, msg)
		}
		a.quiet, a.quietLogged = true, now
		a.quietOn.Store(true)
	case !quiet && a.quiet:
		a.quiet = false
		a.quietOn.Store(false)
		msg := "changes are arriving from the source again"
		if !last.IsZero() && !a.quietLogged.IsZero() {
			msg = fmt.Sprintf("changes are arriving from the source again (the quiet-source warning was on for %s)",
				roughDuration(now.Sub(a.quietLogged)))
		}
		s.recordEvent(ctx, state.Event{Sync: s.Name, Target: string(s.Target), Level: "INFO",
			Event: observability.EventSourceActive, Message: msg})
	}
}

// quietMessage explains a quiet-source warning in plain words.
func quietMessage(base activity.Baseline, v activity.Verdict, last time.Time, table engine.TableRef) string {
	usual := "no spell without changes"
	if base.LongestQuiet > 0 {
		usual = "the longest spell without changes was " + roughDuration(base.LongestQuiet)
	}
	return fmt.Sprintf("no change has arrived from the source for %s (the last, to %s, at %s UTC); "+
		"in the last 7 days %s and it sent about %s changes an hour. replicare is caught up and nothing "+
		"is waiting to be copied, so the source itself has stopped changing: check what writes to it",
		roughDuration(v.QuietFor), table, last.UTC().Format("2006-01-02 15:04:05"), usual,
		groupDigits(int64(base.PerHour+0.5)))
}

// activityNote is the part of the progress line about the last change copied: empty
// while changes keep arriving.
func (s *Syncer) activityNote(now time.Time) string {
	if !s.Activity {
		return ""
	}
	last, table := s.lastChange()
	quiet := s.act.quietOn.Load()
	switch {
	case last.IsZero():
		return "; no change copied yet"
	case now.Sub(last) < time.Minute:
		return ""
	case quiet:
		return fmt.Sprintf("; last change copied %s ago (%s); QUIET: longer than usual, see source.quiet", roughDuration(now.Sub(last)), table)
	default:
		return fmt.Sprintf("; last change copied %s ago (%s)", roughDuration(now.Sub(last)), table)
	}
}

// activityError logs a failed state-store read or write of the activity record.
func (s *Syncer) activityError(ctx context.Context, msg string, err error) {
	s.logOnly(ctx, "WARN", observability.EventActivityError, msg+": "+err.Error())
}
