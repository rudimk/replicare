package pipeline

import (
	"context"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/activity"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
	"github.com/rudimk/replicare/internal/state"
)

// actStore is a state store holding the activity record, cursors and events.
type actStore struct {
	state.StateStore
	mu      sync.Mutex
	slots   map[time.Time]int64
	cursors []state.Cursor
	events  []state.Event
	adds    int
}

func newActStore() *actStore { return &actStore{slots: map[time.Time]int64{}} }

func (a *actStore) AddActivity(_ context.Context, _ string, _ engine.TargetID, slot time.Time, n int64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.slots[slot.UTC()] += n
	a.adds++
	return nil
}

func (a *actStore) ListActivity(_ context.Context, _ string, _ engine.TargetID, since time.Time) ([]state.ActivityBucket, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []state.ActivityBucket
	for t, n := range a.slots {
		if !t.Before(since) {
			out = append(out, state.ActivityBucket{Start: t, Changes: n})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Start.Before(out[j].Start) })
	return out, nil
}

func (a *actStore) PruneActivity(_ context.Context, _ string, _ engine.TargetID, before time.Time) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for t := range a.slots {
		if t.Before(before) {
			delete(a.slots, t)
		}
	}
	return nil
}

func (a *actStore) ListCursors(context.Context, string) ([]state.Cursor, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]state.Cursor(nil), a.cursors...), nil
}

func (a *actStore) RecordEvent(_ context.Context, e state.Event) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, e)
	return nil
}

func (a *actStore) eventsNamed(name string) []state.Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []state.Event
	for _, e := range a.events {
		if e.Event == name {
			out = append(out, e)
		}
	}
	return out
}

// busyWeek fills the store with a week of slots, each with changes, ending at end.
func (a *actStore) busyWeek(end time.Time) {
	for t := activity.SlotOf(end.Add(-7 * 24 * time.Hour)); t.Before(activity.SlotOf(end)); t = t.Add(activity.Slot) {
		a.slots[t] = 100
	}
}

// fastActivity makes every tick flush, learn and repeat.
func fastActivity(t *testing.T) {
	f, l, r := activityFlushEvery, activityLearnEvery, quietRepeatEvery
	activityFlushEvery, activityLearnEvery, quietRepeatEvery = 0, 0, 0
	t.Cleanup(func() { activityFlushEvery, activityLearnEvery, quietRepeatEvery = f, l, r })
}

// TestActivityRecordsSlots: changes copied by a pass are added to the current slot; a
// minute with only successful passes and no changes records a 0 slot; a minute whose
// passes all failed records nothing.
func TestActivityRecordsSlots(t *testing.T) {
	fastActivity(t)
	st := newActStore()
	s := &Syncer{Name: "s", Target: "dst", Store: st, Activity: true}
	ctx := context.Background()

	s.noteChanges(map[engine.TableRef]int{{Schema: "public", Name: "a"}: 3, {Schema: "public", Name: "b"}: 4})
	s.notePassOK()
	s.tickActivity(ctx)
	if got := st.slots[activity.SlotOf(time.Now())]; got != 7 {
		t.Fatalf("slot holds %d changes, want 7", got)
	}
	if last, table := s.lastChange(); last.IsZero() || table.Name != "b" {
		t.Errorf("last change = %v to %s, want now to public.b (the table with the most)", last, table)
	}

	adds := st.adds
	s.notePassOK()
	s.tickActivity(ctx)
	if st.adds != adds+1 {
		t.Errorf("a quiet but streamed minute: %d writes, want 1 (a 0 slot)", st.adds-adds)
	}
	adds = st.adds
	s.tickActivity(ctx) // no pass succeeded since the last write
	if st.adds != adds {
		t.Errorf("a minute of failed passes: %d writes, want none", st.adds-adds)
	}
}

// TestActivityLastChangeSurvivesRestart: a new syncer reads the last change from the
// cursors' last-applied stamps.
func TestActivityLastChangeSurvivesRestart(t *testing.T) {
	st := newActStore()
	at := time.Now().Add(-3 * time.Hour).Truncate(time.Second)
	st.cursors = []state.Cursor{
		{Target: "dst", Table: engine.TableRef{Schema: "public", Name: "old"}, LastAppliedAt: at.Add(-time.Hour)},
		{Target: "dst", Table: engine.TableRef{Schema: "public", Name: "job_runs"}, LastAppliedAt: at},
		{Target: "other", Table: engine.TableRef{Schema: "public", Name: "x"}, LastAppliedAt: time.Now()},
	}
	s := &Syncer{Name: "s", Target: "dst", Store: st, Activity: true}
	s.tickActivity(context.Background())
	last, table := s.lastChange()
	if !last.Equal(at) || table.Name != "job_runs" {
		t.Fatalf("last change = %v to %s, want %v to public.job_runs (this target's newest)", last, table, at)
	}
	if note := s.activityNote(time.Now()); !strings.Contains(note, "last change copied 3h") || !strings.Contains(note, "public.job_runs") {
		t.Errorf("progress note %q does not say when and where the last change was", note)
	}
}

// TestQuietWarningRaisedRepeatedAndCleared is the production case: a week of steady
// changes, then none for 3 hours while caught up. The warning is raised once as an event,
// repeated in the log, held back while changes are waiting, and cleared when changes
// arrive again.
func TestQuietWarningRaisedRepeatedAndCleared(t *testing.T) {
	fastActivity(t)
	st := newActStore()
	stop := time.Now().Add(-3 * time.Hour)
	st.busyWeek(stop)
	st.cursors = []state.Cursor{{Target: "dst", Table: engine.TableRef{Schema: "public", Name: "job_runs"}, LastAppliedAt: stop}}
	s := &Syncer{Name: "s", Target: "dst", Store: st, Activity: true, QuietWarning: true}
	ctx := context.Background()

	s.lagOK.Store(false) // changes waiting: not quiet, whatever the clock says
	s.tickActivity(ctx)
	if n := len(st.eventsNamed(observability.EventSourceQuiet)); n != 0 {
		t.Fatalf("%d quiet warnings while changes were waiting, want 0", n)
	}

	s.lagOK.Store(true)
	s.tickActivity(ctx)
	s.tickActivity(ctx) // repeats go to the log only
	quiet := st.eventsNamed(observability.EventSourceQuiet)
	if len(quiet) != 1 {
		t.Fatalf("%d quiet warnings recorded, want 1", len(quiet))
	}
	if msg := quiet[0].Message; !strings.Contains(msg, "public.job_runs") || !strings.Contains(msg, "3h") ||
		!strings.Contains(msg, "check what writes to it") {
		t.Errorf("warning %q does not say how long, which table and what to do", msg)
	}
	if !strings.Contains(s.activityNote(time.Now()), "QUIET") {
		t.Errorf("progress note %q does not flag the quiet source", s.activityNote(time.Now()))
	}

	s.noteChanges(map[engine.TableRef]int{{Schema: "public", Name: "job_runs"}: 1})
	s.notePassOK()
	s.tickActivity(ctx)
	if n := len(st.eventsNamed(observability.EventSourceActive)); n != 1 {
		t.Fatalf("%d source.active events after changes returned, want 1", n)
	}
	if strings.Contains(s.activityNote(time.Now()), "QUIET") {
		t.Error("the progress note still flags the source as quiet")
	}
}

// TestQuietWarningOffOrTooLittleHistory: no warning when it is turned off, and none
// before a day of history, however long the quiet.
func TestQuietWarningOffOrTooLittleHistory(t *testing.T) {
	fastActivity(t)
	ctx := context.Background()
	stop := time.Now().Add(-5 * time.Hour)

	st := newActStore()
	st.busyWeek(stop)
	st.cursors = []state.Cursor{{Target: "dst", Table: engine.TableRef{Name: "t"}, LastAppliedAt: stop}}
	off := &Syncer{Name: "s", Target: "dst", Store: st, Activity: true, QuietWarning: false}
	off.lagOK.Store(true)
	off.tickActivity(ctx)
	if n := len(st.eventsNamed(observability.EventSourceQuiet)); n != 0 {
		t.Errorf("warning off: %d quiet warnings, want 0", n)
	}

	young := newActStore()
	for t0 := activity.SlotOf(stop.Add(-6 * time.Hour)); t0.Before(stop); t0 = t0.Add(activity.Slot) {
		young.slots[t0] = 50
	}
	young.cursors = st.cursors
	s := &Syncer{Name: "s", Target: "dst", Store: young, Activity: true, QuietWarning: true}
	s.lagOK.Store(true)
	s.tickActivity(ctx)
	if n := len(young.eventsNamed(observability.EventSourceQuiet)); n != 0 {
		t.Errorf("6 hours of history: %d quiet warnings, want 0", n)
	}
}
