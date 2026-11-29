package pipeline

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
	"github.com/rudimk/replicare/internal/state"
)

// checkStore keeps table checks and events in memory; the rest of the StateStore is
// unused here.
type checkStore struct {
	state.StateStore
	mu     sync.Mutex
	checks map[engine.TableRef]state.TableCheck
	events []state.Event
}

func newCheckStore() *checkStore { return &checkStore{checks: map[engine.TableRef]state.TableCheck{}} }

func (c *checkStore) SaveTableCheck(_ context.Context, _ string, tc state.TableCheck) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checks[tc.Table] = tc
	return nil
}

func (c *checkStore) ListTableChecks(context.Context, string) ([]state.TableCheck, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []state.TableCheck
	for _, tc := range c.checks {
		out = append(out, tc)
	}
	return out, nil
}

func (c *checkStore) RecordEvent(_ context.Context, e state.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, e)
	return nil
}

func (c *checkStore) get(t engine.TableRef) state.TableCheck {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.checks[t]
}

func (c *checkStore) count(event string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.events {
		if e.Event == event {
			n++
		}
	}
	return n
}

// fakeCompare answers the comparison of each table from a script: a table's n-th
// comparison returns script[t][n] (the last entry repeats); every call is recorded.
type fakeCompare struct {
	mu     sync.Mutex
	script map[engine.TableRef][]SkipCheckResult
	calls  []engine.TableRef
}

func (f *fakeCompare) compare(_ context.Context, tables []engine.TableRef) ([]SkipCheckResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []SkipCheckResult
	for _, t := range tables {
		n := 0
		for _, c := range f.calls {
			if c == t {
				n++
			}
		}
		f.calls = append(f.calls, t)
		rs := f.script[t]
		r := SkipCheckResult{Table: t, Match: true}
		if len(rs) > 0 {
			r = rs[min(n, len(rs)-1)]
			r.Table = t
		}
		out = append(out, r)
	}
	return out, nil
}

func (f *fakeCompare) callsOf(t engine.TableRef) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == t {
			n++
		}
	}
	return n
}

func (f *fakeCompare) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

var (
	tblA = engine.TableRef{Schema: "s", Name: "a"}
	tblB = engine.TableRef{Schema: "s", Name: "b"}
)

func checkSyncer(store *checkStore, fc *fakeCompare) *Syncer {
	return &Syncer{
		Name: "s1", Target: "dst", Replicable: []engine.TableRef{tblA, tblB},
		Source: &requeueSource{}, Store: store, SkipCheck: fc.compare,
		RegularCheck: true, CheckInterval: time.Hour, CheckRepairWait: 10 * time.Millisecond,
	}
}

func shortCheckTimers(t *testing.T) {
	t.Helper()
	oldRetry, oldIdle, oldPoll := skipCheckRetry, regularCheckIdle, lagWaitPoll
	skipCheckRetry, regularCheckIdle, lagWaitPoll = 20*time.Millisecond, 20*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { skipCheckRetry, regularCheckIdle, lagWaitPoll = oldRetry, oldIdle, oldPoll })
}

// runCheck starts the loop and stops it (and waits for it) when the test ends, before the
// timers are put back.
func runCheck(t *testing.T, s *Syncer, store *checkStore) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.runRegularCheck(ctx, store, s.checkOrder()) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return stop
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Every table is compared; one that differs is repaired (its rows queued on the source)
// and compared again until it matches; once all match, one "all match" event; then
// nothing more until the interval is up.
func TestRegularCheckRepairsAndConfirms(t *testing.T) {
	shortCheckTimers(t)
	store := newCheckStore()
	fc := &fakeCompare{script: map[engine.TableRef][]SkipCheckResult{
		tblB: {{Differing: 2, Detail: "2 rows with different values", Keys: []engine.KeyValues{{"1"}, {"2"}}}, {Match: true}},
	}}
	s := checkSyncer(store, fc)
	s.lagOK.Store(true)
	stop := runCheck(t, s, store)
	waitFor(t, "every table confirmed", func() bool { return store.count(observability.EventCheckRoundDone) == 1 })
	time.Sleep(100 * time.Millisecond) // nothing is due for an hour now
	stop()

	if got := fc.callsOf(tblA); got != 1 {
		t.Errorf("a compared %d times, want 1", got)
	}
	if got := fc.callsOf(tblB); got != 2 {
		t.Errorf("b compared %d times, want 2 (differs, then matches after the repair)", got)
	}
	if rq := s.Source.(*requeueSource).requeued; rq != 1 {
		t.Errorf("rows queued again %d times, want 1", rq)
	}
	for _, tbl := range []engine.TableRef{tblA, tblB} {
		rec := store.get(tbl)
		if rec.Result != checkOK || rec.ConfirmedAt.IsZero() || time.Until(rec.DueAt) < 50*time.Minute {
			t.Errorf("%s: %+v; want ok, confirmed, due in about an hour", tbl, rec)
		}
	}
	if store.count(observability.EventCheckRepairing) != 1 || store.count(observability.EventCheckOK) != 1 {
		t.Errorf("events: repairing %d, ok %d; want 1, 1", store.count(observability.EventCheckRepairing), store.count(observability.EventCheckOK))
	}
}

// The check waits while the target is behind, and starts once it has caught up.
func TestRegularCheckWaitsWhileBehind(t *testing.T) {
	shortCheckTimers(t)
	store := newCheckStore()
	fc := &fakeCompare{}
	s := checkSyncer(store, fc)
	runCheck(t, s, store)
	time.Sleep(100 * time.Millisecond)
	if n := fc.total(); n != 0 {
		t.Fatalf("compared %d tables while the target was behind, want 0", n)
	}
	s.noteLag(true)
	waitFor(t, "both tables compared", func() bool { return fc.total() == 2 })
}

// After a restart the check carries on: a table compared recently is not compared again
// before its interval is up, and one never compared is compared first.
func TestRegularCheckResumesAfterRestart(t *testing.T) {
	shortCheckTimers(t)
	store := newCheckStore()
	now := time.Now()
	store.checks[tblA] = state.TableCheck{Target: "dst", Table: tblA, Result: checkOK, CheckedAt: now, ConfirmedAt: now, DueAt: now.Add(time.Hour)}
	fc := &fakeCompare{}
	s := checkSyncer(store, fc)
	s.lagOK.Store(true)
	runCheck(t, s, store)
	waitFor(t, "b compared", func() bool { return fc.callsOf(tblB) == 1 })
	time.Sleep(100 * time.Millisecond)
	if n := fc.callsOf(tblA); n != 0 {
		t.Fatalf("a was compared %d times though it is not due for an hour", n)
	}
}

// A table the one-time check is still handling is left to it.
func TestRegularCheckLeavesOneTimeTables(t *testing.T) {
	shortCheckTimers(t)
	store := newCheckStore()
	fc := &fakeCompare{}
	s := checkSyncer(store, fc)
	s.lagOK.Store(true)
	s.oneTimeCheck.Store(tblA, true)
	runCheck(t, s, store)
	waitFor(t, "b compared", func() bool { return fc.callsOf(tblB) == 1 })
	time.Sleep(100 * time.Millisecond)
	if n := fc.callsOf(tblA); n != 0 {
		t.Fatalf("a compared %d times while the one-time check held it", n)
	}
	s.oneTimeCheck.Delete(tblA)
	waitFor(t, "a compared once released", func() bool { return fc.callsOf(tblA) == 1 })
}

// A comparison that cannot run is not a difference: recorded as failed and tried again
// soon, without an ERROR; a table whose repair does not shrink the difference is
// reported loudly (ERROR) and left for the next interval.
func TestRegularCheckFailedAndStuck(t *testing.T) {
	shortCheckTimers(t)
	store := newCheckStore()
	stuckRows := SkipCheckResult{Differing: 3, Detail: "3 rows with different values", Keys: []engine.KeyValues{{"1"}, {"2"}, {"3"}}}
	fc := &fakeCompare{script: map[engine.TableRef][]SkipCheckResult{
		tblA: {{Failed: true, Detail: "the query ran past its time limit"}, {Match: true}},
		tblB: {stuckRows},
	}}
	s := checkSyncer(store, fc)
	s.lagOK.Store(true)
	stop := runCheck(t, s, store)
	waitFor(t, "b reported as differing", func() bool { return store.count(observability.EventCheckDrift) == 1 })
	waitFor(t, "a tried again", func() bool { return fc.callsOf(tblA) >= 2 })
	stop()
	if rec := store.get(tblA); rec.Result != checkOK {
		t.Errorf("a after a failed then good comparison: %q, want ok", rec.Result)
	}
	rec := store.get(tblB)
	if rec.Result != checkDiffers || rec.RowsDifferent != 3 || time.Until(rec.DueAt) < 50*time.Minute {
		t.Errorf("b: %+v; want differs, 3 rows, due in about an hour", rec)
	}
	// 1 first difference + maxRepairRounds that did not shrink it.
	if got := fc.callsOf(tblB); got != maxRepairRounds+1 {
		t.Errorf("b compared %d times, want %d", got, maxRepairRounds+1)
	}
	if store.count(observability.EventCheckRoundDone) != 0 {
		t.Error("an all-match event while b differs")
	}
}

// A table whose rows were just repaired (or whose comparison could not run) is compared
// again as soon as its wait is over, ahead of tables never compared; before its wait is
// over, the never-compared tables go first.
func TestNextDueRepairedTablesGoFirst(t *testing.T) {
	now := time.Now()
	tblC := engine.TableRef{Schema: "s", Name: "c"}
	tables := []engine.TableRef{tblA, tblB, tblC} // a and b never compared
	repairing := map[engine.TableRef]state.TableCheck{tblC: {Result: checkRepairing, DueAt: now.Add(-time.Second)}}
	if got, _ := nextDue(tables, repairing, nil, now); got != tblC {
		t.Errorf("repaired table due: next = %s, want s.c ahead of the never-compared tables", got)
	}
	failed := map[engine.TableRef]state.TableCheck{tblC: {Result: checkFailed, DueAt: now.Add(-time.Second)}}
	if got, _ := nextDue(tables, failed, nil, now); got != tblC {
		t.Errorf("failed table due: next = %s, want s.c", got)
	}
	notYet := map[engine.TableRef]state.TableCheck{tblC: {Result: checkRepairing, DueAt: now.Add(time.Minute)}}
	if got, _ := nextDue(tables, notYet, nil, now); got != tblA {
		t.Errorf("repaired table not due yet: next = %s, want s.a (never compared)", got)
	}
	okLater := map[engine.TableRef]state.TableCheck{tblC: {Result: checkOK, DueAt: now.Add(-time.Hour)}}
	if got, _ := nextDue(tables, okLater, nil, now); got != tblA {
		t.Errorf("matching table overdue: next = %s, want s.a (no jump for a table that matched)", got)
	}
}

// End to end in the loop: a table that differs is compared again a repair-wait later,
// before the tables never compared that are still waiting.
func TestRegularCheckRepairedTableNotStarved(t *testing.T) {
	shortCheckTimers(t)
	store := newCheckStore()
	var tables []engine.TableRef
	for i := 0; i < 30; i++ {
		tables = append(tables, engine.TableRef{Schema: "s", Name: fmt.Sprintf("t%02d", i)})
	}
	first := tables[0]
	fc := &fakeCompare{script: map[engine.TableRef][]SkipCheckResult{
		first: {{Differing: 1, Detail: "1 row", Keys: []engine.KeyValues{{"1"}}}, {Match: true}},
	}}
	s := checkSyncer(store, fc)
	s.Replicable = tables
	s.CheckRepairWait = 20 * time.Millisecond
	s.SkipCheck = func(ctx context.Context, ts []engine.TableRef) ([]SkipCheckResult, error) {
		time.Sleep(5 * time.Millisecond)
		return fc.compare(ctx, ts)
	}
	s.lagOK.Store(true)
	runCheck(t, s, store)
	waitFor(t, "the repaired table compared again", func() bool { return fc.callsOf(first) == 2 })
	fc.mu.Lock()
	var at int
	n := 0
	for i, c := range fc.calls {
		if c == first {
			n++
			if n == 2 {
				at = i
			}
		}
	}
	fc.mu.Unlock()
	if at >= len(tables) {
		t.Fatalf("repaired table compared again only at call %d, after every never-compared table (%d)", at, len(tables))
	}
}
