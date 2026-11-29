package pipeline

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/state"
)

func TestSummaryText(t *testing.T) {
	now := time.Now()
	c := checkCounts{total: 820, ok: 214, notChecked: 604, repairing: 1, failed: 1}
	got := summaryText("tgt", phaseComparing, engine.TableRef{Schema: "public", Name: "orders"}, c, time.Time{}, now)
	for _, want := range []string{"214 of 820 tables match", "604 not checked yet", "1 being repaired", "1 couldn't be compared", "now comparing public.orders"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q does not say %q", got, want)
		}
	}
	idle := summaryText("tgt", phaseIdle, engine.TableRef{}, checkCounts{total: 3, ok: 3}, now.Add(3*time.Hour), now)
	if !strings.Contains(idle, "3 of 3 tables match") || !strings.Contains(idle, "next table is due in 3h0m0s") || strings.Contains(idle, "not checked") {
		t.Errorf("idle summary %q", idle)
	}
	if got := countChecks([]engine.TableRef{tblA, tblB}, map[engine.TableRef]state.TableCheck{tblA: {Result: checkOK}}); got.ok != 1 || got.notChecked != 1 {
		t.Errorf("countChecks = %+v, want 1 ok, 1 not checked", got)
	}
}

// While the check works through tables, a summary line appears once a minute (here
// 30ms); once everything is checked and nothing is due, exactly one line says so, and
// the minute ticker stays quiet after it.
func TestRegularCheckLogsASummary(t *testing.T) {
	shortCheckTimers(t)
	oldEvery, oldLog := checkProgressEvery, summaryLog
	var mu sync.Mutex
	var lines []string
	checkProgressEvery = 30 * time.Millisecond
	summaryLog = func(_ *Syncer, msg string) { mu.Lock(); lines = append(lines, msg); mu.Unlock() }
	t.Cleanup(func() { checkProgressEvery, summaryLog = oldEvery, oldLog })

	store := newCheckStore()
	slow := &fakeCompare{}
	s := checkSyncer(store, slow)
	s.SkipCheck = func(ctx context.Context, tables []engine.TableRef) ([]SkipCheckResult, error) {
		time.Sleep(80 * time.Millisecond) // a table that takes a few "minutes"
		return slow.compare(ctx, tables)
	}
	s.lagOK.Store(true)
	runCheck(t, s, store)
	count := func(sub string) int {
		mu.Lock()
		defer mu.Unlock()
		n := 0
		for _, l := range lines {
			if strings.Contains(l, sub) {
				n++
			}
		}
		return n
	}
	waitFor(t, "a summary while comparing", func() bool { return count("now comparing") >= 1 })
	waitFor(t, "the idle line", func() bool { return count("nothing due") == 1 })
	if count("2 of 2 tables match") == 0 {
		t.Errorf("no summary said every table matches: %q", lines)
	}
	time.Sleep(150 * time.Millisecond) // several ticks while idle: no more lines
	if n := count("nothing due"); n != 1 {
		t.Errorf("%d idle lines, want exactly 1", n)
	}
}
