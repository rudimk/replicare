package pipeline

import (
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/observability"
)

// A comparison that runs for a while logs where it has got once per interval (not after
// every key range), names the table and the rows so far, and starts afresh for the next
// table.
func TestCheckProgressLogsOncePerInterval(t *testing.T) {
	old := checkProgressEvery
	checkProgressEvery = 50 * time.Millisecond
	t.Cleanup(func() { checkProgressEvery = old })
	store := newCheckStore()
	s := &Syncer{Name: "s1", Target: "dst", Store: store}

	for i := int64(1); i <= 5; i++ { // five quick ranges: nothing logged yet
		s.NoteCheckProgress("backtest.runs", i*50)
	}
	if n := store.count(observability.EventCheckProgress); n != 0 {
		t.Fatalf("%d progress lines before the interval was up, want 0", n)
	}
	time.Sleep(60 * time.Millisecond)
	s.NoteCheckProgress("backtest.runs", 12400)
	s.NoteCheckProgress("backtest.runs", 12450) // straight after: not logged again
	if n := store.count(observability.EventCheckProgress); n != 1 {
		t.Fatalf("%d progress lines after one interval, want 1", n)
	}
	store.mu.Lock()
	msg, table := store.events[0].Message, store.events[0].Table
	store.mu.Unlock()
	if table.String() != "backtest.runs" || !strings.Contains(msg, "backtest.runs") || !strings.Contains(msg, "12,400 rows compared so far") {
		t.Fatalf("progress line %q for %s, want backtest.runs with 12,400 rows", msg, table)
	}
	s.NoteCheckDone("backtest.runs")
	if s.checkProg.table != "" {
		t.Fatal("progress kept after the comparison ended")
	}
}
