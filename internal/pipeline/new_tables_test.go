package pipeline

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
)

// listingSource lists whatever tables it is told, and counts its connections.
type listingSource struct {
	engine.Source
	mu     *sync.Mutex
	tables *[]engine.TableRef
	opened *int
}

func (l listingSource) ListTables(context.Context, engine.Selection) ([]engine.TableRef, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]engine.TableRef(nil), *l.tables...), nil
}

func (l listingSource) Close(context.Context) error { return nil }

// TestNewTablesWarned: a table created after the sync started is named in a WARN
// event, once; when another appears and one is dropped, a new event says so; the same
// list is recorded again only after newTablesRepeat; and nothing is said while the
// tables match what the sync started with.
func TestNewTablesWarned(t *testing.T) {
	f, e, r := newTablesFirst, newTablesEvery, newTablesRepeat
	newTablesFirst, newTablesEvery, newTablesRepeat = 0, 20*time.Millisecond, time.Hour
	t.Cleanup(func() { newTablesFirst, newTablesEvery, newTablesRepeat = f, e, r })

	a, b, c := engine.TableRef{Schema: "public", Name: "a"}, engine.TableRef{Schema: "public", Name: "b"}, engine.TableRef{Schema: "public", Name: "c"}
	var mu sync.Mutex
	tables := []engine.TableRef{a}
	opened := 0
	st := newActStore()
	s := &Syncer{Name: "s", Target: "dst", Store: st, Selected: []engine.TableRef{a},
		OpenSource: func(context.Context) (engine.Source, error) {
			mu.Lock()
			opened++
			mu.Unlock()
			return listingSource{mu: &mu, tables: &tables, opened: &opened}, nil
		}}
	stop := s.startNewTableWatch(context.Background())
	defer stop()
	set := func(ts ...engine.TableRef) { mu.Lock(); tables = ts; mu.Unlock() }
	events := func() []string {
		var out []string
		for _, ev := range st.eventsNamed(observability.EventNewTables) {
			out = append(out, ev.Message)
		}
		return out
	}

	time.Sleep(100 * time.Millisecond)
	if ev := events(); len(ev) != 0 {
		t.Fatalf("tables unchanged: %d events, want 0: %v", len(ev), ev)
	}
	set(a, b)
	if !waitForCond(time.Second, func() bool { return len(events()) == 1 }) {
		t.Fatalf("a new table: events %v, want 1", events())
	}
	if msg := events()[0]; !strings.Contains(msg, "1 table the selection matches was created after this sync started, so it is not replicated: public.b") ||
		!strings.Contains(msg, "Restarting the sync adds it") {
		t.Errorf("message %q does not name the table and say what to do", msg)
	}
	time.Sleep(100 * time.Millisecond)
	if n := len(events()); n != 1 {
		t.Errorf("the same new table: %d events, want it recorded once until the hourly repeat", n)
	}
	set(b, c)
	if !waitForCond(time.Second, func() bool { return len(events()) == 2 }) {
		t.Fatalf("another table, one dropped: events %v, want 2", events())
	}
	if msg := events()[1]; !strings.Contains(msg, "public.b, public.c") || !strings.Contains(msg, "no longer exists on the source: public.a") {
		t.Errorf("message %q does not name the new and the dropped tables", msg)
	}
}

// waitForCond polls cond until it holds or timeout passes.
func waitForCond(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}
