package doctor

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/status"
	"github.com/rudimk/replicare/internal/state"
)

var now = time.Date(2026, 11, 30, 12, 24, 0, 0, time.UTC)

// healthy is a running, caught-up, streaming sync whose source is changing.
func healthy() *Facts {
	return &Facts{
		Sync: "volaren-pipeline", Engine: "postgres", Now: now, SourceName: "railway",
		Lock: &state.LockHolder{Held: true, App: "replicare/lock/volaren-pipeline", Client: "10.0.0.5", Since: now.Add(-3 * time.Hour)},
		Report: &status.Report{Sync: "volaren-pipeline", Tables: []status.TableStatus{
			{Table: "public.job_runs", Targets: []status.TargetStatus{{Target: "tgt", Phase: "streaming", CursorAgeSeconds: 2}}},
		}, Activity: []status.ActivityStatus{{Target: "tgt", LastChangeAt: now.Add(-10 * time.Second), LastChangeTable: "public.job_runs",
			Judged: true, UsualPerHour: 1900, LongestQuietSeconds: 900}}},
		Source: &engine.Checkup{Server: "18.6", Captured: 820, Queues: map[engine.TargetID]engine.QueueState{"tgt": {}},
			Connections: engine.ConnectionUse{Total: 40, Max: 100, Replicare: map[string]int{"replicare/stream/volaren-pipeline/tgt": 1}}},
		WritesBefore: &engine.WriteSample{ServerTxn: 100, SelectedRows: 1000, Captured: 500},
		WritesAfter:  &engine.WriteSample{ServerTxn: 180, SelectedRows: 1100, Captured: 600},
		Watch:        20 * time.Second,
		Targets:      []TargetFacts{{Name: "tgt", Checkup: &engine.Checkup{Server: "17.4", Connections: engine.ConnectionUse{Total: 10, Max: 200}}}},
	}
}

func has(t *testing.T, r Report, level Level, text string) {
	t.Helper()
	for _, f := range r.Findings {
		if f.Level == level && strings.Contains(f.Text+" "+strings.Join(f.Detail, " "), text) {
			return
		}
	}
	var b bytes.Buffer
	Render(&b, []Report{r})
	t.Errorf("no %s finding with %q:\n%s", level, text, b.String())
}

func TestHealthyBusySync(t *testing.T) {
	r := Judge(healthy())
	if r.Verdict != Info && r.Verdict != OK {
		t.Errorf("verdict = %s, want OK/INFO", r.Verdict)
	}
	if !strings.HasPrefix(r.Headline, "OK: replicare is keeping up, and the source is changing") {
		t.Errorf("headline = %q", r.Headline)
	}
	has(t, r, OK, "100 changes captured in 20s")
	has(t, r, OK, "capture is in place and switched on for all 820 tables")
	has(t, r, OK, "nothing is waiting to be copied")
	has(t, r, OK, "a daemon is running this sync (replicare/lock/volaren-pipeline from 10.0.0.5")
}

// TestSourceStoppedChanging is today's production case: everything fine, nothing waiting,
// nothing written on the source while watched, and the last change 3h 24m ago, longer
// than usual.
func TestSourceStoppedChanging(t *testing.T) {
	f := healthy()
	f.Report.Activity[0].LastChangeAt = time.Date(2026, 11, 30, 8, 59, 56, 0, time.UTC)
	f.Report.Activity[0].Quiet = true
	f.WritesAfter = &engine.WriteSample{ServerTxn: 100, SelectedRows: 1000, Captured: 500}
	r := Judge(f)
	if r.Verdict != Warn {
		t.Errorf("verdict = %s, want WARN", r.Verdict)
	}
	if want := "WARN: replicare is caught up and fine, but the source has stopped changing: no change for 3h 24m"; !strings.HasPrefix(r.Headline, want) {
		t.Errorf("headline = %q, want it to start %q", r.Headline, want)
	}
	has(t, r, Warn, "the last change was copied 3h 24m ago (2026-11-30 08:59:56 UTC, public.job_runs): longer than usual")
	has(t, r, Info, "nothing was written to the tables the sync reads in 20s, and nothing at all was written on the source's server")
}

// TestQuietButNotUnusual: nothing written while watched, but the quiet spell is within
// what is usual: OK, with when the last change was.
func TestQuietButNotUnusual(t *testing.T) {
	f := healthy()
	f.Report.Activity[0].LastChangeAt = now.Add(-5 * time.Minute)
	f.WritesAfter = &engine.WriteSample{ServerTxn: 130, SelectedRows: 1000, Captured: 500}
	r := Judge(f)
	if !strings.HasPrefix(r.Headline, "OK: replicare is caught up; nothing was written to the source while doctor watched. The last change was copied 5m ago.") {
		t.Errorf("headline = %q", r.Headline)
	}
	has(t, r, Info, "the server wrote elsewhere: 30 write transactions")
}

func TestNoDaemon(t *testing.T) {
	f := healthy()
	f.Lock = &state.LockHolder{}
	f.Report.Tables[0].Targets[0].CursorAgeSeconds = 7200
	r := Judge(f)
	if r.Verdict != Problem || r.Headline != "PROBLEM: no replicare daemon is running this sync." {
		t.Errorf("verdict %s, headline %q", r.Verdict, r.Headline)
	}
	has(t, r, Problem, "sync.start_failed")
}

func TestCaptureBroken(t *testing.T) {
	f := healthy()
	f.Source.CaptureProblems = []string{"public.orders: its capture trigger is switched off"}
	f.Source.Settings = []string{"role loader in every database: session_replication_role=replica"}
	r := Judge(f)
	if r.Verdict != Problem || !strings.Contains(r.Headline, "not being captured") {
		t.Errorf("verdict %s, headline %q", r.Verdict, r.Headline)
	}
	has(t, r, Problem, "public.orders: its capture trigger is switched off")
	has(t, r, Warn, "session_replication_role=replica: writes made in those sessions skip triggers")
}

func TestBehind(t *testing.T) {
	f := healthy()
	f.Source.Queues["tgt"] = engine.QueueState{Tables: 3, Rows: 918000, Estimated: true, Oldest: 40 * time.Minute}
	r := Judge(f)
	if r.Headline != "WARN: replicare is behind: changes have waited up to 40m to be copied." {
		t.Errorf("headline = %q", r.Headline)
	}
	has(t, r, Warn, "about 918000 changes on 3 tables are waiting to be copied; the oldest has waited 40m")
}

func TestWrittenButNotCaptured(t *testing.T) {
	f := healthy()
	f.WritesAfter = &engine.WriteSample{ServerTxn: 150, SelectedRows: 1060, Captured: 500}
	r := Judge(f)
	if !strings.Contains(r.Headline, "no change was captured; run doctor again") {
		t.Errorf("headline = %q", r.Headline)
	}
	has(t, r, Warn, "60 rows were written to the tables the sync reads in 20s, but no change was captured")
}

func TestLockWaitAndSlotAndConnections(t *testing.T) {
	f := healthy()
	f.Source.Sessions = []engine.Session{
		{PID: 41, App: "app", State: "active", Wait: "Lock: relation", Running: 3 * time.Minute, BlockedBy: []int{17}, Query: "UPDATE orders SET …"},
		{PID: 17, App: "psql", State: "idle in transaction", Running: 25 * time.Minute, Query: "BEGIN"},
	}
	f.Source.Slots = []engine.Slot{{Name: "old_slot", Type: "logical", HeldBytes: 50 << 30}, {Name: "live", Active: true, HeldBytes: 90 << 30}}
	f.Source.Connections.Total = 95
	r := Judge(f)
	has(t, r, Warn, "pid 41 (app) has waited 3m for a lock held by pid 17")
	has(t, r, Info, "pid 17 (psql) has been idle in transaction for 25m")
	has(t, r, Warn, "replication slot old_slot is not being read and keeps 50.0 GiB")
	has(t, r, Warn, "the server has 95 of 100 connections in use; 1 of this database's are replicare's")
	for _, x := range r.Findings {
		if strings.Contains(x.Text, "slot live") {
			t.Errorf("an active slot was flagged: %s", x.Text)
		}
	}
}

func TestSourceDownAndTargetDown(t *testing.T) {
	f := healthy()
	f.Source, f.WritesBefore, f.WritesAfter = nil, nil, nil
	f.SourceError = "dial tcp: connection refused"
	if r := Judge(f); r.Headline != "PROBLEM: the source cannot be reached." {
		t.Errorf("source down: headline = %q", r.Headline)
	}
	f = healthy()
	f.Targets[0] = TargetFacts{Name: "tgt", Error: "timeout"}
	if r := Judge(f); r.Headline != "PROBLEM: the target cannot be reached (tgt)." {
		t.Errorf("target down: headline = %q", r.Headline)
	}
}

func TestPausedAndStalePasses(t *testing.T) {
	f := healthy()
	f.Paused = true
	f.Lock = &state.LockHolder{}
	r := Judge(f)
	if r.Headline != "This sync is paused." || r.Verdict == Problem {
		t.Errorf("paused: verdict %s, headline %q", r.Verdict, r.Headline)
	}
	f = healthy()
	f.Report.Tables[0].Targets[0].CursorAgeSeconds = 600
	f.WritesAfter = f.WritesBefore
	if r := Judge(f); r.Headline != "WARN: streaming passes are not finishing." {
		t.Errorf("stale: headline = %q", r.Headline)
	}
}

func TestRecentWarningsListed(t *testing.T) {
	f := healthy()
	f.Report.Events = []status.EventView{
		{Level: "ERROR", Event: "stream.pass_error", Message: "deadlock detected", CreatedAt: now.Add(-10 * time.Minute)},
		{Level: "WARN", Event: "old", Message: "long ago", CreatedAt: now.Add(-3 * time.Hour)},
		{Level: "INFO", Event: "cutover", CreatedAt: now.Add(-time.Minute)},
	}
	r := Judge(f)
	has(t, r, Warn, "1 warnings or errors in the last hour")
	has(t, r, Warn, "stream.pass_error: deadlock detected")
}

func TestRenderShowsHeadlineFirstAndSortsFindings(t *testing.T) {
	f := healthy()
	f.Source.CaptureProblems = []string{"public.orders: its capture trigger is missing"}
	var b bytes.Buffer
	Render(&b, []Report{Judge(f)})
	out := b.String()
	if !strings.HasPrefix(out, "sync volaren-pipeline\n  PROBLEM: some changes on the source are not being captured.\n") {
		t.Errorf("output does not start with the headline:\n%s", out)
	}
	if strings.Index(out, "PROBLEM  source railway") > strings.Index(out, "OK       daemon") {
		t.Errorf("findings are not most serious first:\n%s", out)
	}
}
