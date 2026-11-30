package cutover

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/doctor"
	"github.com/rudimk/replicare/internal/observability/status"
	"github.com/rudimk/replicare/internal/state"
)

// ready is a sync whose target "new" has caught up and matches the source: a daemon runs
// it, no writes, no changes waiting, every table streaming and confirmed, counters ahead,
// and a way back with capture installed.
func ready() *Facts {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	streaming := func(table string) status.TableStatus {
		return status.TableStatus{Table: table, CopyDone: true, Targets: []status.TargetStatus{{Target: "new", Phase: "streaming"}}}
	}
	return &Facts{
		Sync: "forward", ConfigPath: "cfg.yml", Targets: []string{"new"},
		Tables:       []string{"public.a", "public.b"},
		RegularCheck: map[string]bool{"new": true},
		Sequences:    map[string]*Sequences{"new": {Checked: 2}},
		Back: map[string]*Back{"new": {Sync: "back", SkipCopy: true,
			Capture: &engine.CapturePlan{Installed: 2}}},
		Doctor: &doctor.Facts{
			Sync: "forward", Now: now,
			Lock: &state.LockHolder{Held: true, App: "replicare/lock/forward"},
			Report: &status.Report{
				Tables: []status.TableStatus{streaming("public.a"), streaming("public.b")},
				Match:  []status.MatchStatus{{Target: "new", Recorded: 2, OK: 2, OldestConfirmed: now.Add(-3 * time.Hour)}},
			},
			Source:       &engine.Checkup{Captured: 2, Queues: map[engine.TargetID]engine.QueueState{"new": {}}},
			WritesBefore: &engine.WriteSample{SelectedRows: 10},
			WritesAfter:  &engine.WriteSample{SelectedRows: 10},
			Watch:        20 * time.Second,
		},
	}
}

func allItems(r Report) []Item {
	out := append([]Item(nil), r.Items...)
	for _, t := range r.Targets {
		out = append(out, t.Items...)
	}
	return out
}

func find(t *testing.T, r Report, s State, text string) Item {
	t.Helper()
	for _, it := range allItems(r) {
		if it.State == s && strings.Contains(it.Text, text) {
			return it
		}
	}
	var got []string
	for _, it := range allItems(r) {
		got = append(got, it.State.String()+" "+it.Text)
	}
	t.Fatalf("no %s item containing %q in:\n%s", s, text, strings.Join(got, "\n"))
	return Item{}
}

func TestReadyTarget(t *testing.T) {
	r := Judge(ready())
	if !r.Ready || !r.Targets[0].Ready {
		t.Fatalf("not ready: %+v", allItems(r))
	}
	find(t, r, OK, "all 2 tables are streaming")
	find(t, r, OK, "no changes are waiting")
	find(t, r, OK, "matched the source when last compared (the longest ago 3h ago)")
	find(t, r, OK, "all 2 counters on the target are ahead")
	find(t, r, OK, "no rows written to the selected tables on the source in 20s")
	find(t, r, OK, "the way back, sync back, has its capture installed on new")
	// Ready still leaves the steps of the cutover itself.
	it := find(t, r, Todo, "remove this sync's capture from the source, then turn sync back on")
	if len(it.Do) != 1 || it.Do[0] != "replicare capture remove cfg.yml --sync forward" {
		t.Errorf("do = %v", it.Do)
	}
	var b bytes.Buffer
	Render(&b, []Report{r})
	if !strings.Contains(b.String(), "READY to cut over to new: nothing to wait for; 1 step of the cutover left to do") {
		t.Errorf("render:\n%s", b.String())
	}
}

func TestNotReady(t *testing.T) {
	f := ready()
	d := f.Doctor
	d.WritesAfter = &engine.WriteSample{SelectedRows: 1510}
	d.Source.Queues["new"] = engine.QueueState{Tables: 1, Rows: 1500, Oldest: 90 * time.Second, Estimated: true}
	d.Report.Tables[1].Targets[0].Phase = "initial_copy"
	d.Report.Indexes = []status.IndexStatus{{Target: "new", Total: 3, Built: 1, Pending: []string{"public.a: a_v_idx", "public.b: b_v_idx"}}}
	d.Report.Triggers = []status.TriggerStatus{{Target: "new", Triggers: []string{"public.a: audit"}}}
	d.Report.Match[0].NotOK = []string{"public.a: differs (2 rows)"}
	f.Tables = append(f.Tables, "public.c")
	f.Sequences["new"] = &Sequences{Checked: 2, Behind: []string{"public.a.id: next 1, largest 100"}}
	f.Back["new"].Capture = &engine.CapturePlan{Installed: 0, ToInstall: 2}
	f.Back["new"].SkipCopy = false

	r := Judge(f)
	if r.Ready || r.Targets[0].Ready {
		t.Fatal("ready, want not ready")
	}
	find(t, r, Todo, "the source is still being written to: 1,500 rows written to the selected tables in 20s")
	find(t, r, Wait, "about 1,500 changes are waiting to be copied, in 1 table; the oldest has waited 1m")
	find(t, r, Wait, "1 table is still being copied for the first time")
	find(t, r, Wait, "1 table is not copied at all")
	it := find(t, r, Wait, "2 of the 3 indexes")
	if len(it.Do) != 1 || !strings.Contains(it.Do[0], "replicare indexes restore cfg.yml --sync forward --target new") {
		t.Errorf("indexes do = %v", it.Do)
	}
	it = find(t, r, Todo, "1 of the target's own triggers is switched off")
	if !strings.Contains(it.Do[0], "replicare triggers restore cfg.yml --sync forward --target new") {
		t.Errorf("triggers do = %v", it.Do)
	}
	find(t, r, Wait, "1 table did not match the source")
	it = find(t, r, Todo, "1 counter is behind the data")
	if it.Do[0] != "replicare reseed-sequences cfg.yml --sync forward --target new" || it.Detail[0] != "public.a.id: next 1, largest 100" {
		t.Errorf("sequences = %+v", it)
	}
	it = find(t, r, Todo, "has capture on 0 of 2 tables on new")
	if it.Do[0] != "replicare capture install cfg.yml --sync back" {
		t.Errorf("capture do = %v", it.Do)
	}
	find(t, r, Note, "would copy every table before it streams")
	var b bytes.Buffer
	Render(&b, []Report{r})
	if !strings.Contains(b.String(), "NOT READY to cut over to new: 5 things to wait for or fix; 5 steps of the cutover left to do") {
		t.Errorf("render:\n%s", b.String())
	}
}

func TestNoDaemonNoWayBackCheckOff(t *testing.T) {
	f := ready()
	f.Doctor.Lock = &state.LockHolder{}
	f.Back = nil
	f.RegularCheck["new"] = false
	f.Doctor.Report.Match = nil
	f.SyncSequences = true
	f.Keyless = []string{"public.log"}
	r := Judge(f)
	if r.Ready {
		t.Fatal("ready without a daemon")
	}
	find(t, r, Wait, "no replicare daemon is running this sync")
	find(t, r, Note, "there is no way back")
	it := find(t, r, Note, "the regular check is off")
	if !strings.Contains(it.Do[0], "replicare verify cfg.yml --sync forward") {
		t.Errorf("verify do = %v", it.Do)
	}
	find(t, r, OK, "sync_sequences keeps the target's counters ahead")
	find(t, r, Note, "1 table the selection matches has no primary key or unique key, so it isn't on the target")
}

func TestPausedAfterStep3(t *testing.T) {
	f := ready()
	f.Doctor.Paused = true
	f.Doctor.Lock = &state.LockHolder{}
	r := Judge(f)
	if !r.Ready {
		t.Fatalf("a paused sync that has caught up is ready: %+v", allItems(r))
	}
	find(t, r, Note, "the sync is paused")
}

func TestPendingChecksAndSkipped(t *testing.T) {
	f := ready()
	f.Doctor.Report.Checks = []status.CheckStatus{{Target: "new", Tables: []string{"public.a"}, Reason: "copied while the target's triggers fired"}}
	f.Doctor.Report.Tables[1].CopySkipped = true
	f.Doctor.Report.Match[0].Recorded = 1
	r := Judge(f)
	if r.Ready {
		t.Fatal("ready with checks waiting")
	}
	find(t, r, Wait, "1 table is waiting to be compared with the source (copied while the target's triggers fired)")
	find(t, r, Wait, "1 table was not copied (skip_initial_copy)")
	find(t, r, Note, "the regular check has compared 1 of the 2 tables")
}
