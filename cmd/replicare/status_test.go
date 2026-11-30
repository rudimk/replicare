package main

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/observability/status"
)

func TestStatusUsageNoConfig(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run([]string{"status"}, &out, &errb); code != 2 {
		t.Fatalf("status no-config exit = %d, want 2", code)
	}
	if !strings.Contains(errb.String(), "usage: replicare status") {
		t.Fatalf("expected usage, got %q", errb.String())
	}
}

func TestStatusSyncFlagNeedsValue(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run([]string{"status", "--sync"}, &out, &errb); code != 2 {
		t.Fatalf("status --sync (no value) exit = %d, want 2", code)
	}
	if !strings.Contains(errb.String(), "--sync needs a value") {
		t.Fatalf("expected --sync error, got %q", errb.String())
	}
}

func TestStatusListedInUsage(t *testing.T) {
	var out, errb bytes.Buffer
	run([]string{"help"}, &out, &errb)
	if !strings.Contains(out.String(), "status <config>") {
		t.Fatalf("help should list the status command, got %q", out.String())
	}
}

func TestRenderReports(t *testing.T) {
	reports := []status.Report{{
		Sync: "s1",
		Tables: []status.TableStatus{{
			Table:    "public.orders",
			CopyDone: true,
			Targets: []status.TargetStatus{{
				Target: "dst", Phase: "streaming", LastDelta: 42,
				NeedsReseed: true, CursorAgeSeconds: 30,
			}},
		}},
		Events: []status.EventView{
			{Level: "ERROR", Event: "target.unreachable", Target: "dst", Table: "public.orders"},
		},
	}}
	var out bytes.Buffer
	renderReports(&out, reports, false, time.Now())
	got := out.String()
	for _, want := range []string{
		"sync: s1", "public.orders", "streaming", "NEEDS-RESEED", "target.unreachable",
		"SEEN", "LAST_SYNC", "ROWS", // the new columns
		"last pass",           // headline liveness
		"no data applied yet", // headline: no LastAppliedAt set on this cursor
	} {
		if !strings.Contains(got, want) {
			t.Errorf("rendered output missing %q:\n%s", want, got)
		}
	}
	// The non-live render must NOT include the live-only columns or the raw delta seq.
	if strings.Contains(got, "SRC_ROWS") || strings.Contains(got, "BACKLOG") || strings.Contains(got, "LAST_DELTA") {
		t.Errorf("non-live render leaked live/internal columns:\n%s", got)
	}
}

func TestRenderReportsLive(t *testing.T) {
	srcRows := int64(1000)
	tgtRows := int64(950)
	now := time.Date(2026, 10, 7, 12, 0, 40, 0, time.UTC)
	applied := now.Add(-40 * time.Second) // last data-moving pass 40s before `now`
	reports := []status.Report{{
		Sync:      "s1",
		LiveError: "target \"slow\" unreachable: dial tcp: timeout",
		Tables: []status.TableStatus{{
			Table:      "public.orders",
			CopyDone:   true,
			SourceRows: &srcRows,
			Targets: []status.TargetStatus{{
				Target: "dst", Phase: "streaming", LastDelta: 42, CursorAgeSeconds: 5,
				LastAppliedAt: &applied, LastAppliedRows: 1240,
				TargetRows: &tgtRows,
				Backlog:    &status.Backlog{Rows: 50, Bytes: 8192, OldestAgeSeconds: 12},
			}},
		}},
	}}
	var out bytes.Buffer
	renderReports(&out, reports, true, now)
	got := out.String()
	for _, want := range []string{
		"SRC_ROWS", "TGT_ROWS", "BACKLOG", "1000", "950", "50 (12s)",
		"LAST_SYNC", "ROWS", "40s ago", "1240", // last-applied column + rows
		"last applied 40s ago (1240 rows total)", // headline data-movement
		"backlog 50 (oldest 12s)",                // headline backlog rollup
		"live: partial", "unreachable",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("live render missing %q:\n%s", want, got)
		}
	}
}

func TestVerifyListedInUsage(t *testing.T) {
	var out, errb bytes.Buffer
	run([]string{"help"}, &out, &errb)
	if !strings.Contains(out.String(), "verify <config>") {
		t.Fatalf("help should list the verify command, got %q", out.String())
	}
}

func TestStatusWatchInvalidDuration(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run([]string{"status", "cfg.yml", "--watch", "nope"}, &out, &errb); code != 2 {
		t.Fatalf("status --watch nope exit = %d, want 2", code)
	}
	if !strings.Contains(errb.String(), "invalid --watch duration") {
		t.Fatalf("expected --watch error, got %q", errb.String())
	}
}

// TestRenderReportsSkippedCopy: a table that skipped its copy and has not passed its
// check shows "skipped" in the COPY column, under a warning naming how many.
func TestRenderReportsSkippedCopy(t *testing.T) {
	reports := []status.Report{{
		Sync: "back",
		Tables: []status.TableStatus{
			{Table: "public.a", CopyDone: true, CopySkipped: true,
				Targets: []status.TargetStatus{{Target: "old", Phase: "streaming"}}},
			{Table: "public.b", CopyDone: true,
				Targets: []status.TargetStatus{{Target: "old", Phase: "streaming"}}},
		},
	}}
	var out bytes.Buffer
	renderReports(&out, reports, false, time.Now())
	got := out.String()
	if !strings.Contains(got, "WARNING: 1 table skipped its copy") {
		t.Errorf("missing the skipped-copy warning:\n%s", got)
	}
	var aLine, bLine string
	for _, l := range strings.Split(got, "\n") {
		switch {
		case strings.Contains(l, "public.a"):
			aLine = l
		case strings.Contains(l, "public.b"):
			bLine = l
		}
	}
	if !strings.Contains(aLine, "skipped") || !strings.Contains(bLine, "done") {
		t.Errorf("COPY column: a=%q b=%q, want skipped / done", aLine, bLine)
	}
}

// TestRenderActivity: status says when the last change was copied to each target and to
// which table, what is usual once there is a day of history, and warns when the source
// has been quiet for longer than that.
func TestRenderActivity(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 24, 0, 0, time.UTC)
	rep := status.Report{Sync: "volaren", Activity: []status.ActivityStatus{
		{Target: "young", LastChangeAt: now.Add(-2 * time.Minute), LastChangeTable: "public.a", LastChangeRows: 3},
		{Target: "dst", LastChangeAt: time.Date(2026, 11, 30, 8, 59, 56, 0, time.UTC), LastChangeTable: "public.job_runs",
			LastChangeRows: 1, Judged: true, UsualPerHour: 1912.4, LongestQuietSeconds: 900, Quiet: true, ThresholdSeconds: 1800},
	}}
	var out bytes.Buffer
	renderReports(&out, []status.Report{rep}, false, now)
	got := out.String()
	for _, want := range []string{
		"last change copied to young: 2026-11-30 12:22:00 UTC, 2m ago (public.a, 3 rows)",
		"last change copied to dst: 2026-11-30 08:59:56 UTC, 3h 24m ago (public.job_runs, 1 row)",
		"usual for dst over the last 7 days: about 1,912 changes an hour, longest spell without changes 15m",
		"[WARN] source quiet for dst: no change copied for 3h 24m, longer than usual (warned after 30m)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("status output lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "usual for young") {
		t.Errorf("a target without a day of history should not show what is usual:\n%s", got)
	}
}
