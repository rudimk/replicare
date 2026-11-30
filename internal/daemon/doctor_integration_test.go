package daemon

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/doctor"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

// TestDoctorIntegration runs a real sync and asks doctor about it three times: while the
// source is being written (keeping up, and the writes are seen being captured), once the
// writes stop (caught up, nothing written while it watched, the last change copied
// recorded), and after the daemon stops (no daemon runs the sync: a problem). Along the
// way the daemon records its activity in the state store, names its connections, and
// status reports when the last change was copied.
func TestDoctorIntegration(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), daemonTestBudget)
	defer cancel()
	src := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer src.Close(context.Background())
	tgt := dial(t, ctx, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	defer tgt.Close(context.Background())
	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS rc_doc CASCADE")
	mustExec(t, ctx, src, "CREATE SCHEMA rc_doc")
	mustExec(t, ctx, src, "CREATE TABLE rc_doc.jobs (id int PRIMARY KEY, v text)")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS rc_doc CASCADE")
	mustExec(t, ctx, tgt, "CREATE SCHEMA rc_doc")
	mustExec(t, ctx, tgt, "CREATE TABLE rc_doc.jobs (id int PRIMARY KEY, v text)")
	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS replicare CASCADE")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS rc_doc CASCADE")
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS replicare CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS rc_doc CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	})

	cfg, err := config.Load(writeConfig(t, harnessConfigYAML(`
syncs:
  - name: doc
    source: src
    targets: [dst]
    include: ["rc_doc.*"]
    tuning: { drain_interval: 100ms }
    check: { enabled: false }
`)))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	d, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("new daemon: %v", err)
	}
	runCtx, stopDaemon := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- d.Run(runCtx) }()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		stopDaemon()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Fatal("daemon did not stop within 15s")
		}
	}
	defer stop()

	mustExec(t, ctx, src, "INSERT INTO rc_doc.jobs VALUES (1, 'first')")
	if !pollUntil(t, convergeTimeout, func() bool { return count(t, ctx, tgt, "rc_doc.jobs") == 1 }) {
		t.Fatal("the first row never reached the target")
	}
	// Its connections carry names saying what each does.
	if n := count(t, ctx, src, "pg_stat_activity WHERE application_name = 'replicare/stream/doc/dst'"); n == 0 {
		t.Error("no source session named replicare/stream/doc/dst")
	}

	store := statepg.New(cfg.StateStore.Conn.ConnConfig())
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	opts := doctor.Options{Watch: 3 * time.Second, Timeout: 10 * time.Second}

	// 1. While the source is being written.
	writing, stopWriting := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 2; writing.Err() == nil; i++ {
			_, _ = src.Exec(ctx, "INSERT INTO rc_doc.jobs VALUES ($1, 'w')", i)
			time.Sleep(100 * time.Millisecond)
		}
	}()
	r := doctor.Run(ctx, cfg, store, []string{"doc"}, opts)[0]
	stopWriting()
	wg.Wait()
	if !strings.HasPrefix(r.Headline, "OK: replicare is keeping up, and the source is changing") {
		t.Errorf("while writing: headline %q", r.Headline)
	}
	findingWith(t, r, doctor.OK, "a daemon is running this sync (replicare/lock/doc")
	findingWith(t, r, doctor.OK, "capture is in place and switched on for the 1 table")

	// 2. Writes stopped, everything copied.
	want := count(t, ctx, src, "rc_doc.jobs")
	if !pollUntil(t, convergeTimeout, func() bool { return count(t, ctx, tgt, "rc_doc.jobs") == want }) {
		t.Fatal("the target did not catch up")
	}
	time.Sleep(2 * time.Second)
	r = doctor.Run(ctx, cfg, store, []string{"doc"}, opts)[0]
	if !strings.HasPrefix(r.Headline, "OK: replicare is caught up; nothing was written to the source while doctor watched. The last change was copied") {
		t.Errorf("after the writes: headline %q", r.Headline)
	}
	findingWith(t, r, doctor.OK, "nothing is waiting to be copied")
	if len(r.Facts.Report.Activity) != 1 || r.Facts.Report.Activity[0].LastChangeTable != "rc_doc.jobs" {
		t.Errorf("status activity = %+v, want the last change to rc_doc.jobs", r.Facts.Report.Activity)
	}
	// The daemon records its activity about once a minute; the first slot is written soon
	// after streaming starts.
	if !pollUntil(t, 90*time.Second, func() bool {
		rows, err := store.ListActivity(ctx, "doc", engine.TargetID("dst"), time.Now().Add(-time.Hour))
		return err == nil && len(rows) > 0
	}) {
		t.Error("no activity recorded in the state store")
	}

	// 3. No daemon.
	stop()
	r = doctor.Run(ctx, cfg, store, []string{"doc"}, doctor.Options{Timeout: 10 * time.Second})[0]
	if r.Verdict != doctor.Problem || r.Headline != "PROBLEM: no replicare daemon is running this sync." {
		t.Errorf("without a daemon: verdict %s, headline %q", r.Verdict, r.Headline)
	}
}

func findingWith(t *testing.T, r doctor.Report, level doctor.Level, text string) {
	t.Helper()
	for _, f := range r.Findings {
		if f.Level == level && strings.Contains(f.Text, text) {
			return
		}
	}
	t.Errorf("no %s finding with %q in %+v", level, text, r.Findings)
}
