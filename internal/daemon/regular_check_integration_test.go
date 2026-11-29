package daemon

import (
	"context"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/observability/live"
)

// TestRegularCheckIntegration: the regular check is on by default. Once the sync has
// copied and caught up, every table is compared with the source and recorded as
// matching; then rows changed behind replicare's back on the target (one deleted, one
// altered, one added) are found on the next comparison, queued on the source, written
// again by streaming, and the table is recorded as matching again. A restart carries on
// from the recorded state instead of starting over.
func TestRegularCheckIntegration(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), daemonTestBudget)
	defer cancel()
	old, oldWait := skipCheckOptions, checkRepairWait
	skipCheckOptions = live.VerifyOptions{ChunkRows: 50, Pause: -1, RecheckAfter: time.Second}
	checkRepairWait = time.Second
	t.Cleanup(func() { skipCheckOptions, checkRepairWait = old, oldWait })

	src := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer src.Close(context.Background())
	tgt := dial(t, ctx, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	defer tgt.Close(context.Background())

	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS rc_rc CASCADE")
	mustExec(t, ctx, src, "CREATE SCHEMA rc_rc")
	mustExec(t, ctx, src, "CREATE TABLE rc_rc.parents (id int PRIMARY KEY, name text)")
	mustExec(t, ctx, src, "CREATE TABLE rc_rc.items (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES rc_rc.parents(id), v text)")
	mustExec(t, ctx, src, "INSERT INTO rc_rc.parents SELECT g, 'p'||g FROM generate_series(1,40) g")
	mustExec(t, ctx, src, "INSERT INTO rc_rc.items SELECT g, 1 + g % 40, 'v'||g FROM generate_series(1,400) g")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS rc_rc CASCADE")
	mustExec(t, ctx, tgt, "CREATE SCHEMA rc_rc")
	mustExec(t, ctx, tgt, "CREATE TABLE rc_rc.parents (id int PRIMARY KEY, name text)")
	mustExec(t, ctx, tgt, "CREATE TABLE rc_rc.items (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES rc_rc.parents(id), v text)")
	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS replicare CASCADE")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS rc_rc CASCADE")
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS replicare CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS rc_rc CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	})

	// No check: block at all, so this is the default; only the interval is shortened.
	cfg, err := config.Load(writeConfig(t, harnessConfigYAML(`
syncs:
  - name: rc
    source: src
    targets: [dst]
    include: ["rc_rc.*"]
    tuning: { drain_interval: 100ms }
    check: { interval: 3s }
`)))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	run := func() (stop func()) {
		d, err := New(cfg, nil)
		if err != nil {
			t.Fatalf("new daemon: %v", err)
		}
		runCtx, cancelRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- d.Run(runCtx) }()
		return func() {
			cancelRun()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("daemon Run returned %v", err)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("daemon did not stop within 15s")
			}
		}
	}
	stop := run()

	okBoth := func() bool {
		return count(t, ctx, tgt, "replicare_state.table_checks WHERE sync = 'rc' AND result = 'ok' AND confirmed_at IS NOT NULL") == 2
	}
	if !pollUntil(t, convergeTimeout, okBoth) {
		t.Fatalf("tables recorded as matching: %d, want 2", count(t, ctx, tgt, "replicare_state.table_checks WHERE sync = 'rc' AND result = 'ok'"))
	}
	if !pollUntil(t, convergeTimeout, func() bool {
		return count(t, ctx, tgt, "replicare_state.events WHERE sync = 'rc' AND event = 'check.round_done'") >= 1
	}) {
		t.Fatal("no check.round_done event once every table matched")
	}

	// Change the target behind replicare's back.
	mustExec(t, ctx, tgt, "DELETE FROM rc_rc.items WHERE id = 7")
	mustExec(t, ctx, tgt, "UPDATE rc_rc.items SET v = 'tampered' WHERE id = 8")
	mustExec(t, ctx, tgt, "INSERT INTO rc_rc.items VALUES (9999, 1, 'extra')")

	if !pollUntil(t, convergeTimeout, func() bool {
		return count(t, ctx, tgt, "replicare_state.events WHERE sync = 'rc' AND event = 'check.repairing' AND table_name = 'items'") >= 1 &&
			count(t, ctx, tgt, "rc_rc.items WHERE id = 7") == 1 &&
			count(t, ctx, tgt, "rc_rc.items WHERE id = 8 AND v = 'v8'") == 1 &&
			count(t, ctx, tgt, "rc_rc.items WHERE id = 9999") == 0
	}) {
		t.Fatalf("tampered rows not repaired: repairing events %d, row 7 %d, row 8 fixed %d, extra row %d",
			count(t, ctx, tgt, "replicare_state.events WHERE sync = 'rc' AND event = 'check.repairing'"),
			count(t, ctx, tgt, "rc_rc.items WHERE id = 7"),
			count(t, ctx, tgt, "rc_rc.items WHERE id = 8 AND v = 'v8'"),
			count(t, ctx, tgt, "rc_rc.items WHERE id = 9999"))
	}
	if !pollUntil(t, convergeTimeout, func() bool {
		return count(t, ctx, tgt, "replicare_state.events WHERE sync = 'rc' AND event = 'check.ok' AND table_name = 'items'") >= 1 &&
			count(t, ctx, tgt, "replicare_state.table_checks WHERE sync = 'rc' AND table_name = 'items' AND result = 'ok'") == 1
	}) {
		t.Fatal("items not recorded as matching again after the repair")
	}
	if n := count(t, ctx, tgt, "replicare_state.events WHERE sync = 'rc' AND event = 'check.drift'"); n != 0 {
		t.Errorf("check.drift events = %d, want 0 (repaired, not reported)", n)
	}
	stop()

	// A restart reads where each table stands: nothing is recorded as never checked.
	var before time.Time
	if err := tgt.QueryRow(ctx, "SELECT min(confirmed_at) FROM replicare_state.table_checks WHERE sync = 'rc'").Scan(&before); err != nil {
		t.Fatal(err)
	}
	stop = run()
	if !pollUntil(t, convergeTimeout, func() bool {
		var after time.Time
		_ = tgt.QueryRow(ctx, "SELECT min(confirmed_at) FROM replicare_state.table_checks WHERE sync = 'rc'").Scan(&after)
		return after.After(before)
	}) {
		t.Error("after a restart the tables were not compared again on their interval")
	}
	stop()
}

// TestRegularCheckOffByConfig: check: { enabled: false } turns it off.
func TestRegularCheckOffByConfig(t *testing.T) {
	cfg := &config.Config{
		Targets: map[string]*config.Endpoint{"dst": {Engine: "postgres"}, "r": {Engine: "redis"}},
	}
	on, off := true, false
	if !cfg.ChecksRegularly(&config.Sync{}, "dst") {
		t.Error("unset: want on for a postgres target")
	}
	if cfg.ChecksRegularly(&config.Sync{Check: config.Check{Enabled: &off}}, "dst") {
		t.Error("enabled: false: want off")
	}
	if !cfg.ChecksRegularly(&config.Sync{Check: config.Check{Enabled: &on}}, "dst") {
		t.Error("enabled: true: want on")
	}
	if cfg.ChecksRegularly(&config.Sync{}, "r") {
		t.Error("redis target: want off")
	}
}
