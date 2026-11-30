package daemon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/config"
)

// TestCopyPoolClosesOnceStreaming: the copy pool's connections are open only while
// there is something to copy. Once the sync streams, no replicare/worker session is
// left on the source or the target, and rows still stream; a restart with everything
// copied never opens them. With apply_concurrency 2 they stay, since streaming applies
// over them.
func TestCopyPoolClosesOnceStreaming(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), daemonTestBudget)
	defer cancel()
	src := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer src.Close(context.Background())
	tgt := dial(t, ctx, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	defer tgt.Close(context.Background())
	for _, c := range [2]string{"src", "tgt"} {
		conn := src
		if c == "tgt" {
			conn = tgt
		}
		mustExec(t, ctx, conn, "DROP SCHEMA IF EXISTS rc_pool CASCADE")
		mustExec(t, ctx, conn, "CREATE SCHEMA rc_pool")
		mustExec(t, ctx, conn, "CREATE TABLE rc_pool.items (id int PRIMARY KEY, v text)")
	}
	mustExec(t, ctx, src, "INSERT INTO rc_pool.items SELECT g, 'v' FROM generate_series(1, 2000) g")
	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS replicare CASCADE")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS rc_pool CASCADE")
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS replicare CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS rc_pool CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	})

	workers := func() int {
		return count(t, ctx, src, "pg_stat_activity WHERE application_name LIKE 'replicare/worker/pool/%'") +
			count(t, ctx, tgt, "pg_stat_activity WHERE application_name LIKE 'replicare/worker/pool/%'")
	}
	run := func(applyConcurrency int) func() {
		cfg, err := config.Load(writeConfig(t, harnessConfigYAML(fmt.Sprintf(`
syncs:
  - name: pool
    source: src
    targets: [dst]
    include: ["rc_pool.*"]
    tuning: { drain_interval: 100ms, apply_concurrency: %d }
    check: { enabled: false }
`, applyConcurrency))))
		if err != nil {
			t.Fatal(err)
		}
		d, err := New(cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- d.Run(runCtx) }()
		return func() {
			stop()
			select {
			case <-done:
			case <-time.After(15 * time.Second):
				t.Fatal("daemon did not stop")
			}
		}
	}

	stop := run(1)
	if !pollUntil(t, copyTimeout, func() bool { return count(t, ctx, tgt, "rc_pool.items") == 2000 }) {
		t.Fatal("initial copy did not finish")
	}
	mustExec(t, ctx, src, "INSERT INTO rc_pool.items VALUES (5000, 'streamed')")
	if !pollUntil(t, convergeTimeout, func() bool { return count(t, ctx, tgt, "rc_pool.items WHERE id = 5000") == 1 }) {
		t.Fatal("a change made after the copy did not stream")
	}
	if !pollUntil(t, 10*time.Second, func() bool { return workers() == 0 }) {
		t.Errorf("%d copy-pool sessions still open while streaming, want 0", workers())
	}
	stop()

	// A restart with everything copied never opens the pool.
	stop = run(1)
	mustExec(t, ctx, src, "INSERT INTO rc_pool.items VALUES (5001, 'after restart')")
	if !pollUntil(t, convergeTimeout, func() bool { return count(t, ctx, tgt, "rc_pool.items WHERE id = 5001") == 1 }) {
		t.Fatal("a change after the restart did not stream")
	}
	if n := workers(); n != 0 {
		t.Errorf("after a restart with nothing to copy: %d copy-pool sessions, want 0", n)
	}
	stop()

	// apply_concurrency 2: streaming applies over the pool, so it stays open.
	stop = run(2)
	defer stop()
	mustExec(t, ctx, src, "INSERT INTO rc_pool.items VALUES (5002, 'concurrent')")
	if !pollUntil(t, convergeTimeout, func() bool { return count(t, ctx, tgt, "rc_pool.items WHERE id = 5002") == 1 }) {
		t.Fatal("a change with apply_concurrency 2 did not stream")
	}
	if n := workers(); n == 0 {
		t.Error("apply_concurrency 2: no copy-pool sessions, want them kept for applying")
	}
}
