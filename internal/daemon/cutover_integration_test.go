package daemon

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/cutover"
	"github.com/rudimk/replicare/internal/engine"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

// cutoverConfigYAML is the harness config with the way back: the target database is also
// a source ("new"), and the source database also a target ("old").
func cutoverConfigYAML(syncs string) string {
	pg := func(host, port, db string) string {
		return fmt.Sprintf("{ host: %s, port: %s, database: %s, user: %s, password: %s, sslmode: disable }",
			envd(host, "127.0.0.1"), port, db, envd("RC_USER", "postgres"), envd("RC_PASSWORD", "postgres"))
	}
	src := pg("RC_SRC_HOST", envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	dst := pg("RC_DST_HOST", envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	return fmt.Sprintf(`
logging: { level: warn, format: text }
state_store: { engine: postgres, postgres: %s }
sources:
  src: { engine: postgres, postgres: %s }
  new: { engine: postgres, postgres: %s }
targets:
  dst: { engine: postgres, postgres: %s }
  old: { engine: postgres, postgres: %s }
%s`, dst, src, dst, dst, src, syncs)
}

// TestCutoverCheckIntegration: a sync that has copied and streams, with a way back set
// up but not started. The check finds every table streaming and nothing waiting, the
// target trigger replicare switched off (with the command that switches it back on), the
// counter behind the copied ids, the way back's capture not installed, and is ready once
// the target's index is built again. With the daemon stopped it is not ready. Installing
// the way back's capture and bringing the counter up clear those items. Nothing it reads
// changes the databases: the counter and the capture stay as they were until changed
// on purpose.
func TestCutoverCheckIntegration(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), daemonTestBudget)
	defer cancel()
	src := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer src.Close(context.Background())
	tgt := dial(t, ctx, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	defer tgt.Close(context.Background())
	for _, c := range []string{"src", "tgt"} {
		conn := src
		if c == "tgt" {
			conn = tgt
		}
		mustExec(t, ctx, conn, "DROP SCHEMA IF EXISTS replicare CASCADE")
		mustExec(t, ctx, conn, "DROP SCHEMA IF EXISTS rc_cut CASCADE")
		mustExec(t, ctx, conn, "CREATE SCHEMA rc_cut")
		mustExec(t, ctx, conn, "CREATE TABLE rc_cut.items (id serial PRIMARY KEY, v text)")
	}
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	mustExec(t, ctx, src, "INSERT INTO rc_cut.items (v) SELECT 'v'||g FROM generate_series(1, 500) g")
	mustExec(t, ctx, tgt, "CREATE INDEX items_v ON rc_cut.items (v)")
	mustExec(t, ctx, tgt, "CREATE FUNCTION rc_cut.stamp() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$")
	mustExec(t, ctx, tgt, "CREATE TRIGGER stamp_always BEFORE INSERT ON rc_cut.items FOR EACH ROW EXECUTE PROCEDURE rc_cut.stamp()")
	mustExec(t, ctx, tgt, "ALTER TABLE rc_cut.items ENABLE ALWAYS TRIGGER stamp_always")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS rc_cut CASCADE")
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS replicare CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS rc_cut CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS replicare CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	})

	cfgPath := writeConfig(t, cutoverConfigYAML(`
syncs:
  - name: forward
    source: src
    targets: [dst]
    include: ["rc_cut.*"]
    tuning: { drain_interval: 100ms }
    check: { enabled: false }
  - name: back
    source: new
    targets: [old]
    include: ["rc_cut.*"]
    enabled: false
    skip_initial_copy: { enabled: true }
`))
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	store := statepg.New(cfg.StateStore.Conn.ConnConfig())
	d, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- d.Run(runCtx) }()
	stopped := false
	stopDaemon := func() {
		if stopped {
			return
		}
		stopped = true
		stop()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Fatal("daemon did not stop")
		}
	}
	defer stopDaemon()

	if !pollUntil(t, copyTimeout, func() bool { return count(t, ctx, tgt, "rc_cut.items") == 500 }) {
		t.Fatal("initial copy did not finish")
	}
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close(context.Background()) }()

	check := func() (cutover.Report, string) {
		f := cutover.Collect(ctx, cfg, store, "forward", "replicare.yml", cutover.Options{Timeout: 10 * time.Second})
		r := cutover.Judge(f)
		var b bytes.Buffer
		cutover.Render(&b, []cutover.Report{r})
		return r, b.String()
	}
	var r cutover.Report
	var text string
	if !pollUntil(t, convergeTimeout, func() bool { r, text = check(); return r.Ready }) {
		t.Fatalf("never ready:\n%s", text)
	}
	for _, want := range []string{
		"READY to cut over to dst: nothing to wait for; 4 steps of the cutover left to do",
		"OK    a daemon is running this sync (replicare/lock/forward)",
		"OK    capture is in place on the source for the 1 table the sync reads",
		"OK    the 1 table is streaming",
		"OK    no changes are waiting to be copied",
		"NOTE  the regular check is off for this target",
		"replicare verify replicare.yml --sync forward",
		"TODO  1 of the target's own triggers is switched off while the sync runs",
		"rc_cut.items: stamp_always",
		"replicare triggers restore replicare.yml --sync forward --target dst",
		"TODO  1 counter is behind the data on the target",
		"rc_cut.items.id: next 1, largest 500",
		"replicare reseed-sequences replicare.yml --sync forward --target dst",
		"TODO  the way back, sync back, has capture on 0 of 1 table on dst",
		"replicare capture install replicare.yml --sync back",
		"replicare capture remove replicare.yml --sync forward",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("check lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "indexes replicare took down") {
		t.Errorf("index still listed as not built once ready:\n%s", text)
	}
	if n := count(t, ctx, tgt, "pg_namespace WHERE nspname = 'replicare'"); n != 0 {
		t.Errorf("the check created the replicare schema on the target")
	}
	var last int64
	if err := tgt.QueryRow(ctx, "SELECT last_value FROM rc_cut.items_id_seq").Scan(&last); err != nil || last != 1 {
		t.Errorf("the check moved the target's counter: last_value %d (%v)", last, err)
	}

	// Without a daemon: not ready.
	stopDaemon()
	r, text = check()
	if r.Ready || !strings.Contains(text, "WAIT  no replicare daemon is running this sync") {
		t.Errorf("without a daemon:\n%s", text)
	}

	// The way back's capture installed and the counter brought up clear their items.
	eng, err := engine.Get("postgres")
	if err != nil {
		t.Fatal(err)
	}
	back, err := eng.NewSource(cfg.Sources["new"].Conn.ConnConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := back.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := back.InstallCapture(ctx, []engine.TableRef{{Schema: "rc_cut", Name: "items"}}); err != nil {
		t.Fatal(err)
	}
	_ = back.Close(ctx)
	mustExec(t, ctx, tgt, "SELECT setval('rc_cut.items_id_seq', 500)")
	_, text = check()
	for _, want := range []string{
		"OK    the way back, sync back, has its capture installed on dst",
		"OK    the 1 counter on the target is ahead of the data",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("after capture install and reseed, check lacks %q:\n%s", want, text)
		}
	}
}
