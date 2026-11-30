package daemon

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/bundle"
	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/state"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

// TestSupportBundleIntegration: a bundle of a streaming sync holds the README, the
// version, the config, doctor's report, the status and state views and the recent
// events, and none of what must not be shared: the databases' passwords, a key value
// in a database error, keys in a drift message, or the statement of a session waiting for
// a lock (doctor lists it). Events older than --since are left out.
func TestSupportBundleIntegration(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), daemonTestBudget)
	defer cancel()
	src := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer src.Close(context.Background())
	tgt := dial(t, ctx, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	defer tgt.Close(context.Background())
	for i := range 2 {
		conn := src
		if i == 1 {
			conn = tgt
		}
		mustExec(t, ctx, conn, "DROP SCHEMA IF EXISTS rc_bundle CASCADE")
		mustExec(t, ctx, conn, "CREATE SCHEMA rc_bundle")
		mustExec(t, ctx, conn, "CREATE TABLE rc_bundle.items (id int PRIMARY KEY, v text)")
	}
	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS replicare CASCADE")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	mustExec(t, ctx, src, "INSERT INTO rc_bundle.items SELECT g, 'v' FROM generate_series(1, 100) g")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS rc_bundle CASCADE")
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS replicare CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS rc_bundle CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	})

	raw := harnessConfigYAML(`
syncs:
  - name: bundled
    source: src
    targets: [dst]
    include: ["rc_bundle.*"]
    tuning: { drain_interval: 100ms }
    check: { enabled: false }
`)
	cfgPath := writeConfig(t, raw)
	cfg, err := config.Load(cfgPath)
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
	defer func() {
		stop()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("daemon did not stop")
		}
	}()
	if !pollUntil(t, copyTimeout, func() bool { return count(t, ctx, tgt, "rc_bundle.items") == 100 }) {
		t.Fatal("initial copy did not finish")
	}

	store := statepg.New(cfg.StateStore.Conn.ConnConfig())
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	now := time.Now()
	table := engine.TableRef{Schema: "rc_bundle", Name: "items"}
	for _, e := range []state.Event{
		{Sync: "bundled", Target: "dst", Table: table, Level: "ERROR", Event: "stream.pass_error",
			Message: `apply: ERROR: duplicate key value violates unique constraint "u" DETAIL: Key (email)=(private@example.com) already exists.`},
		{Sync: "bundled", Target: "dst", Table: table, Level: "ERROR", Event: "check.drift",
			Message: "2 rows missing on the target; for example keys (4242), (4343)"},
	} {
		if err := store.RecordEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
	}

	// A session waiting for a lock, with a value in its statement.
	app := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer app.Close(context.Background())
	waiter := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer waiter.Close(context.Background())
	mustExec(t, ctx, app, "BEGIN")
	mustExec(t, ctx, app, "LOCK TABLE rc_bundle.items IN ACCESS EXCLUSIVE MODE")
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		_, _ = waiter.Exec(ctx, "SELECT * FROM rc_bundle.items WHERE v = 'card-4111111111111111'")
	}()
	time.Sleep(500 * time.Millisecond)

	var buf bytes.Buffer
	files, err := bundle.Write(ctx, &buf, cfg, []byte(raw), store, bundle.Options{
		Syncs: []string{"bundled"}, Since: time.Hour, Now: now.Add(2 * time.Hour), Command: "replicare support-bundle test"})
	mustExec(t, ctx, app, "ROLLBACK")
	<-waited
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 8 {
		t.Errorf("files = %v", files)
	}

	got := untar(t, &buf)
	for _, want := range []string{"README.txt", "version.txt", "config.yml", "syncs/bundled/doctor.txt", "syncs/bundled/doctor.json",
		"syncs/bundled/status.json", "syncs/bundled/state.json", "syncs/bundled/events.json"} {
		if _, ok := got[want]; !ok {
			t.Errorf("bundle lacks %s (has %v)", want, keys(got))
		}
	}
	all := strings.Join(values(got), "\n")
	if pw := envd("RC_PASSWORD", "postgres"); strings.Contains(got["config.yml"], "password: "+pw) || !strings.Contains(got["config.yml"], `password: "<redacted>"`) {
		t.Errorf("config.yml keeps the password:\n%s", got["config.yml"])
	}
	for _, secret := range []string{"private@example.com", "4242", "card-4111111111111111"} {
		if strings.Contains(all, secret) {
			t.Errorf("bundle holds %q", secret)
		}
	}
	if !strings.Contains(got["syncs/bundled/doctor.txt"], "<redacted>") {
		t.Errorf("doctor.txt does not show the waiting session's statement as redacted:\n%s", got["syncs/bundled/doctor.txt"])
	}
	// Events: Now is two hours on and --since one hour, so the two recorded now are out.
	var events []map[string]any
	if err := json.Unmarshal([]byte(got["syncs/bundled/events.json"]), &events); err != nil || len(events) != 0 {
		t.Errorf("events = %v (%v), want none older than --since", events, err)
	}

	// Within --since they are in, with the values taken out.
	buf.Reset()
	if _, err := bundle.Write(ctx, &buf, cfg, []byte(raw), store, bundle.Options{Syncs: []string{"bundled"}, Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
	got = untar(t, &buf)
	ev := got["syncs/bundled/events.json"]
	for _, want := range []string{`Key (email)=(<redacted>) already exists`, `for example keys <redacted>`} {
		if !strings.Contains(ev, want) {
			t.Errorf("events.json lacks %q:\n%s", want, ev)
		}
	}
	if all := strings.Join(values(got), "\n"); strings.Contains(all, "private@example.com") || strings.Contains(all, "4242") {
		t.Error("bundle holds a key value")
	}
}

func untar(t *testing.T, r io.Reader) map[string]string {
	t.Helper()
	got := map[string]string{}
	gz, err := gzip.NewReader(r)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeDir {
			continue
		}
		data, _ := io.ReadAll(tr)
		got[h.Name[strings.Index(h.Name, "/")+1:]] = string(data)
	}
}

func keys(m map[string]string) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func values(m map[string]string) []string {
	var out []string
	for _, v := range m {
		out = append(out, v)
	}
	return out
}
