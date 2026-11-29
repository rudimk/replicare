package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// A sync whose live reads are slow must not use up the time of the syncs after it.
// Production: `status` read all syncs under one 30-second limit; the first sync's live
// row counts (820 tables, one of 32 GB) used all of it, and the next sync's state-store
// read failed with "context deadline exceeded", which aborted the whole command.
func TestStatusSlowSyncDoesNotFailTheOthers(t *testing.T) {
	if os.Getenv("REPLICARE_INTEGRATION") != "1" {
		t.Skip("integration test; set REPLICARE_INTEGRATION=1 and run `task harness:up`")
	}
	env := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		return def
	}
	host, port, db := env("RC_DST_HOST", "127.0.0.1"), env("RC_DST_PORT", "5441"), env("RC_DST_DB", "replicare_dst")
	user, pass := env("RC_USER", "postgres"), env("RC_PASSWORD", "postgres")
	shost, sport, sdb := env("RC_SRC_HOST", "127.0.0.1"), env("RC_SRC_PORT", "5440"), env("RC_SRC_DB", "replicare_src")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	dial := func(h, p, d string) *pgx.Conn {
		c, err := pgx.Connect(ctx, fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", user, pass, h, p, d))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		return c
	}
	src, tgt := dial(shost, sport, sdb), dial(host, port, db)
	for _, c := range []*pgx.Conn{src, tgt} {
		for _, q := range []string{
			"DROP SCHEMA IF EXISTS rc_sts1 CASCADE", "DROP SCHEMA IF EXISTS rc_sts2 CASCADE",
			"CREATE SCHEMA rc_sts1", "CREATE SCHEMA rc_sts2",
			"CREATE TABLE rc_sts1.a (id int PRIMARY KEY)", "CREATE TABLE rc_sts1.b (id int PRIMARY KEY)",
			"CREATE TABLE rc_sts1.c (id int PRIMARY KEY)", "CREATE TABLE rc_sts1.d (id int PRIMARY KEY)",
			"CREATE TABLE rc_sts2.t (id int PRIMARY KEY)",
		} {
			if _, err := c.Exec(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	t.Cleanup(func() {
		for _, c := range []*pgx.Conn{src, tgt} {
			_, _ = c.Exec(context.Background(), "DROP SCHEMA IF EXISTS rc_sts1 CASCADE")
			_, _ = c.Exec(context.Background(), "DROP SCHEMA IF EXISTS rc_sts2 CASCADE")
		}
		_, _ = tgt.Exec(context.Background(), "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	})

	cfgPath := filepath.Join(t.TempDir(), "c.yml")
	conn := func(h, p, d string) string {
		return fmt.Sprintf("{ host: %s, port: %s, database: %s, user: %s, password: %s, sslmode: disable }", h, p, d, user, pass)
	}
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf(`
state_store: { engine: postgres, postgres: %s }
sources:
  src: { engine: postgres, postgres: %s }
  gone: { engine: postgres, postgres: { host: 127.0.0.1, port: 1, database: nope, user: x, password: x, sslmode: disable } }
targets: { dst: { engine: postgres, postgres: %s } }
syncs:
  - name: paused
    enabled: false
    source: gone
    targets: [dst]
    include: ["rc_sts2.*"]
  - name: slow
    source: src
    targets: [dst]
    include: ["rc_sts1.*"]
  - name: after
    source: src
    targets: [dst]
    include: ["rc_sts2.*"]
`, conn(host, port, db), conn(shost, sport, sdb), conn(host, port, db))), 0o600); err != nil {
		t.Fatal(err)
	}

	// Every source table of the first sync is locked, so each of its row counts waits
	// until the per-read limit stops it.
	locker := dial(shost, sport, sdb)
	if _, err := locker.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := locker.Exec(ctx, "LOCK TABLE rc_sts1.a, rc_sts1.b, rc_sts1.c, rc_sts1.d IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = locker.Exec(context.Background(), "ROLLBACK") }()

	defer func(d time.Duration) { connectTimeout = d }(connectTimeout)
	connectTimeout = 3 * time.Second // each count is stopped after about 1s; the four take longer than 3s

	var out, errb bytes.Buffer
	start := time.Now()
	code := run([]string{"status", cfgPath}, &out, &errb)
	got := out.String() + errb.String()
	if code != 0 {
		t.Fatalf("status exit %d after %s, want 0:\n%s", code, time.Since(start).Round(time.Millisecond), got)
	}
	if !strings.Contains(got, "sync: slow") || !strings.Contains(got, "sync: after") {
		t.Fatalf("want both syncs reported:\n%s", got)
	}
	if strings.Contains(got, "\n  ERROR: ") || strings.Contains(got, "context deadline exceeded") {
		t.Fatalf("a slow sync failed the others:\n%s", got)
	}
	// The slow sync's own counts each stop at their limit, with the connection kept.
	if !strings.Contains(got, "the connection is still usable") {
		t.Fatalf("want the slow counts stopped by their limit:\n%s", got)
	}
	// A paused sync isn't read at all (its source here doesn't even exist).
	if strings.Contains(got, "sync: paused") || !strings.Contains(errb.String(), "skipped 1 paused sync(s): paused") {
		t.Fatalf("the paused sync should be skipped and named in a note:\n%s", got)
	}
	t.Logf("took %s:\n%s", time.Since(start).Round(time.Millisecond), got)
}
