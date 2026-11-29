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

// capture install on a schema that takes longer than connectTimeout must still finish:
// only connecting and reading the table list are time-limited. It used to run all of it
// under one 30-second limit, which a large schema (820 tables take minutes) never met.
func TestCaptureInstallOutlastsConnectTimeout(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	src, err := pgx.Connect(ctx, fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", user, pass, shost, sport, sdb))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(context.Background())
	const n = 400
	var ddl strings.Builder
	ddl.WriteString("DROP SCHEMA IF EXISTS rc_capslow CASCADE; CREATE SCHEMA rc_capslow;")
	for i := 0; i < n; i++ {
		fmt.Fprintf(&ddl, "CREATE TABLE rc_capslow.t%d (id int PRIMARY KEY);", i)
	}
	if _, err := src.Exec(ctx, ddl.String()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = src.Exec(context.Background(), "DROP SCHEMA IF EXISTS rc_capslow CASCADE")
		_, _ = src.Exec(context.Background(), "DROP SCHEMA IF EXISTS replicare CASCADE")
	})

	cfgPath := filepath.Join(t.TempDir(), "c.yml")
	conn := func(h, p, d string) string {
		return fmt.Sprintf("{ host: %s, port: %s, database: %s, user: %s, password: %s, sslmode: disable }", h, p, d, user, pass)
	}
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf(`
sources: { src: { engine: postgres, postgres: %s } }
targets: { dst: { engine: postgres, postgres: %s } }
syncs:
  - name: big
    source: src
    targets: [dst]
    include: ["rc_capslow.*"]
`, conn(shost, sport, sdb), conn(host, port, db))), 0o600); err != nil {
		t.Fatal(err)
	}

	defer func(d time.Duration) { connectTimeout = d }(connectTimeout)
	connectTimeout = 500 * time.Millisecond // far less than installing on 400 tables takes

	var out, errb bytes.Buffer
	start := time.Now()
	code := run([]string{"capture", "install", cfgPath}, &out, &errb)
	took := time.Since(start)
	if code != 0 {
		t.Fatalf("capture install exit %d after %s:\n%s%s", code, took.Round(time.Millisecond), out.String(), errb.String())
	}
	if took < connectTimeout {
		t.Fatalf("install took %s, under the %s limit: the test doesn't prove anything; add tables", took, connectTimeout)
	}
	var installed int
	if err := src.QueryRow(ctx, "SELECT count(*) FROM replicare.captured WHERE schema_name = 'rc_capslow'").Scan(&installed); err != nil || installed != n {
		t.Fatalf("captured %d tables (%v), want %d", installed, err, n)
	}
}
