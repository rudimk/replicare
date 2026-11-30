package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// TestRestartSkipsCaptureInPlace: a second install over tables whose capture is already
// right touches none of them (one catalog read instead of about ten round trips each),
// and a third, after four tables' capture was damaged in four different ways, repairs
// exactly those four, after which changes on them are captured again. The same for a
// cluster member's capture.
func TestRestartSkipsCaptureInPlace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	src := captureSource(t, ctx)
	var ddl []string
	var refs []engine.TableRef
	for i := 0; i < 30; i++ {
		ddl = append(ddl, fmt.Sprintf("CREATE TABLE rc_it.t%d (id int PRIMARY KEY, v text)", i))
		refs = append(refs, engine.TableRef{Schema: "rc_it", Name: fmt.Sprintf("t%d", i)})
	}
	setupSourceTables(t, ctx, src, ddl...)
	installs := func(f func() error) int64 {
		t.Helper()
		before := installOneCalls.Load()
		if err := f(); err != nil {
			t.Fatal(err)
		}
		return installOneCalls.Load() - before
	}
	install := func() error { return src.InstallCapture(ctx, refs) }

	if n := installs(install); n != 30 {
		t.Fatalf("first install: %d tables installed, want 30", n)
	}
	if n := installs(install); n != 0 {
		t.Fatalf("second install: %d tables touched, want 0", n)
	}

	relID := func(name string) int {
		var id int
		if err := src.conn.QueryRow(ctx, "SELECT rel_id FROM replicare.captured WHERE table_name = $1", name).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	mustExec(t, ctx, src.conn, fmt.Sprintf("ALTER TABLE rc_it.t1 DISABLE TRIGGER replicare_trg_%d", relID("t1")))
	mustExec(t, ctx, src.conn, fmt.Sprintf(`CREATE OR REPLACE FUNCTION replicare.tf_%d() RETURNS trigger
		LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $rc$ BEGIN RETURN NULL; END; $rc$`, relID("t2")))
	mustExec(t, ctx, src.conn, fmt.Sprintf("ALTER TABLE replicare.delta_%d RESET (autovacuum_vacuum_threshold)", relID("t3")))
	mustExec(t, ctx, src.conn, fmt.Sprintf("DROP TABLE replicare.track_%d", relID("t4")))
	if n := installs(install); n != 4 {
		t.Fatalf("after damaging 4 tables: %d tables repaired, want 4", n)
	}
	if n := installs(install); n != 0 {
		t.Fatalf("after the repair: %d tables touched, want 0", n)
	}
	for _, tbl := range []string{"t1", "t2"} {
		mustExec(t, ctx, src.conn, fmt.Sprintf("INSERT INTO rc_it.%s VALUES (1, 'x')", tbl))
		if n := deltaCount(t, ctx, src, relID(tbl)); n != 1 {
			t.Errorf("%s: %d changes captured after the repair, want 1", tbl, n)
		}
	}

	origin := func() error { return src.InstallOriginCapture(ctx, refs, "node-a") }
	if n := installs(origin); n != 30 {
		t.Fatalf("switching to cluster capture: %d tables installed, want 30", n)
	}
	if n := installs(origin); n != 0 {
		t.Fatalf("cluster capture again: %d tables touched, want 0", n)
	}
}
