package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// Locking and per-key ordering of the MySQL cluster capture triggers (CLAUDE.md §6),
// mirroring internal/engine/postgres/mesh_lock_test.go. Each test runs on both harness
// servers: the 5.7 source and the 8.4 target.

var meshCfgs = []struct {
	name string
	cfg  func() engine.ConnConfig
}{{"source", srcCfg}, {"target", tgtCfg}}

// meshNode connects to one harness server as cluster member "n1" with capture
// installed on rc_it.orders and rc_it.items, and registers cleanup.
func meshNode(t *testing.T, ctx context.Context, cfg engine.ConnConfig) (*Source, []engine.TableRef) {
	t.Helper()
	s := &Source{cfg: cfg}
	if err := s.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	s.EnableClusterReads("n1")
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	mustExec(t, ctx, s.db,
		"DROP DATABASE IF EXISTS replicare",
		"DROP DATABASE IF EXISTS rc_it",
		"CREATE DATABASE rc_it",
		"CREATE TABLE rc_it.orders (id INT PRIMARY KEY, note VARCHAR(50)) ENGINE=InnoDB",
		"CREATE TABLE rc_it.items (id INT PRIMARY KEY, note VARCHAR(50)) ENGINE=InnoDB",
	)
	t.Cleanup(func() {
		_, _ = s.db.Exec("DROP DATABASE IF EXISTS rc_it")
		_, _ = s.db.Exec("DROP DATABASE IF EXISTS replicare")
	})
	refs := []engine.TableRef{{Schema: "rc_it", Name: "orders"}, {Schema: "rc_it", Name: "items"}}
	if err := s.InstallOriginCapture(ctx, refs, "n1"); err != nil {
		t.Fatalf("InstallOriginCapture: %v", err)
	}
	return s, refs
}

// appTx opens an application session with a 2s row-lock wait and starts a transaction
// on it, so a wait fails the test instead of hanging it.
func appTx(t *testing.T, ctx context.Context, cfg engine.ConnConfig) *sql.Conn {
	t.Helper()
	s := &Source{cfg: cfg}
	if err := s.Connect(ctx); err != nil {
		t.Fatalf("connect app: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	c, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatalf("pin app conn: %v", err)
	}
	t.Cleanup(func() {
		_, _ = c.ExecContext(context.Background(), "ROLLBACK")
		_ = c.Close()
	})
	for _, q := range []string{"SET SESSION innodb_lock_wait_timeout = 2", "SET SESSION lock_wait_timeout = 2", "BEGIN"} {
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatalf("app %q: %v", q, err)
		}
	}
	return c
}

func connExec(t *testing.T, ctx context.Context, c *sql.Conn, q string) {
	t.Helper()
	if _, err := c.ExecContext(ctx, q); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

// meshSink is replicare's apply connection into the same member ("n1").
func meshSink(t *testing.T, ctx context.Context, cfg engine.ConnConfig) *Sink {
	t.Helper()
	sink := &Sink{cfg: cfg}
	if err := sink.Connect(ctx); err != nil {
		t.Fatalf("connect sink: %v", err)
	}
	sink.EnableOriginMarking("n1")
	t.Cleanup(func() { _ = sink.Close(context.Background()) })
	return sink
}

func readFloor(t *testing.T, ctx context.Context, s *Source) (int64, int) {
	t.Helper()
	var p int64
	var l int
	if err := s.db.QueryRowContext(ctx, hlcFloorSQL).Scan(&p, &l); err != nil {
		t.Fatalf("read hlc_state: %v", err)
	}
	return p, l
}

// TestMeshConcurrentWritersDoNotBlock proves that application transactions on a MySQL
// cluster member do not serialise on a node-wide row: two transactions each write
// captured tables and stay open, and neither waits on the other. replicare's apply
// into the same node, with both still open, does not wait on them either.
func TestMeshConcurrentWritersDoNotBlock(t *testing.T) {
	if !integration(t) {
		return
	}
	for _, m := range meshCfgs {
		t.Run(m.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			s, refs := meshNode(t, ctx, m.cfg())
			ref := refs[0]

			a := appTx(t, ctx, m.cfg())
			b := appTx(t, ctx, m.cfg())
			connExec(t, ctx, a, "INSERT INTO rc_it.orders VALUES (1, 'a')")
			connExec(t, ctx, b, "INSERT INTO rc_it.orders VALUES (2, 'b')")
			connExec(t, ctx, b, "INSERT INTO rc_it.items VALUES (2, 'b')")
			connExec(t, ctx, a, "INSERT INTO rc_it.items VALUES (1, 'a')")
			connExec(t, ctx, a, "UPDATE rc_it.orders SET note = 'a2' WHERE id = 1")
			connExec(t, ctx, b, "DELETE FROM rc_it.items WHERE id = 2")

			sink := meshSink(t, ctx, m.cfg())
			mustExec(t, ctx, sink.db, "SET SESSION innodb_lock_wait_timeout = 2")
			future := time.Now().Add(time.Hour).UnixMilli()
			applyVersioned(t, ctx, sink, ref, []string{"id", "note"}, fmt.Sprintf("3\tpeer\t%d\t0\tn2\t0\n", future))

			connExec(t, ctx, a, "COMMIT")
			connExec(t, ctx, b, "COMMIT")
			for _, k := range []int{1, 2} {
				r, ok := readRegister(t, ctx, s, ref, "id", k)
				if !ok || r.node != "n1" || r.deleted {
					t.Errorf("register orders[%d] = %+v ok=%v, want alive node n1", k, r, ok)
				}
			}
			if r, ok := readRegister(t, ctx, s, refs[1], "id", 2); !ok || !r.deleted {
				t.Errorf("register items[2] = %+v ok=%v, want tombstone", r, ok)
			}
			if r, ok := readRegister(t, ctx, s, ref, "id", 3); !ok || r.node != "n2" || r.phys != future {
				t.Errorf("register orders[3] = %+v ok=%v, want the applied peer version", r, ok)
			}
		})
	}
}

// TestMeshLocalWriteBeatsEarlierVersionsOfKey proves the per-key guarantee on MySQL: a
// local write's version beats every version the key held before (an earlier local
// write in the same millisecond, a version above the wall clock, or a peer's version
// applied by replicare), and an applied peer version raises the floor.
func TestMeshLocalWriteBeatsEarlierVersionsOfKey(t *testing.T) {
	if !integration(t) {
		return
	}
	for _, m := range meshCfgs {
		t.Run(m.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			s, refs := meshNode(t, ctx, m.cfg())
			ref := refs[0]
			reg := captureRef(registerTableName(ref))

			mustExec(t, ctx, s.db, "INSERT INTO rc_it.orders VALUES (1, 'v0')")
			prev, _ := readRegister(t, ctx, s, ref, "id", 1)
			for i := 1; i <= 20; i++ {
				mustExec(t, ctx, s.db, fmt.Sprintf("UPDATE rc_it.orders SET note = 'v%d' WHERE id = 1", i))
				cur, _ := readRegister(t, ctx, s, ref, "id", 1)
				if !mysqlVersionGreater(cur, prev) {
					t.Fatalf("write %d: version %+v does not beat the previous %+v", i, cur, prev)
				}
				prev = cur
			}

			future := time.Now().Add(time.Hour).UnixMilli()
			mustExec(t, ctx, s.db, fmt.Sprintf("UPDATE %s SET rc_hlc_phys = %d, rc_hlc_log = 5 WHERE id = 1", reg, future))
			mustExec(t, ctx, s.db, "UPDATE rc_it.orders SET note = 'after-step-back' WHERE id = 1")
			if r, _ := readRegister(t, ctx, s, ref, "id", 1); r.phys != future || r.log != 6 || r.node != "n1" || r.deleted {
				t.Errorf("after a clock step back: register[1] = %+v, want (%d, 6, n1) alive", r, future)
			}
			mustExec(t, ctx, s.db, "DELETE FROM rc_it.orders WHERE id = 1")
			if r, _ := readRegister(t, ctx, s, ref, "id", 1); r.phys != future || r.log != 7 || !r.deleted {
				t.Errorf("delete after a clock step back: register[1] = %+v, want (%d, 7) tombstone", r, future)
			}

			sink := meshSink(t, ctx, m.cfg())
			peer := time.Now().Add(2 * time.Hour).UnixMilli()
			applyVersioned(t, ctx, sink, ref, []string{"id", "note"}, fmt.Sprintf("5\tpeer\t%d\t3\tzz\t0\n", peer))
			if p, l := readFloor(t, ctx, s); p != peer || l != 3 {
				t.Errorf("after apply: floor = (%d, %d), want (%d, 3)", p, l, peer)
			}
			mustExec(t, ctx, s.db, "UPDATE rc_it.orders SET note = 'local' WHERE id = 5")
			if r, _ := readRegister(t, ctx, s, ref, "id", 5); r.phys != peer || r.log != 4 || r.node != "n1" {
				t.Errorf("local write after a peer's: register[5] = %+v, want (%d, 4, n1)", r, peer)
			}
			mustExec(t, ctx, s.db, "INSERT INTO rc_it.orders VALUES (6, 'other')")
			if r, _ := readRegister(t, ctx, s, ref, "id", 6); !mysqlVersionGreater(r, mysqlRegRow{phys: peer, log: 3}) {
				t.Errorf("write of another key after the apply: register[6] = %+v, want above (%d, 3)", r, peer)
			}
			applyVersioned(t, ctx, sink, ref, []string{"id", "note"}, "7\told\t1000\t0\tzz\t0\n")
			if p, l := readFloor(t, ctx, s); p != peer || l != 3 {
				t.Errorf("an older apply moved the floor: (%d, %d), want (%d, 3)", p, l, peer)
			}
		})
	}
}

// TestMeshTombstoneGCRaisesFloor proves that removing a tombstone keeps a re-created
// key above its own delete on MySQL: the GC raises the floor to the version it removes.
func TestMeshTombstoneGCRaisesFloor(t *testing.T) {
	if !integration(t) {
		return
	}
	for _, m := range meshCfgs {
		t.Run(m.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			s, refs := meshNode(t, ctx, m.cfg())
			ref := refs[0]
			reg := captureRef(registerTableName(ref))

			mustExec(t, ctx, s.db, "INSERT INTO rc_it.orders VALUES (1, 'a')")
			mustExec(t, ctx, s.db, "DELETE FROM rc_it.orders WHERE id = 1")
			future := time.Now().Add(time.Hour).UnixMilli()
			mustExec(t, ctx, s.db, fmt.Sprintf("UPDATE %s SET rc_hlc_phys = %d, rc_hlc_log = 2 WHERE id = 1", reg, future))
			relID, _, ok, err := s.lookupRegistry(ctx, ref)
			if err != nil || !ok {
				t.Fatalf("lookupRegistry: ok=%v err=%v", ok, err)
			}
			mustExec(t, ctx, s.db, "DELETE FROM "+captureRef(deltaTableName(relID)))

			if n, err := s.GCTombstones(ctx, ref); err != nil || n != 1 {
				t.Fatalf("GCTombstones = %d, %v; want 1, nil", n, err)
			}
			if _, ok := readRegister(t, ctx, s, ref, "id", 1); ok {
				t.Fatalf("tombstone not removed")
			}
			if p, l := readFloor(t, ctx, s); p != future || l != 2 {
				t.Errorf("floor after GC = (%d, %d), want (%d, 2)", p, l, future)
			}
			mustExec(t, ctx, s.db, "INSERT INTO rc_it.orders VALUES (1, 'again')")
			if r, _ := readRegister(t, ctx, s, ref, "id", 1); !mysqlVersionGreater(r, mysqlRegRow{phys: future, log: 2}) || r.deleted {
				t.Errorf("re-created key: register[1] = %+v, want alive above (%d, 2)", r, future)
			}
			if n, err := s.GCTombstones(ctx, ref); err != nil || n != 0 {
				t.Errorf("second GCTombstones = %d, %v; want 0, nil", n, err)
			}
		})
	}
}
