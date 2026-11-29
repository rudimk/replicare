package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/rudimk/replicare/internal/engine"
)

// Locking and per-key ordering of the cluster capture trigger (CLAUDE.md §6). Each test
// runs on both harness servers: the 9.6 source (the old-source floor) and the 17
// target.

var meshRoles = []string{"source", "target"}

// meshNode connects to one harness server as a cluster member "n1" with capture
// installed on rc_it.orders and rc_it.items, and registers cleanup.
func meshNode(t *testing.T, ctx context.Context, role string) (*Source, []engine.TableRef) {
	t.Helper()
	src := &Source{cfg: harnessConn(t, role)}
	if err := src.Connect(ctx); err != nil {
		t.Fatalf("connect %s: %v", role, err)
	}
	src.EnableClusterReads("n1")
	dropCaptureSchema(t, ctx, src.conn)
	mustExec(t, ctx, src.conn, "DROP SCHEMA IF EXISTS rc_it CASCADE")
	mustExec(t, ctx, src.conn, "CREATE SCHEMA rc_it")
	mustExec(t, ctx, src.conn, "CREATE TABLE rc_it.orders (id int PRIMARY KEY, note text)")
	mustExec(t, ctx, src.conn, "CREATE TABLE rc_it.items (id int PRIMARY KEY, note text)")
	t.Cleanup(func() {
		bg := context.Background()
		dropCaptureSchema(t, bg, src.conn)
		_, _ = src.conn.Exec(bg, "DROP SCHEMA IF EXISTS rc_it CASCADE")
		_ = src.Close(bg)
	})
	refs := []engine.TableRef{{Schema: "rc_it", Name: "orders"}, {Schema: "rc_it", Name: "items"}}
	if err := src.InstallOriginCapture(ctx, refs, "n1"); err != nil {
		t.Fatalf("InstallOriginCapture: %v", err)
	}
	return src, refs
}

// appConn opens a plain extra connection to a harness server, standing in for an
// application session.
func appConn(t *testing.T, ctx context.Context, role string) *pgx.Conn {
	t.Helper()
	s := &Source{cfg: harnessConn(t, role)}
	if err := s.Connect(ctx); err != nil {
		t.Fatalf("connect app %s: %v", role, err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s.conn
}

// meshSink is replicare's apply connection into the same member ("n1").
func meshSink(t *testing.T, ctx context.Context, role string) *Sink {
	t.Helper()
	sink := &Sink{cfg: harnessConn(t, role)}
	if err := sink.Connect(ctx); err != nil {
		t.Fatalf("connect sink %s: %v", role, err)
	}
	sink.EnableOriginMarking("n1")
	t.Cleanup(func() { _ = sink.Close(context.Background()) })
	return sink
}

// readFloor returns the node's HLC floor (hlc_state).
func readFloor(t *testing.T, ctx context.Context, conn *pgx.Conn) regRow {
	t.Helper()
	var r regRow
	if err := conn.QueryRow(ctx, "SELECT physical, logical, node_id FROM replicare.hlc_state WHERE id = 1").
		Scan(&r.phys, &r.log, &r.node); err != nil {
		t.Fatalf("read hlc_state: %v", err)
	}
	return r
}

// TestMeshConcurrentWritersDoNotBlock proves that application transactions on a cluster
// member do not serialise on a node-wide row: two transactions each write captured
// tables and stay open, and neither waits on the other (each statement runs under a
// short lock_timeout, so a wait fails the test instead of hanging it). replicare's own
// apply into the same node, with both still open, does not wait on them either.
func TestMeshConcurrentWritersDoNotBlock(t *testing.T) {
	for _, role := range meshRoles {
		t.Run(role, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			src, refs := meshNode(t, ctx, role)
			ref := refs[0]

			a := appConn(t, ctx, role)
			b := appConn(t, ctx, role)
			for _, c := range []*pgx.Conn{a, b} {
				mustExec(t, ctx, c, "BEGIN")
				mustExec(t, ctx, c, "SET LOCAL lock_timeout = '2s'")
			}
			defer func() {
				_, _ = a.Exec(context.Background(), "ROLLBACK")
				_, _ = b.Exec(context.Background(), "ROLLBACK")
			}()

			// A writes first and stays open; B then writes the same tables (other keys)
			// and must not wait on A. Then A writes again behind B's open writes.
			mustExec(t, ctx, a, "INSERT INTO rc_it.orders (id, note) VALUES (1, 'a')")
			mustExec(t, ctx, b, "INSERT INTO rc_it.orders (id, note) VALUES (2, 'b')")
			mustExec(t, ctx, b, "INSERT INTO rc_it.items (id, note) VALUES (2, 'b')")
			mustExec(t, ctx, a, "INSERT INTO rc_it.items (id, note) VALUES (1, 'a')")
			mustExec(t, ctx, a, "UPDATE rc_it.orders SET note = 'a2' WHERE id = 1")
			mustExec(t, ctx, b, "DELETE FROM rc_it.items WHERE id = 2")

			// replicare's apply of a peer's change into the same node, both still open.
			sink := meshSink(t, ctx, role)
			mustExec(t, ctx, sink.conn, "SET lock_timeout = '2s'")
			future := time.Now().Add(time.Hour).UnixMilli()
			applyVersioned(t, ctx, sink, ref, []string{"id", "note"}, fmt.Sprintf("3\tpeer\t%d\t0\tn2\tf\n", future))

			mustExec(t, ctx, a, "COMMIT")
			mustExec(t, ctx, b, "COMMIT")
			for _, k := range []int{1, 2} {
				r, ok := readRegister(t, ctx, src, ref, "id", k)
				if !ok || r.node != "n1" || r.deleted {
					t.Errorf("register orders[%d] = %+v ok=%v, want alive node n1", k, r, ok)
				}
			}
			if r, ok := readRegister(t, ctx, src, refs[1], "id", 2); !ok || !r.deleted {
				t.Errorf("register items[2] = %+v ok=%v, want tombstone", r, ok)
			}
			if r, ok := readRegister(t, ctx, src, ref, "id", 3); !ok || r.node != "n2" || r.phys != future {
				t.Errorf("register orders[3] = %+v ok=%v, want the applied peer version", r, ok)
			}
		})
	}
}

// TestMeshLocalWriteBeatsEarlierVersionsOfKey proves the per-key guarantee that
// replaces the node-wide counter: a local write's version is strictly greater than
// every version the key held before, whether that was an earlier local write in the
// same millisecond, a version above the wall clock (as after the clock steps back), or
// a peer's version applied by replicare. It also checks that applying a peer's version
// raises the floor, so later writes of other keys stamp above it too.
func TestMeshLocalWriteBeatsEarlierVersionsOfKey(t *testing.T) {
	for _, role := range meshRoles {
		t.Run(role, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			src, refs := meshNode(t, ctx, role)
			ref := refs[0]
			reg := qualifiedCapture(registerTableName(ref))

			// Back-to-back writes of one key in one transaction: most share a
			// millisecond, and each must still beat the one before.
			mustExec(t, ctx, src.conn, "INSERT INTO rc_it.orders (id, note) VALUES (1, 'v0')")
			mustExec(t, ctx, src.conn, "BEGIN")
			prev, _ := readRegister(t, ctx, src, ref, "id", 1)
			for i := 1; i <= 20; i++ {
				mustExec(t, ctx, src.conn, fmt.Sprintf("UPDATE rc_it.orders SET note = 'v%d' WHERE id = 1", i))
				cur, _ := readRegister(t, ctx, src, ref, "id", 1)
				if !versionGreater(cur, prev) {
					t.Fatalf("write %d: version %+v does not beat the previous %+v", i, cur, prev)
				}
				prev = cur
			}
			mustExec(t, ctx, src.conn, "COMMIT")

			// Wall clock behind the key's version: plant a version an hour ahead (what
			// the register holds after the node's clock steps back by an hour). The
			// next local write must still beat it.
			future := time.Now().Add(time.Hour).UnixMilli()
			mustExec(t, ctx, src.conn, fmt.Sprintf("UPDATE %s SET rc_hlc_phys = %d, rc_hlc_log = 5 WHERE id = 1", reg, future))
			mustExec(t, ctx, src.conn, "UPDATE rc_it.orders SET note = 'after-step-back' WHERE id = 1")
			if r, _ := readRegister(t, ctx, src, ref, "id", 1); r.phys != future || r.log != 6 || r.node != "n1" || r.deleted {
				t.Errorf("after a clock step back: register[1] = %+v, want (%d, 6, n1) alive", r, future)
			}
			// A delete is a version of the key too.
			mustExec(t, ctx, src.conn, "DELETE FROM rc_it.orders WHERE id = 1")
			if r, _ := readRegister(t, ctx, src, ref, "id", 1); r.phys != future || r.log != 7 || !r.deleted {
				t.Errorf("delete after a clock step back: register[1] = %+v, want (%d, 7) tombstone", r, future)
			}

			// A peer's version (two hours ahead, from a higher node id) applied by
			// replicare; the next local write of that key must beat it.
			sink := meshSink(t, ctx, role)
			peer := time.Now().Add(2 * time.Hour).UnixMilli()
			applyVersioned(t, ctx, sink, ref, []string{"id", "note"}, fmt.Sprintf("5\tpeer\t%d\t3\tzz\tf\n", peer))
			if f := readFloor(t, ctx, src.conn); f.phys != peer || f.log != 3 || f.node != "n1" {
				t.Errorf("after apply: floor = %+v, want (%d, 3) for node n1", f, peer)
			}
			mustExec(t, ctx, src.conn, "UPDATE rc_it.orders SET note = 'local' WHERE id = 5")
			if r, _ := readRegister(t, ctx, src, ref, "id", 5); r.phys != peer || r.log != 4 || r.node != "n1" {
				t.Errorf("local write after a peer's: register[5] = %+v, want (%d, 4, n1)", r, peer)
			}
			// The floor orders writes of other keys after the applied version too.
			mustExec(t, ctx, src.conn, "INSERT INTO rc_it.orders (id, note) VALUES (6, 'other')")
			if r, _ := readRegister(t, ctx, src, ref, "id", 6); !versionGreater(r, regRow{phys: peer, log: 3}) {
				t.Errorf("write of another key after the apply: register[6] = %+v, want above (%d, 3)", r, peer)
			}
			// An older peer version applied later does not lower the floor.
			applyVersioned(t, ctx, sink, ref, []string{"id", "note"}, "7\told\t1000\t0\tzz\tf\n")
			if f := readFloor(t, ctx, src.conn); f.phys != peer || f.log != 3 {
				t.Errorf("an older apply moved the floor: %+v, want (%d, 3)", f, peer)
			}
		})
	}
}

// TestMeshTombstoneGCRaisesFloor proves that removing a tombstone keeps a re-created
// key above its own delete: the GC raises the floor to the version it removes, so with
// the register row gone the next write of the key still stamps above the tombstone.
func TestMeshTombstoneGCRaisesFloor(t *testing.T) {
	for _, role := range meshRoles {
		t.Run(role, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			src, refs := meshNode(t, ctx, role)
			ref := refs[0]
			reg := qualifiedCapture(registerTableName(ref))

			mustExec(t, ctx, src.conn, "INSERT INTO rc_it.orders (id, note) VALUES (1, 'a')")
			mustExec(t, ctx, src.conn, "DELETE FROM rc_it.orders WHERE id = 1")
			// The tombstone sits an hour ahead of the wall clock (a clock that stepped
			// back after the delete), and every peer has the delete (its queue is empty).
			future := time.Now().Add(time.Hour).UnixMilli()
			mustExec(t, ctx, src.conn, fmt.Sprintf("UPDATE %s SET rc_hlc_phys = %d, rc_hlc_log = 2 WHERE id = 1", reg, future))
			relID, ok, err := lookupRegistry(ctx, src.conn, ref)
			if err != nil || !ok {
				t.Fatalf("lookupRegistry: ok=%v err=%v", ok, err)
			}
			mustExec(t, ctx, src.conn, "DELETE FROM "+qualifiedCapture(deltaTableName(relID)))

			n, err := src.GCTombstones(ctx, ref)
			if err != nil || n != 1 {
				t.Fatalf("GCTombstones = %d, %v; want 1, nil", n, err)
			}
			if _, ok := readRegister(t, ctx, src, ref, "id", 1); ok {
				t.Fatalf("tombstone not removed")
			}
			if f := readFloor(t, ctx, src.conn); f.phys != future || f.log != 2 {
				t.Errorf("floor after GC = %+v, want (%d, 2)", f, future)
			}
			mustExec(t, ctx, src.conn, "INSERT INTO rc_it.orders (id, note) VALUES (1, 'again')")
			if r, _ := readRegister(t, ctx, src, ref, "id", 1); !versionGreater(r, regRow{phys: future, log: 2}) || r.deleted {
				t.Errorf("re-created key: register[1] = %+v, want alive above (%d, 2)", r, future)
			}
			// Nothing left to remove: a no-op that leaves the floor alone.
			if n, err := src.GCTombstones(ctx, ref); err != nil || n != 0 {
				t.Errorf("second GCTombstones = %d, %v; want 0, nil", n, err)
			}
		})
	}
}
