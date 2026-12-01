package postgres

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// TestDoctorIntegration: on the old harness source, Checkup reports the captured tables
// the selection matches, the changes queued for a target, a switched-off capture trigger,
// replicare's named sessions and a session waiting for a lock with the one blocking it;
// two write samples tell writes to the selected tables, and captured changes, apart from
// writes elsewhere. The modern target answers its Checkup too.
func TestDoctorIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	src := captureSource(t, ctx)
	setupSourceTables(t, ctx, src,
		"CREATE TABLE rc_it.a (id int PRIMARY KEY, v int)",
		"CREATE TABLE rc_it.b (id int PRIMARY KEY, v int)",
		"CREATE TABLE rc_it.c (id int PRIMARY KEY, v int)")
	refs := []engine.TableRef{{Schema: "rc_it", Name: "a"}, {Schema: "rc_it", Name: "b"}, {Schema: "rc_it", Name: "c"}}
	if err := src.InstallCapture(ctx, refs); err != nil {
		t.Fatal(err)
	}
	sel := engine.Selection{Include: []string{"rc_it.*"}, Exclude: []string{"rc_it.c"}}
	req := engine.CheckupRequest{Selection: sel, Targets: []engine.TargetID{"dst"}}

	c, err := src.Checkup(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if c.Captured != 2 || len(c.CaptureProblems) != 0 || c.Queues["dst"].Tables != 0 {
		t.Fatalf("before writes: captured %d, problems %v, queue %+v; want 2, none, empty", c.Captured, c.CaptureProblems, c.Queues["dst"])
	}
	if c.DBBytes <= 0 || c.ReplicareBytes <= 0 || c.Server == "" || c.Connections.Max <= 0 {
		t.Errorf("snapshot = server %q, db %d, replicare %d, max conns %d; want all set", c.Server, c.DBBytes, c.ReplicareBytes, c.Connections.Max)
	}

	// Writes from an application session (its own connection, so the statistics flush).
	app, err := connect(ctx, engine.Named(harnessConn(t, "source"), "app"))
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close(context.Background())
	before, err := src.SampleWrites(ctx, sel)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, ctx, app, "INSERT INTO rc_it.a VALUES (1, 1), (2, 2), (3, 3)")
	mustExec(t, ctx, app, "INSERT INTO rc_it.b VALUES (1, 1)")
	mustExec(t, ctx, app, "INSERT INTO rc_it.c SELECT g, g FROM generate_series(1, 50) g")
	var after engine.WriteSample
	deadline := time.Now().Add(15 * time.Second)
	for {
		if after, err = src.SampleWrites(ctx, sel); err != nil {
			t.Fatal(err)
		}
		if after.SelectedRows-before.SelectedRows >= 4 || time.Now().After(deadline) {
			break
		}
		// A session reports its write statistics only when it next runs a statement
		// (before Postgres 15) or after a while idle (15+); a busy application reports
		// all the time, an idle test session must be nudged.
		mustExec(t, ctx, app, "SELECT 1")
		time.Sleep(300 * time.Millisecond)
	}
	if got := after.SelectedRows - before.SelectedRows; got != 4 {
		t.Errorf("rows written to the selected tables = %d, want 4 (rc_it.c is not selected)", got)
	}
	if got := after.Captured - before.Captured; got < 4 {
		t.Errorf("changes captured = %d, want at least 4", got)
	}
	if after.ServerTxn <= before.ServerTxn || after.DBRows <= before.DBRows {
		t.Errorf("server txn %d → %d, db rows %d → %d: want both to move", before.ServerTxn, after.ServerTxn, before.DBRows, after.DBRows)
	}

	// A switched-off capture trigger, a named replicare session, a session waiting.
	var relB int
	if err := src.conn.QueryRow(ctx, "SELECT rel_id FROM replicare.captured WHERE table_name = 'b'").Scan(&relB); err != nil {
		t.Fatal(err)
	}
	mustExec(t, ctx, src.conn, fmt.Sprintf("ALTER TABLE rc_it.b DISABLE TRIGGER replicare_trg_%d", relB))
	mustExec(t, ctx, src.conn, "DROP ROLE IF EXISTS rc_doctor_loader")
	mustExec(t, ctx, src.conn, "CREATE ROLE rc_doctor_loader")
	mustExec(t, ctx, src.conn, "ALTER ROLE rc_doctor_loader SET session_replication_role = replica")
	t.Cleanup(func() { _, _ = src.conn.Exec(context.Background(), "DROP ROLE IF EXISTS rc_doctor_loader") })
	named, err := connect(ctx, engine.Named(harnessConn(t, "source"), "replicare/stream/orders/dst"))
	if err != nil {
		t.Fatal(err)
	}
	defer named.Close(context.Background())
	mustExec(t, ctx, app, "BEGIN")
	mustExec(t, ctx, app, "LOCK TABLE rc_it.a IN ACCESS EXCLUSIVE MODE")
	var holder int
	if err := app.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&holder); err != nil {
		t.Fatal(err)
	}
	waiter, err := connect(ctx, engine.Named(harnessConn(t, "source"), "waiter"))
	if err != nil {
		t.Fatal(err)
	}
	defer waiter.Close(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _, _ = waiter.Exec(ctx, "SELECT count(*) FROM rc_it.a") }()
	time.Sleep(500 * time.Millisecond)

	c, err = src.Checkup(ctx, req)
	mustExec(t, ctx, app, "ROLLBACK")
	<-done
	if err != nil {
		t.Fatal(err)
	}
	if len(c.CaptureProblems) != 1 || !strings.Contains(c.CaptureProblems[0], "rc_it.b: its capture trigger is switched off") {
		t.Errorf("capture problems = %v, want rc_it.b switched off", c.CaptureProblems)
	}
	if q := c.Queues["dst"]; q.Tables != 2 || q.Rows < 2 {
		t.Errorf("queue for dst = %+v, want 2 tables with changes waiting", q)
	}
	if len(c.Settings) != 1 || !strings.Contains(c.Settings[0], "role rc_doctor_loader in every database: session_replication_role=replica") {
		t.Errorf("settings = %v, want the replica-mode role", c.Settings)
	}
	if c.Connections.Replicare["replicare/stream/orders/dst"] != 1 {
		t.Errorf("replicare sessions = %v, want the named one", c.Connections.Replicare)
	}
	var waiting *engine.Session
	for i := range c.Sessions {
		if c.Sessions[i].App == "waiter" {
			waiting = &c.Sessions[i]
		}
	}
	if waiting == nil || !strings.HasPrefix(waiting.Wait, "Lock") {
		t.Fatalf("sessions = %+v, want the waiting one, waiting for a lock", c.Sessions)
	}
	if ver, _ := serverVersion(ctx, src.conn); ver >= 90600 && (len(waiting.BlockedBy) != 1 || waiting.BlockedBy[0] != holder) {
		t.Errorf("blocked by %v, want [%d]", waiting.BlockedBy, holder)
	}

	sink := &Sink{cfg: harnessConn(t, "target")}
	if err := sink.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer sink.Close(context.Background())
	tc, err := sink.Checkup(ctx, req)
	if err != nil || tc.DBBytes <= 0 || tc.Server == "" {
		t.Errorf("target checkup = %+v, %v; want sizes and version", tc, err)
	}
	if w, err := sink.SampleWrites(ctx, sel); err != nil || w.Captured != -1 || w.ServerTxn <= 0 {
		t.Errorf("target write sample = %+v, %v; want counters and no capture", w, err)
	}
}

// TestDoctorNoCapture: a source without capture says so in a note, not an error.
func TestDoctorNoCapture(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	src := captureSource(t, ctx) // drops the replicare schema
	c, err := src.Checkup(ctx, engine.CheckupRequest{Targets: []engine.TargetID{"dst"}})
	if err != nil {
		t.Fatal(err)
	}
	if c.Captured != 0 || len(c.Notes) == 0 || !strings.Contains(strings.Join(c.Notes, ";"), "capture is not installed") {
		t.Errorf("captured %d, notes %v; want a note that capture is not installed", c.Captured, c.Notes)
	}
	w, err := src.SampleWrites(ctx, engine.Selection{})
	if err != nil || w.Captured != -1 {
		t.Errorf("write sample = %+v, %v; want no capture count and no error", w, err)
	}
}

// TestListTablesIntegration: ListTables returns exactly the tables introspection selects
// (the selection applied, partitions listed by their parent only, no key needed).
func TestListTablesIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	src := captureSource(t, ctx)
	setupSourceTables(t, ctx, src,
		"CREATE TABLE rc_it.keyed (id int PRIMARY KEY)",
		"CREATE TABLE rc_it.keyless (v int)",
		"CREATE TABLE rc_it.skip_me (id int PRIMARY KEY)")
	sel := engine.Selection{Include: []string{"rc_it.*"}, Exclude: []string{"rc_it.skip_*"}}
	got, err := src.ListTables(ctx, sel)
	if err != nil {
		t.Fatal(err)
	}
	schema, err := src.Introspect(ctx, sel)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, tb := range schema.Tables {
		want = append(want, tb.Ref.String())
	}
	var have []string
	for _, r := range got {
		have = append(have, r.String())
	}
	if strings.Join(have, ",") != strings.Join(want, ",") || len(have) != 2 {
		t.Errorf("ListTables = %v, introspection = %v; want the same 2 tables", have, want)
	}
}
