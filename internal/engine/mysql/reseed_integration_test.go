package mysql

import (
	"context"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// TestReseedDryRunReadsCounter: a dry run reports the AUTO_INCREMENT counter's next
// value. InnoDB moves the counter past every explicit id inserted, so after replicated
// rows (ids up to 100) it reads 101, not behind; a table never written to reads 1. Nothing
// is changed.
func TestReseedDryRunReadsCounter(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sink := connectSink(t, ctx)
	mustExec(t, ctx, sink.db, "DROP DATABASE IF EXISTS rc_rs", "CREATE DATABASE rc_rs",
		"CREATE TABLE rc_rs.used (id BIGINT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(10))",
		"INSERT INTO rc_rs.used (id, v) VALUES (1, 'a'), (2, 'b'), (100, 'c')",
		"CREATE TABLE rc_rs.empty (id INT AUTO_INCREMENT PRIMARY KEY)")
	t.Cleanup(func() { _, _ = sink.db.Exec("DROP DATABASE IF EXISTS rc_rs") })

	for table, want := range map[string]engine.SequenceColumnReseed{
		"used":  {Column: "id", Max: 100, SetTo: 101, Next: 101},
		"empty": {Column: "id", Max: 0, SetTo: 1, Next: 1},
	} {
		r, err := sink.ReseedSequences(ctx, engine.TableRef{Schema: "rc_rs", Name: table}, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Columns) != 1 || r.Columns[0] != want {
			t.Errorf("%s: dry run = %+v, want %+v", table, r.Columns, want)
		}
	}
}

// TestListTablesIntegration: ListTables returns exactly the tables introspection selects
// (the selection applied, no key needed).
func TestListTablesIntegration(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	src := connectSource(t, ctx)
	mustExec(t, ctx, src.db,
		"CREATE TABLE rc_it.keyed (id INT PRIMARY KEY)",
		"CREATE TABLE rc_it.keyless (v INT)",
		"CREATE TABLE rc_it.skip_me (id INT PRIMARY KEY)")
	sel := engine.Selection{Include: []string{"rc_it.*"}, Exclude: []string{"rc_it.skip_*"}}
	got, err := src.ListTables(ctx, sel)
	if err != nil {
		t.Fatal(err)
	}
	schema, err := src.Introspect(ctx, sel)
	if err != nil {
		t.Fatal(err)
	}
	var want, have []string
	for _, tb := range schema.Tables {
		want = append(want, tb.Ref.String())
	}
	for _, r := range got {
		have = append(have, r.String())
	}
	if len(have) != 2 || len(want) != 2 || have[0] != want[0] || have[1] != want[1] {
		t.Errorf("ListTables = %v, introspection = %v; want the same 2 tables", have, want)
	}
}
