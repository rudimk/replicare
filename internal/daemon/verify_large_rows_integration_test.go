package daemon

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/observability/live"
)

// TestVerifyLargeRowsIntegration is the production shape that 0.10.0 could not check at
// first: a table whose rows are so large (here ~100 KB of incompressible text each, ~200 MB
// in all) that a full key range runs past the per-query time limit (here cut to ~200 ms).
// The check must split the ranges until they fit, still compare every row, and still
// find a row that differs. Before the split, every attempt failed with 57014 and the
// table was never checked.
func TestVerifyLargeRowsIntegration(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	src := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer src.Close(context.Background())
	tgt := dial(t, ctx, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	defer tgt.Close(context.Background())

	const rows = 2000
	for _, c := range []*pgx.Conn{src, tgt} {
		mustExec(t, ctx, c, "DROP SCHEMA IF EXISTS rc_big CASCADE")
		mustExec(t, ctx, c, "CREATE SCHEMA rc_big")
		mustExec(t, ctx, c, "CREATE TABLE rc_big.runs (id int PRIMARY KEY, result text)")
		// The same ~100 KB of incompressible text per row on both sides (md5 chains are
		// deterministic, so source and target hold identical rows).
		mustExec(t, ctx, c, `INSERT INTO rc_big.runs
			SELECT g, (SELECT string_agg(md5(g::text || '-' || j::text), '') FROM generate_series(1, 3200) j)
			FROM generate_series(1, 2000) g`)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS rc_big CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS rc_big CASCADE")
	})
	cfg, err := config.Load(writeConfig(t, harnessConfigYAML(`
syncs:
  - name: big
    source: src
    targets: [dst]
    include: ["rc_big.*"]
`)))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	// 2.2s per read leaves the server ~200 ms (it stops a read 2s before the deadline):
	// far less than hashing ~200 MB, far more than one 100 KB row.
	e := live.New(cfg, 2200*time.Millisecond)
	opts := live.VerifyOptions{ChunkRows: 10000, Pause: -1, RecheckAfter: -1}

	rep := e.VerifyWith(ctx, "big", opts)
	row := findVerifyTable(rep, "dst", "rc_big.runs")
	if row == nil || row.Status != "ok" || row.SourceRows != rows || row.TargetRows != rows {
		t.Fatalf("matching large rows = %+v (report error %q); want ok with %d rows on each side", row, rep.Error, rows)
	}
	if row.Narrowed == 0 || row.SmallestRange >= rows {
		t.Fatalf("ranges narrowed %d times, smallest %d rows: the per-query limit never cut in, so this test proves nothing", row.Narrowed, row.SmallestRange)
	}

	mustExec(t, ctx, tgt, "UPDATE rc_big.runs SET result = 'changed' WHERE id = 777")
	rep = e.VerifyWith(ctx, "big", opts)
	row = findVerifyTable(rep, "dst", "rc_big.runs")
	if row == nil || row.Error != "" || row.Different != 1 || len(row.Keys) != 1 || row.Keys[0].Key != "777" {
		t.Fatalf("one changed large row = %+v; want it found as different, key 777", row)
	}
}
