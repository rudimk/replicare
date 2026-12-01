package daemon

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/plan"
)

// TestPlanIntegration: plan on a sync not yet started names what blocks it (a column
// missing on the target), the table skipped for having no key, the copy left to do, the
// target's plain indexes that are dropped and rebuilt, the target trigger that fires in
// replica mode too and is switched off (with the statement and command that put it back),
// and capture still to install. Fixing the column makes it ready. Nothing is written:
// the source has no replicare schema afterwards, and the target's indexes and trigger
// are untouched.
func TestPlanIntegration(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), daemonTestBudget)
	defer cancel()
	src := dial(t, ctx, envd("RC_SRC_HOST", "127.0.0.1"), envd("RC_SRC_PORT", "5440"), envd("RC_SRC_DB", "replicare_src"))
	defer src.Close(context.Background())
	tgt := dial(t, ctx, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"))
	defer tgt.Close(context.Background())
	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS replicare CASCADE")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	mustExec(t, ctx, src, "DROP SCHEMA IF EXISTS rc_plan CASCADE")
	mustExec(t, ctx, src, "CREATE SCHEMA rc_plan")
	mustExec(t, ctx, src, "CREATE TABLE rc_plan.accounts (id int PRIMARY KEY, email text)")
	mustExec(t, ctx, src, "CREATE TABLE rc_plan.orders (id int PRIMARY KEY, account_id int REFERENCES rc_plan.accounts(id), archive_pending bool)")
	mustExec(t, ctx, src, "CREATE TABLE rc_plan.raw (payload text)")
	mustExec(t, ctx, src, "INSERT INTO rc_plan.accounts SELECT g, 'a'||g FROM generate_series(1, 500) g")
	mustExec(t, ctx, src, "ANALYZE rc_plan.accounts")
	mustExec(t, ctx, tgt, "DROP SCHEMA IF EXISTS rc_plan CASCADE")
	mustExec(t, ctx, tgt, "CREATE SCHEMA rc_plan")
	mustExec(t, ctx, tgt, "CREATE TABLE rc_plan.accounts (id int PRIMARY KEY, email text)")
	mustExec(t, ctx, tgt, "CREATE INDEX accounts_email ON rc_plan.accounts (email)")
	mustExec(t, ctx, tgt, "CREATE TABLE rc_plan.orders (id int PRIMARY KEY, account_id int REFERENCES rc_plan.accounts(id))")
	mustExec(t, ctx, tgt, "CREATE TABLE rc_plan.raw (payload text)")
	mustExec(t, ctx, tgt, "CREATE FUNCTION rc_plan.stamp() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$")
	mustExec(t, ctx, tgt, "CREATE TRIGGER stamp_always BEFORE INSERT ON rc_plan.accounts FOR EACH ROW EXECUTE PROCEDURE rc_plan.stamp()")
	mustExec(t, ctx, tgt, "ALTER TABLE rc_plan.accounts ENABLE ALWAYS TRIGGER stamp_always")
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = src.Exec(bg, "DROP SCHEMA IF EXISTS rc_plan CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS rc_plan CASCADE")
		_, _ = tgt.Exec(bg, "DROP SCHEMA IF EXISTS replicare_state CASCADE")
	})

	cfg, err := config.Load(writeConfig(t, harnessConfigYAML(`
syncs:
  - name: planned
    source: src
    targets: [dst]
    include: ["rc_plan.*"]
    enabled: false
`)))
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Collect(ctx, cfg, nil, "planned", plan.Options{})
	var out bytes.Buffer
	plan.Render(&out, []plan.SyncPlan{p}, "replicare.yml")
	text := out.String()
	for _, want := range []string{
		"BLOCKED: 1 thing must be fixed before it can start",
		"target dst: 1 schema difference blocks the start",
		`BLOCK rc_plan.orders: column "archive_pending" is absent from the target`,
		"skipped, no key: rc_plan.raw",
		"Capture on the source: 0 of 2 tables already have it; 2 get a trigger and a change queue",
		"Copy: 2 tables to copy, about 500 rows",
		"dropped and rebuilt: rc_plan.accounts: accounts_email",
		"replicare indexes restore replicare.yml --sync planned --target dst",
		"Triggers switched off while the sync runs: 1",
		"switched off: rc_plan.accounts: stamp_always (back on: ALTER TABLE",
		"replicare triggers restore replicare.yml --sync planned --target dst",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("plan lacks %q:\n%s", want, text)
		}
	}
	if n := count(t, ctx, src, "pg_namespace WHERE nspname = 'replicare'"); n != 0 {
		t.Error("plan created the replicare schema on the source")
	}
	if n := count(t, ctx, tgt, "pg_indexes WHERE schemaname = 'rc_plan' AND indexname = 'accounts_email'"); n != 1 {
		t.Error("plan dropped a target index")
	}
	if n := count(t, ctx, tgt, "pg_trigger WHERE tgname = 'stamp_always' AND tgenabled = 'A'"); n != 1 {
		t.Error("plan changed a target trigger")
	}

	mustExec(t, ctx, tgt, "ALTER TABLE rc_plan.orders ADD COLUMN archive_pending bool")
	p = plan.Collect(ctx, cfg, nil, "planned", plan.Options{})
	if len(p.Blocked) != 0 {
		t.Errorf("with the column added: blocked by %v, want ready", p.Blocked)
	}
}
