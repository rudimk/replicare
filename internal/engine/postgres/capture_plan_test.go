package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// TestCapturePlanPrivileges: with exactly the documented grants (pre-created replicare
// schema owned by the role; USAGE, SELECT, TRIGGER) CapturePlan finds nothing in the
// way; a table without TRIGGER, and one in a schema without USAGE, are named; a role
// that can't create the replicare schema is told so. Nothing is installed.
func TestCapturePlanPrivileges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	su, err := connect(ctx, harnessConn(t, "source"))
	if err != nil {
		t.Fatal(err)
	}
	defer su.Close(context.Background())
	cleanup := func() {
		for _, stmt := range []string{
			"DROP SCHEMA IF EXISTS replicare CASCADE", "DROP SCHEMA IF EXISTS rc_it CASCADE",
			"DROP SCHEMA IF EXISTS rc_hidden CASCADE", "DROP OWNED BY rc_planner", "DROP ROLE IF EXISTS rc_planner",
		} {
			_, _ = su.Exec(context.Background(), stmt)
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	for _, stmt := range []string{
		"CREATE ROLE rc_planner LOGIN PASSWORD 'rp'",
		"CREATE SCHEMA rc_it", "CREATE SCHEMA rc_hidden",
		"CREATE TABLE rc_it.ok (id int PRIMARY KEY)", "CREATE TABLE rc_it.no_trigger (id int PRIMARY KEY)",
		"CREATE TABLE rc_hidden.t (id int PRIMARY KEY)",
		"GRANT USAGE ON SCHEMA rc_it TO rc_planner",
		"GRANT SELECT, TRIGGER ON rc_it.ok TO rc_planner",
		"GRANT SELECT ON rc_it.no_trigger TO rc_planner",
		"GRANT SELECT, TRIGGER ON rc_hidden.t TO rc_planner",
		"REVOKE CREATE ON DATABASE " + harnessConn(t, "source").Database + " FROM PUBLIC",
	} {
		mustExec(t, ctx, su, stmt)
	}
	t.Cleanup(func() {
		_, _ = su.Exec(context.Background(), "GRANT CREATE ON DATABASE "+harnessConn(t, "source").Database+" TO PUBLIC")
	})
	role := &Source{cfg: roleConn(t, "rc_planner", "rp")}
	if err := role.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer role.Close(context.Background())
	ok := engine.TableRef{Schema: "rc_it", Name: "ok"}
	noTrig := engine.TableRef{Schema: "rc_it", Name: "no_trigger"}
	hidden := engine.TableRef{Schema: "rc_hidden", Name: "t"}

	p, err := role.CapturePlan(ctx, []engine.TableRef{ok, noTrig, hidden})
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(p.Problems, "\n")
	for _, want := range []string{
		"the replicare schema does not exist and this role may not create it",
		"rc_it.no_trigger: this role lacks TRIGGER",
		"rc_hidden.t: this role lacks USAGE on schema rc_hidden",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("problems lack %q:\n%s", want, all)
		}
	}
	if strings.Contains(all, "rc_it.ok") || p.ToInstall != 3 || p.Installed != 0 {
		t.Errorf("plan = %+v; want rc_it.ok fine and 3 tables to install", p)
	}

	mustExec(t, ctx, su, "CREATE SCHEMA replicare AUTHORIZATION rc_planner")
	p, err = role.CapturePlan(ctx, []engine.TableRef{ok})
	if err != nil || len(p.Problems) != 0 {
		t.Errorf("documented grants: problems %v, err %v; want none", p.Problems, err)
	}
	var n int
	if err := su.QueryRow(ctx, "SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'replicare_trg_%'").Scan(&n); err != nil || n != 0 {
		t.Errorf("CapturePlan installed %d triggers (%v)", n, err)
	}
}
