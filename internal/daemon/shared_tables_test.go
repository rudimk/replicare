package daemon

import (
	"context"
	"testing"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/engine"
)

// selSink answers Introspect with the tables its fake database holds that a selection's
// include globs name (exact names or schema.*).
type selSink struct {
	engine.Sink
	tables []engine.TableRef
}

func (s selSink) Introspect(_ context.Context, sel engine.Selection) (*engine.Schema, error) {
	out := &engine.Schema{}
	for _, t := range s.tables {
		for _, inc := range sel.Include {
			if inc == t.String() || inc == t.Schema+".*" {
				out.Tables = append(out.Tables, engine.Table{Ref: t})
				break
			}
		}
	}
	return out, nil
}

// Two syncs from different sources write into the same target database; the tables the
// other one writes there are the ones the checks must leave alone. A target that no
// other job writes to has none.
func TestSharedTargetTables(t *testing.T) {
	cfg, err := config.Load(writeConfig(t, `
state_store: { engine: postgres, postgres: { host: st, port: 5432, database: s, user: u, password: p, sslmode: disable } }
sources:
  a: { engine: postgres, postgres: { host: ha, port: 5432, database: a, user: u, password: p, sslmode: disable } }
  b: { engine: postgres, postgres: { host: hb, port: 5432, database: b, user: u, password: p, sslmode: disable } }
targets:
  dst:  { engine: postgres, postgres: { host: hd, port: 5432, database: d, user: u, password: p, sslmode: disable } }
  dst2: { engine: postgres, postgres: { host: hd, port: 5432, database: d, user: u, password: p, sslmode: disable } }
  other: { engine: postgres, postgres: { host: ho, port: 5432, database: o, user: u, password: p, sslmode: disable } }
syncs:
  - { name: one, source: a, targets: [dst], include: ["app.*"] }
  - { name: two, source: b, targets: [dst2], include: ["app.shared"] }
  - { name: three, source: b, targets: [other], include: ["app.*"] }
`))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	d := &Daemon{cfg: cfg}
	shared := engine.TableRef{Schema: "app", Name: "shared"}
	mine := engine.TableRef{Schema: "app", Name: "mine"}
	sink := selSink{tables: []engine.TableRef{shared, mine}}

	got, err := d.sharedTargetTables(context.Background(), sink, cfg.Targets["dst"], "one", "dst")
	if err != nil {
		t.Fatal(err)
	}
	if !got[shared] || got[mine] || len(got) != 1 {
		t.Fatalf("sync one on dst: shared = %v, want only app.shared", got)
	}
	got, err = d.sharedTargetTables(context.Background(), sink, cfg.Targets["other"], "three", "other")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("sync three on its own target: shared = %v, want none", got)
	}
}
