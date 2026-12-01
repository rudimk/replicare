package postgres

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/jackc/pgx/v5"

	"github.com/rudimk/replicare/internal/engine"
)

// A restart used to re-install capture on every table: about ten round trips each
// (begin, lock limit, registry upsert, two CREATE TABLE IF NOT EXISTS, two autovacuum
// settings, the trigger function, the trigger check, commit), so 820 tables over a
// remote link took about 3.5 minutes on every start (decision, 0.12.0, from production).
// capturesInPlace reads, in one query, everything installOne would set up for every
// table, and reports the tables where all of it already matches; installCapture skips
// those. Anything that differs or can't be read goes through installOne as before.

// captureAutovacuum are the autovacuum settings delta and track tables carry
// (deltaAutovacuumDDL, trackAutovacuumDDL).
var captureAutovacuum = []string{
	"autovacuum_vacuum_scale_factor=0",
	"autovacuum_vacuum_threshold=1000",
	"autovacuum_vacuum_cost_delay=0",
}

// installOneCalls counts installOne runs, for tests.
var installOneCalls atomic.Int64

// capturesInPlace returns the tables whose capture is complete and exactly what
// installOne would create: registered with these key columns, delta and track tables
// present with their autovacuum settings, the trigger function with this body, and the
// trigger as captureTriggerCurrent requires (and, on a cluster member, the version
// register table). It only reads catalogs. An error means "don't know": the caller
// installs everything.
func (s *Source) capturesInPlace(ctx context.Context, tables map[engine.TableRef][]captureCol, origin bool) (map[engine.TableRef]bool, error) {
	type row struct {
		relID                          int
		pkCols                         []string
		hasDelta, hasTrack             bool
		deltaOpts, trackOpts, fnConfig []string
		fnSrc, fnLang                  string
		fnSecDef                       bool
		hasTrigger, fnMatch, guard     bool
		tgType                         int
		enabled, attrs                 string
	}
	found := map[engine.TableRef]row{}
	registers := map[string]bool{}
	err := inBoundedRead(ctx, s.conn, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT c.schema_name, c.table_name, c.rel_id, c.pk_cols,
			       d.oid IS NOT NULL, coalesce(d.reloptions, '{}'::text[]),
			       tr.oid IS NOT NULL, coalesce(tr.reloptions, '{}'::text[]),
			       coalesce(p.prosrc, ''), coalesce(l.lanname::text, ''), coalesce(p.prosecdef, false),
			       coalesce(p.proconfig, '{}'::text[]),
			       t.oid IS NOT NULL, coalesce(t.tgfoid = p.oid, false), coalesce(t.tgtype::int, 0),
			       coalesce(t.tgenabled::text, ''), coalesce(t.tgqual IS NOT NULL, false), coalesce(t.tgattr::text, '')
			FROM replicare.captured c
			JOIN pg_namespace rn ON rn.nspname = 'replicare'
			LEFT JOIN pg_class d ON d.relnamespace = rn.oid AND d.relname = 'delta_' || c.rel_id
			LEFT JOIN pg_class tr ON tr.relnamespace = rn.oid AND tr.relname = 'track_' || c.rel_id
			LEFT JOIN pg_proc p ON p.pronamespace = rn.oid AND p.proname = 'tf_' || c.rel_id AND p.pronargs = 0
			LEFT JOIN pg_language l ON l.oid = p.prolang
			LEFT JOIN pg_namespace un ON un.nspname = c.schema_name
			LEFT JOIN pg_class u ON u.relnamespace = un.oid AND u.relname = c.table_name
			LEFT JOIN pg_trigger t ON t.tgrelid = u.oid AND t.tgname = 'replicare_trg_' || c.rel_id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var ref engine.TableRef
			var r row
			if err := rows.Scan(&ref.Schema, &ref.Name, &r.relID, &r.pkCols,
				&r.hasDelta, &r.deltaOpts, &r.hasTrack, &r.trackOpts,
				&r.fnSrc, &r.fnLang, &r.fnSecDef, &r.fnConfig,
				&r.hasTrigger, &r.fnMatch, &r.tgType, &r.enabled, &r.guard, &r.attrs); err != nil {
				return err
			}
			found[ref] = r
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if !origin {
			return nil
		}
		regs, err := tx.Query(ctx, `SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'replicare' AND c.relname LIKE 'reg\_%'`)
		if err != nil {
			return err
		}
		defer regs.Close()
		for regs.Next() {
			var name string
			if err := regs.Scan(&name); err != nil {
				return err
			}
			registers[name] = true
		}
		return regs.Err()
	})
	if err != nil {
		return nil, err
	}

	out := map[engine.TableRef]bool{}
	for ref, cols := range tables {
		r, ok := found[ref]
		if !ok || !r.hasDelta || !r.hasTrack || !r.hasTrigger {
			continue
		}
		if len(r.pkCols) != len(cols) {
			continue
		}
		sameKey := true
		for i, c := range cols {
			sameKey = sameKey && r.pkCols[i] == c.Name
		}
		ddl := triggerFunctionDDL(r.relID, cols)
		if origin {
			ddl = meshTriggerFunctionDDL(r.relID, ref, cols)
			if !registers[registerTableName(ref)] {
				continue
			}
		}
		body, ok := functionBody(ddl)
		if !sameKey || !ok || r.fnSrc != body || r.fnLang != "plpgsql" || !r.fnSecDef ||
			!hasAll(r.fnConfig, []string{"search_path=pg_catalog"}) ||
			!hasAll(r.deltaOpts, captureAutovacuum) || !hasAll(r.trackOpts, captureAutovacuum) {
			continue
		}
		if !r.fnMatch || r.tgType != captureTriggerTypeAfterRowIUD || r.enabled != "O" || r.guard != origin || r.attrs != "" {
			continue
		}
		out[ref] = true
	}
	return out, nil
}

// functionBody is the body of a trigger function DDL: the text between "AS $rc$" and
// the closing "$rc$", which is what Postgres keeps as pg_proc.prosrc.
func functionBody(ddl string) (string, bool) {
	const open, close = "AS $rc$", "$rc$"
	i := strings.Index(ddl, open)
	if i < 0 || !strings.HasSuffix(ddl, close) || len(ddl)-len(close) < i+len(open) {
		return "", false
	}
	return ddl[i+len(open) : len(ddl)-len(close)], true
}

func hasAll(have, want []string) bool {
	set := make(map[string]bool, len(have))
	for _, h := range have {
		set[h] = true
	}
	for _, w := range want {
		if !set[w] {
			return false
		}
	}
	return true
}
