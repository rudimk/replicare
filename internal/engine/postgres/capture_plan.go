package postgres

import (
	"context"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"

	"github.com/rudimk/replicare/internal/engine"
)

var _ engine.CapturePlanner = (*Source)(nil)

// CapturePlan implements engine.CapturePlanner. Installing capture needs the replicare
// schema (CREATE on the database to make it, or CREATE on it when it is pre-created),
// and on each table USAGE on its schema, SELECT and TRIGGER (CLAUDE.md §12). Two catalog
// reads; nothing is changed.
func (s *Source) CapturePlan(ctx context.Context, tables []engine.TableRef) (engine.CapturePlan, error) {
	var p engine.CapturePlan
	if err := s.requireConn(); err != nil {
		return p, err
	}
	want := make(map[engine.TableRef]bool, len(tables))
	for _, t := range tables {
		want[t] = true
	}
	captured := map[engine.TableRef]bool{}
	err := inBoundedRead(ctx, s.conn, func(tx pgx.Tx) error {
		var schemaExists, registry, createSchema, createDB bool
		// A schema created ahead of time for the role is empty until the first install,
		// so the registry table is looked for, not assumed.
		if err := tx.QueryRow(ctx, `SELECT
			EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'replicare'),
			EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
				WHERE n.nspname = 'replicare' AND c.relname = 'captured'),
			coalesce((SELECT has_schema_privilege(oid, 'CREATE') FROM pg_namespace WHERE nspname = 'replicare'), false),
			has_database_privilege(current_database(), 'CREATE')`).Scan(&schemaExists, &registry, &createSchema, &createDB); err != nil {
			return err
		}
		switch {
		case !schemaExists && !createDB:
			p.Problems = append(p.Problems, "the replicare schema does not exist and this role may not create it: grant CREATE on the database, or create the schema owned by this role")
		case schemaExists && !createSchema:
			p.Problems = append(p.Problems, "this role may not create objects in the replicare schema: make it the schema's owner, or grant CREATE on it")
		}
		if registry {
			rows, err := tx.Query(ctx, `SELECT schema_name, table_name FROM replicare.captured`)
			if err != nil {
				return err
			}
			for rows.Next() {
				var r engine.TableRef
				if err := rows.Scan(&r.Schema, &r.Name); err != nil {
					rows.Close()
					return err
				}
				captured[r] = true
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
		}
		rows, err := tx.Query(ctx, `SELECT n.nspname::text, c.relname::text, has_schema_privilege(n.oid, 'USAGE'),
			has_table_privilege(c.oid, 'SELECT'), has_table_privilege(c.oid, 'TRIGGER')
			FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema')`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var r engine.TableRef
			var usage, sel, trig bool
			if err := rows.Scan(&r.Schema, &r.Name, &usage, &sel, &trig); err != nil {
				return err
			}
			if !want[r] {
				continue
			}
			var missing []string
			if !usage {
				missing = append(missing, "USAGE on schema "+r.Schema)
			}
			if !sel {
				missing = append(missing, "SELECT")
			}
			if !trig {
				missing = append(missing, "TRIGGER")
			}
			if len(missing) > 0 {
				p.Problems = append(p.Problems, fmt.Sprintf("%s: this role lacks %s", r, joinAnd(missing)))
			}
		}
		return rows.Err()
	})
	if err != nil {
		return p, err
	}
	for _, t := range tables {
		if captured[t] {
			p.Installed++
		} else {
			p.ToInstall++
		}
	}
	sort.Strings(p.Problems)
	return p, nil
}

func joinAnd(xs []string) string {
	switch len(xs) {
	case 0:
		return ""
	case 1:
		return xs[0]
	}
	out := xs[0]
	for _, x := range xs[1 : len(xs)-1] {
		out += ", " + x
	}
	return out + " and " + xs[len(xs)-1]
}
