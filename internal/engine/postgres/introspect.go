package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/rudimk/replicare/internal/engine"
)

// Source introspection (CLAUDE.md §7, §8.1). All catalog SQL here is conservative
// and version-tolerant so it runs against very old source servers (down to the
// 9.6 floor) as well as modern ones. Features that only exist on newer servers —
// declarative partitioning (PG10), identity columns (PG10), generated columns
// (PG12) — are gated behind a server-version probe and degrade to safe literals
// on older servers rather than referencing catalog columns that do not exist.
//
// The same code introspects both the source (for capture/copy planning) and the
// target (for the pre-flight compatibility check); the Sink reuses it.

// Postgres version thresholds (server_version_num form).
const (
	pg100000 = 100000 // partitioning, identity columns
	pg120000 = 120000 // generated columns
	pg150000 = 150000 // UNIQUE … NULLS NOT DISTINCT (pg_index.indnullsnotdistinct)
)

// introspectConn introspects the selected tables on an open connection. version
// is the server_version_num used to gate old-server-incompatible catalog columns.
func introspectConn(ctx context.Context, conn *pgx.Conn, version int, sel engine.Selection) (*engine.Schema, error) {
	candidates, err := listCandidateTables(ctx, conn, version)
	if err != nil {
		return nil, err
	}

	// Filter the candidate list down to the selection.
	allRefs := make([]engine.TableRef, len(candidates))
	metaByRef := make(map[engine.TableRef]candidate, len(candidates))
	for i, c := range candidates {
		allRefs[i] = c.ref
		metaByRef[c.ref] = c
	}
	selectedRefs, err := selectTables(allRefs, sel)
	if err != nil {
		return nil, err
	}

	// Build the working set of selected tables and the oid filter for the
	// per-table queries.
	byOID := make(map[int64]*engine.Table, len(selectedRefs))
	oids := make([]int64, 0, len(selectedRefs))
	tables := make([]engine.Table, 0, len(selectedRefs))
	for _, r := range selectedRefs {
		meta := metaByRef[r]
		tables = append(tables, engine.Table{Ref: r, Partitioned: meta.partitioned})
		oids = append(oids, meta.oid)
	}
	for i := range tables {
		byOID[metaByRef[tables[i].Ref].oid] = &tables[i]
	}

	if len(oids) == 0 {
		return &engine.Schema{Tables: nil}, nil
	}

	if err := loadColumns(ctx, conn, version, oids, byOID); err != nil {
		return nil, err
	}
	if err := loadKeys(ctx, conn, oids, byOID); err != nil {
		return nil, err
	}
	if err := loadForeignKeys(ctx, conn, oids, byOID); err != nil {
		return nil, err
	}
	if err := loadNullCollidingCols(ctx, conn, version, oids, byOID); err != nil {
		return nil, err
	}

	return &engine.Schema{Tables: tables}, nil
}

// loadNullCollidingCols fills each table's NullCollidingCols: the columns for which
// NULL values can collide in a non-primary UNIQUE index (see engine.Table). It reads
// pg_index directly rather than pg_constraint, so a bare unique INDEX — which Postgres
// reports with the same "violates unique constraint" wording — is caught as well as a
// declared constraint. Two shapes count:
//
//   - a plain unique index declared NULLS NOT DISTINCT (PG15+): its key columns;
//   - a unique index with an expression or a partial-index filter: every column it
//     references, conservatively — e.g. UNIQUE (email) WHERE parent IS NULL puts every
//     row in the index once parent is emptied, and UNIQUE (email, COALESCE(parent, 0))
//     maps every emptied parent to the same value. Expression/filter columns come from
//     pg_depend, where Postgres records an index's column dependencies.
//
// An ordinary (NULLS DISTINCT) unique is not listed: emptied values never clash there,
// so the cheaper chunked NULL-then-fill load stays safe. Catalog columns used here exist
// on every supported major; indnullsnotdistinct is gated on PG15.
func loadNullCollidingCols(ctx context.Context, conn *pgx.Conn, version int, oids []int64, byOID map[int64]*engine.Table) error {
	nullsNotDistinct := "false"
	if version >= pg150000 {
		nullsNotDistinct = "i.indnullsnotdistinct"
	}
	q := fmt.Sprintf(`
SELECT DISTINCT i.indrelid::bigint, a.attname
FROM pg_index i
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum > 0 AND NOT a.attisdropped
WHERE i.indrelid = ANY($1::oid[])
  AND i.indisunique AND NOT i.indisprimary
  AND (
        ((i.indexprs IS NOT NULL OR i.indpred IS NOT NULL)
          AND (a.attnum = ANY(i.indkey)
               OR EXISTS (SELECT 1 FROM pg_depend d
                          WHERE d.classid = 'pg_class'::regclass AND d.objid = i.indexrelid
                            AND d.refclassid = 'pg_class'::regclass AND d.refobjid = i.indrelid
                            AND d.refobjsubid = a.attnum)))
        OR (%s AND a.attnum = ANY(i.indkey))
      )
ORDER BY 1, 2`, nullsNotDistinct)

	rows, err := conn.Query(ctx, q, oids)
	if err != nil {
		return fmt.Errorf("postgres: introspect null-colliding unique columns: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var relid int64
		var col string
		if err := rows.Scan(&relid, &col); err != nil {
			return fmt.Errorf("postgres: scan null-colliding column: %w", err)
		}
		if t := byOID[relid]; t != nil {
			t.NullCollidingCols = append(t.NullCollidingCols, col)
		}
	}
	return rows.Err()
}

// candidate carries the minimal listing info plus the oid for follow-up queries.
type candidate struct {
	ref         engine.TableRef
	oid         int64
	partitioned bool
}

// listCandidateTables returns all ordinary/partitioned tables in user schemas,
// excluding system schemas and (on PG10+) partition children, which are copied
// via their parent.
func listCandidateTables(ctx context.Context, conn pgQuerier, version int) ([]candidate, error) {
	relkinds := "'r'"
	notChild := ""
	if version >= pg100000 {
		relkinds = "'r','p'"
		notChild = "AND c.relispartition = false"
	}
	q := fmt.Sprintf(`
SELECT c.oid::bigint, n.nspname, c.relname, (c.relkind = 'p') AS partitioned
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN (%s)
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.nspname NOT LIKE 'pg_toast%%'
  AND n.nspname NOT LIKE 'pg_temp%%'
  %s
ORDER BY n.nspname, c.relname`, relkinds, notChild)

	rows, err := conn.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("postgres: list tables: %w", err)
	}
	defer rows.Close()

	var out []candidate
	for rows.Next() {
		var oid int64
		var schema, name string
		var partitioned bool
		if err := rows.Scan(&oid, &schema, &name, &partitioned); err != nil {
			return nil, fmt.Errorf("postgres: scan table row: %w", err)
		}
		out = append(out, candidate{
			ref:         engine.TableRef{Schema: schema, Name: name},
			oid:         oid,
			partitioned: partitioned,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: list tables: %w", err)
	}
	return out, nil
}

// loadColumns fills each table's Columns, gating identity (PG10+) and generated
// (PG12+) on the server version.
func loadColumns(ctx context.Context, conn *pgx.Conn, version int, oids []int64, byOID map[int64]*engine.Table) error {
	generated := "false"
	identity := "false"
	if version >= pg120000 {
		generated = "(a.attgenerated = 's')"
	}
	if version >= pg100000 {
		identity = "(a.attidentity IN ('a', 'd'))"
	}
	// Legacy serial/bigserial is a plain integer with a `DEFAULT nextval(...)` — it is
	// NOT reported via attidentity, so detect the sequence-backed default separately
	// (version-agnostic: pg_attrdef + pg_get_expr exist on all supported majors). Kept
	// distinct from identity: the active-active id-allocation pre-flight treats both as
	// "locally allocated", but the apply path emits OVERRIDING SYSTEM VALUE only for true
	// identity columns (CLAUDE.md §6, §4.2).
	q := fmt.Sprintf(`
SELECT a.attrelid::bigint, a.attname,
       format_type(a.atttypid, a.atttypmod) AS data_type,
       (NOT a.attnotnull) AS nullable,
       %s AS generated,
       %s AS identity,
       EXISTS (SELECT 1 FROM pg_attrdef ad
               WHERE ad.adrelid = a.attrelid AND ad.adnum = a.attnum
                 AND pg_get_expr(ad.adbin, ad.adrelid) LIKE 'nextval(%%') AS default_sequence
FROM pg_attribute a
WHERE a.attrelid = ANY($1::oid[])
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY a.attrelid, a.attnum`, generated, identity)

	rows, err := conn.Query(ctx, q, oids)
	if err != nil {
		return fmt.Errorf("postgres: introspect columns: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var relid int64
		var c engine.Column
		if err := rows.Scan(&relid, &c.Name, &c.DataType, &c.Nullable, &c.Generated, &c.Identity, &c.DefaultSequence); err != nil {
			return fmt.Errorf("postgres: scan column: %w", err)
		}
		if t := byOID[relid]; t != nil {
			t.Columns = append(t.Columns, c)
		}
	}
	return rows.Err()
}

// loadKeys fills PrimaryKey and UniqueKeys from pg_constraint (contype p/u).
// Bare unique indexes without a backing constraint are not detected in v1 (a
// conservative, documented limitation): such a table is treated as key-less and
// skipped+warned rather than replicated on an unverified identity.
func loadKeys(ctx context.Context, conn *pgx.Conn, oids []int64, byOID map[int64]*engine.Table) error {
	q := `
SELECT con.conrelid::bigint,
       con.conname,
       (con.contype = 'p') AS is_primary,
       (SELECT array_agg(att.attname ORDER BY k.ord)
          FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
          JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = k.attnum
       ) AS cols
FROM pg_constraint con
WHERE con.conrelid = ANY($1::oid[])
  AND con.contype IN ('p', 'u')
ORDER BY con.conrelid, is_primary DESC, con.conname`

	rows, err := conn.Query(ctx, q, oids)
	if err != nil {
		return fmt.Errorf("postgres: introspect keys: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var relid int64
		var key engine.Key
		if err := rows.Scan(&relid, &key.Name, &key.IsPrimary, &key.Columns); err != nil {
			return fmt.Errorf("postgres: scan key: %w", err)
		}
		t := byOID[relid]
		if t == nil {
			continue
		}
		if key.IsPrimary {
			k := key
			t.PrimaryKey = &k
		} else {
			t.UniqueKeys = append(t.UniqueKeys, key)
		}
	}
	return rows.Err()
}

// loadForeignKeys fills each table's ForeignKeys from pg_constraint (contype f),
// resolving both child and parent schema-qualified names and column lists.
func loadForeignKeys(ctx context.Context, conn *pgx.Conn, oids []int64, byOID map[int64]*engine.Table) error {
	q := `
SELECT con.conrelid::bigint,
       con.conname,
       con.condeferrable,
       cn.nspname AS child_schema, cc.relname AS child_name,
       pn.nspname AS parent_schema, pc.relname AS parent_name,
       (SELECT array_agg(ca.attname ORDER BY ck.ord)
          FROM unnest(con.conkey) WITH ORDINALITY AS ck(attnum, ord)
          JOIN pg_attribute ca ON ca.attrelid = con.conrelid AND ca.attnum = ck.attnum
       ) AS child_cols,
       (SELECT array_agg(pa.attname ORDER BY pk.ord)
          FROM unnest(con.confkey) WITH ORDINALITY AS pk(attnum, ord)
          JOIN pg_attribute pa ON pa.attrelid = con.confrelid AND pa.attnum = pk.attnum
       ) AS parent_cols
FROM pg_constraint con
JOIN pg_class cc ON cc.oid = con.conrelid
JOIN pg_namespace cn ON cn.oid = cc.relnamespace
JOIN pg_class pc ON pc.oid = con.confrelid
JOIN pg_namespace pn ON pn.oid = pc.relnamespace
WHERE con.conrelid = ANY($1::oid[])
  AND con.contype = 'f'
ORDER BY con.conrelid, con.conname`

	rows, err := conn.Query(ctx, q, oids)
	if err != nil {
		return fmt.Errorf("postgres: introspect foreign keys: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var relid int64
		var fk engine.ForeignKey
		var childSchema, childName, parentSchema, parentName string
		if err := rows.Scan(&relid, &fk.Name, &fk.Deferrable,
			&childSchema, &childName, &parentSchema, &parentName,
			&fk.ChildCols, &fk.ParentCols); err != nil {
			return fmt.Errorf("postgres: scan foreign key: %w", err)
		}
		fk.Child = engine.TableRef{Schema: childSchema, Name: childName}
		fk.Parent = engine.TableRef{Schema: parentSchema, Name: parentName}
		if t := byOID[relid]; t != nil {
			t.ForeignKeys = append(t.ForeignKeys, fk)
		}
	}
	return rows.Err()
}

var _ engine.TableLister = (*Source)(nil)

// ListTables implements engine.TableLister: the candidate tables introspection lists,
// filtered by the selection, under the bounded-read time limit.
func (s *Source) ListTables(ctx context.Context, sel engine.Selection) ([]engine.TableRef, error) {
	if err := s.requireConn(); err != nil {
		return nil, err
	}
	version, err := serverVersion(ctx, s.conn)
	if err != nil {
		return nil, err
	}
	var refs []engine.TableRef
	err = inBoundedRead(ctx, s.conn, func(tx pgx.Tx) error {
		cands, err := listCandidateTables(ctx, tx, version)
		if err != nil {
			return err
		}
		refs = make([]engine.TableRef, len(cands))
		for i, c := range cands {
			refs[i] = c.ref
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return selectTables(refs, sel)
}
