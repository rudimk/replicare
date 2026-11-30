package postgres

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/rudimk/replicare/internal/engine"
)

// `replicare doctor` (engine.Doctor). Every read runs under the server-side time limit of
// inBoundedRead, so a slow read is cancelled by the server and the connection stays
// usable, and every read is a catalog or statistics view, or a change queue that holds
// rows: nothing reads a user table. Version-dependent views are only read where the
// server has them; a read the role may not make is reported as a note, never an error.

var (
	_ engine.Doctor = (*Source)(nil)
	_ engine.Doctor = (*Sink)(nil)
)

// maxDoctorSessions caps the long-running sessions listed.
const maxDoctorSessions = 10

// Checkup implements engine.Doctor for the source: the shared snapshot plus capture and
// the change queues of the tables the selection matches.
func (s *Source) Checkup(ctx context.Context, req engine.CheckupRequest) (engine.Checkup, error) {
	if err := s.requireConn(); err != nil {
		return engine.Checkup{}, err
	}
	c, err := checkup(ctx, s.conn)
	if err != nil {
		return c, err
	}
	c.Captured, c.ReplicareBytes = 0, -1
	relIDs, problems, err := s.captureState(ctx, req.Selection)
	switch {
	case isUndefinedTable(err):
		c.Notes = append(c.Notes, "capture is not installed on this database (no replicare schema)")
		return c, nil
	case err != nil:
		c.Notes = append(c.Notes, "capture: "+err.Error())
		return c, nil
	}
	c.Captured, c.CaptureProblems = len(relIDs), problems
	if n, err := replicareBytes(ctx, s.conn); err == nil {
		c.ReplicareBytes = n
	} else {
		c.Notes = append(c.Notes, "size of replicare's change queues: "+err.Error())
	}

	refs := make([]engine.TableRef, 0, len(relIDs))
	for ref := range relIDs {
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].String() < refs[j].String() })
	present, err := s.TablesWithChanges(ctx, refs)
	if err != nil {
		c.Notes = append(c.Notes, "which change queues hold rows: "+err.Error())
		return c, nil
	}
	c.Queues = map[engine.TargetID]engine.QueueState{}
	for _, tgt := range req.Targets {
		var q engine.QueueState
		for _, ref := range refs {
			if !present[ref] {
				continue
			}
			bl, err := s.deltaBacklogByRel(ctx, relIDs[ref], tgt)
			if err != nil {
				c.Notes = append(c.Notes, fmt.Sprintf("queue of %s for %s: %v", ref, tgt, err))
				continue
			}
			if bl.Rows > 0 || bl.HasBacklog {
				q.Tables++
				q.Rows += bl.Rows
				q.Estimated = q.Estimated || bl.Estimated
				q.Oldest = max(q.Oldest, bl.OldestAge)
			}
		}
		c.Queues[tgt] = q
	}
	return c, nil
}

// Checkup implements engine.Doctor for a target.
func (s *Sink) Checkup(ctx context.Context, _ engine.CheckupRequest) (engine.Checkup, error) {
	if s.conn == nil {
		return engine.Checkup{}, errNotConnected("doctor checkup")
	}
	c, err := checkup(ctx, s.conn)
	c.ReplicareBytes = -1
	return c, err
}

// SampleWrites implements engine.Doctor for the source.
func (s *Source) SampleWrites(ctx context.Context, sel engine.Selection) (engine.WriteSample, error) {
	if err := s.requireConn(); err != nil {
		return engine.WriteSample{}, err
	}
	return sampleWrites(ctx, s.conn, sel, true)
}

// SampleWrites implements engine.Doctor for a target.
func (s *Sink) SampleWrites(ctx context.Context, sel engine.Selection) (engine.WriteSample, error) {
	if s.conn == nil {
		return engine.WriteSample{}, errNotConnected("doctor write sample")
	}
	return sampleWrites(ctx, s.conn, sel, false)
}

// checkup reads what source and target share: version, size, connections, long-running
// sessions and replication slots.
func checkup(ctx context.Context, conn *pgx.Conn) (engine.Checkup, error) {
	c := engine.Checkup{DBBytes: -1, Connections: engine.ConnectionUse{Total: -1}}
	ver, err := serverVersion(ctx, conn)
	if err != nil {
		return c, err
	}
	_ = inBoundedRead(ctx, conn, func(q pgx.Tx) error {
		return q.QueryRow(ctx, "SHOW server_version").Scan(&c.Server)
	})
	if err := inBoundedRead(ctx, conn, func(q pgx.Tx) error {
		return q.QueryRow(ctx, "SELECT pg_database_size(current_database())").Scan(&c.DBBytes)
	}); err != nil {
		c.DBBytes = -1
		c.Notes = append(c.Notes, "database size: "+err.Error())
	}
	if err := readConnections(ctx, conn, ver, &c.Connections); err != nil {
		c.Notes = append(c.Notes, "connections: "+err.Error())
	}
	sessions, err := readSessions(ctx, conn, ver)
	if err != nil {
		c.Notes = append(c.Notes, "long-running sessions: "+err.Error())
	}
	c.Sessions = sessions
	slots, err := readSlots(ctx, conn, ver)
	if err != nil {
		c.Notes = append(c.Notes, "replication slots: "+err.Error())
	}
	c.Slots = slots
	settings, err := readSettings(ctx, conn, ver)
	if err != nil {
		c.Notes = append(c.Notes, "database and role settings: "+err.Error())
	}
	c.Settings = settings
	return c, nil
}

// readSettings lists the database and role defaults (ALTER DATABASE / ROLE … SET) that put
// sessions in replica mode or make them read-only, for this database or all of them.
func readSettings(ctx context.Context, conn *pgx.Conn, ver int) ([]string, error) {
	if ver < 90000 {
		return nil, nil // pg_db_role_setting arrived in 9.0
	}
	var out []string
	err := inBoundedRead(ctx, conn, func(tx pgx.Tx) error {
		// unnest in the select list, not LATERAL: old servers (before 9.3) have no LATERAL.
		rows, err := tx.Query(ctx, `SELECT coalesce('role ' || r.rolname, 'every role'),
			coalesce('database ' || d.datname, 'every database'), s.cfg
			FROM (SELECT setrole, setdatabase, unnest(setconfig) AS cfg FROM pg_db_role_setting) s
			LEFT JOIN pg_roles r ON r.oid = s.setrole
			LEFT JOIN pg_database d ON d.oid = s.setdatabase
			WHERE (s.setdatabase = 0 OR d.datname = current_database())
			  AND (s.cfg ILIKE 'session_replication_role=%' OR s.cfg ILIKE 'default_transaction_read_only=%')
			ORDER BY 1, 2, 3`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var role, db, cfg string
			if err := rows.Scan(&role, &db, &cfg); err != nil {
				return err
			}
			out = append(out, role+" in "+db+": "+cfg)
		}
		return rows.Err()
	})
	return out, err
}

func readConnections(ctx context.Context, conn *pgx.Conn, ver int, use *engine.ConnectionUse) error {
	if ver < 90000 {
		return errors.New("not shown before Postgres 9.0")
	}
	clients := ""
	if ver >= 100000 {
		clients = " WHERE backend_type = 'client backend'"
	}
	return inBoundedRead(ctx, conn, func(q pgx.Tx) error {
		if err := q.QueryRow(ctx, "SELECT (SELECT count(*) FROM pg_stat_activity"+clients+")::int, current_setting('max_connections')::int").
			Scan(&use.Total, &use.Max); err != nil {
			return err
		}
		rows, err := q.Query(ctx, `SELECT application_name, count(*)::int FROM pg_stat_activity
			WHERE datname = current_database() AND application_name LIKE 'replicare/%' GROUP BY 1`)
		if err != nil {
			return err
		}
		defer rows.Close()
		use.Replicare = map[string]int{}
		for rows.Next() {
			var name string
			var n int
			if err := rows.Scan(&name, &n); err != nil {
				return err
			}
			use.Replicare[name] = n
		}
		return rows.Err()
	})
}

func readSessions(ctx context.Context, conn *pgx.Conn, ver int) ([]engine.Session, error) {
	var q string
	switch {
	case ver >= 90600:
		q = `SELECT pid, coalesce(usename, ''), coalesce(application_name, ''), coalesce(state, ''),
			coalesce(wait_event_type || ': ' || wait_event, ''),
			coalesce(extract(epoch FROM now() - query_start), 0)::float8,
			pg_blocking_pids(pid), left(coalesce(query, ''), 200)
			FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid() AND state IS DISTINCT FROM 'idle'
			  AND (now() - query_start > interval '1 minute' OR wait_event_type = 'Lock')
			ORDER BY query_start LIMIT ` + fmt.Sprint(maxDoctorSessions)
	case ver >= 90200:
		q = `SELECT pid, coalesce(usename, ''), coalesce(application_name, ''), coalesce(state, ''),
			CASE WHEN waiting THEN 'Lock' ELSE '' END,
			coalesce(extract(epoch FROM now() - query_start), 0)::float8,
			'{}'::int[], left(coalesce(query, ''), 200)
			FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid() AND state IS DISTINCT FROM 'idle'
			  AND (now() - query_start > interval '1 minute' OR waiting)
			ORDER BY query_start LIMIT ` + fmt.Sprint(maxDoctorSessions)
	default:
		return nil, errors.New("not shown before Postgres 9.2")
	}
	var out []engine.Session
	err := inBoundedRead(ctx, conn, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, q)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var s engine.Session
			var secs float64
			var blockers []int32
			if err := rows.Scan(&s.PID, &s.User, &s.App, &s.State, &s.Wait, &secs, &blockers, &s.Query); err != nil {
				return err
			}
			s.Running = time.Duration(secs * float64(time.Second))
			for _, b := range blockers {
				s.BlockedBy = append(s.BlockedBy, int(b))
			}
			out = append(out, s)
		}
		return rows.Err()
	})
	return out, err
}

func readSlots(ctx context.Context, conn *pgx.Conn, ver int) ([]engine.Slot, error) {
	var held string
	switch {
	case ver >= 100000:
		held = "pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)"
	case ver >= 90400:
		held = "pg_xlog_location_diff(pg_current_xlog_location(), restart_lsn)"
	default:
		return nil, nil // no replication slots before 9.4
	}
	var out []engine.Slot
	err := inBoundedRead(ctx, conn, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT slot_name::text, coalesce(slot_type, ''), active,
			CASE WHEN pg_is_in_recovery() OR restart_lsn IS NULL THEN -1 ELSE `+held+` END::bigint
			FROM pg_replication_slots ORDER BY 1`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var s engine.Slot
			if err := rows.Scan(&s.Name, &s.Type, &s.Active, &s.HeldBytes); err != nil {
				return err
			}
			out = append(out, s)
		}
		return rows.Err()
	})
	return out, err
}

// captureState returns the rel_id of every captured table the selection matches, and
// a line for each whose capture would miss changes.
func (s *Source) captureState(ctx context.Context, sel engine.Selection) (map[engine.TableRef]int, []string, error) {
	relIDs := map[engine.TableRef]int{}
	var problems []string
	err := inBoundedRead(ctx, s.conn, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT c.schema_name, c.table_name, c.rel_id,
			CASE WHEN r.oid IS NULL THEN 'the table no longer exists'
			     WHEN t.oid IS NULL THEN 'its capture trigger is missing'
			     WHEN t.tgenabled = 'D' THEN 'its capture trigger is switched off'
			     WHEN t.tgenabled = 'R' THEN 'its capture trigger fires only in replica mode'
			     ELSE '' END
			FROM replicare.captured c
			LEFT JOIN pg_namespace n ON n.nspname = c.schema_name
			LEFT JOIN pg_class r ON r.relnamespace = n.oid AND r.relname = c.table_name
			LEFT JOIN pg_trigger t ON t.tgrelid = r.oid AND t.tgname = 'replicare_trg_' || c.rel_id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		var all []engine.TableRef
		ids := map[engine.TableRef]int{}
		trouble := map[engine.TableRef]string{}
		for rows.Next() {
			var ref engine.TableRef
			var id int
			var problem string
			if err := rows.Scan(&ref.Schema, &ref.Name, &id, &problem); err != nil {
				return err
			}
			all = append(all, ref)
			ids[ref] = id
			if problem != "" {
				trouble[ref] = problem
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		matched, err := selectTables(all, sel)
		if err != nil {
			return err
		}
		for _, ref := range matched {
			relIDs[ref] = ids[ref]
			if p := trouble[ref]; p != "" {
				problems = append(problems, ref.String()+": "+p)
			}
		}
		sort.Strings(problems)
		return nil
	})
	return relIDs, problems, err
}

// replicareBytes is the size of every table in the replicare schema (queues, track).
func replicareBytes(ctx context.Context, conn *pgx.Conn) (int64, error) {
	var n int64
	err := inBoundedRead(ctx, conn, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0)::bigint
			FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'replicare' AND c.relkind = 'r'`).Scan(&n)
	})
	return n, err
}

// sampleWrites reads the write counters: the next transaction id (any write on the
// server takes one), rows written in this database and in the selected tables (from the
// statistics views), and, on a source, the capture sequence every captured change
// draws from.
func sampleWrites(ctx context.Context, conn *pgx.Conn, sel engine.Selection, source bool) (engine.WriteSample, error) {
	w := engine.WriteSample{At: time.Now(), ServerTxn: -1, DBRows: -1, SelectedRows: -1, Captured: -1}
	err := inBoundedRead(ctx, conn, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT txid_snapshot_xmax(txid_current_snapshot()),
			(SELECT tup_inserted + tup_updated + tup_deleted FROM pg_stat_database WHERE datname = current_database())`).
			Scan(&w.ServerTxn, &w.DBRows); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT schemaname::text, relname::text, n_tup_ins + n_tup_upd + n_tup_del
			FROM pg_stat_user_tables WHERE schemaname <> 'replicare'`)
		if err != nil {
			return err
		}
		var refs []engine.TableRef
		written := map[engine.TableRef]int64{}
		for rows.Next() {
			var ref engine.TableRef
			var n int64
			if err := rows.Scan(&ref.Schema, &ref.Name, &n); err != nil {
				rows.Close()
				return err
			}
			refs = append(refs, ref)
			written[ref] = n
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		matched, err := selectTables(refs, sel)
		if err != nil {
			return err
		}
		w.SelectedRows = 0
		for _, ref := range matched {
			w.SelectedRows += written[ref]
		}
		return nil
	})
	if err != nil {
		return w, err
	}
	if source {
		err := inBoundedRead(ctx, conn, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, "SELECT last_value FROM replicare.delta_seq").Scan(&w.Captured)
		})
		if err != nil {
			w.Captured = -1
			if !isUndefinedTable(err) {
				return w, err
			}
		}
	}
	return w, nil
}

// isUndefinedTable reports a missing relation (42P01): capture not installed.
func isUndefinedTable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42P01"
}
