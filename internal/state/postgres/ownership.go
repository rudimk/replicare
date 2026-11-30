package statepg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/state"
)

// Acquire takes the single-active ownership lock for a sync via a Postgres
// advisory lock (CLAUDE.md §9). The lock is held on a connection of its own, opened for
// it and closed when it is released (closing also ends the lock), never one of the
// pool's: each running sync holds its lock for the daemon's whole life, and holding pool
// connections starved the pool, so with as many syncs as the pool has connections every
// other state-store call waited for ever and every sync stopped (production, 4 syncs on a
// pool of 4).
//
// held=false means another session — in this or another process — already owns
// the sync, so a restarted/rescheduled pod stands by until the previous owner's
// session ends (its advisory lock is released automatically on disconnect). The
// signature is shaped so leader election can be layered on later without a
// redesign.
func (s *Store) Acquire(ctx context.Context, sync string) (held bool, release func() error, err error) {
	if err := s.requirePool(); err != nil {
		return false, nil, err
	}
	conn, err := pgx.Connect(ctx, buildDSN(engine.Named(s.cfg, engine.ConnName("lock", sync, ""))))
	if err != nil {
		return false, nil, fmt.Errorf("statepg: connect for the lock of %q: %w", sync, err)
	}
	closeConn := func() { _ = conn.Close(context.Background()) }

	key := advisoryKey(sync)
	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&locked); err != nil {
		closeConn()
		return false, nil, fmt.Errorf("statepg: try advisory lock for %q: %w", sync, err)
	}
	if !locked {
		closeConn()
		return false, nil, nil
	}

	release = func() error {
		defer closeConn()
		// Use a background context so release still runs during shutdown even if
		// the caller's context is already cancelled.
		if _, err := conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", key); err != nil {
			return fmt.Errorf("statepg: advisory unlock for %q: %w", sync, err)
		}
		return nil
	}
	return true, release, nil
}

// LockHolder reports whether a session holds a sync's ownership lock, and which one: its
// connection name, client address and since when it connected. It only reads pg_locks and
// never takes the lock, so it cannot stop a daemon from starting.
func (s *Store) LockHolder(ctx context.Context, sync string) (state.LockHolder, error) {
	if err := s.requirePool(); err != nil {
		return state.LockHolder{}, err
	}
	// pg_try_advisory_lock(bigint) is listed with the key's high 32 bits as classid, the
	// low 32 bits as objid, and objsubid 1.
	k := uint64(advisoryKey(sync))
	var h state.LockHolder
	var since *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT coalesce(a.application_name, ''), coalesce(host(a.client_addr), 'local'), a.backend_start
		FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
		  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND l.classid::bigint = $1 AND l.objid::bigint = $2
		LIMIT 1`, int64(k>>32), int64(k&0xffffffff)).Scan(&h.App, &h.Client, &since)
	if errors.Is(err, pgx.ErrNoRows) {
		return state.LockHolder{}, nil
	}
	if err != nil {
		return state.LockHolder{}, fmt.Errorf("statepg: who holds the lock of %q: %w", sync, err)
	}
	h.Held = true
	if since != nil {
		h.Since = *since
	}
	return h, nil
}

// advisoryKey derives a stable 64-bit advisory-lock key from a sync name via
// FNV-1a. Collisions across differently-named syncs are astronomically unlikely
// at 64 bits; a collision would merely serialize two syncs' ownership, never
// corrupt state.
func advisoryKey(sync string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(sync))
	return int64(h.Sum64())
}

// RecordEvent persists an operational event for the status API / audit trail.
func (s *Store) RecordEvent(ctx context.Context, e state.Event) error {
	if err := s.requirePool(); err != nil {
		return err
	}
	var attrs []byte
	if e.Attrs != nil {
		b, err := json.Marshal(e.Attrs)
		if err != nil {
			return fmt.Errorf("statepg: encode event attrs: %w", err)
		}
		attrs = b
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO replicare_state.events
			(sync, target, schema_name, table_name, level, event, message, attrs)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)`,
		nullIfEmpty(e.Sync), nullIfEmpty(e.Target), nullIfEmpty(e.Table.Schema), nullIfEmpty(e.Table.Name),
		e.Level, e.Event, nullIfEmpty(e.Message), attrsParam(attrs))
	if err != nil {
		return fmt.Errorf("statepg: record event %q: %w", e.Event, err)
	}
	return nil
}

// nullIfEmpty maps "" to a SQL NULL so optional event columns stay null rather
// than empty strings.
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// attrsParam maps nil JSON to a SQL NULL (rather than an empty jsonb).
func attrsParam(b []byte) any {
	if b == nil {
		return nil
	}
	return string(b)
}
