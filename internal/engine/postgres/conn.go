package postgres

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/rudimk/replicare/internal/engine"
)

// Connection resilience defaults (fail fast on a dead peer instead of hanging).
// A short TCP keepalive detects a silently-dropped socket — RDS failover, an idle
// NAT/LB reap — within ~keepalive+probes without killing an in-flight query, so a
// stalled drain surfaces as an error the pipeline can reconnect from, rather than
// blocking the streaming loop indefinitely.
const (
	dialTimeout   = 10 * time.Second
	dialKeepAlive = 30 * time.Second
)

// sessionGUCs is the session-GUC canonicalization applied on EVERY source-read
// and target-write connection (CLAUDE.md §4.2). These change *formatting only*
// and require no special privileges; they make text COPY round-trip faithfully
// across very different server versions. See the CLAUDE.md §4.2 table.
//
// lc_monetary is intentionally NOT pinned here: it is locale-dependent, only
// affects the `money` type (which we warn against), and SET lc_monetary can fail
// if the locale is unavailable on the server. It is pinned opportunistically by
// pinMoneyLocale only when a selected table actually uses `money`.
var sessionGUCs = []struct{ name, value string }{
	{"DateStyle", "ISO, YMD"},     // unambiguous date text + input order
	{"TimeZone", "UTC"},           // deterministic timestamptz render/parse
	{"extra_float_digits", "3"},   // round-trippable float4/float8 (critical <PG12)
	{"IntervalStyle", "postgres"}, // stable interval text
	{"bytea_output", "hex"},       // consistent bytea text
	{"client_encoding", "UTF8"},   // well-defined transcoding; invalid bytes error loudly
}

// sslmodeParam maps our engine.TLSMode to the libpq sslmode connection keyword.
// pgx honours the standard libpq sslmode spectrum (CLAUDE.md §11).
func sslmodeParam(m engine.TLSMode) string {
	if m == "" {
		return defaultSSLMode
	}
	return string(m)
}

// pgxConfig builds a *pgx.ConnConfig from a resolved engine.ConnConfig. It sets
// the sslmode and threads any extra Params through as connection parameters, but
// does not open a connection.
func pgxConfig(cc engine.ConnConfig) (*pgx.ConnConfig, error) {
	// Build a keyword/value DSN so pgx parses sslmode and params the libpq way.
	kv := map[string]string{
		"host":     cc.Host,
		"port":     fmt.Sprintf("%d", cc.Port),
		"dbname":   cc.Database,
		"user":     cc.User,
		"password": cc.Password,
		"sslmode":  sslmodeParam(cc.TLS),
	}
	for k, v := range cc.Params {
		// Never let a caller-supplied param override the fields we control.
		if _, reserved := kv[k]; reserved {
			return nil, fmt.Errorf("postgres: connection param %q is reserved", k)
		}
		kv[k] = v
	}

	// Deterministic DSN ordering keeps errors and logs stable across runs.
	keys := make([]string, 0, len(kv))
	for k := range kv {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%s=%s", k, quoteDSNValue(kv[k]))
	}

	cfg, err := pgx.ParseConfig(b.String())
	if err != nil {
		return nil, fmt.Errorf("postgres: parse connection config: %w", err)
	}
	// Bound the initial dial and set an explicit TCP keepalive so a dead peer is
	// detected promptly (pgx's default keepalive is 5m). This never interrupts a
	// live query — it only surfaces a broken socket as an error the pipeline can
	// reconnect from, instead of a hang that wedges the streaming loop.
	cfg.ConnectTimeout = dialTimeout
	cfg.DialFunc = (&net.Dialer{Timeout: dialTimeout, KeepAlive: dialKeepAlive}).DialContext
	return cfg, nil
}

// quoteDSNValue quotes a libpq keyword/value DSN value if it is empty or contains
// characters that would otherwise break parsing (space, quote, backslash).
func quoteDSNValue(v string) string {
	if v == "" {
		return "''"
	}
	if !strings.ContainsAny(v, " '\\") {
		return v
	}
	r := strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	return "'" + r.Replace(v) + "'"
}

// connect opens a pgx connection and applies session-GUC canonicalization before
// returning it. Every connection replicare opens — source or target — goes
// through here so the §4.2 canonicalization is never accidentally skipped.
func connect(ctx context.Context, cc engine.ConnConfig) (*pgx.Conn, error) {
	cfg, err := pgxConfig(cc)
	if err != nil {
		return nil, err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: connect to %s:%d/%s: %w", cc.Host, cc.Port, cc.Database, err)
	}
	if err := applySessionGUCs(ctx, conn); err != nil {
		_ = conn.Close(ctx)
		return nil, err
	}
	nameSession(ctx, conn, cc)
	return conn, nil
}

// nameSession labels the session with cc.AppName (pg_stat_activity.application_name), so
// the database's own view of its sessions says which are replicare's and what each does.
// It is a SET after connecting, not a connection parameter: a server older than 9.0 has
// no application_name and would refuse the connection over it. A failed SET is ignored —
// a label is never worth a connection — and a name the user set in params is kept.
func nameSession(ctx context.Context, conn *pgx.Conn, cc engine.ConnConfig) {
	if cc.AppName == "" {
		return
	}
	if _, own := cc.Params["application_name"]; own {
		return
	}
	_, _ = conn.Exec(ctx, "SET application_name = "+quoteLiteral(cc.AppName))
}

// applySessionGUCs pins the canonicalization GUCs on an open connection. Each is
// a session-level SET requiring no special privilege (CLAUDE.md §4.2).
func applySessionGUCs(ctx context.Context, conn *pgx.Conn) error {
	for _, g := range sessionGUCs {
		// GUC names are from our fixed allowlist above (never user input), so
		// interpolating the name is safe; the value is a fixed literal too.
		if _, err := conn.Exec(ctx, fmt.Sprintf("SET %s = %s", g.name, quoteLiteral(g.value))); err != nil {
			return fmt.Errorf("postgres: canonicalize session (SET %s): %w", g.name, err)
		}
	}
	return nil
}

// quoteLiteral single-quotes a SQL string literal, doubling embedded quotes. Used
// only for our fixed GUC values, but kept correct regardless.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// serverVersion returns the numeric server version (e.g. 90600 for 9.6, 170000
// for 17) so version-tolerant code paths can branch (CLAUDE.md §1.6). It reads
// the server_version_num GUC, which exists on every supported server. SHOW
// yields a text value, so we scan a string and parse it.
func serverVersion(ctx context.Context, conn *pgx.Conn) (int, error) {
	var s string
	if err := conn.QueryRow(ctx, "SHOW server_version_num").Scan(&s); err != nil {
		return 0, fmt.Errorf("postgres: read server_version_num: %w", err)
	}
	num, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0, fmt.Errorf("postgres: parse server_version_num %q: %w", s, err)
	}
	return num, nil
}

// boundedReadTimeout is the server-side limit on a best-effort read: database and table
// sizes, row estimates. The server cancels a statement that runs past it and the
// connection stays usable. A deadline on the Go context would do the opposite: pgx gives
// up on a query whose context expires by closing the connection, and these reads share
// the connection that streaming runs on, so a slow size query once closed it under the
// next pass (decision, 0.8.4, from production).
const boundedReadTimeout = "30s"

// inBoundedRead runs fn inside a read transaction whose statements the server stops
// after boundedReadTimeout. The transaction is rolled back: fn only reads.
func inBoundedRead(ctx context.Context, conn *pgx.Conn, fn func(q pgx.Tx) error) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '"+boundedReadTimeout+"'"); err != nil {
		return err
	}
	return fn(tx)
}

// pgQuerier is what a read needs from a connection: a *pgx.Conn or a pgx.Tx.
type pgQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// queryLimitMargin is how long before the caller's deadline the server gives up on a
// read in withQueryLimit: enough for the cancellation to come back over the network.
const queryLimitMargin = 2 * time.Second

// withQueryLimit runs a read so that a deadline on ctx is kept by the server, not by
// pgx. pgx gives up on a query whose context expires by closing the connection; the
// operator commands (status, verify) read many tables over one connection, so one slow
// table closed it and every table after it failed with "conn closed" (production,
// 0.8.6). Here the read runs in a transaction whose statement_timeout ends a little
// before the deadline: a slow query is cancelled by the server and the connection stays
// usable. Without a deadline fn runs directly. The transaction is rolled back (fn reads).
func withQueryLimit(ctx context.Context, conn *pgx.Conn, fn func(q pgQuerier) error) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		return fn(conn)
	}
	left := time.Until(deadline)
	limit := left - max(queryLimitMargin, left/10)
	if limit < 100*time.Millisecond {
		// Too little time to start a query the server could finish and still answer.
		return fmt.Errorf("postgres: not enough time left for the query (%s): %w", left.Round(time.Millisecond), context.DeadlineExceeded)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		// Not on ctx: it may be about to expire, and an expired rollback closes the connection.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = tx.Rollback(rctx)
	}()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", limit.Milliseconds())); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		if isQueryCanceled(err) {
			return fmt.Errorf("%w (it ran past the %s limit for one query; the connection is still usable)%w", err, left.Round(time.Second), timeoutMark{})
		}
		return err
	}
	return nil
}

// timeoutMark makes a wrapped error match engine.ErrQueryTimeout (errors.Is) without
// adding its text to the message, which already says what happened.
type timeoutMark struct{}

func (timeoutMark) Error() string        { return "" }
func (timeoutMark) Is(target error) bool { return target == engine.ErrQueryTimeout }

// isQueryCanceled reports a statement the server cancelled (57014: statement_timeout).
func isQueryCanceled(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "57014"
}

// limited is withQueryLimit for a read that returns a value.
func limited[T any](ctx context.Context, conn *pgx.Conn, fn func(q pgQuerier) (T, error)) (T, error) {
	var out T
	err := withQueryLimit(ctx, conn, func(q pgQuerier) error {
		var err error
		out, err = fn(q)
		return err
	})
	return out, err
}
