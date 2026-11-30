package engine

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"
)

// TransientConstraintError marks an apply failure — typically an FK violation —
// that can resolve on a later drain pass once the missing dependency lands
// (CLAUDE.md §3.3 retry fallback: cycles, self-references, cross-pass deps).
// Engines wrap the underlying driver error; the drain loop retries these with
// bounded backoff and halts loud on anything else (or on exhaustion).
type TransientConstraintError struct {
	Err error
	// Unique marks a unique-key clash (rather than an FK violation) in a streaming
	// upsert: a row the source has since deleted, or changed, still holds the unique
	// value the incoming row needs. Deleting the rows now gone from the source frees it,
	// so the table's delete phase still runs and the upsert is retried next pass.
	Unique bool
}

func (e *TransientConstraintError) Error() string { return e.Err.Error() }
func (e *TransientConstraintError) Unwrap() error { return e.Err }

// IsTransientConstraint reports whether err is (or wraps) a transient
// constraint violation eligible for the retry fallback.
func IsTransientConstraint(err error) bool {
	var t *TransientConstraintError
	return errors.As(err, &t)
}

// IsTransientUnique reports whether err is a transient unique-key clash (see
// TransientConstraintError.Unique).
func IsTransientUnique(err error) bool {
	var t *TransientConstraintError
	return errors.As(err, &t) && t.Unique
}

// TLSMode mirrors the libpq sslmode spectrum (CLAUDE.md §11). Connections are
// configurable per endpoint, disable -> verify-full.
type TLSMode string

const (
	TLSDisable    TLSMode = "disable"
	TLSAllow      TLSMode = "allow"
	TLSPrefer     TLSMode = "prefer"
	TLSRequire    TLSMode = "require"
	TLSVerifyCA   TLSMode = "verify-ca"
	TLSVerifyFull TLSMode = "verify-full"
)

// ConnConfig is a resolved connection descriptor for one endpoint (source or
// target). Secrets are already resolved here (inline or env override happens in
// the config layer, CLAUDE.md §11) — this struct carries the concrete password.
type ConnConfig struct {
	Host     string
	Port     int
	Database string
	User     string
	Password string
	TLS      TLSMode
	// Params carries extra driver/connection parameters. Session GUC
	// canonicalization (DateStyle, TimeZone, extra_float_digits, ...) is applied
	// by the implementation, not configured here (CLAUDE.md §4.2).
	Params map[string]string
	// AppName names the connections opened with this config, so a database's own view of
	// its sessions (Postgres pg_stat_activity.application_name, MySQL's connection
	// attributes) says which are replicare's and what each does (see ConnName). Empty =
	// unnamed. Purely a label: an engine or server that cannot carry it connects anyway.
	AppName string
}

// ConnName is the name replicare gives a connection: "replicare/<role>" followed by the
// sync (or cluster edge) and the target it serves, when there is one, e.g.
// "replicare/stream/orders/dst". role says what the connection does (stream, worker,
// background, status, verify, doctor, …). Postgres keeps the first 63 bytes.
func ConnName(role, sync, target string) string {
	parts := []string{"replicare", role}
	if sync != "" {
		parts = append(parts, sync)
	}
	if target != "" {
		parts = append(parts, target)
	}
	return strings.Join(parts, "/")
}

// Named returns cc with its connections named name (see ConnConfig.AppName).
func Named(cc ConnConfig, name string) ConnConfig {
	cc.AppName = name
	return cc
}

// Engine is a database engine implementation (postgres, mysql, redis). It is the
// factory for that engine's Source and Sink. Registered via the package registry.
type Engine interface {
	// Name is the engine identifier used in config, e.g. "postgres".
	Name() string
	// NewSource constructs (does not yet connect) a Source for the endpoint.
	NewSource(cfg ConnConfig) (Source, error)
	// NewSink constructs (does not yet connect) a Sink for the endpoint.
	NewSink(cfg ConnConfig) (Sink, error)
	// Preflight classifies an introspected source against an introspected
	// target into a neutral report (M1). Engine-specific type rules live in the
	// implementation; inputs and output are engine-neutral (CLAUDE.md §4.2).
	Preflight(syncName string, srcVersion, tgtVersion int, source, target *Schema) *PreflightReport
}

// Source is the read side of replication: introspection, trigger-based capture,
// chunked initial copy, and dirty-key delta consumption (CLAUDE.md §3, §4).
//
// This interface is the contract; concrete methods are implemented per milestone
// (introspection M1, capture M3, copy M4, delta M5). It will grow as those land.
type Source interface {
	// Connect opens the connection and applies session-GUC canonicalization.
	Connect(ctx context.Context) error
	Close(ctx context.Context) error
	// HealthCheck verifies the connection is alive with a cheap round-trip,
	// bounded by ctx (so a dead socket fails fast rather than hanging). A non-nil
	// return signals the pipeline to reconnect (Close + Connect) — the daemon's
	// recovery from a dropped connection / DB failover / idle reap without a
	// process restart.
	HealthCheck(ctx context.Context) error
	// ServerVersion returns the source server version number (e.g. 90600 for
	// 9.6) so version-tolerant code paths can branch (CLAUDE.md §1.6).
	ServerVersion(ctx context.Context) (int, error)

	// Introspect returns the schema for the selected tables (M1).
	Introspect(ctx context.Context, sel Selection) (*Schema, error)

	// InstallCapture / RemoveCapture manage the replicare schema, per-table delta
	// tables, track tables, and triggers on the source (M3).
	InstallCapture(ctx context.Context, tables []TableRef) error
	RemoveCapture(ctx context.Context, tables []TableRef) error

	// PlanChunks computes balanced copy chunks for a table (keyset/ctid; M4).
	PlanChunks(ctx context.Context, t TableRef, opts ChunkOptions) ([]Chunk, error)
	// CopyChunk streams one chunk as text COPY into w (M4).
	CopyChunk(ctx context.Context, c Chunk, w io.Writer) error

	// ReadDirtyKeys returns unconsumed delta keys for (target, table) via
	// set-difference against the track table (M5, CLAUDE.md §3.3).
	ReadDirtyKeys(ctx context.Context, t TableRef, target TargetID, max int) ([]DirtyKey, error)
	// RereadCurrent streams the current source values for the given keys as text
	// COPY into w (faithful re-read; M5, CLAUDE.md §4.2).
	RereadCurrent(ctx context.Context, t TableRef, keys []KeyValues, w io.Writer) error
	// ConfirmConsumed records the delta ids as consumed for (target, table) and
	// is what later enables purge. Delete-by-delta_id discipline (CLAUDE.md §3.3).
	ConfirmConsumed(ctx context.Context, t TableRef, target TargetID, ids []DeltaID) error
	// Purge removes deltas consumed by all configured targets, subject to
	// retention (M5c). targets is the FULL configured target set for the sync:
	// "consumed by all" is only decidable against the complete set (a target that
	// has consumed nothing has no track rows yet still pins the queue). A target
	// pushing the queue past the retention cap is sacrificed — its track is reset
	// and it is returned in PurgeStats.TargetsReseeded for the orchestration to
	// mark needs-reseed (Purge itself never touches the StateStore, CLAUDE.md §9).
	Purge(ctx context.Context, t TableRef, targets []TargetID, ret RetentionPolicy) (PurgeStats, error)

	// DeltaBacklog reports a target's unconsumed-delta backlog for a table (the
	// delta MINUS track_target set) for retention decisions and F2 telemetry
	// (CLAUDE.md §3.4, §10): row count, estimated on-disk bytes, and the age of
	// the oldest unconsumed delta.
	DeltaBacklog(ctx context.Context, t TableRef, target TargetID) (DeltaBacklog, error)
}

// Sink is the write side: introspection, bulk load, and faithful, FK-ordered,
// per-component-transactional apply (CLAUDE.md §3.3, §4.2, §8.1).
type Sink interface {
	Connect(ctx context.Context) error
	Close(ctx context.Context) error
	// HealthCheck verifies the connection is alive with a cheap round-trip,
	// bounded by ctx. A non-nil return signals the pipeline to reconnect
	// (Close + Connect), recovering from a dropped connection / DB failover /
	// idle reap without a process restart.
	HealthCheck(ctx context.Context) error
	ServerVersion(ctx context.Context) (int, error)

	// Introspect returns the (pre-existing) target schema for pre-flight (M1).
	Introspect(ctx context.Context, sel Selection) (*Schema, error)

	// BulkLoad streams a text COPY (r) into the target table for initial copy
	// (M4). cols is the explicit, name-matched column list (CLAUDE.md §4.2). It
	// returns the number of rows loaded (for the rows-copied progress metric).
	BulkLoad(ctx context.Context, t TableRef, cols []string, r io.Reader, mode LoadMode) (int64, error)

	// DeleteRange deletes target rows in the half-open key range [lo, hi) (a nil
	// bound is unbounded on that side), used to clear an incomplete chunk's rows
	// before re-COPY on resume (CLAUDE.md §4.1). Keys are faithful text values.
	DeleteRange(ctx context.Context, t TableRef, lo, hi KeyValues) error

	// ApplyPass applies one streaming drain pass for a table (CLAUDE.md §3.3): in
	// one transaction, upsert the re-read present rows and delete the dirtyKeys
	// now absent at the source. reread is the faithful text COPY of current
	// source rows for the dirty keys; cols is the name-matched column list.
	ApplyPass(ctx context.Context, t TableRef, cols []string, dirtyKeys []KeyValues, reread io.Reader) error

	// BeginApply starts a transaction scoped to one FK component so a drain
	// pass applies atomically (CLAUDE.md §8.1). Upserts and deletes within it are
	// ordered parent->child / child->parent by the caller. `cyclic` reports
	// whether the component contains an FK cycle/self-reference, so an engine can
	// choose a cycle-safe strategy: Postgres defers all FK checks to commit
	// regardless (SET CONSTRAINTS ALL DEFERRED); MySQL, which has no deferrable
	// constraints, uses FOREIGN_KEY_CHECKS=0 + a pre-commit orphan verification
	// for a cyclic component, and leaves checks ON (retry-fallback handles
	// cross-pass deps) for an acyclic one (mysql-plan §0.2). `componentTables` is
	// the FULL topo-ordered member set of the component (not just this pass's dirty
	// subset): a cyclic engine's pre-commit verification must scan every component
	// FK edge, because with checks disabled a delete can strand a non-dirty child
	// that references a just-deleted parent (mysql-plan §0.2, Momus 2nd-pass m1).
	// Engines that defer to commit (Postgres) ignore componentTables.
	BeginApply(ctx context.Context, cyclic bool, componentTables []TableRef) (ApplyTx, error)
}

// ApplyTx is a target transaction for one FK component's drain pass (M5b). The
// caller stages+upserts every dirty table (parent->child), then deletes-absent
// every dirty table (child->parent), then commits — so the component is
// referentially consistent within the pass.
type ApplyTx interface {
	// StageUpsert stages the faithful text re-read (present rows) for a table
	// into a per-table TEMP table and upserts it (INSERT ... ON CONFLICT DO
	// UPDATE). The staging is kept for a later DeleteAbsent in the same tx.
	StageUpsert(ctx context.Context, t TableRef, cols []string, reread io.Reader) error
	// DeleteAbsent deletes the given dirty keys that are absent from the table's
	// staging (i.e. deleted at the source). Requires a prior StageUpsert for t.
	DeleteAbsent(ctx context.Context, t TableRef, dirtyKeys []KeyValues) error
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// PresentStager is an OPTIONAL ApplyTx capability: stage a table's re-read present rows
// (exactly as StageUpsert does, so DeleteAbsent can tell which dirty keys the source no
// longer has) WITHOUT upserting them. The drain uses it to run a table's delete phase when
// the table's upsert was blocked by a unique-key clash (IsTransientUnique): re-running the
// upsert there would hit the same clash before any delete. An engine without it keeps
// using StageUpsert.
type PresentStager interface {
	StagePresent(ctx context.Context, t TableRef, cols []string, reread io.Reader) error
}

// KeyLister and KeyExister are OPTIONAL capabilities for engines whose deletes are
// NOT captured by a source-side change log — Redis, whose CDC is SCAN
// reconciliation with no delete stream (redis-plan §0.4). Capture-driven engines
// (Postgres/MySQL) do NOT implement them: their deletes flow through the normal
// delta path, and the pipeline's delete-reconciliation step type-asserts these and
// is a no-op when absent. They come as a pair — deletes-by-diff need both the
// target scan (Sink) and the source-exists check (Source) — and the pipeline
// (Syncer) is the only place that holds both.
type KeyLister interface { // implemented by the Redis Sink
	// ScanTargetKeys returns the next bounded batch of target keys for a unit and a
	// continuation token (next==0 means the rolling target scan just completed a
	// full pass). The engine may carry the real per-shard cursor internally; cursor
	// is a coarse continue(≠0)/restart(0) hint (redis-plan §0.4).
	ScanTargetKeys(ctx context.Context, t TableRef, cursor uint64, count int) (keys []KeyValues, next uint64, err error)
}

type KeyExister interface { // implemented by the Redis Source
	// MissingAtSource returns the subset of keys that do NOT exist at the source —
	// the keys to delete on the target. It MUST read the source of truth (the
	// master), never a replica, so replica lag cannot cause a false delete
	// (redis-plan §0.5).
	MissingAtSource(ctx context.Context, t TableRef, keys []KeyValues) (missing []KeyValues, err error)
}

// OriginAwareCapturer is an OPTIONAL Source capability for cluster (multi-master)
// members: it installs trigger-based capture whose trigger additionally SUPPRESSES
// re-capturing writes that replicare itself applied (loop suppression, CLAUDE.md
// §6 / .sisyphus/multi-master-design.md §5.4). The suppression keys on a session marker the
// paired OriginMarkingSink sets on its apply/copy connections: the trigger fires
// for an ordinary application write (no marker → captured, so a local write still
// replicates outward) but not for a replicare-applied write (marker set → skipped,
// so an inbound change is not echoed back around the mesh).
//
// It is used only for cluster members. One-way capture (InstallCapture) installs
// NO such guard, so the one-way trigger DDL and delta DDL stay byte-identical — the
// backward-compatibility invariant (a config with no clusters is exactly today's
// one-way daemon). An engine that does not implement it cannot be a cluster member.
//
// nodeID is this member's stable replication-origin identity (CLAUDE.md §6): the
// capture trigger stamps every local change into the mesh version register as
// (hlc, nodeID) so HLC last-write-wins can resolve conflicts (.sisyphus/multi-master-design.md
// §5.3). It must be unique within the cluster.
type OriginAwareCapturer interface {
	InstallOriginCapture(ctx context.Context, tables []TableRef, nodeID string) error
}

// OriginMarkingSink is an OPTIONAL Sink capability paired with OriginAwareCapturer:
// once EnableOriginMarking is called, every apply/copy write through the Sink carries
// the loop-suppression marker, so an origin-aware source on the same database does not
// re-capture it (.sisyphus/multi-master-design.md §5.4). It is enabled ONLY for a cluster member's
// sink; a one-way Sink is never enabled, so its writes set no marker and behave exactly
// as before. The marker is transaction-scoped (Postgres SET LOCAL), so it cannot leak
// past an apply/copy transaction onto an ordinary connection.
//
// nodeID is the TARGET member's own replication-origin identity, so the sink can ensure
// the target's mesh state (its HLC clock, keyed to this node's id) exists for
// version-guarded apply regardless of the order cluster edges start in. It equals the id
// that node's own capture trigger stamps, so the two paths agree on one clock per DB.
type OriginMarkingSink interface {
	EnableOriginMarking(nodeID string)
}

// ClusterReadSource is an OPTIONAL Source capability paired with OriginMarkingSink:
// once EnableClusterReads is called, the Source's re-read emits each row's mesh
// version — (hlc, node) and a tombstone flag from the version register — alongside the
// row's values, so the paired sink can resolve conflicts with HLC last-write-wins
// (CLAUDE.md §5.3). It is enabled for every cluster-edge source (the primary and the
// copy pool, since concurrent apply re-reads through the pool). A one-way Source is
// never enabled, so its re-read carries only values and behaves exactly as before.
//
// nodeID is this member's stable replication-origin identity. Engines whose version
// register already records the origin per row (Postgres/MySQL, stamped by the capture
// trigger) accept it for symmetry and ignore it. A capture-less engine (Redis) has no
// trigger to stamp the origin, so its re-read STAMPS a detected local write with
// (hlc, nodeID) at read time — it needs nodeID on every re-reading source, including
// the copy pool, which is why it travels here rather than only via InstallOriginCapture.
type ClusterReadSource interface {
	EnableClusterReads(nodeID string)
}

// TombstoneGC is an OPTIONAL Source capability for cluster (multi-master) members: it
// reclaims version-register tombstones whose delete has been consumed by every peer,
// bounding the register's footprint (CLAUDE.md §5.3, .sisyphus/multi-master-design.md §5.3). The
// pipeline calls it each streaming pass for a cluster edge; a one-way source does not
// implement it (or is a no-op), so nothing runs on the one-way path.
type TombstoneGC interface {
	GCTombstones(ctx context.Context, t TableRef) (int64, error)
}

// RowEstimator is an OPTIONAL Source capability: a cheap, APPROXIMATE row count per
// table taken from the engine's own statistics (no table scan), published as the
// initial-copy target so a dashboard can show copy progress as a percentage. Tables
// with no usable estimate (never analyzed) are left out of the result rather than
// reported as 0. Postgres: pg_class.reltuples; MySQL: information_schema.TABLES.
type RowEstimator interface {
	EstimateRows(ctx context.Context, tables []TableRef) (map[TableRef]int64, error)
}

// TableSizeEstimator is an OPTIONAL Source capability: each table's data size in bytes
// (table data plus out-of-line values, no indexes), from the engine's catalogues without
// a scan. It weights the initial-copy ETA, so a table of large rows counts for what it is
// rather than for its row count. Tables with no figure are left out of the result.
// Postgres: pg_relation_size of the table and its TOAST table; MySQL: DATA_LENGTH.
type TableSizeEstimator interface {
	EstimateTableBytes(ctx context.Context, tables []TableRef) (map[TableRef]int64, error)
}

// DBSizer is an OPTIONAL Source/Sink capability: report on-disk sizes the
// pipeline emits as size metrics. Relational engines implement it (Postgres
// pg_database_size / pg_total_relation_size, MySQL information_schema); an engine
// without a meaningful byte size (Redis) omits it and the metrics stay unset.
// Both methods are bounded by ctx like any query.
type DBSizer interface {
	// DatabaseSize is the connected database's total on-disk size — the WHOLE
	// database, including replicare's own capture schema and any unreplicated
	// tables on the source.
	DatabaseSize(ctx context.Context) (int64, error)
	// ReplicatedSize is the total on-disk size (heap + indexes + TOAST) of just
	// the given tables — the sync's replicated selection. Unlike DatabaseSize it
	// excludes replicare's capture schema / delta bloat and any unreplicated
	// tables, so it is the apples-to-apples source↔target figure. Tables absent at
	// the endpoint contribute nothing; an empty slice returns 0.
	ReplicatedSize(ctx context.Context, tables []TableRef) (int64, error)
}

// Fingerprint is one replication unit's convergence signature: its live row/key
// count plus a canonical content hash. The hash is comparable ONLY between the
// source and target of the SAME engine (a sync is single-engine, §6) — both ends
// are hashed by the identical algorithm — so `verify` compares two Fingerprints of
// one unit, never across engines. Checksum is empty ("") when the engine cannot
// cheaply content-hash the unit, in which case the caller compares Rows alone.
type Fingerprint struct {
	Rows     int64
	Checksum string
}

// Verifier is an OPTIONAL Source/Sink capability powering the operator-facing
// read-only surfaces: live row counts (`replicare status`, live mode) and
// source↔target convergence spot-checks (`replicare verify`). It performs only
// reads and installs nothing, so it is safe to run against a source we may not own
// and against a live target. BOTH a Source and a Sink may implement it: the CLI
// counts/fingerprints the source through its Source and each target through its
// Sink, then compares. An engine that does not implement it simply omits these
// live signals (the CLI falls back to state-store-only status, and reports verify
// as unsupported for that engine).
type Verifier interface {
	// CountRows returns the current row (relational) or key (Redis) count for one
	// replication unit, honoring the sync selection the endpoint was introspected
	// with. It is a live query against the endpoint, so it can be relatively
	// expensive on a very large unit; callers gate it behind an explicit flag.
	CountRows(ctx context.Context, t TableRef) (int64, error)
	// Fingerprint returns the unit's count plus a canonical, order-independent
	// content hash over the given name-matched column projection (cols) so it is
	// robust to physical column-order differences between source and target. cols
	// is the sorted, insert-eligible column list the caller derives from the source
	// schema and passes for BOTH ends; engines whose unit has no columns (Redis)
	// ignore it. The returned Checksum is comparable between source and target of
	// the same engine (see Fingerprint doc).
	Fingerprint(ctx context.Context, t TableRef, cols []string) (Fingerprint, error)
}

// SequenceColumnReseed is one owned identity/serial/AUTO_INCREMENT column's reseed
// outcome: the current max value present on the endpoint and the next value the counter
// was (or, in dry-run, would be) set to issue — always Max+1 (or 1 for an empty table).
type SequenceColumnReseed struct {
	Column string
	Max    int64 // current MAX(column) on this endpoint; 0 when the table is empty
	SetTo  int64 // the NEXT value the counter will issue after the reseed (Max+1, or 1)
	// Next is, in a dry run, the value the counter would issue next right now (0: could
	// not be read). Next <= Max means the counter is behind: the next insert that takes
	// a value from it collides with a row already there.
	Next int64
}

// SequenceReseedResult is one table's reseed outcome. Columns is empty when the table
// has no locally-allocated counter to advance (a UUID / natural / composite PK, or no
// identity/AUTO_INCREMENT column) — i.e. nothing to do, not an error.
type SequenceReseedResult struct {
	Table   TableRef
	Columns []SequenceColumnReseed
}

// SequenceReseeder is an OPTIONAL Sink capability powering `replicare reseed-sequences`:
// it advances each replicated table's identity/serial/AUTO_INCREMENT counter on a
// PROMOTED one-way target to MAX(id)+1, so after a DR cutover the node never re-issues an
// id that already exists in the replicated data (the counter itself is schema-object
// state the data-only path never carries — CLAUDE.md §7). An engine that does not
// implement it reports reseed as unsupported.
//
// It is for PASSIVE / one-way / DR targets ONLY. Running it against an active-active mesh
// member is silent data loss (every node collapses onto the same counter → concurrent
// nextval collides → HLC-LWW drops rows); the CLI therefore REFUSES to invoke it when the
// target is a cluster member (`.sisyphus/sequence-reseed-plan.md` §5). The capability
// trusts the caller to have made that check.
type SequenceReseeder interface {
	// ReseedSequences advances every owned identity/serial/AUTO_INCREMENT counter on
	// table t to MAX(col)+1 on THIS endpoint (next issued value = Max+1, or 1 when
	// empty). With dryRun true it reads MAX and reports the target value but writes
	// nothing. A table with no locally-allocated counter returns an empty Columns slice.
	// Needs a write grant the DML set lacks (PG UPDATE on the sequence / MySQL ALTER on
	// the table); a missing grant surfaces as a loud error.
	ReseedSequences(ctx context.Context, t TableRef, dryRun bool) (SequenceReseedResult, error)
}

// CyclicComponentCopier is an OPTIONAL Sink capability: an engine that needs an
// engine-specific strategy to INITIALLY COPY an FK component containing a cycle or
// self-reference (Postgres/MySQL trigger CDC — the plain parents-first chunked copy
// has no valid order). The copy pipeline type-asserts the Sink to this and, for a
// cyclic component, delegates the whole component's load here instead of the chunked
// copy; a Sink that does not implement it falls back (CLAUDE.md §4.1). The paired
// Source is passed because the copy reads from it (the implementation may require a
// specific concrete Source type).
//
// progress (may be nil) receives the rows written per table as each part of a table's
// load commits, for the initial-copy progress metrics. Rows written again only to
// recover from live-source skew (re-copied parents) and the cyclic-column fill pass are
// not reported, so a table's reported total never exceeds the rows it holds.
type CyclicComponentCopier interface {
	CopyCyclicComponent(ctx context.Context, src Source, tables []TableRef, progress func(TableRef, int64)) error
}

// ConnPair is one Source/Sink connection pair. A Source or Sink is not safe for
// concurrent use, so work spread over several connections takes several pairs.
type ConnPair struct {
	Src  Source
	Sink Sink
}

// ParallelCyclicCopier is an OPTIONAL extension of CyclicComponentCopier: the same
// copy, but each table's key-range chunks are spread over helpers (extra, otherwise
// idle connection pairs) as well as the receiver and src. Tables still load one at a
// time in the component's order; only the chunks of one table run side by side.
// helpers may be empty, which is exactly CopyCyclicComponent.
type ParallelCyclicCopier interface {
	CopyCyclicComponentWith(ctx context.Context, src Source, helpers []ConnPair, tables []TableRef, progress CyclicCopyProgress) error
}

// CyclicCopyProgress receives a cyclic component copy's progress. Every field may be nil.
// A cyclic copy has two stages per table: the rows go in first (with any link column that
// closes a loop left empty), then a link-filling pass sets those columns once every row
// they point at exists. Both stages are reported so progress and ETAs can count the second.
type CyclicCopyProgress struct {
	// Copied: rows of a table written by the first stage, as each part commits (see
	// CyclicComponentCopier's progress).
	Copied func(TableRef, int64)
	// FillPlanned: the table will get a link-filling pass. Called for every such table
	// before anything is copied, so the work ahead is known from the start.
	FillPlanned func(TableRef)
	// FillStarted / FillDone: a table's link-filling pass begins / ends.
	FillStarted func(TableRef)
	FillDone    func(TableRef)
	// Filled: rows whose links were set, as each part of the pass commits.
	Filled func(TableRef, int64)
}

// NullFillCyclicSink is an OPTIONAL Sink capability that streams a cyclic FK
// component with per-table NULL-then-fill instead of one component-wide
// transaction (CLAUDE.md §4.1, §8.1). It reports, for a component, the nullable
// cyclic FK child columns per table — the columns a NULL-then-fill apply loads
// NULL (breaking the cycle so a non-DEFERRABLE FK check passes immediately) then
// fills once every referenced row is present.
//
// A Sink that implements this opts the neutral drain into the per-table NULL-fill
// strategy for a cyclic component: parents land independently of a cross-batch
// child (breaking the same livelock the acyclic per-table drain avoids), and the
// cycle is closed by a final fill phase. A non-empty result selects that path; an
// empty result (no nullable cyclic column — e.g. an all-DEFERRABLE cycle) keeps
// the single-transaction path. A Sink that does NOT implement it (MySQL, whose
// cyclic strategy is FOREIGN_KEY_CHECKS=0 + a whole-component pre-commit verify)
// always uses the single-transaction path.
type NullFillCyclicSink interface {
	// CyclicCols returns the nullable cyclic FK child columns per table for the
	// component's full member set. Only columns safe to load NULL are returned;
	// NOT NULL / DEFERRABLE cyclic columns are excluded (they belong to the
	// single-transaction path).
	CyclicCols(ctx context.Context, componentTables []TableRef) (map[TableRef][]string, error)
}

// CyclicFiller is an OPTIONAL ApplyTx capability paired with NullFillCyclicSink:
// after StageUpsert has loaded a table's cyclic FK columns NULL, FillCyclic sets
// them from the staging, once every referenced row in the component is present.
// The tx returned by a NullFillCyclicSink's BeginApply(cyclic=true, …) implements
// it. A transient FK violation from FillCyclic is classified transient so the
// drain retries once the cross-batch dependency lands (§3.3).
type CyclicFiller interface {
	FillCyclic(ctx context.Context) error
}

// ChunkMethod is how a table is split for parallel copy (CLAUDE.md §4.1).
type ChunkMethod string

const (
	ChunkKeyset ChunkMethod = "keyset" // PK/unique-key range (default)
	ChunkCTID   ChunkMethod = "ctid"   // physical block range (fallback)
)

// ChunkOptions tunes chunk planning.
type ChunkOptions struct {
	Method     ChunkMethod
	TargetRows int // approximate rows per chunk
	// Lo, when non-nil, restricts planning to keys >= Lo — the resume lower
	// bound (the copy-progress watermark). Keyset only (CLAUDE.md §4.1).
	Lo KeyValues
	// Order is the order the initial copy reads a table in (CLAUDE.md §4.1
	// "storage-order copy"). Empty means key order, as before; the daemon sets it from
	// the sync's copy_order for one-way syncs. Only the plain chunked copy reads it.
	Order CopyOrder
}

// CopyOrder is the order a table's initial copy reads its rows in (CLAUDE.md §4.1).
type CopyOrder string

const (
	// CopyOrderAuto lets the source choose per table: storage order for a large table
	// whose rows are not stored in key order, key order otherwise.
	CopyOrderAuto CopyOrder = "auto"
	// CopyOrderKey reads every table in key order (key ranges). The default when unset.
	CopyOrderKey CopyOrder = "key"
	// CopyOrderStorage reads every table in storage order wherever the source can.
	CopyOrderStorage CopyOrder = "storage"
)

// StorageOrderReader is an OPTIONAL Source capability: copying a table in the order
// its rows are stored rather than in key order (CLAUDE.md §4.1 "storage-order copy").
// A table whose rows are scattered relative to its key turns a key-order copy into one
// random read per row; reading it in storage order is sequential. Chunks are block
// ranges (ChunkCTID, bounds KeyValues{int block}). A row that moves while the copy
// runs was changed, so capture queued it and streaming re-reads it; a row seen twice
// is handled by the copy loading that chunk again with the merge load. A rewrite of
// the whole table (which moves rows without changing them) is caught by StorageFile.
// Postgres implements it.
type StorageOrderReader interface {
	// StorageOrder says whether to read t in storage order under pref (CopyOrderAuto
	// or CopyOrderStorage), why, and the identity of t's storage now.
	StorageOrder(ctx context.Context, t TableRef, pref CopyOrder) (StorageOrderChoice, error)
	// PlanStorageChunks plans block-range chunks from block `from` to the end of t,
	// each about targetRows rows (never under a minimum size); the last chunk is
	// unbounded above, so it covers blocks added after planning.
	PlanStorageChunks(ctx context.Context, t TableRef, from int64, targetRows int) ([]Chunk, error)
	// StorageFile returns the identity of t's storage now. It changes when the table
	// is rewritten (VACUUM FULL, CLUSTER, pg_repack, TRUNCATE, some ALTER TABLEs),
	// after which block positions copied earlier mean nothing.
	StorageFile(ctx context.Context, t TableRef) (int64, error)
}

// StorageOrderChoice is a StorageOrderReader's decision for one table.
type StorageOrderChoice struct {
	Use    bool   // read the table in storage order
	Reason string // why, in plain words, for the log
	File   int64  // the identity of the table's storage now (see StorageFile)
}

// KeyValues is one row's key column values, in key-column order.
type KeyValues []any

// Chunk is one unit of parallel initial copy: a half-open key or block range.
type Chunk struct {
	Table  TableRef
	Method ChunkMethod
	Lo     KeyValues // inclusive lower bound (nil = unbounded)
	Hi     KeyValues // exclusive upper bound (nil = unbounded)
}

// DeltaID is the unique id of a delta row; consumption deletes by id, never by
// PK, to survive the read-and-clear race (CLAUDE.md §3.3).
type DeltaID int64

// Op is the change operation recorded by a trigger.
type Op string

const (
	OpInsert Op = "I"
	OpUpdate Op = "U"
	OpDelete Op = "D"
)

// DirtyKey is one unconsumed change: which key changed and how. For PK-only
// capture the value is re-read at sync time (CLAUDE.md §3.1).
type DirtyKey struct {
	DeltaID DeltaID
	Op      Op
	Key     KeyValues
}

// LoadMode selects the initial-copy target-write strategy (CLAUDE.md §4.1).
type LoadMode string

const (
	// LoadDirect: COPY straight into an empty target; resume via DELETE-range.
	LoadDirect LoadMode = "direct"
	// LoadMerge: COPY to TEMP staging then INSERT ... ON CONFLICT (non-empty target).
	LoadMerge LoadMode = "merge"
)

// RetentionPolicy bounds delta retention to protect the source (CLAUDE.md §3.4).
// A target exceeding either cap is marked needs-reseed.
type RetentionPolicy struct {
	MaxAgeSeconds int64 // 0 = unbounded by age
	MaxBytes      int64 // 0 = unbounded by size
	// Sacrificable limits which of the purge's targets the caps may give up on (mark
	// for a reseed and stop waiting for). Nil means any of them. A sync passes only its
	// own target: the purge waits for every target reading the source, but a sync may
	// only give up on its own, never another sync's (which may be mid-copy, or paused).
	Sacrificable []TargetID
}

// MaySacrifice reports whether the caps may give up on target tg.
func (r RetentionPolicy) MaySacrifice(tg TargetID) bool {
	if r.Sacrificable == nil {
		return true
	}
	for _, s := range r.Sacrificable {
		if s == tg {
			return true
		}
	}
	return false
}

// PurgeStats reports the outcome of a purge pass.
type PurgeStats struct {
	DeltasPurged    int64
	TargetsReseeded []TargetID
}

// DeltaBacklog is a target's unconsumed-delta footprint for one table, the
// headline "is the source healthy?" signal (CLAUDE.md §3.4, §10). Bytes is an
// estimate (backlog fraction of the delta table's total on-disk size); OldestAge
// is the wall-clock age of the oldest unconsumed delta, or 0 when the backlog is
// empty. These feed retention decisions and the F2 delta-backlog metrics.
type DeltaBacklog struct {
	Rows       int64
	Bytes      int64
	OldestAge  time.Duration
	HasBacklog bool
	// Estimated marks Rows (and Bytes) as an estimate rather than a count: a long queue
	// is not counted row by row on every read (CLAUDE.md §3.4 "cheap backlog").
	// OldestAge and HasBacklog are always exact.
	Estimated bool
}

// CopySelectionHolder is implemented by a Source that filters its copy reads by the
// sync's selection (Redis: a key-glob SCAN), so each copy connection must be given the
// selection first by introspecting with it. HoldsCopySelection reports whether that is
// needed; Sources that don't implement it never need it.
type CopySelectionHolder interface {
	HoldsCopySelection() bool
}
