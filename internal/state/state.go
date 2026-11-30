// Package state defines the StateStore contract: the daemon's own operational
// state (sync definitions, initial-copy progress, per-target cursors, ownership)
// plus a migration runner. The v1 backend is Postgres (CLAUDE.md §9); the
// interface is pluggable so other backends can be added later.
//
// This is distinct from the trigger-CDC delta/track tables, which live on the
// SOURCE database (CLAUDE.md §9 "do not conflate"). The StateStore holds only
// the daemon's progress/ownership, never per-row change state.
package state

import (
	"context"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// CopyProgress is a table's initial-copy progress for ONE target: a
// completed-range high-water mark plus a sparse set of out-of-order completed
// ranges, so a restart skips finished chunks (CLAUDE.md §4.1). Progress is keyed
// per (sync, target, table): fan-out copies each target independently, so their
// watermarks must not collide (the mesh in multi-master is built on this — every
// node fans out to its peers).
type CopyProgress struct {
	Target    engine.TargetID
	Table     engine.TableRef
	Done      bool
	Watermark engine.KeyValues // everything strictly below this key is copied
	Completed []CompletedRange // out-of-order completed ranges above the watermark
	UpdatedAt time.Time        // last checkpoint time (read-only; ignored on write)
	// Skipped marks a table set Done WITHOUT being copied (the sync's skip_initial_copy:
	// the operator says the target already holds the data) that no check has confirmed
	// yet. The daemon's after-catch-up check clears it when the table matches the source;
	// it stays set while the check is pending, has found drift, or is turned off. Any
	// ordinary progress write (a copy, a reseed's reset) clears it.
	Skipped bool
	// StorageOrder marks a copy that reads the table in the order its rows are stored,
	// not in key order (CLAUDE.md §4.1 "storage-order copy"): every block below
	// BlockWatermark is copied, and RelFile identifies the table's storage when the copy
	// started (a rewrite such as VACUUM FULL or CLUSTER changes it, and the copy starts
	// over). Kept apart from Watermark/Completed, which always mean key progress, so an
	// older version that knows nothing of these simply sees a copy that has not started.
	// Every progress write sets all of them, so a key-order write clears them.
	StorageOrder   bool
	BlockWatermark int64
	RelFile        int64
}

// Started reports whether the table's copy has begun (or finished): any progress in
// key order or storage order.
func (p CopyProgress) Started() bool {
	return p.Done || len(p.Watermark) > 0 || len(p.Completed) > 0 || p.StorageOrder
}

// CompletedRange is one finished chunk's half-open key range.
type CompletedRange struct {
	Lo engine.KeyValues
	Hi engine.KeyValues
}

// Cursor is the per-(target, table) streaming position used for lag/observability
// (it is NOT the correctness mechanism — that is the source-side track table,
// CLAUDE.md §3.3). Phase tracks copy vs streaming for cutover.
type Cursor struct {
	Target      engine.TargetID
	Table       engine.TableRef
	Phase       Phase
	LastDelta   engine.DeltaID
	NeedsReseed bool      // set when retention cap forces a reseed (CLAUDE.md §3.4)
	UpdatedAt   time.Time // last cursor write — bumped EVERY healthy pass (liveness heartbeat)
	// LastAppliedAt/Rows record the last streaming pass that actually MOVED data to this
	// (target, table) and how many rows it applied — the "last successful sync / rows last
	// synced" status signal, distinct from UpdatedAt. Zero/0 until the first data-moving
	// pass. Read-only (set by RecordApplied, surfaced by status); not part of SaveCursor.
	LastAppliedAt   time.Time
	LastAppliedRows int64
}

// Phase is a table's lifecycle phase within a sync.
type Phase string

const (
	PhaseInitialCopy Phase = "initial_copy"
	PhaseStreaming   Phase = "streaming"
)

// SyncDef is a stored sync definition (source, targets, selection, tuning). The
// concrete shape is finalized with the config schema (M0.5); this is the stored
// projection the daemon resumes from.
type SyncDef struct {
	Name      string
	Source    string // engine name + endpoint reference (resolved at runtime)
	Targets   []engine.TargetID
	Selection engine.Selection
}

// Event is an operational event persisted for the status API / audit trail. It
// mirrors the F2 observability vocabulary (Level is a slog level, Event is an
// F2 event name) so the durable record and the live logs/metrics agree
// (CLAUDE.md §10).
type Event struct {
	Sync      string
	Target    string
	Table     engine.TableRef
	Level     string // INFO | WARN | ERROR
	Event     string // F2 event name, e.g. "target.needs_reseed"
	Message   string
	Attrs     map[string]any
	CreatedAt time.Time // set on read (RecentEvents); ignored on write
}

// SavedIndex is one target index replicare took down for the initial copy, kept so
// it can be built again (CLAUDE.md §4.1 "deferred target indexes"). Built is false
// from the moment it is saved (just before it is dropped) until the rebuilt index
// is valid on the target.
type SavedIndex struct {
	Target    engine.TargetID
	Index     engine.DeferredIndex
	Built     bool
	UpdatedAt time.Time // read-only
}

// IndexStore is the optional StateStore capability for deferred target indexes. The
// Postgres backend implements it; a store without it simply means no indexes are
// deferred.
type IndexStore interface {
	// SaveIndexes records indexes about to be dropped as not yet built. An index
	// already recorded under the same (sync, target, schema, name) takes the new
	// definition and goes back to not built (a reseed drops it again).
	SaveIndexes(ctx context.Context, sync string, target engine.TargetID, idx []engine.DeferredIndex) error
	// ListIndexes returns every saved index of a sync, all targets.
	ListIndexes(ctx context.Context, sync string) ([]SavedIndex, error)
	// MarkIndexBuilt records that the index is back and usable on the target.
	MarkIndexBuilt(ctx context.Context, sync string, target engine.TargetID, t engine.TableRef, name string) error
}

// SavedTrigger is one target trigger replicare switched off so it would not fire on its
// writes, kept so it can be switched back on (CLAUDE.md §4.2 "the target's own
// triggers"). Trigger.Mode is the mode to restore it to.
type SavedTrigger struct {
	Target    engine.TargetID
	Trigger   engine.TargetTrigger
	UpdatedAt time.Time // read-only
}

// TriggerStore is the optional StateStore capability for target triggers replicare
// switched off. The Postgres backend implements it.
type TriggerStore interface {
	// SaveTriggers records triggers about to be switched off, with the mode each is to
	// get back. A trigger already recorded keeps its first recorded mode: the one it had
	// before replicare touched it.
	SaveTriggers(ctx context.Context, sync string, target engine.TargetID, t []engine.TargetTrigger) error
	// ListTriggers returns every saved trigger of a sync, all targets.
	ListTriggers(ctx context.Context, sync string) ([]SavedTrigger, error)
	// ForgetTrigger removes a trigger's record once it is back on (or gone).
	ForgetTrigger(ctx context.Context, sync string, target engine.TargetID, table engine.TableRef, name string) error
}

// PendingCheck is a table waiting to be compared with the source once its sync has
// caught up, and repaired if it differs (for example because it was copied while the
// target's own triggers fired on replicare's writes).
type PendingCheck struct {
	Target    engine.TargetID
	Table     engine.TableRef
	Reason    string
	CreatedAt time.Time // read-only
}

// CheckStore is the optional StateStore capability behind automatic checks. The Postgres
// backend implements it.
type CheckStore interface {
	// TriggerGuardStarted reports whether replicare has kept this target's own triggers
	// from firing on its writes since an earlier start (so tables copied since then were
	// copied with them held back).
	TriggerGuardStarted(ctx context.Context, sync string, target engine.TargetID) (bool, error)
	// SetTriggerGuardStarted records (on) or forgets (off) that it has.
	SetTriggerGuardStarted(ctx context.Context, sync string, target engine.TargetID, on bool) error
	// MarkForCheck records tables to check against the source; a table already waiting
	// keeps its first reason.
	MarkForCheck(ctx context.Context, sync string, target engine.TargetID, tables []engine.TableRef, reason string) error
	// ListChecks returns every table of a sync waiting to be checked, all targets.
	ListChecks(ctx context.Context, sync string) ([]PendingCheck, error)
	// ClearCheck removes a table's pending check once it matches the source.
	ClearCheck(ctx context.Context, sync string, target engine.TargetID, table engine.TableRef) error
}

// TableCheck is where the regular check of one table against the source stands: its last
// result, when it last matched, and when it is next due. Restart-safe: a restart carries
// on with the table that is due first instead of starting the round again.
type TableCheck struct {
	Target engine.TargetID
	Table  engine.TableRef
	// Result is "ok" (matches the source), "differs" (does not, and repairing it did not
	// help), "repairing" (rows that differed were queued to be written again), or
	// "failed" (the comparison could not run; not a difference).
	Result string
	// RowsDifferent is how many rows differed at the last comparison (0 when ok).
	RowsDifferent int
	// Detail says how it differs, or why it could not be compared.
	Detail string
	// CheckedAt is when the last comparison ended; ConfirmedAt when the table last
	// matched (zero: never); DueAt when it is compared next.
	CheckedAt   time.Time
	ConfirmedAt time.Time
	DueAt       time.Time
}

// TableCheckStore is the optional StateStore capability behind the regular check. The
// Postgres backend implements it.
type TableCheckStore interface {
	// SaveTableCheck records a table's check (replacing the earlier record).
	SaveTableCheck(ctx context.Context, sync string, c TableCheck) error
	// ListTableChecks returns every table check of a sync, all targets.
	ListTableChecks(ctx context.Context, sync string) ([]TableCheck, error)
}

// ActivityBucket is how many changes a sync copied to one target in one time slot (see
// internal/activity): the history that "usual" is measured against.
type ActivityBucket struct {
	Start   time.Time
	Changes int64
}

// ActivityStore is the optional StateStore capability behind the quiet-source warning
// and "last change copied". The Postgres backend implements it.
type ActivityStore interface {
	// AddActivity adds changes to a slot, creating it (a slot with 0 changes records that
	// the sync was streaming and saw none).
	AddActivity(ctx context.Context, sync string, target engine.TargetID, slot time.Time, changes int64) error
	// ListActivity returns a target's slots from since on, oldest first.
	ListActivity(ctx context.Context, sync string, target engine.TargetID, since time.Time) ([]ActivityBucket, error)
	// PruneActivity removes a target's slots older than before.
	PruneActivity(ctx context.Context, sync string, target engine.TargetID, before time.Time) error
}

// LockHolder is who holds a sync's ownership lock (Held false: nobody, so no daemon is
// running the sync).
type LockHolder struct {
	Held   bool
	App    string // the holder's connection name, e.g. replicare/lock/orders
	Client string // its address
	Since  time.Time
}

// StateStore persists daemon state and provides single-active ownership. The
// Postgres implementation lands in M2; this is the contract.
type StateStore interface {
	// Open connects and runs migrations to the current schema version (F4).
	Open(ctx context.Context) error
	Close(ctx context.Context) error

	// Acquire takes the single-active ownership lock for a sync (pg_advisory_lock
	// in the Postgres backend). Returns held=false if another process owns it.
	// The interface is shaped so leader election can be added later (CLAUDE.md §9).
	Acquire(ctx context.Context, sync string) (held bool, release func() error, err error)

	// Sync definitions.
	PutSync(ctx context.Context, def SyncDef) error
	GetSync(ctx context.Context, name string) (SyncDef, error)
	ListSyncs(ctx context.Context) ([]SyncDef, error)

	// Initial-copy progress (per sync, per target, per table). The target is
	// carried in p for Save and passed explicitly for Load.
	SaveCopyProgress(ctx context.Context, sync string, p CopyProgress) error
	LoadCopyProgress(ctx context.Context, sync string, target engine.TargetID, t engine.TableRef) (CopyProgress, error)

	// Streaming cursors (per sync, per target, per table).
	SaveCursor(ctx context.Context, sync string, c Cursor) error
	LoadCursor(ctx context.Context, sync string, target engine.TargetID, t engine.TableRef) (Cursor, error)

	// RecordEvent persists an operational event for the status API / audit trail.
	RecordEvent(ctx context.Context, e Event) error

	// Read aggregates for the status surface (M6). ListCopyProgress and
	// ListCursors return every row for a sync; RecentEvents returns the newest
	// events (most recent first, up to limit) for "last error" reporting.
	ListCopyProgress(ctx context.Context, sync string) ([]CopyProgress, error)
	ListCursors(ctx context.Context, sync string) ([]Cursor, error)
	RecentEvents(ctx context.Context, sync string, limit int) ([]Event, error)
}
