// Package plan is `replicare plan`: before a sync is switched on, say what starting it
// would do and what would stop it, without changing anything (decision, 0.12.0, from
// production: adding a sync turned up its problems one deploy at a time, a selection
// that matched nothing, then missing columns on the target, then too few connections).
// For each sync and target it reports:
//   - the tables the selection matches, and those skipped for having no key;
//   - every schema difference pre-flight finds, the ones that block a start first;
//   - capture: how many tables have it, how many get it, and what would stop the
//     install (privileges);
//   - the copy: how many tables and about how many rows and bytes are left to copy,
//     and which large tables are read in storage order;
//   - the target's plain indexes dropped before the copy and built again after, and
//     those kept;
//   - the target's own triggers: skipped through replica mode, switched off while the
//     sync runs (with the statement and command that switch them back on), or blocking
//     the start;
//   - how many connections replicare opens on each end, against what each server has.
package plan

import (
	"github.com/rudimk/replicare/internal/engine"
)

// SyncPlan is the plan for one sync.
type SyncPlan struct {
	Sync   string `json:"sync"`
	Source string `json:"source"`
	Engine string `json:"engine"`
	Paused bool   `json:"paused,omitempty"`
	// Error is set when the source could not be read; nothing else is then known.
	Error string `json:"error,omitempty"`
	// Tables the selection matches; Replicable those with a key; Keyless the others.
	Tables     int      `json:"tables"`
	Replicable int      `json:"replicable"`
	Keyless    []string `json:"keyless,omitempty"`
	// Capture is what installing capture would do (nil: the engine does not say).
	Capture *engine.CapturePlan `json:"capture,omitempty"`
	// SourceConns is the source server's connection use now (nil: unknown).
	SourceConns *engine.ConnectionUse `json:"source_connections,omitempty"`
	// Opens is about how many connections replicare opens on the source.
	Opens   Opens        `json:"opens_on_source"`
	Targets []TargetPlan `json:"targets"`
	// Blocked lists what stops the sync from starting, across its targets.
	Blocked []string `json:"blocked,omitempty"`
}

// Opens is about how many connections replicare opens on one end.
type Opens struct {
	// Copying while the initial copy runs, Streaming afterwards.
	Copying   int `json:"while_copying"`
	Streaming int `json:"while_streaming"`
}

// TargetPlan is the plan for one target of a sync.
type TargetPlan struct {
	Name  string `json:"name"`
	Error string `json:"error,omitempty"`
	// Findings are pre-flight's, blocking ones first.
	Findings []engine.Finding `json:"findings,omitempty"`
	// WriteRoute is how the target is written to, where the engine has more than one way.
	WriteRoute *engine.WriteRoute `json:"write_route,omitempty"`
	// Groups is how many groups of linked tables the tables form.
	Groups   int                   `json:"groups"`
	Copy     CopyPlan              `json:"copy"`
	Indexes  IndexPlan             `json:"indexes"`
	Triggers TriggerPlan           `json:"triggers"`
	Conns    *engine.ConnectionUse `json:"connections,omitempty"`
	Opens    Opens                 `json:"opens_on_target"`
	// Checks says what runs once the sync streams.
	RegularCheck bool `json:"regular_check"`
	QuietWarning bool `json:"quiet_warning"`
}

// CopyPlan is the initial copy left to do.
type CopyPlan struct {
	// Skip: skip_initial_copy is on, so tables not started are not copied.
	Skip bool `json:"skip_initial_copy,omitempty"`
	// ToCopy tables (Copied already done), about Rows rows and Bytes bytes.
	ToCopy int   `json:"tables_to_copy"`
	Copied int   `json:"tables_copied"`
	Rows   int64 `json:"rows"`
	Bytes  int64 `json:"bytes"`
	// StorageOrder lists the tables read in storage order, with why.
	StorageOrder []string `json:"storage_order,omitempty"`
}

// IndexPlan is what happens to the target's plain indexes during the copy.
type IndexPlan struct {
	On bool `json:"on"`
	// Dropped before each table's copy and built again once the sync streams.
	Dropped []string `json:"dropped,omitempty"`
	// Kept: tables that keep their indexes, with why.
	Kept []string `json:"kept,omitempty"`
}

// TriggerPlan is what happens to the target's own triggers.
type TriggerPlan struct {
	On bool `json:"on"`
	// Skipped: triggers that skip replicare's writes because its connections run in
	// replica mode (nothing changed on the target).
	Skipped []string `json:"skipped_by_replica_mode,omitempty"`
	// Off: switched off while the sync runs, each with the statement that switches it
	// back on.
	Off []string `json:"switched_off,omitempty"`
	// NotOwned would fire, and this role may not switch them off: the start is refused.
	NotOwned []string `json:"not_owned,omitempty"`
	// Why replica mode is not used, when it could have helped.
	NoReplicaWhy string `json:"no_replica_mode_why,omitempty"`
}
