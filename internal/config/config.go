// Package config loads and validates replicare's YAML configuration.
//
// The schema is a thin engine-neutral envelope (logging, observability, tuning,
// sync wiring) plus a typed per-engine connection block dispatched through the
// engine registry (CLAUDE.md §11) — each engine owns and validates its own block.
// A sync is single-engine: its source and all targets must share one engine
// (never cross-engine; CLAUDE.md §6).
//
// Env/secret resolution: any string value may use ${VAR} / ${VAR:-default}
// references (see env.go). v1 ships the Postgres connection block; MySQL/Redis
// slot in by registering their own parser.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the root configuration document.
type Config struct {
	Logging       Logging              `yaml:"logging"`
	Observability Observability        `yaml:"observability"`
	StateStore    *Endpoint            `yaml:"state_store"`
	Sources       map[string]*Endpoint `yaml:"sources"`
	Targets       map[string]*Endpoint `yaml:"targets"`
	Syncs         []*Sync              `yaml:"syncs"`
	// Nodes are the endpoints that participate in an active-active cluster. Unlike a
	// source or target, a node is both read from (capture/snapshot) and written to
	// (apply). It is a SEPARATE map from sources/targets so the one-way surface is
	// untouched; a node is referenced by name from a cluster's members. Optional —
	// present only for multi-master configs (see .sisyphus/multi-master-design.md).
	Nodes map[string]*Endpoint `yaml:"nodes"`
	// Clusters are active-active (multi-master) replication groups. Optional and
	// additive: a config with no clusters behaves exactly like a one-way daemon.
	Clusters []*Cluster `yaml:"clusters"`
}

// Logging configures structured logging output.
type Logging struct {
	Level  string `yaml:"level"`  // debug|info|warn|error (default info)
	Format string `yaml:"format"` // json|text (default json)
}

// Observability configures the metrics, status, and tracing endpoints (§10).
type Observability struct {
	MetricsAddr  string `yaml:"metrics_addr"`  // Prometheus /metrics listen addr, e.g. ":9090"
	StatusAddr   string `yaml:"status_addr"`   // health/status HTTP API listen addr
	OTLPEndpoint string `yaml:"otlp_endpoint"` // OTLP traces/metrics endpoint
	// StallTimeout is how long a sync's streaming loop may go without making progress
	// (a pass, or a step of work inside one: a table applied, a component attempt, a
	// reseed chunk) before /healthz reports unhealthy (so Kubernetes restarts a wedged
	// pod). It must exceed the slowest single step. Unset/0 = default 2m; a negative
	// value disables the staleness check.
	StallTimeout Duration `yaml:"stall_timeout"`
}

// Endpoint is a source/target/state-store database, declared as an engine name
// plus a typed per-engine connection block. The block is captured raw and parsed
// by the engine's registered parser in resolve().
type Endpoint struct {
	Engine string `yaml:"engine"`
	// NodeID is the stable replication-origin identity of this endpoint when it is a
	// member of a cluster (multi-master). It is the value stamped into every change's
	// (hlc, node_id) version and must be unique within a cluster. Optional and ignored
	// on the one-way path; for a cluster member it defaults to the node's map key.
	// Declared as an explicit field (not inline) so it is not mistaken for an engine
	// block by resolve().
	NodeID string `yaml:"node_id"`
	// Blocks captures every non-"engine"/"node_id" key (the inline engine block, e.g.
	// `postgres:`). resolve() requires exactly the engine-named block.
	Blocks map[string]yaml.Node `yaml:",inline"`
	// Conn is the resolved, validated engine-specific connection (set by resolve).
	Conn EngineConn `yaml:"-"`
}

// Sync is one replication job. Selection (include/exclude) is neutral glob
// syntax interpreted per engine (relational: schema.table; Redis: key patterns).
type Sync struct {
	Name    string   `yaml:"name"`
	Source  string   `yaml:"source"`  // key into Config.Sources
	Targets []string `yaml:"targets"` // keys into Config.Targets
	Include []string `yaml:"include"` // selection globs, e.g. "public.*"
	Exclude []string `yaml:"exclude"` // selection globs, e.g. "*_audit"
	Tuning  Tuning   `yaml:"tuning"`
	// Enabled gates whether this sync runs. Unset (nil) or true → the daemon brings
	// it up and streams it (the default; a config without this field behaves exactly
	// as before). false → the sync is PAUSED: the daemon skips it at startup and does
	// not acquire its ownership lock. Existing source capture triggers are left in
	// place, so deltas keep queuing and a later unpause (enabled: true + restart)
	// drains the backlog with no data loss — at the cost of source-side delta growth
	// while paused (retention enforcement runs in the streaming loop, which is
	// skipped). Takes effect at daemon start, so pausing/resuming is a config change +
	// restart, not a live toggle.
	Enabled *bool `yaml:"enabled"`
	// SyncSequences opts this one-way sync into continuous sequence syncing: on a lazy
	// interval during streaming the daemon advances each replicated table's owned
	// identity/serial/AUTO_INCREMENT counter on the target to max(id)+1 (the same
	// mechanism as `replicare reseed-sequences`), so a promoted DR node has nothing
	// surprising to do at cutover — its counters are already past the replicated ids.
	// Unset (nil) or false → off (the default; the promotion-time reseed command remains
	// the guarantee). It is PASSIVE / one-way / DR ONLY and REFUSED (at config load) when
	// the target is also an active-active cluster member — advancing a mesh node's counter
	// is silent data loss (CLAUDE.md §13, .sisyphus/sequence-reseed-plan.md §5). Enabling
	// it adds a steady-state target privilege: Postgres UPDATE on each owned sequence,
	// MySQL ALTER on each table (the same DR-only grant the command needs).
	SyncSequences *bool `yaml:"sync_sequences"`
	// DeferIndexes takes the target's plain indexes down before a table's initial copy
	// and builds them again once the whole sync is streaming (CLAUDE.md §4.1 "deferred
	// target indexes"). On by default for Postgres syncs; see DeferIndexes.
	DeferIndexes DeferIndexes `yaml:"defer_indexes"`
	// TargetTriggers keeps the target's own triggers from firing on replicare's writes
	// (CLAUDE.md §4.2 "the target's own triggers"). On by default for Postgres syncs;
	// see TargetTriggers.
	TargetTriggers TargetTriggers `yaml:"target_triggers"`
	// SkipInitialCopy starts the sync streaming without its initial copy, for a target
	// that already holds the source's data (for example the old source, after a cutover,
	// as the target of the sync running the other way). See SkipInitialCopy.
	SkipInitialCopy SkipInitialCopy `yaml:"skip_initial_copy"`
	// CopyOrder is the order the initial copy reads each table in (CLAUDE.md §4.1
	// "storage-order copy"): "auto" (unset, the default) reads a large table whose rows
	// are not stored in key order in storage order, which is sequential on the source's
	// disk, and every other table in key order; "key" reads every table in key order,
	// as before 0.8.2; "storage" reads every table it can in storage order. Postgres
	// sources only act on it (14+); "storage" on another engine is refused at load.
	CopyOrder string `yaml:"copy_order"`
	// Check compares every table with the source, row by row, again and again while the
	// sync streams, and repairs what differs. On by default for Postgres and MySQL syncs;
	// see Check.
	Check Check `yaml:"check"`
	// QuietWarning warns when the source stops sending changes for longer than usual;
	// see QuietWarning.
	QuietWarning QuietWarning `yaml:"quiet_warning"`
}

// QuietWarning configures the quiet-source warning: while the sync is caught up, the
// daemon warns (log, metric, dashboard, status) when no change has been copied for longer
// than both Minimum and twice the longest quiet spell of the last week. It only reads the
// sync's own state store; it adds no load on either database.
type QuietWarning struct {
	// Enabled: unset or true → on (Postgres and MySQL syncs); false → off.
	Enabled *bool `yaml:"enabled"`
	// Minimum is the shortest quiet spell warned about, whatever the history (default 30m).
	Minimum Duration `yaml:"minimum"`
}

// WarnsWhenQuiet reports whether the sync warns about a quiet source: on unless turned
// off, Postgres and MySQL only (Redis copies every key on every pass, so it is never
// quiet).
func (c *Config) WarnsWhenQuiet(s *Sync) bool {
	if s.QuietWarning.Enabled != nil && !*s.QuietWarning.Enabled {
		return false
	}
	src := c.Sources[s.Source]
	return src != nil && (src.Engine == "postgres" || src.Engine == "mysql")
}

// QuietWarningFor says, for the sync named, whether it warns about a quiet source and
// the shortest quiet spell it warns about (status reports use it). An unknown sync: on,
// with the default minimum.
func (c *Config) QuietWarningFor(name string) (bool, time.Duration) {
	for _, s := range c.Syncs {
		if s.Name == name {
			return c.WarnsWhenQuiet(s), s.QuietMinimum()
		}
	}
	return true, defaultQuietMinimum
}

// QuietMinimum returns the shortest quiet spell the sync warns about.
func (s *Sync) QuietMinimum() time.Duration {
	if s.QuietWarning.Minimum > 0 {
		return time.Duration(s.QuietWarning.Minimum)
	}
	return defaultQuietMinimum
}

// defaultQuietMinimum is QuietWarning.Minimum's default (activity.DefaultMinimum).
const defaultQuietMinimum = 30 * time.Minute

// Check configures the regular check: once the target has caught up, the daemon compares
// every table with the source, one table and one key range at a time on connections of
// its own, the same way as `replicare verify`; rows that differ are queued on the source
// to be written again, and the table is compared again until it matches. Each table is
// compared again Interval after its last comparison. It reads every table in full on
// both ends, so it is paced: one table at a time, a pause between ranges, and it waits
// whenever the target falls behind.
type Check struct {
	// Enabled: unset or true → on (Postgres and MySQL syncs whose targets are not
	// active-active members); false → off.
	Enabled *bool `yaml:"enabled"`
	// Interval is how long after a table's last comparison it is compared again
	// (default 24h).
	Interval Duration `yaml:"interval"`
	// Pause is the wait between key ranges (default 100ms).
	Pause Duration `yaml:"pause"`
	// ChunkRows is how many rows one key range covers at most (default 10,000; a range
	// whose read runs past the time limit is split by itself).
	ChunkRows int `yaml:"chunk_rows"`
}

// Defaults for the regular check.
const (
	defaultCheckInterval = 24 * time.Hour
	defaultCheckPause    = 100 * time.Millisecond
)

// CheckInterval returns how long after a table's last comparison it is compared again.
func (s *Sync) CheckInterval() time.Duration {
	if s.Check.Interval > 0 {
		return time.Duration(s.Check.Interval)
	}
	return defaultCheckInterval
}

// CheckPause returns the wait between key ranges of the regular check.
func (s *Sync) CheckPause() time.Duration {
	if s.Check.Pause > 0 {
		return time.Duration(s.Check.Pause)
	}
	return defaultCheckPause
}

// ChecksRegularly reports whether the regular check runs for one target of a sync: on
// unless set false, for Postgres and MySQL, and never for a target that is also an
// active-active cluster member (its rows include its peers' data, and repairing them
// from this source would overwrite them).
func (c *Config) ChecksRegularly(s *Sync, target string) bool {
	if s.Check.Enabled != nil && !*s.Check.Enabled {
		return false
	}
	tgt := c.Targets[target]
	if tgt == nil || (tgt.Engine != "postgres" && tgt.Engine != "mysql") {
		return false
	}
	if id := connIdentity(tgt); id != "" && c.clusterMemberIdentities()[id] {
		return false
	}
	return true
}

// Copy orders accepted by Sync.CopyOrder.
const (
	CopyOrderAuto    = "auto"
	CopyOrderKey     = "key"
	CopyOrderStorage = "storage"
)

// ReadOrder returns the sync's copy order, auto when unset.
func (s *Sync) ReadOrder() string {
	if s.CopyOrder == "" {
		return CopyOrderAuto
	}
	return s.CopyOrder
}

// SkipInitialCopy configures starting a sync without its initial copy. With it on, every
// table whose copy has not started is marked copied, and the sync streams the changes
// queued since capture was installed. That is only correct when the target matched the
// source at the moment capture went on (writes stopped, capture installed, then writes
// resumed), so once the target has caught up the daemon compares every table against the
// source, like `replicare verify`, and reports any difference loudly. A table that has
// started copying finishes its copy, and a reseed always re-copies.
type SkipInitialCopy struct {
	// Enabled: unset or false → the normal initial copy (the default); true → skip it.
	Enabled *bool `yaml:"enabled"`
	// Verify: unset or true → compare each skipped table against the source once the
	// target has caught up (the default), including tables skipped by an earlier run
	// after Enabled is turned off; false → don't (the operator has checked).
	Verify *bool `yaml:"verify"`
}

// SkipsInitialCopy reports whether this sync starts without its initial copy. Unset is
// off, so it is a pure opt-in.
func (s *Sync) SkipsInitialCopy() bool {
	return s.SkipInitialCopy.Enabled != nil && *s.SkipInitialCopy.Enabled
}

// VerifiesSkippedCopy reports whether tables marked copied by skip_initial_copy are
// compared against the source once the target has caught up. On unless set false, and
// independent of Enabled: tables an earlier run skipped are still checked after the
// option is turned off.
func (s *Sync) VerifiesSkippedCopy() bool {
	return s.SkipInitialCopy.Verify == nil || *s.SkipInitialCopy.Verify
}

// DeferIndexes configures dropping a Postgres target's plain indexes for the initial
// copy and rebuilding them afterwards. Primary keys, unique indexes and indexes
// behind constraints are never touched, nor the indexes of a table the target role
// does not own.
type DeferIndexes struct {
	// Enabled: unset or true → on for a Postgres sync (the default); false → the copy
	// runs with the target's indexes in place, as before. It is off, whatever is set,
	// for a target that is also an active-active cluster member (a live node), and
	// setting it true there, or on a non-Postgres sync, is refused at load.
	Enabled *bool `yaml:"enabled"`
	// MaintenanceWorkMem is the memory each index build may sort in (Postgres
	// maintenance_work_mem, e.g. "1GB"). Empty → the target server's own setting.
	MaintenanceWorkMem string `yaml:"maintenance_work_mem"`
	// ParallelWorkers is how many extra workers each build may use (Postgres
	// max_parallel_maintenance_workers). 0 → the target server's own setting.
	ParallelWorkers int `yaml:"parallel_workers"`
}

// TargetTriggers configures keeping a Postgres target's own triggers (a version or
// audit row written on insert, an updated_at stamp, an append-only guard) from firing on
// replicare's writes, where they would make the target differ from the source. Where the
// target allows it, replicare's own connections run in replica mode, so ordinary
// triggers stay on for everyone else and simply skip replicare's writes; triggers that
// fire even then are switched off for as long as the sync runs and switched back on when
// it is paused, or by `replicare triggers restore`.
type TargetTriggers struct {
	// Enabled: unset or true → on for a Postgres sync (the default); false → the target's
	// triggers fire on replicare's writes, as before, and any replicare switched off are
	// switched back on. Off, whatever is set, for a target that is also an active-active
	// cluster member; setting it true there, or on a non-Postgres sync, is refused at load.
	Enabled *bool `yaml:"enabled"`
}

// GuardsTargetTriggers reports whether this sync keeps the named target's own triggers
// from firing on its writes: on by default for Postgres, never for a target that is also
// an active-active cluster member.
func (c *Config) GuardsTargetTriggers(s *Sync, target string) bool {
	if s.TargetTriggers.Enabled != nil && !*s.TargetTriggers.Enabled {
		return false
	}
	tgt := c.Targets[target]
	if tgt == nil || tgt.Engine != "postgres" {
		return false
	}
	if id := connIdentity(tgt); id != "" && c.clusterMemberIdentities()[id] {
		return false
	}
	return true
}

// DefersIndexes reports whether this sync drops and rebuilds the plain indexes of
// the named target around the initial copy: on by default for Postgres, never for a
// target that is also an active-active cluster member.
func (c *Config) DefersIndexes(s *Sync, target string) bool {
	if s.DeferIndexes.Enabled != nil && !*s.DeferIndexes.Enabled {
		return false
	}
	tgt := c.Targets[target]
	if tgt == nil || tgt.Engine != "postgres" {
		return false
	}
	if id := connIdentity(tgt); id != "" && c.clusterMemberIdentities()[id] {
		return false
	}
	return true
}

// IsEnabled reports whether the sync should run. The zero/unset value is enabled, so
// the flag is a pure opt-out and every pre-existing config keeps running unchanged.
func (s *Sync) IsEnabled() bool { return s.Enabled == nil || *s.Enabled }

// SyncsSequences reports whether continuous sequence syncing is enabled for this sync.
// The zero/unset value is off, so it is a pure opt-in and every pre-existing config is
// unchanged.
func (s *Sync) SyncsSequences() bool { return s.SyncSequences != nil && *s.SyncSequences }

// Cluster is one active-active (multi-master) replication group: a set of peer
// nodes, each simultaneously a source and a target, kept converged with writes
// accepted on any node. Conflict resolution is zero-config (replicare-managed HLC
// last-write-wins; see .sisyphus/multi-master-design.md §5.3) — there is nothing to declare
// beyond membership. Single-engine, like a sync. Additive and opt-in: a config with
// no clusters is exactly today's one-way daemon.
type Cluster struct {
	Name    string   `yaml:"name"`
	Engine  string   `yaml:"engine"`  // all members must share this engine
	Members []string `yaml:"members"` // keys into Config.Nodes; each is source AND target
	// Topology is the edge shape. v1 supports only "mesh" (full mesh, any N >= 2);
	// "ring"/"explicit" partial topologies are deferred (.sisyphus/multi-master-design.md §5.2).
	// Defaults to "mesh".
	Topology string   `yaml:"topology"`
	Include  []string `yaml:"include"` // selection globs, engine-interpreted (as syncs)
	Exclude  []string `yaml:"exclude"`
	Tuning   Tuning   `yaml:"tuning"`
	// Enabled gates whether this cluster runs, with the same opt-out semantics as
	// Sync.Enabled: unset/true runs every mesh edge; false pauses the whole cluster
	// (the daemon skips all of its edges at startup). Per-edge pausing is not exposed.
	Enabled *bool `yaml:"enabled"`
}

// IsEnabled reports whether the cluster should run. Unset value is enabled.
func (c *Cluster) IsEnabled() bool { return c.Enabled == nil || *c.Enabled }

// Tuning holds engine-neutral tuning knobs.
type Tuning struct {
	DrainInterval    Duration  `yaml:"drain_interval"`
	DrainBatch       int       `yaml:"drain_batch"`
	ApplyConcurrency int       `yaml:"apply_concurrency"`
	Retention        Retention `yaml:"retention"`
	Pool             Pool      `yaml:"pool"`
}

// Retention bounds source-side delta retention (CLAUDE.md §3.4).
type Retention struct {
	MaxAge   Duration `yaml:"max_age"`   // 0 = unbounded by age
	MaxBytes ByteSize `yaml:"max_bytes"` // 0 = unbounded by size
}

// Pool bounds connection usage so we stay a polite client (CLAUDE.md §4.1).
type Pool struct {
	MaxSourceConns int `yaml:"max_source_connections"`
	MaxTargetConns int `yaml:"max_target_connections"`
}

// Load reads, env-expands, parses, resolves engine blocks, and validates a config
// file. Unknown fields are rejected (strict) to catch typos early.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, fmt.Errorf("config: %s is empty", path)
	}

	// Parse into a node tree, expand env references, then re-emit so expanded
	// scalar types re-resolve correctly before strict typed decoding.
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}
	if err := expandEnv(&doc); err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	expanded, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, fmt.Errorf("config: re-encode %s: %w", path, err)
	}

	dec := yaml.NewDecoder(bytes.NewReader(expanded))
	dec.KnownFields(true)
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}

	c.applyDefaults()
	if err := c.resolveEngines(); err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("config: invalid %s: %w", path, err)
	}
	return &c, nil
}

// applyDefaults fills sensible defaults for omitted fields.
func (c *Config) applyDefaults() {
	if c.Logging.Level == "" {
		c.Logging.Level = "info"
	}
	if c.Logging.Format == "" {
		c.Logging.Format = "json"
	}
	if c.Observability.StallTimeout == 0 {
		c.Observability.StallTimeout = Duration(defaultStallTimeout)
	}
	for _, s := range c.Syncs {
		applyTuningDefaults(&s.Tuning)
	}
	// Cluster nodes: default each node's replication origin id to its map key.
	for name, n := range c.Nodes {
		if n.NodeID == "" {
			n.NodeID = name
		}
	}
	// Clusters share the sync tuning defaults; topology defaults to a full mesh.
	for _, cl := range c.Clusters {
		if cl.Topology == "" {
			cl.Topology = topologyMesh
		}
		applyTuningDefaults(&cl.Tuning)
	}
}

// applyTuningDefaults fills omitted tuning knobs — shared by syncs and clusters so
// the two stay in lockstep.
func applyTuningDefaults(t *Tuning) {
	if t.DrainInterval == 0 {
		t.DrainInterval = Duration(defaultDrainInterval)
	}
	if t.DrainBatch == 0 {
		t.DrainBatch = defaultDrainBatch
	}
	if t.ApplyConcurrency == 0 {
		t.ApplyConcurrency = defaultApplyConcurrency
	}
	if t.Retention.MaxAge == 0 {
		t.Retention.MaxAge = Duration(defaultRetentionMaxAge)
	}
	if t.Pool.MaxSourceConns == 0 {
		t.Pool.MaxSourceConns = defaultMaxConns
	}
	if t.Pool.MaxTargetConns == 0 {
		t.Pool.MaxTargetConns = defaultMaxConns
	}
}

// topologyMesh is the only cluster topology supported in v1 (full mesh, any N >= 2).
const topologyMesh = "mesh"

// clusterEngineUnsupported names engines that cannot participate in an active-active
// (multi-master) cluster, with the reason. Postgres and MySQL ship active-active via
// trigger CDC; Redis ships it via a metadata-keyspace version register (MM6), so it is
// no longer listed. The map (and the guard in validateCluster) is retained so a future
// engine that cannot do active-active can be rejected at config-load time with a clear
// message. A blocklist, not an allowlist, so the test engines keep working.
var clusterEngineUnsupported = map[string]string{}

// resolveEngines parses and validates each endpoint's engine-specific block.
func (c *Config) resolveEngines() error {
	for name, ep := range c.Sources {
		if err := ep.resolve("source", name); err != nil {
			return err
		}
	}
	for name, ep := range c.Targets {
		if err := ep.resolve("target", name); err != nil {
			return err
		}
	}
	for name, ep := range c.Nodes {
		if err := ep.resolve("node", name); err != nil {
			return err
		}
	}
	if c.StateStore != nil {
		if err := c.StateStore.resolve("state_store", "state_store"); err != nil {
			return err
		}
	}
	return nil
}

// resolve parses and validates the endpoint's engine-specific connection block.
func (e *Endpoint) resolve(role, name string) error {
	if e.Engine == "" {
		return fmt.Errorf("%s %q: engine is required", role, name)
	}
	parser, ok := lookupEngineParser(e.Engine)
	if !ok {
		return fmt.Errorf("%s %q: unknown engine %q (registered: %v)", role, name, e.Engine, RegisteredEngines())
	}
	block, ok := e.Blocks[e.Engine]
	if !ok {
		return fmt.Errorf("%s %q: missing %q connection block", role, name, e.Engine)
	}
	for k := range e.Blocks {
		if k != e.Engine {
			return fmt.Errorf("%s %q: unexpected key %q (expected only the %q block)", role, name, k, e.Engine)
		}
	}
	conn, err := parser(&block)
	if err != nil {
		return fmt.Errorf("%s %q: %w", role, name, err)
	}
	if err := conn.Validate(role, name); err != nil {
		return err
	}
	e.Conn = conn
	return nil
}

// Validate performs structural validation: at least one sync, unique names,
// resolvable refs, the single-engine rule, and tuning sanity.
func (c *Config) Validate() error {
	if len(c.Syncs) == 0 && len(c.Clusters) == 0 {
		return errors.New("no syncs or clusters defined")
	}
	if c.StateStore != nil && c.StateStore.Engine != "postgres" {
		return fmt.Errorf("state_store: engine %q is not supported in v1 (only postgres)", c.StateStore.Engine)
	}

	// Sync and cluster names share one namespace (each will own a distinct advisory
	// lock / cursor namespace at runtime), so they must be collectively unique.
	seen := map[string]bool{}
	for i, s := range c.Syncs {
		if s.Name == "" {
			return fmt.Errorf("syncs[%d]: name is required", i)
		}
		if seen[s.Name] {
			return fmt.Errorf("duplicate sync name %q", s.Name)
		}
		seen[s.Name] = true

		if s.Source == "" {
			return fmt.Errorf("sync %q: source is required", s.Name)
		}
		src, ok := c.Sources[s.Source]
		if !ok {
			return fmt.Errorf("sync %q: source %q is not defined in sources", s.Name, s.Source)
		}
		if len(s.Targets) == 0 {
			return fmt.Errorf("sync %q: at least one target is required", s.Name)
		}
		for _, ref := range s.Targets {
			tgt, ok := c.Targets[ref]
			if !ok {
				return fmt.Errorf("sync %q: target %q is not defined in targets", s.Name, ref)
			}
			// Single-engine rule: never cross-engine (CLAUDE.md §6).
			if tgt.Engine != src.Engine {
				return fmt.Errorf("sync %q: cross-engine replication is not supported: source %q is %q but target %q is %q",
					s.Name, s.Source, src.Engine, ref, tgt.Engine)
			}
		}

		if s.Tuning.Pool.MaxSourceConns <= 0 || s.Tuning.Pool.MaxTargetConns <= 0 {
			return fmt.Errorf("sync %q: pool connection limits must be positive", s.Name)
		}
		if s.Tuning.DrainInterval <= 0 {
			return fmt.Errorf("sync %q: drain_interval must be positive", s.Name)
		}
		if s.Tuning.DrainBatch <= 0 {
			return fmt.Errorf("sync %q: drain_batch must be positive", s.Name)
		}
		if s.Tuning.ApplyConcurrency < 1 {
			return fmt.Errorf("sync %q: apply_concurrency must be >= 1", s.Name)
		}

		// Continuous sequence syncing is passive/DR only. Refuse it when a target is
		// also an active-active cluster member: advancing a mesh node's counter to
		// max(id)+1 collapses every node onto one counter and silently loses rows via
		// LWW (.sisyphus/sequence-reseed-plan.md §5). This mirrors the reseed-sequences
		// CLI mesh guard, enforced at load so `validate`/`run` refuse it up front.
		if s.SyncsSequences() {
			members := c.clusterMemberIdentities()
			for _, ref := range s.Targets {
				if id := connIdentity(c.Targets[ref]); id != "" && members[id] {
					return fmt.Errorf("sync %q: sync_sequences cannot be enabled when target %q (%s) is also an active-active cluster member — advancing a mesh node's counter is silent data loss; use globally-unique keys (UUID v7 / ULID) for active-active id allocation (https://replicare.rudimk.com/failover.html#several-active)", s.Name, ref, id)
				}
			}
		}

		switch s.CopyOrder {
		case "", CopyOrderAuto, CopyOrderKey:
		case CopyOrderStorage:
			if src.Engine != "postgres" {
				return fmt.Errorf("sync %q: copy_order: storage is only supported for postgres syncs (this one is %q)", s.Name, src.Engine)
			}
		default:
			return fmt.Errorf("sync %q: copy_order must be auto, key or storage (got %q)", s.Name, s.CopyOrder)
		}

		// Deferred target indexes: Postgres only, never on a live mesh node. Unset is
		// resolved per target by DefersIndexes; only an explicit true is refused here.
		di := s.DeferIndexes
		if di.ParallelWorkers < 0 {
			return fmt.Errorf("sync %q: defer_indexes.parallel_workers must be >= 0", s.Name)
		}
		if di.Enabled != nil && *di.Enabled {
			if src.Engine != "postgres" {
				return fmt.Errorf("sync %q: defer_indexes is only supported for postgres syncs (this one is %q)", s.Name, src.Engine)
			}
			members := c.clusterMemberIdentities()
			for _, ref := range s.Targets {
				if id := connIdentity(c.Targets[ref]); id != "" && members[id] {
					return fmt.Errorf("sync %q: defer_indexes cannot be enabled when target %q (%s) is also an active-active cluster member — that node serves live traffic and needs its indexes; leave it unset or set it to false", s.Name, ref, id)
				}
			}
		}

		// Target triggers: Postgres only, never on a live mesh node. Unset is resolved per
		// target by GuardsTargetTriggers; only an explicit true is refused here.
		if tt := s.TargetTriggers.Enabled; tt != nil && *tt {
			if src.Engine != "postgres" {
				return fmt.Errorf("sync %q: target_triggers is only supported for postgres syncs (this one is %q)", s.Name, src.Engine)
			}
			members := c.clusterMemberIdentities()
			for _, ref := range s.Targets {
				if id := connIdentity(c.Targets[ref]); id != "" && members[id] {
					return fmt.Errorf("sync %q: target_triggers cannot be enabled when target %q (%s) is also an active-active cluster member — that node serves live traffic and needs its triggers; leave it unset or set it to false", s.Name, ref, id)
				}
			}
		}

		// The regular check: an explicit true is refused where it cannot run (another
		// engine, or a target that is an active-active member); unset is simply off there.
		if ce := s.Check.Enabled; ce != nil && *ce {
			if src.Engine != "postgres" && src.Engine != "mysql" {
				return fmt.Errorf("sync %q: check is only supported for postgres and mysql syncs (this one is %q)", s.Name, src.Engine)
			}
			members := c.clusterMemberIdentities()
			for _, ref := range s.Targets {
				if id := connIdentity(c.Targets[ref]); id != "" && members[id] {
					return fmt.Errorf("sync %q: check cannot be enabled when target %q (%s) is also an active-active cluster member — its rows include its peers' data; leave it unset or set it to false", s.Name, ref, id)
				}
			}
		}
		if s.Check.Interval < 0 || s.Check.Pause < 0 || s.Check.ChunkRows < 0 {
			return fmt.Errorf("sync %q: check.interval, check.pause and check.chunk_rows cannot be negative", s.Name)
		}
		if qe := s.QuietWarning.Enabled; qe != nil && *qe && src.Engine != "postgres" && src.Engine != "mysql" {
			return fmt.Errorf("sync %q: quiet_warning is only supported for postgres and mysql syncs (this one is %q)", s.Name, src.Engine)
		}
		if s.QuietWarning.Minimum < 0 {
			return fmt.Errorf("sync %q: quiet_warning.minimum cannot be negative", s.Name)
		}

		// Skipping the initial copy relies on trigger capture (every change since capture
		// went on is queued) and on a row-level check of the result, which Postgres and
		// MySQL have. Never on a mesh member: its rows include its peers' data.
		if s.SkipsInitialCopy() {
			if src.Engine != "postgres" && src.Engine != "mysql" {
				return fmt.Errorf("sync %q: skip_initial_copy is only supported for postgres and mysql syncs (this one is %q)", s.Name, src.Engine)
			}
			members := c.clusterMemberIdentities()
			for _, ref := range s.Targets {
				if id := connIdentity(c.Targets[ref]); id != "" && members[id] {
					return fmt.Errorf("sync %q: skip_initial_copy cannot be enabled when target %q (%s) is also an active-active cluster member", s.Name, ref, id)
				}
			}
		}
	}

	for i, cl := range c.Clusters {
		if err := c.validateCluster(i, cl, seen); err != nil {
			return err
		}
	}

	// Reject an un-declared replication cycle among one-way syncs (A->B + B->A, or a
	// ring). That topology loops changes forever and corrupts data (there is no origin
	// filtering on the one-way path); before this check it was accepted silently. A
	// genuine active-active topology must be declared as a cluster, which is exempt
	// (clusters are not syncs). See .sisyphus/multi-master-design.md §4.
	if err := c.detectSyncCycles(); err != nil {
		return err
	}
	return nil
}

// connIdentity is a database's identity for cycle detection: same engine + host +
// port + database ⇒ the same physical DB, regardless of the endpoint name, user, or
// TLS mode it was reached through. This is what lets us catch A->B + B->A even when
// the two directions name the same DB differently.
// ConnIdentity is an endpoint's database identity (engine, host, port, database), the
// same across the sources, targets and nodes maps: two endpoints with the same identity
// are the same database, whatever they are called.
func ConnIdentity(ep *Endpoint) string { return connIdentity(ep) }

func connIdentity(ep *Endpoint) string {
	if ep == nil || ep.Conn == nil {
		return ""
	}
	cc := ep.Conn.ConnConfig()
	return fmt.Sprintf("%s://%s:%d/%s", ep.Engine, cc.Host, cc.Port, cc.Database)
}

// clusterMemberIdentities returns the connection identity of every active-active
// cluster member node, as a set for membership tests (the sync_sequences mesh guard).
// Empty when the config has no clusters.
func (c *Config) clusterMemberIdentities() map[string]bool {
	out := map[string]bool{}
	for _, cl := range c.Clusters {
		for _, m := range cl.Members {
			if id := connIdentity(c.Nodes[m]); id != "" {
				out[id] = true
			}
		}
	}
	return out
}

// detectSyncCycles builds the directed graph of one-way syncs (each source → each of
// its targets, keyed by connection identity) and rejects any cycle, including a
// self-loop (a sync whose source and target are the same DB). Clusters are excluded
// by construction — they are the sanctioned bidirectional topology. A paused sync
// (enabled: false) moves no data, so it adds no edge: a config may hold a sync and its
// reverse while only one of them runs (the cutover and failback case), but never both
// running at once.
func (c *Config) detectSyncCycles() error {
	adj := map[string]map[string]bool{}
	addNode := func(id string) {
		if _, ok := adj[id]; !ok {
			adj[id] = map[string]bool{}
		}
	}
	for _, s := range c.Syncs {
		if !s.IsEnabled() {
			continue
		}
		from := connIdentity(c.Sources[s.Source])
		addNode(from)
		for _, ref := range s.Targets {
			to := connIdentity(c.Targets[ref])
			addNode(to)
			adj[from][to] = true
		}
	}

	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := map[string]int{}
	var stack, cycle []string
	var dfs func(string) bool
	dfs = func(n string) bool {
		color[n] = gray
		stack = append(stack, n)
		for m := range adj[n] {
			switch color[m] {
			case gray:
				start := 0
				for i, x := range stack {
					if x == m {
						start = i
						break
					}
				}
				cycle = append(append([]string{}, stack[start:]...), m)
				return true
			case white:
				if dfs(m) {
					return true
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[n] = black
		return false
	}
	for n := range adj {
		if color[n] == white && dfs(n) {
			return fmt.Errorf("replication cycle detected among one-way syncs (%s): this loops changes and corrupts data — declare an active-active topology as a `clusters:` entry instead (https://replicare.rudimk.com/failover.html#several-active)",
				strings.Join(cycle, " -> "))
		}
	}
	return nil
}

// validateCluster checks one active-active cluster: a unique name, an engine, at
// least two members that all resolve to nodes of that one engine, unique node ids,
// a supported topology, and sane tuning. Conflict resolution is zero-config, so
// there is no policy to validate.
func (c *Config) validateCluster(i int, cl *Cluster, seen map[string]bool) error {
	if cl.Name == "" {
		return fmt.Errorf("clusters[%d]: name is required", i)
	}
	if seen[cl.Name] {
		return fmt.Errorf("duplicate sync/cluster name %q", cl.Name)
	}
	seen[cl.Name] = true

	if cl.Engine == "" {
		return fmt.Errorf("cluster %q: engine is required", cl.Name)
	}
	// Reject engines that can't do active-active here, at config time, instead of
	// failing later at capture install with an opaque error. See .sisyphus/multi-master-design.md.
	if why, bad := clusterEngineUnsupported[cl.Engine]; bad {
		return fmt.Errorf("cluster %q: engine %q does not support active-active replication: %s. Only postgres, mysql and redis do — use a one-way `syncs:` entry for this engine instead (see https://replicare.rudimk.com/failover.html#several-active)",
			cl.Name, cl.Engine, why)
	}
	if cl.Topology != topologyMesh {
		return fmt.Errorf("cluster %q: topology %q is not supported in v1 (only %q — full mesh; ring/partial are deferred, see https://replicare.rudimk.com/failover.html#several-active)",
			cl.Name, cl.Topology, topologyMesh)
	}
	if len(cl.Members) < 2 {
		return fmt.Errorf("cluster %q: at least two members are required (an active-active cluster needs >= 2 nodes)", cl.Name)
	}

	nodeIDs := map[string]bool{}
	memberNames := map[string]bool{}
	for _, ref := range cl.Members {
		if memberNames[ref] {
			return fmt.Errorf("cluster %q: member %q listed more than once", cl.Name, ref)
		}
		memberNames[ref] = true

		node, ok := c.Nodes[ref]
		if !ok {
			return fmt.Errorf("cluster %q: member %q is not defined in nodes", cl.Name, ref)
		}
		// Single-engine rule, as for syncs (CLAUDE.md §6): a cluster never crosses engines.
		if node.Engine != cl.Engine {
			return fmt.Errorf("cluster %q: cross-engine replication is not supported: cluster engine is %q but member %q is %q",
				cl.Name, cl.Engine, ref, node.Engine)
		}
		if nodeIDs[node.NodeID] {
			return fmt.Errorf("cluster %q: duplicate node_id %q (members must have distinct node ids)", cl.Name, node.NodeID)
		}
		nodeIDs[node.NodeID] = true
	}

	if cl.Tuning.Pool.MaxSourceConns <= 0 || cl.Tuning.Pool.MaxTargetConns <= 0 {
		return fmt.Errorf("cluster %q: pool connection limits must be positive", cl.Name)
	}
	if cl.Tuning.DrainInterval <= 0 {
		return fmt.Errorf("cluster %q: drain_interval must be positive", cl.Name)
	}
	if cl.Tuning.DrainBatch <= 0 {
		return fmt.Errorf("cluster %q: drain_batch must be positive", cl.Name)
	}
	if cl.Tuning.ApplyConcurrency < 1 {
		return fmt.Errorf("cluster %q: apply_concurrency must be >= 1", cl.Name)
	}
	return nil
}
