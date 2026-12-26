package redis

import (
	"context"
	"errors"
	"io"

	"github.com/rudimk/replicare/internal/engine"
)

// errNotConnected is returned by a method invoked before Connect.
var errNotConnected = errors.New("redis: not connected")

// Sink is the Redis write side: RESTORE-based bulk load (RM4), RESTORE/DEL apply
// (RM5), and target-keyspace enumeration for delete reconciliation (RM6). RM0
// implements only the connection lifecycle and version/fork probe.
type Sink struct {
	cfg engine.ConnConfig
	db  *conn
	// sel is the compiled sync key-selection (learned from the first Introspect,
	// first-write-wins), so ScanTargetKeys never surfaces — and delete
	// reconciliation never DELETEs — target keys outside the selection. nil = all.
	sel *selection
	// targetRecon is the delete-sweep's bounded per-shard target-SCAN state, held
	// across ScanTargetKeys calls (RM6, §0.4).
	targetRecon *reconState

	// cluster and nodeID enable active-active mesh mode (MM6). In cluster mode apply
	// is version-guarded (loop suppression + HLC last-write-wins, mesh_sink.go) and
	// the stateless delete sweep is disabled (deletes flow as version-guarded
	// tombstones instead). nodeID is this target member's origin identity. A one-way
	// sink leaves both zero and behaves exactly as before.
	cluster bool
	nodeID  string

	// route is how keys are written (route.go); nil until the target has been asked.
	route         *sinkRoute
	onRouteChange func(engine.WriteRoute)
	// warnedConsumers are the streams already reported for losing their consumers'
	// idle times, so a rolling pass does not repeat it.
	warnedConsumers map[string]bool
}

var (
	_ engine.Sink              = (*Sink)(nil)
	_ engine.KeyLister         = (*Sink)(nil)
	_ engine.OriginMarkingSink = (*Sink)(nil)
	_ engine.WriteRouter       = (*Sink)(nil)
)

// Connect opens the (standalone, RM0) Redis client and pings it.
func (s *Sink) Connect(ctx context.Context) error {
	if s.db != nil {
		return nil
	}
	c, err := open(ctx, s.cfg)
	if err != nil {
		return err
	}
	s.db = c
	return nil
}

// Close releases the client. Safe on an unconnected Sink.
func (s *Sink) Close(context.Context) error {
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// HealthCheck pings the target (bounded by ctx). go-redis pools and re-dials on
// its own, so a failure means the server itself is unreachable; the pipeline
// reconnects.
func (s *Sink) HealthCheck(ctx context.Context) error {
	if s.db == nil {
		return errNotConnected
	}
	return s.db.ping(ctx)
}

// ServerVersion returns the numeric server version and refuses unsupported forks.
func (s *Sink) ServerVersion(ctx context.Context) (int, error) {
	if s.db == nil {
		return 0, errNotConnected
	}
	return serverVersion(ctx, s.db)
}

// --- stubs until their milestones (redis-plan RM2–RM6) ---

// Introspect synthesizes the target unit pseudo-schema + module capabilities (RM2).
func (s *Sink) Introspect(ctx context.Context, sel engine.Selection) (*engine.Schema, error) {
	if s.db == nil {
		return nil, errNotConnected
	}
	if s.sel == nil {
		s.sel = compileSelection(sel)
	}
	schema, err := introspect(ctx, s.db, s.cfg, sel)
	if err != nil {
		return nil, err
	}
	route, err := s.WriteRoute(ctx)
	if err != nil {
		return nil, err
	}
	schema.Capabilities.WriteRoute = &route
	return schema, nil
}

// ScanTargetKeys returns the next bounded batch of selected target keys for the
// delete sweep (RM6). It carries the real per-shard cursor internally (targetRecon)
// across ticks; the cursor argument is ignored, and next==0 signals a completed
// rolling pass. Keys outside the sync selection are never surfaced, so the sweep
// can never delete a key the user didn't select.
func (s *Sink) ScanTargetKeys(ctx context.Context, _ engine.TableRef, _ uint64, count int) ([]engine.KeyValues, uint64, error) {
	if s.db == nil {
		return nil, 0, errNotConnected
	}
	// Cluster (mesh) mode disables the stateless "missing at source => DEL" sweep:
	// in a full mesh a key absent at one source but present here is a legitimate peer
	// write, not an orphan, so deleting it would destroy a peer's data. Mesh deletes
	// flow only as version-guarded tombstones through the apply path (mesh_sink.go).
	// Returning an empty completed pass makes the neutral DeleteSweepStep a no-op.
	if s.cluster {
		return nil, 0, nil
	}
	if count <= 0 {
		count = defaultScanCount
	}
	if s.targetRecon == nil {
		sc, err := s.db.shardScanners(ctx, s.cfg)
		if err != nil {
			return nil, 0, err
		}
		s.targetRecon = &reconState{scanners: sc, cursors: make([]uint64, len(sc)), done: make([]bool, len(sc))}
	}
	tun := tuningFromParams(s.cfg.Params)
	strs, passComplete, err := scanBatch(ctx, s.targetRecon, tun.scanCount, count, s.sel)
	if err != nil {
		return nil, 0, err
	}
	keys := make([]engine.KeyValues, 0, len(strs))
	for _, k := range strs {
		keys = append(keys, engine.KeyValues{k})
	}
	next := uint64(1)
	if passComplete {
		next = 0
	}
	return keys, next, nil
}

// BulkLoad reads the DUMP framing and writes each key, with RESTORE ... REPLACE or, on
// a target that refuses it, with ordinary commands (write.go). cols/mode are neutral-contract parameters Redis ignores: there are no
// columns, and REPLACE is inherently idempotent so LoadDirect and LoadMerge behave
// identically. In cluster mode the routing client dispatches each RESTORE to the
// key's owning shard. Returns the number of keys restored.
func (s *Sink) BulkLoad(ctx context.Context, _ engine.TableRef, _ []string, r io.Reader, _ engine.LoadMode) (int64, error) {
	if s.db == nil {
		return 0, errNotConnected
	}
	return s.writeStream(ctx, r, nil)
}

// DeleteRange is a no-op for Redis: there is no ordered key space to range-delete,
// and initial-copy resume re-SCANs from cursor 0 with idempotent RESTORE REPLACE
// (redis-plan §0.5). The neutral copy layer only calls this when a keyset watermark
// is present, which a Redis unit never sets.
func (s *Sink) DeleteRange(context.Context, engine.TableRef, engine.KeyValues, engine.KeyValues) error {
	return nil
}

// ApplyPass is unused by the Redis path: streaming apply goes through the
// component ApplyTx (BeginApply, see apply.go), not the single-table ApplyPass.
func (s *Sink) ApplyPass(context.Context, engine.TableRef, []string, []engine.KeyValues, io.Reader) error {
	return errNotImplemented // Redis uses BeginApply/ApplyTx (apply.go)
}

// BeginApply — see apply.go (RM5, the thin RESTORE-REPLACE ApplyTx).
