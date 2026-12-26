package redis

import (
	"context"
	"sync/atomic"

	"github.com/rudimk/replicare/internal/engine"
)

// Source is the Redis read side: topology/version introspection (RM1/RM2), SCAN
// initial snapshot (RM4), SCAN reconciliation + DUMP re-read (RM5), and durable
// delete detection (RM6). RM0 implements only the connection lifecycle and the
// version/fork probe; the remaining methods are stubs until their milestones
// (see .sisyphus/redis-plan.md).
type Source struct {
	cfg engine.ConnConfig
	db  *conn
	// sel is the compiled sync key-selection, learned from the first Introspect
	// (the daemon introspects with the real sync selection before copy; RM4's
	// CopyChunk applies it at SCAN time). nil means match-all. First-write-wins so
	// the copy layer's later column-probe Introspect (a unit-ref selection) does
	// not clobber the real key-globs. See introspect.go / copy.go.
	sel *selection

	// recon is the streaming reconciliation SCAN state (RM5), held across
	// ReadDirtyKeys calls so a pass is bounded, not buffered. changeID is the
	// monotonic per-unit change-id (a lag/ordering hint only; §0.4).
	recon    *reconState
	changeID int64

	// notify is the optional keyspace-notification accelerator (RM7); nil when off.
	notify *notifier

	// cluster and nodeID enable active-active mesh mode (MM6). When cluster is
	// true the source drives from the metadata keyspace (version register), stamps
	// detected local writes with (hlc, nodeID), and surfaces tombstones — see
	// mesh_source.go. nodeID is this member's stable replication-origin identity.
	// A one-way source leaves both zero and behaves exactly as before.
	cluster bool
	nodeID  string
	// metaRecon is the cluster metadata-keyspace rolling SCAN state (deletes /
	// tombstones), held across ReadDirtyKeys calls alongside recon (data keyspace).
	metaRecon *reconState

	// atomicReads takes each key's value and expiry in one MULTI … EXEC
	// (ReadKeysAtomically). Off unless the target is written with ordinary commands.
	atomicReads atomic.Bool
}

var (
	_ engine.Source              = (*Source)(nil)
	_ engine.ClusterReadSource   = (*Source)(nil)
	_ engine.OriginAwareCapturer = (*Source)(nil)
	_ engine.TombstoneGC         = (*Source)(nil)
	_ engine.AtomicKeyReader     = (*Source)(nil)
)

// Connect opens the (standalone, RM0) Redis client and pings it.
func (s *Source) Connect(ctx context.Context) error {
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

// Close stops the notification accelerator (if any) and releases the client. Safe
// on an unconnected Source.
func (s *Source) Close(context.Context) error {
	s.stopNotifier()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// HealthCheck pings the source (bounded by ctx). go-redis pools and re-dials on
// its own, so a failure means the server itself is unreachable; the pipeline
// reconnects (which also rebuilds per-shard scanners).
func (s *Source) HealthCheck(ctx context.Context) error {
	if s.db == nil {
		return errNotConnected
	}
	return s.db.ping(ctx)
}

// ServerVersion returns the numeric server version and refuses unsupported forks.
func (s *Source) ServerVersion(ctx context.Context) (int, error) {
	if s.db == nil {
		return 0, errNotConnected
	}
	return serverVersion(ctx, s.db)
}

// --- stubs until their milestones (redis-plan RM2–RM7) ---

// Introspect synthesizes the unit pseudo-schema + module capabilities (RM2).
func (s *Source) Introspect(ctx context.Context, sel engine.Selection) (*engine.Schema, error) {
	if s.db == nil {
		return nil, errNotConnected
	}
	if s.sel == nil {
		s.sel = compileSelection(sel)
	}
	return introspect(ctx, s.db, s.cfg, sel)
}

// HoldsCopySelection implements engine.CopySelectionHolder: the copy SCAN filters keys by
// the selection this Source was first introspected with, so every copy connection needs it.
func (s *Source) HoldsCopySelection() bool { return true }

// InstallCapture / RemoveCapture — see notify.go (RM7, the keyspace-notification accelerator).
// ReadDirtyKeys, RereadCurrent, ConfirmConsumed, DeltaBacklog, Purge — see stream.go (RM5).
