package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/rudimk/replicare/internal/engine"
)

// Tombstone / version-register GC for MySQL (CLAUDE.md §5.3), mirroring
// internal/engine/postgres/mesh_gc.go. A tombstone is reclaimable once its delete's
// delta row is gone — which, because a delta is purged only when consumed by ALL
// target edges (and consumption runs after the apply commits on each peer), means
// every peer has applied the delete and can no longer produce an older write for the
// key. So GC removes a register tombstone exactly when its key has no remaining delta.
//
// Before the delete, the HLC floor is raised to the largest version among the
// tombstones it is about to remove (raiseFloor). A local write stamps its version above
// the key's register row (registerStampSQL); once the tombstone row is gone, only the
// floor is left to keep a re-created key above its own earlier delete, should the wall
// clock have stepped back meanwhile. Raising first is safe (a higher floor only orders
// later writes higher). A tombstone that becomes removable between the two statements
// would need every peer to apply and confirm its delete in that instant; one written by
// an apply is already covered, since the apply raised the floor when it committed.
//
// The multi-table DELETE form (`DELETE g FROM reg g …`) is used so the target alias
// works on MySQL 5.7 too (single-table DELETE aliases need 8.0.16+).
func (s *Source) GCTombstones(ctx context.Context, t engine.TableRef) (int64, error) {
	if !s.cluster {
		return 0, nil
	}
	if s.db == nil {
		return 0, errNotConnected
	}
	relID, pkCols, ok, err := s.lookupRegistry(ctx, t)
	if err != nil {
		return 0, fmt.Errorf("mysql: gc tombstones %s: %w", t, err)
	}
	if !ok || len(pkCols) == 0 {
		return 0, nil
	}
	reg := captureRef(registerTableName(t))
	delta := captureRef(deltaTableName(relID))
	conds := make([]string, len(pkCols))
	for i, name := range pkCols {
		conds[i] = fmt.Sprintf("d.k%d = g.%s", i+1, bq(name))
	}
	reclaimable := fmt.Sprintf("g.rc_deleted = 1 AND NOT EXISTS (SELECT 1 FROM %s d WHERE %s)",
		delta, strings.Join(conds, " AND "))
	var phys int64
	var log int
	err = s.db.QueryRowContext(ctx, fmt.Sprintf(
		"SELECT g.rc_hlc_phys, g.rc_hlc_log FROM %s g WHERE %s ORDER BY g.rc_hlc_phys DESC, g.rc_hlc_log DESC LIMIT 1",
		reg, reclaimable)).Scan(&phys, &log)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil // nothing to remove
	}
	if err != nil {
		return 0, fmt.Errorf("mysql: gc tombstones %s: %w", t, err)
	}
	if err := raiseFloor(ctx, s.db, phys, log); err != nil {
		return 0, fmt.Errorf("mysql: gc tombstones %s: %w", t, err)
	}
	res, err := s.db.ExecContext(ctx, fmt.Sprintf("DELETE g FROM %s g WHERE %s", reg, reclaimable))
	if err != nil {
		return 0, fmt.Errorf("mysql: gc tombstones %s: %w", t, err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

var _ engine.TombstoneGC = (*Source)(nil)
