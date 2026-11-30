package statepg

import (
	"context"
	"fmt"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/state"
)

var _ state.ActivityStore = (*Store)(nil)

// AddActivity implements state.ActivityStore.
func (s *Store) AddActivity(ctx context.Context, sync string, target engine.TargetID, slot time.Time, changes int64) error {
	if err := s.requirePool(); err != nil {
		return err
	}
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO replicare_state.activity (sync, target, slot, changes) VALUES ($1, $2, $3, $4)
		ON CONFLICT (sync, target, slot) DO UPDATE SET changes = replicare_state.activity.changes + EXCLUDED.changes`,
		sync, string(target), slot.UTC(), changes); err != nil {
		return fmt.Errorf("statepg: record activity of %s/%s: %w", sync, target, err)
	}
	return nil
}

// ListActivity implements state.ActivityStore.
func (s *Store) ListActivity(ctx context.Context, sync string, target engine.TargetID, since time.Time) ([]state.ActivityBucket, error) {
	if err := s.requirePool(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT slot, changes FROM replicare_state.activity
		WHERE sync = $1 AND target = $2 AND slot >= $3
		ORDER BY slot`, sync, string(target), since.UTC())
	if err != nil {
		return nil, fmt.Errorf("statepg: list activity of %s/%s: %w", sync, target, err)
	}
	defer rows.Close()
	var out []state.ActivityBucket
	for rows.Next() {
		var b state.ActivityBucket
		if err := rows.Scan(&b.Start, &b.Changes); err != nil {
			return nil, fmt.Errorf("statepg: scan activity: %w", err)
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("statepg: list activity of %s/%s: %w", sync, target, err)
	}
	return out, nil
}

// PruneActivity implements state.ActivityStore.
func (s *Store) PruneActivity(ctx context.Context, sync string, target engine.TargetID, before time.Time) error {
	if err := s.requirePool(); err != nil {
		return err
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM replicare_state.activity WHERE sync = $1 AND target = $2 AND slot < $3`,
		sync, string(target), before.UTC()); err != nil {
		return fmt.Errorf("statepg: prune activity of %s/%s: %w", sync, target, err)
	}
	return nil
}
