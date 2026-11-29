package statepg

import (
	"context"
	"fmt"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/state"
)

var _ state.TableCheckStore = (*Store)(nil)

// SaveTableCheck implements state.TableCheckStore.
func (s *Store) SaveTableCheck(ctx context.Context, sync string, c state.TableCheck) error {
	if err := s.requirePool(); err != nil {
		return err
	}
	var confirmed *time.Time
	if !c.ConfirmedAt.IsZero() {
		confirmed = &c.ConfirmedAt
	}
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO replicare_state.table_checks
		  (sync, target, schema_name, table_name, result, rows_different, detail, checked_at, confirmed_at, due_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (sync, target, schema_name, table_name) DO UPDATE SET
		  result = EXCLUDED.result, rows_different = EXCLUDED.rows_different, detail = EXCLUDED.detail,
		  checked_at = EXCLUDED.checked_at, confirmed_at = EXCLUDED.confirmed_at, due_at = EXCLUDED.due_at`,
		sync, string(c.Target), c.Table.Schema, c.Table.Name, c.Result, c.RowsDifferent, c.Detail,
		c.CheckedAt, confirmed, c.DueAt); err != nil {
		return fmt.Errorf("statepg: save check of %s: %w", c.Table, err)
	}
	return nil
}

// ListTableChecks implements state.TableCheckStore.
func (s *Store) ListTableChecks(ctx context.Context, sync string) ([]state.TableCheck, error) {
	if err := s.requirePool(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT target, schema_name, table_name, result, rows_different, detail, checked_at, confirmed_at, due_at
		FROM replicare_state.table_checks
		WHERE sync = $1
		ORDER BY target, schema_name, table_name`, sync)
	if err != nil {
		return nil, fmt.Errorf("statepg: list checks of %s: %w", sync, err)
	}
	defer rows.Close()
	var out []state.TableCheck
	for rows.Next() {
		var (
			c         state.TableCheck
			target    string
			confirmed *time.Time
		)
		if err := rows.Scan(&target, &c.Table.Schema, &c.Table.Name, &c.Result, &c.RowsDifferent, &c.Detail,
			&c.CheckedAt, &confirmed, &c.DueAt); err != nil {
			return nil, fmt.Errorf("statepg: scan check: %w", err)
		}
		c.Target = engine.TargetID(target)
		if confirmed != nil {
			c.ConfirmedAt = *confirmed
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("statepg: list checks of %s: %w", sync, err)
	}
	return out, nil
}
