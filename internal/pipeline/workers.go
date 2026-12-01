package pipeline

import (
	"context"
	"fmt"

	"github.com/rudimk/replicare/internal/copy"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
)

// The copy pool on demand (decision, 0.12.0, from production). Every sync used to open
// its copy pool (3 source + 3 target connections by default) at start and keep it for
// good, although only a copy or a reseed uses it: with apply_concurrency 1 (the
// default) streaming applies on its own pair. On a database shared by several syncs
// those idle connections added up. When OpenWorkers is set, the pool is opened when a
// copy or a reseed needs it and closed once the sync streams again; with
// apply_concurrency above 1 it is kept, since streaming then applies over it.

// ensureWorkers opens the copy pool if it is not open. Its target connections run in
// replica mode when the main one does (the target's own triggers, triggers.go).
func (s *Syncer) ensureWorkers(ctx context.Context) error {
	s.workersMu.Lock()
	defer s.workersMu.Unlock()
	if len(s.Workers) > 0 {
		return nil
	}
	if s.OpenWorkers == nil {
		return fmt.Errorf("syncer %s: no copy workers", s.Name)
	}
	ws, err := s.OpenWorkers(ctx)
	if err != nil {
		return fmt.Errorf("syncer %s: open the copy connections: %w", s.Name, err)
	}
	if s.replicaOn {
		for _, w := range ws {
			if g, ok := w.Sink.(engine.TriggerGuard); ok {
				if err := g.UseReplicaMode(ctx, true); err != nil {
					closeWorkers(ws)
					return fmt.Errorf("syncer %s: replica mode on a copy connection: %w", s.Name, err)
				}
			}
		}
	}
	s.Workers, s.workersOpened = ws, true
	s.logOnly(ctx, "INFO", observability.EventCopyConnections,
		fmt.Sprintf("opened %d copy connection pairs", len(ws)))
	return nil
}

// DropWorkers closes the copy pool if ensureWorkers opened it (why says why, for the
// log). A pool given at build (Workers set, no OpenWorkers) is the caller's to close.
func (s *Syncer) DropWorkers(ctx context.Context, why string) {
	s.workersMu.Lock()
	defer s.workersMu.Unlock()
	if !s.workersOpened {
		return
	}
	n := len(s.Workers)
	closeWorkers(s.Workers)
	s.Workers, s.workersOpened = nil, false
	s.logOnly(ctx, "INFO", observability.EventCopyConnections,
		fmt.Sprintf("closed the %d copy connection pairs: %s", n, why))
}

// idleWorkers closes the copy pool when streaming does not apply over it.
func (s *Syncer) idleWorkers(ctx context.Context) {
	if s.ApplyConcurrency <= 1 {
		s.DropWorkers(ctx, "streaming applies on its own connections")
	}
}

func closeWorkers(ws []copy.Worker) {
	for _, w := range ws {
		if w.Src != nil {
			_ = w.Src.Close(context.Background())
		}
		if w.Sink != nil {
			_ = w.Sink.Close(context.Background())
		}
	}
}
