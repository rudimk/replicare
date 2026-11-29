package pipeline

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
	"github.com/rudimk/replicare/internal/state"
)

// The regular check's once-a-minute summary. Most tables compare in seconds, so the
// per-table progress line (check_progress.go) never shows, and a round of 820 tables ran
// for hours with nothing in the logs (production, 0.10.1). So while the check is working,
// a check.summary line says once a minute how many tables match, how many are left, and
// what it is doing right now; when every table is checked and nothing is due, it says so
// once, with when the next table is due.

// check phases, for the summary.
const (
	phaseComparing = "comparing"
	phaseBehind    = "behind"
	phaseWaiting   = "waiting"
	phaseIdle      = "idle"
)

// roundState is what the summary reports.
type roundState struct {
	mu      sync.Mutex
	phase   string
	table   engine.TableRef
	counts  checkCounts
	nextDue time.Time
}

// checkCounts are the tables by where their check stands.
type checkCounts struct {
	total, ok, notChecked, repairing, differs, failed int
}

// countChecks counts the tables by their last result (no record = not checked yet).
func countChecks(tables []engine.TableRef, recs map[engine.TableRef]state.TableCheck) checkCounts {
	c := checkCounts{total: len(tables)}
	for _, t := range tables {
		switch recs[t].Result {
		case checkOK:
			c.ok++
		case checkRepairing:
			c.repairing++
		case checkDiffers:
			c.differs++
		case checkFailed:
			c.failed++
		default:
			c.notChecked++
		}
	}
	return c
}

// summaryText is the check.summary line.
func summaryText(target engine.TargetID, phase string, table engine.TableRef, c checkCounts, nextDue, now time.Time) string {
	var b strings.Builder
	fmt.Fprintf(&b, "regular check on %s: %d of %d tables match the source", target, c.ok, c.total)
	var rest []string
	if c.notChecked > 0 {
		rest = append(rest, fmt.Sprintf("%d not checked yet", c.notChecked))
	}
	if c.repairing > 0 {
		rest = append(rest, fmt.Sprintf("%d being repaired", c.repairing))
	}
	if c.differs > 0 {
		rest = append(rest, fmt.Sprintf("%d differ (see check.drift)", c.differs))
	}
	if c.failed > 0 {
		rest = append(rest, fmt.Sprintf("%d couldn't be compared (see check.failed)", c.failed))
	}
	if len(rest) > 0 {
		b.WriteString(", " + strings.Join(rest, ", "))
	}
	switch phase {
	case phaseComparing:
		fmt.Fprintf(&b, "; now comparing %s", table)
	case phaseBehind:
		b.WriteString("; paused while the target is behind (a change has waited over a minute)")
	case phaseWaiting:
		b.WriteString("; waiting for the check of tables copied earlier to finish")
	case phaseIdle:
		fmt.Fprintf(&b, "; nothing due, the next table is due in %s", nextDue.Sub(now).Round(time.Minute))
	}
	return b.String()
}

// summaryLog writes a check.summary line (a variable so tests can see the lines).
var summaryLog = func(s *Syncer, msg string) {
	s.logOnly(context.Background(), "INFO", observability.EventCheckSummary, msg)
}

// setRound records what the check is doing now. Entering idle logs one line at once
// (the minute ticker stays quiet while idle, so a day of waiting is not 1,440 lines).
func (s *Syncer) setRound(phase string, t engine.TableRef, c checkCounts, nextDue time.Time) {
	s.round.mu.Lock()
	wasIdle := s.round.phase == phaseIdle
	s.round.phase, s.round.table, s.round.counts, s.round.nextDue = phase, t, c, nextDue
	s.round.mu.Unlock()
	if phase == phaseIdle && !wasIdle {
		summaryLog(s, summaryText(s.Target, phase, t, c, nextDue, time.Now()))
	}
}

// startRoundSummary logs the summary once a minute while the check is working, until
// ctx ends; the returned func waits for it to stop.
func (s *Syncer) startRoundSummary(ctx context.Context) (wait func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(checkProgressEvery)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			s.round.mu.Lock()
			phase, t, c, next := s.round.phase, s.round.table, s.round.counts, s.round.nextDue
			s.round.mu.Unlock()
			if phase == "" || phase == phaseIdle {
				continue
			}
			summaryLog(s, summaryText(s.Target, phase, t, c, next, time.Now()))
		}
	}()
	return func() { <-done }
}
