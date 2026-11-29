package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
	"github.com/rudimk/replicare/internal/state"
)

// The regular check (the sync's check:, on by default for Postgres and MySQL, decision
// 0.10.0). Streaming keeps a target up to date with every change captured on the source,
// but it cannot see a row that was already wrong before its last change (for example,
// copied while something on the target rewrote it). So once the target has caught up,
// every table is compared with the source, row by row, the same way as `replicare
// verify`, one table at a time on connections of its own; rows that differ are queued on
// the source to be written again, and the table is compared again until it matches. Each
// table is compared again Interval after its last comparison, so the dashboard always
// says when each table was last confirmed. Where each table stands is kept in the state
// store, so a restart carries on with the table due first.
//
// It reads every table in full on both ends, so it is paced: one table at a time (never
// beside the one-time check of skipped or pending tables), the verify pause between key
// ranges, and it waits whenever the target is behind (its oldest queued change over a
// minute old), so it never competes with a catch-up.

// regularCheckIdle is the longest the loop sleeps before looking at what is due again.
var regularCheckIdle = 10 * time.Minute

// lagWaitPoll is how often a check waiting for the target to catch up looks again.
var lagWaitPoll = 30 * time.Second

// Check results, as kept in the state store and in replicare_table_check_info.
const (
	checkNotChecked = "not_checked"
	checkOK         = "ok"
	checkRepairing  = "repairing"
	checkDiffers    = "differs"
	checkFailed     = "failed"
)

// noteLag records whether every table's oldest queued change is under a minute old right
// now, for the regular check, which waits while it is not.
func (s *Syncer) noteLag(caughtUp bool) { s.lagOK.Store(caughtUp) }

// initCaughtUp makes the channel closed on the first caught-up pass (both checks wait
// for it). Called before the monitor starts, so it is never written while read.
func (s *Syncer) initCaughtUp() {
	if s.caughtUp == nil {
		s.caughtUp = make(chan struct{})
	}
}

// checkOrder lists the target's tables in component order (parents first), the order a
// first round checks them in.
func (s *Syncer) checkOrder() []engine.TableRef {
	var all []engine.TableRef
	seen := map[engine.TableRef]bool{}
	for _, comp := range s.Components {
		for _, t := range comp.Order {
			if !seen[t] {
				seen[t] = true
				all = append(all, t)
			}
		}
	}
	if len(all) == 0 {
		all = append(all, s.Replicable...)
	}
	out := all[:0:0]
	for _, t := range all {
		if !s.CheckShared[t] {
			out = append(out, t)
		}
	}
	return out
}

// sharedNote records, once per start, the tables the checks leave alone because another
// job writes to them on this target.
func (s *Syncer) sharedNote(ctx context.Context) {
	if len(s.CheckShared) == 0 {
		return
	}
	var mine []engine.TableRef
	for _, t := range s.Replicable {
		if s.CheckShared[t] {
			mine = append(mine, t)
		}
	}
	if len(mine) == 0 {
		return
	}
	s.recordEvent(ctx, state0(s, "WARN", engine.TableRef{}, observability.EventCheckFailed,
		fmt.Sprintf("not checking %s against the source: another sync or cluster in the config also writes to them on this target, so rows it wrote would look extra and repairing them would delete them: %s",
			tablesWord(len(mine)), joinRefs(mine))))
}

// startRegularCheck starts the regular check in the background and returns a func that
// waits for it to stop. A no-op when it is turned off or the state store cannot keep its
// progress.
func (s *Syncer) startRegularCheck(ctx context.Context) (wait func()) {
	if !s.RegularCheck || s.SkipCheck == nil || s.Store == nil {
		return func() {}
	}
	cs, ok := s.Store.(state.TableCheckStore)
	if !ok {
		return func() {}
	}
	tables := s.checkOrder()
	if len(tables) == 0 {
		return func() {}
	}
	// Show where every table stands from the start, not only once the check reaches it.
	recs, err := s.loadTableChecks(ctx, cs)
	if err != nil {
		s.log(ctx, "read where the regular check of each table stands (read again when it starts)", err)
	}
	for _, t := range tables {
		s.publishTableCheck(t, recs[t])
	}
	s.initCaughtUp()
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
			return
		case <-s.caughtUp:
		}
		s.runRegularCheck(ctx, cs, tables)
	}()
	return func() { <-done }
}

// loadTableChecks reads this target's table checks.
func (s *Syncer) loadTableChecks(ctx context.Context, cs state.TableCheckStore) (map[engine.TableRef]state.TableCheck, error) {
	all, err := cs.ListTableChecks(ctx, s.Name)
	if err != nil {
		return map[engine.TableRef]state.TableCheck{}, err
	}
	out := make(map[engine.TableRef]state.TableCheck, len(all))
	for _, c := range all {
		if c.Target == s.Target {
			out[c.Table] = c
		}
	}
	return out, nil
}

func (s *Syncer) publishTableCheck(t engine.TableRef, rec state.TableCheck) {
	st := rec.Result
	if st == "" {
		st = checkNotChecked
	}
	s.Tel.SetTableCheck(s.Name, s.Target, t, st, rec.RowsDifferent, rec.ConfirmedAt)
}

// nextDue picks the table to compare next: one never compared (in check order) first,
// else the one due soonest.
//
// A table waiting to be compared again soon, because rows were just repaired or the
// comparison could not run, goes ahead of everything else once its wait is over:
// otherwise it queued behind every table never compared (a whole first round, hours on
// 820 tables), and "being repaired" stayed on the dashboard long after the rows were
// rewritten (production, 0.10.2).
func nextDue(tables []engine.TableRef, recs map[engine.TableRef]state.TableCheck, deferred map[engine.TableRef]time.Time, now time.Time) (engine.TableRef, time.Time) {
	var best engine.TableRef
	var bestDue time.Time
	bestUrgent, found := false, false
	for _, t := range tables {
		due := time.Time{} // never compared: due now
		rec, ok := recs[t]
		if ok {
			due = rec.DueAt
		}
		if d, ok := deferred[t]; ok && d.After(due) {
			due = d
		}
		urgent := ok && (rec.Result == checkRepairing || rec.Result == checkFailed) && !due.After(now)
		switch {
		case !found, urgent && !bestUrgent:
		case urgent == bestUrgent && due.Before(bestDue):
		default:
			continue
		}
		best, bestDue, bestUrgent, found = t, due, urgent, true
	}
	return best, bestDue
}

// runRegularCheck compares the tables with the source, one at a time, each again
// Interval after its last comparison, until ctx ends.
func (s *Syncer) runRegularCheck(ctx context.Context, cs state.TableCheckStore, tables []engine.TableRef) {
	_, canRequeue := s.Source.(engine.KeyRequeuer)
	var recs map[engine.TableRef]state.TableCheck
	for {
		var err error
		if recs, err = s.loadTableChecks(ctx, cs); err == nil {
			break
		}
		s.log(ctx, fmt.Sprintf("read where the regular check of each table stands (tried again in %s)", skipCheckRetry), err)
		if !sleepCtx(ctx, skipCheckRetry) {
			return
		}
	}
	interval := s.CheckInterval
	if interval <= 0 {
		interval = 24 * time.Hour
	}
	lastDiff := map[engine.TableRef]int{}
	stuck := map[engine.TableRef]int{}
	// deferred holds back, in memory only, a table the one-time check is still handling.
	deferred := map[engine.TableRef]time.Time{}
	// matched collects the tables confirmed since the last "every table matches" event.
	matched := map[engine.TableRef]bool{}
	roundStart := time.Now()
	defer s.startRoundSummary(ctx)()
	for {
		t, due := nextDue(tables, recs, deferred, time.Now())
		if wait := time.Until(due); wait > 0 {
			s.setRound(phaseIdle, engine.TableRef{}, countChecks(tables, recs), due)
			if !sleepCtx(ctx, min(wait, regularCheckIdle)) {
				return
			}
			continue
		}
		// Never compete with a catch-up: differences found while the target is behind
		// are mostly changes still on their way, and the reads slow the catch-up.
		for !s.lagOK.Load() {
			s.setRound(phaseBehind, t, countChecks(tables, recs), time.Time{})
			if !sleepCtx(ctx, lagWaitPoll) {
				return
			}
		}
		if _, busy := s.oneTimeCheck.Load(t); busy {
			deferred[t] = time.Now().Add(skipCheckRetry)
			continue
		}
		delete(deferred, t)

		s.setRound(phaseWaiting, t, countChecks(tables, recs), time.Time{})
		s.checkMu.Lock()
		s.setRound(phaseComparing, t, countChecks(tables, recs), time.Time{})
		results, err := s.SkipCheck(ctx, []engine.TableRef{t})
		s.checkMu.Unlock()
		if ctx.Err() != nil {
			return
		}
		r := SkipCheckResult{Table: t, Failed: true, Detail: "no result"}
		switch {
		case err != nil:
			r.Detail = err.Error()
		case len(results) > 0:
			r = results[0]
		}
		now := time.Now()
		rec := recs[t]
		prev := rec.Result
		rec.Target, rec.Table, rec.CheckedAt = s.Target, t, now
		s.Tel.AddCheckRequeued(s.Name, s.Target, t, 0, r.Narrowed)

		switch {
		case r.Failed:
			rec.Result, rec.Detail = checkFailed, r.Detail
			rec.DueAt = now.Add(skipCheckRetry)
			if prev != checkFailed {
				s.recordEvent(ctx, state0(s, "WARN", t, observability.EventCheckFailed,
					fmt.Sprintf("regular check: comparing %s with the source failed (tried again every %s; this is not a difference): %s", t, skipCheckRetry, r.Detail)))
			}
		case r.Match:
			rec.Result, rec.Detail, rec.RowsDifferent = checkOK, "", 0
			rec.ConfirmedAt, rec.DueAt = now, now.Add(interval)
			delete(lastDiff, t)
			delete(stuck, t)
			matched[t] = true
			if prev == checkRepairing || prev == checkDiffers {
				s.recordEvent(ctx, state0(s, "INFO", t, observability.EventCheckOK,
					fmt.Sprintf("regular check: %s matches the source again", t)))
			}
		default:
			delete(matched, t)
			if lastDiff[t] > 0 && r.Differing >= lastDiff[t] {
				stuck[t]++
			} else {
				stuck[t] = 0
			}
			lastDiff[t] = r.Differing
			rec.RowsDifferent, rec.Detail = r.Differing, r.Detail
			if !canRequeue || len(r.Keys) == 0 || stuck[t] >= maxRepairRounds {
				why := "these rows could not be repaired here"
				if stuck[t] >= maxRepairRounds {
					why = fmt.Sprintf("sending these rows again did not fix them in %d rounds (check that the target accepts them: an error in the streaming logs says why)", maxRepairRounds)
				}
				rec.Result, rec.DueAt = checkDiffers, now.Add(interval)
				delete(lastDiff, t) // the next round tries the repair afresh
				delete(stuck, t)
				s.recordEvent(ctx, state0(s, "ERROR", t, observability.EventCheckDrift,
					fmt.Sprintf("regular check: %s does not match the source: %s. Changes still stream, but %s; compared again in %s, or copy it again with `replicare reseed`", t, r.Detail, why, interval)))
				break
			}
			if err := s.requeueKeys(ctx, t, r.Keys); err != nil {
				rec.Result, rec.DueAt = checkFailed, now.Add(skipCheckRetry)
				rec.Detail = fmt.Sprintf("queueing the rows that differ: %v", err)
				s.recordEvent(ctx, state0(s, "WARN", t, observability.EventCheckFailed,
					fmt.Sprintf("regular check: queueing the rows of %s that differ from the source (tried again in %s): %v", t, skipCheckRetry, err)))
				break
			}
			s.Tel.AddCheckRequeued(s.Name, s.Target, t, len(r.Keys), 0)
			more := ""
			if r.Partial {
				more = "; more differ than one round lists, and are found on the next"
			}
			rec.Result, rec.DueAt = checkRepairing, now.Add(s.repairWait())
			s.recordEvent(ctx, state0(s, "WARN", t, observability.EventCheckRepairing,
				fmt.Sprintf("regular check: %s differs from the source: %s. Queued those %d rows to be written again from the source%s; compared again in %s",
					t, r.Detail, len(r.Keys), more, s.repairWait())))
		}
		if err := cs.SaveTableCheck(ctx, s.Name, rec); err != nil && ctx.Err() == nil {
			s.log(ctx, fmt.Sprintf("record the regular check of %s (kept in memory until it can be saved)", t), err)
		}
		recs[t] = rec
		s.publishTableCheck(t, rec)

		if len(matched) == len(tables) {
			s.recordEvent(ctx, state0(s, "INFO", engine.TableRef{}, observability.EventCheckRoundDone,
				fmt.Sprintf("regular check: all %s match the source (compared over %s); each is compared again %s after its last comparison",
					tablesWord(len(tables)), time.Since(roundStart).Round(time.Second), interval)))
			matched = map[engine.TableRef]bool{}
			roundStart = time.Now()
		}
	}
}
