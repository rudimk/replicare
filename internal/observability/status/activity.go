package status

import (
	"context"
	"sort"
	"time"

	"github.com/rudimk/replicare/internal/activity"
	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/state"
)

// activity works out, per target, when the last change was copied (the newest
// last-applied stamp of its tables) and, where the store keeps the activity record,
// what is usual and whether the source is quiet for longer than that. The quiet state
// here does not know whether changes are waiting (that needs the source); the daemon's
// own warning also requires the target to be caught up.
func (r *Reporter) activity(ctx context.Context, sync string, cursors []state.Cursor, now time.Time) ([]ActivityStatus, error) {
	byTarget := map[engine.TargetID]*ActivityStatus{}
	var order []engine.TargetID
	for _, c := range cursors {
		if c.LastAppliedAt.IsZero() {
			continue
		}
		a, ok := byTarget[c.Target]
		if !ok {
			a = &ActivityStatus{Target: string(c.Target)}
			byTarget[c.Target] = a
			order = append(order, c.Target)
		}
		if c.LastAppliedAt.After(a.LastChangeAt) {
			a.LastChangeAt, a.LastChangeTable, a.LastChangeRows = c.LastAppliedAt, c.Table.String(), c.LastAppliedRows
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })

	on, minimum := true, time.Duration(0)
	if r.QuietWarning != nil {
		on, minimum = r.QuietWarning(sync)
	}
	store, hasHistory := r.reader.(state.ActivityStore)
	out := make([]ActivityStatus, 0, len(order))
	for _, tgt := range order {
		a := byTarget[tgt]
		a.WarningOff = !on
		if hasHistory {
			rows, err := store.ListActivity(ctx, sync, tgt, now.Add(-activity.Window))
			if err != nil {
				return nil, err
			}
			buckets := make([]activity.Bucket, len(rows))
			for i, b := range rows {
				buckets[i] = activity.Bucket{Start: b.Start, Changes: b.Changes}
			}
			base := activity.Learn(buckets, a.LastChangeAt, now)
			v := activity.Judge(base, a.LastChangeAt, now, minimum)
			if v.Judged {
				a.Judged = true
				a.UsualPerHour = base.PerHour
				a.LongestQuietSeconds = base.LongestQuiet.Seconds()
				a.ThresholdSeconds = v.Threshold.Seconds()
				a.Quiet = on && v.Quiet
			}
		}
		out = append(out, *a)
	}
	return out, nil
}
