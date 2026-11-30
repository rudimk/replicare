// Package activity decides whether a source has gone quiet for longer than usual
// (decision, 0.11.0, from production: a source's writers stopped for hours while every
// replicare signal read "caught up, nothing waiting").
//
// Each sync records, per target, how many changes it copied in each Slot-long slot while
// it was streaming (a slot with 0 changes means it was streaming and nothing arrived; no
// slot means it was not running). From the last Window of slots, Learn works out what is
// usual: about how many changes an hour, and the longest quiet spell before the current
// one. Judge then says whether the time since the last change copied is longer than both
// a minimum and twice that longest spell. A source that is quiet every night is not
// flagged at night; a source that has never gone five minutes without a change is
// flagged after the minimum.
package activity

import (
	"sort"
	"time"
)

const (
	// Slot is the length of one activity slot.
	Slot = 5 * time.Minute
	// Window is how far back "usual" looks.
	Window = 7 * 24 * time.Hour
	// MinHistory is how much streaming history Judge needs before it flags anything.
	MinHistory = 24 * time.Hour
	// DefaultMinimum is the shortest quiet spell flagged, whatever the history.
	DefaultMinimum = 30 * time.Minute
)

// SlotOf is the start of the slot holding t.
func SlotOf(t time.Time) time.Time { return t.UTC().Truncate(Slot) }

// Bucket is one slot's count of changes copied.
type Bucket struct {
	Start   time.Time
	Changes int64
}

// Baseline is what is usual for one sync target.
type Baseline struct {
	// Observed is how long the sync was streaming within the window (slots recorded).
	Observed time.Duration
	// PerHour is about how many changes it copies an hour while streaming.
	PerHour float64
	// LongestQuiet is the longest spell of recorded slots with no changes that ended
	// before the slot of the last change: the current quiet spell is never counted.
	LongestQuiet time.Duration
}

// Enough reports whether there is enough history to judge.
func (b Baseline) Enough() bool { return b.Observed >= MinHistory }

// Learn works out the baseline from the slots of the last Window before now. lastChange
// is when the last change was copied (zero: never); slots from its slot on belong to the
// current spell and do not count towards LongestQuiet.
func Learn(buckets []Bucket, lastChange, now time.Time) Baseline {
	from := now.Add(-Window)
	in := make([]Bucket, 0, len(buckets))
	for _, b := range buckets {
		if !b.Start.Before(from) && !b.Start.After(now) {
			in = append(in, Bucket{Start: b.Start.UTC(), Changes: b.Changes})
		}
	}
	sort.Slice(in, func(i, j int) bool { return in[i].Start.Before(in[j].Start) })
	// The same slot can appear twice only if a caller merged lists; add them up.
	merged := in[:0]
	for _, b := range in {
		if n := len(merged); n > 0 && merged[n-1].Start.Equal(b.Start) {
			merged[n-1].Changes += b.Changes
			continue
		}
		merged = append(merged, b)
	}
	in = merged

	var base Baseline
	var total int64
	for _, b := range in {
		total += b.Changes
	}
	base.Observed = time.Duration(len(in)) * Slot
	if base.Observed > 0 {
		base.PerHour = float64(total) / base.Observed.Hours()
	}

	if lastChange.IsZero() {
		return base // nothing was ever copied: no quiet spell has ended
	}
	current := SlotOf(lastChange)
	var run time.Duration
	var prev time.Time
	for _, b := range in {
		if !b.Start.Before(current) {
			break // the current spell starts here
		}
		if !prev.IsZero() && !b.Start.Equal(prev.Add(Slot)) {
			run = 0 // a gap: the sync was not running, so the spell is unknown
		}
		if b.Changes == 0 {
			run += Slot
			base.LongestQuiet = max(base.LongestQuiet, run)
		} else {
			run = 0
		}
		prev = b.Start
	}
	return base
}

// Verdict is Judge's answer.
type Verdict struct {
	// Judged is false when there is not enough history, or nothing was ever copied.
	Judged bool
	// Quiet: no change for longer than Threshold.
	Quiet bool
	// QuietFor is how long since the last change was copied.
	QuietFor time.Duration
	// Threshold is how long a quiet spell may last before it is flagged.
	Threshold time.Duration
}

// Judge says whether the source has been quiet for longer than usual. minimum is the
// shortest spell ever flagged (DefaultMinimum when 0 or less).
func Judge(base Baseline, lastChange, now time.Time, minimum time.Duration) Verdict {
	if minimum <= 0 {
		minimum = DefaultMinimum
	}
	v := Verdict{Threshold: max(minimum, 2*base.LongestQuiet)}
	if lastChange.IsZero() || !base.Enough() {
		return v
	}
	v.Judged = true
	v.QuietFor = max(0, now.Sub(lastChange))
	v.Quiet = v.QuietFor > v.Threshold
	return v
}
