package activity

import (
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)

// slots builds n consecutive slots from start, each with changes(i) changes.
func slots(start time.Time, n int, changes func(i int) int64) []Bucket {
	out := make([]Bucket, n)
	for i := range out {
		out[i] = Bucket{Start: start.Add(time.Duration(i) * Slot), Changes: changes(i)}
	}
	return out
}

// TestBusySourceStopsIsFlagged is the production case: a source busy around the clock for
// a week (never more than 15 minutes without a change) whose writers stop at 09:00. At
// 12:24 it is flagged; at 09:20 it is not yet (under the 30-minute minimum).
func TestBusySourceStopsIsFlagged(t *testing.T) {
	stop := t0.Add(7*24*time.Hour + 9*time.Hour) // Monday 09:00
	n := int(stop.Sub(t0) / Slot)
	b := slots(t0, n, func(i int) int64 {
		if i%50 < 3 { // three empty slots now and then: a 15-minute lull
			return 0
		}
		return 120
	})
	// Still streaming after the stop: empty slots up to now.
	now := stop.Add(3*time.Hour + 24*time.Minute)
	b = append(b, slots(stop, int(now.Sub(stop)/Slot), func(int) int64 { return 0 })...)
	last := stop.Add(-10 * time.Second)

	base := Learn(b, last, now)
	if !base.Enough() {
		t.Fatalf("observed %s: want enough history", base.Observed)
	}
	if base.LongestQuiet != 15*time.Minute {
		t.Errorf("longest quiet = %s, want 15m (the current spell must not count)", base.LongestQuiet)
	}
	if base.PerHour < 1000 {
		t.Errorf("per hour = %.0f, want over 1000", base.PerHour)
	}
	v := Judge(base, last, now, 0)
	if !v.Judged || !v.Quiet {
		t.Fatalf("verdict %+v: want quiet", v)
	}
	if v.Threshold != 30*time.Minute {
		t.Errorf("threshold = %s, want 30m (the minimum; twice the longest spell is less)", v.Threshold)
	}
	if early := Judge(base, last, stop.Add(20*time.Minute), 0); early.Quiet {
		t.Errorf("20 minutes after the stop: %+v, want not quiet yet", early)
	}
}

// TestNightlyQuietIsUsual: a source quiet for 8 hours every night is not flagged 3 hours
// into a night, and is flagged once a spell runs past twice its usual nights.
func TestNightlyQuietIsUsual(t *testing.T) {
	now := t0.Add(7*24*time.Hour + 3*time.Hour) // 03:00, three hours into the night
	n := int(now.Sub(t0) / Slot)
	b := slots(t0, n, func(i int) int64 {
		hour := t0.Add(time.Duration(i) * Slot).Hour()
		if hour < 8 { // quiet from midnight to 08:00
			return 0
		}
		return 40
	})
	last := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).Add(-time.Minute)
	base := Learn(b, last, now)
	if base.LongestQuiet != 8*time.Hour {
		t.Fatalf("longest quiet = %s, want 8h", base.LongestQuiet)
	}
	if v := Judge(base, last, now, 0); v.Quiet {
		t.Errorf("3 hours into a usual night: %+v, want not quiet", v)
	}
	if v := Judge(base, last, last.Add(17*time.Hour), 0); !v.Quiet || v.Threshold != 16*time.Hour {
		t.Errorf("17 hours quiet: %+v, want quiet past a 16h threshold", v)
	}
}

// TestNotEnoughHistory: under a day of history nothing is judged, however long the quiet.
func TestNotEnoughHistory(t *testing.T) {
	b := slots(t0, int(12*time.Hour/Slot), func(i int) int64 { return int64(i % 2) })
	now := t0.Add(20 * time.Hour)
	last := t0.Add(time.Hour)
	if v := Judge(Learn(b, last, now), last, now, 0); v.Judged || v.Quiet {
		t.Errorf("12h of history: %+v, want not judged", v)
	}
}

// TestNeverCopied: a sync that never copied a change is never judged quiet.
func TestNeverCopied(t *testing.T) {
	b := slots(t0, int(3*24*time.Hour/Slot), func(int) int64 { return 0 })
	now := t0.Add(3 * 24 * time.Hour)
	if v := Judge(Learn(b, time.Time{}, now), time.Time{}, now, 0); v.Judged || v.Quiet {
		t.Errorf("never copied: %+v, want not judged", v)
	}
}

// TestGapBreaksASpell: slots missing because the sync was not running split a quiet
// spell; only what was seen counts.
func TestGapBreaksASpell(t *testing.T) {
	var b []Bucket
	b = append(b, slots(t0, 6, func(int) int64 { return 0 })...)                    // 30m quiet
	b = append(b, slots(t0.Add(2*time.Hour), 4, func(int) int64 { return 0 })...)   // 20m quiet after a gap
	b = append(b, slots(t0.Add(3*time.Hour), 300, func(int) int64 { return 5 })...) // busy
	now := t0.Add(3*time.Hour + 300*Slot)
	if got := Learn(b, now.Add(-time.Minute), now).LongestQuiet; got != 30*time.Minute {
		t.Errorf("longest quiet = %s, want 30m (the gap ends the spell)", got)
	}
}

// TestMinimumAndOldSlots: a configured minimum raises the threshold, and slots older than
// the window are ignored.
func TestMinimumAndOldSlots(t *testing.T) {
	now := t0.Add(10 * 24 * time.Hour)
	old := slots(t0, int(24*time.Hour/Slot), func(int) int64 { return 0 }) // a quiet day, too long ago
	recent := slots(now.Add(-2*24*time.Hour), int(2*24*time.Hour/Slot), func(int) int64 { return 9 })
	last := now.Add(-50 * time.Minute)
	base := Learn(append(old, recent...), last, now)
	if base.LongestQuiet != 0 {
		t.Errorf("longest quiet = %s, want 0 (the quiet day is outside the window)", base.LongestQuiet)
	}
	if v := Judge(base, last, now, time.Hour); v.Quiet || v.Threshold != time.Hour {
		t.Errorf("minimum 1h, quiet 50m: %+v, want not quiet, threshold 1h", v)
	}
	if v := Judge(base, last, now, 0); !v.Quiet {
		t.Errorf("default minimum, quiet 50m: %+v, want quiet", v)
	}
}
