// Package cutover is `replicare cutover check`: one read-only command that says whether
// a sync's target is ready to take over from its source, and what is left to do
// (decision, 0.12.0, from production: the cutover page lists ten things to check before
// the day and eight steps on it, each read from a different place: status, verify, the
// logs, the dashboard, the config). It collects facts (collect), judges them with a pure
// function (judge, tested on its own) into a list of items per target, and renders them.
//
// Each item is one of:
//   - OK: nothing to do;
//   - WAIT: the target is not ready yet; the item says what to wait for, or what to fix;
//   - TODO: a step of the cutover itself that is still to do, with the exact command;
//   - NOTE: worth knowing, does not stop the cutover.
//
// A target is ready when nothing is WAIT. The command exits 0 when every target checked
// is ready and 1 otherwise.
package cutover

import (
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/doctor"
)

// Facts is everything collected about one sync.
type Facts struct {
	Sync string `json:"sync"`
	// ConfigPath goes into the commands the check suggests.
	ConfigPath string `json:"-"`
	// Doctor holds the state store's view (status report, daemon lock), the source's
	// capture and change queues, and the write samples.
	Doctor *doctor.Facts `json:"doctor"`
	// Targets are the targets checked (all of the sync's, or the one named).
	Targets []string `json:"targets"`

	// Tables are the tables the selection matches now that have a key (replicated);
	// Keyless those without (never on the target). TablesError says why they could not
	// be read.
	Tables      []string `json:"tables,omitempty"`
	Keyless     []string `json:"keyless,omitempty"`
	TablesError string   `json:"tables_error,omitempty"`

	// RegularCheck says, per target, whether the regular check runs there.
	RegularCheck map[string]bool `json:"regular_check"`
	// SyncSequences: the sync keeps the target's counters up by itself.
	SyncSequences bool `json:"sync_sequences"`
	// Sequences is, per target, where the counters stand (nil: not read, because
	// SyncSequences is on or the engine has no counters).
	Sequences map[string]*Sequences `json:"sequences,omitempty"`
	// Back is, per target, the sync that runs the other way (nil: none in the config).
	Back map[string]*Back `json:"way_back,omitempty"`
}

// Sequences is where a target's counters stand against the data.
type Sequences struct {
	// Checked counters; Behind lists those whose next value is at or below the column's
	// largest value ("table.column: next 1, largest 100"); Unknown those that could not
	// be read.
	Checked int      `json:"checked"`
	Behind  []string `json:"behind,omitempty"`
	Unknown []string `json:"unknown,omitempty"`
	Error   string   `json:"error,omitempty"`
}

// Back is the sync from a target back to this sync's source: the way back after the
// cutover.
type Back struct {
	Sync     string `json:"sync"`
	Enabled  bool   `json:"enabled"`
	SkipCopy bool   `json:"skip_initial_copy"`
	// Capture is how far its capture is installed on the target (nil: not known).
	Capture      *engine.CapturePlan `json:"capture,omitempty"`
	CaptureError string              `json:"capture_error,omitempty"`
}

// State is how an item stands.
type State int

// States, from nothing to do to not ready.
const (
	OK State = iota
	Note
	Todo
	Wait
)

func (s State) String() string {
	switch s {
	case Wait:
		return "WAIT"
	case Todo:
		return "TODO"
	case Note:
		return "NOTE"
	default:
		return "OK"
	}
}

// MarshalText writes the state as its name in JSON.
func (s State) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Item is one line of the checklist.
type Item struct {
	State State  `json:"state"`
	Text  string `json:"text"`
	// Detail lists what the item is about (tables, triggers, indexes).
	Detail []string `json:"detail,omitempty"`
	// Do are the commands that do it.
	Do []string `json:"do,omitempty"`
}

// TargetReport is the checklist for one target.
type TargetReport struct {
	Target string `json:"target"`
	Ready  bool   `json:"ready"`
	Items  []Item `json:"items"`
}

// Report is the judged result for one sync.
type Report struct {
	Sync string `json:"sync"`
	// Items are about the sync as a whole (the daemon, the source); Targets per target.
	Items   []Item         `json:"items"`
	Targets []TargetReport `json:"targets"`
	// Ready: nothing to wait for, on the sync or any target checked.
	Ready bool `json:"ready"`
	// ByHand are the steps the check cannot see.
	ByHand      []string  `json:"by_hand"`
	CollectedAt time.Time `json:"collected_at"`
	Facts       *Facts    `json:"facts,omitempty"`
}
