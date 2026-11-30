// Package doctor is `replicare doctor`: one read-only command that answers "is replicare
// fine, and if data isn't arriving, why not?" (decision, 0.11.0, from production: telling
// "replicare is stuck" from "the source stopped changing" took an hour of hand-run
// queries). It collects facts from the state store, the source and each target (collect),
// then judges them (judge, pure and tested on its own) into a verdict and a list of
// findings, most serious first.
package doctor

import (
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/status"
	"github.com/rudimk/replicare/internal/state"
)

// Facts is everything collected about one sync.
type Facts struct {
	Sync   string `json:"sync"`
	Engine string `json:"engine,omitempty"`
	Paused bool   `json:"paused,omitempty"`
	// Now is when the facts were collected.
	Now time.Time `json:"collected_at"`

	// From the state store. Report is left out of the JSON (it lists every table; the
	// status command shows it).
	StoreError string            `json:"state_store_error,omitempty"`
	Report     *status.Report    `json:"-"`
	Lock       *state.LockHolder `json:"lock,omitempty"`
	LockError  string            `json:"lock_error,omitempty"`

	// From the source.
	SourceName  string          `json:"source"`
	SourceError string          `json:"source_error,omitempty"`
	Source      *engine.Checkup `json:"source_checkup,omitempty"`
	// WritesBefore / WritesAfter are two write samples Watch apart (nil: not taken).
	WritesBefore *engine.WriteSample `json:"writes_before,omitempty"`
	WritesAfter  *engine.WriteSample `json:"writes_after,omitempty"`
	Watch        time.Duration       `json:"watch_ns,omitempty"`
	WritesError  string              `json:"writes_error,omitempty"`
	// NoChecks: the engine has no database checks (doctor reads the state store only).
	NoChecks bool `json:"no_database_checks,omitempty"`

	// From each target.
	Targets []TargetFacts `json:"targets"`
}

// TargetFacts is what was collected about one target.
type TargetFacts struct {
	Name    string          `json:"name"`
	Error   string          `json:"error,omitempty"`
	Checkup *engine.Checkup `json:"checkup,omitempty"`
}

// Level is how serious a finding is.
type Level int

// Levels, least serious first.
const (
	OK Level = iota
	Info
	Warn
	Problem
)

func (l Level) String() string {
	switch l {
	case Problem:
		return "PROBLEM"
	case Warn:
		return "WARN"
	case Info:
		return "INFO"
	default:
		return "OK"
	}
}

// MarshalText writes the level as its name in JSON.
func (l Level) MarshalText() ([]byte, error) { return []byte(l.String()), nil }

// Finding is one line of the report: a level, the part it is about, and what it says.
type Finding struct {
	Level  Level    `json:"level"`
	Area   string   `json:"area"`
	Text   string   `json:"text"`
	Detail []string `json:"detail,omitempty"`
}

// Report is the judged result for one sync.
type Report struct {
	Sync     string    `json:"sync"`
	Verdict  Level     `json:"verdict"`
	Headline string    `json:"headline"`
	Findings []Finding `json:"findings"`
	// Facts are the raw facts the verdict came from (JSON output).
	Facts *Facts `json:"facts,omitempty"`
}
