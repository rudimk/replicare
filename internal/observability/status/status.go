// Package status is the M6 operator surface: a health/status HTTP API plus the
// Reporter that assembles a sync's live status (phase, lag, initial-copy
// progress, recent events) from the StateStore, and a Server that serves it
// alongside the Prometheus /metrics endpoint (CLAUDE.md §10). The CLI `status`
// command renders the same Report.
package status

import (
	"context"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/state"
)

// Reader is the slice of the StateStore the status surface needs (the aggregate
// reads from M6). state.StateStore satisfies it.
type Reader interface {
	ListCopyProgress(ctx context.Context, sync string) ([]state.CopyProgress, error)
	ListCursors(ctx context.Context, sync string) ([]state.Cursor, error)
	RecentEvents(ctx context.Context, sync string, limit int) ([]state.Event, error)
}

// Report is a sync's operator-facing status snapshot. LiveError is set (only in
// the CLI's live mode) when live signals could not be fully collected — e.g. the
// source or a target was unreachable — so the state-store view still renders and
// the degradation is explicit rather than silent.
type Report struct {
	Sync        string        `json:"sync"`
	Paused      bool          `json:"paused,omitempty"`
	Tables      []TableStatus `json:"tables"`
	Events      []EventView   `json:"recent_events"`
	GeneratedAt time.Time     `json:"generated_at"`
	LiveError   string        `json:"live_error,omitempty"`
	// Error is set when the sync's state could not be read from the state store; the
	// report then holds only what the live reads found.
	Error string `json:"error,omitempty"`
	// WriteRoutes is, per target, how it is written to, where the engine has more than one
	// way (Redis; read live from the target).
	WriteRoutes []RouteStatus `json:"write_routes,omitempty"`
	// Indexes is, per target, the plain indexes taken down for the initial copy and
	// how many are built again (empty when none were taken down).
	Indexes []IndexStatus `json:"deferred_indexes,omitempty"`
	// Triggers is, per target, the target's own triggers replicare has switched off so
	// they do not fire on its writes; they must be switched back on before the
	// application writes to that target (pause the sync, or `replicare triggers restore`).
	Triggers []TriggerStatus `json:"switched_off_triggers,omitempty"`
	// Checks is, per target, the tables waiting to be compared with the source (and
	// repaired if they differ) once the sync has caught up.
	Checks []CheckStatus `json:"pending_checks,omitempty"`
	// Match is, per target, where the regular check of every table against the source
	// stands (empty when it has not recorded anything).
	Match []MatchStatus `json:"data_match,omitempty"`
	// Activity is, per target, when the last change was copied and whether the source has
	// gone quiet for longer than usual (empty until a change has been copied).
	Activity []ActivityStatus `json:"activity,omitempty"`
}

// RouteStatus is how one target is written to.
type RouteStatus struct {
	Target string `json:"target"`
	engine.WriteRoute
}

// ActivityStatus is one target's source activity: when the last change was copied and to
// which table, and, once there is a day of history, what is usual and whether the source
// has been quiet for longer than that (internal/activity).
type ActivityStatus struct {
	Target          string    `json:"target"`
	LastChangeAt    time.Time `json:"last_change_at"`
	LastChangeTable string    `json:"last_change_table"`
	LastChangeRows  int64     `json:"last_change_rows"`
	// Judged: there is enough history to say what is usual (the fields below are set).
	Judged bool `json:"judged"`
	// UsualPerHour is about how many changes an hour the source sends; LongestQuiet the
	// longest spell without changes in the last 7 days, before the current one.
	UsualPerHour        float64 `json:"usual_changes_per_hour,omitempty"`
	LongestQuietSeconds float64 `json:"longest_quiet_seconds,omitempty"`
	// Quiet: no change for longer than ThresholdSeconds (the warning is on, unless the
	// sync turned it off: WarningOff).
	Quiet            bool    `json:"quiet"`
	ThresholdSeconds float64 `json:"threshold_seconds,omitempty"`
	WarningOff       bool    `json:"warning_off,omitempty"`
}

// MatchStatus sums up one target's regular check: how many tables were last found
// matching the source, when the least recently confirmed one was, and the tables that
// are not confirmed with where each stands.
type MatchStatus struct {
	Target string `json:"target"`
	// Recorded is how many tables the check has a result for; OK how many matched.
	Recorded int `json:"recorded"`
	OK       int `json:"ok"`
	// OldestConfirmed is when the least recently confirmed table last matched.
	OldestConfirmed time.Time `json:"oldest_confirmed,omitempty"`
	// NotOK lists the tables whose last result was not a match: "table: state (detail)".
	NotOK []string `json:"not_ok,omitempty"`
}

// IndexStatus counts one target's deferred indexes. Pending lists the ones not yet
// built again, in the order they will be built.
type IndexStatus struct {
	Target  string   `json:"target"`
	Total   int      `json:"total"`
	Built   int      `json:"built"`
	Pending []string `json:"pending,omitempty"`
}

// TriggerStatus counts one target's triggers switched off by replicare.
type TriggerStatus struct {
	Target   string   `json:"target"`
	Triggers []string `json:"triggers"`
}

// CheckStatus lists one target's tables waiting for an automatic check.
type CheckStatus struct {
	Target string   `json:"target"`
	Tables []string `json:"tables"`
	Reason string   `json:"reason"`
}

// TableStatus is one table's initial-copy state plus its per-target streaming
// state within the sync. SourceRows is a live signal (populated only by the CLI's
// live mode, nil in the state-store-only HTTP path).
type TableStatus struct {
	Table    string `json:"table"`
	CopyDone bool   `json:"copy_done"`
	// CopySkipped: marked copied without being copied (skip_initial_copy) and not yet
	// confirmed by the check against the source (pending, drifted, or the check is off).
	CopySkipped   bool           `json:"copy_skipped,omitempty"`
	CopyUpdatedAt *time.Time     `json:"copy_updated_at,omitempty"`
	SourceRows    *int64         `json:"source_rows,omitempty"`
	Targets       []TargetStatus `json:"targets"`
}

// TargetStatus is one (target, table) streaming cursor's status. CursorAgeSeconds
// (now - last cursor write) is the lag proxy surfaced to operators. TargetRows and
// Backlog are live signals populated only by the CLI's live mode (nil otherwise).
type TargetStatus struct {
	Target           string  `json:"target"`
	Phase            string  `json:"phase"`
	LastDelta        int64   `json:"last_delta"`
	NeedsReseed      bool    `json:"needs_reseed"`
	CursorAgeSeconds float64 `json:"cursor_age_seconds"`
	// LastAppliedAt/Rows are the last streaming pass that actually MOVED data to this
	// (target, table) and how many rows it applied — the "last successful sync / rows last
	// synced" signal, distinct from CursorAgeSeconds (which every healthy pass refreshes as
	// a liveness heartbeat). LastAppliedAt is nil until the first data-moving pass. These
	// come from the state store, so they are present even in --no-live mode.
	LastAppliedAt   *time.Time `json:"last_applied_at,omitempty"`
	LastAppliedRows int64      `json:"last_applied_rows"`
	TargetRows      *int64     `json:"target_rows,omitempty"`
	Backlog         *Backlog   `json:"delta_backlog,omitempty"`
}

// Backlog is a target's unconsumed-delta footprint for a table (CLAUDE.md §3.4):
// the headline "is the source healthy / how far behind is streaming?" signal. It is
// a live signal (populated only by the CLI's live mode). Engines with no durable
// source-side queue (Redis) report an empty backlog.
type Backlog struct {
	Rows             int64   `json:"rows"`
	Bytes            int64   `json:"bytes"`
	OldestAgeSeconds float64 `json:"oldest_age_seconds"`
}

// EventView is a recent operational event for the "last error" / audit view.
type EventView struct {
	Level     string    `json:"level"`
	Event     string    `json:"event"`
	Target    string    `json:"target,omitempty"`
	Table     string    `json:"table,omitempty"`
	Message   string    `json:"message,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// Reporter builds Reports from a Reader. now is injectable for deterministic
// tests; it defaults to time.Now.
type Reporter struct {
	reader     Reader
	now        func() time.Time
	eventLimit int
	// QuietWarning says whether a sync warns about a quiet source and the shortest quiet
	// spell it warns about. Nil: on, with activity.DefaultMinimum.
	QuietWarning func(sync string) (on bool, minimum time.Duration)
}

// NewReporter constructs a Reporter over the given Reader.
func NewReporter(reader Reader) *Reporter {
	return &Reporter{reader: reader, now: time.Now, eventLimit: 20}
}

// Report assembles the status for one sync.
func (r *Reporter) Report(ctx context.Context, sync string) (Report, error) {
	progs, err := r.reader.ListCopyProgress(ctx, sync)
	if err != nil {
		return Report{}, err
	}
	cursors, err := r.reader.ListCursors(ctx, sync)
	if err != nil {
		return Report{}, err
	}
	events, err := r.reader.RecentEvents(ctx, sync, r.eventLimit)
	if err != nil {
		return Report{}, err
	}

	now := r.now()

	// Index tables by name, seeding from copy progress then folding in cursors so
	// a table with a cursor but no progress row (or vice versa) still appears.
	type entry struct {
		st  TableStatus
		idx int
	}
	order := []string{}
	byTable := map[string]*entry{}
	ensure := func(name string) *entry {
		if e, ok := byTable[name]; ok {
			return e
		}
		e := &entry{st: TableStatus{Table: name}, idx: len(order)}
		byTable[name] = e
		order = append(order, name)
		return e
	}

	for _, p := range progs {
		e := ensure(p.Table.String())
		e.st.CopyDone = p.Done
		e.st.CopySkipped = e.st.CopySkipped || (p.Done && p.Skipped)
		if !p.UpdatedAt.IsZero() {
			ts := p.UpdatedAt
			e.st.CopyUpdatedAt = &ts
		}
	}
	for _, c := range cursors {
		e := ensure(c.Table.String())
		age := 0.0
		if !c.UpdatedAt.IsZero() {
			age = now.Sub(c.UpdatedAt).Seconds()
		}
		ts := TargetStatus{
			Target:           string(c.Target),
			Phase:            string(c.Phase),
			LastDelta:        int64(c.LastDelta),
			NeedsReseed:      c.NeedsReseed,
			CursorAgeSeconds: age,
			LastAppliedRows:  c.LastAppliedRows,
		}
		if !c.LastAppliedAt.IsZero() {
			la := c.LastAppliedAt
			ts.LastAppliedAt = &la
		}
		e.st.Targets = append(e.st.Targets, ts)
	}

	tables := make([]TableStatus, 0, len(order))
	for _, name := range order {
		tables = append(tables, byTable[name].st)
	}

	views := make([]EventView, 0, len(events))
	for _, ev := range events {
		views = append(views, EventView{
			Level: ev.Level, Event: ev.Event, Target: ev.Target,
			Table: tableName(ev.Table), Message: ev.Message, CreatedAt: ev.CreatedAt,
		})
	}

	rep := Report{Sync: sync, Tables: tables, Events: views, GeneratedAt: now}
	if is, ok := r.reader.(state.IndexStore); ok {
		saved, err := is.ListIndexes(ctx, sync)
		if err != nil {
			return Report{}, err
		}
		rep.Indexes = indexStatuses(saved)
	}
	if ts, ok := r.reader.(state.TriggerStore); ok {
		saved, err := ts.ListTriggers(ctx, sync)
		if err != nil {
			return Report{}, err
		}
		at := map[string]int{}
		for _, st := range saved {
			tgt := string(st.Target)
			i, ok := at[tgt]
			if !ok {
				i = len(rep.Triggers)
				at[tgt] = i
				rep.Triggers = append(rep.Triggers, TriggerStatus{Target: tgt})
			}
			rep.Triggers[i].Triggers = append(rep.Triggers[i].Triggers, st.Trigger.Table.String()+": "+st.Trigger.Name)
		}
	}
	if ts, ok := r.reader.(state.TableCheckStore); ok {
		recs, err := ts.ListTableChecks(ctx, sync)
		if err != nil {
			return Report{}, err
		}
		rep.Match = matchStatuses(recs)
	}
	act, err := r.activity(ctx, sync, cursors, now)
	if err != nil {
		return Report{}, err
	}
	rep.Activity = act
	if cs, ok := r.reader.(state.CheckStore); ok {
		checks, err := cs.ListChecks(ctx, sync)
		if err != nil {
			return Report{}, err
		}
		at := map[string]int{}
		for _, c := range checks {
			tgt := string(c.Target)
			i, ok := at[tgt]
			if !ok {
				i = len(rep.Checks)
				at[tgt] = i
				rep.Checks = append(rep.Checks, CheckStatus{Target: tgt, Reason: c.Reason})
			}
			rep.Checks[i].Tables = append(rep.Checks[i].Tables, c.Table.String())
		}
	}
	return rep, nil
}

// matchStatuses sums up the regular check's records per target, in the store's order.
func matchStatuses(recs []state.TableCheck) []MatchStatus {
	var out []MatchStatus
	at := map[string]int{}
	for _, c := range recs {
		tgt := string(c.Target)
		i, ok := at[tgt]
		if !ok {
			i = len(out)
			at[tgt] = i
			out = append(out, MatchStatus{Target: tgt})
		}
		m := &out[i]
		m.Recorded++
		if c.Result == "ok" {
			m.OK++
		} else {
			line := c.Table.String() + ": " + c.Result
			if c.Detail != "" {
				line += " (" + c.Detail + ")"
			}
			m.NotOK = append(m.NotOK, line)
		}
		if !c.ConfirmedAt.IsZero() && (m.OldestConfirmed.IsZero() || c.ConfirmedAt.Before(m.OldestConfirmed)) {
			m.OldestConfirmed = c.ConfirmedAt
		}
	}
	return out
}

// indexStatuses counts saved indexes per target, in the store's order.
func indexStatuses(saved []state.SavedIndex) []IndexStatus {
	var out []IndexStatus
	at := map[string]int{}
	for _, si := range saved {
		tgt := string(si.Target)
		i, ok := at[tgt]
		if !ok {
			i = len(out)
			at[tgt] = i
			out = append(out, IndexStatus{Target: tgt})
		}
		out[i].Total++
		if si.Built {
			out[i].Built++
		} else {
			out[i].Pending = append(out[i].Pending, si.Index.Table.String()+"."+si.Index.Name)
		}
	}
	return out
}

// tableName renders a TableRef for display, empty when unset (sync-level events).
func tableName(t engine.TableRef) string {
	if t.Schema == "" && t.Name == "" {
		return ""
	}
	return t.String()
}
