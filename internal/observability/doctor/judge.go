package doctor

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/status"
)

// Thresholds the judgement uses.
const (
	// behindAfter: a queued change older than this means the target is behind.
	behindAfter = 5 * time.Minute
	// stalePass: no healthy pass for this long means passes are not finishing.
	stalePass = 3 * time.Minute
	// longSession: a session running this long is listed.
	longSession = 10 * time.Minute
	// bigSlot: an unread replication slot holding this much write log is a warning.
	bigSlot = 1 << 30
	// recentEvents: warnings and errors this recent are listed.
	recentEvents = time.Hour
)

// Judge turns the facts about one sync into a verdict, a headline and findings, most
// serious first.
func Judge(f *Facts) Report {
	j := &judgement{f: f}
	j.stateStore()
	j.daemon()
	j.source()
	j.targets()
	j.activity()
	j.writes()
	j.extras()
	sort.SliceStable(j.out, func(a, b int) bool { return j.out[a].Level > j.out[b].Level })
	rep := Report{Sync: f.Sync, Findings: j.out}
	for _, x := range j.out {
		rep.Verdict = max(rep.Verdict, x.Level)
	}
	rep.Headline = j.headline()
	return rep
}

type judgement struct {
	f   *Facts
	out []Finding
	// What the headline is built from.
	noDaemon, sourceDown, captureBroken, copying, stale bool
	targetDown                                          []string
	behindBy                                            time.Duration
	captured, selected, serverTxn                       int64 // write deltas; -1 unknown
	quiet                                               *status.ActivityStatus
	lastChange                                          *status.ActivityStatus
}

func (j *judgement) add(l Level, area, text string, detail ...string) {
	j.out = append(j.out, Finding{Level: l, Area: area, Text: text, Detail: detail})
}

func (j *judgement) stateStore() {
	if j.f.StoreError != "" {
		j.add(Problem, "state store", "cannot read the state store: "+j.f.StoreError)
	}
}

func (j *judgement) daemon() {
	f := j.f
	switch {
	case f.Paused:
		j.add(Info, "daemon", "this sync is paused (enabled: false): no daemon runs it, and changes queue on the source until it is resumed")
	case f.LockError != "":
		j.add(Warn, "daemon", "could not tell whether a daemon runs this sync: "+f.LockError)
	case f.Lock == nil:
	case !f.Lock.Held:
		j.noDaemon = true
		j.add(Problem, "daemon", "no replicare daemon is running this sync, so nothing is being copied. Is replicare running, "+
			"and did this sync start? Its logs say why not (sync.start_failed)")
	default:
		since := ""
		if !f.Lock.Since.IsZero() {
			since = ", connected " + ago(f.Now.Sub(f.Lock.Since)) + " ago"
		}
		j.add(OK, "daemon", fmt.Sprintf("a daemon is running this sync (%s from %s%s)", f.Lock.App, f.Lock.Client, since))
	}
	if f.Report == nil {
		return
	}
	phase, lastPass := phaseOf(f.Report)
	switch {
	case phase == "":
		j.add(Info, "daemon", "the state store has no progress for this sync yet")
	case phase == "initial-copy":
		j.copying = true
		j.add(Info, "daemon", "the initial copy is still running (status and the dashboard show how far it has got)")
	case lastPass > stalePass && !f.Paused && !j.noDaemon:
		j.stale = true
		j.add(Warn, "daemon", fmt.Sprintf("streaming, but the last pass finished %s ago: passes are not finishing "+
			"(see stream.progress and stream.pass_error in the logs)", ago(lastPass)))
	default:
		j.add(OK, "daemon", fmt.Sprintf("streaming; last pass finished %s ago", ago(lastPass)))
	}
}

// phaseOf is a sync's phase and the time since its most recent healthy pass.
func phaseOf(r *status.Report) (string, time.Duration) {
	phase := ""
	seen := -1.0
	for _, t := range r.Tables {
		for _, tg := range t.Targets {
			switch tg.Phase {
			case "initial_copy":
				phase = "initial-copy"
			case "streaming":
				if phase == "" {
					phase = "streaming"
				}
			}
			if seen < 0 || tg.CursorAgeSeconds < seen {
				seen = tg.CursorAgeSeconds
			}
		}
	}
	return phase, time.Duration(max(seen, 0) * float64(time.Second))
}

func (j *judgement) source() {
	f := j.f
	area := "source " + f.SourceName
	switch {
	case f.SourceError != "":
		j.sourceDown = true
		j.add(Problem, area, "cannot reach the source: "+f.SourceError)
		return
	case f.NoChecks:
		j.add(Info, area, fmt.Sprintf("no database checks for %s yet; the rest comes from the state store", f.Engine))
		return
	case f.Source == nil:
		return
	}
	c := f.Source
	notInstalled := false
	for _, n := range c.Notes {
		if strings.Contains(n, "capture is not installed") {
			notInstalled = true
		}
	}
	switch {
	case notInstalled:
		j.captureBroken = true
		j.add(Problem, area, "capture is not installed on the source, so no change is recorded (it is installed when the sync starts, or by `replicare capture install`)")
	case len(c.CaptureProblems) > 0:
		j.captureBroken = true
		j.add(Problem, area, fmt.Sprintf("changes to %s are not being captured; restarting the sync puts capture back", tablesWord(len(c.CaptureProblems))),
			c.CaptureProblems...)
	default:
		which := "all " + tablesWord(c.Captured)
		if c.Captured == 1 {
			which = "the 1 table"
		}
		j.add(OK, area, fmt.Sprintf("capture is in place and switched on for %s the sync reads", which))
	}
	for _, s := range c.Settings {
		if strings.Contains(strings.ToLower(s), "session_replication_role") {
			j.add(Warn, area, s+": writes made in those sessions skip triggers, so capture misses them")
		} else {
			j.add(Info, area, s+": those sessions cannot write")
		}
	}
	j.server(area, c)
}

// server lists what is shared by source and targets: sessions, connections, slots.
func (j *judgement) server(area string, c *engine.Checkup) {
	for _, s := range c.Sessions {
		who := fmt.Sprintf("pid %d", s.PID)
		if s.App != "" {
			who += " (" + s.App + ")"
		}
		query := strings.Join(strings.Fields(s.Query), " ")
		switch {
		case strings.HasPrefix(s.Wait, "Lock"):
			by := ""
			if len(s.BlockedBy) > 0 {
				by = fmt.Sprintf(" held by pid %s", joinInts(s.BlockedBy))
			}
			j.add(Warn, area, fmt.Sprintf("%s has waited %s for a lock%s", who, ago(s.Running), by), query)
		case s.Running >= longSession:
			j.add(Info, area, fmt.Sprintf("%s has been %s for %s", who, s.State, ago(s.Running)), query)
		}
	}
	use := c.Connections
	if use.Max > 0 && use.Total >= 0 {
		level := Info
		if use.Total*10 >= use.Max*8 {
			level = Warn
		}
		mine := 0
		for _, n := range use.Replicare {
			mine += n
		}
		j.add(level, area, fmt.Sprintf("the server has %d of %d connections in use; %d of this database's are replicare's%s",
			use.Total, use.Max, mine, namesNote(use.Replicare)))
	}
	for _, s := range c.Slots {
		if !s.Active && s.HeldBytes >= bigSlot {
			j.add(Warn, area, fmt.Sprintf("replication slot %s is not being read and keeps %s of write log, which grows until "+
				"the disk is full (replicare uses no slots; drop it if nothing needs it)", s.Name, sizeText(s.HeldBytes)))
		}
	}
	for _, n := range c.Notes {
		if !strings.Contains(n, "capture is not installed") {
			j.add(Info, area, "could not read "+n)
		}
	}
}

func (j *judgement) targets() {
	f := j.f
	for _, t := range f.Targets {
		area := "target " + t.Name
		if t.Error != "" {
			j.targetDown = append(j.targetDown, t.Name)
			j.add(Problem, area, "cannot reach the target: "+t.Error)
		} else if t.Checkup != nil {
			j.server(area, t.Checkup)
		}
		if f.Source == nil || f.Source.Queues == nil {
			continue
		}
		q, ok := f.Source.Queues[engine.TargetID(t.Name)]
		if !ok {
			continue
		}
		about := ""
		if q.Estimated {
			about = "about "
		}
		switch {
		case q.Rows == 0 && q.Tables == 0:
			j.add(OK, area, "nothing is waiting to be copied")
		case q.Oldest > behindAfter:
			j.behindBy = max(j.behindBy, q.Oldest)
			j.add(Warn, area, fmt.Sprintf("%s%d changes on %s are waiting to be copied; the oldest has waited %s, "+
				"so the target is behind (lag and backlog on the dashboard show whether it is catching up)",
				about, q.Rows, tablesWord(q.Tables), ago(q.Oldest)))
		default:
			j.add(OK, area, fmt.Sprintf("%s%d changes on %s are on their way (the oldest waited %s)", about, q.Rows, tablesWord(q.Tables), ago(q.Oldest)))
		}
	}
}

func (j *judgement) activity() {
	f := j.f
	if f.Report == nil {
		return
	}
	for i := range f.Report.Activity {
		a := &f.Report.Activity[i]
		area := "target " + a.Target
		when := fmt.Sprintf("the last change was copied %s ago (%s UTC, %s)", ago(f.Now.Sub(a.LastChangeAt)),
			a.LastChangeAt.UTC().Format("2006-01-02 15:04:05"), a.LastChangeTable)
		if j.lastChange == nil || a.LastChangeAt.After(j.lastChange.LastChangeAt) {
			j.lastChange = a
		}
		switch {
		case a.Quiet:
			j.quiet = a
			j.add(Warn, area, fmt.Sprintf("%s: longer than usual (in the last 7 days the longest spell without changes was %s)",
				when, ago(time.Duration(a.LongestQuietSeconds*float64(time.Second)))))
		case !a.Judged:
			j.add(Info, area, when+" (under a day of history, so what is usual is not known yet)")
		default:
			j.add(OK, area, fmt.Sprintf("%s; it usually sends about %d an hour", when, int64(a.UsualPerHour+0.5)))
		}
	}
}

func (j *judgement) writes() {
	f := j.f
	j.captured, j.selected, j.serverTxn = -1, -1, -1
	area := "source " + f.SourceName
	if f.WritesError != "" {
		j.add(Info, area, "could not watch the source's writes: "+f.WritesError)
		return
	}
	b, a := f.WritesBefore, f.WritesAfter
	if b == nil || a == nil {
		return
	}
	diff := func(x, y int64) int64 {
		if x < 0 || y < 0 {
			return -1
		}
		return max(0, y-x)
	}
	j.captured, j.selected, j.serverTxn = diff(b.Captured, a.Captured), diff(b.SelectedRows, a.SelectedRows), diff(b.ServerTxn, a.ServerTxn)
	in := ago(f.Watch)
	switch {
	case j.captured > 0:
		j.add(OK, area, fmt.Sprintf("the source is changing: %d changes captured in %s (%d rows written to the tables the sync reads)", j.captured, in, max(j.selected, 0)))
	case j.captured == 0 && j.selected > 0:
		j.add(Warn, area, fmt.Sprintf("%d rows were written to the tables the sync reads in %s, but no change was captured. "+
			"The write statistics can lag behind the writes (a session reports them every few seconds, or on old Postgres "+
			"only when it next runs a statement), so run doctor again; if it says this again, writes are skipping capture "+
			"(sessions in replica mode, see above)", j.selected, in))
	case j.captured == 0 && j.selected == 0:
		other := ""
		switch {
		case j.serverTxn == 0:
			other = ", and nothing at all was written on the source's server"
		case j.serverTxn > 0:
			other = fmt.Sprintf(" (the server wrote elsewhere: %d write transactions)", j.serverTxn)
		}
		j.add(Info, area, fmt.Sprintf("nothing was written to the tables the sync reads in %s%s", in, other))
	}
}

// extras covers what the state store reports beyond the above.
func (j *judgement) extras() {
	f := j.f
	if f.Report == nil {
		return
	}
	r := f.Report
	reseed := 0
	for _, t := range r.Tables {
		for _, tg := range t.Targets {
			if tg.NeedsReseed {
				reseed++
			}
		}
	}
	if reseed > 0 {
		j.add(Warn, "state store", fmt.Sprintf("%s need a fresh copy (their target fell past the retention limit); it runs while the target is reachable", tablesWord(reseed)))
	}
	for _, ix := range r.Indexes {
		if ix.Built < ix.Total {
			j.add(Info, "target "+ix.Target, fmt.Sprintf("%d of %d indexes taken down for the initial copy are still being built again", ix.Total-ix.Built, ix.Total))
		}
	}
	for _, tr := range r.Triggers {
		j.add(Info, "target "+tr.Target, fmt.Sprintf("%d of the target's own triggers are switched off while replicare writes; "+
			"switch them back on before the application writes there (`replicare triggers restore`)", len(tr.Triggers)))
	}
	for _, m := range r.Match {
		if len(m.NotOK) > 0 {
			j.add(Info, "target "+m.Target, fmt.Sprintf("the data check has not confirmed %s yet", tablesWord(len(m.NotOK))), m.NotOK...)
		}
	}
	var recent []string
	for _, e := range r.Events {
		if (e.Level == "WARN" || e.Level == "ERROR") && f.Now.Sub(e.CreatedAt) <= recentEvents {
			recent = append(recent, fmt.Sprintf("%s %s %s: %s", e.CreatedAt.UTC().Format("15:04:05"), e.Level, e.Event, e.Message))
		}
	}
	if len(recent) > 0 {
		j.add(Warn, "state store", fmt.Sprintf("%d warnings or errors in the last hour (newest first)", len(recent)), recent...)
	}
}

// headline is the one-sentence verdict.
func (j *judgement) headline() string {
	f := j.f
	last := ""
	if j.lastChange != nil {
		last = fmt.Sprintf(" The last change was copied %s ago.", ago(f.Now.Sub(j.lastChange.LastChangeAt)))
	}
	switch {
	case f.StoreError != "":
		return "PROBLEM: the state store cannot be read, so this sync's state is unknown."
	case f.Paused:
		return "This sync is paused."
	case j.sourceDown:
		return "PROBLEM: the source cannot be reached."
	case j.noDaemon:
		return "PROBLEM: no replicare daemon is running this sync."
	case j.captureBroken:
		return "PROBLEM: some changes on the source are not being captured."
	case len(j.targetDown) > 0:
		return "PROBLEM: the target cannot be reached (" + strings.Join(j.targetDown, ", ") + ")."
	case j.behindBy > 0:
		return fmt.Sprintf("WARN: replicare is behind: changes have waited up to %s to be copied.", ago(j.behindBy))
	case j.stale:
		return "WARN: streaming passes are not finishing."
	case j.copying:
		return "replicare is running the initial copy."
	case j.captured > 0:
		return "OK: replicare is keeping up, and the source is changing."
	case j.captured == 0 && j.selected > 0:
		return "WARN: rows were written on the source but no change was captured; run doctor again to confirm."
	case j.quiet != nil:
		return fmt.Sprintf("WARN: replicare is caught up and fine, but the source has stopped changing: no change for %s, "+
			"longer than usual. Check what writes to the source.", ago(f.Now.Sub(j.quiet.LastChangeAt)))
	case j.captured == 0:
		return "OK: replicare is caught up; nothing was written to the source while doctor watched." + last
	default:
		return "OK: nothing wrong found." + last
	}
}

// ago renders a duration the way people say it: 45s, 12m, 3h 25m, 2d 4h.
func ago(d time.Duration) string {
	switch {
	case d < time.Minute:
		return d.Round(time.Second).String()
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	case d < 48*time.Hour:
		h, m := int(d/time.Hour), int(d%time.Hour/time.Minute)
		if m == 0 {
			return fmt.Sprintf("%dh", h)
		}
		return fmt.Sprintf("%dh %dm", h, m)
	default:
		days, h := int(d/(24*time.Hour)), int(d%(24*time.Hour)/time.Hour)
		if h == 0 {
			return fmt.Sprintf("%dd", days)
		}
		return fmt.Sprintf("%dd %dh", days, h)
	}
}

func tablesWord(n int) string {
	if n == 1 {
		return "1 table"
	}
	return fmt.Sprintf("%d tables", n)
}

func sizeText(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func joinInts(xs []int) string {
	s := make([]string, len(xs))
	for i, x := range xs {
		s[i] = fmt.Sprint(x)
	}
	return strings.Join(s, ", ")
}

// namesNote lists replicare's sessions by name: " (replicare/stream/a/b: 1, …)".
func namesNote(m map[string]int) string {
	if len(m) == 0 {
		return ""
	}
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = fmt.Sprintf("%s: %d", n, m[n])
	}
	return " (" + strings.Join(parts, ", ") + ")"
}
