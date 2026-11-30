package cutover

import (
	"fmt"
	"strings"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability/status"
)

// Judge turns the facts into the checklist. It is pure: everything it needs is in f.
func Judge(f *Facts) Report {
	r := Report{Sync: f.Sync, CollectedAt: f.Doctor.Now}
	j := judge{f: f, cfg: f.ConfigPath}
	if j.cfg == "" {
		j.cfg = "<config>"
	}
	r.Items = j.syncItems()
	for _, t := range f.Targets {
		tr := TargetReport{Target: t, Items: j.targetItems(t)}
		tr.Ready = !hasWait(r.Items) && !hasWait(tr.Items)
		r.Targets = append(r.Targets, tr)
	}
	r.Ready = len(r.Targets) > 0 && !hasWait(r.Items)
	for _, t := range r.Targets {
		r.Ready = r.Ready && t.Ready
	}
	r.ByHand = []string{
		"every writer (applications, workers, scheduled jobs, admin tools) stops writing to the source, and is pointed at the target afterwards",
		"materialised views are refreshed on the target once the last changes have arrived",
		"everything that isn't table data (schema objects, views, functions, roles, grants) is on the target",
	}
	return r
}

type judge struct {
	f   *Facts
	cfg string
}

func hasWait(items []Item) bool {
	for _, it := range items {
		if it.State == Wait {
			return true
		}
	}
	return false
}

func (j *judge) cmd(format string, a ...any) string {
	return "replicare " + fmt.Sprintf(format, a...)
}

// syncItems are about the sync as a whole: the state store, the daemon, the source.
func (j *judge) syncItems() []Item {
	f, d := j.f, j.f.Doctor
	var out []Item
	add := func(s State, text string, detail ...string) *Item {
		out = append(out, Item{State: s, Text: text, Detail: detail})
		return &out[len(out)-1]
	}
	if d.Report == nil && d.StoreError != "" {
		add(Wait, "cannot read the state store: "+d.StoreError)
	}
	switch {
	case d.Paused:
		add(Note, "the sync is paused (enabled: false): nothing is carried to the target now. "+
			"After step 3 of the cutover that is expected; before it, the checks below show the target as it was left")
	case d.LockError != "":
		add(Note, "could not tell whether a daemon runs this sync: "+d.LockError)
	case d.Lock != nil && !d.Lock.Held:
		add(Wait, "no replicare daemon is running this sync, so nothing is being carried to the target. "+
			"Start it, or see `replicare doctor` for why it isn't running")
	case d.Lock != nil:
		add(OK, "a daemon is running this sync ("+d.Lock.App+")")
	}

	switch {
	case d.SourceError != "":
		add(Wait, "cannot reach the source: "+d.SourceError)
	case d.Source != nil:
		notInstalled := false
		for _, n := range d.Source.Notes {
			if strings.Contains(n, "capture is not installed") {
				notInstalled = true
			}
		}
		switch {
		case notInstalled:
			add(Wait, "capture is not installed on the source, so no change made there is recorded")
		case len(d.Source.CaptureProblems) > 0:
			add(Wait, fmt.Sprintf("changes to %s are not being captured on the source: restarting the sync puts capture back",
				tablesWord(len(d.Source.CaptureProblems))), d.Source.CaptureProblems...)
		case d.Source.Captured > 0:
			add(OK, fmt.Sprintf("capture is in place on the source for %s the sync reads", allTables(d.Source.Captured)))
		}
	}

	if d.WritesBefore != nil && d.WritesAfter != nil {
		b, a := d.WritesBefore, d.WritesAfter
		watch := roundWatch(d.Watch)
		switch {
		case a.SelectedRows < 0 || b.SelectedRows < 0:
		case a.SelectedRows > b.SelectedRows:
			add(Todo, fmt.Sprintf("the source is still being written to: %s rows written to the selected tables in %s. "+
				"Stop every writer before pausing the sync (step 1)", groupDigits(a.SelectedRows-b.SelectedRows), watch))
		default:
			add(OK, fmt.Sprintf("no rows written to the selected tables on the source in %s. "+
				"Postgres reports writes a few seconds late, so check again just before pausing the sync", watch))
		}
	}

	switch {
	case f.TablesError != "":
		add(Note, "could not read the source's tables: "+f.TablesError)
	case len(f.Keyless) > 0:
		add(Note, fmt.Sprintf("%s the selection matches %s no primary key or unique key, so %s on the target. "+
			"Give each a key and let the sync pick it up, or copy it by other means while writes are stopped",
			tablesWord(len(f.Keyless)), haveWord(len(f.Keyless)), isWord(len(f.Keyless), "it isn't", "they aren't")), f.Keyless...)
	}
	return out
}

// targetItems are the checklist for one target.
func (j *judge) targetItems(target string) []Item {
	f, d := j.f, j.f.Doctor
	var out []Item
	add := func(s State, text string, detail ...string) *Item {
		out = append(out, Item{State: s, Text: text, Detail: detail})
		return &out[len(out)-1]
	}
	for _, tf := range d.Targets {
		if tf.Name == target && tf.Error != "" {
			add(Wait, "cannot reach the target: "+tf.Error)
		}
	}

	rep := d.Report
	if rep != nil {
		j.tables(target, rep, add)
	}

	if d.Source != nil {
		q, ok := d.Source.Queues[engine.TargetID(target)]
		switch {
		case !ok:
		case q.Rows > 0:
			about := ""
			if q.Estimated {
				about = "about "
			}
			add(Wait, fmt.Sprintf("%s%s %s waiting to be copied, in %s; the oldest has waited %s. "+
				"Once writes have stopped, wait until this is 0", about, groupDigits(q.Rows), plural(q.Rows, "change is", "changes are"),
				tablesWord(q.Tables), ago(q.Oldest)))
		default:
			add(OK, "no changes are waiting to be copied")
		}
	}

	if rep != nil && len(f.Tables) > 0 {
		j.checks(target, rep, add)
	}
	if rep != nil {
		for _, ix := range rep.Indexes {
			if ix.Target != target || ix.Built >= ix.Total {
				continue
			}
			it := add(Wait, fmt.Sprintf("%d of the %d indexes replicare took down for the first copy %s not built again yet; "+
				"queries on the target would be slow without them. They are built one at a time while the sync runs (status shows "+
				"how far it has got)", ix.Total-ix.Built, ix.Total, isWord(ix.Total-ix.Built, "is", "are")), ix.Pending...)
			it.Do = []string{"or, with the daemon stopped: " + j.cmd("indexes restore %s --sync %s --target %s", j.cfg, f.Sync, target)}
		}
		for _, tg := range rep.Triggers {
			if tg.Target != target || len(tg.Triggers) == 0 {
				continue
			}
			it := add(Todo, fmt.Sprintf("%s switched off while the sync runs. They must be back on before the applications write "+
				"to the target: pausing the sync (enabled: false) and restarting the daemon (step 3) switches them back on",
				countWord(len(tg.Triggers), "of the target's own triggers is", "of the target's own triggers are")), tg.Triggers...)
			it.Do = []string{"or, with the daemon stopped: " + j.cmd("triggers restore %s --sync %s --target %s", j.cfg, f.Sync, target)}
		}
	}

	j.sequences(target, add)
	j.wayBack(target, add)
	return out
}

// tables: every replicated table copied and streaming, none waiting for a re-copy.
func (j *judge) tables(target string, rep *status.Report, add func(State, string, ...string) *Item) {
	f := j.f
	phase := map[string]status.TargetStatus{}
	skipped := map[string]bool{}
	for _, t := range rep.Tables {
		for _, tg := range t.Targets {
			if tg.Target == target {
				phase[t.Table] = tg
			}
		}
		if t.CopySkipped {
			skipped[t.Table] = true
		}
	}
	var notStarted, copying, reseed, unconfirmed []string
	for _, t := range f.Tables {
		tg, ok := phase[t]
		switch {
		case !ok:
			notStarted = append(notStarted, t)
		case tg.NeedsReseed:
			reseed = append(reseed, t)
		case tg.Phase != "streaming":
			copying = append(copying, t)
		}
		if skipped[t] {
			unconfirmed = append(unconfirmed, t)
		}
	}
	if len(f.Tables) == 0 && f.TablesError == "" {
		add(Wait, "the selection matches no table with a key on the source")
		return
	}
	if len(copying) > 0 {
		add(Wait, fmt.Sprintf("%s still being copied for the first time", countWord(len(copying), "table is", "tables are")), copying...)
	}
	if len(notStarted) > 0 {
		add(Wait, fmt.Sprintf("%s not copied at all: tables created after the daemon started are picked up when it restarts",
			countWord(len(notStarted), "table is", "tables are")), notStarted...)
	}
	if len(reseed) > 0 {
		add(Wait, fmt.Sprintf("%s copied again from scratch: the target fell further behind than the retention limit allows. "+
			"The daemon does it while the target is reachable", countWord(len(reseed), "table has to be", "tables have to be")), reseed...)
	}
	if len(unconfirmed) > 0 {
		add(Wait, fmt.Sprintf("%s copied (skip_initial_copy) and not yet confirmed to match the source; each is compared and "+
			"repaired once the sync catches up", countWord(len(unconfirmed), "table was not", "tables were not")), unconfirmed...)
	}
	if len(copying)+len(notStarted)+len(reseed) == 0 && len(f.Tables) > 0 {
		add(OK, fmt.Sprintf("%s %s streaming", allTables(len(f.Tables)), isWord(len(f.Tables), "is", "are")))
	}
}

// checks: the regular check's results and the checks still waiting.
func (j *judge) checks(target string, rep *status.Report, add func(State, string, ...string) *Item) {
	f := j.f
	for _, c := range rep.Checks {
		if c.Target == target && len(c.Tables) > 0 {
			add(Wait, fmt.Sprintf("%s waiting to be compared with the source (%s); each is repaired by itself if it differs",
				countWord(len(c.Tables), "table is", "tables are"), c.Reason), c.Tables...)
		}
	}
	verify := j.cmd("verify %s --sync %s", j.cfg, f.Sync)
	var m *status.MatchStatus
	for i := range rep.Match {
		if rep.Match[i].Target == target {
			m = &rep.Match[i]
		}
	}
	switch {
	case m != nil && len(m.NotOK) > 0:
		it := add(Wait, fmt.Sprintf("%s did not match the source when last compared", countWord(len(m.NotOK), "table", "tables")), m.NotOK...)
		it.Do = []string{"see where each stands: " + verify}
	case !f.RegularCheck[target]:
		it := add(Note, "the regular check is off for this target, so nothing compares its tables with the source by itself")
		it.Do = []string{"compare them now (read-only, safe on a busy source): " + verify}
	case m == nil || m.Recorded < len(f.Tables):
		recorded := 0
		if m != nil {
			recorded = m.Recorded
		}
		it := add(Note, fmt.Sprintf("the regular check has compared %d of the %s with the source so far; the rest are compared in turn",
			recorded, tablesWord(len(f.Tables))))
		it.Do = []string{"or compare them all now (read-only, safe on a busy source): " + verify}
	default:
		text := fmt.Sprintf("%s matched the source when last compared", allTables(m.OK))
		if !m.OldestConfirmed.IsZero() {
			text += fmt.Sprintf(" (the longest ago %s ago)", ago(f.Doctor.Now.Sub(m.OldestConfirmed)))
		}
		add(OK, text)
	}
}

// sequences: the counters are not behind the data.
func (j *judge) sequences(target string, add func(State, string, ...string) *Item) {
	f := j.f
	reseed := j.cmd("reseed-sequences %s --sync %s --target %s", j.cfg, f.Sync, target)
	if f.SyncSequences {
		add(OK, "sync_sequences keeps the target's counters ahead of the data")
		return
	}
	s := f.Sequences[target]
	switch {
	case s == nil:
	case s.Error != "":
		it := add(Todo, "could not read the target's counters ("+s.Error+"). Bring them up before the applications write (step 5)")
		it.Do = []string{reseed}
	case len(s.Behind) > 0:
		it := add(Todo, fmt.Sprintf("%s behind the data on the target: an insert that takes its key from one fails with "+
			"a duplicate key. Bring them up before the applications write (step 5)", countWord(len(s.Behind), "counter is", "counters are")), s.Behind...)
		it.Do = []string{reseed}
	case len(s.Unknown) > 0:
		it := add(Todo, fmt.Sprintf("%s could not be read; bring them up to be sure before the applications write (step 5)",
			countWord(len(s.Unknown), "counter", "counters")), s.Unknown...)
		it.Do = []string{reseed}
	case s.Checked == 0:
		add(OK, "no table on the target takes its key from a counter")
	default:
		if s.Checked == 1 {
			add(OK, "the 1 counter on the target is ahead of the data")
		} else {
			add(OK, fmt.Sprintf("all %d counters on the target are ahead of the data", s.Checked))
		}
	}
}

// wayBack: the sync the other way, its capture installed before the applications write.
func (j *judge) wayBack(target string, add func(State, string, ...string) *Item) {
	f := j.f
	b := f.Back[target]
	if b == nil {
		add(Note, fmt.Sprintf("there is no way back: no sync in this config runs from %s to the source. It's optional; "+
			"the cutover page says how to set one up", target))
		return
	}
	if !b.SkipCopy {
		add(Note, fmt.Sprintf("the way back, sync %s, would copy every table before it streams: turn on skip_initial_copy for it", b.Sync))
	}
	switch {
	case b.CaptureError != "":
		it := add(Todo, fmt.Sprintf("could not tell whether sync %s's capture is installed on %s (%s). Install it before any application writes there (step 4)",
			b.Sync, target, b.CaptureError))
		it.Do = []string{j.cmd("capture install %s --sync %s", j.cfg, b.Sync)}
	case b.Capture == nil:
	case len(b.Capture.Problems) > 0:
		add(Wait, fmt.Sprintf("sync %s's capture could not be installed on %s", b.Sync, target), b.Capture.Problems...)
	case b.Capture.ToInstall > 0:
		it := add(Todo, fmt.Sprintf("the way back, sync %s, has capture on %d of %s on %s. Install it before any application writes "+
			"there (step 4), or those writes never reach the source", b.Sync, b.Capture.Installed,
			tablesWord(b.Capture.Installed+b.Capture.ToInstall), target))
		it.Do = []string{j.cmd("capture install %s --sync %s", j.cfg, b.Sync)}
	default:
		add(OK, fmt.Sprintf("the way back, sync %s, has its capture installed on %s", b.Sync, target))
	}
	if !b.Enabled {
		it := add(Todo, fmt.Sprintf("after the applications have moved: remove this sync's capture from the source, then turn sync %s on "+
			"(enabled: true) and restart the daemon (step 8)", b.Sync))
		it.Do = []string{j.cmd("capture remove %s --sync %s", j.cfg, f.Sync)}
	}
}

func tablesWord(n int) string { return countWord(n, "table", "tables") }

func countWord(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

func plural(n int64, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func isWord(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func haveWord(n int) string { return isWord(n, "has", "have") }

func allTables(n int) string {
	if n == 1 {
		return "the 1 table"
	}
	return fmt.Sprintf("all %d tables", n)
}

func groupDigits(n int64) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func roundWatch(d time.Duration) string {
	if d <= 0 {
		return "the time watched"
	}
	return d.Round(time.Second).String()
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
