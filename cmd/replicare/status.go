package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"text/tabwriter"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/observability/live"
	"github.com/rudimk/replicare/internal/observability/status"
	statepg "github.com/rudimk/replicare/internal/state/postgres"
)

// runStatus implements
//
//	replicare status <config> [--json] [--sync <name>] [--no-live] [--watch <dur>]
//
// It reads the StateStore for persisted phase/lag/copy/reseed state (works whether
// or not a daemon is running) and, LIVE BY DEFAULT, connects to the sync's source
// and targets to add live row/key counts and per-target delta backlog — the
// visibility an operator needs without Grafana (CLAUDE.md §10). --no-live drops the
// live signals (state-store only); --watch <dur> re-renders on an interval until
// SIGINT. Exit codes: 0 ok, 1 error, 2 usage/config.
func runStatus(args []string, stdout, stderr io.Writer) int {
	var cfgPath, only string
	asJSON := false
	liveMode := true
	var watch time.Duration
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "--json":
			asJSON = true
		case a == "--no-live":
			liveMode = false
		case a == "--live":
			liveMode = true
		case a == "--sync":
			if i+1 >= len(args) {
				fmt.Fprintln(stderr, "status: --sync needs a value")
				return 2
			}
			i++
			only = args[i]
		case a == "--watch":
			if i+1 >= len(args) {
				fmt.Fprintln(stderr, "status: --watch needs a duration (e.g. 5s)")
				return 2
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil || d <= 0 {
				fmt.Fprintf(stderr, "status: invalid --watch duration %q\n", args[i])
				return 2
			}
			watch = d
		case cfgPath == "":
			cfgPath = a
		default:
			fmt.Fprintf(stderr, "status: unexpected argument %q\n", a)
			return 2
		}
	}
	if cfgPath == "" {
		fmt.Fprintln(stderr, "usage: replicare status <config.yml> [--json] [--sync <name>] [--no-live] [--watch <dur>]")
		return 2
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "status: %v\n", err)
		return 2
	}
	if cfg.StateStore == nil {
		fmt.Fprintln(stderr, "status: no state_store configured")
		return 2
	}

	store := statepg.New(cfg.StateStore.Conn.ConnConfig())
	openCtx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	err = store.Open(openCtx)
	cancel()
	if err != nil {
		fmt.Fprintf(stderr, "status: open state store: %v\n", err)
		return 1
	}
	defer func() { _ = store.Close(context.Background()) }()

	names := syncNames(cfg, only)
	if note := skippedNote(cfg, only); note != "" {
		fmt.Fprintf(stderr, "status: %s\n", note)
	}
	if len(names) == 0 {
		fmt.Fprintln(stderr, "status: no enabled syncs in config")
		return 0
	}
	paused := pausedSyncs(cfg)
	reporter := status.NewReporter(store)
	reporter.QuietWarning = cfg.QuietWarningFor
	var enricher *live.Enricher
	if liveMode {
		enricher = live.New(cfg, connectTimeout)
		enricher.Role = "status"
	}

	// collect builds the current report set (state store + optional live enrichment).
	// There is no time limit on the whole: each state-store read and each live read has
	// its own (connectTimeout), so a sync with many or very large tables takes as long as
	// it needs and Ctrl-C stops it. One shared limit used to run out during the first
	// sync's live reads and fail every sync after it, state-store reads included
	// (production, 0.8.6). A sync whose state can't be read is reported with its error;
	// the others still are.
	collect := func(ctx context.Context) ([]status.Report, bool) {
		reports := make([]status.Report, 0, len(names))
		ok := true
		for _, name := range names {
			if ctx.Err() != nil {
				break
			}
			rctx, rcancel := context.WithTimeout(ctx, connectTimeout)
			rep, err := reporter.Report(rctx, name)
			rcancel()
			if err != nil {
				ok = false
				rep = status.Report{Sync: name, GeneratedAt: time.Now(), Error: fmt.Sprintf("state store: %v", err)}
			}
			rep.Paused = paused[name]
			// Live enrichment still runs for a paused sync: its persisted cursors and the
			// growing source-side delta backlog (how much has queued while paused) are
			// exactly what an operator wants to see. The PAUSED banner marks it as not
			// running so the last-known phase isn't mistaken for live.
			if enricher != nil {
				rep = enricher.Enrich(ctx, name, rep)
			}
			reports = append(reports, rep)
		}
		return reports, ok
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if watch == 0 {
		reports, ok := collect(ctx)
		code := 0
		if asJSON {
			code = emitJSON(stdout, stderr, reports)
		} else {
			renderReports(stdout, reports, liveMode, time.Now())
		}
		if code == 0 && !ok {
			code = 1 // a sync's state could not be read
		}
		return code
	}

	// Watch mode: re-render every `watch` until SIGINT/SIGTERM.
	ticker := time.NewTicker(watch)
	defer ticker.Stop()
	for {
		reports, _ := collect(ctx)
		if ctx.Err() != nil {
			return 0
		}
		if asJSON {
			if code := emitJSON(stdout, stderr, reports); code != 0 {
				return code
			}
		} else {
			fmt.Fprint(stdout, clearScreen)
			fmt.Fprintf(stdout, "replicare status @ %s  (every %s, Ctrl-C to stop)\n\n",
				time.Now().Format(time.RFC3339), watch)
			renderReports(stdout, reports, liveMode, time.Now())
		}
		select {
		case <-ctx.Done():
			return 0
		case <-ticker.C:
		}
	}
}

// clearScreen is the ANSI home+clear sequence used between watch frames.
const clearScreen = "\033[H\033[2J"

// emitJSON encodes the reports as indented JSON.
func emitJSON(stdout, stderr io.Writer, reports []status.Report) int {
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(reports); err != nil {
		fmt.Fprintf(stderr, "status: encode: %v\n", err)
		return 1
	}
	return 0
}

// activityLines says when the last change was copied to a target and, once there is a
// day of history, what is usual and whether the source has been quiet for longer.
func activityLines(a status.ActivityStatus, now time.Time) []string {
	rows := fmt.Sprintf("%d rows", a.LastChangeRows)
	if a.LastChangeRows == 1 {
		rows = "1 row"
	}
	out := []string{fmt.Sprintf("last change copied to %s: %s UTC, %s ago (%s, %s)", a.Target,
		a.LastChangeAt.UTC().Format("2006-01-02 15:04:05"), roughAgo(now.Sub(a.LastChangeAt)), a.LastChangeTable, rows)}
	if !a.Judged {
		return out
	}
	quiet := "no spell without changes"
	if a.LongestQuietSeconds > 0 {
		quiet = "longest spell without changes " + roughAgo(time.Duration(a.LongestQuietSeconds*float64(time.Second)))
	}
	out = append(out, fmt.Sprintf("  usual for %s over the last 7 days: about %s changes an hour, %s",
		a.Target, groupThousands(int64(a.UsualPerHour+0.5)), quiet))
	if a.Quiet {
		out = append(out, fmt.Sprintf("[WARN] source quiet for %s: no change copied for %s, longer than usual (warned after %s). "+
			"If nothing is waiting to be copied (BACKLOG, or `replicare doctor`), the source itself has stopped changing: check what writes to it",
			a.Target, roughAgo(now.Sub(a.LastChangeAt)), roughAgo(time.Duration(a.ThresholdSeconds*float64(time.Second)))))
	}
	return out
}

// roughAgo renders a duration the way people say it: 45s, 12m, 3h 25m, 2d 4h.
func roughAgo(d time.Duration) string {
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

// groupThousands writes n with thousands separators (1,900).
func groupThousands(n int64) string {
	s := fmt.Sprintf("%d", n)
	if n < 0 {
		return "-" + groupThousands(-n)
	}
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// syncNames returns the syncs to read: just `only` if set (even a paused one: naming it
// is asking for it), else every enabled sync in the config. A paused sync isn't running,
// so reading it costs time and load on its databases for nothing; status once ran out of
// time on paused syncs before reaching the one that runs (production, 0.8.6).
func syncNames(cfg *config.Config, only string) []string {
	if only != "" {
		return []string{only}
	}
	names := make([]string, 0, len(cfg.Syncs))
	for _, s := range cfg.Syncs {
		if s.IsEnabled() {
			names = append(names, s.Name)
		}
	}
	return names
}

// skippedNote says which paused syncs were left out, or "" when none were.
func skippedNote(cfg *config.Config, only string) string {
	if only != "" {
		return ""
	}
	var paused []string
	for _, s := range cfg.Syncs {
		if !s.IsEnabled() {
			paused = append(paused, s.Name)
		}
	}
	if len(paused) == 0 {
		return ""
	}
	return fmt.Sprintf("skipped %d paused sync(s): %s (name one with --sync to read it)", len(paused), strings.Join(paused, ", "))
}

// pausedSyncs maps each sync name to whether it is paused (enabled: false), so the
// status view can flag a disabled sync as PAUSED rather than showing its stale
// last-known phase as if it were live.
func pausedSyncs(cfg *config.Config) map[string]bool {
	m := make(map[string]bool, len(cfg.Syncs))
	for _, s := range cfg.Syncs {
		m[s.Name] = !s.IsEnabled()
	}
	return m
}

// renderReports prints a human-readable status per sync: a one-line health headline
// followed by a per-(table,target) grid. When live is true it includes the live
// SRC_ROWS / TGT_ROWS / BACKLOG columns. now is the reference time for relative ages
// (injected so the output is deterministic in tests). Columns:
//   - SEEN: time since the last healthy streaming pass (liveness heartbeat — small when
//     the daemon is running, regardless of whether data moved).
//   - LAST_SYNC / ROWS: time since the last pass that actually APPLIED rows, and how many
//     it applied ("-" until the first data-moving pass).
func renderReports(w io.Writer, reports []status.Report, live bool, now time.Time) {
	for _, rep := range reports {
		fmt.Fprintf(w, "sync: %s\n", rep.Sync)
		if rep.Error != "" {
			fmt.Fprintf(w, "  ERROR: %s\n", rep.Error)
		}
		if rep.Paused {
			fmt.Fprintln(w, "  [PAUSED] disabled (enabled: false) — not running; source capture still queues deltas. Set enabled: true and restart to resume.")
		} else {
			fmt.Fprintf(w, "  %s\n", summarizeSync(rep, live, now))
		}
		if rep.LiveError != "" {
			fmt.Fprintf(w, "  live: partial (%s)\n", rep.LiveError)
		}
		for _, r := range rep.WriteRoutes {
			fmt.Fprintf(w, "  %s is %s\n", r.Target, r.WriteRoute)
			for _, l := range r.Limits {
				fmt.Fprintf(w, "    not possible there, and stops the sync by name: %s\n", l)
			}
		}
		for _, ix := range rep.Indexes {
			fmt.Fprintf(w, "  %s\n", indexLine(ix))
		}
		for _, tr := range rep.Triggers {
			fmt.Fprintf(w, "  WARNING: %d of the target's own triggers are switched off on %s while replicare writes to it; "+
				"switch them back on before the application writes there (pause the sync, or run `replicare triggers restore`)\n",
				len(tr.Triggers), tr.Target)
		}
		for _, m := range rep.Match {
			for _, line := range matchLines(m, len(rep.Tables), now) {
				fmt.Fprintf(w, "  %s\n", line)
			}
		}
		for _, a := range rep.Activity {
			for _, line := range activityLines(a, now) {
				fmt.Fprintf(w, "  %s\n", line)
			}
		}
		for _, c := range rep.Checks {
			fmt.Fprintf(w, "  WARNING: %d tables on %s are waiting to be checked against the source (%s); "+
				"they're checked once the sync has caught up, and any row that differs is written again from the source "+
				"(see the check.* events)\n", len(c.Tables), c.Target, c.Reason)
		}
		if n := skippedCount(rep.Tables); n == 1 {
			fmt.Fprintln(w, "  WARNING: 1 table skipped its copy and is not yet confirmed to match the source (COPY = skipped; see the copy.skip_check_* events)")
		} else if n > 1 {
			fmt.Fprintf(w, "  WARNING: %d tables skipped their copy and are not yet confirmed to match the source (COPY = skipped; see the copy.skip_check_* events)\n", n)
		}
		if len(rep.Tables) == 0 {
			fmt.Fprintln(w, "  (no tables tracked yet)")
		}
		tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
		if live {
			fmt.Fprintln(tw, "  TABLE\tCOPY\tSRC_ROWS\tTARGET\tPHASE\tSEEN\tTGT_ROWS\tBACKLOG\tLAST_SYNC\tROWS\tRESEED")
		} else {
			fmt.Fprintln(tw, "  TABLE\tCOPY\tTARGET\tPHASE\tSEEN\tLAST_SYNC\tROWS\tRESEED")
		}
		for _, tbl := range rep.Tables {
			cp := "pending"
			if tbl.CopyDone {
				cp = "done"
			}
			if tbl.CopySkipped {
				cp = "skipped"
			}
			src := countCell(tbl.SourceRows)
			if len(tbl.Targets) == 0 {
				if live {
					fmt.Fprintf(tw, "  %s\t%s\t%s\t-\t-\t-\t-\t-\t-\t-\t-\n", tbl.Table, cp, src)
				} else {
					fmt.Fprintf(tw, "  %s\t%s\t-\t-\t-\t-\t-\t-\n", tbl.Table, cp)
				}
				continue
			}
			for _, tg := range tbl.Targets {
				reseed := "-"
				if tg.NeedsReseed {
					reseed = "NEEDS-RESEED"
				}
				if live {
					fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
						tbl.Table, cp, src, tg.Target, tg.Phase, humanAge(tg.CursorAgeSeconds),
						countCell(tg.TargetRows), backlogCell(tg.Backlog),
						lastSyncCell(tg.LastAppliedAt, now), rowsCell(tg), reseed)
				} else {
					fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
						tbl.Table, cp, tg.Target, tg.Phase, humanAge(tg.CursorAgeSeconds),
						lastSyncCell(tg.LastAppliedAt, now), rowsCell(tg), reseed)
				}
			}
		}
		_ = tw.Flush()

		if len(rep.Events) > 0 {
			fmt.Fprintln(w, "  recent events:")
			for _, ev := range rep.Events {
				fmt.Fprintf(w, "    [%s] %s %s %s %s\n",
					ev.Level, ev.Event, ev.Target, ev.Table, ev.Message)
			}
		}
		fmt.Fprintln(w)
	}
}

// indexLine summarises a target's deferred indexes: all back, or how many are still
// missing (a warning, since the target is slower without them until they are built).
func indexLine(ix status.IndexStatus) string {
	if ix.Built == ix.Total {
		return fmt.Sprintf("indexes on %s: all %d taken down for the copy are built again", ix.Target, ix.Total)
	}
	next := ""
	if len(ix.Pending) > 0 {
		next = "; next: " + ix.Pending[0]
	}
	return fmt.Sprintf("[WARN] indexes on %s: %d of %d built again, %d still missing (replicare builds them while streaming; "+
		"`replicare indexes restore` builds them now)%s", ix.Target, ix.Built, ix.Total, ix.Total-ix.Built, next)
}

// countCell renders a live count, "-" when the signal is absent (endpoint
// unreachable or the engine has no verifier).
func countCell(n *int64) string {
	if n == nil {
		return "-"
	}
	return fmt.Sprintf("%d", *n)
}

// backlogCell renders a target's delta backlog as "rows (oldest-age)", or "0" when
// caught up, or "-" when the signal is absent.
func backlogCell(b *status.Backlog) string {
	if b == nil {
		return "-"
	}
	if b.Rows == 0 {
		return "0"
	}
	return fmt.Sprintf("%d (%s)", b.Rows, humanAge(b.OldestAgeSeconds))
}

// humanAge renders a cursor age (seconds) compactly.
func humanAge(sec float64) string {
	if sec <= 0 {
		return "-"
	}
	d := time.Duration(sec * float64(time.Second))
	return d.Round(time.Second).String()
}

// lastSyncCell renders the time since the last data-moving pass, or "-" when no rows
// have been applied to this (target, table) yet.
func lastSyncCell(at *time.Time, now time.Time) string {
	if at == nil {
		return "-"
	}
	return humanAge(now.Sub(*at).Seconds()) + " ago"
}

// rowsCell renders the rows applied in the last data-moving pass, or "-" when none yet.
func rowsCell(tg status.TargetStatus) string {
	if tg.LastAppliedAt == nil {
		return "-"
	}
	return fmt.Sprintf("%d", tg.LastAppliedRows)
}

// summarizeSync builds the one-line health headline for a sync: phase, liveness (time
// since the most recent healthy pass across its targets), last data movement (most recent
// applied pass + total rows applied across tables), and — in live mode — the backlog
// rollup (caught up / N rows / unknown). It aggregates over every (table, target).
func summarizeSync(rep status.Report, live bool, now time.Time) string {
	var (
		anyTarget    bool
		anyInitial   bool
		anyStreaming bool
		minSeen      = -1.0    // smallest cursor age = most recent healthy pass
		lastApplied  time.Time // most recent data-moving pass
		totalApplied int64     // rows applied across tables' last data-moving passes
		backlogRows  int64
		backlogKnown bool   // at least one target reported a backlog
		backlogAll0  = true // every reported backlog is 0
		oldestAge    float64
	)
	for _, tbl := range rep.Tables {
		for _, tg := range tbl.Targets {
			anyTarget = true
			switch tg.Phase {
			case "initial_copy":
				anyInitial = true
			case "streaming":
				anyStreaming = true
			}
			if minSeen < 0 || tg.CursorAgeSeconds < minSeen {
				minSeen = tg.CursorAgeSeconds
			}
			if tg.LastAppliedAt != nil {
				if tg.LastAppliedAt.After(lastApplied) {
					lastApplied = *tg.LastAppliedAt
				}
				totalApplied += tg.LastAppliedRows
			}
			if live && tg.Backlog != nil {
				backlogKnown = true
				backlogRows += tg.Backlog.Rows
				if tg.Backlog.Rows > 0 {
					backlogAll0 = false
				}
				if tg.Backlog.OldestAgeSeconds > oldestAge {
					oldestAge = tg.Backlog.OldestAgeSeconds
				}
			}
		}
	}

	if !anyTarget {
		return "no targets tracked yet"
	}

	phase := "pending"
	switch {
	case anyInitial:
		phase = "initial-copy"
	case anyStreaming:
		phase = "streaming"
	}
	parts := []string{phase}
	if minSeen >= 0 {
		parts = append(parts, "last pass "+humanAge(minSeen)+" ago")
	}
	if lastApplied.IsZero() {
		parts = append(parts, "no data applied yet")
	} else {
		parts = append(parts, fmt.Sprintf("last applied %s ago (%d rows total)",
			humanAge(now.Sub(lastApplied).Seconds()), totalApplied))
	}
	if live {
		switch {
		case !backlogKnown:
			parts = append(parts, "backlog unknown")
		case backlogAll0:
			parts = append(parts, "backlog 0 (caught up)")
		default:
			parts = append(parts, fmt.Sprintf("backlog %d (oldest %s)", backlogRows, humanAge(oldestAge)))
		}
	}
	return strings.Join(parts, " · ")
}

// skippedCount counts the tables marked copied without being copied that no check has
// confirmed yet.
func skippedCount(tables []status.TableStatus) int {
	n := 0
	for _, t := range tables {
		if t.CopySkipped {
			n++
		}
	}
	return n
}

// matchLines says where the regular check of a target stands: how many tables were last
// found matching the source and how long ago the least recent of them was confirmed,
// then one line per table that is not confirmed. tables is how many the sync has.
func matchLines(m status.MatchStatus, tables int, now time.Time) []string {
	line := fmt.Sprintf("data match on %s: %d of %d tables match the source", m.Target, m.OK, max(tables, m.Recorded))
	if !m.OldestConfirmed.IsZero() {
		line += fmt.Sprintf(" (least recently confirmed %s ago)", now.Sub(m.OldestConfirmed).Round(time.Minute))
	}
	if left := tables - m.Recorded; left > 0 {
		line += fmt.Sprintf("; %d not checked yet", left)
	}
	out := []string{line}
	for _, n := range m.NotOK {
		out = append(out, "  not confirmed: "+n)
	}
	return out
}
