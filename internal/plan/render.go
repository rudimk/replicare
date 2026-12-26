package plan

import (
	"fmt"
	"io"
	"strings"

	"github.com/rudimk/replicare/internal/engine"
)

// maxList is how many items of a list are shown before "… and N more".
const maxList = 15

// Render writes the plans as text. configPath goes into the commands it suggests.
func Render(w io.Writer, plans []SyncPlan, configPath string) {
	for i, p := range plans {
		if i > 0 {
			fmt.Fprintln(w)
		}
		fmt.Fprintf(w, "sync %s (%s)\n", p.Sync, p.Source)
		switch {
		case len(p.Blocked) > 0:
			fmt.Fprintf(w, "  BLOCKED: %s must be fixed before it can start:\n", thingsWord(len(p.Blocked)))
			for _, b := range p.Blocked {
				fmt.Fprintf(w, "    - %s\n", b)
			}
		case p.Paused:
			fmt.Fprintln(w, "  READY: nothing blocks a start (the sync is paused: set enabled: true to start it)")
		default:
			fmt.Fprintln(w, "  READY: nothing blocks a start")
		}
		if p.Error != "" {
			continue
		}
		fmt.Fprintln(w)

		line := fmt.Sprintf("  Tables: the selection matches %s; %s replicated", tablesWord(p.Tables),
			plural(p.Replicable, "with a primary key or unique key is", "with a primary key or unique key are"))
		fmt.Fprintln(w, line)
		list(w, "    skipped, no key: ", p.Keyless)

		if c := p.Capture; c != nil {
			fmt.Fprintf(w, "  Capture on the source: %d of %d tables already have it; %d get a trigger and a change queue when the sync starts\n",
				c.Installed, c.Installed+c.ToInstall, c.ToInstall)
			list(w, "    can't install: ", c.Problems)
		}
		if c := p.SourceConns; c != nil && c.Max > 0 {
			fmt.Fprintf(w, "  Connections on the source: replicare opens about %d while copying and %d while streaming; the server has %d of %d in use now\n",
				p.Opens.Copying, p.Opens.Streaming, c.Total, c.Max)
		} else {
			fmt.Fprintf(w, "  Connections on the source: replicare opens about %d while copying and %d while streaming\n", p.Opens.Copying, p.Opens.Streaming)
		}

		for _, t := range p.Targets {
			fmt.Fprintf(w, "\n  Target %s:\n", t.Name)
			if t.Error != "" {
				fmt.Fprintf(w, "    %s\n", t.Error)
				continue
			}
			renderFindings(w, t.Findings)
			if r := t.WriteRoute; r != nil {
				fmt.Fprintf(w, "    Writing: the target is %s\n", r)
				list(w, "      not possible on this target: ", r.Limits)
			}
			renderCopy(w, t)
			renderIndexes(w, p, t, configPath)
			renderTriggers(w, p, t, configPath)
			if c := t.Conns; c != nil && c.Max > 0 {
				fmt.Fprintf(w, "    Connections: replicare opens about %d while copying and %d while streaming; the server has %d of %d in use now\n",
					t.Opens.Copying, t.Opens.Streaming, c.Total, c.Max)
			}
			after := []string{}
			if t.RegularCheck {
				after = append(after, "every table is compared with the source again and again (check)")
			}
			if t.QuietWarning {
				after = append(after, "it warns when the source goes quiet for longer than usual (quiet_warning)")
			}
			if len(after) > 0 {
				fmt.Fprintf(w, "    Once it streams: %s\n", strings.Join(after, "; "))
			}
		}
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "replicare also keeps up to 10 connections to the state store, plus one for each running sync.")
}

func renderFindings(w io.Writer, fs []engine.Finding) {
	if len(fs) == 0 {
		fmt.Fprintln(w, "    Schema: no differences that matter")
		return
	}
	block := 0
	for _, f := range fs {
		if f.Severity == engine.SevBlock {
			block++
		}
	}
	fmt.Fprintf(w, "    Schema: %s, %s the start:\n", plural(len(fs), "difference", "differences"), blockWord(block))
	for i, f := range fs {
		if i == maxList {
			fmt.Fprintf(w, "      … and %d more (`replicare validate` lists them all)\n", len(fs)-maxList)
			break
		}
		fmt.Fprintf(w, "      %-5s %s: %s\n", f.Severity, f.Table, f.Message)
	}
}

func renderCopy(w io.Writer, t TargetPlan) {
	c := t.Copy
	switch {
	case c.Skip && c.ToCopy == 0:
		fmt.Fprintf(w, "    Copy: none (skip_initial_copy); %d tables already copied. Each skipped table is checked against the source once the sync catches up\n", c.Copied)
	case c.ToCopy == 0:
		fmt.Fprintf(w, "    Copy: nothing left to copy (%d tables already copied)\n", c.Copied)
	default:
		size := ""
		if c.Bytes > 0 {
			size = ", " + sizeText(c.Bytes)
		}
		fmt.Fprintf(w, "    Copy: %s to copy, about %s rows%s (the source's own estimate); %d already copied; %s of linked tables\n",
			tablesWord(c.ToCopy), groupDigits(c.Rows), size, c.Copied, groupsWord(t.Groups))
		list(w, "      read in storage order: ", c.StorageOrder)
	}
}

func renderIndexes(w io.Writer, p SyncPlan, t TargetPlan, configPath string) {
	ix := t.Indexes
	switch {
	case !ix.On:
		fmt.Fprintln(w, "    Indexes: kept during the copy (defer_indexes is off)")
		return
	case len(ix.Dropped) == 0 && len(ix.Kept) == 0:
		fmt.Fprintln(w, "    Indexes: no plain index to take down for the copy")
		return
	}
	if len(ix.Dropped) > 0 {
		fmt.Fprintf(w, "    Indexes: %s dropped just before their table's copy and built again, one at a time, once the sync streams.\n"+
			"      Each is saved in the state store and logged in full first. To build them yourself instead (with the daemon stopped):\n"+
			"      replicare indexes restore %s --sync %s --target %s\n",
			plural(len(ix.Dropped), "plain index is", "plain indexes are"), configPath, p.Sync, t.Name)
		list(w, "      dropped and rebuilt: ", ix.Dropped)
	}
	list(w, "      kept (copy slower): ", ix.Kept)
}

func renderTriggers(w io.Writer, p SyncPlan, t TargetPlan, configPath string) {
	tg := t.Triggers
	switch {
	case !tg.On:
		fmt.Fprintln(w, "    Triggers: the target's own triggers fire on replicare's writes (target_triggers is off)")
		return
	case len(tg.Skipped) == 0 && len(tg.Off) == 0 && len(tg.NotOwned) == 0:
		fmt.Fprintln(w, "    Triggers: the target has no triggers of its own on these tables")
		return
	}
	if len(tg.Skipped) > 0 {
		fmt.Fprintf(w, "    Triggers: %d skip replicare's writes because its connections run in replica mode; nothing on the target is changed\n", len(tg.Skipped))
		list(w, "      skipped: ", tg.Skipped)
	} else if tg.NoReplicaWhy != "" {
		fmt.Fprintf(w, "    Triggers: replica mode isn't used (%s)\n", tg.NoReplicaWhy)
	}
	if len(tg.Off) > 0 {
		fmt.Fprintf(w, "    Triggers switched off while the sync runs: %d. They must be back on before the application writes to this target:\n"+
			"      pause the sync (enabled: false) and restart, or stop the daemon and run\n"+
			"      replicare triggers restore %s --sync %s --target %s\n", len(tg.Off), configPath, p.Sync, t.Name)
		list(w, "      switched off: ", tg.Off)
	}
	if len(tg.NotOwned) > 0 {
		fmt.Fprintf(w, "    Triggers that block the start: %d would fire on replicare's writes and this role may not switch them off. "+
			"Connect as the tables' owner, or switch them off on the target yourself:\n", len(tg.NotOwned))
		list(w, "      ", tg.NotOwned)
	}
}

// list writes items one per line under a prefix, at most maxList of them.
func list(w io.Writer, prefix string, items []string) {
	for i, it := range items {
		if i == maxList {
			fmt.Fprintf(w, "%s… and %d more (--json lists them all)\n", strings.Repeat(" ", len(prefix)), len(items)-maxList)
			return
		}
		if i == 0 {
			fmt.Fprintf(w, "%s%s\n", prefix, it)
		} else {
			fmt.Fprintf(w, "%s%s\n", strings.Repeat(" ", len(prefix)), it)
		}
	}
}

func tablesWord(n int) string {
	if n == 1 {
		return "1 table"
	}
	return fmt.Sprintf("%d tables", n)
}

func groupsWord(n int) string {
	if n == 1 {
		return "1 group"
	}
	return fmt.Sprintf("%d groups", n)
}

func thingsWord(n int) string {
	if n == 1 {
		return "1 thing"
	}
	return fmt.Sprintf("%d things", n)
}

func groupDigits(n int64) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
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

func blockWord(n int) string {
	switch n {
	case 0:
		return "none of them blocks"
	case 1:
		return "1 of them blocks"
	}
	return fmt.Sprintf("%d of them block", n)
}
