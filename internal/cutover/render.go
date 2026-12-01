package cutover

import (
	"fmt"
	"io"
	"strings"
)

// maxDetail is how many lines of an item's detail are shown before "… and N more".
const maxDetail = 15

// Render writes the reports as text.
func Render(w io.Writer, reports []Report) {
	for i, r := range reports {
		if i > 0 {
			fmt.Fprintln(w)
		}
		fmt.Fprintf(w, "sync %s\n", r.Sync)
		for _, t := range r.Targets {
			fmt.Fprintf(w, "  %s\n", headline(r, t))
		}
		if len(r.Targets) == 0 {
			fmt.Fprintln(w, "  NOT READY: no target to check")
		}
		if len(r.Items) > 0 {
			fmt.Fprintln(w, "\n  The sync:")
			items(w, r.Items)
		}
		for _, t := range r.Targets {
			fmt.Fprintf(w, "\n  Target %s:\n", t.Target)
			items(w, t.Items)
		}
		fmt.Fprintln(w, "\n  Not checked, by hand:")
		for _, b := range r.ByHand {
			fmt.Fprintf(w, "    - %s\n", b)
		}
	}
}

func headline(r Report, t TargetReport) string {
	waits, todos := count(r.Items, Wait)+count(t.Items, Wait), count(r.Items, Todo)+count(t.Items, Todo)
	steps := ""
	switch todos {
	case 0:
	case 1:
		steps = "; 1 step of the cutover left to do"
	default:
		steps = fmt.Sprintf("; %d steps of the cutover left to do", todos)
	}
	if waits == 0 {
		return fmt.Sprintf("READY to cut over to %s: nothing to wait for%s", t.Target, steps)
	}
	what := "1 thing"
	if waits > 1 {
		what = fmt.Sprintf("%d things", waits)
	}
	return fmt.Sprintf("NOT READY to cut over to %s: %s to wait for or fix%s", t.Target, what, steps)
}

func count(items []Item, s State) int {
	n := 0
	for _, it := range items {
		if it.State == s {
			n++
		}
	}
	return n
}

func items(w io.Writer, list []Item) {
	// Most pressing first, in the order judged within a state.
	for _, s := range []State{Wait, Todo, Note, OK} {
		for _, it := range list {
			if it.State != s {
				continue
			}
			fmt.Fprintf(w, "    %-4s  %s\n", it.State, it.Text)
			for i, d := range it.Detail {
				if i == maxDetail {
					fmt.Fprintf(w, "            … and %d more (--json lists them all)\n", len(it.Detail)-maxDetail)
					break
				}
				fmt.Fprintf(w, "            %s\n", d)
			}
			for _, c := range it.Do {
				fmt.Fprintf(w, "            %s\n", strings.TrimSpace(c))
			}
		}
	}
}
