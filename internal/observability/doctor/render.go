package doctor

import (
	"fmt"
	"io"
)

// maxDetail is how many detail lines a finding shows.
const maxDetail = 10

// Render writes the reports as text: per sync, the headline, then each finding, most
// serious first, with its detail lines under it.
func Render(w io.Writer, reports []Report) {
	for i, r := range reports {
		if i > 0 {
			fmt.Fprintln(w)
		}
		fmt.Fprintf(w, "sync %s\n", r.Sync)
		fmt.Fprintf(w, "  %s\n\n", r.Headline)
		for _, f := range r.Findings {
			fmt.Fprintf(w, "  %-7s  %s: %s\n", f.Level, f.Area, f.Text)
			for i, d := range f.Detail {
				if i == maxDetail {
					fmt.Fprintf(w, "             … and %d more\n", len(f.Detail)-maxDetail)
					break
				}
				fmt.Fprintf(w, "             %s\n", d)
			}
		}
	}
}
