package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/rudimk/replicare/internal/engine"
	"github.com/rudimk/replicare/internal/observability"
)

// Progress of the comparison a check is running now. A large table can take most of an
// hour to compare (production: backtest.runs, 11 GB in 41,000 rows), and between
// check.started and its result the daemon said nothing, so there was no way to see it
// moving. Now every minute it logs (and records) a check.progress line with the table and
// the rows compared so far, and replicare_check_rows_compared shows the same live.

// checkProgressEvery is how often a running comparison logs where it has got.
var checkProgressEvery = time.Minute

// checkProgress is where the running comparison has got (one at a time per target: the
// two checks never compare at the same time).
type checkProgress struct {
	table   string
	rows    int64
	started time.Time
	logged  time.Time
}

// NoteCheckProgress records that rows of table have been compared so far. Called by the
// comparison after each key range; logs at most every checkProgressEvery.
func (s *Syncer) NoteCheckProgress(table string, rows int64) {
	now := time.Now()
	s.checkProgMu.Lock()
	p := &s.checkProg
	if p.table != table {
		*p = checkProgress{table: table, started: now, logged: now}
	}
	p.rows = rows
	due := now.Sub(p.logged) >= checkProgressEvery
	if due {
		p.logged = now
	}
	started := p.started
	s.checkProgMu.Unlock()

	ref := tableRefOf(table)
	s.Tel.SetCheckProgress(s.Name, s.Target, ref, rows)
	if due {
		s.recordEvent(context.Background(), state0(s, "INFO", ref, observability.EventCheckProgress,
			fmt.Sprintf("checking %s against the source: %s rows compared so far, running for %s",
				table, groupDigits(rows), now.Sub(started).Round(time.Second))))
	}
}

// NoteCheckDone records that the comparison of table has ended (whatever its result).
func (s *Syncer) NoteCheckDone(table string) {
	s.checkProgMu.Lock()
	if s.checkProg.table == table {
		s.checkProg = checkProgress{}
	}
	s.checkProgMu.Unlock()
	s.Tel.ClearCheckProgress(s.Name, s.Target, tableRefOf(table))
}

// tableRefOf parses "schema.table" (as verify names tables) back into a TableRef.
func tableRefOf(name string) engine.TableRef {
	for i := 0; i < len(name); i++ {
		if name[i] == '.' {
			return engine.TableRef{Schema: name[:i], Name: name[i+1:]}
		}
	}
	return engine.TableRef{Name: name}
}
