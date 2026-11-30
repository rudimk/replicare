package live

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// keyRange is one half-open key range, after < key <= upTo (nil = unbounded).
type keyRange struct {
	after, upTo engine.KeyValues
}

// chunkState is one target's running comparison of a table.
type chunkState struct {
	row      VerifyTable
	suspects map[string]engine.KeyValues // keys that differed in some range, to re-check
	failed   bool
}

func (c *chunkState) suspect(k engine.KeyValues) {
	if len(c.suspects) >= maxSuspects {
		c.row.Truncated = true
		return
	}
	c.suspects[engine.KeyString(k)] = k
}

// verifyChunked compares a table range by range. The source picks each range's end
// (the key ChunkRows rows further on), then the source and every target fingerprint
// that same range. A range that differs is fetched row by row on both sides to find
// the keys that differ; those keys are looked up again by key at the end, after
// RecheckAfter, and only the ones still different are reported. Looking them up by
// key also clears differences that only come from the two servers ordering text keys
// differently (a different collation), which would otherwise move rows between ranges.
func (e *Enricher) verifyChunked(ctx context.Context, src engine.ChunkVerifier, targets []*verifyTarget, rt replicableTable, opts VerifyOptions) map[*verifyTarget]VerifyTable {
	mode := "chunked"
	if opts.Sample > 0 {
		mode = "sampled"
	}
	states := make(map[*verifyTarget]*chunkState, len(targets))
	for _, vt := range targets {
		states[vt] = &chunkState{row: VerifyTable{Table: rt.ref.String(), Mode: mode}, suspects: map[string]engine.KeyValues{}}
	}
	fail := func(vt *verifyTarget, msg string) {
		st := states[vt]
		st.failed = true
		st.row.Status, st.row.Error = "error", msg
	}
	failAll := func(msg string) map[*verifyTarget]VerifyTable {
		out := make(map[*verifyTarget]VerifyTable, len(targets))
		for _, vt := range targets {
			fail(vt, msg)
			out[vt] = states[vt].row
		}
		return out
	}
	q := func() (context.Context, context.CancelFunc) { return context.WithTimeout(ctx, e.timeout) }

	rg, err := e.newRanger(ctx, src, rt, opts)
	if err != nil {
		return failAll(fmt.Sprintf("source: %v", err))
	}
	// n is how many rows the next range covers. A range whose read runs past the time
	// limit (rows so large that even a few take longer) is tried again at half the size,
	// down to one row; after a range that took under a quarter of the limit it grows back
	// towards ChunkRows. So a table of huge rows is still checked, at whatever size fits.
	n := opts.ChunkRows
	var checked int64
	for rg.more() {
		r, err := rg.plan(n)
		if err != nil {
			// Finding where the range ends reads n keys from the key index, and on a
			// table whose rows are scattered on disk that alone can run past the limit
			// (production: options_chain_daily, 10,000 keys > 30s). Split it like a
			// slow read of the range itself.
			if timedOut(ctx, err) && n > 1 {
				n = shrink(n)
				narrowed(states, n)
				continue
			}
			return failAll(fmt.Sprintf("source: %v%s", err, oneRowNote(err, n)))
		}
		began := time.Now()
		qctx, cancel := q()
		sfp, err := src.VerifyRange(qctx, rt.ref, rt.cols, r.after, r.upTo)
		cancel()
		if err != nil {
			if timedOut(ctx, err) && n > 1 {
				n = shrink(n)
				narrowed(states, n)
				continue
			}
			return failAll(fmt.Sprintf("source: %v%s", err, oneRowNote(err, n)))
		}
		tfps := make(map[*verifyTarget]engine.Fingerprint, len(targets))
		retry := false
		for _, vt := range targets {
			if states[vt].failed {
				continue
			}
			qctx, cancel := q()
			tfp, err := vt.chunked.VerifyRange(qctx, rt.ref, rt.cols, r.after, r.upTo)
			cancel()
			if err != nil {
				if timedOut(ctx, err) && n > 1 {
					retry = true
					break
				}
				fail(vt, fmt.Sprintf("target: %v%s", err, oneRowNote(err, n)))
				continue
			}
			tfps[vt] = tfp
		}
		if !retry {
			for vt, tfp := range tfps {
				if tfp == sfp {
					continue
				}
				if err := e.pinpoint(ctx, src, vt.chunked, rt, r, n, states[vt]); err != nil {
					if timedOut(ctx, err) && n > 1 {
						retry = true
						break
					}
					fail(vt, err.Error()+oneRowNote(err, n))
				}
			}
		}
		if retry {
			n = shrink(n)
			narrowed(states, n)
			continue
		}
		for vt, tfp := range tfps {
			st := states[vt]
			st.row.Chunks++
			st.row.SourceRows += sfp.Rows
			st.row.TargetRows += tfp.Rows
		}
		checked += sfp.Rows
		rg.advance(r)
		if n < opts.ChunkRows && time.Since(began) < e.timeout/4 {
			n = min(opts.ChunkRows, n*2)
		}
		if opts.Progress != nil {
			opts.Progress(rt.ref.String(), checked)
		}
		if !sleepCtx(ctx, opts.Pause) {
			return failAll("cancelled")
		}
	}

	// Re-check every key that differed, by key, after a pause.
	anySuspects := false
	for _, st := range states {
		if !st.failed && len(st.suspects) > 0 {
			anySuspects = true
		}
	}
	if anySuspects && !sleepCtx(ctx, opts.RecheckAfter) {
		return failAll("cancelled")
	}
	out := make(map[*verifyTarget]VerifyTable, len(targets))
	for _, vt := range targets {
		st := states[vt]
		if !st.failed {
			if err := e.recheck(ctx, src, vt.chunked, rt, opts, st); err != nil {
				fail(vt, err.Error())
			}
		}
		if !st.failed {
			switch {
			case st.row.Missing > 0 || st.row.Extra > 0:
				st.row.Status = "drift-count"
			case st.row.Different > 0 || st.row.Truncated:
				st.row.Status = "drift-checksum"
			default:
				st.row.Status, st.row.Converged = "ok", true
			}
		}
		out[vt] = st.row
	}
	return out
}

// ranger walks the key ranges of one table. A full check walks it from the start, each
// range ending a given number of rows further on and the last one open-ended, so rows
// beyond the source's last key (extra on a target) are covered too. A sampled check
// takes Sample random keys and compares the rows after each. plan picks the range from
// the current start; advance moves past it once it was compared, so a range that ran
// past the time limit can be planned again, smaller, from the same start.
type ranger struct {
	nextKey func(after engine.KeyValues, n int) (engine.KeyValues, error)
	sampled bool
	starts  []engine.KeyValues // sampled: the start of each range
	i       int                // sampled: the current start
	after   engine.KeyValues   // full: the start of the current range
	done    bool
}

func (e *Enricher) newRanger(ctx context.Context, src engine.ChunkVerifier, rt replicableTable, opts VerifyOptions) (*ranger, error) {
	g := &ranger{nextKey: func(after engine.KeyValues, n int) (engine.KeyValues, error) {
		qctx, cancel := context.WithTimeout(ctx, e.timeout)
		defer cancel()
		return src.NextKey(qctx, rt.ref, after, n)
	}}
	if opts.Sample > 0 {
		qctx, cancel := context.WithTimeout(ctx, e.timeout)
		starts, err := src.SampleKeys(qctx, rt.ref, opts.Sample)
		cancel()
		if err != nil {
			return nil, err
		}
		if len(starts) == 0 {
			starts = []engine.KeyValues{nil} // a small or empty table: check from the start
		}
		g.sampled, g.starts = true, starts
	}
	return g, nil
}

func (g *ranger) more() bool {
	if g.sampled {
		return g.i < len(g.starts)
	}
	return !g.done
}

// plan returns the range of n rows from the current start (or up to the end, when fewer
// remain; nothing after the start means the open-ended rest of the table).
func (g *ranger) plan(n int) (keyRange, error) {
	from := g.after
	if g.sampled {
		from = g.starts[g.i]
	}
	upTo, err := g.nextKey(from, n)
	if err != nil {
		return keyRange{}, err
	}
	return keyRange{after: from, upTo: upTo}, nil
}

// advance moves past r, once it was compared.
func (g *ranger) advance(r keyRange) {
	if g.sampled {
		g.i++
		return
	}
	if r.upTo == nil {
		g.done = true // that was the final, open-ended range
		return
	}
	g.after = r.upTo
}

// timedOut reports a read the database stopped for running past its time limit (and
// not because the whole check was stopped).
func timedOut(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	return errors.Is(err, engine.ErrQueryTimeout) || errors.Is(err, context.DeadlineExceeded)
}

func shrink(n int) int { return max(1, n/2) }

// narrowed records that a range was split, and the smallest size used so far.
func narrowed(states map[*verifyTarget]*chunkState, n int) {
	for _, st := range states {
		st.row.Narrowed++
		if st.row.SmallestRange == 0 || n < st.row.SmallestRange {
			st.row.SmallestRange = n
		}
	}
}

// oneRowNote explains a time-limit failure on a range of a single row: it cannot be
// split further.
func oneRowNote(err error, n int) string {
	if n == 1 && errors.Is(err, engine.ErrQueryTimeout) {
		return " (a single row takes longer than that to read, so this table cannot be checked within the limit)"
	}
	return ""
}

// pinpoint fetches a differing range row by row on both sides and records the keys
// that differ as suspects for the re-check.
func (e *Enricher) pinpoint(ctx context.Context, src, tgt engine.ChunkVerifier, rt replicableTable, r keyRange, n int, st *chunkState) error {
	limit := n*2 + 1
	qctx, cancel := context.WithTimeout(ctx, e.timeout)
	sh, err := src.RangeRowHashes(qctx, rt.ref, rt.cols, r.after, r.upTo, limit)
	cancel()
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}
	qctx, cancel = context.WithTimeout(ctx, e.timeout)
	th, err := tgt.RangeRowHashes(qctx, rt.ref, rt.cols, r.after, r.upTo, limit)
	cancel()
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	if len(sh) >= limit || len(th) >= limit {
		// Far more rows than a chunk: the range is too different to list in full.
		st.row.Truncated = true
	}
	tmap := make(map[string]engine.RowHash, len(th))
	for _, h := range th {
		tmap[engine.KeyString(h.Key)] = h
	}
	for _, h := range sh {
		k := engine.KeyString(h.Key)
		if t, ok := tmap[k]; !ok || t.Hash != h.Hash {
			st.suspect(h.Key)
		}
		delete(tmap, k)
	}
	for _, h := range tmap {
		st.suspect(h.Key)
	}
	return nil
}

// recheckBatch bounds how many keys one re-check lookup sends.
const recheckBatch = 500

// recheck looks every suspect key up by key on both sides and counts the ones that
// still differ: missing on the target, extra on the target, or different values.
func (e *Enricher) recheck(ctx context.Context, src, tgt engine.ChunkVerifier, rt replicableTable, opts VerifyOptions, st *chunkState) error {
	if len(st.suspects) == 0 {
		return nil
	}
	names := make([]string, 0, len(st.suspects))
	for k := range st.suspects {
		names = append(names, k)
	}
	sort.Strings(names)
	// A look-up that runs past the time limit (large rows) is tried again with half as
	// many keys, down to one.
	batch := recheckBatch
	for i := 0; i < len(names); {
		end := min(i+batch, len(names))
		keys := make([]engine.KeyValues, 0, end-i)
		for _, n := range names[i:end] {
			keys = append(keys, st.suspects[n])
		}
		qctx, cancel := context.WithTimeout(ctx, e.timeout)
		sh, err := src.RowHashes(qctx, rt.ref, rt.cols, keys)
		cancel()
		if err != nil {
			if timedOut(ctx, err) && batch > 1 {
				batch = shrink(batch)
				continue
			}
			return fmt.Errorf("source: %w", err)
		}
		qctx, cancel = context.WithTimeout(ctx, e.timeout)
		th, err := tgt.RowHashes(qctx, rt.ref, rt.cols, keys)
		cancel()
		if err != nil {
			if timedOut(ctx, err) && batch > 1 {
				batch = shrink(batch)
				continue
			}
			return fmt.Errorf("target: %w", err)
		}
		smap := hashMap(sh)
		tmap := hashMap(th)
		for _, n := range names[i:end] {
			s, inS := smap[n]
			t, inT := tmap[n]
			var problem string
			switch {
			case inS && !inT:
				problem = "missing"
				st.row.Missing++
			case !inS && inT:
				problem = "extra"
				st.row.Extra++
			case inS && inT && s != t:
				problem = "different"
				st.row.Different++
			default:
				continue // matches now (it was on its way), or gone from both
			}
			if len(st.row.Keys) < opts.MaxKeys {
				st.row.Keys = append(st.row.Keys, VerifyKey{Key: n, Problem: problem})
			}
			if opts.CollectKeys {
				st.row.Differing = append(st.row.Differing, st.suspects[n])
			}
		}
		i = end
	}
	return nil
}

func hashMap(hs []engine.RowHash) map[string]string {
	m := make(map[string]string, len(hs))
	for _, h := range hs {
		m[engine.KeyString(h.Key)] = h.Hash
	}
	return m
}

// sleepCtx waits d, or returns false if ctx ends first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
