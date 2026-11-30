package live

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rudimk/replicare/internal/engine"
)

// fakeTable is an in-memory ChunkVerifier over integer keys whose reads stop with
// engine.ErrQueryTimeout when they cover more than maxRows rows: a table of rows so
// large that only a few fit inside the time limit.
type fakeTable struct {
	rows    map[int]string // key → value
	maxRows int            // a read over more rows than this times out (0 = never)
	slowAll bool           // every read times out, even of one row
	// slowKeys: a read of more than one row that includes one of these times out.
	slowKeys map[int]bool
	// nextKeyMax: finding the end of a range more than this many rows on times out
	// (0 = never): a key index whose rows are scattered on disk.
	nextKeyMax int
	reads      int
}

func (f *fakeTable) keys() []int {
	ks := make([]int, 0, len(f.rows))
	for k := range f.rows {
		ks = append(ks, k)
	}
	sort.Ints(ks)
	return ks
}

func bound(k engine.KeyValues) (int, bool) {
	if k == nil {
		return 0, false
	}
	n, _ := strconv.Atoi(k[0].(string))
	return n, true
}

func (f *fakeTable) in(after, upTo engine.KeyValues) []int {
	lo, hasLo := bound(after)
	hi, hasHi := bound(upTo)
	var out []int
	for _, k := range f.keys() {
		if (hasLo && k <= lo) || (hasHi && k > hi) {
			continue
		}
		out = append(out, k)
	}
	return out
}

func (f *fakeTable) slow(ks []int) error {
	f.reads++
	timeout := fmt.Errorf("fake: canceling statement due to statement timeout%w", testTimeout{})
	if f.slowAll || (f.maxRows > 0 && len(ks) > f.maxRows) {
		return timeout
	}
	if len(ks) > 1 {
		for _, k := range ks {
			if f.slowKeys[k] {
				return timeout
			}
		}
	}
	return nil
}

type testTimeout struct{}

func (testTimeout) Error() string        { return "" }
func (testTimeout) Is(target error) bool { return target == engine.ErrQueryTimeout }

func key(k int) engine.KeyValues { return engine.KeyValues{strconv.Itoa(k)} }

func (f *fakeTable) NextKey(_ context.Context, _ engine.TableRef, after engine.KeyValues, n int) (engine.KeyValues, error) {
	if f.nextKeyMax > 0 && n > f.nextKeyMax {
		return nil, fmt.Errorf("fake: next key: canceling statement due to statement timeout%w", testTimeout{})
	}
	ks := f.in(after, nil)
	if len(ks) == 0 {
		return nil, nil
	}
	if n > len(ks) {
		n = len(ks)
	}
	return key(ks[n-1]), nil
}

func (f *fakeTable) VerifyRange(_ context.Context, _ engine.TableRef, _ []string, after, upTo engine.KeyValues) (engine.Fingerprint, error) {
	ks := f.in(after, upTo)
	if err := f.slow(ks); err != nil {
		return engine.Fingerprint{}, err
	}
	sum := 0
	for _, k := range ks {
		for _, c := range f.rows[k] {
			sum += int(c) * (k + 1)
		}
	}
	return engine.Fingerprint{Rows: int64(len(ks)), Checksum: strconv.Itoa(sum)}, nil
}

func (f *fakeTable) RangeRowHashes(_ context.Context, _ engine.TableRef, _ []string, after, upTo engine.KeyValues, limit int) ([]engine.RowHash, error) {
	ks := f.in(after, upTo)
	if err := f.slow(ks); err != nil {
		return nil, err
	}
	var out []engine.RowHash
	for _, k := range ks {
		if len(out) >= limit {
			break
		}
		out = append(out, engine.RowHash{Key: key(k), Hash: f.rows[k]})
	}
	return out, nil
}

func (f *fakeTable) RowHashes(_ context.Context, _ engine.TableRef, _ []string, keys []engine.KeyValues) ([]engine.RowHash, error) {
	ks := make([]int, len(keys))
	for i, kv := range keys {
		ks[i], _ = bound(kv)
	}
	if err := f.slow(ks); err != nil {
		return nil, err
	}
	var out []engine.RowHash
	for _, kv := range keys {
		k, _ := bound(kv)
		if v, ok := f.rows[k]; ok {
			out = append(out, engine.RowHash{Key: key(k), Hash: v})
		}
	}
	return out, nil
}

func (f *fakeTable) SampleKeys(context.Context, engine.TableRef, int) ([]engine.KeyValues, error) {
	return nil, nil
}

func newFake(n, maxRows int) *fakeTable {
	f := &fakeTable{rows: map[int]string{}, maxRows: maxRows}
	for i := 1; i <= n; i++ {
		f.rows[i] = "v" + strconv.Itoa(i)
	}
	return f
}

func runFake(t *testing.T, src, tgt *fakeTable, opts VerifyOptions) VerifyTable {
	t.Helper()
	e := &Enricher{timeout: time.Minute}
	vt := &verifyTarget{report: VerifyTarget{Target: "dst"}, chunked: tgt}
	rt := replicableTable{ref: engine.TableRef{Schema: "s", Name: "t"}, cols: []string{"id", "v"}}
	opts.Pause, opts.RecheckAfter = -1, -1
	rows := e.verifyChunked(context.Background(), src, []*verifyTarget{vt}, rt, opts.withDefaults())
	return rows[vt]
}

// TestVerifySplitsSlowRanges: rows so large that a read of more than 7 of them runs past
// the time limit. With 1,000-row ranges every first read times out; the check must cut
// the ranges down until they fit and still compare every row, not give up on the table.
func TestVerifySplitsSlowRanges(t *testing.T) {
	src, tgt := newFake(500, 7), newFake(500, 7)
	row := runFake(t, src, tgt, VerifyOptions{ChunkRows: 1000})
	if row.Status != "ok" || !row.Converged {
		t.Fatalf("status = %q (%s), want ok", row.Status, row.Error)
	}
	if row.SourceRows != 500 || row.TargetRows != 500 {
		t.Fatalf("rows compared = %d / %d, want 500 / 500", row.SourceRows, row.TargetRows)
	}
	if row.Narrowed == 0 || row.SmallestRange == 0 || row.SmallestRange > 7 {
		t.Fatalf("narrowed %d times to %d rows; want ranges cut to 7 or fewer", row.Narrowed, row.SmallestRange)
	}
}

// TestVerifySplitFindsDifferences: the split still finds the rows that differ, including
// in the look-up by key (which also times out above 7 keys).
func TestVerifySplitFindsDifferences(t *testing.T) {
	src, tgt := newFake(300, 7), newFake(300, 7)
	tgt.rows[42] = "changed"
	delete(tgt.rows, 100)
	tgt.rows[1000] = "extra"
	for k := 200; k < 230; k++ { // more differing keys than one look-up can hold
		tgt.rows[k] = "changed"
	}
	row := runFake(t, src, tgt, VerifyOptions{ChunkRows: 1000})
	if row.Error != "" {
		t.Fatalf("error: %s", row.Error)
	}
	if row.Missing != 1 || row.Extra != 1 || row.Different != 31 {
		t.Fatalf("missing %d, extra %d, different %d; want 1, 1, 31", row.Missing, row.Extra, row.Different)
	}
}

// TestVerifyOneSlowRowFailsLoud: when even one row takes longer than the limit, the table
// fails with a message that says so; it never passes.
func TestVerifyOneSlowRowFailsLoud(t *testing.T) {
	src, tgt := newFake(20, 0), newFake(20, 0)
	src.slowAll = true // every read times out, even of a single row
	row := runFake(t, src, tgt, VerifyOptions{ChunkRows: 16})
	if row.Status != "error" || row.Converged {
		t.Fatalf("status = %q, want error", row.Status)
	}
	if want := "a single row takes longer"; !strings.Contains(row.Error, want) {
		t.Fatalf("error %q does not say %q", row.Error, want)
	}
}

// TestVerifyGrowsBackAfterSplit: after a slow patch the ranges grow again, so a table
// with a few huge rows is not checked one row at a time from then on.
func TestVerifyGrowsBackAfterSplit(t *testing.T) {
	src, tgt := newFake(2000, 0), newFake(2000, 0)
	src.slowKeys = map[int]bool{5: true} // a range holding key 5 and more than 1 row times out
	row := runFake(t, src, tgt, VerifyOptions{ChunkRows: 256})
	if row.Status != "ok" {
		t.Fatalf("status = %q (%s), want ok", row.Status, row.Error)
	}
	// Without growing back, ~2000 ranges; growing back to 256 keeps it near 2000/256.
	if row.Chunks > 40 {
		t.Fatalf("%d ranges compared; the range size did not grow back after the slow row", row.Chunks)
	}
}

// TestVerifySplitsSlowRangeEnds: finding where a range ends (the key n rows on) times out
// above 40 rows, as on a big table whose rows are scattered on disk. The check must ask
// for nearer ends instead of failing the table (production: options_chain_daily).
func TestVerifySplitsSlowRangeEnds(t *testing.T) {
	src, tgt := newFake(500, 0), newFake(500, 0)
	src.nextKeyMax = 40
	row := runFake(t, src, tgt, VerifyOptions{ChunkRows: 10000})
	if row.Status != "ok" || row.SourceRows != 500 || row.TargetRows != 500 {
		t.Fatalf("status %q (%s), rows %d/%d; want ok with every row compared", row.Status, row.Error, row.SourceRows, row.TargetRows)
	}
	if row.Narrowed == 0 || row.SmallestRange > 40 {
		t.Fatalf("narrowed %d times to %d rows; want range ends cut to 40 rows or fewer", row.Narrowed, row.SmallestRange)
	}
}
