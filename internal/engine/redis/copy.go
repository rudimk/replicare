package redis

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/rudimk/replicare/internal/engine"
)

// RM4 — value-faithful initial copy. Redis has no ordered key space to chunk
// against and no text COPY, so the neutral copy contract is overloaded:
//
//   - PlanChunks returns ONE opaque chunk per unit (the whole keyspace). The
//     neutral pool parallelizes ACROSS units/tables; Redis has a single unit, so
//     the intra-unit parallelism lives INSIDE CopyChunk (per-shard SCAN fan-out).
//   - CopyChunk SCANs every master, DUMP+PTTLs each selected key, and writes the
//     private binary framing (framing.go) into the copy pipe.
//   - BulkLoad reads that framing and pipelines RESTORE ... REPLACE, value-faithful
//     (never reconstructed; CLAUDE.md §1.7). TTL is relative by default.
//   - DeleteRange / keyset Watermark are no-ops (redis-plan §0.5): a Redis unit
//     checkpoints coarsely, and a restart re-SCANs from cursor 0 (RESTORE REPLACE
//     is idempotent).

// defaultScanCount is the SCAN COUNT hint when the config leaves scan_count unset.
const defaultScanCount = 512

// copyTuning is the per-copy knob set resolved from ConnConfig.Params (rc_-prefixed,
// RM0.5). Kept tiny and value-typed so CopyChunk/BulkLoad stay pure.
type copyTuning struct {
	scanCount    int64
	types        []string
	bigKeyWarn   int64 // MEMORY USAGE warn threshold (0 = off)
	bigKeyRefuse int64 // MEMORY USAGE refuse threshold (0 = off)
	absTTL       bool
}

func tuningFromParams(p map[string]string) copyTuning {
	t := copyTuning{scanCount: defaultScanCount}
	if v := p[paramScanCount]; v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			t.scanCount = n
		}
	}
	if v := p[paramTypes]; v != "" {
		t.types = splitCSV(v)
	}
	t.bigKeyWarn = parseInt64(p[paramBigKeyWarn])
	t.bigKeyRefuse = parseInt64(p[paramBigKeyRefuse])
	t.absTTL = p[paramTTLMode] == "absttl"
	return t
}

func parseInt64(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

// PlanChunks returns the single opaque chunk covering a Redis unit. The keyset
// Lo/Method are meaningless for Redis (no ordered key space), so the chunk is just
// the unit ref; intra-unit parallelism happens inside CopyChunk (redis-plan §0.5).
func (s *Source) PlanChunks(_ context.Context, t engine.TableRef, _ engine.ChunkOptions) ([]engine.Chunk, error) {
	return []engine.Chunk{{Table: t}}, nil
}

// CopyChunk streams the unit's entire keyspace as the binary DUMP framing. It
// fans SCAN out across shard masters (concurrent, per redis-plan §0.5) into one
// serialized writer. Keys not matching the sync selection are skipped; a key that
// expires mid-scan (nil DUMP / PTTL -2) is skipped; a key over the big-key refuse
// cap fails loud.
func (s *Source) CopyChunk(ctx context.Context, _ engine.Chunk, w io.Writer) error {
	if s.db == nil {
		return errNotConnected
	}
	tun := tuningFromParams(s.cfg.Params)
	if len(tun.types) > 0 {
		ver, err := serverVersion(ctx, s.db)
		if err != nil {
			return err
		}
		if ver < 60000 {
			return fmt.Errorf("redis: selection type filter requires Redis 6.0+ (source is %d); remove redis.types", ver)
		}
	}
	sw := newSyncWriter(w)
	return s.db.forEachShard(ctx, func(ctx context.Context, rc goredis.Cmdable) error {
		return s.scanShard(ctx, rc, sw, tun)
	})
}

// scanShard SCANs one master and frames every selected key. When a TYPE filter is
// configured it runs one server-side SCAN ... TYPE pass per type (6.0+); otherwise
// one plain SCAN pass filtered client-side by the key-glob selection.
func (s *Source) scanShard(ctx context.Context, rc goredis.Cmdable, sw *syncWriter, tun copyTuning) error {
	var nowMillis int64
	if tun.absTTL {
		now, err := rc.Time(ctx).Result()
		if err != nil {
			return fmt.Errorf("redis: TIME (absttl base): %w", err)
		}
		nowMillis = now.UnixMilli()
	}
	types := tun.types
	if len(types) == 0 {
		types = []string{""} // one untyped pass
	}
	for _, typ := range types {
		var cursor uint64
		for {
			var (
				keys []string
				err  error
			)
			if typ == "" {
				keys, cursor, err = rc.Scan(ctx, cursor, "", tun.scanCount).Result()
			} else {
				keys, cursor, err = rc.ScanType(ctx, cursor, "", tun.scanCount, typ).Result()
			}
			if err != nil {
				return fmt.Errorf("redis: SCAN: %w", err)
			}
			if err := s.frameKeys(ctx, rc, sw, tun, s.sel, keys, nowMillis); err != nil {
				return err
			}
			if cursor == 0 {
				break
			}
		}
	}
	return nil
}

// frameKeys DUMP+PTTLs a batch of scanned keys in one pipeline and writes the
// selected, still-present ones into the framing.
func (s *Source) frameKeys(ctx context.Context, rc goredis.Cmdable, sw *syncWriter, tun copyTuning, sel *selection, keys []string, nowMillis int64) error {
	// Client-side selection: exclude-wins key-glob match (redis-plan §0.5).
	sifted := keys[:0:0]
	for _, k := range keys {
		if sel == nil || sel.match(k) {
			sifted = append(sifted, k)
		}
	}
	if len(sifted) == 0 {
		return nil
	}

	measure := tun.bigKeyWarn > 0 || tun.bigKeyRefuse > 0
	read := readPipelined
	if s.atomicReads.Load() {
		read = s.readAtomically
	}
	reads, err := read(ctx, rc, sifted, measure)
	if err != nil {
		return err
	}
	for i, k := range sifted {
		r := reads[i]
		if r.gone {
			continue // expired/deleted between SCAN and DUMP — skip (reconciled later)
		}
		if tun.bigKeyRefuse > 0 && r.memory >= tun.bigKeyRefuse {
			return fmt.Errorf("redis: key %q is %d bytes, over the big_key_refuse_bytes cap (%d): refusing to copy (redis-plan §0.5)", k, r.memory, tun.bigKeyRefuse)
		}
		if tun.bigKeyWarn > 0 && r.memory >= tun.bigKeyWarn {
			slog.Warn("redis big key",
				slog.String("event", "redis.big_key"),
				slog.String("key", k),
				slog.Int64("bytes", r.memory),
				slog.Int64("warn_bytes", tun.bigKeyWarn))
		}
		ttl, flags := restoreTTL(r.pttl, tun.absTTL, nowMillis)
		if err := sw.write(record{key: []byte(k), ttl: ttl, flags: flags, dump: []byte(r.dump)}); err != nil {
			return err
		}
	}
	return nil
}

// keyRead is one key as read from the source. memory is 0 when it was not asked for, or
// the source does not permit MEMORY USAGE.
type keyRead struct {
	dump   string
	pttl   time.Duration
	memory int64
	gone   bool
}

// readPipelined reads the keys with one ordinary pipeline. A key's value and expiry are
// two commands, so a write landing between them can pair an old value with a new expiry
// until the next pass.
func readPipelined(ctx context.Context, rc goredis.Cmdable, keys []string, measure bool) ([]keyRead, error) {
	pipe := rc.Pipeline()
	dumps := make([]*goredis.StringCmd, len(keys))
	pttls := make([]*goredis.DurationCmd, len(keys))
	mems := make([]*goredis.IntCmd, len(keys))
	for i, k := range keys {
		dumps[i] = pipe.Dump(ctx, k)
		pttls[i] = pipe.PTTL(ctx, k)
		if measure {
			mems[i] = pipe.MemoryUsage(ctx, k)
		}
	}
	// A pipeline "error" is non-nil when ANY command failed; per-command errors
	// (e.g. redis.Nil for a vanished key) are inspected individually below.
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
		return nil, fmt.Errorf("redis: DUMP/PTTL pipeline: %w", err)
	}
	out := make([]keyRead, len(keys))
	for i, k := range keys {
		payload, err := dumps[i].Result()
		if err != nil && !errors.Is(err, goredis.Nil) {
			return nil, fmt.Errorf("redis: DUMP %q: %w", k, err)
		}
		out[i] = keyRead{dump: payload, pttl: pttls[i].Val(), gone: err != nil || pttls[i].Val() == time.Duration(-2)}
		if measure {
			out[i].memory = mems[i].Val()
		}
	}
	return out, nil
}

// readAtomically reads each key's value and expiry in a transaction of its own.
func (s *Source) readAtomically(ctx context.Context, _ goredis.Cmdable, keys []string, measure bool) ([]keyRead, error) {
	txs := make([]keyWrite, len(keys))
	for i, k := range keys {
		txs[i] = keyWrite{key: k, tx: true, cmds: [][]any{{"DUMP", k}, {"PTTL", k}}}
		if measure {
			txs[i].cmds = append(txs[i].cmds, []any{"MEMORY", "USAGE", k})
		}
	}
	out := make([]keyRead, len(keys))
	for i, res := range s.db.runWrites(ctx, txs) {
		if res.err != nil {
			return nil, fmt.Errorf("redis: read %q in a transaction: %w", keys[i], res.err)
		}
		dump, ok := res.vals[0].(string)
		ms, _ := res.vals[1].(int64)
		out[i] = keyRead{dump: dump, pttl: time.Duration(ms), gone: !ok || ms == -2}
		if ms > 0 {
			out[i].pttl = time.Duration(ms) * time.Millisecond
		}
		if measure {
			out[i].memory, _ = res.vals[2].(int64)
		}
	}
	return out, nil
}

// ReadKeysAtomically makes every later read of a key take its value and expiry together,
// if the source permits transactions (engine.AtomicKeyReader).
func (s *Source) ReadKeysAtomically(ctx context.Context) error {
	if s.db == nil {
		return errNotConnected
	}
	if s.cluster || s.atomicReads.Load() {
		return nil
	}
	err := s.db.forEachShard(ctx, func(ctx context.Context, rc goredis.Cmdable) error {
		_, err := rc.Pipelined(ctx, func(p goredis.Pipeliner) error {
			p.Do(ctx, "MULTI")
			p.Do(ctx, "EXEC")
			return nil
		})
		return err
	})
	switch {
	case err == nil:
		s.atomicReads.Store(true)
	case commandRefused(err):
		slog.Info("redis: the source does not permit MULTI/EXEC, so a key's value and expiry are read one after the other; a write landing between them is corrected on the next pass",
			slog.String("event", "redis.plain_reads"))
	default:
		return fmt.Errorf("redis: check whether the source permits transactions: %w", err)
	}
	return nil
}

// restoreTTL maps a source PTTL to the framed (ttl, flags): relative ms by default
// (0 = no expiry), or an absolute unix-ms when absttl is enabled and the key has an
// expiry. -1 (no expiry) always frames as relative 0 (redis-plan §0.5).
func restoreTTL(pttl time.Duration, absTTL bool, nowMillis int64) (int64, uint8) {
	if pttl == time.Duration(-1) || pttl < 0 {
		return 0, 0 // no expiry
	}
	ms := pttl.Milliseconds()
	if ms <= 0 {
		ms = 1 // sub-ms remaining: keep it briefly alive rather than persisting forever
	}
	if absTTL {
		return nowMillis + ms, flagAbsTTL
	}
	return ms, 0
}
