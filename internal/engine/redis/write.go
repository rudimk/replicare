package redis

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"

	goredis "github.com/redis/go-redis/v9"
)

const (
	// restoreBatch bounds how many keys are written per pipelined round trip.
	restoreBatch = 256
	// commandBatchBytes also bounds a batch on the commands route, where every value is
	// decoded and sent again: a batch is cut once its payloads reach this size.
	commandBatchBytes = 8 << 20
	// maxNamedKeys caps how many keys an error or a series of warnings names.
	maxNamedKeys = 20
)

// writeStream reads the DUMP framing and writes each record to the target, in batches,
// by the route the target allows. A key that cannot be written stops the pass with an
// error naming it; it is never skipped silently (CLAUDE.md §1.7). When staged is
// non-nil each written key is recorded there, so a later DeleteAbsent in the same
// ApplyTx knows which keys were upserted this pass.
func (s *Sink) writeStream(ctx context.Context, r io.Reader, staged map[string]bool) (int64, error) {
	route, err := s.findRoute(ctx)
	if err != nil {
		return 0, err
	}
	var total int64
	recs := make([]record, 0, restoreBatch)
	size := 0
	flush := func() error {
		if len(recs) == 0 {
			return nil
		}
		for _, rec := range recs {
			if staged != nil {
				staged[string(rec.key)] = true
			}
		}
		var err error
		if !route.commands {
			err = s.restoreBatch(ctx, recs)
			// The target may start refusing RESTORE while we run (an ACL change, a
			// failover to a differently configured node). Ask again, and carry on with
			// this same batch if it now needs the other route.
			if err != nil && !s.cluster && commandRefused(err) {
				if now, perr := s.reconsiderRoute(ctx); perr == nil && now.commands {
					route, err = now, nil
				}
			}
		}
		if err == nil && route.commands {
			err = s.rebuildBatch(ctx, recs, route.caps)
		}
		if err != nil {
			return err
		}
		total += int64(len(recs))
		recs, size = recs[:0], 0
		return nil
	}

	for {
		rec, err := readRecord(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			return total, err
		}
		recs = append(recs, rec)
		size += len(rec.dump)
		if len(recs) >= restoreBatch || (route.commands && size >= commandBatchBytes) {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	return total, flush()
}

// restoreBatch writes the records with RESTORE … REPLACE in one pipeline. In cluster
// mode the routing client dispatches each to the key's owning shard.
func (s *Sink) restoreBatch(ctx context.Context, recs []record) error {
	pipe := s.db.pipeline()
	cmds := make([]*goredis.Cmd, len(recs))
	for i, rec := range recs {
		args := []any{"RESTORE", string(rec.key), rec.ttl, string(rec.dump), "REPLACE"}
		if rec.flags&flagAbsTTL != 0 {
			args = append(args, "ABSTTL")
		}
		cmds[i] = pipe.Do(ctx, args...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		for i, c := range cmds {
			if e := c.Err(); e != nil {
				return fmt.Errorf("redis: RESTORE %q: %w", string(recs[i].key), e)
			}
		}
		return fmt.Errorf("redis: RESTORE pipeline: %w", err)
	}
	return nil
}

// rebuildBatch writes the records with ordinary commands. Every key that can be written
// is, before the ones that cannot are reported: one such key must not hold back the rest
// of its batch on every pass.
func (s *Sink) rebuildBatch(ctx context.Context, recs []record, caps commandCaps) error {
	var failed []string
	var first error
	fail := func(key string, err error) {
		if first == nil {
			first = err
		}
		if len(failed) < maxNamedKeys {
			failed = append(failed, fmt.Sprintf("%q: %v", key, err))
		} else if len(failed) == maxNamedKeys {
			failed = append(failed, "and more")
		}
	}

	writes := make([]keyWrite, 0, len(recs))
	seen := make(map[string]int, len(recs))
	for _, rec := range recs {
		key := string(rec.key)
		v, err := decodeDump(rec.dump)
		if err == nil {
			var w keyWrite
			if w, err = rebuildKey(key, v, rec.ttl, rec.flags&flagAbsTTL != 0, caps); err == nil {
				s.warnConsumers(key, v)
				// SCAN may return a key twice; the later read wins. Both going out at
				// once would be harmless, but there is no point.
				if at, dup := seen[key]; dup {
					writes[at] = w
				} else {
					seen[key] = len(writes)
					writes = append(writes, w)
				}
			}
		}
		if err != nil {
			fail(key, err)
		}
	}
	for i, res := range s.db.runWrites(ctx, writes) {
		if res.err != nil {
			fail(writes[i].key, res.err)
		}
	}
	if first == nil {
		return nil
	}
	return &rebuildError{msg: "redis: write without RESTORE: " + strings.Join(failed, "; "), first: first}
}

// rebuildError names every failed key of a batch and unwraps to the first cause.
type rebuildError struct {
	msg   string
	first error
}

func (e *rebuildError) Error() string { return e.msg }
func (e *rebuildError) Unwrap() error { return e.first }

// warnConsumers says once per stream that its consumers' idle times are not carried
// over: no command can set when a consumer was last seen.
func (s *Sink) warnConsumers(key string, v *keyValue) {
	if v.kind != kindStream || s.warnedConsumers[key] || len(s.warnedConsumers) >= maxNamedKeys {
		return
	}
	for _, g := range v.stream.groups {
		if len(g.consumers) == 0 {
			continue
		}
		if s.warnedConsumers == nil {
			s.warnedConsumers = map[string]bool{}
		}
		s.warnedConsumers[key] = true
		slog.Warn("redis: a stream's consumers are written with everything but their idle / inactive times, which restart on the target: no command can set them",
			slog.String("event", "redis.consumer_times"), slog.String("key", key))
		if len(s.warnedConsumers) == maxNamedKeys {
			slog.Warn("redis: more streams may have consumers; not naming further ones",
				slog.String("event", "redis.consumer_times"))
		}
		return
	}
}
