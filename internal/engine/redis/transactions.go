package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// txTimeoutRate is how slowly a batch may move before its connection times out, on top of
// the client's usual 3 seconds. A large key is one long command for the server.
const txTimeoutRate = 4 << 20 // bytes/s

// redirectRetries bounds how often a key whose cluster slot is moving is tried again,
// with a wait that doubles from redirectWait (about three seconds in all).
const (
	redirectRetries = 5
	redirectWait    = 100 * time.Millisecond
)

// runWrites runs each keyWrite's commands, pipelined, on the node owning its key. A
// transaction's error is that key's alone: the others still run. The returned slice
// holds, per write, its error and (for a transaction) EXEC's replies.
//
// The MULTI … EXEC of each key are ordinary pipelined commands rather than go-redis's
// TxPipeline, which would put a whole batch of keys in one transaction (blocking the
// server for all of them at once) or, in a cluster, one per slot.
//
// A key whose slot has moved to another cluster node is tried again there. One whose slot
// is being moved at this moment cannot be created in a transaction until the move is
// over (the cluster has no way to redirect a transaction), so after a few seconds it is
// reported, and the next pass tries it again.
func (c *conn) runWrites(ctx context.Context, writes []keyWrite) []txResult {
	out := make([]txResult, len(writes))
	todo := make([]int, len(writes))
	for i := range writes {
		todo[i] = i
	}
	for attempt := 0; ; attempt++ {
		c.runOnce(ctx, writes, todo, out)
		var moved []int
		for _, i := range todo {
			if redirected(out[i].err) {
				moved = append(moved, i)
			}
		}
		if len(moved) == 0 || c.cluster == nil || attempt == redirectRetries {
			return out
		}
		todo = moved
		c.cluster.ReloadState(ctx)
		select {
		case <-ctx.Done():
			return out
		case <-time.After(redirectWait << attempt):
		}
	}
}

// runOnce runs the writes at the given indexes and records their results in out.
func (c *conn) runOnce(ctx context.Context, writes []keyWrite, todo []int, out []txResult) {
	groups := map[*goredis.Client][]int{}
	for _, i := range todo {
		cl, err := c.owner(ctx, writes[i].key)
		if err != nil {
			out[i] = txResult{err: err}
			continue
		}
		groups[cl] = append(groups[cl], i)
	}
	for cl, idx := range groups {
		size := int64(0)
		for _, i := range idx {
			size += writes[i].size
		}
		timeout := 3*time.Second + time.Duration(size)*time.Second/txTimeoutRate
		pipe := cl.WithTimeout(timeout).Pipeline()
		cmds := make([][]*goredis.Cmd, len(idx))
		for n, i := range idx {
			w := writes[i]
			if w.tx {
				cmds[n] = append(cmds[n], pipe.Do(ctx, "MULTI"))
			}
			for _, args := range w.cmds {
				cmds[n] = append(cmds[n], pipe.Do(ctx, args...))
			}
			if w.tx {
				cmds[n] = append(cmds[n], pipe.Do(ctx, "EXEC"))
			}
		}
		_, _ = pipe.Exec(ctx) // every command carries its own error
		for n, i := range idx {
			out[i] = readTx(cmds[n], writes[i].tx)
		}
	}
}

type txResult struct {
	vals []any
	err  error
}

// readTx reads one key's replies. The first error is the cause: a command refused while
// queuing makes EXEC answer EXECABORT, which says less.
func readTx(cmds []*goredis.Cmd, tx bool) txResult {
	for _, cmd := range cmds {
		if err := cmd.Err(); err != nil && !errors.Is(err, goredis.Nil) {
			return txResult{err: fmt.Errorf("%s: %w", strings.ToUpper(cmd.Name()), err)}
		}
	}
	if !tx {
		return txResult{}
	}
	vals, err := cmds[len(cmds)-1].Slice()
	if err != nil {
		return txResult{err: fmt.Errorf("EXEC: %w", err)}
	}
	if len(vals) != len(cmds)-2 {
		return txResult{err: fmt.Errorf("EXEC: %d replies for %d commands", len(vals), len(cmds)-2)}
	}
	for i, v := range vals {
		if err, ok := v.(error); ok && !errors.Is(err, goredis.Nil) {
			return txResult{err: fmt.Errorf("%s (inside the transaction): %w", strings.ToUpper(cmds[i+1].Name()), err)}
		}
	}
	return txResult{vals: vals}
}

// slotZeroKey is a key in cluster slot 0, which is also the empty key's slot.
const slotZeroKey = "06S"

// owner is the client for the node a key is written on.
func (c *conn) owner(ctx context.Context, key string) (*goredis.Client, error) {
	if c.cluster != nil {
		if key == "" {
			key = slotZeroKey // go-redis answers a random node for the empty key
		}
		cl, err := c.cluster.MasterForKey(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("find the cluster node for the key: %w", err)
		}
		return cl, nil
	}
	cl, ok := c.uc.(*goredis.Client)
	if !ok {
		return nil, fmt.Errorf("unexpected client type %T", c.uc)
	}
	return cl, nil
}

// redirected reports whether the cluster has moved, or is moving, the key's slot.
func redirected(err error) bool {
	if err == nil {
		return false
	}
	var re goredis.Error
	if !errors.As(err, &re) {
		return false
	}
	switch errorCode(re) {
	case "MOVED", "ASK", "TRYAGAIN":
		return true
	}
	return false
}

// errorCode is a server error's leading code: "NOPERM", "OOM", "ERR", …
func errorCode(err error) string {
	code, _, _ := strings.Cut(err.Error(), " ")
	return code
}
