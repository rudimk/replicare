package redis

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	goredis "github.com/redis/go-redis/v9"

	"github.com/rudimk/replicare/internal/engine"
)

// This file decides how a target is written to: with RESTORE, or with ordinary commands
// where the target refuses RESTORE. It is decided by asking, never by configuration or by
// guessing from the kind of server.

// probeKey is the key the probes name. Nothing is ever written to it.
const probeKey = "replicare:write-probe"

// sinkRoute is the decision and, on the commands route, what the target can hold.
type sinkRoute struct {
	commands bool
	caps     commandCaps
	info     engine.WriteRoute
}

// WriteRoute returns the route in use (engine.WriteRouter).
func (s *Sink) WriteRoute(ctx context.Context) (engine.WriteRoute, error) {
	if s.db == nil {
		return engine.WriteRoute{}, errNotConnected
	}
	r, err := s.findRoute(ctx)
	if err != nil {
		return engine.WriteRoute{}, err
	}
	return r.info, nil
}

// OnWriteRouteChange registers the callback for a change while running.
func (s *Sink) OnWriteRouteChange(fn func(engine.WriteRoute)) { s.onRouteChange = fn }

func (s *Sink) findRoute(ctx context.Context) (*sinkRoute, error) {
	if s.route != nil {
		return s.route, nil
	}
	r, err := s.askRoute(ctx)
	if err != nil {
		return nil, err
	}
	s.route = r
	return r, nil
}

// reconsiderRoute asks again after a write was refused, and reports a change.
func (s *Sink) reconsiderRoute(ctx context.Context) (*sinkRoute, error) {
	r, err := s.askRoute(ctx)
	if err != nil {
		return nil, err
	}
	changed := s.route == nil || s.route.commands != r.commands
	s.route = r
	if changed && s.onRouteChange != nil {
		s.onRouteChange(r.info)
	}
	return r, nil
}

func (s *Sink) askRoute(ctx context.Context) (*sinkRoute, error) {
	restore, err := s.db.probeRestore(ctx)
	if err != nil {
		return nil, err
	}
	r := &sinkRoute{info: engine.WriteRoute{Name: engine.RouteRestore, Reason: restore.reason}}
	switch {
	case !restore.refused:
		return r, nil
	case s.cluster:
		// Active-active writes through scripts of its own that call RESTORE.
		r.info.Blocked = "active-active replication writes with RESTORE and has no other way to: allow RESTORE for this user on this node"
		return r, nil
	}
	r.commands = true
	r.info.Name = engine.RouteCommands
	refused, err := s.db.probeCommands(ctx)
	if err != nil {
		return nil, err
	}
	ver, err := serverVersion(ctx, s.db)
	if err != nil {
		return nil, err
	}
	r.caps, r.info.Blocked, r.info.Limits = judgeCommands(refused, ver)
	return r, nil
}

// restoreAnswer is what the target said to a RESTORE it could not have carried out.
type restoreAnswer struct {
	refused bool
	reason  string
}

// probeRestore asks every master whether it takes RESTORE, by sending one with a payload
// that is not a DUMP payload. A server that allows the command rejects the payload,
// whether or not the key exists; one that does not says so instead. Either way nothing is
// written. A single refusing master decides for all: every node must take every key.
func (c *conn) probeRestore(ctx context.Context) (restoreAnswer, error) {
	var mu sync.Mutex
	var refusal, unclear string
	err := c.forEachShard(ctx, func(ctx context.Context, rc goredis.Cmdable) error {
		err := doOn(ctx, rc, "RESTORE", probeKey, 0, "not a DUMP payload")
		mu.Lock()
		defer mu.Unlock()
		var reply goredis.Error
		switch {
		case err == nil:
			unclear = "it accepted a payload it should have rejected"
		case !errors.As(err, &reply):
			return err // no answer: the network, not a decision
		case commandRefused(err):
			refusal = err.Error()
		case !payloadRejected(err):
			unclear = err.Error()
		}
		return nil
	})
	switch {
	case err != nil:
		return restoreAnswer{}, fmt.Errorf("redis: ask the target whether it allows RESTORE: %w", err)
	case refusal != "":
		return restoreAnswer{true, fmt.Sprintf("the target refuses RESTORE (%s)", refusal)}, nil
	case unclear != "":
		return restoreAnswer{false, fmt.Sprintf("the target did not refuse RESTORE, but did not clearly allow it either (%s)", unclear)}, nil
	}
	return restoreAnswer{false, "the target allows RESTORE"}, nil
}

// doOn runs a command on one node's client. goredis.Cmdable has no Do.
func doOn(ctx context.Context, rc goredis.Cmdable, args ...any) error {
	d, ok := rc.(doer)
	if !ok {
		return fmt.Errorf("unexpected client type %T", rc)
	}
	return d.Do(ctx, args...).Err()
}

// payloadRejected reports an answer that proves RESTORE is allowed: the payload was
// looked at, the key exists, the key is outside the user's key pattern (the command
// itself passed), or belongs to another cluster node.
func payloadRejected(err error) bool {
	m := strings.ToLower(err.Error())
	switch errorCode(err) {
	case "BUSYKEY", "MOVED", "ASK", "NOPERM":
		return true
	}
	return strings.Contains(m, "dump payload") || strings.Contains(m, "bad data format")
}

// commandRefused reports whether a server's error means the command itself is not
// available to this user: denied by an ACL, renamed, disabled or never there. Only that
// may change how a target is written to, so the wording is matched narrowly: OOM,
// MISCONF, READONLY and others also say "not allowed" or "disabled", and are temporary.
func commandRefused(err error) bool {
	var reply goredis.Error
	if !errors.As(err, &reply) {
		return false
	}
	// A refused EXEC wraps its reason.
	reason := strings.TrimPrefix(reply.Error(), "EXECABORT Transaction discarded because of: ")
	m := strings.ToLower(reason)
	code, _, _ := strings.Cut(reason, " ")
	switch code {
	case "NOPERM": // as opposed to no permission for the key
		return strings.Contains(m, "permissions to run")
	case "ERR":
	default:
		return false
	}
	if strings.Contains(m, "unknown command") || strings.Contains(m, "unknown subcommand") {
		return true
	}
	for _, temporary := range []string{"memory", "read only", "read-only", "readonly", "replica", "loading"} {
		if strings.Contains(m, temporary) {
			return false
		}
	}
	if !strings.Contains(m, "command") && !strings.Contains(m, "restore") {
		return false
	}
	for _, s := range []string{"disabled", "not allowed", "not permitted", "not supported", "unsupported", "not available", "not enabled"} {
		if strings.Contains(m, s) {
			return true
		}
	}
	return false
}

// The commands the commands route uses. Counters stands for the 7.0+ options of XSETID.
const (
	probeCounters = "XSETID … ENTRIESADDED"
	createGroup   = "XGROUP CREATE"
	createCons    = "XGROUP CREATECONSUMER"
)

var (
	coreCommands   = []string{"MULTI", "EXEC", "DEL", "SET", "RPUSH", "SADD", "ZADD", "HSET", "PEXPIRE"}
	streamCommands = []string{"XADD", "XTRIM", "XSETID", createGroup, "XCLAIM"}
	commandProbes  = map[string][]any{
		"DEL":        {"DEL", probeKey},
		"SET":        {"SET", probeKey, ""},
		"RPUSH":      {"RPUSH", probeKey, ""},
		"SADD":       {"SADD", probeKey, ""},
		"ZADD":       {"ZADD", probeKey, 0, ""},
		"HSET":       {"HSET", probeKey, "", ""},
		"PEXPIRE":    {"PEXPIRE", probeKey, 1},
		"PEXPIREAT":  {"PEXPIREAT", probeKey, 1},
		"HPEXPIREAT": {"HPEXPIREAT", probeKey, 1, "FIELDS", 1, ""},
		"XADD":       {"XADD", probeKey, "0-1", "", ""},
		"XTRIM":      {"XTRIM", probeKey, "MAXLEN", 0},
		"XSETID":     {"XSETID", probeKey, "0-1"},
		createGroup:  {"XGROUP", "CREATE", probeKey, "", "0-0"},
		createCons:   {"XGROUP", "CREATECONSUMER", probeKey, "", ""},
		"XCLAIM":     {"XCLAIM", probeKey, "", "", 0, "0-1"},
		// Before 7.0 XSETID takes exactly two arguments, so this one is refused.
		probeCounters: {"XSETID", probeKey, "0-1", "ENTRIESADDED", 1},
	}
)

// probeCommands asks every master which of the commands it refuses. Each is queued in a
// transaction that is then discarded, so it is checked against the server's command table
// and the user's permissions, and never run.
//
// A command reaching the server outside the transaction would run, so MULTI's own
// permission is settled first, and the rest goes out as one pipeline, without retries, on
// a connection of its own that is closed afterwards.
func (c *conn) probeCommands(ctx context.Context) (map[string]bool, error) {
	names := make([]string, 0, len(commandProbes))
	for name := range commandProbes {
		names = append(names, name)
	}
	slices.Sort(names)
	refused := map[string]bool{}
	var mu sync.Mutex
	err := c.forEachShard(ctx, func(ctx context.Context, rc goredis.Cmdable) error {
		cl, ok := rc.(*goredis.Client)
		if !ok {
			return fmt.Errorf("unexpected client type %T", rc)
		}
		opt := *cl.Options()
		opt.MaxRetries, opt.PoolSize, opt.MinIdleConns = -1, 1, 0
		own := goredis.NewClient(&opt)
		defer func() { _ = own.Close() }()

		note := func(name string, err error) error {
			var reply goredis.Error
			if err != nil && !errors.As(err, &reply) {
				return err
			}
			if commandRefused(err) || (err != nil && strings.Contains(err.Error(), "wrong number of arguments")) {
				mu.Lock()
				refused[name] = true
				mu.Unlock()
			}
			return nil
		}
		// Outside a transaction EXEC only answers that there is none.
		if err := note("EXEC", own.Do(ctx, "EXEC").Err()); err != nil {
			return err
		}
		multi := own.Do(ctx, "MULTI").Err()
		if err := note("MULTI", multi); err != nil || multi != nil {
			return err // without MULTI the rest cannot be asked safely, or used
		}
		_ = own.Do(ctx, "DISCARD").Err()

		pipe := own.Pipeline()
		pipe.Do(ctx, "MULTI")
		cmds := make([]*goredis.Cmd, len(names))
		for i, name := range names {
			cmds[i] = pipe.Do(ctx, commandProbes[name]...)
		}
		pipe.Do(ctx, "DISCARD")
		_, _ = pipe.Exec(ctx)
		for i, name := range names {
			if err := note(name, cmds[i].Err()); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("redis: ask the target which write commands it allows: %w", err)
	}
	return refused, nil
}

// judgeCommands turns the refused commands into what the target can hold.
func judgeCommands(refused map[string]bool, version int) (caps commandCaps, blocked string, limits []string) {
	missing := func(names ...string) []string {
		return slices.DeleteFunc(slices.Clone(names), func(n string) bool { return !refused[n] })
	}
	if m := missing(coreCommands...); len(m) > 0 {
		return caps, fmt.Sprintf("the target refuses RESTORE, and also refuses %s, which writing without RESTORE needs: allow either RESTORE or these for this user", strings.Join(m, ", ")), nil
	}
	if refused["PEXPIREAT"] {
		limits = append(limits, "keys with an expiry when ttl_mode is absttl (PEXPIREAT is refused)")
	}
	caps.fieldExpiry = !refused["HPEXPIREAT"]
	if !caps.fieldExpiry {
		limits = append(limits, "hashes whose fields have their own expiry (HPEXPIREAT is refused or not known)")
	}
	if m := missing(streamCommands...); len(m) > 0 {
		return caps, "", append(limits, fmt.Sprintf("streams (%s refused)", strings.Join(m, ", ")))
	}
	caps.streams = true
	caps.streamCounters = !refused[probeCounters]
	if !caps.streamCounters {
		limits = append(limits, "streams that have had entries deleted or trimmed, when the source is Redis 7.0 or later (the target cannot hold their counters)")
	}
	// Before 6.2 an unknown XGROUP subcommand is only noticed when it runs, hence the version.
	caps.createConsumer = !refused[createCons] && version >= 60200
	if !caps.createConsumer {
		limits = append(limits, "streams with a consumer that has nothing pending (XGROUP CREATECONSUMER is refused or not known)")
	}
	return caps, "", limits
}
