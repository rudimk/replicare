package redis

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/rudimk/replicare/internal/engine"
)

// These tests write to targets that refuse RESTORE. Each server in the standalone
// harness is used as source and as target, so every payload layout meets every write
// path, and wherever the target could also have taken the payload itself, the key our
// commands build is compared with the one RESTORE builds from the same payload.

const (
	noRestoreUser = "rc_norestore"
	testPassword  = "rc_test_only"
)

// routeServers is the standalone servers to test between, "host:port" comma-separated.
func routeServers() []string {
	return strings.Split(env("RC_REDIS_ROUTE_SERVERS", "127.0.0.1:6390,127.0.0.1:6391,127.0.0.1:6392,127.0.0.1:6393,127.0.0.1:6394"), ",")
}

func cfgFor(addr string, db int) engine.ConnConfig {
	host, port, _ := strings.Cut(addr, ":")
	p, _ := strconv.Atoi(port)
	return engine.ConnConfig{Host: host, Port: p, Database: strconv.Itoa(db), TLS: engine.TLSDisable, Params: map[string]string{}}
}

// denyRestore creates a user on the server that may do everything but RESTORE. False
// when the server has no ACLs (before 6.0).
func denyRestore(t *testing.T, ctx context.Context, db goredis.Cmdable, extra ...any) bool {
	t.Helper()
	args := append([]any{"ACL", "SETUSER", noRestoreUser, "reset", "on", ">" + testPassword, "~*", "&*", "+@all", "-restore"}, extra...)
	err := doOn(ctx, db, args...)
	if err != nil && strings.Contains(err.Error(), "unknown command") {
		return false
	}
	must(t, err)
	return true
}

func asNoRestore(c engine.ConnConfig) engine.ConnConfig {
	c.User, c.Password = noRestoreUser, testPassword
	return c
}

// fixture is a key to seed, and the features it needs on a server.
type fixture struct {
	key  string
	need string // "", "stream", "groups62", "fieldttl"
	cmds [][]any
}

func randomBytes(r *rand.Rand, n int) string {
	b := make([]byte, n)
	r.Read(b)
	return string(b)
}

func fixtures() []fixture {
	r := rand.New(rand.NewSource(7))
	allBytes := make([]byte, 256)
	for i := range allBytes {
		allBytes[i] = byte(i)
	}
	bin := string(allBytes)
	f := []fixture{
		{key: "str:plain", cmds: [][]any{{"SET", "", "hello"}}},
		{key: "str:empty", cmds: [][]any{{"SET", "", ""}}},
		{key: "str:binary", cmds: [][]any{{"SET", "", bin}}},
		{key: "str:random", cmds: [][]any{{"SET", "", randomBytes(r, 100_000)}}},
		{key: "str:compressible", cmds: [][]any{{"SET", "", strings.Repeat("abcabcab\x00\xff", 5000)}}},
		{key: "str:zeros", cmds: [][]any{{"SET", "", strings.Repeat("\x00", 70_000)}}},
		{key: "str:bitmap", cmds: [][]any{{"SETBIT", "", 100_000, 1}}},
		{key: "str:hll", cmds: [][]any{{"PFADD", "", "a", "b", "c"}}},
		{key: "str:ttl", cmds: [][]any{{"SET", "", "x", "PX", 3_600_000}}},
		{key: "bin\x00key\xff\r\n{x} é", cmds: [][]any{{"SET", "", "binary key"}}},
		{key: "", cmds: [][]any{{"SET", "", "empty key name"}}},
		{key: "set:int", cmds: [][]any{{"SADD", "", 1, -2, 70000, -5_000_000_000}}},
		{key: "set:int16", cmds: [][]any{{"SADD", "", 1, -2, 300}}},
		{key: "set:int32", cmds: [][]any{{"SADD", "", 1, -70000}}},
		{key: "set:small", cmds: [][]any{{"SADD", "", "a", bin, "", "7", "007", "-0"}}},
		{key: "set:ttl", cmds: [][]any{{"SADD", "", "a"}, {"PEXPIRE", "", 3_600_000}}},
		{key: "zset:small", cmds: [][]any{{"ZADD", "", 1, "one", -1.5, bin, "+inf", "top", "-inf", "bottom", 0.1, "tenth", 3, ""}}},
		{key: "hash:small", cmds: [][]any{{"HSET", "", "f", "v", bin, bin, "", "", "n", 12345678901, "neg", -129}}},
		// Small enough for the servers' packed encodings, which the ones above are not.
		{key: "zset:packed", cmds: [][]any{{"ZADD", "", 1, "one", -1.5, "\x00\xff", "+inf", "top", "-inf", "bottom", 0.1, "tenth", 3, "", 1e300, "7", 40000, "-300"}}},
		{key: "hash:packed", cmds: [][]any{{"HSET", "", "f", "v", "\x00\xff", "\r\n", "", "", "n", 12345678901, "neg", -129, "12", 40000, "s", strings.Repeat("s", 64)}}},
		{key: "set:packed", cmds: [][]any{{"SADD", "", "a", "\x00\xff", "", "7", "007", "-0", "-70000"}}},
		{key: "list:small", cmds: [][]any{{"RPUSH", "", "a", "", "a", bin, 1, -1, 127, 128, -4096, 4095, 40000, -9_000_000, 3_000_000_000, math.MinInt64, math.MaxInt64, "12", "13", "0", "+5", " 5", "05"}}},
		{key: "list:bigitem", cmds: [][]any{{"RPUSH", "", "head", randomBytes(r, 200_000), strings.Repeat("z", 100_000), "tail"}}},
	}
	// Listpack back-lengths change width at these entry sizes.
	edge := []any{"RPUSH", ""}
	for _, n := range []int{60, 61, 62, 63, 64, 65, 120, 124, 125, 126, 127, 128, 129, 250, 253, 254, 255, 4094, 4095, 4096, 4097, 16376, 16377, 16378, 16379, 16380, 16381, 16382, 16383, 16384, 16385} {
		edge = append(edge, randomBytes(r, n))
	}
	f = append(f, fixture{key: "list:edges", cmds: [][]any{edge}})
	big := func(cmd string, per func(i int) []any) [][]any {
		var out [][]any
		for from := 0; from < 5000; from += 500 {
			c := []any{cmd, ""}
			for i := from; i < from+500; i++ {
				c = append(c, per(i)...)
			}
			out = append(out, c)
		}
		return out
	}
	f = append(f,
		fixture{key: "list:big", cmds: big("RPUSH", func(i int) []any { return []any{fmt.Sprintf("item-%d", i)} })},
		fixture{key: "set:big", cmds: big("SADD", func(i int) []any { return []any{fmt.Sprintf("m\x00%d", i)} })},
		fixture{key: "set:bigint", cmds: big("SADD", func(i int) []any { return []any{i * 1_000_003} })},
		fixture{key: "hash:big", cmds: big("HSET", func(i int) []any { return []any{fmt.Sprintf("f%d", i), strings.Repeat("v", i%200)} })},
		fixture{key: "zset:big", cmds: big("ZADD", func(i int) []any {
			return []any{strconv.FormatFloat(math.Float64frombits(r.Uint64()&^(1<<62)), 'g', -1, 64), fmt.Sprintf("z%d", i)}
		})},
		fixture{key: "zset:bigedge", cmds: append(big("ZADD", func(i int) []any { return []any{i, fmt.Sprintf("z%d", i)} }),
			[]any{"ZADD", "", "+inf", "a", "-inf", "b", "1.7976931348623157e308", "c", "4.9406564584124654e-324", "d", "0.30000000000000004", "e", "9007199254740993", "f"})},
	)
	xadd := func(ids ...string) (out [][]any) {
		for i, id := range ids {
			out = append(out, []any{"XADD", "", id, "f", fmt.Sprintf("v%d", i), bin, bin})
		}
		return out
	}
	st := func(key, need string, parts ...[][]any) {
		var cmds [][]any
		for _, p := range parts {
			cmds = append(cmds, p...)
		}
		f = append(f, fixture{key: key, need: need, cmds: cmds})
	}
	deliver := func(group, consumer string, n int) [][]any {
		return [][]any{{"XREADGROUP", "GROUP", group, consumer, "COUNT", n, "STREAMS", "", ">"}}
	}
	st("stream:plain", "stream", xadd("1-1", "1-2", "5-0", "1700000000000-3"))
	st("stream:fields", "stream", [][]any{{"XADD", "", "1-1", "a", "1", "b", "2"}, {"XADD", "", "2-1", "a", "1", "b", "2"}, {"XADD", "", "3-1", "c", "", "c", "dup"}, {"XADD", "", "4-1", "a", "-9", "b", "x"}})
	st("stream:ttl", "stream", xadd("1-1"), [][]any{{"PEXPIRE", "", 3_600_000}})
	st("stream:empty", "stream", [][]any{{"XGROUP", "CREATE", "", "g", "$", "MKSTREAM"}})
	st("stream:emptied", "stream", xadd("1-1", "2-1"), [][]any{{"XDEL", "", "1-1", "2-1"}})
	st("stream:deleted", "stream", xadd("1-1", "2-1", "3-1", "4-1"), [][]any{{"XDEL", "", "2-1", "4-1"}})
	st("stream:trimmed", "stream", xadd("1-1", "2-1", "3-1", "4-1"), [][]any{{"XTRIM", "", "MAXLEN", 2}})
	st("stream:setid", "stream", xadd("1-1"), [][]any{{"XSETID", "", "99-5"}})
	st("stream:groups", "stream", xadd("1-1", "2-1", "3-1", "4-1", "5-1", "6-1"),
		[][]any{{"XGROUP", "CREATE", "", "g1", "0"}, {"XGROUP", "CREATE", "", bin, "3-1"}, {"XGROUP", "CREATE", "", "untouched", "$"}},
		deliver("g1", "alice", 2), deliver("g1", bin, 2), deliver(bin, "carol", 5),
		[][]any{{"XACK", "", "g1", "1-1"}, {"XCLAIM", "", "g1", "bob", 0, "2-1", "3-1", "TIME", 1_600_000_000_123, "RETRYCOUNT", 9}})
	// Pending entries whose message is gone: at the head, in the middle, all of them.
	st("stream:pendinghead", "stream", xadd("1-1", "2-1", "3-1", "4-1"), [][]any{{"XGROUP", "CREATE", "", "g", "0"}}, deliver("g", "c", 3), [][]any{{"XTRIM", "", "MAXLEN", 2}})
	st("stream:pendingmid", "stream", xadd("1-1", "2-1", "3-1", "4-1"), [][]any{{"XGROUP", "CREATE", "", "g", "0"}}, deliver("g", "c", 4), [][]any{{"XDEL", "", "2-1", "3-1"}})
	st("stream:pendingboth", "stream", xadd("1-1", "2-1", "3-1", "4-1", "5-1"), [][]any{{"XGROUP", "CREATE", "", "g", "0"}}, deliver("g", "c", 5), [][]any{{"XDEL", "", "4-1"}, {"XTRIM", "", "MAXLEN", 2}})
	st("stream:pendingtail", "stream", xadd("1-1", "2-1", "3-1"), [][]any{{"XGROUP", "CREATE", "", "g", "0"}}, deliver("g", "c", 3), [][]any{{"XDEL", "", "3-1"}})
	st("stream:pendingall", "stream", xadd("1-1", "2-1"), [][]any{{"XGROUP", "CREATE", "", "g", "0"}}, deliver("g", "c", 2), [][]any{{"XTRIM", "", "MAXLEN", 0}})
	st("stream:idleconsumer", "groups62", xadd("1-1"), [][]any{{"XGROUP", "CREATE", "", "g", "0"}, {"XGROUP", "CREATECONSUMER", "", "g", "idle"}})
	var many [][]any
	for i := 1; i <= 3000; i++ {
		many = append(many, []any{"XADD", "", fmt.Sprintf("%d-%d", i, i%3), "seq", i, "body", strings.Repeat("b", i%60)})
	}
	st("stream:many", "stream", many, [][]any{{"XDEL", "", "50-2", "1500-0"}, {"XGROUP", "CREATE", "", "g", "0"}}, deliver("g", "c", 2500))
	soon := time.Now().Add(time.Hour).UnixMilli()
	f = append(f,
		fixture{key: "hash:fieldttl", need: "fieldttl", cmds: [][]any{{"HSET", "", "a", 1, "b", 2, bin, bin, "keep", "x"},
			{"HPEXPIREAT", "", soon, "FIELDS", 2, "a", bin}, {"HPEXPIREAT", "", soon + 5000, "FIELDS", 1, "b"}, {"PEXPIRE", "", 7_200_000}}},
		fixture{key: "hash:packedfieldttl", need: "fieldttl", cmds: [][]any{{"HSET", "", "a", 1, "b", 2, "\x00\xff", "\r\n", "keep", "x"},
			{"HPEXPIREAT", "", soon, "FIELDS", 2, "a", "\x00\xff"}, {"HPEXPIREAT", "", soon + 5000, "FIELDS", 1, "b"}}},
		fixture{key: "hash:bigfieldttl", need: "fieldttl", cmds: append(big("HSET", func(i int) []any { return []any{fmt.Sprintf("f%d", i), i} }),
			[]any{"HPEXPIREAT", "", soon, "FIELDS", 3, "f1", "f2", "f4999"}, []any{"HPEXPIREAT", "", soon + 77, "FIELDS", 1, "f9"})},
	)
	return f
}

// seedFixtures writes the fixtures the server can hold and returns their keys.
func seedFixtures(t *testing.T, ctx context.Context, c *conn) []string {
	t.Helper()
	version, fork := identify(t, ctx, c)
	can := map[string]bool{
		"": true, "stream": version >= 50000, "groups62": version >= 60200,
		"fieldttl": version >= 70400 || (fork == forkValkey && doOn(ctx, c.uc, "HPEXPIREAT", "nokey", 1, "FIELDS", 1, "f") == nil),
	}
	var keys []string
	for _, f := range fixtures() {
		if !can[f.need] {
			continue
		}
		node, err := c.owner(ctx, f.key)
		must(t, err)
		pipe := node.Pipeline()
		for _, cmd := range f.cmds {
			args := append([]any(nil), cmd...)
			// "" in the key's place stands for the key. XGROUP and XREADGROUP hold it elsewhere.
			at := 1
			switch args[0] {
			case "XGROUP":
				at = 2
			case "XREADGROUP":
				at = len(args) - 2
			}
			args[at] = f.key
			pipe.Do(ctx, args...)
		}
		if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
			t.Fatalf("seed %q: %v", f.key, err)
		}
		keys = append(keys, f.key)
	}
	return keys
}

// keyState reads everything a client can see of a key, in a comparable form. Only a
// consumer's idle/inactive times are left out: no command can set them.
func keyState(t *testing.T, ctx context.Context, db goredis.UniversalClient, key string) map[string]any {
	t.Helper()
	do := func(args ...any) any {
		v, err := db.Do(ctx, args...).Result()
		if err != nil && !errors.Is(err, goredis.Nil) {
			t.Fatalf("%v: %v", args[0], err)
		}
		return v
	}
	out := map[string]any{"type": do("TYPE", key)}
	if ttl := do("PTTL", key).(int64); ttl >= 0 {
		out["ttl"] = time.Duration(ttl) * time.Millisecond
	}
	switch out["type"] {
	case "string":
		out["value"] = do("GET", key)
	case "list":
		out["value"] = do("LRANGE", key, 0, -1)
	case "set":
		m := db.SMembers(ctx, key).Val()
		sort.Strings(m)
		out["value"] = m
	case "zset":
		z := map[string]uint64{}
		for _, e := range db.ZRangeWithScores(ctx, key, 0, -1).Val() {
			z[e.Member.(string)] = math.Float64bits(e.Score)
		}
		out["value"] = z
	case "hash":
		h := db.HGetAll(ctx, key).Val()
		out["value"] = h
		names := []any{}
		for f := range h {
			names = append(names, f)
		}
		exp := map[string]int64{}
		// An error means the server has no field expiry.
		times, _ := db.Do(ctx, append([]any{"HPEXPIRETIME", key, "FIELDS", len(names)}, names...)...).Int64Slice()
		for i, at := range times {
			if at > 0 {
				exp[names[i].(string)] = at
			}
		}
		out["fields"] = exp
	case "stream":
		out["value"] = do("XRANGE", key, "-", "+")
		out["info"] = stripTimes(do("XINFO", "STREAM", key))
		if full, err := db.Do(ctx, "XINFO", "STREAM", key, "FULL", "COUNT", 0).Result(); err == nil {
			out["full"] = stripTimes(full)
		}
	}
	return out
}

// stripTimes drops what legitimately differs: consumers' times, and the stream's node
// layout in memory (which is not data, and depends on the order entries were added).
func stripTimes(v any) any {
	return stripFields(v, map[string]bool{"seen-time": true, "active-time": true, "idle": true, "inactive": true,
		"radix-tree-keys": true, "radix-tree-nodes": true})
}

func dropField(state map[string]any, name string) {
	for _, k := range []string{"info", "full"} {
		if state[k] != nil {
			state[k] = stripFields(state[k], map[string]bool{name: true})
		}
	}
}

func stripFields(v any, drop map[string]bool) any {
	switch v := v.(type) {
	case []any:
		out := make([]any, 0, len(v))
		for i := 0; i < len(v); i++ {
			if s, ok := v[i].(string); ok && drop[s] && i+1 < len(v) {
				i++
				continue
			}
			out = append(out, stripFields(v[i], drop))
		}
		return out
	case map[any]any:
		out := map[any]any{}
		for k, e := range v {
			if s, ok := k.(string); ok && drop[s] {
				continue
			}
			out[k] = stripFields(e, drop)
		}
		return out
	}
	return v
}

// diffState describes how two states differ ("" = they do not), allowing the seconds a
// test takes between two TTL readings.
func diffState(a, b map[string]any) string {
	var d []string
	for _, k := range []string{"type", "ttl", "value", "fields", "info", "full"} {
		x, y := a[k], b[k]
		if k == "ttl" && x != nil && y != nil {
			if delta := x.(time.Duration) - y.(time.Duration); delta < -20*time.Second || delta > 20*time.Second {
				d = append(d, fmt.Sprintf("ttl %v vs %v", x, y))
			}
			continue
		}
		if (k == "fields" || k == "info" || k == "full") && (x == nil || y == nil) {
			continue // one of the two servers cannot report it
		}
		if !reflect.DeepEqual(x, y) {
			d = append(d, fmt.Sprintf("%s:\n  %.1500q\n  %.1500q", k, fmt.Sprint(x), fmt.Sprint(y)))
		}
	}
	return strings.Join(d, "\n")
}

func openTest(t *testing.T, ctx context.Context, cfg engine.ConnConfig) *conn {
	t.Helper()
	c, err := open(ctx, cfg)
	if err != nil {
		t.Fatalf("open %s:%d: %v", cfg.Host, cfg.Port, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func identify(t *testing.T, ctx context.Context, c *conn) (int, redisFork) {
	t.Helper()
	v, err := serverVersion(ctx, c)
	must(t, err)
	info, err := infoSection(ctx, c, "server")
	must(t, err)
	return v, detectFork(info)
}

// refusedAlone is every key the target will not take, found by writing keys one at a
// time, as a streaming pass goes on past a refused one.
func refusedAlone(t *testing.T, ctx context.Context, src *Source, sink *Sink, keys []string) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	for _, k := range keys {
		err := streamKey(ctx, src, sink, k)
		switch {
		case err == nil:
		case errors.Is(err, errUnsupportedValue) && strings.Contains(err.Error(), strconv.Quote(k)):
			out[k] = true
		default:
			t.Errorf("%q: %v", k, err)
		}
	}
	return out
}

// checkCommandsMatch copies every fixture from one server (or cluster) to another whose
// user may not RESTORE, and compares each key with the source and, where the target can
// read the payload, with what RESTORE makes of it.
func checkCommandsMatch(t *testing.T, ctx context.Context, from, to *conn, fromCfg, toCfg engine.ConnConfig) {
	t.Helper()
	src, sink := mustConnectPair(t, ctx, fromCfg, toCfg)
	route, err := sink.WriteRoute(ctx)
	must(t, err)
	if route.Name != engine.RouteCommands || route.Blocked != "" {
		t.Fatalf("route = %+v, want the commands route", route)
	}
	flushAll(t, ctx, from)
	flushAll(t, ctx, to)
	srcVer, srcFork := identify(t, ctx, from)
	tgtVer, tgtFork := identify(t, ctx, to)
	keys := seedFixtures(t, ctx, from)
	must(t, src.ReadKeysAtomically(ctx))
	if !src.atomicReads.Load() {
		t.Fatal("the source permits transactions, but reads are not atomic")
	}
	// Something of another type is already there under each key.
	for _, k := range keys {
		must(t, to.uc.RPush(ctx, k, "old", "value").Err())
	}
	refused := map[string]bool{}
	if _, err := runCopy(ctx, src, sink); errors.Is(err, errUnsupportedValue) {
		refused = refusedAlone(t, ctx, src, sink, keys)
	} else if err != nil {
		t.Fatalf("copy: %v", err)
	}
	compared := 0
	for _, k := range keys {
		if refused[k] {
			if got := to.uc.LRange(ctx, k, 0, -1).Val(); len(got) != 2 {
				t.Errorf("%q was refused but its old value changed: %q", k, got)
			}
			continue
		}
		got := keyState(t, ctx, to.uc, k)
		want := keyState(t, ctx, from.uc, k)
		if srcVer != tgtVer || srcFork != tgtFork {
			// Servers describe streams differently, so those are compared through RESTORE.
			delete(want, "info")
			delete(want, "full")
		}
		if d := diffState(want, got); d != "" {
			t.Errorf("%q differs from the source: %s", k, d)
		}
		payload := from.uc.Dump(ctx, k).Val()
		ttl := max(from.uc.PTTL(ctx, k).Val(), 0)
		if err := to.uc.RestoreReplace(ctx, k, ttl, payload).Err(); err != nil {
			continue // the target cannot read this payload; the source comparison stands
		}
		compared++
		want = keyState(t, ctx, to.uc, k)
		if srcVer < 70000 {
			// Loading a stream from before 7.0, RESTORE leaves an empty stream's
			// first-entry ID at the largest there is; every other way of getting to
			// an empty stream, ours included, leaves it at 0-0.
			dropField(want, "recorded-first-entry-id")
			dropField(got, "recorded-first-entry-id")
		}
		if d := diffState(want, got); d != "" {
			t.Errorf("%q differs from RESTORE's: %s", k, d)
		}
	}
	t.Logf("%d keys, %d compared with RESTORE, refused %q; limits %q", len(keys), compared, sortedKeys(refused), route.Limits)
	if n := to.uc.DBSize(ctx).Val(); n != int64(len(keys)) {
		t.Errorf("the target holds %d keys, want %d", n, len(keys))
	}
}

func sortedKeys(m map[string]bool) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func flushAll(t *testing.T, ctx context.Context, c *conn) {
	t.Helper()
	must(t, c.forEachShard(ctx, func(ctx context.Context, rc goredis.Cmdable) error { return rc.FlushDB(ctx).Err() }))
}

// refuseRestore returns cfg changed so that RESTORE is refused: with a user denied it, or
// as it is when the server does not have the command at all. False when it cannot be.
func refuseRestore(t *testing.T, ctx context.Context, c *conn, cfg engine.ConnConfig) (engine.ConnConfig, bool) {
	t.Helper()
	answer, err := c.probeRestore(ctx)
	must(t, err)
	if answer.refused {
		return cfg, true
	}
	ok := true
	must(t, c.forEachShard(ctx, func(ctx context.Context, rc goredis.Cmdable) error {
		if !denyRestore(t, ctx, rc) {
			ok = false
		}
		return nil
	}))
	return asNoRestore(cfg), ok
}

// TestCommandsMatchRestore runs checkCommandsMatch from every server to every server.
func TestCommandsMatchRestore(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	sources := routeServers()
	if only := env("RC_REDIS_ROUTE_SOURCES", ""); only != "" {
		sources = strings.Split(only, ",")
	}
	// Separate databases let several runs, each with its own source, share the servers.
	n, err := strconv.Atoi(env("RC_REDIS_ROUTE_DB", "1"))
	must(t, err)
	for _, from := range sources {
		for _, to := range routeServers() {
			fromCfg, toCfg := cfgFor(from, n%16), cfgFor(to, (n+8)%16)
			src, tgt := openTest(t, ctx, fromCfg), openTest(t, ctx, toCfg)
			t.Run(describe(t, ctx, src)+"_to_"+describe(t, ctx, tgt), func(t *testing.T) {
				toCfg, ok := refuseRestore(t, ctx, tgt, toCfg)
				if !ok {
					t.Skip("the target has no ACLs to deny RESTORE with")
				}
				checkCommandsMatch(t, ctx, src, tgt, fromCfg, toCfg)
			})
		}
	}
}

// describe names a server as "valkey-9.2.2".
func describe(t *testing.T, ctx context.Context, c *conn) string {
	t.Helper()
	info, err := infoSection(ctx, c, "server")
	must(t, err)
	if v := infoField(info, "valkey_version"); v != "" {
		return "valkey-" + v
	}
	return detectFork(info).String() + "-" + infoField(info, "redis_version")
}

// streamKey re-reads one key and applies it, as a streaming pass does.
func streamKey(ctx context.Context, src *Source, sink *Sink, keys ...string) error {
	kv := make([]engine.KeyValues, len(keys))
	for i, k := range keys {
		kv[i] = engine.KeyValues{k}
	}
	tx, err := sink.BeginApply(ctx, false, nil)
	if err != nil {
		return err
	}
	pr, pw := io.Pipe()
	go func() { _ = pw.CloseWithError(src.RereadCurrent(ctx, engine.TableRef{}, kv, pw)) }()
	err = tx.StageUpsert(ctx, engine.TableRef{}, nil, pr)
	_ = pr.CloseWithError(err)
	if err != nil {
		return err
	}
	return tx.DeleteAbsent(ctx, engine.TableRef{}, kv)
}
