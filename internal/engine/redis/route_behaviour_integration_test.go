package redis

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/rudimk/replicare/internal/engine"
)

func valkeyClusterCfg() engine.ConnConfig {
	c := &Conn{Mode: "cluster", Nodes: []string{"127.0.0.1:7010", "127.0.0.1:7011", "127.0.0.1:7012"}}
	return c.ConnConfig()
}

// TestCommandsMatchRestoreCluster is TestCommandsMatchRestore between a Redis and a
// Valkey cluster, each refusing RESTORE on every node in its turn.
func TestCommandsMatchRestoreCluster(t *testing.T) {
	if !clusterIntegration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	redisCfg, valkeyCfg := clusterCfg(), valkeyClusterCfg()
	redisC, valkeyC := openTest(t, ctx, redisCfg), openTest(t, ctx, valkeyCfg)
	for _, c := range []struct {
		name           string
		from, to       *conn
		fromCfg, toCfg engine.ConnConfig
	}{
		{"redis_to_valkey", redisC, valkeyC, redisCfg, valkeyCfg},
		{"valkey_to_redis", valkeyC, redisC, valkeyCfg, redisCfg},
	} {
		t.Run(c.name, func(t *testing.T) {
			toCfg, _ := refuseRestore(t, ctx, c.to, c.toCfg)
			checkCommandsMatch(t, ctx, c.from, c.to, c.fromCfg, toCfg)
			checkStreaming(t, ctx, c.from, c.to, c.fromCfg, toCfg)
		})
	}
}

// TestCommandsClusterSlotMoves writes keys whose slot has moved to another node since the
// client last looked, and keys whose slot is being moved.
func TestCommandsClusterSlotMoves(t *testing.T) {
	if !clusterIntegration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cfg := clusterCfg()
	admin := openTest(t, ctx, cfg)
	toCfg, _ := refuseRestore(t, ctx, admin, cfg)
	flushAll(t, ctx, admin)
	_, sink := mustConnectPair(t, ctx, cfg, toCfg)
	const key = "moving"
	v := &keyValue{kind: kindList, items: [][]byte{[]byte("a"), []byte("b")}}
	write := func() error {
		w, err := rebuildKey(key, v, 0, false, commandCaps{})
		must(t, err)
		return sink.db.runWrites(ctx, []keyWrite{w})[0].err
	}
	must(t, write())
	must(t, admin.uc.Del(ctx, key).Err())

	slot := admin.uc.ClusterKeySlot(ctx, key).Val()
	owner, err := admin.owner(ctx, key)
	must(t, err)
	var other *goredis.Client
	var mu sync.Mutex // the masters are visited side by side
	must(t, admin.cluster.ForEachMaster(ctx, func(ctx context.Context, c *goredis.Client) error {
		mu.Lock()
		defer mu.Unlock()
		if c.Options().Addr == "127.0.0.1:7002" || (other == nil && c.Options().Addr != owner.Options().Addr) {
			if c.Options().Addr != owner.Options().Addr {
				other = c
			}
		}
		return nil
	}))
	id := func(c *goredis.Client) string { return c.Do(ctx, "CLUSTER", "MYID").Val().(string) }
	ownerID, otherID := id(owner), id(other)
	assign := func(node string) {
		must(t, admin.cluster.ForEachMaster(ctx, func(ctx context.Context, c *goredis.Client) error {
			return c.Do(ctx, "CLUSTER", "SETSLOT", slot, "NODE", node).Err()
		}))
	}
	defer assign(ownerID)

	// Being moved: refused, nothing half written, and named as temporary.
	must(t, other.Do(ctx, "CLUSTER", "SETSLOT", slot, "IMPORTING", ownerID).Err())
	must(t, owner.Do(ctx, "CLUSTER", "SETSLOT", slot, "MIGRATING", otherID).Err())
	if err := write(); err == nil || !redirected(err) {
		t.Errorf("a new key in a slot being moved: %v, want a redirect error", err)
	}
	// Moved: found again on the new node.
	assign(otherID)
	if err := write(); err != nil {
		t.Errorf("after the slot moved: %v", err)
	}
	if got := other.LRange(ctx, key, 0, -1).Val(); len(got) != 2 {
		t.Errorf("the new owner holds %q", got)
	}
	must(t, other.Del(ctx, key).Err())
}

// checkStreaming changes the source after a copy in every way that matters and expects
// the target to follow, through the same calls the daemon's streaming loop makes.
func checkStreaming(t *testing.T, ctx context.Context, from, to *conn, fromCfg, toCfg engine.ConnConfig) {
	t.Helper()
	flushAll(t, ctx, from)
	flushAll(t, ctx, to)
	src, sink := mustConnectPair(t, ctx, fromCfg, toCfg)
	// First, as the daemon does: the first selection introspected is the sync's.
	_, err := src.Introspect(ctx, engine.Selection{})
	must(t, err)
	_, err = sink.Introspect(ctx, engine.Selection{})
	must(t, err)
	must(t, src.ReadKeysAtomically(ctx))
	sc, tc := from.uc, to.uc
	bin := "\x00\xff\x80\r\n\xc3("
	for i := 0; i < 300; i++ {
		must(t, sc.Set(ctx, fmt.Sprintf("bulk:%d", i), i, 0).Err())
	}
	must(t, sc.Set(ctx, "over", "v1", 0).Err())
	must(t, sc.Set(ctx, "loses-ttl", "v", time.Hour).Err())
	must(t, sc.Set(ctx, "gains-ttl", "v", 0).Err())
	must(t, sc.Set(ctx, "expires", "v", 0).Err())
	must(t, sc.Set(ctx, "deleted", "v", 0).Err())
	must(t, sc.Set(ctx, "to-hash", "v", time.Hour).Err())
	must(t, sc.HSet(ctx, "to-string", "f", "v").Err())
	must(t, sc.RPush(ctx, "shrinks", 1, 2, 3, 4).Err())
	must(t, sc.HSet(ctx, "loses-field", "a", 1, "b", 2).Err())
	must(t, sc.ZAdd(ctx, "rescored", goredis.Z{Score: 1, Member: bin}).Err())
	must(t, sc.XAdd(ctx, &goredis.XAddArgs{Stream: "events", ID: "1-1", Values: []string{"a", bin}}).Err())
	must(t, sc.XGroupCreate(ctx, "events", "g", "0").Err())
	copyUnit(t, ctx, src, sink)

	must(t, sc.Set(ctx, "over", bin, 0).Err())
	must(t, sc.Persist(ctx, "loses-ttl").Err())
	must(t, sc.PExpire(ctx, "gains-ttl", 30*time.Minute).Err())
	must(t, sc.PExpire(ctx, "expires", 5*time.Millisecond).Err())
	must(t, sc.Del(ctx, "deleted").Err())
	must(t, sc.Del(ctx, "to-hash").Err())
	must(t, sc.HSet(ctx, "to-hash", bin, bin).Err())
	must(t, sc.Set(ctx, "to-string", "now", 0).Err())
	must(t, sc.LTrim(ctx, "shrinks", 1, 2).Err())
	must(t, sc.HDel(ctx, "loses-field", "a").Err())
	must(t, sc.ZAdd(ctx, "rescored", goredis.Z{Score: 0.1 + 0.2, Member: bin}).Err())
	must(t, sc.XAdd(ctx, &goredis.XAddArgs{Stream: "events", ID: "2-1", Values: []string{"a", "2"}}).Err())
	must(t, sc.XReadGroup(ctx, &goredis.XReadGroupArgs{Group: "g", Consumer: "c", Count: 1, Streams: []string{"events", ">"}}).Err())
	must(t, sc.XDel(ctx, "events", "1-1").Err()) // pending, its message gone
	must(t, sc.Set(ctx, bin, bin, 0).Err())
	time.Sleep(20 * time.Millisecond)

	streamToConvergence(t, ctx, src, sink)
	if n := sweepToCompletion(t, ctx, src, sink); n != 2 {
		t.Errorf("the delete sweep removed %d keys, want 2 (deleted, expires)", n)
	}
	if a, b := sc.DBSize(ctx).Val(), tc.DBSize(ctx).Val(); a != b {
		t.Errorf("source holds %d keys, target %d", a, b)
	}
	for _, k := range []string{"over", "loses-ttl", "gains-ttl", "expires", "deleted", "to-hash", "to-string", "shrinks", "loses-field", "rescored", "events", bin, "bulk:7"} {
		want, got := keyState(t, ctx, sc, k), keyState(t, ctx, tc, k)
		if d := diffState(want, got); d != "" && !strings.HasPrefix(d, "info") {
			t.Errorf("%q after streaming: %s", k, d)
		}
	}
	// verify, the operator's own check, agrees.
	a, err := src.Fingerprint(ctx, unitRef(fromCfg), nil)
	must(t, err)
	b, err := sink.Fingerprint(ctx, unitRef(toCfg), nil)
	must(t, err)
	if a != b {
		t.Errorf("fingerprints differ: %+v vs %+v", a, b)
	}
}

// noRestorePair is the standalone 6.2 source and the given target, refusing RESTORE.
func noRestorePair(t *testing.T, ctx context.Context, addr string) (from, to *conn, fromCfg, toCfg engine.ConnConfig) {
	t.Helper()
	fromCfg, toCfg = srcCfg(), cfgFor(addr, 0)
	from, to = openTest(t, ctx, fromCfg), openTest(t, ctx, toCfg)
	toCfg, ok := refuseRestore(t, ctx, to, toCfg)
	if !ok {
		t.Fatal("cannot refuse RESTORE on " + addr)
	}
	flushAll(t, ctx, from)
	flushAll(t, ctx, to)
	return from, to, fromCfg, toCfg
}

func TestCommandsStreaming(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for name, addr := range map[string]string{"redis-7.4": "127.0.0.1:6391", "valkey-9": "127.0.0.1:6392", "redis-8": "127.0.0.1:6393", "redis-5-without-restore": "127.0.0.1:6394"} {
		t.Run(name, func(t *testing.T) {
			from, to, fromCfg, toCfg := noRestorePair(t, ctx, addr)
			checkStreaming(t, ctx, from, to, fromCfg, toCfg)
		})
	}
}

// TestCommandsAreAtomic rewrites a large list and a hash, alternating between two values,
// while readers watch: they must only ever see one value or the other, whole, and no key
// of ours beside them.
func TestCommandsAreAtomic(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	from, to, fromCfg, toCfg := noRestorePair(t, ctx, "127.0.0.1:6391")
	src, sink := mustConnectPair(t, ctx, fromCfg, toCfg)
	fill := func(n int, mark string) {
		pipe := from.uc.TxPipeline()
		pipe.Del(ctx, "list", "hash")
		for i := 0; i < n; i++ {
			pipe.RPush(ctx, "list", mark)
			pipe.HSet(ctx, "hash", i, mark)
		}
		pipe.PExpire(ctx, "list", time.Hour)
		_, err := pipe.Exec(ctx)
		must(t, err)
	}
	fill(3000, "a")
	must(t, streamKey(ctx, src, sink, "list", "hash"))

	stop := make(chan struct{})
	done := make(chan string, 1)
	var reads atomic.Int64
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			pipe := to.uc.TxPipeline()
			list, hash := pipe.LRange(ctx, "list", 0, -1), pipe.HLen(ctx, "hash")
			ttl, size := pipe.PTTL(ctx, "list"), pipe.DBSize(ctx)
			if _, err := pipe.Exec(ctx); err != nil {
				done <- err.Error()
				return
			}
			reads.Add(1)
			l := list.Val()
			want := map[string]int{"a": 3000, "b": 1700}
			if len(l) == 0 || len(l) != want[l[0]] || l[0] != l[len(l)-1] {
				done <- fmt.Sprintf("a partial list: %d items", len(l))
				return
			}
			if n := hash.Val(); n != 3000 && n != 1700 {
				done <- fmt.Sprintf("a partial hash: %d fields", n)
				return
			}
			if ttl.Val() <= 0 {
				done <- "the list without its expiry"
				return
			}
			if size.Val() != 2 {
				done <- fmt.Sprintf("%d keys on the target, want 2", size.Val())
				return
			}
		}
	}()
	for i := 0; i < 40; i++ {
		if i%2 == 0 {
			fill(1700, "b")
		} else {
			fill(3000, "a")
		}
		must(t, streamKey(ctx, src, sink, "list", "hash"))
	}
	close(stop)
	if msg := <-done; msg != "" {
		t.Error(msg)
	}
	t.Logf("%d reads", reads.Load())
}

// TestValueAndExpiryReadTogether alternates a key between (value a, 1h) and (value b, no
// expiry) while it is being read: with transactional reads the two never mix.
func TestValueAndExpiryReadTogether(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	from := openTest(t, ctx, srcCfg())
	flushAll(t, ctx, from)
	src := &Source{cfg: srcCfg()}
	must(t, src.Connect(ctx))
	defer src.Close(ctx)
	must(t, src.ReadKeysAtomically(ctx))
	must(t, from.uc.Set(ctx, "k", "a", time.Hour).Err())
	stop := make(chan struct{})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if i%2 == 0 {
				from.uc.Set(ctx, "k", "b", 0)
			} else {
				from.uc.Set(ctx, "k", "a", time.Hour)
			}
		}
	}()
	defer close(stop)
	seen := map[string]int{}
	for i := 0; i < 300; i++ {
		reads, err := src.readAtomically(ctx, nil, []string{"k", "missing", "k"}, true)
		must(t, err)
		if !reads[1].gone || reads[0].gone || reads[0].memory == 0 {
			t.Fatalf("reads = %+v", reads)
		}
		for _, r := range []keyRead{reads[0], reads[2]} {
			v, err := decodeDump([]byte(r.dump))
			must(t, err)
			seen[string(v.str)]++
			if (string(v.str) == "a") != (r.pttl > 0) {
				t.Fatalf("value %q read with expiry %v", v.str, r.pttl)
			}
		}
	}
	if len(seen) != 2 {
		t.Logf("only one value was ever seen: %v", seen)
	}
}

// targetPreset is the permissions deploy/acl-target-redis.txt gives for a target without
// RESTORE, so the documented list is the one tested.
func targetPreset(t *testing.T) []any {
	t.Helper()
	b, err := os.ReadFile("../../../deploy/acl-target-redis.txt")
	must(t, err)
	_, section, ok := strings.Cut(string(b), "# --- WITHOUT RESTORE ---")
	if !ok {
		t.Fatal("the preset has no section for a target without RESTORE")
	}
	section, _, _ = strings.Cut(section, "\n# --- ")
	var rules []any
	for _, line := range strings.Split(section, "\n") {
		if strings.HasPrefix(line, "# ACL SETUSER") || strings.HasPrefix(line, "#   +") && !strings.Contains(line, "  each") {
			for _, f := range strings.Fields(line) {
				if regexp.MustCompile(`^\+[a-z]+(\|[a-z]+)?$`).MatchString(f) {
					rules = append(rules, f)
				}
			}
		}
	}
	return rules
}

// TestRouteFollowsPermission: RESTORE where allowed, commands where not, and a switch
// while running when the permission goes away. Nothing is written by asking.
func TestRouteFollowsPermission(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, addr := range []string{"127.0.0.1:6391", "127.0.0.1:6392"} {
		t.Run(addr, func(t *testing.T) {
			admin := openTest(t, ctx, cfgFor(addr, 0))
			flushAll(t, ctx, admin)
			acl := func(rules ...any) {
				must(t, doOn(ctx, admin.uc, append([]any{"ACL", "SETUSER", noRestoreUser, "reset", "on", ">" + testPassword}, rules...)...))
			}
			ask := func() engine.WriteRoute {
				s := &Sink{cfg: asNoRestore(cfgFor(addr, 0))}
				must(t, s.Connect(ctx))
				defer s.Close(ctx)
				r, err := s.WriteRoute(ctx)
				must(t, err)
				return r
			}
			acl("~*", "+@all")
			if r := ask(); r.Name != engine.RouteRestore || r.Blocked != "" {
				t.Errorf("everything allowed: %+v", r)
			}
			acl("~app:*", "+@all") // the probe's own key is out of reach; the command is not
			if r := ask(); r.Name != engine.RouteRestore {
				t.Errorf("a key pattern: %+v", r)
			}
			acl("~*", "+@all", "-restore", "-sadd", "-multi")
			if r := ask(); r.Name != engine.RouteCommands || !strings.Contains(r.Blocked, "MULTI") {
				t.Errorf("without MULTI: %+v", r)
			}
			acl("~*", "+@all", "-restore", "-sadd", "-exec")
			if r := ask(); r.Name != engine.RouteCommands || !strings.Contains(r.Blocked, "EXEC, SADD") {
				t.Errorf("without EXEC and SADD: %+v", r)
			}
			acl("~app:*", "+@all", "-restore", "-xclaim", "-hpexpireat")
			r := ask()
			if r.Name != engine.RouteCommands || r.Blocked != "" || len(r.Limits) != 2 || !strings.Contains(strings.Join(r.Limits, ""), "XCLAIM") {
				t.Errorf("without XCLAIM and HPEXPIREAT: %+v", r)
			}
			// The documented preset is enough for everything.
			acl(append([]any{"~*"}, targetPreset(t)...)...)
			if r := ask(); r.Name != engine.RouteCommands || r.Blocked != "" || len(r.Limits) != 0 {
				t.Errorf("the documented permissions: %+v", r)
			}
			if n := admin.uc.DBSize(ctx).Val(); n != 0 {
				t.Errorf("asking wrote %d keys", n)
			}

			// Revoked while running: the same batch goes out by the other route.
			acl("~*", "+@all")
			src, sink := mustConnectPair(t, ctx, srcCfg(), asNoRestore(cfgFor(addr, 0)))
			must(t, src.db.uc.FlushDB(ctx).Err())
			must(t, src.db.uc.RPush(ctx, "l", 1, 2, 3).Err())
			must(t, streamKey(ctx, src, sink, "l"))
			var told []engine.WriteRoute
			sink.OnWriteRouteChange(func(r engine.WriteRoute) { told = append(told, r) })
			acl("~*", "+@all", "-restore")
			must(t, src.db.uc.RPush(ctx, "l", 4).Err())
			must(t, streamKey(ctx, src, sink, "l"))
			if n := admin.uc.LLen(ctx, "l").Val(); n != 4 {
				t.Errorf("after RESTORE was revoked the list has %d items, want 4", n)
			}
			if len(told) != 1 || told[0].Name != engine.RouteCommands {
				t.Errorf("told of %+v, want one change to commands", told)
			}
		})
	}
}

// TestFullTargetKeepsRoute: a target out of memory refuses writes with words close to
// those of a disabled command. The route must not change, and on the commands route the
// old value must survive.
func TestFullTargetKeepsRoute(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	from, to, fromCfg, toCfg := noRestorePair(t, ctx, "127.0.0.1:6391")
	must(t, from.uc.RPush(ctx, "l", "a", "b").Err())
	src, plain := mustConnectPair(t, ctx, fromCfg, cfgFor("127.0.0.1:6391", 0))
	_, limited := mustConnectPair(t, ctx, fromCfg, toCfg)
	must(t, streamKey(ctx, src, plain, "l"))
	must(t, streamKey(ctx, src, limited, "l"))
	must(t, from.uc.RPush(ctx, "l", "c").Err())

	must(t, to.uc.ConfigSet(ctx, "maxmemory", "1").Err())
	defer to.uc.ConfigSet(context.Background(), "maxmemory", "0")
	for name, sink := range map[string]*Sink{"restore": plain, "commands": limited} {
		if err := streamKey(ctx, src, sink, "l"); err == nil || !strings.Contains(err.Error(), "OOM") {
			t.Errorf("%s: %v, want an out-of-memory error", name, err)
		}
		fresh := &Sink{cfg: sink.cfg}
		must(t, fresh.Connect(ctx))
		r, err := fresh.WriteRoute(ctx)
		must(t, err)
		_ = fresh.Close(ctx)
		if r.Name != name || sink.route.info.Name != name {
			t.Errorf("a full target changed the route from %s to %s", name, r.Name)
		}
	}
	if got := to.uc.LRange(ctx, "l", 0, -1).Val(); len(got) != 2 {
		t.Errorf("the old value was lost: %q", got)
	}
}

// TestActiveActiveNeedsRestore: a mesh member never takes the commands route.
func TestActiveActiveNeedsRestore(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, _, _, toCfg := noRestorePair(t, ctx, "127.0.0.1:6391")
	s := &Sink{cfg: toCfg}
	must(t, s.Connect(ctx))
	defer s.Close(ctx)
	s.EnableOriginMarking("n1")
	schema, err := s.Introspect(ctx, engine.Selection{})
	must(t, err)
	if r := schema.Capabilities.WriteRoute; r.Name != engine.RouteRestore || r.Blocked == "" {
		t.Errorf("route = %+v, want RESTORE, blocked", r)
	}
	if rep := buildPreflight("s", 70400, 70400, &engine.Schema{}, schema); !rep.Blocked() {
		t.Error("pre-flight lets a mesh member start against a node that refuses RESTORE")
	}
}

// TestLargeKeysByCommands moves keys well past a command's and a batch's size limits.
func TestLargeKeysByCommands(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	from, to, fromCfg, toCfg := noRestorePair(t, ctx, "127.0.0.1:6392")
	r := rand.New(rand.NewSource(1))
	must(t, from.uc.Set(ctx, "string", randomBytes(r, 40<<20), 0).Err())
	pipe := from.uc.Pipeline()
	for i := 0; i < 40; i++ {
		pipe.RPush(ctx, "list", randomBytes(r, 1<<20))
	}
	for i := 0; i < 200_000; i += 1000 {
		var kv []any
		for j := i; j < i+1000; j++ {
			kv = append(kv, j, randomBytes(r, 50))
		}
		pipe.HSet(ctx, "hash", kv...)
	}
	_, err := pipe.Exec(ctx)
	must(t, err)
	src, sink := mustConnectPair(t, ctx, fromCfg, toCfg)
	start := time.Now()
	copyUnit(t, ctx, src, sink)
	t.Logf("copied in %v", time.Since(start).Round(time.Millisecond))
	for _, k := range []string{"string", "list", "hash"} {
		if d := diffState(keyState(t, ctx, from.uc, k), keyState(t, ctx, to.uc, k)); d != "" {
			t.Errorf("%s: %.200s", k, d)
		}
	}
}

// TestModuleKeyRefused: a module's value cannot be rebuilt. It is refused by name, and
// the keys around it still go through.
func TestModuleKeyRefused(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const addr = "127.0.0.1:6393" // Redis 8 comes with the JSON module
	from, to := openTest(t, ctx, cfgFor(addr, 1)), openTest(t, ctx, cfgFor("127.0.0.1:6392", 0))
	toCfg, _ := refuseRestore(t, ctx, to, cfgFor("127.0.0.1:6392", 0))
	flushAll(t, ctx, from)
	flushAll(t, ctx, to)
	must(t, from.uc.Do(ctx, "JSON.SET", "doc", "$", `{"a":1}`).Err())
	must(t, from.uc.MSet(ctx, "a", 1, "z", 2).Err())
	src, sink := mustConnectPair(t, ctx, cfgFor(addr, 1), toCfg)
	err := streamKey(ctx, src, sink, "a", "doc", "z")
	if !errors.Is(err, errUnsupportedValue) || !strings.Contains(err.Error(), `"doc"`) || !strings.Contains(err.Error(), "module type (ReJSON-RL)") {
		t.Errorf("err = %v", err)
	}
	if n := to.uc.DBSize(ctx).Val(); n != 2 {
		t.Errorf("the target holds %d keys, want the 2 ordinary ones", n)
	}
}

// TestAbsoluteExpiry: ttl_mode absttl by commands sets the same moment, for every shape.
func TestAbsoluteExpiry(t *testing.T) {
	if !integration(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	from, to, fromCfg, toCfg := noRestorePair(t, ctx, "127.0.0.1:6391")
	fromCfg.Params = map[string]string{paramTTLMode: "absttl"}
	must(t, from.uc.Set(ctx, "s", "v", time.Hour).Err())
	must(t, from.uc.Set(ctx, "none", "v", 0).Err())
	must(t, from.uc.RPush(ctx, "l", "v").Err())
	must(t, from.uc.PExpire(ctx, "l", time.Hour).Err())
	now := from.uc.Time(ctx).Val()
	src, sink := mustConnectPair(t, ctx, fromCfg, toCfg)
	copyUnit(t, ctx, src, sink)
	for _, k := range []string{"s", "l"} {
		at := to.uc.PExpireTime(ctx, k).Val()
		if off := at - time.Duration(now.Add(time.Hour).UnixMilli())*time.Millisecond; off < -2*time.Second || off > 2*time.Second {
			t.Errorf("%s expires %v away from the source's time", k, off)
		}
	}
	if to.uc.PTTL(ctx, "none").Val() != -1 {
		t.Error("a key without an expiry gained one")
	}
}
