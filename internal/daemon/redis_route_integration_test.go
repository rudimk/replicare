package daemon

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/rudimk/replicare/internal/config"
	"github.com/rudimk/replicare/internal/observability/live"
	"github.com/rudimk/replicare/internal/observability/status"
	"github.com/rudimk/replicare/internal/plan"
)

// allowRestore gives the test user everything on the target, with or without RESTORE.
func allowRestore(t *testing.T, ctx context.Context, c *goredis.Client, allow bool) {
	t.Helper()
	sign := "-"
	if allow {
		sign = "+"
	}
	if err := c.Do(ctx, "ACL", "SETUSER", "rc-route", "reset", "on", ">rc-route", "~*", "&*", "+@all", sign+"restore").Err(); err != nil {
		t.Fatalf("set up the target's user: %v", err)
	}
}

// routeKeys is a key of every type, two of them with an expiry.
func routeKeys(t *testing.T, ctx context.Context, c *goredis.Client) []string {
	t.Helper()
	for _, cmd := range [][]any{
		{"SET", "rc:string", "\x00\xffbinary\r\n", "PX", 3600000},
		{"RPUSH", "rc:list", "a", "b", "", "a"},
		{"SADD", "rc:set", "x", "1", "\x00"},
		{"HSET", "rc:hash", "f", "v", "g", "\xff\xfe"},
		{"HPEXPIRE", "rc:hash", 3600000, "FIELDS", 1, "g"},
		{"ZADD", "rc:zset", 0.1, "a", "+inf", "b"},
		{"PEXPIRE", "rc:zset", 3600000},
		{"XADD", "rc:stream", "5-1", "f", "v"},
		{"XADD", "rc:stream", "6-1", "f", "w"},
		{"XGROUP", "CREATE", "rc:stream", "g", "0"},
		{"XREADGROUP", "GROUP", "g", "c", "COUNT", 1, "STREAMS", "rc:stream", ">"},
	} {
		if err := c.Do(ctx, cmd...).Err(); err != nil {
			t.Fatalf("seed %v: %v", cmd, err)
		}
	}
	return []string{"rc:string", "rc:list", "rc:set", "rc:hash", "rc:zset", "rc:stream"}
}

// sameKey says how key differs between the two servers ("" = it does not).
func sameKey(ctx context.Context, a, b *goredis.Client, key string) string {
	for _, read := range [][]any{
		{"TYPE", key}, {"GET", key}, {"LRANGE", key, 0, -1}, {"SORT", key, "BY", "nosort", "ALPHA"}, {"HGET", key, "f"}, {"HGET", key, "g"},
		{"HPEXPIRETIME", key, "FIELDS", 1, "g"}, {"ZRANGE", key, 0, -1, "WITHSCORES"}, {"XRANGE", key, "-", "+"}, {"XPENDING", key, "g"},
	} {
		va, ea := a.Do(ctx, read...).Result()
		vb, eb := b.Do(ctx, read...).Result()
		if fmt.Sprint(va, ea) != fmt.Sprint(vb, eb) {
			return fmt.Sprintf("%v: source %v %v, target %v %v", read, va, ea, vb, eb)
		}
	}
	if ta, tb := a.PTTL(ctx, key).Val(), b.PTTL(ctx, key).Val(); (ta - tb).Abs() > 5*time.Second {
		return fmt.Sprintf("expiry of %s: %s and %s", key, ta, tb)
	}
	return ""
}

// TestDaemonRedisWithoutRestore runs the daemon from a newer Redis to an older target
// that refuses RESTORE: every type arrives, changes stream, and the route shows in the
// log, the metric, plan and status.
func TestDaemonRedisWithoutRestore(t *testing.T) { testDaemonRoute(t, false) }

// TestDaemonRedisLosesRestore: the target stops allowing RESTORE while the sync streams.
// It carries on with ordinary commands and says so.
func TestDaemonRedisLosesRestore(t *testing.T) { testDaemonRoute(t, true) }

func testDaemonRoute(t *testing.T, losesRestore bool) {
	if !redisDaemon(t) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	srcPort := "6393" // Redis 8, into 7.4: newer to older
	if losesRestore {
		srcPort = "6391" // RESTORE has to work at first
	}
	src, tgt := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:" + srcPort, DB: 3}), goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:6391", DB: 4})
	defer src.Close()
	defer tgt.Close()
	if err := src.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := tgt.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	clearPGState(t, ctx)
	allowRestore(t, ctx, tgt, losesRestore)
	defer tgt.Do(context.Background(), "ACL", "DELUSER", "rc-route")
	keys := routeKeys(t, ctx, src)

	cfg, err := config.Load(writeConfig(t, fmt.Sprintf(`
state_store:
  engine: postgres
  postgres: { host: %s, port: %s, database: %s, user: %s, password: %s, sslmode: disable }
sources:
  rsrc: { engine: redis, redis: { host: 127.0.0.1, port: %s, db: 3 } }
targets:
  rdst: { engine: redis, redis: { host: 127.0.0.1, port: 6391, db: 4, user: rc-route, password: rc-route } }
syncs:
  - name: route
    source: rsrc
    targets: [rdst]
    include: ["rc:*"]
    tuning: { drain_interval: 100ms }
`, envd("RC_DST_HOST", "127.0.0.1"), envd("RC_DST_PORT", "5441"), envd("RC_DST_DB", "replicare_dst"),
		envd("RC_USER", "postgres"), envd("RC_PASSWORD", "postgres"), srcPort)))
	if err != nil {
		t.Fatal(err)
	}

	if !losesRestore {
		p := plan.Collect(ctx, cfg, nil, "route", plan.Options{})
		var out bytes.Buffer
		plan.Render(&out, []plan.SyncPlan{p}, "replicare.yml")
		for _, want := range []string{"READY", "Writing: the target is written with ordinary commands instead of RESTORE: "} {
			if !strings.Contains(out.String(), want) {
				t.Errorf("plan lacks %q:\n%s", want, out.String())
			}
		}
	}

	logs := &logBuf{}
	d, err := New(cfg, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- d.Run(runCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("run: %v", err)
		}
		if t.Failed() {
			t.Logf("logs:\n%s", logs)
		}
	}()

	converged := func(what string) {
		t.Helper()
		var diff string
		if !pollUntil(t, 20*time.Second, func() bool {
			diff = ""
			for _, k := range keys {
				if diff = sameKey(ctx, src, tgt, k); diff != "" {
					return false
				}
			}
			return rDBSize(t, ctx, tgt) == int64(len(keys))
		}) {
			t.Fatalf("%s: %s (%d keys on the target)", what, diff, rDBSize(t, ctx, tgt))
		}
	}
	converged("initial copy")

	if losesRestore {
		if !strings.Contains(logs.String(), "the target is written with RESTORE: ") {
			t.Error("the log does not say RESTORE is used")
		}
		allowRestore(t, ctx, tgt, false)
	}
	for _, cmd := range [][]any{
		{"SET", "rc:string", "changed"}, {"DEL", "rc:list"}, {"SREM", "rc:set", "x"}, {"DEL", "rc:hash"}, {"SET", "rc:hash", "now a string"},
		{"ZADD", "rc:zset", "-inf", "c"}, {"XACK", "rc:stream", "g", "5-1"}, {"XADD", "rc:stream", "7-1", "f", "x"},
	} {
		if err := src.Do(ctx, cmd...).Err(); err != nil {
			t.Fatalf("%v: %v", cmd, err)
		}
	}
	keys = []string{"rc:string", "rc:set", "rc:hash", "rc:zset", "rc:stream"}
	converged("streaming")

	want := "the target is written with ordinary commands instead of RESTORE: "
	if losesRestore {
		want = "changed while running: " + want
	}
	if !strings.Contains(logs.String(), want) {
		t.Errorf("the log lacks %q", want)
	}
	fams, err := d.metrics.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var routes []string
	for _, f := range fams {
		if f.GetName() == "replicare_target_write_route_info" {
			for _, m := range f.GetMetric() {
				routes = append(routes, fmt.Sprint(m.GetLabel(), m.GetGauge().GetValue()))
			}
		}
	}
	if len(routes) != 2 || !strings.Contains(strings.Join(routes, ""), `value:"commands"`) {
		t.Errorf("route metric = %q", routes)
	}
	for _, r := range routes {
		if strings.HasSuffix(r, " 1") != strings.Contains(r, `"commands"`) {
			t.Errorf("route metric = %q, want 1 on commands only", routes)
		}
	}
	rep := live.New(cfg, 5*time.Second).Enrich(ctx, "route", status.Report{Sync: "route"})
	if len(rep.WriteRoutes) != 1 || rep.WriteRoutes[0].Name != "commands" || rep.WriteRoutes[0].Reason == "" {
		t.Errorf("status routes = %+v (%s)", rep.WriteRoutes, rep.LiveError)
	}
}
