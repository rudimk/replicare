package config

import (
	"strings"
	"testing"
)

// TestQuietWarningRedis: off for a Redis sync when unset (every pass copies every key,
// so it is never quiet), and an explicit true is refused.
func TestQuietWarningRedis(t *testing.T) {
	registerRedisFake(t)
	yml := `
sources:
  r: { engine: redis, redis: { dsn: "redis://src" } }
targets:
  rt: { engine: redis, redis: { dsn: "redis://dst" } }
syncs:
  - name: one
    source: r
    targets: [rt]
`
	c, err := Load(writeTemp(t, yml))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.WarnsWhenQuiet(c.Syncs[0]) {
		t.Error("redis, unset: want off")
	}
	if _, err := Load(writeTemp(t, yml+"    quiet_warning: { enabled: true }\n")); err == nil || !strings.Contains(err.Error(), "quiet_warning") {
		t.Errorf("redis, enabled: true: err = %v, want a refusal", err)
	}
}
