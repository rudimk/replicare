package config_test

import (
	"strings"
	"testing"
	"time"
)

const quietBase = `
sources:
  s: { engine: postgres, postgres: { host: src, database: app, user: u } }
targets:
  t: { engine: postgres, postgres: { host: dst, database: app, user: u } }
syncs:
  - name: one
    source: s
    targets: [t]
`

// TestQuietWarningDefaults: on with a 30-minute minimum for a Postgres sync unless turned
// off; a set minimum is used; QuietWarningFor answers by sync name.
func TestQuietWarningDefaults(t *testing.T) {
	c, err := loadYAML(t, quietBase)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	s := c.Syncs[0]
	if !c.WarnsWhenQuiet(s) || s.QuietMinimum() != 30*time.Minute {
		t.Errorf("unset: on=%v minimum=%s, want on with 30m", c.WarnsWhenQuiet(s), s.QuietMinimum())
	}
	c, err = loadYAML(t, quietBase+"    quiet_warning: { minimum: 2h }\n")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if on, min := c.QuietWarningFor("one"); !on || min != 2*time.Hour {
		t.Errorf("minimum 2h: on=%v minimum=%s", on, min)
	}
	c, err = loadYAML(t, quietBase+"    quiet_warning: { enabled: false }\n")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if on, _ := c.QuietWarningFor("one"); on {
		t.Error("enabled: false: want off")
	}
}

// TestQuietWarningNegativeMinimum: a negative minimum is refused.
func TestQuietWarningNegativeMinimum(t *testing.T) {
	if _, err := loadYAML(t, quietBase+"    quiet_warning: { minimum: -1m }\n"); err == nil || !strings.Contains(err.Error(), "quiet_warning.minimum") {
		t.Errorf("negative minimum: err = %v, want a refusal", err)
	}
}
