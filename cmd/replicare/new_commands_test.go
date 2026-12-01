package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestNewCommandsUsage: plan, cutover check and support-bundle refuse bad arguments with
// exit 2 and say why, and help lists them.
func TestNewCommandsUsage(t *testing.T) {
	cfg := writeTempConfig(t)
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"plan"}, "usage: replicare plan"},
		{[]string{"plan", cfg, "--sync"}, "--sync needs a value"},
		{[]string{"plan", cfg, "--sync", "nope"}, `no sync "nope"`},
		{[]string{"cutover"}, "usage: replicare cutover check"},
		{[]string{"cutover", "go"}, "usage: replicare cutover check"},
		{[]string{"cutover", "check"}, "usage: replicare cutover check"},
		{[]string{"cutover", "check", cfg, "--watch", "soon"}, "invalid --watch"},
		{[]string{"cutover", "check", cfg, "--target", "dst"}, "--target needs --sync"},
		{[]string{"cutover", "check", cfg, "--sync", "nope"}, `sync "nope" is not in the config`},
		{[]string{"cutover", "check", cfg, "--sync", "s", "--target", "nope"}, `sync "s" has no target "nope"`},
		{[]string{"support-bundle"}, "usage: replicare support-bundle"},
		{[]string{"support-bundle", cfg, "--since", "0s"}, "invalid --since"},
		{[]string{"support-bundle", cfg, "--out"}, "--out needs a value"},
		{[]string{"support-bundle", cfg, "--sync", "nope"}, `sync "nope" is not in the config`},
	} {
		var out, errb bytes.Buffer
		if code := run(c.args, &out, &errb); code != 2 || !strings.Contains(errb.String(), c.want) {
			t.Errorf("%v: exit %d, stderr %q; want 2 and %q", c.args, code, errb.String(), c.want)
		}
	}
	var out, errb bytes.Buffer
	run([]string{"help"}, &out, &errb)
	for _, cmd := range []string{"plan <config>", "cutover check <config>", "support-bundle <config>"} {
		if !strings.Contains(out.String(), cmd) {
			t.Errorf("help does not list %q", cmd)
		}
	}
}

// writeTempConfig writes a config that loads without reaching any database.
func writeTempConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "c.yml")
	pg := func(db string) string {
		return "{ host: 127.0.0.1, port: 1, database: " + db + ", user: u, password: p, sslmode: disable }"
	}
	body := `
state_store: { engine: postgres, postgres: ` + pg("state") + ` }
sources: { src: { engine: postgres, postgres: ` + pg("old") + ` } }
targets: { dst: { engine: postgres, postgres: ` + pg("new") + ` } }
syncs:
  - name: s
    source: src
    targets: [dst]
    include: ["public.*"]
`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
