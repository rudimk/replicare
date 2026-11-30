package mysql

import (
	"testing"

	mysqldrv "github.com/go-sql-driver/mysql"
	"gopkg.in/yaml.v3"

	"github.com/rudimk/replicare/internal/engine"
)

func parseBlock(t *testing.T, y string) (*Conn, error) {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(y), &doc); err != nil {
		t.Fatalf("yaml: %v", err)
	}
	ec, err := parse(doc.Content[0])
	if err != nil {
		return nil, err
	}
	return ec.(*Conn), nil
}

func TestConnValidateAndDefaults(t *testing.T) {
	c, err := parseBlock(t, "{host: db, database: app, user: repl, password: pw}")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := c.Validate("source", "s"); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	cc := c.ConnConfig()
	if cc.Port != 3306 {
		t.Errorf("default port = %d, want 3306", cc.Port)
	}
	if cc.TLS != engine.TLSPrefer {
		t.Errorf("default TLS = %q, want prefer", cc.TLS)
	}
}

func TestConnValidateErrors(t *testing.T) {
	cases := map[string]string{
		"missing host":     "{database: app, user: u}",
		"missing database": "{host: h, user: u}",
		"missing user":     "{host: h, database: app}",
		"bad port":         "{host: h, database: app, user: u, port: 70000}",
		"bad tls":          "{host: h, database: app, user: u, tls: bogus}",
	}
	for name, y := range cases {
		t.Run(name, func(t *testing.T) {
			c, err := parseBlock(t, y)
			if err != nil {
				return // decode error is an acceptable rejection
			}
			if err := c.Validate("source", "s"); err == nil {
				t.Errorf("expected validation error for %s", name)
			}
		})
	}
}

func TestConnUnknownKeyRejected(t *testing.T) {
	if _, err := parseBlock(t, "{host: h, database: app, user: u, bogus: x}"); err == nil {
		t.Error("expected strict-decode to reject unknown key")
	}
}

func TestLocalInfileThreadedInternally(t *testing.T) {
	tt := true
	ff := false
	for _, tc := range []struct {
		li   *bool
		want string
	}{{&tt, "1"}, {&ff, "0"}} {
		c := &Conn{Host: "h", Database: "app", User: "u", LocalInfile: tc.li}
		cc := c.ConnConfig()
		if got := cc.Params[paramLocalInfile]; got != tc.want {
			t.Errorf("local_infile=%v -> param %q, want %q", *tc.li, got, tc.want)
		}
		// The internal hint must never reach the DSN.
		d, err := dsn(cc)
		if err != nil {
			t.Fatalf("dsn: %v", err)
		}
		if contains(d, "rc_local_infile") {
			t.Errorf("internal hint leaked into DSN: %s", d)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// TestDSNNamesConnection: a named config sends the name as the program_name connection
// attribute (with the driver's separators made safe); an unnamed one sends none.
func TestDSNNamesConnection(t *testing.T) {
	cc := engine.Named(engine.ConnConfig{Host: "h", Port: 3306, Database: "d", User: "u", TLS: engine.TLSDisable}, "replicare/stream/a:b,c/dst")
	d, err := dsn(cc)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := mysqldrv.ParseDSN(d)
	if err != nil {
		t.Fatal(err)
	}
	if want := "program_name:replicare/stream/a_b_c/dst"; parsed.ConnectionAttributes != want {
		t.Errorf("connection attributes = %q, want %q", parsed.ConnectionAttributes, want)
	}
	d, err = dsn(engine.ConnConfig{Host: "h", Port: 3306, Database: "d", User: "u", TLS: engine.TLSDisable})
	if err != nil {
		t.Fatal(err)
	}
	if parsed, _ := mysqldrv.ParseDSN(d); parsed.ConnectionAttributes != "" {
		t.Errorf("unnamed: connection attributes = %q, want none", parsed.ConnectionAttributes)
	}
}
