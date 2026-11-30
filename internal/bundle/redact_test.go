package bundle

import (
	"strings"
	"testing"
)

func TestRedactConfig(t *testing.T) {
	raw := `# production
state_store:
  engine: postgres
  postgres: { host: db, port: 5432, database: state, user: rc, password: hunter2, sslmode: require }
sources:
  old:
    engine: postgres
    postgres:
      host: old.internal
      user: ${PG_USER}
      password: ${PG_PASSWORD}
      sslrootcert: /etc/ssl/ca.pem
  cache:
    engine: redis
    redis: { addrs: ["redis:6379"], password: "${REDIS_PASSWORD:-s3cret}" }
targets:
  new:
    engine: postgres
    postgres: { dsn: "postgres://app:topsecret@new.internal:5432/app?sslmode=require" }
observability:
  otel:
    headers: { Authorization: "Bearer abc.def", x-honeycomb-team: "teamkey" }
    api_key: 12345
syncs:
  - name: forward
    source: old
    targets: [new]
    include: ["public.*"]
`
	out, err := RedactConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	for _, gone := range []string{"hunter2", "s3cret", "topsecret", "abc.def", "12345", "teamkey"} {
		if strings.Contains(s, gone) {
			t.Errorf("redacted config still holds %q:\n%s", gone, s)
		}
	}
	for _, kept := range []string{
		"host: old.internal", `password: "${PG_PASSWORD}"`, `password: "${REDIS_PASSWORD} <redacted>"`,
		"postgres://app:<redacted>@new.internal:5432/app", "user: ${PG_USER}", "sslrootcert: /etc/ssl/ca.pem",
		`- name: forward`, `include: ["public.*"]`, "# production",
	} {
		if !strings.Contains(s, kept) {
			t.Errorf("redacted config lacks %q:\n%s", kept, s)
		}
	}
}

func TestScrubValues(t *testing.T) {
	for in, want := range map[string]string{
		`3 rows missing on the target; for example keys (7), (9)`:                                               `3 rows missing on the target; for example keys <redacted>`,
		`ERROR: duplicate key value violates unique constraint "u" DETAIL: Key (email)=(a@b.c) already exists.`: `ERROR: duplicate key value violates unique constraint "u" DETAIL: Key (email)=(<redacted>) already exists.`,
		`Key (account_id)=(42) is not present in table "accounts".`:                                             `Key (account_id)=(<redacted>) is not present in table "accounts".`,
		`Error 1062: Duplicate entry 'bob@x' for key 'email'`:                                                   `Error 1062: Duplicate entry '<redacted>' for key 'email'`,
		`copy of public.a failed: connection reset`:                                                             `copy of public.a failed: connection reset`,
	} {
		if got := ScrubValues(in); got != want {
			t.Errorf("ScrubValues(%q)\n got %q\nwant %q", in, got, want)
		}
	}
}
