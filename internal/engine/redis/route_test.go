package redis

import (
	"errors"
	"fmt"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

// replyError is a server's error reply.
type replyError string

func (e replyError) Error() string { return string(e) }
func (replyError) RedisError()     {}

var _ goredis.Error = replyError("")

// TestCommandRefused is the line between "this command is not for you" and everything
// else a server may say. The wordings are real ones.
func TestCommandRefused(t *testing.T) {
	for _, msg := range []string{
		"NOPERM this user has no permissions to run the 'restore' command or its subcommand",
		"NOPERM User u has no permissions to run the 'restore' command",
		"ERR unknown command `restore`, with args beginning with: `k`, `0`, ",
		"ERR unknown command 'RESTORE'",
		"ERR unknown subcommand 'CREATECONSUMER'. Try XGROUP HELP.",
		"ERR Command is not available: 'RESTORE'. See the documentation",
		"ERR command is not allowed",
		"ERR RESTORE command is disabled",
		"EXECABORT Transaction discarded because of: NOPERM User u has no permissions to run the 'exec' command",
	} {
		if !commandRefused(fmt.Errorf("redis: %w", replyError(msg))) {
			t.Errorf("not taken as a refusal: %s", msg)
		}
	}
	for _, msg := range []string{
		"ERR DUMP payload version or checksum are wrong",
		"ERR Bad data format",
		"BUSYKEY Target key name already exists.",
		"NOPERM this user has no permissions to access one of the keys used as arguments",
		"NOPERM No permissions to access a key",
		"OOM command not allowed when used memory > 'maxmemory'.",
		"READONLY You can't write against a read only replica.",
		"MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk. Commands that may modify the data set are disabled, because this instance is configured to report errors during writes",
		"LOADING Redis is loading the dataset in memory",
		"NOAUTH Authentication required.",
		"CLUSTERDOWN The cluster is down",
		"MOVED 1234 10.0.0.1:6379",
		"NOREPLICAS Not enough good replicas to write.",
		"EXECABORT Transaction discarded because of previous errors.",
		"ERR max number of clients reached",
		"ERR command not allowed while the replica is loading",
	} {
		if commandRefused(replyError(msg)) {
			t.Errorf("taken as a refusal: %s", msg)
		}
	}
	if commandRefused(errors.New("dial tcp: unknown command")) {
		t.Error("a network error taken as a refusal")
	}
}
