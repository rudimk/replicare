package mysql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"

	"github.com/rudimk/replicare/internal/engine"
)

// A read the server stopped for running past MAX_EXECUTION_TIME (error 3024) is marked
// as a time-limit stop, so verify retries a smaller range; other errors are not.
func TestTimedMarksTheServersTimeLimit(t *testing.T) {
	stopped := fmt.Errorf("mysql: verify s.t: range: %w", &driver.MySQLError{Number: 3024, Message: "Query execution was interrupted, maximum statement execution time exceeded"})
	if _, err := timed(0, stopped); !errors.Is(err, engine.ErrQueryTimeout) || !strings.Contains(err.Error(), "maximum statement execution time") {
		t.Fatalf("3024: %v, want a time-limit stop that keeps the server's message", err)
	}
	other := &driver.MySQLError{Number: 1146, Message: "Table doesn't exist"}
	if _, err := timed(0, other); errors.Is(err, engine.ErrQueryTimeout) {
		t.Fatalf("1146 marked as a time-limit stop")
	}
	if v, err := timed(7, nil); v != 7 || err != nil {
		t.Fatalf("no error: %v, %v", v, err)
	}
}

// The time hint leaves the server a margin before the caller's deadline, so it stops the
// read (and says so) before the client gives up on it.
func TestTimeHintLeavesAMargin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var ms int
	if _, err := fmt.Sscanf(timeHint(ctx), "/*+ MAX_EXECUTION_TIME(%d) */ ", &ms); err != nil {
		t.Fatal(err)
	}
	if ms > 27000 || ms < 26000 {
		t.Fatalf("hint %dms for a 30s deadline, want about 27s (10%% margin)", ms)
	}
	if timeHint(context.Background()) != "" {
		t.Fatal("a hint without a deadline")
	}
}
