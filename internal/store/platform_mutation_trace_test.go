package store

import (
	"context"
	"database/sql"
	"errors"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestPlatformMutationTraceDistinguishesValidationFromExpiredCommit(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	_, trace := startPlatformMutationTrace(ctx, "platform-lkg-verify")
	at := trace.started
	trace.now = func() time.Time { return at }
	trace.advance("read-artifact")
	at = at.Add(50 * time.Millisecond)
	trace.advance("verify-members")
	at = at.Add(11 * time.Second)
	trace.advance("commit")
	at = at.Add(time.Millisecond)
	err := trace.finish(sql.ErrTxDone)
	testkit.Require(t, errors.Is(err, sql.ErrTxDone), "observation changed underlying transaction error", err)
	for _, part := range []string{"phase=commit", "deadline_exceeded=true", "read-artifact:50", "verify-members:11000", "commit:1", "elapsed_ms=11051"} {
		testkit.Require(t, strings.Contains(err.Error(), part), "missing exact failing-stage timing", part, err)
	}
	testkit.Require(t, !(trace.finish(ErrConflict) != ErrConflict || trace.finish(ErrNotFound) != ErrNotFound), "observability changed ordinary sentinel identity")
	testkit.Require(t, trace.finish(nil) == nil, "observation fabricated a successful-transaction error")
}
