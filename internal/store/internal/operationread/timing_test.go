package operationread

import (
	"context"
	"database/sql"
	"errors"
	"fugue/internal/testkit"
	"testing"
)

type failingTimingQuery struct{ err error }

func (q failingTimingQuery) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	return nil, q.err
}

func TestFirstDeployExecutionStartsShortCircuitsAndRetainsReadErrors(t *testing.T) {
	if got, err := FirstDeployExecutionStarts(t.Context(), nil, nil); err != nil || len(got) != 0 {
		t.Fatalf("zero input got %v, err %v", got, err)
	}
	readErr := errors.New("unavailable")
	testkit.ErrIs(t, testkit.Err(FirstDeployExecutionStarts(t.Context(), failingTimingQuery{readErr}, []string{"deploy"})), readErr, "read error was replaced")
}
