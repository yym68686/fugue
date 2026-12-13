package api

import (
	"bytes"
	"errors"
	"log"
	"strings"
	"testing"

	"fugue/internal/store"
)

func TestRouteIntentFailureDoesNotLogRawInputOrDatabaseErrors(t *testing.T) {
	var output bytes.Buffer
	s := &Server{log: log.New(&output, "", 0)}
	cause := errors.New("private database diagnostic")
	for _, tc := range []struct {
		err    error
		reason string
	}{
		{nil, "no_publication"},
		{cause, "release_selection"},
		{errTrafficSourceChanged, "release_changed"},
		{routeSourceError{reason: "consumer_generation"}, "consumer_generation"},
		{routeSourceError{reason: "route_binding"}, "route_binding"},
		{routeSourceError{reason: "input_admission", cause: cause, input: store.PlatformInputReadFailure{Phase: "activation", ErrorClass: "conflict"}}, "input_admission phase=activation"},
	} {
		output.Reset()
		s.logRouteIntentFailure("edge-group-test-a", tc.err)
		if strings.Contains(output.String(), cause.Error()) || !strings.Contains(output.String(), "reason="+tc.reason) {
			t.Fatalf("wrong rejection diagnostic: %s", output.String())
		}
	}
}
