package frontobservation

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClusterObservationReadKeepsRequestsLocalAndBounded(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		if req.Method != http.MethodGet || req.Header.Get("Accept") != "application/json" {
			t.Error("observation is not a JSON GET")
		}
		switch req.URL.Query().Get("fixture") {
		case "redirect":
			http.Redirect(w, req, "/api/unexpected", http.StatusTemporaryRedirect)
		case "unknown":
			fmt.Fprint(w, `{"name":"fixture","additional":1}`)
		case "trailing":
			fmt.Fprint(w, `{"name":"fixture"} {}`)
		case "oversize":
			fmt.Fprint(w, `{"name":"fixture"}`+strings.Repeat(" ", 128))
		default:
			fmt.Fprint(w, `{"name":"fixture"}`)
		}
	}))
	defer server.Close()
	reader := newClusterReader("fixture", server.URL, server.Client())
	for _, tc := range []struct {
		fixture string
		strict  bool
		ok      bool
	}{
		{"valid", true, true},
		{"unknown", false, true}, // Kubernetes metadata can evolve.
		{"unknown", true, false},
		{"trailing", true, false},
		{"oversize", true, false},
		{"redirect", true, false},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			var output struct{ Name string }
			err := reader.read(t.Context(), "/api/fixture?fixture="+tc.fixture, &output, 64, tc.strict)
			if (err == nil) != tc.ok || tc.ok && output.Name != "fixture" {
				t.Fatalf("read result: %+v err=%v", output, err)
			}
		})
	}
	if err := reader.read(t.Context(), "//invalid.example/api/fixture", nil, 64, false); err == nil {
		t.Fatal("accepted external path")
	}
	if got := requests.Load(); got != 6 {
		t.Fatalf("redirect or external path reached transport: %d requests", got)
	}
}
