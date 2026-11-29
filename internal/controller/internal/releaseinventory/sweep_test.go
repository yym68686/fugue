package releaseinventory

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

type discoveryReader struct {
	calls     map[string]int
	continued bool
}

func (r discoveryReader) ListReleaseObjects(_ context.Context, path string, full bool) ([]map[string]any, bool, error) {
	r.calls[fmt.Sprintf("%s full=%t", path, full)]++
	return nil, r.continued, nil
}

func (r discoveryReader) ReadReleaseObject(context.Context, string) (map[string]any, bool, error) {
	return nil, false, nil
}

func TestRetirementNamespaceDiscoverySharedButProofReadsFresh(t *testing.T) {
	reader := discoveryReader{calls: make(map[string]int)}
	ctx := WithSweep(t.Context())
	for range 3 {
		if _, err := Read(WithInitialDiscovery(ctx, "sample"), reader, "sample"); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadPresence(ctx, reader, "sample"); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if _, err := Read(ctx, reader, "sample"); err != nil {
			t.Fatal(err)
		}
	}
	if len(reader.calls) != 5 {
		t.Fatalf("unexpected discovery inputs: %v", reader.calls)
	}
	for path, count := range reader.calls {
		want := 1
		if strings.HasSuffix(path, "/pods full=false") {
			want = 2
		} else if strings.Contains(path, "/replicasets") {
			want = 3
		}
		if count != want {
			t.Fatalf("discovery and proof scope changed: %s count=%d want=%d", path, count, want)
		}
	}
	first := namespace(ctx, "sample")
	if namespace(ctx, "other") == first || namespace(WithSweep(ctx), "sample") == first {
		t.Fatal("discovery survived a namespace or sweep change")
	}
	first.at = time.Now().Add(-time.Minute)
	if namespace(ctx, "sample") == first {
		t.Fatal("expired discovery reused")
	}
	for i := range 20 {
		namespace(ctx, fmt.Sprint(i))
	}
	state := ctx.Value(sweepKey{}).(*sweep)
	if len(state.namespaces) > maxSweepNamespaces {
		t.Fatal("namespace budget exceeded")
	}
}

func TestRetirementDiscoveryNeverCachesIncompleteInventory(t *testing.T) {
	reader := discoveryReader{calls: make(map[string]int), continued: true}
	ctx := WithSweep(t.Context())
	for range 2 {
		if _, err := ReadPresence(ctx, reader, "sample"); err == nil {
			t.Fatal("partial absence accepted")
		}
		if _, err := Read(WithInitialDiscovery(ctx, "sample"), reader, "sample"); err == nil {
			t.Fatal("partial ownership accepted")
		}
	}
	if len(reader.calls) != 4 {
		t.Fatalf("unexpected discovery inputs: %v", reader.calls)
	}
	for path, count := range reader.calls {
		if count != 2 {
			t.Fatalf("incomplete discovery cached: %s count=%d", path, count)
		}
	}
}

func TestPriorDiscoveryRespectsNamespaceAndProofBoundary(t *testing.T) {
	reader := discoveryReader{calls: make(map[string]int)}
	prior, err := Fetch(t.Context(), reader, "app-one", true)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithDiscovered(t.Context(), prior)
	cached, err := Read(WithInitial(ctx), reader, "app-one")
	if err != nil || cached != prior {
		t.Fatalf("initial discovery was not shared: %v", err)
	}
	other, err := Read(WithInitial(ctx), reader, "app-two")
	if err != nil || other == prior {
		t.Fatalf("discovery reused across namespaces: %v", err)
	}
	fresh, err := Read(ctx, reader, "app-one")
	if err != nil || fresh == prior {
		t.Fatalf("proof incorrectly reused discovery: %v", err)
	}
}
