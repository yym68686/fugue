package api

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"sync/atomic"
	"testing"
	"time"
)

type logDiscoveryTestClient struct {
	appLogsClient
	calls atomic.Int32
	read  func(context.Context, string, string) ([]kubePodInfo, error)
}

func (c *logDiscoveryTestClient) listPodsBySelector(ctx context.Context, namespace, selector string) ([]kubePodInfo, error) {
	c.calls.Add(1)
	return c.read(ctx, namespace, selector)
}

func TestRuntimeLogDiscoverySharesWithoutSharingCancellationOrPodSlices(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	started := make(chan struct{})
	proceed := make(chan struct{})
	client := &logDiscoveryTestClient{read: func(ctx context.Context, namespace, selector string) ([]kubePodInfo, error) {
		if namespace == "tenant-a" && selector == "app=a" {
			close(started)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-proceed:
			}
		}
		return []kubePodInfo{fakePod(namespace+selector, "Running", time.Now(), "app")}, nil
	}}
	var cache runtimeLogDiscoveryCache
	firstDone := make(chan error, 1)
	go func() {
		_, err := cache.list(first, client, "tenant-a", "app=a", time.Minute)
		firstDone <- err
	}()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-started:
	}
	cancelFirst()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first viewer must cancel independently: %v", err)
	}
	close(proceed)
	pods, err := cache.list(ctx, client, "tenant-a", "app=a", time.Minute)
	testkit.Requiref(t, !(err != nil || len(pods) != 1), "shared scope: pods=%v error=%v", len(pods), err)
	pods[0].Metadata.Name = "local viewer mutation"
	again, err := cache.list(ctx, client, "tenant-a", "app=a", time.Minute)
	testkit.Requiref(t, !(err != nil || len(again) != 1 || again[0].Metadata.Name != "tenant-aapp=a" || client.calls.Load() != 1), "must clone result and share the lookup: pods=%v calls=%d err=%v", again, client.calls.Load(), err)
	for _, scope := range []runtimeLogDiscoveryKey{{"tenant-b", "app=a"}, {"tenant-a", "app=b"}} {
		others, err := cache.list(ctx, client, scope.namespace, scope.selector, time.Minute)
		testkit.Requiref(t, !(err != nil || len(others) != 1 || others[0].Metadata.Name != scope.namespace+scope.selector), "cross-scope result: %+v, %v", others, err)
	}
	testkit.Requiref(t, client.calls.Load() == 3, "want one lookup per distinct scope, got %d", client.calls.Load())
}

func TestRuntimeLogDiscoveryExpiresFailureAndRecovers(t *testing.T) {
	unavailable := errors.New("API unavailable")
	client := &logDiscoveryTestClient{}
	client.read = func(_ context.Context, _, _ string) ([]kubePodInfo, error) {
		if client.calls.Load() == 1 {
			return nil, unavailable
		}
		return []kubePodInfo{}, nil
	}
	var cache runtimeLogDiscoveryCache
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		_, err := cache.list(ctx, client, "tenant", "app=a", time.Minute)
		testkit.Requiref(t, errors.Is(err, unavailable), "expected coalesced failure, got %v", err)
	}
	cache.mu.Lock()
	cache.byScope[runtimeLogDiscoveryKey{"tenant", "app=a"}].expires = time.Now().Add(-time.Second)
	cache.mu.Unlock()
	if _, err := cache.list(ctx, client, "tenant", "app=a", time.Minute); err != nil || client.calls.Load() != 2 {
		t.Fatalf("want one successful refresh after expiry, calls=%d, err=%v", client.calls.Load(), err)
	}
}
