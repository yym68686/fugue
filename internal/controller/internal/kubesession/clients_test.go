package kubesession

import (
	"errors"
	"fugue/internal/testkit"
	"sync"
	"testing"
	"time"
)

func TestNamespaceCacheRetriesFailuresAndSeparatesClients(t *testing.T) {
	var clients Clients[string]
	failed := errors.New("credentials unavailable")
	calls := make(map[string]int)
	create := func(namespace string) (*string, error) {
		calls[namespace]++
		if namespace == "tenant-a" && calls[namespace] == 1 {
			return nil, failed
		}
		return &namespace, nil
	}
	if _, err := clients.ForNamespace(" tenant-a ", create); !errors.Is(err, failed) {
		t.Fatalf("expected construction error, got %v", err)
	}
	a, err := clients.ForNamespace("tenant-a", create)
	testkit.Requiref(t, !(err != nil || a == nil || *a != "tenant-a"), "retry did not produce the namespaced client: %v, %v", a, err)
	same, err := clients.ForNamespace("tenant-a ", create)
	testkit.Requiref(t, !(err != nil || same != a || calls["tenant-a"] != 2), "normalized namespace missed a successful cache entry: %v, %v", same, err)
	b, err := clients.ForNamespace("tenant-b", create)
	testkit.Requiref(t, !(err != nil || b == nil || b == a || *b != "tenant-b"), "another namespace received the wrong client: %v, %v", b, err)
}

func TestConcurrentConstructionReturnsTheFirstPublishedClient(t *testing.T) {
	var clients Clients[int]
	firstStarted, allowFirst := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(allowFirst) }) }
	t.Cleanup(release)
	result := make(chan *int, 1)
	first, second := 1, 2
	go func() {
		got, _ := clients.ForNamespace("workloads", func(string) (*int, error) {
			close(firstStarted)
			<-allowFirst
			return &first, nil
		})
		result <- got
	}()
	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("original construction did not begin")
	}
	published := make(chan *int, 1)
	go func() {
		got, _ := clients.ForNamespace("workloads", func(string) (*int, error) { return &second, nil })
		published <- got
	}()
	select {
	case got := <-published:
		testkit.Require(t, got == &second, "the first completed construction did not publish")
	case <-time.After(5 * time.Second):
		t.Fatal("slow construction held the client cache lock")
	}
	release()
	select {
	case got := <-result:
		testkit.Require(t, got == &second, "a slower construction replaced the already published client")
	case <-time.After(5 * time.Second):
		t.Fatal("original client request did not return")
	}
}
