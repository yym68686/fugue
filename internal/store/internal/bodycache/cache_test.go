package bodycache

import (
	"fmt"
	"fugue/internal/testkit"
	"sync"
	"testing"
)

func TestObservationPageCacheOwnsBuffersAndEnforcesBounds(t *testing.T) {
	c := New(1024, 2)
	raw := []byte("original")
	c.Put("a", "hash-a", raw)
	raw[0] = 'X'
	got, ok := c.Get("a", "hash-a")
	testkit.Require(t, !(!ok || string(got) != "original"), "cache retained caller-owned buffer")
	got[0] = 'Y'
	got, _ = c.Get("a", "hash-a")
	testkit.Require(t, string(got) == "original", "read mutated cached buffer")
	if _, ok := c.Get("a", "different"); ok {
		t.Fatal("stale hash accepted")
	}
	c.Put("b", "hash-b", []byte("b"))
	c.Get("a", "hash-a")
	c.Put("c", "hash-c", []byte("c"))
	if _, ok := c.Get("b", "hash-b"); ok {
		t.Fatal("entry bound not enforced")
	}
	c.Put("huge", "hash", make([]byte, 1024))
	if _, ok := c.Get("huge", "hash"); ok || c.bytes > c.maxBytes {
		t.Fatal("byte bound ignored overhead")
	}
	disabled := New(0, 0)
	disabled.Put("empty", "hash", []byte{})
	testkit.Require(t, len(disabled.entries) == 0, "disabled cache retained data")
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			key := fmt.Sprint(worker)
			for i := 0; i < 100; i++ {
				c.Put(key, "same", []byte("body"))
				c.Get(key, "same")
			}
		}(worker)
	}
	wg.Wait()
	testkit.Require(t, !(len(c.entries) > c.maxEntries || c.bytes > c.maxBytes), "concurrent writes exceed bounds")
}
