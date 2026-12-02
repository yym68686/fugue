// Package bodycache retains immutable copies of digest-verified database bodies.
package bodycache

import (
	"container/list"
	"sync"
)

type Cache struct {
	mu                          sync.Mutex
	lru                         *list.List
	entries                     map[string]*list.Element
	bytes, maxBytes, maxEntries int
}
type entry struct {
	key, hash string
	body      []byte
	cost      int
}

func New(maxBytes, maxEntries int) *Cache {
	return &Cache{lru: list.New(), entries: map[string]*list.Element{}, maxBytes: maxBytes, maxEntries: maxEntries}
}
func (c *Cache) Get(key, hash string) ([]byte, bool) {
	c.mu.Lock()
	e := c.entries[key]
	if e == nil || e.Value.(entry).hash != hash {
		c.mu.Unlock()
		return nil, false
	}
	c.lru.MoveToFront(e)
	body := e.Value.(entry).body
	c.mu.Unlock()
	return append([]byte{}, body...), true
}
func (c *Cache) Put(key, hash string, body []byte) {
	cost := 192 + len(key) + len(hash) + len(body)
	if cost > c.maxBytes || c.maxEntries <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entries[key]; e != nil {
		c.bytes -= e.Value.(entry).cost
		c.lru.Remove(e)
		delete(c.entries, key)
	}
	for len(c.entries) >= c.maxEntries || c.bytes+cost > c.maxBytes {
		e := c.lru.Back()
		entry := e.Value.(entry)
		c.bytes -= entry.cost
		delete(c.entries, entry.key)
		c.lru.Remove(e)
	}
	c.entries[key] = c.lru.PushFront(entry{key: key, hash: hash, body: append([]byte{}, body...), cost: cost})
	c.bytes += cost
}

func (c *Cache) Size() (entries, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.bytes
}
