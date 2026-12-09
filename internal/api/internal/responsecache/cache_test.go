package responsecache

import (
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestBackgroundSnapshotCannotReplaceNewerForegroundData(t *testing.T) {
	cache := New[string](time.Minute, nil)
	started := time.Now().Add(-time.Second)
	cache.Set("scope", "new foreground evidence")
	before, _ := cache.Entry("scope")
	cache.SetUnlessUpdatedAfter("scope", "older background evidence", started)
	after, _ := cache.Entry("scope")
	testkit.Require(t, before == after, "background refresh replaced newer evidence or extended its lifetime")
}
