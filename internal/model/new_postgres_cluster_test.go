package model

import (
	"regexp"
	"strings"
	"testing"
)

func TestNewPostgresClusterName(t *testing.T) {
	prefix := strings.Repeat("a", 75)
	found := map[string]bool{}
	for _, name := range []string{strings.Repeat("b", 50), strings.Repeat("b", 51), prefix + "-a", prefix + "-b", strings.Repeat("p", 36) + "-" + prefix, "2-" + prefix} {
		got := NewPostgresClusterName(name, "")
		if found[got] || len(got) > 50 || !regexp.MustCompile("^[a-z][a-z0-9-]*[a-z0-9]$").MatchString(got) || NewPostgresClusterName(got, "") != got || NewPostgresClusterName("", strings.ToUpper(name)) != got {
			t.Fatalf("invalid or colliding name %q for %q", got, name)
		}
		if len(name) <= 50 && got != name {
			t.Fatal(got)
		}
		found[got] = true
	}
	legacy := prefix[:58]
	if NormalizePostgresServiceName(legacy, "") != legacy {
		t.Fatal("renamed existing service")
	}
}
