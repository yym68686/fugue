package testkit

import (
	"fmt"
	"strings"
	"testing"
)

func NoErr(t testing.TB, err error, msg ...any) {
	t.Helper()
	if err != nil {
		if len(msg) == 0 {
			t.Fatal(err)
		}
		t.Fatalf("%s: %v", fmt.Sprint(msg...), err)
	}
}

func NoErrf(t testing.TB, err error, format string, args ...any) {
	t.Helper()
	if err != nil {
		t.Fatalf(format, args...)
	}
}

func Must[T any](t testing.TB, v T, err error) T {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func Require(t testing.TB, cond bool, args ...any) {
	t.Helper()
	if !cond {
		t.Fatal(args...)
	}
}

func Requiref(t testing.TB, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

func Check(t testing.TB, cond bool, args ...any) {
	t.Helper()
	if !cond {
		t.Error(args...)
	}
}

func Checkf(t testing.TB, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Errorf(format, args...)
	}
}

func Equal[T comparable](t testing.TB, got, want T, label ...string) {
	t.Helper()
	if got != want {
		if len(label) > 0 {
			t.Fatalf("%s: got %v, want %v", label[0], got, want)
		}
		t.Fatalf("got %v, want %v", got, want)
	}
}

func Contains(t testing.TB, haystack, needle string) {
	t.Helper()
	if !strings.Contains(haystack, needle) {
		t.Fatalf("expected output to contain %q, got:\n%s", needle, haystack)
	}
}

func NotContains(t testing.TB, haystack, needle string) {
	t.Helper()
	if strings.Contains(haystack, needle) {
		t.Fatalf("expected output not to contain %q, got:\n%s", needle, haystack)
	}
}
