package testkit

import (
	"encoding/json"
	"errors"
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

func WantErr(t testing.TB, err error, msg ...any) {
	t.Helper()
	if err == nil {
		if len(msg) == 0 {
			t.Fatal("expected error, got nil")
		}
		t.Fatal(msg...)
	}
}

func WantErrf(t testing.TB, err error, format string, args ...any) {
	t.Helper()
	if err == nil {
		t.Fatalf(format, args...)
	}
}

func ErrIs(t testing.TB, err, target error, msg ...any) {
	t.Helper()
	if !errors.Is(err, target) {
		if len(msg) == 0 {
			t.Fatalf("expected error %v, got %v", target, err)
		}
		t.Fatalf("%s: expected error %v, got %v", fmt.Sprint(msg...), target, err)
	}
}

func Err[T any](_ T, err error) error                          { return err }
func Err2[A, B any](_ A, _ B, err error) error                 { return err }
func Err3[A, B, C any](_ A, _ B, _ C, err error) error         { return err }
func Err4[A, B, C, D any](_ A, _ B, _ C, _ D, err error) error { return err }

func Must[T any](v T, err error) func(testing.TB, ...any) T {
	return func(t testing.TB, msg ...any) T {
		t.Helper()
		NoErr(t, err, msg...)
		return v
	}
}

func Must2[A, B any](a A, b B, err error) func(testing.TB, ...any) (A, B) {
	return func(t testing.TB, msg ...any) (A, B) {
		t.Helper()
		NoErr(t, err, msg...)
		return a, b
	}
}

func Must3[A, B, C any](a A, b B, c C, err error) func(testing.TB, ...any) (A, B, C) {
	return func(t testing.TB, msg ...any) (A, B, C) {
		t.Helper()
		NoErr(t, err, msg...)
		return a, b, c
	}
}

func ErrContains(t testing.TB, err error, needle string, msg ...any) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), needle) {
		if len(msg) == 0 {
			t.Fatalf("expected error containing %q, got %v", needle, err)
		}
		t.Fatalf("%s: expected error containing %q, got %v", fmt.Sprint(msg...), needle, err)
	}
}

func ErrIsf(t testing.TB, err, target error, format string, args ...any) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf(format, args...)
	}
}

func CheckNoErr(t testing.TB, err error, msg ...any) {
	t.Helper()
	if err != nil {
		if len(msg) == 0 {
			t.Error(err)
			return
		}
		t.Errorf("%s: %v", fmt.Sprint(msg...), err)
	}
}

func CheckNoErrf(t testing.TB, err error, format string, args ...any) {
	t.Helper()
	if err != nil {
		t.Errorf(format, args...)
	}
}

func CheckWantErr(t testing.TB, err error, msg ...any) {
	t.Helper()
	if err == nil {
		if len(msg) == 0 {
			t.Error("expected error, got nil")
			return
		}
		t.Error(msg...)
	}
}

func CheckWantErrf(t testing.TB, err error, format string, args ...any) {
	t.Helper()
	if err == nil {
		t.Errorf(format, args...)
	}
}

func MustJSON(t testing.TB, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	NoErr(t, err, "json.Marshal")
	return data
}

func UnmarshalJSON(t testing.TB, data []byte, dst any) {
	t.Helper()
	NoErr(t, json.Unmarshal(data, dst), "json.Unmarshal")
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

func CheckEqual[T comparable](t testing.TB, got, want T, label ...string) {
	t.Helper()
	if got != want {
		if len(label) > 0 {
			t.Errorf("%s: got %v, want %v", label[0], got, want)
			return
		}
		t.Errorf("got %v, want %v", got, want)
	}
}

func ContainsAll(t testing.TB, haystack string, needles ...string) {
	t.Helper()
	for _, needle := range needles {
		if !strings.Contains(haystack, needle) {
			t.Fatalf("expected output to contain %q, got:\n%s", needle, haystack)
		}
	}
}

func NotContainsAny(t testing.TB, haystack string, needles ...string) {
	t.Helper()
	for _, needle := range needles {
		if strings.Contains(haystack, needle) {
			t.Fatalf("expected output not to contain %q, got:\n%s", needle, haystack)
		}
	}
}
