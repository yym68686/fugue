package kubeadmission

import "testing"

func TestLoopbackReservationsAreDistinct(t *testing.T) {
	seen := make(map[string]bool)
	for range 3 {
		address := reserveLoopback(t).Addr().String()
		if seen[address] {
			t.Fatalf("duplicate reserved endpoint %s", address)
		}
		seen[address] = true
	}
}

func TestOnlyLocalBindCollisionIsRetryable(t *testing.T) {
	for _, c := range []struct {
		log  string
		want bool
	}{
		{`{"error":"listen tcp 127.0.0.1:34801: bind: address already in use"}`, true},
		{"listen tcp 0.0.0.0:34801: bind: address already in use", false},
		{"dial tcp 127.0.0.1:34801: connect: connection refused", false},
		{"listen tcp 127.0.0.1:34801: bind: permission denied", false},
		{"TLS handshake failed", false},
	} {
		if got := isLoopbackBindCollision(c.log); got != c.want {
			t.Errorf("%q: got %t, want %t", c.log, got, c.want)
		}
	}
}
