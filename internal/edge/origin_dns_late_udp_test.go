package edge

import (
	"context"
	"testing"
	"time"

	"github.com/miekg/dns"
)

func TestEdgeOriginDNSLateUDPDoesNotWaitForBlockedTCP(t *testing.T) {
	tcpStarted := make(chan struct{}, 1)
	done := make(chan struct{})
	defer close(done)
	resolver := newOriginDNSTestResolver(t, func(w dns.ResponseWriter, q *dns.Msg) {
		select {
		case <-tcpStarted:
			answerOriginDNSTestQuery(t, w, q)
		case <-done:
		}
	}, func(w dns.ResponseWriter, q *dns.Msg) {
		select {
		case tcpStarted <- struct{}{}:
		case <-done:
		}
		<-done
	}, 5*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	before := time.Now()
	got, err := resolver.LookupIP(ctx, "ip4", edgeTestServiceHost+".")
	if err != nil || len(got) != 1 || !got[0].IsLoopback() || time.Since(before) >= 450*time.Millisecond {
		t.Fatalf("late UDP after %s: %v %v", time.Since(before), got, err)
	}
}
