package edge

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFlowStallSamplesAndRecovery(t *testing.T) {
	const stat = "some avg10=40.50 avg60=80 total=50000\nfull avg10=11.25 avg60=20 total=22000"
	if avgStall(stat, "some") != 40.5 || avgStall(stat, "full") != 11.25 {
		t.Fatal("lost PSI sample")
	}
	for _, v := range []string{"-1", "Inf", "NaN", "101", "bad"} {
		if avgStall("some avg10="+v, "some") != 0 {
			t.Fatal("invalid PSI changed dispatch", v)
		}
	}
	c := fixedFlowControl(100, 100)
	c.last.pressure = resourcePressure{CPU: 50, Disk: 12, Network: 97}
	c.tuneWindowLocked(0)
	if c.dispatchLimit != flowNetwork || c.window != 20 || !c.diskCongested() {
		t.Fatal("tightest resource not selected", c.dispatchLimit, c.window)
	}
	c.last.pressure = resourcePressure{CPU: 90}
	c.tuneWindowLocked(0)
	if c.window != 10 || c.dispatchLimit != flowCPU {
		t.Fatal("CPU contention did not shrink window", c.window)
	}
	c.last.pressure = resourcePressure{}
	c.tuneWindowLocked(0)
	if c.window <= 10 || c.window > 13 || c.diskCongested() {
		t.Fatal("unbounded recovery", c.window)
	}
	for i := 0; i < 20; i++ {
		c.tuneWindowLocked(0)
	}
	if c.window != 100 {
		t.Fatal("window did not recover")
	}
	c.active = 100
	c.pendingBytes.Store(8192)
	c.tuneWindowLocked(75)
	if c.window != 25 || c.dispatchLimit != flowDownstream {
		t.Fatal("slow downloads not charged", c.window)
	}
}

func TestTransferBudgetDoesNotEvictAndNeverGuessesAReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage")
	now := time.Now()
	remaining := int64(0)
	sample := transferObservation{Node: "edge", At: now.Add(-time.Second), Expires: now.Add(time.Minute), Remaining: &remaining, Link: 10000, Used: 2000}
	c := fixedFlowControl(4, 8)
	active := requireEdgeFlow(t, c, "peer")
	c.node, c.transferPath = "edge", path
	c.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 64 << 20} }
	write := func() {
		raw, err := json.Marshal(sample)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		c.nextSample = time.Time{}
	}
	write()
	if c.admissionLimit(now) != flowQuota || c.active != 1 || c.window != 0 || c.relayCapacity(now) != 0 {
		t.Fatal("quota hold failed or evicted existing work")
	}
	_, err := c.acquire(t.Context(), "other")
	var rejection *flowRejection
	if !errors.As(err, &rejection) || rejection.Reason != flowQuota || rejection.Pressure.Remaining == nil || *rejection.Pressure.Remaining != 0 {
		t.Fatal("quota denial missing evidence", err)
	}
	remaining = 100000
	sample.Node = "foreign"
	write()
	if c.admissionLimit(now) != flowUnknownTransfer {
		t.Fatal("accepted another node's receipt")
	}
	sample.Node = "edge"
	sample.Expires = now
	write()
	if c.admissionLimit(now) != flowUnknownTransfer {
		t.Fatal("stale sample renewed allowance")
	}
	sample.Expires = now.Add(time.Minute)
	write()
	if c.admissionLimit(now) != flowAvailable || c.last.pressure.Network != 20 {
		t.Fatal("fresh allowance did not restore service")
	}
	active.finish()
	checkFlowDrained(t, c)
}

func TestOriginPressureDoesNotSpreadAcrossReleasesOrTenants(t *testing.T) {
	c := fixedFlowControl(40, 40)
	acquire := func(tenant, origin string) *edgeFlow {
		f, err := c.acquireRequest(t.Context(), tenant, flowRequest{bytes: edgeFlowWorkingSet, originKey: origin})
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	f1 := acquire("tenant", "deployment1")
	f2 := acquire("tenant", "deployment1")
	f1.recordOrigin(503, false)
	f1.headers()
	q := flowRequest{originKey: "deployment1", bytes: edgeFlowWorkingSet}
	_, err := c.acquireRequest(t.Context(), "tenant", q)
	var rejection *flowRejection
	if !errors.As(err, &rejection) || rejection.Limit != flowOrigin || rejection.OriginWindow != 1 {
		t.Fatal("blocked origin did not shed work", err)
	}
	acquire("tenant", "deployment2").finish()
	acquire("other", "deployment1").finish()
	f2.recordOrigin(200, false)
	f2.headers()
	acquire("tenant", "deployment1").finish()
	f1.finish()
	f2.finish()
	checkFlowDrained(t, c)
}

func TestDiskPressureStreamsWithOriginalSizeGuard(t *testing.T) {
	service, _ := recoveryService(t, recoveryConfig(t), "http://127.0.0.1:1")
	service.flows.last.pressure.Disk = 30
	body := bytes.Repeat([]byte("a"), 65536)
	req, reads := recoveryRequest(body, "text/event-stream", "application/json")
	obs := &edgeProxyObservation{SSE: true, Upload: true}
	handled, status := service.bufferRequestBodyForOrigin(httptest.NewRecorder(), req, obs)
	if handled || status != 0 || reads.n.Load() != 0 || obs.RequestBodyBufferReason != string(flowDisk) || !obs.RequestBodyStreamFallback {
		t.Fatal("missing unconsumed fallback", handled, status, obs.RequestBodyBufferReason)
	}
	var data bytes.Buffer
	if _, err := data.ReadFrom(req.Body); err != nil || !bytes.Equal(data.Bytes(), body) {
		t.Fatal("fallback lost request", err)
	}
	var metrics strings.Builder
	service.flows.writeMetrics(&metrics)
	if !strings.Contains(metrics.String(), "fugue_edge_flow_io_stall_percent 30") {
		t.Fatal("missing I/O pressure metric")
	}
}

func TestHealthyOriginProgressWhileAnotherOriginWaits(t *testing.T) {
	c := fixedFlowControl(3, 8)
	first, err := c.acquireRequest(t.Context(), "tenant", flowRequest{bytes: edgeFlowWorkingSet, originKey: "congested"})
	if err != nil {
		t.Fatal(err)
	}
	first.recordOrigin(429, false)
	acquire := func(origin string) <-chan *edgeFlow {
		done := make(chan *edgeFlow, 1)
		go func() {
			f, err := c.acquireRequest(t.Context(), "tenant", flowRequest{bytes: edgeFlowWorkingSet, wait: 2 * time.Second, originKey: origin})
			if err != nil {
				t.Errorf("%s: %v", origin, err)
			}
			done <- f
		}()
		return done
	}
	busy := acquire("congested")
	waitForFlowQueue(t, c, 1)
	free := <-acquire("other")
	if free == nil {
		t.Fatal("unaffected origin starved")
	}
	free.finish()
	first.headers()
	next := <-busy
	if next == nil {
		t.Fatal("backlogged request lost")
	}
	next.finish()
	first.finish()
	checkFlowDrained(t, c)
}

func TestTransferReadExpiresBeforeSamplerAndUnknownIsNotZero(t *testing.T) {
	c := fixedFlowControl(8, 8)
	var metrics strings.Builder
	c.writeMetrics(&metrics)
	if strings.Contains(metrics.String(), "link_utilization") || strings.Contains(metrics.String(), "transfer_remaining") {
		t.Fatal("reported missing observations as zero")
	}
	c.node, c.transferPath = "local", filepath.Join(t.TempDir(), "usage")
	now := time.Now()
	exp := now.Add(100 * time.Millisecond)
	n := int64(500)
	data, err := json.Marshal(transferObservation{Node: c.node, At: now.Add(-time.Second), Expires: exp, Link: 10000, Used: 1000, Remaining: &n})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.transferPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	c.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 64 << 20} }
	c.nextSample = time.Time{}
	if c.admissionLimit(now) != flowAvailable || c.dispatchLimit != flowNearQuota || c.window >= c.capacity || !c.nextSample.Equal(exp) {
		t.Fatal("missing quota pacing or early expiration", c.capacity, c.window, c.dispatchLimit)
	}
	if c.admissionLimit(exp) != flowUnknownTransfer {
		t.Fatal("expired allowance remained available")
	}
}
