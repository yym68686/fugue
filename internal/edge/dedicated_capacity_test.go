package edge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgetransfer"
	"fugue/internal/lkgcache"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"github.com/quic-go/quic-go/http3"
)

const capacityServiceAddress = "app.ns.svc.cluster.local:8080"

// Run only with the isolated Linux network and an empty fixture directory.
// This process serves signed publications and the upstream, and owns every
// downstream. Only the system under test is in the 1-CPU Edge cgroup.
func TestDedicatedEdgeCapacity(t *testing.T) {
	if os.Getenv("FUGUE_ISOLATED_CAPACITY_LAB") != "1" {
		t.Skip("opt in to isolated capacity lab")
	}
	const dir = "/lab"
	const host = "app.example.test"
	const keyID = "key-a"
	const signing = "fixture-signing-0123456789abcdef01234567"
	const reader = "fixture-reader-0123456789abcdef012345678"
	const apiName = "lab-api.example.test"
	const gateway = "127.0.0.1:18443"
	n := testkit.Must(strconv.Atoi(os.Getenv("FLOWS")))(t)
	count := testkit.Must(strconv.Atoi(os.Getenv("POOLS")))(t)
	soak := testkit.Must(time.ParseDuration(os.Getenv("HOLD")))(t)
	ramp := testkit.Must(time.ParseDuration(os.Getenv("RAMP")))(t)
	wire := os.Getenv("PROTO")
	service := os.Getenv("CAPACITY_ROUTE") == "service"
	originHost, originProto := "origin.example.test", 2
	if service {
		originHost, originProto = capacityServiceAddress, 1
	}
	probeInterval := 15 * time.Second
	if interval := os.Getenv("PROBE_INTERVAL"); interval != "" {
		probeInterval = testkit.Must(time.ParseDuration(interval))(t)
		if probeInterval < time.Second {
			t.Fatal("probe pacing requires at least 1s between rounds")
		}
	}
	if n <= 0 || count <= 0 || count > n || count > 20000 || n > 20000 || soak < 0 || ramp < 0 || wire != "2" && wire != "3" {
		t.Fatal("invalid lab shape")
	}
	ptrs := testkit.Must(net.Interfaces())(t)
	for _, v := range ptrs {
		if v.Flags&net.FlagLoopback == 0 {
			t.Fatal("lab requires --network none")
		}
	}
	write := func(path string, raw []byte) {
		t.Helper()
		mustNoErr(t, lkgcache.AtomicWriteFile(filepath.Join(dir, path), raw, 0600))
	}
	var ready, origin, early, wrong, duplicates, handshakes, peak, readouts, probes atomic.Int64
	var seen, arrivals, observed sync.Map
	type arrival struct{ headers, read time.Time }
	var finish sync.Once
	release := make(chan struct{})
	closeAll := func() { finish.Do(func() { close(release) }) }
	payload := bytes.Repeat([]byte{'s'}, 1456108)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, used := seen.LoadOrStore(r.URL.Path, true); used {
			duplicates.Add(1)
		}
		if r.Header.Get("X-Fugue-Release-Id") != "release-a" || r.Header.Get(edgeRequestIDHeader) == "" || r.ProtoMajor != originProto || r.Host != originHost || r.Header.Get(gatewayProof) != "" {
			wrong.Add(1)
			w.WriteHeader(403)
			return
		}
		// Count only fully written responses. Each ID must also appear
		// exactly once in the Edge facts with the same byte counts.
		var responseBytes int
		emit := func(data string) bool {
			size, err := io.WriteString(w, "data: "+data+"\n\n")
			responseBytes += size
			if err == nil {
				w.(http.Flusher).Flush()
			}
			return err == nil
		}
		complete := func() {
			if !service {
				return
			}
			id := r.Header.Get(edgeRequestIDHeader)
			if _, reused := observed.LoadOrStore(id, [2]int{int(r.ContentLength), responseBytes}); reused {
				duplicates.Add(1)
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if r.Method == http.MethodPost {
			headers := time.Now()
			b, err := io.ReadAll(r.Body)
			arrivals.Store(r.URL.Path, arrival{headers, time.Now()})
			if err != nil || !bytes.Equal(b, payload) {
				wrong.Add(1)
				w.WriteHeader(400)
				return
			}
			probes.Add(1)
			if n, err := io.WriteString(w, "data: ok\n\n"); err == nil {
				responseBytes = n
				complete()
			}
			return
		}
		origin.Add(1)
		cur := ready.Add(1)
		defer ready.Add(-1)
		for old := peak.Load(); cur > old; old = peak.Load() {
			if peak.CompareAndSwap(old, cur) {
				break
			}
		}
		if !emit("start") {
			early.Add(1)
			return
		}
		timer := time.NewTicker(10 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-release:
				if emit("end") {
					complete()
				}
				return
			case <-r.Context().Done():
				early.Add(1)
				return
			case <-timer.C:
				if !emit("ping") {
					early.Add(1)
					return
				}
			}
		}
	}))
	leaf, priv := testCaddyTLSKeyPairAt(t, "instance-a.origin.example.test", time.Now().Add(-time.Hour), time.Now().Add(4*time.Hour))
	if service {
		server.Start()
	} else {
		server.EnableHTTP2 = true
		server.TLS = &tls.Config{Certificates: []tls.Certificate{testkit.Must(tls.X509KeyPair([]byte(leaf), []byte(priv)))(t)}}
		server.StartTLS()
	}
	defer server.Close()
	defer closeAll()
	ca := []byte(leaf + "\n")
	s, g, k := eventFixture(t, netip.MustParseAddrPort(server.Listener.Addr().String()), ca)
	b, _ := s.Bundle()
	b.EdgeID = ""
	b.Issuer = "fugue-edge-control"
	b.Generation = "capacity"
	b.Version = groupPublicationVersion(b.Generation, 1, 0)
	var readerFile, readerKey string
	if service {
		readerFile, readerKey = writeInventoryProducerKeyringFixture(t, b.EdgeGroupID)
		route := &b.Routes[0]
		route.RuntimeEdgeGroupID = b.EdgeGroupID
		route.UpstreamKind = model.EdgeRouteUpstreamKindKubernetesService
		route.UpstreamScope = model.EdgeRouteUpstreamScopeLocalService
		route.UpstreamURL, route.ServicePort = "http://"+capacityServiceAddress, 8080
		route.Upstreams[0].UpstreamURL = route.UpstreamURL
	}
	b = bundleauth.SignEdgeRouteBundleWithKeyring(b, bundleauth.NewKeyring(signing, keyID, "", "", nil), 2*time.Hour)
	if time.Until(b.ValidUntil) <= ramp+soak {
		t.Fatal("fixture authorization would expire before the end of the hold")
	}
	verifier := filepath.Join(dir, "verifier")
	if service {
		verifier = filepath.Join(t.TempDir(), "verifier")
	}
	writeEdgeVerifierKeyring(t, verifier, b.EdgeGroupID, keyID, []byte(signing))
	for name, value := range map[string]string{"edge_id": s.Config.EdgeID, "edge_group_id": s.Config.EdgeGroupID, "instance_uid": "lab-owner", "slot": "a", "release_epoch": strings.Repeat("a", 40)} {
		write("identity/"+name, []byte(value))
	}
	var renew func()
	if !service {
		write("endpoint.pub", k.Public().(ed25519.PublicKey))
		write("ca.pem", ca)
		write("reader", []byte(reader))
		mustNoErr(t, os.Mkdir(filepath.Join(dir, "leases"), 0700))
		renew = func() {
			ep := g.Endpoint
			ep.Issued = time.Now()
			ep.Until = ep.Issued.Add(12 * time.Minute)
			grant := signEventGrant(t, ep, k)
			write("leases/endpoints.json", testkit.Must(json.Marshal([]eventGrant{grant}))(t))
		}
		renew()
	}
	cert, secret := testCaddyTLSKeyPairAt(t, host, time.Now().Add(-time.Hour), time.Now().Add(4*time.Hour))
	root := x509.NewCertPool()
	root.AppendCertsFromPEM([]byte(cert))
	start := make(chan struct{}, 1)
	control := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case edgeControlBundlePath:
			allowed := r.Header.Get("Authorization") == "Bearer "+reader
			if service {
				allowed = isProjectedReader(readerKey, s.Config.EdgeID, b.EdgeGroupID, r) && r.URL.Query().Get("edge_id") == s.Config.EdgeID && r.URL.Query().Get("edge_group_id") == b.EdgeGroupID
			}
			if !allowed {
				w.WriteHeader(403)
				return
			}
			w.Header().Set("ETag", strconv.Quote(b.Version))
			w.Header().Set(edgeControlGroupHeader, b.EdgeGroupID)
			w.Header().Set(edgeControlGenerationHeader, b.Generation)
			w.Header().Set(edgeControlPublicationHeader, "1")
			w.Header().Set(edgeControlRecoveryEpochHeader, "0")
			if r.Header.Get("If-None-Match") == strconv.Quote(b.Version) {
				w.WriteHeader(304)
				return
			}
			_ = json.NewEncoder(w).Encode(b)
		case "/v1/edge/transfer-receipts":
			if service {
				t.Error("Service route used the instance receipt endpoint")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			data, err := io.ReadAll(r.Body)
			var batch edgetransfer.Batch
			if err != nil || json.Unmarshal(data, &batch) != nil || !batch.Valid() {
				w.WriteHeader(400)
				return
			}
			f, err := os.OpenFile("/lab/collected", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
			if err != nil {
				w.WriteHeader(500)
				return
			}
			if _, err = f.Write(append(data, '\n')); err == nil {
				err = f.Sync()
			}
			_ = f.Close()
			if err != nil {
				w.WriteHeader(500)
				return
			}
			_ = json.NewEncoder(w).Encode(edgetransfer.Ack{Digest: eventHash(data)})
		case "/v1/edge/nodes/" + s.Config.EdgeID + "/desired-state":
			_ = json.NewEncoder(w).Encode(edgeDesiredStateEnvelope{DesiredState: edgeDesiredState{
				EdgeID: s.Config.EdgeID, EdgeGroupID: s.Config.EdgeGroupID, WorkloadMode: "dynamic",
			}})
		case "/v1/edge/heartbeat":
			var heartbeat struct {
				Draining *bool `json:"draining"`
			}
			if err := json.NewDecoder(r.Body).Decode(&heartbeat); err != nil || heartbeat.Draining == nil || *heartbeat.Draining {
				t.Error("capacity lab requires an admitted Edge heartbeat")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(204)
			select {
			case start <- struct{}{}:
			default:
			}
		case "/v1/edge/domains/" + host + "/tls-bundle":
			_ = json.NewEncoder(w).Encode(map[string]any{"certificate": caddyTLSCertificateBundle{CertificatePEM: cert, PrivateKeyPEM: secret}})
		default:
			w.WriteHeader(404)
		}
	}))
	ctrl, key := testCaddyTLSKeyPairAt(t, apiName, time.Now().Add(-time.Hour), time.Now().Add(4*time.Hour))
	control.TLS = &tls.Config{Certificates: []tls.Certificate{testkit.Must(tls.X509KeyPair([]byte(ctrl), []byte(key)))(t)}}
	control.StartTLS()
	defer control.Close()
	write("core.pem", []byte(ctrl))
	api := "https://" + net.JoinHostPort(apiName, strconv.Itoa(control.Listener.Addr().(*net.TCPAddr).Port))
	routeEnv := "FUGUE_EDGE_ROUTE_BUNDLE_URL=" + api + edgeControlBundlePath + "\n"
	if service {
		routeEnv = capacityServiceGateway(t, server.Listener.Addr().String(), s.Config.EdgeID, api, readerFile, b, verifier, write)
	}
	write("env", []byte("FUGUE_EDGE_WORKLOAD_MODE=dynamic\nFUGUE_API_URL="+api+"\n"+routeEnv))
	select {
	case <-start:
	case <-time.After(65 * time.Second):
		t.Fatal("no Edge heartbeat")
	}
	tlsCfg := &tls.Config{ServerName: host, RootCAs: root}
	mk := func(h string) http.RoundTripper {
		if h == "3" {
			return &http3.Transport{TLSClientConfig: tlsCfg.Clone()}
		}
		return &http.Transport{TLSClientConfig: tlsCfg.Clone(), ForceAttemptHTTP2: true, MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1, IdleConnTimeout: 2 * time.Minute}
	}
	dispose := func(tr http.RoundTripper) {
		switch c := tr.(type) {
		case *http.Transport:
			c.CloseIdleConnections()
		case *http3.Transport:
			_ = c.Close()
		}
	}
	pools := make([]http.RoundTripper, count)
	for i := range pools {
		pools[i] = mk(wire)
	}
	defer func() {
		for _, c := range pools {
			dispose(c)
		}
	}()
	var wg sync.WaitGroup
	var failed, rejected, completed, opened atomic.Int64
	lat := make(chan int64, n)
	launch := time.Now()
	one := func(i int) {
		defer wg.Done()
		started := time.Now()
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
			if !info.Reused {
				handshakes.Add(1)
			}
		}})
		req, _ := http.NewRequestWithContext(ctx, "GET", "https://"+gateway+"/events/"+strconv.Itoa(i), nil)
		req.Host = host
		req.Header.Set("Accept", "text/event-stream")
		res, err := pools[i%count].RoundTrip(req)
		if err != nil {
			if failed.Add(1) <= 2 {
				t.Logf("load %v", err)
			}
			return
		}
		defer res.Body.Close()
		if res.StatusCode == 503 {
			rejected.Add(1)
			return
		}
		if res.StatusCode != 200 || strconv.Itoa(res.ProtoMajor) != wire {
			failed.Add(1)
			return
		}
		scanner := bufio.NewScanner(res.Body)
		if !scanner.Scan() || scanner.Text() != "data: start" {
			failed.Add(1)
			return
		}
		lat <- time.Since(started).Microseconds()
		opened.Add(1)
		end := false
		for scanner.Scan() {
			switch scanner.Text() {
			case "data: end":
				end = true
			case "data: ping":
				readouts.Add(1)
			case "":
			default:
				failed.Add(1)
				return
			}
		}
		if !end || scanner.Err() != nil {
			if failed.Add(1) <= 5 {
				t.Logf("first premature SSE id=%d age=%v end=%v err=%v", i, time.Since(started), end, scanner.Err())
			}
			return
		}
		completed.Add(1)
	}
	for i := 0; i < n; i++ {
		if delay := time.Until(launch.Add(ramp * time.Duration(i) / time.Duration(n))); delay > 0 {
			time.Sleep(delay)
		}
		wg.Add(1)
		go one(i)
	}
	deadline := time.Now().Add(50 * time.Second)
	for opened.Load()+rejected.Load()+failed.Load() < int64(n) && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("ramp open=%d live=%d rejected=%d failed=%d elapsed=%s", opened.Load(), ready.Load(), rejected.Load(), failed.Load(), time.Since(launch))
	stats := func(ms []int64) map[string]int64 {
		if len(ms) == 0 {
			return nil
		}
		slices.Sort(ms)
		pct := func(p float64) int64 { return ms[int(math.Ceil(float64(len(ms))*p))-1] }
		return map[string]int64{"n": int64(len(ms)), "p50": pct(.50), "p95": pct(.95), "p99": pct(.99), "max": ms[len(ms)-1]}
	}
	timings := map[string][]int64{}
	var unsuccessful int
	// Retain only numeric timings for slow or failed synthetic probes.
	// Keep failed attempts out of the successful latency percentiles.
	var exceptions []map[string]any
	probePools := map[string]http.RoundTripper{wire: pools[0]}
	for _, proto := range []string{"2", "3"} {
		if proto != wire {
			probePools[proto] = mk(proto)
			defer dispose(probePools[proto])
		}
	}
	index := 0
	doProbe := func(h string, fresh bool) {
		index++
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		var reused atomic.Bool
		var up, connected atomic.Int64
		var localPort atomic.Int32
		var drops map[string]int64
		if h == "3" {
			drops = labUDPDrops(t)
		}
		at := time.Now()
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			GotConn: func(in httptrace.GotConnInfo) {
				connected.Store(time.Since(at).Microseconds())
				reused.Store(in.Reused)
				if a, ok := in.Conn.LocalAddr().(*net.UDPAddr); ok {
					localPort.Store(int32(a.Port))
				}
			},
			WroteRequest: func(info httptrace.WroteRequestInfo) {
				if info.Err == nil {
					up.Store(time.Since(at).Microseconds())
				}
			},
		})
		c := probePools[h]
		if fresh {
			c = mk(h)
			defer dispose(c)
		}
		r, _ := http.NewRequestWithContext(ctx, "POST", fmt.Sprintf("https://%s/probe/%d", gateway, index), bytes.NewReader(payload))
		r.GetBody = nil
		r.Host = host
		r.Header.Set("Accept", "text/event-stream")
		var status int
		var first int64
		var okBody bool
		var origin arrival
		defer func() {
			if okBody && first < 250000 {
				return
			}
			event := map[string]any{
				"start_ms": at.UnixMilli(), "elapsed_us": time.Since(at).Microseconds(),
				"protocol": h, "fresh": fresh, "reused": reused.Load(), "status": status,
				"ok": okBody, "connected_us": connected.Load(), "wrote_us": up.Load(),
				"first_us": first,
			}
			if !origin.headers.IsZero() {
				event["origin_us"] = origin.headers.Sub(at).Microseconds()
				event["read_us"] = origin.read.Sub(at).Microseconds()
			}
			exceptions = append(exceptions, event)
		}()
		res, err := c.RoundTrip(r)
		if err != nil {
			unsuccessful++
			t.Logf("probe %d h%s fresh=%t reused=%t connected_us=%d upload_us=%d: %v", index, h, fresh, reused.Load(), connected.Load(), up.Load(), err)
			return
		}
		defer res.Body.Close()
		buf := make([]byte, 1)
		_, err = io.ReadFull(res.Body, buf)
		if err == nil {
			first = time.Since(at).Microseconds()
		}
		status = res.StatusCode
		rest, e := io.ReadAll(res.Body)
		if got, ok := arrivals.LoadAndDelete(r.URL.Path); ok {
			origin = got.(arrival)
		}
		if e != nil || err != nil || string(append(buf, rest...)) != "data: ok\n\n" || res.StatusCode != 200 || strconv.Itoa(res.ProtoMajor) != h {
			unsuccessful++
			t.Logf("probe %d status=%d err=%v", index, res.StatusCode, err)
			return
		}
		key := "h" + h + "_new"
		if reused.Load() {
			key = "h" + h + "_reused"
		}
		if origin.headers.IsZero() {
			t.Fatalf("missing origin timestamps for probe %d", index)
		}
		okBody = true
		headers, read := origin.headers.Sub(at).Microseconds(), origin.read.Sub(at).Microseconds()
		timings[key+"_connected"] = append(timings[key+"_connected"], connected.Load())
		timings[key+"_origin"] = append(timings[key+"_origin"], headers)
		timings[key+"_read"] = append(timings[key+"_read"], read)
		if h == "3" {
			after := labUDPDrops(t)
			server := fmt.Sprintf("%04X", netip.MustParseAddrPort(gateway).Port())
			client := fmt.Sprintf("%04X", localPort.Load())
			for side, port := range map[string]string{"edge": server + ":" + client, "listener": server + ":0000", "client": client + ":0000"} {
				if count := after[port] - drops[port]; count > 0 {
					t.Logf("probe=%d %s %s_udp_drops=%d first_us=%d", index, key, side, count, first)
				}
			}
		}
		if first >= 250000 {
			t.Logf("probe=%d %s connected_us=%d upload_us=%d origin_us=%d read_us=%d first_us=%d", index, key, connected.Load(), up.Load(), headers, read, first)
		}
		timings[key] = append(timings[key], first)
		if up.Load() != 0 {
			timings[key+"_wrote"] = append(timings[key+"_wrote"], up.Load())
		}
	}
	began := time.Now()
	until := began.Add(soak)
	nextRenew := began.Add(5 * time.Minute)
	slowest := ready.Load()
	rounds := 0
	for {
		rounds++
		for _, h := range []string{"2", "3"} {
			doProbe(h, false)
			doProbe(h, true)
		}
		slowest = min(slowest, ready.Load())
		if rounds%4 == 0 {
			t.Logf("steady elapsed=%s active=%d probes=%d ok=%d lost=%d", time.Since(began), ready.Load(), index, probes.Load(), early.Load())
		}
		if renew != nil && time.Now().After(nextRenew) {
			renew()
			nextRenew = time.Now().Add(5 * time.Minute)
		}
		if rounds >= 3 && (time.Now().After(until) || slowest < int64(n) || unsuccessful > 1) {
			break
		}
		if time.Now().Before(until) {
			time.Sleep(min(probeInterval, time.Until(until)))
		}
	}
	held := time.Since(began)
	closeAll()
	wg.Wait()
	close(lat)
	var lats []int64
	for us := range lat {
		lats = append(lats, us)
	}
	series := map[string]any{}
	for k, v := range timings {
		series[k] = stats(v)
	}
	data := map[string]any{"n": n, "pools": count, "proto": wire, "connections": handshakes.Load(), "peak": peak.Load(), "min_live": slowest, "opened": opened.Load(), "completed": completed.Load(), "reject": rejected.Load(), "failed": failed.Load(), "premature": early.Load(), "duplicate": duplicates.Load(), "wrong": wrong.Load(), "origin": origin.Load(), "post": index, "post_received": probes.Load(), "post_failed": unsuccessful, "probes_us": series, "sse_us": stats(lats), "pings": readouts.Load(), "steady_seconds": held.Seconds(), "probe_interval": probeInterval.String()}
	if len(exceptions) > 0 {
		data["probe_exceptions"] = exceptions
	}
	if service {
		// Origin-side IDs are fixture-only. Publish aggregate counts.
		server.Close()
		byID := make(map[string][2]int)
		observed.Range(func(k, v any) bool {
			byID[k.(string)] = v.([2]int)
			return true
		})
		write("origin.json", testkit.Must(json.Marshal(byID))(t))
		data["origin_responses"] = len(byID)
	}
	report, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("RESULT %s", report)
	write("result", report)
	if count == n && handshakes.Load() != int64(n) {
		t.Errorf("independent streams require %d distinct connections, got %d", n, handshakes.Load())
	}
	for _, key := range []string{"h2_new", "h2_reused", "h3_new", "h3_reused"} {
		bucket := stats(timings[key])
		if bucket["n"] == 0 || bucket["p99"] >= 1_000_000 || bucket["max"] >= 2_000_000 {
			t.Errorf("POST first body byte outside target for %s: %v", key, bucket)
		}
	}
	if held < soak || failed.Load() != 0 || rejected.Load() != 0 || early.Load() != 0 || slowest != int64(n) || completed.Load() != int64(n) || origin.Load() != int64(n) || unsuccessful != 0 || duplicates.Load() != 0 || wrong.Load() != 0 || probes.Load() != int64(index) {
		t.Fatal("capacity conditions not met")
	}
}

// Both ends run in one isolated network namespace. Snapshot the actual
// per-socket counters before closing a short-lived HTTP/3 transport.
func labUDPDrops(t *testing.T) map[string]int64 {
	t.Helper()
	drops := map[string]int64{}
	for _, path := range []string{"/proc/net/udp", "/proc/net/udp6"} {
		b, err := os.ReadFile(path)
		if os.IsNotExist(err) && path == "/proc/net/udp6" {
			continue
		}
		mustNoErr(t, err)
		for _, row := range strings.Split(string(b), "\n") {
			fields := strings.Fields(row)
			if len(fields) < 13 || fields[0] == "sl" {
				continue
			}
			value := testkit.Must(strconv.ParseInt(fields[len(fields)-1], 10, 64))(t)
			_, local, _ := strings.Cut(fields[1], ":")
			_, remote, _ := strings.Cut(fields[2], ":")
			drops[local+":"+remote] += value
		}
	}
	return drops
}

// The receiver, its upstream and the authority run outside the Edge cgroup.
// The host gets only the peer identity and public verifier. It cannot contact
// the original publishing authority with the receiver's credentials.
func capacityServiceGateway(t *testing.T, origin, node, api, readerFile string, b model.EdgeRouteBundle, verifier string, write func(string, []byte)) string {
	t.Helper()
	probe := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
	addr := netip.MustParseAddrPort(probe.Addr().String())
	mustNoErr(t, probe.Close())
	now := time.Now()
	// Cover the ramp and the entire hold. A one-hour peer identity
	// expires before the final probes of a one-hour measurement.
	ca, _, leaf := relayFixtureCertificatesUntil(t, now, b.ValidUntil)
	receiver := gatewayConfig{Node: "receiver-a", Peer: node, Group: b.EdgeGroupID, Address: addr, PeerSAN: "sender.example.test", RouteHost: "receiver.example.test", Role: "receiver"}
	sender := gatewayConfig{Node: node, Peer: receiver.Node, Group: b.EdgeGroupID, Address: addr, PeerSAN: receiver.RouteHost, RouteHost: receiver.RouteHost, Role: "sender"}
	sink := NewService(config.EdgeConfig{EdgeID: receiver.Node, EdgeGroupID: receiver.Group}, log.New(io.Discard, "", 0))
	sink.RouteBundleSource = RouteBundleSourceConfig{URL: api + edgeControlBundlePath, BootstrapIP: "127.0.0.1", BootstrapCAFile: "/lab/core.pem", VerifierKeyringFile: verifier}
	sink.InventoryProducer.IdentityKeyringFile = readerFile
	sink.recordSyncSuccess(b, "", now, false)
	tr := newDefaultEdgeProxyTransport().(*http.Transport)
	tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != capacityServiceAddress {
			return nil, fmt.Errorf("unexpected Service destination %q", address)
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", origin)
	}
	t.Cleanup(tr.CloseIdleConnections)
	sink.proxyBase = tr
	sinkDir := writeGatewayFixture(t, ca, receiver, leaf(sender.PeerSAN, 2))
	hostDir := writeGatewayFixture(t, ca, sender, leaf(receiver.PeerSAN, 3))
	pub, key := testkit.Must2(ed25519.GenerateKey(nil))(t)
	mustNoErr(t, os.WriteFile(filepath.Join(sinkDir, "route-signing.seed"), key.Seed(), 0600))
	mustNoErr(t, sink.installRouteBundleBootstrap())
	peer, listener, err := sink.configureGateway(sinkDir)
	mustNoErr(t, err)
	go func() {
		if err := peer.ServeTLS(listener, "", ""); err != nil && err != http.ErrServerClosed {
			t.Errorf("capacity receiver: %v", err)
		}
	}()
	t.Cleanup(func() { _ = peer.Close() })
	for _, name := range []string{"gateway.json", "identity.pem", "ca.pem"} {
		write("pair/"+name, testkit.Must(os.ReadFile(filepath.Join(hostDir, name)))(t))
	}
	write("pair/projection.pub", pub)
	uri := "https://" + net.JoinHostPort(sender.RouteHost, strconv.Itoa(int(addr.Port()))) + edgeControlBundlePath
	pin := eventHash(testkit.Must(os.ReadFile(filepath.Join(hostDir, "gateway.json")))(t))
	return "FUGUE_EDGE_SERVICE_GATEWAY_DIR=/lab/pair\nFUGUE_EDGE_GATEWAY_SHA256=" + pin + "\nFUGUE_EDGE_ROUTE_BUNDLE_URL=" + uri + "\n"
}
