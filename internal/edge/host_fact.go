package edge

import (
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
)

const factLifetime = time.Minute

// The private peer reports measurements, never a log line, upstream address,
// HTTP header, request path or arbitrary error. The receiving Worker resolves
// ownership from the exact projection it gave the peer. Use the normal fact
// encoder on both sides so derived classifications have a single definition.
type hostRequestFact struct {
	Completed                                                              time.Time
	Bundle, Host, Prefix, Generation, Decision                             string
	Tenant, App, Runtime, Release                                          string
	ID, Trace, Protocol, Method                                            string
	Status                                                                 int
	Duration, TTFB, Upstream, Dispatch, BeforeOrigin                       time.Duration
	Read, First, Last, Gap, Final, Buffer, Disk                            time.Duration
	Connect, DNS, Acquire, OriginWrite, OriginFirst, OriginTotal           time.Duration
	Write, MaxWrite                                                        time.Duration
	Declared, Received, BufferedBytes, Sent, ReadCalls, AvgBPS, SlowWrites int64
	Buffered, Canceled, Rejected, Probe, Upload, Streaming, SSE, WebSocket bool
	Proxied, Connected, Reused, WroteHeaders, WroteRequest, BodyEOF        bool
	DNSFailed, ConnectFailed, OriginFailed, BufferFailed, WriteFailed      bool
	StreamFallback, PeerFallback, FallbackHit                              bool
	Cache, ServiceOutcome                                                  string
}

func hostFactFor(o edgeProxyObservation) hostRequestFact {
	r := o.Route
	return hostRequestFact{
		Completed: time.Now().UTC(), Bundle: o.BundleVersion, Host: r.Hostname, Prefix: model.NormalizeAppRoutePathPrefix(r.PathPrefix),
		Generation: r.RouteGeneration, Decision: r.DecisionID, Tenant: r.TenantID, App: r.AppID, Runtime: r.RuntimeID, Release: o.ReleaseID,
		ID: o.EdgeRequestID, Trace: o.TraceID, Protocol: o.Protocol, Method: o.Method, Status: o.StatusCode,
		Duration: o.Duration, TTFB: o.TTFB, Upstream: o.Upstream, Dispatch: o.DispatchWait, BeforeOrigin: o.BeforeOrigin,
		Read: o.BodyReadBlock, First: o.FirstBodyByte, Last: o.LastBodyByte, Gap: o.MaxReadGap, Final: o.FinalReadWait, Buffer: o.RequestBodyBuffer, Disk: o.FileWrite,
		Connect: o.OriginConnect, DNS: o.OriginDNS, Acquire: o.OriginAcquire, OriginWrite: o.OriginRequestWrite, OriginFirst: o.OriginTTFB, OriginTotal: o.OriginTotal,
		Write: o.ResponseWrite, MaxWrite: o.MaxResponseWrite,
		Declared: o.RequestBytes, Received: o.RequestBodyReadBytes, BufferedBytes: o.RequestBodyBufferBytes, Sent: o.ResponseBytes, ReadCalls: o.ReadCalls, AvgBPS: o.AvgBPS,
		Buffered: o.RequestBodyBuffered, Canceled: o.ClientCanceled, Rejected: o.FlowRejected, Probe: o.HealthProbe, Upload: o.Upload, Streaming: o.Streaming, SSE: o.SSE, WebSocket: o.WebSocket,
		Proxied: o.Proxied, Connected: o.OriginGotConn, Reused: o.OriginConnectionReused, WroteHeaders: o.OriginWroteHeaders, WroteRequest: o.OriginWroteRequest, BodyEOF: o.RequestBodyEOF,
		DNSFailed: o.OriginDNSError != "", ConnectFailed: o.OriginConnectError != "", OriginFailed: o.UpstreamError != "", BufferFailed: o.RequestBodyBufferError != "", WriteFailed: o.ResponseWriteErrorKind != "",
		Cache: o.CacheStatus, SlowWrites: o.SlowWrites, ServiceOutcome: o.ServiceOutcome,
		StreamFallback: o.RequestBodyStreamFallback, PeerFallback: o.PeerFallback, FallbackHit: o.FallbackHit,
	}
}

// A completion from a draining request must never be assigned to the new
// owner of the hostname. Earlier decisions confer no dispatch authority.
func (f hostRequestFact) binding(pub *factScope) (model.EdgeRouteBinding, model.EdgeRouteUpstream, bool) {
	var route model.EdgeRouteBinding
	var release model.EdgeRouteUpstream
	if f.Generation == "" || f.Decision == "" || f.Bundle == "" || pub == nil || pub.routes == nil {
		return route, release, false
	}
	idx := pub.routes
	if idx.bundleVersion != f.Bundle {
		idx = pub.previous
	}
	if idx == nil || idx.bundleVersion != f.Bundle || idx.publication.Candidate {
		return route, release, false
	}
	matched := false
	for _, item := range idx.byHost[f.Host] {
		r := item.route
		if item.pathPrefix != f.Prefix || r.RouteGeneration != f.Generation || r.DecisionID != f.Decision {
			continue
		}
		if matched || r.Hostname != f.Host || r.AppID != f.App || r.TenantID != f.Tenant || !routeMatchesCurrentEdgeGroup(r, idx.edgeGroupID) {
			return route, release, false
		}
		if r.AppID == "" {
			if !model.PlatformOwnedRouteKind(r.RouteKind) || r.TenantID != "" {
				return route, release, false
			}
		} else if r.TenantID == "" {
			return route, release, false
		}
		route, matched = r, true
	}
	if !matched {
		return route, release, false
	}
	if f.Release != "" {
		for _, u := range route.Upstreams {
			if u.ReleaseID != f.Release {
				continue
			}
			if release.ReleaseID != "" {
				return route, release, false
			}
			release = u
		}
		if release.ReleaseID == "" {
			return route, release, false
		}
		route = edgeRouteWithUpstream(route, release)
	} else if len(route.Upstreams) > 0 && (f.Proxied || f.WroteRequest) {
		return route, release, false
	}
	return route, release, route.RuntimeID == f.Runtime
}

func reportedFailure(failed bool) string {
	if failed {
		return "reported"
	}
	return ""
}

func (f hostRequestFact) fields(pub *factScope, peer config.EdgeConfig, now time.Time) map[string]any {
	if !eventID.MatchString(f.ID) || len(f.Method) > 32 || !eventID.MatchString(f.Method) || f.Trace != "" && !eventID.MatchString(f.Trace) ||
		f.Status < 100 || f.Status > maxObservedStatus || f.Completed.After(now.Add(5*time.Second)) || now.Sub(f.Completed) > factLifetime ||
		f.Sent < 0 || f.Received < 0 || f.BufferedBytes < 0 || f.ReadCalls < 0 || f.SlowWrites < 0 || f.AvgBPS < 0 || f.Final > f.Read {
		return nil
	}
	if min(f.Duration, f.TTFB, f.Upstream, f.Dispatch, f.BeforeOrigin, f.Read, f.First,
		f.Last, f.Gap, f.Final, f.Buffer, f.Disk, f.Connect, f.DNS, f.Acquire,
		f.OriginWrite, f.OriginFirst, f.OriginTotal, f.Write, f.MaxWrite) < 0 {
		return nil
	}
	if f.Cache != "" && !eventID.MatchString(f.Cache) {
		return nil
	}
	r, u, valid := f.binding(pub)
	if !valid {
		return nil
	}
	o := edgeProxyObservation{
		HostCompletedAt: f.Completed, Route: r, ReleaseID: u.ReleaseID, ReleaseRole: u.Role, TrafficWeight: u.Weight, BundleVersion: f.Bundle,
		EdgeRequestID: f.ID, RequestID: f.ID, TraceID: f.Trace, Protocol: reportedClientProtocol(f.Protocol), Method: f.Method, StatusCode: f.Status,
		Duration: f.Duration, TTFB: f.TTFB, Upstream: f.Upstream, DispatchWait: f.Dispatch, BeforeOrigin: f.BeforeOrigin,
		BodyReadBlock: f.Read, FirstBodyByte: f.First, LastBodyByte: f.Last, MaxReadGap: f.Gap, FinalReadWait: f.Final, RequestBodyBuffer: f.Buffer, FileWrite: f.Disk,
		OriginConnect: f.Connect, OriginDNS: f.DNS, OriginAcquire: f.Acquire, OriginRequestWrite: f.OriginWrite, OriginTTFB: f.OriginFirst, OriginTotal: f.OriginTotal,
		ResponseWrite: f.Write, MaxResponseWrite: f.MaxWrite, RequestBytes: f.Declared, RequestBodyReadBytes: f.Received, RequestBodyBufferBytes: f.BufferedBytes,
		ResponseBytes: f.Sent, ReadCalls: f.ReadCalls, AvgBPS: f.AvgBPS, RequestBodyBuffered: f.Buffered, ClientCanceled: f.Canceled, FlowRejected: f.Rejected,
		HealthProbe: f.Probe, Upload: f.Upload, Streaming: f.Streaming, SSE: f.SSE, WebSocket: f.WebSocket,
		Proxied: f.Proxied, OriginGotConn: f.Connected, OriginConnectionReused: f.Reused, OriginWroteHeaders: f.WroteHeaders, OriginWroteRequest: f.WroteRequest, RequestBodyEOF: f.BodyEOF,
		OriginDNSError: reportedFailure(f.DNSFailed), OriginConnectError: reportedFailure(f.ConnectFailed), UpstreamError: reportedFailure(f.OriginFailed), RequestBodyBufferError: reportedFailure(f.BufferFailed), ResponseWriteErrorKind: reportedFailure(f.WriteFailed),
		CacheStatus: f.Cache, SlowWrites: f.SlowWrites,
		RequestBodyStreamFallback: f.StreamFallback, PeerFallback: f.PeerFallback, FallbackHit: f.FallbackHit,
	}
	if edgeServerError(f.Status) && f.Proxied && r.UpstreamKind == model.EdgeRouteUpstreamKindKubernetesService {
		o.ServiceOutcome = serviceFailureSource(f.ServiceOutcome)
	}
	return edgeProxyObservationRequestFactFields(o, peer, "")
}
