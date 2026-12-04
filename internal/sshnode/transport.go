// Package sshnode carries a single bound helper stream over mutually
// authenticated TLS. Kubernetes is used only by the node during admission.
package sshnode

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshkube"
)

const (
	PolicySchema      = "fugue-ssh-node/1"
	LocalPolicySchema = "fugue-ssh-node-local-key/1"
	protocol          = PolicySchema
	maxRequest        = 8192
	admissionTimeout  = 10 * time.Second
)

// Binding associates one gateway credential with exactly one approved target.
// PeerSHA256 pins the leaf DER in PolicySchema and the leaf public-key
// SPKI in LocalPolicySchema, after the certificate is verified by TLS.
type Binding struct {
	PeerSHA256 string            `json:"peer_sha256"`
	Target     managedssh.Target `json:"target"`
	ExpiresAt  time.Time         `json:"expires_at"`
}

type Policy struct {
	Schema   string    `json:"schema"`
	Bindings []Binding `json:"bindings"`
}

type Files struct{ CA, Certificate, Key string }

func (files Files) load() (*x509.CertPool, tls.Certificate, error) {
	// A Kubernetes Secret projection replaces its ..data symlink atomically.
	// Resolve the directory once to avoid mixing a new key with an old leaf.
	if directory := filepath.Dir(files.CA); filepath.Dir(files.Certificate) == directory && filepath.Dir(files.Key) == directory {
		if resolved, err := filepath.EvalSymlinks(filepath.Join(directory, "..data")); err == nil {
			files = Files{
				CA: filepath.Join(resolved, filepath.Base(files.CA)), Certificate: filepath.Join(resolved, filepath.Base(files.Certificate)),
				Key: filepath.Join(resolved, filepath.Base(files.Key)),
			}
		}
	}
	pem, err := os.ReadFile(files.CA)
	if err != nil {
		return nil, tls.Certificate{}, managedssh.ErrConfiguration
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, tls.Certificate{}, managedssh.ErrConfiguration
	}
	pair, err := tls.LoadX509KeyPair(files.Certificate, files.Key)
	if err != nil {
		return nil, tls.Certificate{}, managedssh.ErrConfiguration
	}
	return roots, pair, nil
}

func Dialer(address, nodeName string, files Files) (sshkube.OpenRuntime, error) {
	if address == managedssh.LocalNodeAddress {
		return dialer("unix", managedssh.LocalNodeSocketPath, nodeName, files)
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || port == "" {
		return nil, managedssh.ErrConfiguration
	}
	return dialer("tcp", address, nodeName, files)
}

func dialer(network, address, nodeName string, files Files) (sshkube.OpenRuntime, error) {
	if nodeName == "" {
		return nil, managedssh.ErrConfiguration
	}
	if _, _, err := files.load(); err != nil {
		return nil, err
	}
	return func(lifetime, setup context.Context, target managedssh.Target) (io.ReadWriteCloser, error) {
		roots, pair, err := files.load()
		if err != nil {
			return nil, err
		}
		dialer := tls.Dialer{Config: &tls.Config{
			MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: nodeName,
			Certificates: []tls.Certificate{pair}, NextProtos: []string{protocol},
		}}
		conn, err := dialer.DialContext(setup, network, address)
		if err != nil {
			return nil, temporaryFailure("transport_open", err)
		}
		failed := true
		defer func() {
			if failed {
				_ = conn.Close()
			}
		}()
		if conn.(*tls.Conn).ConnectionState().NegotiatedProtocol != protocol {
			return nil, managedssh.ErrUnauthorized
		}
		stop := context.AfterFunc(setup, func() { _ = conn.Close() })
		defer stop()
		payload, err := json.Marshal(target)
		if err != nil || len(payload) > maxRequest {
			return nil, managedssh.ErrConfiguration
		}
		message := make([]byte, 4, 4+len(payload))
		binary.BigEndian.PutUint32(message, uint32(len(payload)))
		if _, err := conn.Write(append(message, payload...)); err != nil {
			return nil, setupFailure(setup, err)
		}
		var reply [1]byte
		if _, err := io.ReadFull(conn, reply[:]); err != nil {
			return nil, setupFailure(setup, err)
		}
		switch reply[0] {
		case 0:
		case 1:
			return nil, managedssh.RuntimeCheckFailure("bound_before", "forbidden", managedssh.ErrUnauthorized)
		case 2:
			return nil, unavailable("bound_before", "deadline", context.DeadlineExceeded)
		case 3:
			return nil, unavailable("bound_before", "throttled", managedssh.ErrUnavailable)
		case 4:
			return nil, unavailable("bound_before", "service_unavailable", managedssh.ErrUnavailable)
		case 5:
			return nil, managedssh.RuntimeCheckFailure("transport_open", "busy", managedssh.ErrUnavailable)
		case 7:
			return nil, unavailable("bound_before", "unavailable", managedssh.ErrUnavailable)
		case 8:
			return nil, unavailable("transport_open", "service_unavailable", managedssh.ErrUnavailable)
		default:
			return nil, managedssh.RuntimeCheckFailure("transport_open", "unavailable", managedssh.ErrCapabilities)
		}
		if !stop() || setup.Err() != nil {
			return nil, setupFailure(setup, setup.Err())
		}
		failed = false
		stream := &nodeStream{Conn: conn}
		stream.stop = context.AfterFunc(lifetime, func() { _ = conn.Close() })
		return stream, nil
	}, nil
}

type nodeStream struct {
	net.Conn
	stop func() bool
}

func (stream *nodeStream) Close() error {
	stream.stop()
	return stream.Conn.Close()
}

type transient struct{ error }

func (failure transient) TransientBeforeDispatch() bool { return true }
func (failure transient) Unwrap() error                 { return failure.error }

func unavailable(stage, reason string, err error) error {
	return managedssh.RuntimeCheckFailure(stage, reason, transient{err})
}

func temporaryFailure(stage string, err error) error {
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
		return unavailable(stage, "deadline", err)
	}
	return managedssh.RuntimeCheckFailure(stage, "unavailable", err)
}

func setupFailure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	return temporaryFailure("transport_open", err)
}

type Server struct {
	Files    Files
	Policy   func() (Policy, error)
	Open     sshkube.OpenRuntime
	Admitted func(managedssh.Target)
}

// ReadPolicy expects a platform-owned file, never a tenant-writable volume.
func ReadPolicy(path string) (Policy, error) {
	file, err := os.Open(path)
	if err != nil {
		return Policy{}, managedssh.ErrConfiguration
	}
	defer file.Close()
	const limit = 256 << 10
	payload, err := io.ReadAll(io.LimitReader(file, limit+1))
	var policy Policy
	if err != nil || len(payload) > limit || !strictJSON(payload, &policy) || !policy.valid() {
		return Policy{}, managedssh.ErrConfiguration
	}
	return policy, nil
}

func (policy Policy) valid() bool {
	if (policy.Schema != PolicySchema && policy.Schema != LocalPolicySchema) || len(policy.Bindings) > 1024 {
		return false
	}
	seen := map[string]bool{}
	for _, grant := range policy.Bindings {
		digest, err := hex.DecodeString(grant.PeerSHA256)
		if err != nil || len(digest) != sha256.Size || strings.ToLower(grant.PeerSHA256) != grant.PeerSHA256 ||
			seen[grant.PeerSHA256] || grant.ExpiresAt.IsZero() || grant.Target.PodUID == "" || grant.Target.ContainerID == "" ||
			grant.Target.AppID == "" || grant.Target.TenantID == "" {
			return false
		}
		seen[grant.PeerSHA256] = true
	}
	return true
}

func (server Server) permits(target managedssh.Target, peer *x509.Certificate) bool {
	policy, err := server.Policy()
	now := time.Now()
	if err != nil || peer == nil || !peer.NotAfter.After(now) {
		return false
	}
	pinned := peer.Raw
	if policy.Schema == LocalPolicySchema {
		pinned = peer.RawSubjectPublicKeyInfo
	}
	digest := sha256.Sum256(pinned)
	for _, grant := range policy.Bindings {
		if grant.PeerSHA256 == hex.EncodeToString(digest[:]) && grant.Target == target && grant.ExpiresAt.After(now) {
			return true
		}
	}
	return false
}

func (server Server) Serve(ctx context.Context, listener net.Listener) error {
	if server.Open == nil || server.Policy == nil {
		return managedssh.ErrConfiguration
	}
	if _, _, err := server.Files.load(); err != nil {
		return err
	}
	initial, err := server.Policy()
	if err != nil || !initial.valid() {
		return managedssh.ErrConfiguration
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	readPolicy := server.Policy
	var current atomic.Pointer[Policy]
	current.Store(&initial)
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				next, err := readPolicy()
				if err != nil || !next.valid() {
					current.Store(nil)
				} else {
					current.Store(&next)
				}
			}
		}
	}()
	server.Policy = func() (Policy, error) {
		value := current.Load()
		if value == nil {
			return Policy{}, managedssh.ErrConfiguration
		}
		return *value, nil
	}
	connections := make(chan struct{}, 128)
	opening := make(chan struct{}, 8)
	for {
		raw, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		select {
		case connections <- struct{}{}:
			go func() {
				defer func() { <-connections }()
				server.handle(ctx, raw, opening)
			}()
		default:
			_ = raw.Close()
		}
	}
}

func (server Server) handle(ctx context.Context, raw net.Conn, opening chan struct{}) {
	defer raw.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	setup, stopSetup := context.WithTimeout(ctx, admissionTimeout)
	defer stopSetup()
	deadline, _ := setup.Deadline()
	_ = raw.SetDeadline(deadline)
	roots, pair, err := server.Files.load()
	if err != nil {
		return
	}
	conn := tls.Server(raw, &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: roots, SessionTicketsDisabled: true, NextProtos: []string{protocol},
	})
	if conn.HandshakeContext(setup) != nil {
		return
	}
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != protocol || len(state.PeerCertificates) == 0 {
		return
	}
	peer := state.PeerCertificates[0]
	var size [4]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		return
	}
	length := binary.BigEndian.Uint32(size[:])
	if length == 0 || length > maxRequest {
		return
	}
	payload := make([]byte, length)
	var target managedssh.Target
	if _, err := io.ReadFull(conn, payload); err != nil || !strictJSON(payload, &target) {
		return
	}
	if pair.Leaf == nil || !pair.Leaf.NotAfter.After(time.Now()) || !server.permits(target, peer) {
		_, _ = conn.Write([]byte{1})
		return
	}
	select {
	case opening <- struct{}{}:
	default:
		_, _ = conn.Write([]byte{5})
		return
	}
	stream, err := server.Open(ctx, setup, target)
	<-opening
	if err != nil {
		_, _ = conn.Write([]byte{admissionResult(err)})
		return
	}
	defer stream.Close()
	if !server.permits(target, peer) || setup.Err() != nil {
		_, _ = conn.Write([]byte{1})
		return
	}
	if _, err := conn.Write([]byte{0}); err != nil {
		return
	}
	if server.Admitted != nil {
		server.Admitted(target)
	}
	_ = raw.SetDeadline(time.Time{})
	stopSetup()
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !pair.Leaf.NotAfter.After(time.Now()) || !server.permits(target, peer) {
					cancel()
					return
				}
			}
		}
	}()
	go func() {
		_, _ = io.Copy(stream, conn)
		_ = stream.Close()
		cancel()
	}()
	_, _ = io.Copy(conn, stream)
}

func admissionResult(err error) byte {
	switch managedssh.RuntimeFailureReason(err) {
	case "bound_before:forbidden", "bound_before:binding", "bound_before:not_found":
		return 1
	case "bound_before:deadline", "transport_open:deadline":
		return 2
	case "bound_before:throttled":
		return 3
	case "bound_before:service_unavailable":
		return 4
	case "bound_before:unavailable":
		return 7
	case "transport_open:service_unavailable":
		return 8
	default:
		return 6
	}
}

func strictJSON(payload []byte, target any) bool {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target) == nil && decoder.Decode(new(any)) == io.EOF
}
