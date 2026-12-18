package hostenrollment

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"time"
)

const Gateway = "pair-edge-gateway"

// Neither end can supply a path, a listener command or a key for the other
// end. The signed endpoints also define the SANs and the local directory.
type Pair struct {
	Generation int64  `json:"generation"`
	Group      string `json:"group"`
	Port       uint16 `json:"port"`
	Receiver   string `json:"receiver"`
	ReceiverIP string `json:"receiver_ip"`
	Sender     string `json:"sender"`
	SenderIP   string `json:"sender_ip"`
}

func (p Pair) san(role string) string {
	data, _ := json.Marshal(p)
	hash := sha256.Sum256(data)
	return fmt.Sprintf("%s.%x.edge.invalid", role, hash[:16])
}

type GatewayStatement struct {
	Action     string `json:"action"`
	Boot       string `json:"boot"`
	Expires    int64  `json:"expires"`
	Head       string `json:"head"`
	Issued     int64  `json:"issued"`
	Local      string `json:"local,omitempty"`
	Machine    string `json:"machine"`
	Node       string `json:"node"`
	Pair       Pair   `json:"pair"`
	Peer       string `json:"peer,omitempty"`
	Projection string `json:"projection,omitempty"`
	Schema     string `json:"schema"`
	Updater    string `json:"updater"`
}

func overlayIP(text string) bool {
	ip, err := netip.ParseAddr(text)
	if err != nil || ip.Is4In6() || ip.Zone() != "" || ip.String() != text {
		return false
	}
	return ip.IsPrivate() || netip.MustParsePrefix("100.64.0.0/10").Contains(ip)
}

func validateGateway(data []byte, updater, machine, node string, now time.Time) error {
	var p GatewayStatement
	if err := json.Unmarshal(data, &p); err != nil {
		return errors.New("invalid gateway command")
	}
	canonical, _ := json.Marshal(p)
	if !bytes.Equal(data, canonical) || p.Schema != "fugue.edge-gateway-command/v1" || !commit.MatchString(p.Head) {
		return errors.New("unknown gateway command shape or release")
	}
	if err := validateOwner(p.Updater, p.Machine, p.Node, p.Boot, p.Issued, p.Expires, updater, machine, node, now); err != nil {
		return err
	}
	pair := p.Pair
	if pair.Generation <= 0 || !id.MatchString(pair.Group) || !id.MatchString(pair.Sender) || !id.MatchString(pair.Receiver) ||
		pair.Sender == pair.Receiver || node != pair.Sender && node != pair.Receiver {
		return errors.New("invalid gateway pair")
	}
	if pair.Port < 1024 || !overlayIP(pair.ReceiverIP) || !overlayIP(pair.SenderIP) || pair.SenderIP == pair.ReceiverIP {
		return errors.New("invalid private endpoints")
	}
	if p.Action == "create-identity" && p.Local == "" && p.Peer == "" && p.Projection == "" {
		return nil
	}
	if p.Action != "bind-peer" || !digest.MatchString(p.Local) || !digest.MatchString(p.Projection) {
		return errors.New("missing peer identity or local predecessor")
	}
	der, err := base64.StdEncoding.Strict().DecodeString(p.Peer)
	if err != nil || len(der) > 1024 || base64.StdEncoding.EncodeToString(der) != p.Peer {
		return errors.New("invalid peer certificate")
	}
	peer, err := x509.ParseCertificate(der)
	if err != nil || peer.IsCA || peer.PublicKeyAlgorithm != x509.Ed25519 || peer.SignatureAlgorithm != x509.PureEd25519 ||
		!bytes.Equal(peer.RawSubject, peer.RawIssuer) || !ed25519.Verify(peer.PublicKey.(ed25519.PublicKey), peer.RawTBSCertificate, peer.Signature) {
		return errors.New("expected a self-signed Ed25519 peer leaf")
	}
	name, use := pair.san("receiver"), x509.ExtKeyUsageServerAuth
	if node == pair.Receiver {
		name, use = pair.san("sender"), x509.ExtKeyUsageClientAuth
	}
	if len(peer.DNSNames) != 1 || peer.DNSNames[0] != name || len(peer.ExtKeyUsage) != 1 || peer.ExtKeyUsage[0] != use ||
		now.Before(peer.NotBefore) || !now.Before(peer.NotAfter) {
		return errors.New("wrong gateway peer, role or lifetime")
	}
	return nil
}
