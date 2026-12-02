package decisions

import (
	"context"
	"errors"
	"net/url"
	"strconv"

	"fugue/internal/dnsserver"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Read reads only the bounded diagnostic endpoint of an already
// selected backend. The caller must recheck that the serving binding did not
// change while the proxy request was in flight.
func Read(ctx context.Context, read func(context.Context, string, any, int64) error, pod corev1.Pod, service corev1.Service, node, hostname, decisionID string, limit int) (dnsserver.DNSDecisionSnapshot, error) {
	var snapshot dnsserver.DNSDecisionSnapshot
	if read == nil || pod.Namespace != service.Namespace || len(validation.IsDNS1123Label(pod.Namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(pod.Name)) != 0 || len(validation.IsDNS1123Subdomain(node)) != 0 ||
		dnsserver.ValidateDNSDecisionFilter(hostname, decisionID, limit) != nil {
		return snapshot, errors.New("invalid DNS observation binding or query")
	}
	port, ok := servingidentity.DNSObservationPort(pod, service)
	if !ok {
		return snapshot, errors.New("DNS observation endpoint unavailable")
	}
	query := url.Values{"limit": {strconv.Itoa(limit)}, "hostname": {hostname}, "decision_id": {decisionID}}
	path := "/api/v1/namespaces/" + url.PathEscape(pod.Namespace) + "/pods/" + url.PathEscape(pod.Name+":"+strconv.Itoa(int(port))) + "/proxy/decisions?" + query.Encode()
	if read(ctx, path, &snapshot, 8<<20) != nil || snapshot.NodeID != node || snapshot.ProcessID == "" || len(snapshot.Receipts) > limit {
		return dnsserver.DNSDecisionSnapshot{}, errors.New("DNS observation snapshot unavailable")
	}
	for _, receipt := range snapshot.Receipts {
		if receipt.NodeID != node || receipt.Schema != dnsserver.DNSDecisionSchema || len(receipt.ReplayInput) > dnsserver.DNSDecisionMaxBytes {
			return dnsserver.DNSDecisionSnapshot{}, errors.New("DNS observation receipt invalid")
		}
	}
	return snapshot, nil
}
