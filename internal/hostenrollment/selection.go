package hostenrollment

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"time"

	"fugue/internal/edgehost"
	"fugue/internal/model"
)

// Labels are references, never proof of authorization. Each reference must
// resolve to the signed command and acknowledged receipt on the same updater.
type Selection struct {
	Boot       string
	Receiver   Receiver
	Group      string
	Address    string
	Credential string
}

type Receiver struct {
	Instance   string `json:"instance_uid"`
	Epoch      string `json:"release_epoch"`
	Invocation string `json:"invocation"`
}

const CredentialPrefix = "edge-host:"

var invocation = regexp.MustCompile("^[a-f0-9]{32}$")
var errUnconfirmed = errors.New("standalone Edge selection unconfirmed")

type receipt struct {
	signer    ed25519.PublicKey
	archived  bool
	Action    string
	Statement string
	Machine   string
	Boot      string
	Head      string
	Result    struct {
		State        string
		Fence        string
		Report       string
		PreviousBoot string `json:"previous_boot"`
		Observed     edgehost.Status
		Transaction  string
	}
}

// Pins authorize only the exact completed record for selection readback.
// They never participate in task admission, claims or updater enrollment.
const ReceiptIssuersEnv = "FUGUE_EDGE_HOST_RECEIPT_ISSUERS"

// Bind a successor manager to the hash of one immutable cluster exit.
// The original receipt remains signed with the actual manager at exit.
// A retired task can attest the prior listener but cannot enroll a binary.
const FenceManagersEnv = "FUGUE_EDGE_HOST_FENCE_MANAGERS"

func FenceManagers() (map[string]string, error) {
	raw := os.Getenv(FenceManagersEnv)
	managers := map[string]string{}
	if raw == "" {
		return managers, nil
	}
	if json.Unmarshal([]byte(raw), &managers) != nil || managers == nil {
		return nil, errUnconfirmed
	}
	canonical, err := json.Marshal(managers)
	if err != nil || string(canonical) != raw {
		return nil, errUnconfirmed
	}
	for fence, manager := range managers {
		if !digest.MatchString(fence) || !digest.MatchString(manager) {
			return nil, errUnconfirmed
		}
	}
	return managers, nil
}

func matchesFenceManager(fence, initial, current string, archived bool) bool {
	managers, err := FenceManagers()
	if err != nil {
		return false
	}
	successor, rotated := managers[fence]
	if !rotated {
		return current == initial
	}
	if archived {
		return current == initial
	}
	return current == successor
}

func completedTaskDigest(t model.NodeUpdateTask) string {
	binding := "fugue.completed-host-task/v1\n" + t.ID + "\x00" + t.Payload["statement"] + "\x00" + t.Payload["signature"] + "\x00" + t.ResultMessage
	return fmt.Sprintf("%x", sha256.Sum256([]byte(binding)))
}

func receiptIssuer(t model.NodeUpdateTask) (ed25519.PublicKey, bool, error) {
	current, err := key(os.Getenv(IssuerEnv))
	if err != nil {
		return nil, false, err
	}
	raw := os.Getenv(ReceiptIssuersEnv)
	if raw == "" {
		return current, false, nil
	}
	var pinned map[string]string
	if json.Unmarshal([]byte(raw), &pinned) != nil || pinned == nil {
		return nil, false, errUnconfirmed
	}
	if issuer, ok := pinned[completedTaskDigest(t)]; ok {
		pub, err := key(issuer)
		return pub, true, err
	}
	return current, false, nil
}

func acknowledged(u model.NodeUpdater, task, action string, read func(string, string) (model.NodeUpdateTask, error)) (OperationStatement, receipt, error) {
	var op OperationStatement
	var response receipt
	if !id.MatchString(task) {
		return op, response, errUnconfirmed
	}
	t, err := read(task, u.ID)
	if err != nil {
		return op, response, err
	}
	if t.ID != task || t.NodeUpdaterID != u.ID || t.MachineID != u.MachineID || t.ClusterNodeName != u.ClusterNodeName ||
		t.Type != Operation || t.Status != "completed" || t.ClaimedAt == nil || t.CompletedAt == nil ||
		t.CreatedAt.After(*t.ClaimedAt) || t.ClaimedAt.After(*t.CompletedAt) || t.CompletedAt.After(*u.LastHeartbeatAt) {
		return op, response, errUnconfirmed
	}
	// Validate as of claim time. This cannot extend the execution window.
	signer, archived, err := receiptIssuer(t)
	if err != nil {
		return op, response, errUnconfirmed
	}
	if err = validateWithIssuer(signer, Operation, t.Payload, u.ID, u.MachineID, u.ClusterNodeName, *t.ClaimedAt); err != nil {
		return op, response, errUnconfirmed
	}
	raw, _ := base64.StdEncoding.Strict().DecodeString(t.Payload["statement"])
	if json.Unmarshal(raw, &op) != nil || op.Role != "edge" || op.Action != action ||
		json.Unmarshal([]byte(t.ResultMessage), &response) != nil || response.Action != action ||
		response.Statement != fmt.Sprintf("%x", sha256.Sum256(raw)) || response.Head != op.Head ||
		response.Boot != op.Boot || response.Machine != op.Machine {
		return op, response, errUnconfirmed
	}
	response.signer = signer
	response.archived = archived
	return op, response, nil
}

func Selected(u model.NodeUpdater, now time.Time, read func(string, string) (model.NodeUpdateTask, error)) (Selection, error) {
	labels := u.Labels
	if u.Status != "active" || u.LastHeartbeatAt == nil || u.LastHeartbeatAt.After(now) ||
		now.Sub(*u.LastHeartbeatAt) > 7*time.Minute || len(u.Capabilities) != 3 ||
		!slices.Contains(u.Capabilities, "standalone-host") || !slices.Contains(u.Capabilities, "heartbeat") ||
		!slices.Contains(u.Capabilities, Operation) {
		return Selection{}, errUnconfirmed
	}
	guard, exit, err := acknowledged(u, labels["fugue.io/host-fence-task"], "fence-cluster", read)
	if err != nil {
		return Selection{}, err
	}
	first := exit.Result
	if first.Observed.Live.Role != "edge" || first.Observed.Live.Current != (edgehost.Selection{Engine: "off"}) ||
		first.State != "fenced" || first.Report != guard.Exit.Report || first.PreviousBoot != guard.Boot ||
		first.Observed.Digest != guard.Exit.Predecessor || first.Observed.Live.Digest() != first.Observed.Digest ||
		first.Observed.Live.Machine != u.MachineID || first.Observed.Live.Boot != guard.Boot || first.Observed.State != "unassigned" ||
		!digest.MatchString(first.Fence) || first.Fence != labels["fugue.io/host-fence"] {
		return Selection{}, errUnconfirmed
	}
	command, receipt, err := acknowledged(u, labels["fugue.io/host-confirm-task"], "resolve", read)
	if err != nil {
		return Selection{}, err
	}
	data, _ := base64.StdEncoding.Strict().DecodeString(command.Command)
	result, err := edgehost.DecodeCommand(bytes.NewReader(data))
	if err != nil || result.Evidence == nil || result.Evidence.Action != "confirm" || !matchesFenceManager(first.Fence, guard.Manager, command.Manager, receipt.archived) ||
		command.Boot != labels["fugue.io/host-boot-id"] || guard.Boot == command.Boot || command.Issued < guard.Issued {
		return Selection{}, errUnconfirmed
	}
	proof, observed := result.Evidence, receipt.Result.Observed
	if proof.VerifySignature(receipt.signer) != nil || proof.At.Unix() < guard.Issued || proof.At.Unix() > command.Issued ||
		command.Issued-proof.At.Unix() >= 120 {
		return Selection{}, errUnconfirmed
	}
	live := observed.Live
	current := live.Current
	if observed.State != edgehost.Committed && observed.State != edgehost.Reverted ||
		!digest.MatchString(observed.Transaction) || receipt.Result.Transaction != observed.Transaction ||
		observed.Transaction != proof.Transaction || observed.Digest != proof.Observation ||
		observed.Digest != labels["fugue.io/host-observation"] || observed.Digest != live.Digest() ||
		live.Machine != u.MachineID || live.Role != "edge" || live.Boot != command.Boot || live.Vacant ||
		!invocation.MatchString(live.Invocation) || live.Started == 0 || !digest.MatchString(live.Executable) || !digest.MatchString(live.Sockets) ||
		current.Generation < guard.Inputs.Generation || !commit.MatchString(current.Revision) ||
		!digest.MatchString(current.Manifest) || !digest.MatchString(current.Configuration) ||
		current.Engine != "worker" && current.Engine != "haproxy" {
		return Selection{}, errUnconfirmed
	}
	if current.Generation == guard.Inputs.Generation &&
		(current.Revision != guard.Inputs.Revision || current.Manifest != guard.Inputs.Manifest ||
			current.Engine != guard.Inputs.Engine || current.Configuration != guard.Exit.Configuration) {
		return Selection{}, errUnconfirmed
	}
	instance := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s:%d", u.MachineID, current.Generation))))
	return Selection{Receiver: Receiver{Instance: "host-" + instance[:32], Epoch: current.Revision, Invocation: live.Invocation},
		Boot: command.Boot, Credential: CredentialPrefix + observed.Digest, Group: guard.Inputs.Group, Address: guard.Inputs.Listen}, nil
}
