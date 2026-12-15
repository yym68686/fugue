package noderesourcepolicy

import (
	"encoding/json"
	"errors"
	"regexp"
)

const AgentMemoryTask = "reconcile-k3s-agent-memory"

type AgentMemory struct {
	Schema       string `json:"schema"`
	Node         string `json:"node"`
	BootID       string `json:"boot_id,omitempty"`
	InvocationID string `json:"invocation_id,omitempty"`
	Previous     string `json:"previous,omitempty"`
	MemoryMiB    int    `json:"memory_mib,omitempty"`
	GOGC         int    `json:"gogc,omitempty"`
	Restore      bool   `json:"restore,omitempty"`
	Observe      bool   `json:"observe,omitempty"`
}

// A restart is a separate, explicit maintenance operation. Canonicalize the
// validated document before storage so the host sees exactly the checked fields.
func AgentMemoryPayload(payload map[string]string, expectedNode string) (map[string]string, error) {
	dry, restart := payload["dry_run"], payload["allow_restart"]
	if len(payload) != 3 || !((dry == "true" && restart == "false") || (dry == "false" && restart == "true")) {
		return nil, errors.New("agent memory requires an explicit dry run or authorized restart")
	}
	raw := []byte(payload["policy_json"])
	var fields map[string]json.RawMessage
	var p AgentMemory
	if len(raw) > 2048 || json.Unmarshal(raw, &fields) != nil || json.Unmarshal(raw, &p) != nil || p.Schema != "fugue.k3s-agent-memory/v1" ||
		!regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,252}$`).MatchString(p.Node) || (expectedNode != "" && p.Node != expectedNode) {
		return nil, errors.New("invalid agent memory policy or predecessor")
	}
	if p.Observe {
		if dry != "true" || restart != "false" || p.BootID != "" || p.InvocationID != "" || p.Previous != "" || p.Restore {
			return nil, errors.New("observation requires a read-only preview without predecessor fields")
		}
	} else if !regexp.MustCompile(`^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$`).MatchString(p.BootID) ||
		!regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(p.InvocationID) ||
		!regexp.MustCompile(`^(absent|sha256:[a-f0-9]{64})$`).MatchString(p.Previous) {
		return nil, errors.New("invalid agent memory policy or predecessor")
	}
	if p.Restore {
		if p.Previous == "absent" || p.MemoryMiB != 0 || p.GOGC != 0 {
			return nil, errors.New("restore requires an existing managed budget and no new values")
		}
	} else if p.MemoryMiB < 128 || p.MemoryMiB > 16384 || p.GOGC < 25 || p.GOGC > 100 {
		return nil, errors.New("invalid agent memory or GC budget")
	}
	encoded, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	var canonical map[string]json.RawMessage
	_ = json.Unmarshal(encoded, &canonical)
	if len(canonical) != len(fields) {
		return nil, errors.New("unexpected agent memory fields")
	}
	for key := range fields {
		if _, ok := canonical[key]; !ok {
			return nil, errors.New("unknown agent memory field")
		}
	}
	return map[string]string{"policy_json": string(encoded), "dry_run": dry, "allow_restart": restart}, nil
}
