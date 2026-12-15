package noderesourcepolicy

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestAgentMemoryPayload(t *testing.T) {
	p := AgentMemory{Schema: "fugue.k3s-agent-memory/v1", Node: "edge-one", BootID: "00000000-1111-2222-3333-444444444444", InvocationID: strings.Repeat("a", 32), Previous: "absent", MemoryMiB: 160, GOGC: 40}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	valid := string(raw)
	for _, tc := range []struct {
		dry, restart, input string
		ok                  bool
	}{
		{"false", "true", valid, true}, {"true", "false", valid, true}, {"false", "", valid, false}, {"", "true", valid, false},
		{"false", "true", valid + "{}", false}, {"false", "true", strings.Replace(valid, "160", "1", 1), false},
		{"false", "true", strings.Replace(valid, "40", "125", 1), false}, {"false", "true", strings.Replace(valid, "absent", "anything", 1), false},
		{"false", "true", strings.Replace(valid, "}", `,"other":1}`, 1), false},
		{"false", "true", strings.Replace(valid, "}", `,"restore":true}`, 1), false},
	} {
		args, err := AgentMemoryPayload(map[string]string{"dry_run": tc.dry, "allow_restart": tc.restart, "policy_json": tc.input}, "edge-one")
		if (err == nil) != tc.ok || tc.ok && args["policy_json"] != valid {
			t.Errorf("%+v: %v", tc, err)
		}
	}
	p.MemoryMiB, p.GOGC, p.Restore, p.Previous = 0, 0, true, "sha256:"+strings.Repeat("0", 64)
	raw, err = json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AgentMemoryPayload(map[string]string{"dry_run": "false", "allow_restart": "true", "policy_json": string(raw)}, "edge-one"); err != nil {
		t.Fatal(err)
	}
	if _, err := AgentMemoryPayload(map[string]string{"dry_run": "false", "allow_restart": "true", "policy_json": string(raw)}, "edge-two"); err == nil {
		t.Fatal("policy targeting a different node was accepted")
	}
	observe := AgentMemory{Schema: p.Schema, Node: p.Node, MemoryMiB: 160, GOGC: 100, Observe: true}
	observeRaw, err := json.Marshal(observe)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AgentMemoryPayload(map[string]string{"dry_run": "true", "allow_restart": "false", "policy_json": string(observeRaw)}, "edge-one"); err != nil {
		t.Fatalf("read-only observation rejected: %v", err)
	}
	if _, err := AgentMemoryPayload(map[string]string{"dry_run": "false", "allow_restart": "true", "policy_json": string(observeRaw)}, "edge-one"); err == nil {
		t.Fatal("observation authorized a restart")
	}
}
