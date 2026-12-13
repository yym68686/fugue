package main

import (
	"fugue/internal/edgegroupfront"
	"fugue/internal/testkit"
	"net/netip"
	"testing"
	"time"
)

func TestNodeWorkerIngressEnrollmentBindsNodeAndBothServices(t *testing.T) {
	journal := edgegroupfront.NodeWorkerJournal{
		Recipient: edgegroupfront.NativeRecipient{Group: "edge-group-a", Node: "edge-a"},
		NodeUID:   "uid", ServiceUID: "public", ProbeServiceUID: "probe",
	}
	entry := `{"group":"edge-group-a","node":"edge-a","node_uid":"uid","address":"192.0.2.8","service_uid":"public","probe_service_uid":"probe"}`
	const setting = "FUGUE_RELEASE_GUARDIAN_NODE_WORKER_INGRESSES"
	for _, raw := range []string{"", "[]", "[" + entry + "," + entry + "]", "[" + entry + "] trailing"} {
		t.Setenv(setting, raw)
		if verifyWorkerIngress(journal, "192.0.2.8") == nil {
			t.Fatal("missing, ambiguous or malformed profile accepted")
		}
	}
	t.Setenv(setting, "["+entry+"]")
	testkit.NoErr(t, verifyWorkerIngress(journal, "192.0.2.8"))
	if verifyWorkerIngress(journal, "192.0.2.9") == nil {
		t.Fatal("different member of the same group accepted")
	}
	for _, field := range []*string{&journal.NodeUID, &journal.ServiceUID, &journal.ProbeServiceUID, &journal.Recipient.Group, &journal.Recipient.Node} {
		original := *field
		*field = "replaced"
		if verifyWorkerIngress(journal, "192.0.2.8") == nil {
			t.Fatal("stale enrollment accepted")
		}
		*field = original
	}
}

func TestNodeWorkerProbeBindsOnlyOneExactLiveTCPTuple(t *testing.T) {
	now := time.Now().UTC()
	source := netip.MustParseAddrPort("192.0.2.2:20241")
	host := netip.MustParseAddr("192.0.2.1")
	entry := nodeWorkerConnectionEntry{ID: "connection-1", StartedAt: now.Add(-time.Second), Protocol: "https", Slot: "a", Target: "192.0.2.1:18443", Source: "[::ffff:192.0.2.2]:20241"}
	for _, tc := range []struct {
		name string
		edit func(*nodeWorkerConnectionEntry)
	}{
		{"exact", nil},
		{"same address but different socket", func(c *nodeWorkerConnectionEntry) { c.Source = "192.0.2.2:20242" }},
		{"no NAT inference", func(c *nodeWorkerConnectionEntry) { c.Source = "192.0.2.3:20241" }},
		{"wrong protocol", func(c *nodeWorkerConnectionEntry) { c.Protocol = "http" }},
		{"wrong worker", func(c *nodeWorkerConnectionEntry) { c.Target = "192.0.2.9:18443" }},
		{"wrong slot port", func(c *nodeWorkerConnectionEntry) { c.Target = "192.0.2.1:28443" }},
		{"future timestamp", func(c *nodeWorkerConnectionEntry) { c.StartedAt = now.Add(time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value := entry
			if tc.edit != nil {
				tc.edit(&value)
			}
			out, err := nodeWorkerConnectionAtSource([]nodeWorkerConnectionEntry{value}, "front-uid", source, host, now)
			if tc.edit == nil {
				testkit.Requiref(t, !(err != nil || !out.Same(entry.fact("front-uid"))), "exact tuple did not bind to the Front: %+v, %v", out, err)
			} else if err == nil {
				t.Fatal("accepted unrelated socket or worker")
			}
		})
	}
	duplicate := entry
	duplicate.ID = "connection-2"
	testkit.WantErr(t, testkit.Err(nodeWorkerConnectionAtSource([]nodeWorkerConnectionEntry{entry, duplicate}, "front-uid", source, host, now)), "ambiguous tuple accepted")
}

func TestNodeWorkerProbeRequiresCompleteInventory(t *testing.T) {
	for _, raw := range []string{`{}`, `{"active":[]}`, `{"count":1,"active":[]}`, `{"count":null,"active":[]}`} {
		if _, ok := decodeNodeWorkerConnectionInventory([]byte(raw)); ok {
			t.Fatalf("accepted incomplete Front inventory: %s", raw)
		}
	}
	if _, ok := decodeNodeWorkerConnectionInventory([]byte(`{"count":0,"active":[]}`)); !ok {
		t.Fatal("valid empty inventory rejected")
	}
}
