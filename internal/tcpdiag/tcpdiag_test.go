package tcpdiag

import "testing"

func TestSnapshotSeparatesQueueGaugesFromLimitedTime(t *testing.T) {
	snapshot := Snapshot{
		Available:                true,
		NotSentBytes:             1234,
		PeerWindowBytes:          5678,
		ReceiveWindowLimitedUsec: 1 << 35,
		SendBufferLimitedUsec:    1 << 36,
	}
	for _, leg := range []string{"client", "worker", "edge_proxy"} {
		fields := SnapshotFields(leg, snapshot)
		if fields[leg+"_tcp_notsent_bytes"] != uint32(1234) || fields[leg+"_tcp_snd_wnd_bytes"] != uint32(5678) ||
			fields[leg+"_tcp_rwnd_limited_us"] != uint64(1<<35) || fields[leg+"_tcp_sndbuf_limited_us"] != uint64(1<<36) {
			t.Fatalf("invalid queue measurements for %s: %v", leg, fields)
		}
	}
	if fields := SnapshotFields("worker", Snapshot{}); len(fields) != 1 || fields["worker_tcp_info_available"] != false {
		t.Fatalf("an unavailable snapshot must not report an empty queue: %v", fields)
	}
}
