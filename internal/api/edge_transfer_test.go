package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/edgetransfer"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEdgeTransferReceiptsAreScopedAndAtomic(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	_, token := testkit.Must2(state.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "group-a"}))(t)
	server := NewServer(state, auth.New(state, "admin"), nil, ServerConfig{})
	now := time.Now().UTC()
	pending := edgetransfer.Receipt{Node: "edge-a", Tenant: "tenant", App: "app", Release: "revision", Generation: "version", Endpoint: "instance", Started: now, Updated: now, Transaction: strings.Repeat("b", 32), Sequence: 1, Phase: "pending"}
	target := "/v1/edge/transfer-receipts?token=" + url.QueryEscape(token)
	send := func(code int, rows ...edgetransfer.Receipt) {
		t.Helper()
		batch := edgetransfer.Batch{Group: "group-a", Receipts: rows}
		resp := mustJSONRequest(t, server, http.MethodPost, target, "", batch, code)
		if code == 200 {
			var ack edgetransfer.Ack
			testkit.NoErr(t, json.Unmarshal(resp.Body.Bytes(), &ack))
			h := sha256.Sum256(testkit.Must(json.Marshal(batch))(t))
			if ack.Digest != hex.EncodeToString(h[:]) {
				t.Fatal("ack not bound to request bytes")
			}
		}
	}
	wrong := pending
	wrong.Node = "edge-b"
	send(403, wrong)
	send(400, pending, pending)
	for _, key := range []string{"request_forwarded", "response_forwarded"} {
		var row map[string]any
		testkit.NoErr(t, json.Unmarshal(testkit.Must(json.Marshal(pending))(t), &row))
		delete(row, key)
		body := map[string]any{"edge_group_id": "group-a", "receipts": []any{row}}
		mustJSONRequest(t, server, http.MethodPost, target, "", body, 400)
		row[key] = nil
		mustJSONRequest(t, server, http.MethodPost, target, "", body, 400)
	}
	done := pending
	done.Sequence = 3
	done.HTTPStatus = 200
	done.ResponseForwarded = 1024
	done.Phase = "ok"
	send(200, pending)
	send(200, done)
	send(200, done)
	send(200, pending)
	conflict := done
	conflict.ResponseForwarded++
	other := pending
	other.Transaction = strings.Repeat("c", 32)
	send(409, other, conflict)
	// If the first row of the failed batch leaked, its identity would conflict.
	other.Tenant = "another"
	send(200, other)
	impossible := done
	impossible.Sequence++
	send(409, impossible)
}
