package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"time"

	"fugue/internal/edgetransfer"
	"fugue/internal/httpx"
	"fugue/internal/staticedgecontract"
)

func (s *Server) handleEdgeTransferReceipts(w http.ResponseWriter, r *http.Request) {
	auth, ok := s.authorizeEdgeRequest(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, edgetransfer.MaxBody))
	var batch edgetransfer.Batch
	if err != nil || staticedgecontract.StrictJSON(body, &batch) != nil || !batch.Valid() {
		httpx.WriteError(w, http.StatusBadRequest, "invalid Edge transfer batch")
		return
	}
	if !auth.IsScoped() || batch.Group != auth.GroupID() || batch.Receipts[0].Node != auth.EdgeID() {
		httpx.WriteError(w, http.StatusForbidden, "exact node-scoped Edge identity required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.store.RecordEdgeTransfers(ctx, batch); err != nil {
		if errors.Is(err, edgetransfer.ErrConflict) {
			httpx.WriteError(w, http.StatusConflict, "conflicting Edge transfer observation")
			return
		}
		s.writeStoreError(w, err)
		return
	}
	h := sha256.Sum256(body)
	httpx.WriteJSON(w, http.StatusOK, edgetransfer.Ack{Digest: hex.EncodeToString(h[:])})
}
