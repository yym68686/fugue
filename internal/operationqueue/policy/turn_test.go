package policy

import (
	"fmt"
	"testing"
	"time"

	"fugue/internal/model"
)

func BenchmarkClaimTurn(b *testing.B) {
	for _, n := range []int{8, 64, 256} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			ops := make([]model.Operation, n)
			for i := range ops {
				ops[i] = model.Operation{ID: fmt.Sprint(i), AppID: "same", Status: model.OperationStatusPending, CreatedAt: time.Unix(int64(i), 0)}
			}
			ops[n-1].Status = model.OperationStatusWaitingAgent
			b.ReportAllocs()
			for b.Loop() {
				s := NewSnapshot(ops, nil)
				for _, op := range ops {
					if op.Status == model.OperationStatusPending && s.Evaluate(op, time.Time{}).Reason != AppBusy {
						b.Fatal("agent still owns app")
					}
				}
			}
		})
	}
}

func TestIndexedTurnMatchesDetailedBlockers(t *testing.T) {
	now := time.Now()
	for _, owner := range []string{model.OperationStatusRunning, model.OperationStatusWaitingAgent, model.OperationStatusPending} {
		ops := []model.Operation{
			{ID: "c", AppID: "a", Status: owner, CreatedAt: now.Add(time.Second)},
			{ID: "b", AppID: "a", Status: model.OperationStatusPending, CreatedAt: now},
			{ID: "a", AppID: "a", Status: model.OperationStatusPending, CreatedAt: now, Type: model.OperationTypeImport},
			{ID: "d", AppID: "b", Status: model.OperationStatusPending, CreatedAt: now},
		}
		s := NewSnapshot(ops, nil)
		for _, op := range ops {
			if op.Status != model.OperationStatusPending {
				continue
			}
			blocked := len(ClaimTurnBlockers(op, s.ActiveByApp[op.AppID])) > 0
			if got := s.Evaluate(op, now); (got.Reason == AppBusy) != blocked {
				t.Errorf("owner=%s op=%s decision=%v blocked=%t", owner, op.ID, got.Reason, blocked)
			}
		}
	}
}
