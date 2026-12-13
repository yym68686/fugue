package store

import (
	"fugue/internal/model"
	"testing"
)

func TestOperationViewPortCannotAcquireCoreWrites(t *testing.T) {
	reads := any((&Store{}).OperationViews())
	if _, ok := reads.(interface {
		CreateOperation(model.Operation) (model.Operation, error)
	}); ok {
		t.Fatal("read-only port exposes operation creation")
	}
	if _, ok := reads.(interface {
		CancelOperation(string, string) (model.Operation, error)
	}); ok {
		t.Fatal("read-only port exposes cancellation")
	}
	if _, ok := reads.(interface {
		TryClaimPendingOperation(model.Operation) (model.Operation, bool, error)
	}); ok {
		t.Fatal("read-only port exposes queue claims")
	}
}
