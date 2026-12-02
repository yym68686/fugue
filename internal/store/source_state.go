package store

import (
	"fugue/internal/model"
	"fugue/internal/store/operationread"
)

func marshalAppSourceState(app model.App) ([]byte, error) {
	return operationread.MarshalAppSource(app)
}

func decodeAppSourceState(raw []byte) (*model.AppSource, *model.AppSource, error) {
	return operationread.DecodeAppSource(raw)
}

func marshalOperationSourceState(op model.Operation) ([]byte, error) {
	return operationread.MarshalOperationSource(op)
}

func decodeOperationConfigBase(raw []byte) (*model.AppSpec, error) {
	return operationread.DecodeConfigBase(raw)
}

func decodeOperationSourceState(raw []byte) (*model.AppSource, *model.AppSource, error) {
	return operationread.DecodeOperationSource(raw)
}
