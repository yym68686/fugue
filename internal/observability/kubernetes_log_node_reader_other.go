//go:build !linux

package observability

import (
	"context"
	"errors"
	"io"
)

type nodeLogReader struct{}

func newNodeLogReader(string, string) (*nodeLogReader, error) {
	return nil, errors.New("node-local CRI log collection requires Linux")
}

func (*nodeLogReader) open(context.Context, kubernetesLogTarget, int) (*rotationLogReader, error) {
	return nil, errors.New("node-local CRI log collection requires Linux")
}

func (*nodeLogReader) openCurrent(context.Context, kubernetesLogTarget, int) (io.ReadCloser, error) {
	return nil, errors.New("node-local CRI log collection requires Linux")
}

func (*nodeLogReader) Close() error { return nil }
