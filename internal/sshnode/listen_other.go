//go:build !linux && !darwin

package sshnode

import (
	"net"

	"fugue/internal/managedssh"
)

func ListenLocal(string) (net.Listener, error) {
	return nil, managedssh.ErrConfiguration
}
