//go:build !linux

package edgehost

import "errors"

func ExecuteCommand(c Command) (any, error) { return Execute(c.Action, c.Role) }

func Execute(string, string) (any, error) {
	return nil, errors.New("service management requires a Linux host")
}
