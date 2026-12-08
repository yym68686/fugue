//go:build linux

package main

import (
	"os"

	"fugue/internal/workspacefs"
)

func main() {
	if err := workspacefs.ServeOnce(os.Stdin, os.Stdout); err != nil {
		os.Exit(1)
	}
}
