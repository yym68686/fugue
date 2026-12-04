package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"fugue/internal/managedssh"
	"fugue/internal/sshexecutor"
)

type standardStream struct{}

func (standardStream) Read(value []byte) (int, error)  { return os.Stdin.Read(value) }
func (standardStream) Write(value []byte) (int, error) { return os.Stdout.Write(value) }
func (standardStream) Close() error                    { _ = os.Stdin.Close(); return os.Stdout.Close() }

func main() {
	var raw string
	flag.StringVar(&raw, "bound-target", "", "Target identity provided by the trusted node bootstrap")
	flag.Parse()
	var target *managedssh.Target
	if raw != "" {
		target = new(managedssh.Target)
		if json.Unmarshal([]byte(raw), target) != nil || flag.NArg() != 0 {
			os.Exit(2)
		}
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	if err := sshexecutor.ServeBoundHelper(ctx, standardStream{}, target); err != nil {
		fmt.Fprintln(os.Stderr, "managed SSH helper stopped")
		os.Exit(1)
	}
}
