package sshexecutor

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/testkit"
)

func TestExecutionProtocolBackpressureAndExit(test *testing.T) {
	target := processTarget(test)
	client, helper := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- ServeHelper(ctx, helper) }()
	data := strings.Repeat("payload-", 32768)
	request := managedssh.SessionRequest{Kind: "exec", Command: "cat; printf helper-stderr >&2; exit 9"}
	invocation := Invocation{Schema: "fugue.ssh-execution/v1", Target: target, Shell: "/bin/sh", Kind: request.Kind, Command: request.Command}
	var output, diagnostic bytes.Buffer
	exit, err := ExecuteHelper(ctx, client, invocation, request, managedssh.SessionIO{Stdin: strings.NewReader(data), Stdout: &output, Stderr: &diagnostic})
	if err != nil || exit.Code != 9 || output.String() != data || diagnostic.String() != "helper-stderr" {
		test.Fatal("helper protocol lost data or exit status", exit, len(output.Bytes()), diagnostic.String(), err)
	}
	if err := <-done; err != nil {
		test.Fatal(err)
	}
}

func TestExecutionProtocolSignalDoesNotWaitForStdinConsumption(test *testing.T) {
	target := processTarget(test)
	client, helper := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- ServeHelper(ctx, helper) }()
	signals := make(chan string, 1)
	go func() { time.Sleep(100 * time.Millisecond); signals <- "TERM" }()
	request := managedssh.SessionRequest{Kind: "exec", Command: "sleep 60", Signals: signals}
	invocation := Invocation{Schema: "fugue.ssh-execution/v1", Target: target, Shell: "/bin/sh", Kind: request.Kind, Command: request.Command}
	exit, err := ExecuteHelper(ctx, client, invocation, request, managedssh.SessionIO{Stdin: strings.NewReader(strings.Repeat("input", 32768)), Stdout: io.Discard, Stderr: io.Discard})
	if err != nil || exit.Signal != "TERM" {
		test.Fatal("blocked stdin prevented control delivery", exit, err)
	}
	if err := <-done; err != nil {
		test.Fatal(err)
	}
}

func TestExecutionProtocolRejectsOversizedFrames(test *testing.T) {
	var encoded bytes.Buffer
	encoded.WriteByte(frameStart)
	if err := binary.Write(&encoded, binary.BigEndian, uint32(maxFrameSize+1)); err != nil {
		test.Fatal(err)
	}
	if _, _, err := readFrame(&encoded); err == nil {
		test.Fatal("unbounded frame accepted")
	}
}

func TestPreparedHelperBindsTargetAndDispatchesAtMostOnce(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("bound helper resolves a Linux container account from /etc/passwd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := processTarget(t)
	client, helper := net.Pipe()
	defer client.Close()
	done := make(chan error, 1)
	go func() { done <- ServeBoundHelper(ctx, helper, &target) }()
	capabilities, err := PrepareHelper(client, target)
	testkit.Requiref(t, !(err != nil || !capabilities.Exec), "prepare=%+v: %v", capabilities, err)
	invocation := Invocation{Schema: "fugue.ssh-execution/v1", Target: target, Kind: "exec", Command: "printf started"}
	var output strings.Builder
	streams := managedssh.SessionIO{Stdin: strings.NewReader(""), Stdout: &output, Stderr: io.Discard}
	if exit, err := ExecuteHelper(ctx, client, invocation, managedssh.SessionRequest{Kind: "exec"}, streams); err != nil || exit.Code != 0 || output.String() != "started" {
		t.Fatalf("execution=%+v %v output=%q", exit, err, output.String())
	}
	testkit.NoErr(t, <-done)
	if _, err := ExecuteHelper(ctx, client, invocation, managedssh.SessionRequest{Kind: "exec"}, streams); err == nil || output.String() != "started" {
		t.Fatal("a prepared stream accepted a second command")
	}

	client, helper = net.Pipe()
	defer client.Close()
	go func() { done <- ServeBoundHelper(ctx, helper, &target) }()
	if _, err := PrepareHelper(client, target); err != nil {
		t.Fatal(err)
	}
	invocation.Target.ContainerID = "replacement"
	if _, err := ExecuteHelper(ctx, client, invocation, managedssh.SessionRequest{Kind: "exec"}, streams); err == nil || output.String() != "started" {
		t.Fatal("changed target was accepted")
	}
	if err := <-done; err != managedssh.ErrUnauthorized {
		t.Fatalf("helper rejected target with: %v", err)
	}
}
