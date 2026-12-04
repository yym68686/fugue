package managedssh

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"time"

	"fugue/internal/model"

	"golang.org/x/crypto/ssh"
)

func (server *Server) handleSession(ctx context.Context, connectionState, policy *snapshot, incoming ssh.NewChannel, connectionID, fingerprint string) {
	if len(incoming.ExtraData()) != 0 {
		_ = incoming.Reject(ssh.Prohibited, "invalid session data")
		return
	}
	channel, requests, err := incoming.Accept()
	if err != nil {
		return
	}
	defer channel.Close()
	sessionContext, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(sessionContext, func() { _ = channel.Close() })
	defer stop()
	resize := make(chan Resize, 16)
	signals := make(chan string, 16)
	request := SessionRequest{ID: model.NewID("sshsession"), Environment: map[string]string{}, Resize: resize, Signals: signals}
	terminalSize := Resize{Columns: 80, Rows: 24}
	started := false
	completed := make(chan Exit, 1)
	initialTimer := time.NewTimer(30 * time.Second)
	defer initialTimer.Stop()
	for {
		select {
		case <-sessionContext.Done():
			return
		case <-initialTimer.C:
			if !started {
				return
			}
		case exit := <-completed:
			if exit.Signal != "" {
				_, _ = channel.SendRequest("exit-signal", false, ssh.Marshal(struct {
					Signal            string
					CoreDumped        bool
					Message, Language string
				}{exit.Signal, false, "", ""}))
			}
			_, _ = channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{exit.Code}))
			_ = server.record(context.WithoutCancel(ctx), connectionState, "session_closed", connectionID, request.ID, fingerprint, "", exit.Code)
			return
		case message, open := <-requests:
			if !open {
				return
			}
			if len(message.Payload) > 65536 {
				_ = message.Reply(false, nil)
				continue
			}
			current := server.state.Load()
			if !current.authorize(connectionState.configuration.Target.User, fingerprint, time.Now().UTC()) {
				_ = server.record(context.WithoutCancel(sessionContext), current, "session_request_rejected", connectionID, request.ID, fingerprint, "authorization_expired_or_revoked", 0)
				_ = message.Reply(false, nil)
				return
			}
			accepted := false
			switch message.Type {
			case "env":
				var value struct{ Name, Value string }
				if !started && ssh.Unmarshal(message.Payload, &value) == nil && len(request.Environment) < 32 && len(value.Value) <= 4096 && !strings.ContainsRune(value.Value, 0) && environmentAllowed(current.configuration, value.Name) {
					request.Environment[value.Name] = value.Value
					accepted = true
				}
			case "pty-req":
				var value struct {
					Name                         string
					Columns, Rows, Width, Height uint32
					Modes                        string
				}
				if !started && request.Terminal == nil && current.configuration.AllowPTY && ssh.Unmarshal(message.Payload, &value) == nil && (value.Name == "" || safeToken(value.Name)) && validSize(value.Columns, value.Rows) {
					modes, err := terminalModes([]byte(value.Modes))
					if err == nil {
						terminalSize = retainTerminalDimensions(terminalSize, value.Columns, value.Rows)
						if value.Name == "" {
							value.Name = "dumb"
						}
						request.Terminal = &Terminal{Name: value.Name, Columns: terminalSize.Columns, Rows: terminalSize.Rows, Modes: modes}
						accepted = true
					}
				}
			case "window-change":
				var value struct{ Columns, Rows, Width, Height uint32 }
				if request.Terminal != nil && ssh.Unmarshal(message.Payload, &value) == nil && validSize(value.Columns, value.Rows) {
					nextSize := retainTerminalDimensions(terminalSize, value.Columns, value.Rows)
					select {
					case resize <- nextSize:
						terminalSize = nextSize
						accepted = true
					default:
					}
				}
			case "signal":
				var value struct{ Name string }
				if started && ssh.Unmarshal(message.Payload, &value) == nil && allowedSignal(value.Name) {
					select {
					case signals <- value.Name:
						accepted = true
					default:
					}
				}
			case "shell", "exec", "subsystem":
				if started || current.configuration.Target != connectionState.configuration.Target {
					_ = server.record(sessionContext, current, "session_request_rejected", connectionID, request.ID, fingerprint, "session_started_or_target_changed", 0)
					break
				}
				valid := false
				switch message.Type {
				case "shell":
					valid = len(message.Payload) == 0
					request.Kind = "shell"
				case "exec":
					var value struct{ Command string }
					valid = ssh.Unmarshal(message.Payload, &value) == nil && value.Command != "" && len(value.Command) <= 32768 && !strings.ContainsRune(value.Command, 0)
					request.Kind = "exec"
					request.Command = value.Command
				case "subsystem":
					var value struct{ Name string }
					valid = ssh.Unmarshal(message.Payload, &value) == nil && value.Name == "sftp" && current.configuration.AllowSFTP && request.Terminal == nil
					request.Kind = "sftp"
				}
				if !valid {
					_ = server.record(sessionContext, current, "session_request_rejected", connectionID, request.ID, fingerprint, "invalid_request", 0)
					break
				}
				target := connectionState.configuration.Target
				prepared, capabilities, err := server.prepareExecution(sessionContext, target)
				if err != nil {
					_ = server.record(context.WithoutCancel(sessionContext), current, "session_request_rejected", connectionID, request.ID, fingerprint, RuntimeFailureReason(err), 0)
					break
				}
				if !sessionSupported(capabilities, request) {
					closePrepared(prepared)
					_ = server.record(sessionContext, current, "session_request_rejected", connectionID, request.ID, fingerprint, "capability_not_supported", 0)
					break
				}
				current = server.state.Load()
				if !current.authorizeTarget(target, fingerprint, time.Now()) || !sessionPolicyAllows(current.configuration, request) {
					closePrepared(prepared)
					_ = server.record(context.WithoutCancel(sessionContext), connectionState, "session_request_rejected", connectionID, request.ID, fingerprint, "authorization_or_target_changed", 0)
					break
				}
				if err := server.record(sessionContext, current, "session_opened", connectionID, request.ID, fingerprint, request.Kind, 0); err != nil {
					closePrepared(prepared)
					break
				}
				current = server.state.Load()
				if !current.authorizeTarget(target, fingerprint, time.Now()) || !sessionPolicyAllows(current.configuration, request) {
					closePrepared(prepared)
					_ = server.record(context.WithoutCancel(sessionContext), connectionState, "session_request_rejected", connectionID, request.ID, fingerprint, "authorization_or_target_changed", 0)
					break
				}
				started = true
				initialTimer.Stop()
				if err := message.Reply(true, nil); err != nil {
					closePrepared(prepared)
					return
				}
				frozen := request
				go func() {
					defer closePrepared(prepared)
					standardError := io.Writer(channel.Stderr())
					if frozen.Terminal != nil {
						standardError = channel
					}
					streams := SessionIO{Stdin: channel, Stdout: channel, Stderr: standardError}
					var exit Exit
					var err error
					latest := server.state.Load()
					if !latest.authorizeTarget(target, fingerprint, time.Now()) || !sessionPolicyAllows(latest.configuration, frozen) {
						err = ErrUnauthorized
					} else if prepared != nil {
						exit, err = prepared.Run(sessionContext, frozen, streams)
					} else {
						exit, err = server.executor.Run(sessionContext, target, frozen, streams)
					}
					if err != nil {
						exit = Exit{Code: 255}
						reason := RuntimeFailureReason(err)
						if err == ErrUnauthorized {
							reason = "authorization_or_target_changed"
						}
						_ = server.record(context.WithoutCancel(sessionContext), connectionState, "session_execution_failed", connectionID, frozen.ID, fingerprint, reason, exit.Code)
						_, _ = io.WriteString(channel.Stderr(), "managed SSH execution failed\n")
					}
					completed <- exit
				}()
				continue
			}
			_ = message.Reply(accepted, nil)
		}
	}
}

func (server *Server) prepareExecution(ctx context.Context, target Target) (PreparedExecution, Capabilities, error) {
	if executor, ok := server.executor.(PreparingExecutor); ok {
		prepared, err := executor.Prepare(ctx, target)
		if err != nil {
			return nil, Capabilities{}, err
		}
		return prepared, prepared.Capabilities(), nil
	}
	capabilities, err := server.executor.Validate(ctx, target)
	return nil, capabilities, err
}

func closePrepared(prepared PreparedExecution) {
	if prepared != nil {
		_ = prepared.Close()
	}
}

func sessionPolicyAllows(configuration Configuration, request SessionRequest) bool {
	if (request.Terminal != nil && !configuration.AllowPTY) || (request.Kind == "sftp" && !configuration.AllowSFTP) {
		return false
	}
	for name := range request.Environment {
		if !environmentAllowed(configuration, name) {
			return false
		}
	}
	return true
}

func sessionSupported(capabilities Capabilities, request SessionRequest) bool {
	if !capabilities.Signals || (request.Terminal != nil && !capabilities.PTY) {
		return false
	}
	switch request.Kind {
	case "shell":
		return capabilities.Shell
	case "exec":
		return capabilities.Exec
	case "sftp":
		return capabilities.SFTP
	default:
		return false
	}
}

func environmentAllowed(configuration Configuration, name string) bool {
	for _, allowed := range configuration.AllowedEnvironment {
		if name == allowed {
			return true
		}
	}
	return false
}

func validSize(columns, rows uint32) bool {
	return columns <= 65535 && rows <= 65535
}

func retainTerminalDimensions(previous Resize, columns, rows uint32) Resize {
	if columns != 0 {
		previous.Columns = columns
	}
	if rows != 0 {
		previous.Rows = rows
	}
	return previous
}

func allowedSignal(signal string) bool {
	switch signal {
	case "ABRT", "ALRM", "FPE", "HUP", "ILL", "INT", "KILL", "PIPE", "QUIT", "SEGV", "TERM", "USR1", "USR2":
		return true
	default:
		return false
	}
}

func terminalModes(encoded []byte) (map[uint8]uint32, error) {
	modes := map[uint8]uint32{}
	if len(encoded) > 1024 {
		return nil, ErrConfiguration
	}
	for len(encoded) > 0 {
		opcode := encoded[0]
		encoded = encoded[1:]
		if opcode == 0 {
			if len(encoded) != 0 {
				return nil, ErrConfiguration
			}
			return modes, nil
		}
		if opcode >= 160 {
			return modes, nil
		}
		if len(encoded) < 4 {
			return nil, fmt.Errorf("invalid terminal mode encoding")
		}
		modes[opcode] = binary.BigEndian.Uint32(encoded[:4])
		encoded = encoded[4:]
	}
	return nil, ErrConfiguration
}
