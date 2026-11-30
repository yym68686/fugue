package sourceimport

import (
	"fmt"
	"math"
	"strings"
	"time"

	"fugue/internal/model"
)

const (
	ComposeDependencyStarted   = "service_started"
	ComposeDependencyHealthy   = "service_healthy"
	ComposeDependencyCompleted = "service_completed_successfully"
)

type ComposeDependency struct {
	Condition string
	Required  bool
}

func (service ComposeService) DependencyRule(name string) ComposeDependency {
	if rule, ok := service.DependencyRules[name]; ok {
		return rule
	}
	return ComposeDependency{Condition: ComposeDependencyStarted, Required: true}
}

func parseHealthcheckTest(raw any, vars map[string]string) []string {
	interpolate := func(value string) string {
		// A doubled dollar is passed to the container rather than expanded
		// against the Compose project's variables.
		parts := strings.Split(value, "$$")
		for index := range parts {
			parts[index] = resolveComposeInterpolation(parts[index], vars)
		}
		return strings.Join(parts, "$")
	}
	switch value := raw.(type) {
	case nil:
		return nil
	case string:
		return []string{"CMD-SHELL", interpolate(value)}
	case []any:
		test := make([]string, 0, len(value))
		for _, argument := range value {
			if arg, ok := argument.(string); ok {
				test = append(test, interpolate(arg))
			} else {
				return []string{""}
			}
		}
		return test
	default:
		return []string{""}
	}
}

func (service ComposeService) ExecReadiness() (*model.AppExecReadiness, error) {
	check := service.Healthcheck
	if check == nil || check.Disable || len(check.Test) == 0 || (len(check.Test) == 1 && check.Test[0] == "NONE") {
		return nil, nil
	}
	var command []string
	switch {
	case check.Test[0] == "CMD" && len(check.Test) >= 2:
		command = append([]string(nil), check.Test[1:]...)
	case check.Test[0] == "CMD-SHELL" && len(check.Test) == 2 && strings.TrimSpace(check.Test[1]) != "":
		command = []string{"/bin/sh", "-c", check.Test[1]}
	default:
		return nil, fmt.Errorf("compose service %q has an invalid healthcheck test", service.Name)
	}
	if strings.TrimSpace(command[0]) == "" {
		return nil, fmt.Errorf("compose service %q healthcheck has no executable", service.Name)
	}
	for _, arg := range command {
		if strings.ContainsRune(arg, 0) || len(composeMissingRequiredEnvNames(arg)) > 0 {
			return nil, fmt.Errorf("compose service %q healthcheck contains an invalid or unresolved argument", service.Name)
		}
	}
	period, err := healthcheckSeconds(check.Interval, 30)
	if err != nil {
		return nil, fmt.Errorf("compose service %q healthcheck interval: %w", service.Name, err)
	}
	timeout, err := healthcheckSeconds(check.Timeout, 30)
	if err != nil {
		return nil, fmt.Errorf("compose service %q healthcheck timeout: %w", service.Name, err)
	}
	retries := check.Retries
	if retries == 0 {
		retries = 3
	}
	if retries < 1 || retries > math.MaxInt32 {
		return nil, fmt.Errorf("compose service %q healthcheck retries must be a positive 32-bit integer", service.Name)
	}
	return &model.AppExecReadiness{Command: command, PeriodSeconds: period, TimeoutSeconds: timeout, FailureThreshold: retries}, nil
}

func healthcheckSeconds(raw string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration <= 0 || duration > time.Duration(math.MaxInt32)*time.Second {
		return 0, fmt.Errorf("expected a positive duration within the Kubernetes probe range")
	}
	return int((duration-1)/time.Second + 1), nil
}
