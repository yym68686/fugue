// Package billingpause owns the controller's billing hold scheduling policy.
// Ledger settlement and hold transitions are performed by the supplied Store
// commands; workload observation and reconciliation are transport adapters.
package billingpause

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

type Observation struct {
	Nodes                     []string
	Running, Ready, Ambiguous bool
}

type SweepPorts struct {
	ListTenants func() ([]model.Tenant, error)
	ListHeld    func(context.Context) ([]contract.BillingPauseTarget, error)
	Preview     func(context.Context, []string) ([]contract.BillingPauseTarget, error)
	Settle      func(context.Context, []string) ([]contract.BillingPauseTarget, error)
	Observe     func(context.Context, contract.BillingPauseTarget) (Observation, error)
	Begin       func(context.Context, contract.BillingPauseTarget, []string) (bool, error)
	Reconcile   func(context.Context, contract.BillingPauseTarget) error
	Logf        func(string, ...any)
}

func tenantPolicy(configured []string) (bool, map[string]bool) {
	selected := make(map[string]bool)
	for _, id := range configured {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			selected[trimmed] = true
		}
	}
	all := len(selected) == 1 && selected["*"]
	delete(selected, "*")
	return all, selected
}

func settlementTenants(targets []contract.BillingPauseTarget, existing map[string]bool, all bool, selected map[string]bool) []string {
	var tenants []string
	seen := make(map[string]bool)
	for _, target := range targets {
		id := target.TenantID
		if existing[target.ID] || seen[id] || (!all && !selected[id]) {
			continue
		}
		seen[id] = true
		tenants = append(tenants, id)
	}
	return tenants
}

// Sweep observes every active tenant without settling its ledger. Only tenants
// enrolled in enforcement are settled before a new hold can be requested.
// Existing holds remain in force even when enrollment is removed.
func Sweep(ctx context.Context, configured []string, p SweepPorts) error {
	tenants, err := p.ListTenants()
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(tenants))
	enforceAll, enforce := tenantPolicy(configured)
	for _, tenant := range tenants {
		if tenant.Status == "active" {
			ids = append(ids, tenant.ID)
		}
	}
	slices.Sort(ids)
	var failures []error
	paused, err := p.ListHeld(ctx)
	if err != nil {
		return err
	}
	existing := make(map[string]bool, len(paused))
	for _, target := range paused {
		existing[target.ID] = true
	}
	matched, ready, enforced, skipped := 0, 0, 0, 0
	for batch := range slices.Chunk(ids, 40) {
		targets, err := p.Preview(ctx, batch)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		selected := settlementTenants(targets, existing, enforceAll, enforce)
		if len(selected) > 0 {
			settled, err := p.Settle(ctx, selected)
			if err != nil {
				failures = append(failures, err)
				continue
			}
			for _, target := range settled {
				if existing[target.ID] {
					continue
				}
				live, err := p.Observe(ctx, target)
				if err != nil {
					failures = append(failures, fmt.Errorf("%s: %w", target.ID, err))
					continue
				}
				if !live.Running || live.Ambiguous {
					continue
				}
				created, err := p.Begin(ctx, target, live.Nodes)
				if err != nil {
					failures = append(failures, err)
				} else if created {
					paused = append(paused, target)
					existing[target.ID] = true
					enforced++
					p.Logf("billing pause created tenant=%s project=%s workload=%s kind=%s", target.TenantID, target.ProjectID, target.ID, target.Kind)
				}
			}
		}
		for _, target := range targets {
			if existing[target.ID] {
				continue
			}
			live, err := p.Observe(ctx, target)
			if err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", target.ID, err))
				continue
			}
			if live.Running {
				matched++
				if live.Ambiguous {
					skipped++
				}
				if live.Ready {
					ready++
				}
				p.Logf("billing pause preview tenant=%s project=%s workload=%s kind=%s ready=%t placement_check=%t", target.TenantID, target.ProjectID, target.ID, target.Kind, live.Ready, !live.Ambiguous)
			}
		}
	}
	for _, target := range paused {
		check, cancel := context.WithTimeout(ctx, 8*time.Second)
		err := p.Reconcile(check, target)
		cancel()
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", target.ID, err))
		}
	}
	p.Logf("billing pause sweep candidates=%d ready=%d held=%d new_pauses=%d ambiguous=%d errors=%d", matched, ready, len(paused), enforced, skipped, len(failures))
	return errors.Join(failures...)
}
