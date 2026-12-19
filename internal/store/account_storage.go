package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

const accountGiB int64 = 1 << 30
const accountQuoteTTL = 10 * time.Minute

func accountEnvelope(b model.TenantBilling) string {
	return sc.Digest([]any{b.TenantID, b.ManagedCap, normalizeBillingPriceBook(b.PriceBook)})
}

// The activation delta includes the full managed envelope, including compute,
// when the first delivered resource will be the empty quota.
func priceAccountChange(c *sc.AccountChange, b model.TenantBilling, state storeProjection) error {
	book := normalizeBillingPriceBook(b.PriceBook)
	c.Currency = book.Currency
	cap := b.ManagedCap
	cap.StorageGibibytes = c.TargetTotal
	available := int64(math.MaxInt64) / book.HoursPerMonth
	for _, r := range [][2]int64{{cap.CPUMilliCores, book.CPUMicroCentsPerMilliCoreHour}, {cap.MemoryMebibytes, book.MemoryMicroCentsPerMiBHour}, {cap.StorageGibibytes, book.StorageMicroCentsPerGiBHour}} {
		if r[0] < 0 || r[0] > available/r[1] {
			return sc.Invalid("the resulting managed envelope exceeds the billing range")
		}
		available -= r[0] * r[1]
	}
	live := deliveredResources(&state, b.TenantID, tenantManagedCommittedResourcesForBilling(&state, b))
	old := activatedManagedHourlyRateMicroCents(b, live)
	b.ManagedCap = cap
	c.Hourly = billingHourlyRateMicroCents(b) - old
	c.Monthly = c.Hourly * book.HoursPerMonth
	c.Activates = old == 0 && c.Hourly > 0
	return nil
}

func eligibleAccountResources(ctx context.Context, tx *sql.Tx, b model.TenantBilling, s storeProjection) error {
	// Until build output can be reserved before upload, keep registry-backed
	// sources on the original contract. A sampled size is not a hard ceiling.
	if b.ManagedImageStorageGibibytes > 0 {
		return accountImageBlocker()
	}
	for _, app := range s.Apps {
		if app.TenantID != b.TenantID {
			continue
		}
		if app.Source != nil || app.OriginSource != nil || app.BuildSource != nil {
			return accountImageBlocker()
		}
		if ps := app.Spec.PersistentStorage; app.Spec.Workspace != nil || ps != nil && !ps.AccountStorage() {
			return sc.AccountUnavailable("an existing volume requires a reviewed migration before this workspace can enroll")
		}
	}
	// Import work is durable before its source or a registry sample appears on
	// the app. The same tenant billing lock serializes both admissions.
	var pending bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_operations WHERE tenant_id=$1 AND type=$2 AND status IN ($3,$4,$5))`, b.TenantID, model.OperationTypeImport, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent).Scan(&pending)
	if err != nil {
		return err
	}
	if pending {
		return accountImageBlocker()
	}
	return nil
}

func accountImageBlocker() *sc.Blocker {
	return sc.Reject("storage_account_image_budget_required", "managed builds and image retention need an independent storage budget", "use an external image without managed retention")
}

func accountDestination(ctx context.Context, tx *sql.Tx, a accountQuota, r sc.AccountRequest, policy sc.RuntimePolicy, lock bool) (sc.NodePool, error) {
	var zero sc.NodePool
	if !policy.AccountsEnabled(r.Tenant) {
		return zero, sc.AccountUnavailable("workspace storage purchases are not enabled for this runtime and account")
	}
	if a.id != "" && a.runtime != r.Runtime {
		return zero, sc.AccountUnavailable("the workspace is already bound to another runtime")
	}
	pools, err := nodePools(ctx, tx, PoolFilter{Runtime: r.Runtime, State: "ready", ID: a.pool})
	if err != nil {
		return zero, err
	}
	var rejected error = sc.AccountUnavailable("no compatible verified storage location is available")
	for _, p := range pools {
		if !p.Device.Supports(policy) || r.Node != "" && r.Node != p.Device.Node {
			continue
		}
		if lock {
			p, err = lockNodePool(ctx, tx, p.ID)
			if err != nil {
				return zero, err
			}
		}
		if a.id == "" && p.Count >= p.Limits.MaxVolumes {
			rejected = sc.AccountUnavailable("no more volume slots at this location")
			if lock {
				return zero, rejected
			}
			continue
		}
		files := p.Limits.Inodes
		if a.id != "" {
			files = 0
			if lock {
				current, err := readAccountQuota(ctx, tx, r.Tenant)
				if err != nil {
					return zero, err
				}
				if current.id != a.id || current.revision != a.revision {
					return zero, sc.RevisionChanged()
				}
				a = current
			}
			if !a.matches(p, a.ack, a.confirmed) {
				return zero, sc.Stale(time.Time{})
			}
		}
		exposure, err := accountPoolExposure(ctx, tx, p)
		if err != nil {
			return zero, err
		}
		if err = p.AdmitAccount(policy, exposure, r.Capacity*accountGiB-a.confirmed, files, time.Now().UTC()); err != nil {
			rejected = err
			// Never acquire a second domain lock on a failed confirmation.
			if lock {
				return zero, err
			}
			continue
		}
		return p, nil
	}
	return zero, rejected
}

func validateAccountRequest(r sc.AccountRequest, key, match string) error {
	if r.Preview == nil || strings.TrimSpace(r.Tenant) == "" || strings.TrimSpace(r.Runtime) == "" || len(r.Tenant) > 128 || len(r.Runtime) > 128 || len(r.Node) > 253 || r.Capacity < 1 || r.Capacity > sc.MaxCapacity/accountGiB {
		return sc.Invalid("tenant, managed runtime, positive GiB target and preview are required")
	}
	if *r.Preview {
		if r.TargetTotal != 0 || !r.Expires.IsZero() || r.Digest != "" || key != "" || match != "" {
			return sc.Invalid("preview must not contain confirmation fields")
		}
	} else if strings.TrimSpace(key) == "" || len(key) > 200 || len(r.Digest) != 64 || match != `"`+r.Digest+`"` || r.TargetTotal < 1 || r.Expires.IsZero() || r.Node == "" {
		return sc.RevisionChanged()
	}
	return nil
}

// Review and commit run the same calculation. The quote is deterministic over
// contract facts, never over moving free-block samples. Confirmation repeats
// the physical checks under the selected domain's lock.
func (s *Store) ChangeAccountStorage(ctx context.Context, r sc.AccountRequest, key, match string, verify func(context.Context, sc.AccountChange) error) (sc.AccountChange, error) {
	c, err := s.accountChange(ctx, r, key, match, false)
	// A committed order replays even after the cluster becomes unreachable.
	if err != nil || c.ID != "" || !c.Executable {
		return c, err
	}
	// No billing lock or database connection is held during Kubernetes I/O.
	if err = verify(ctx, c); err != nil {
		if *r.Preview && errors.As(err, &c.Blocker) {
			c.Executable, c.Digest = false, ""
			return c, nil
		}
		return sc.AccountChange{}, err
	}
	if *r.Preview {
		return c, nil
	}
	return s.accountChange(ctx, r, key, match, true)
}

func (s *Store) accountChange(ctx context.Context, r sc.AccountRequest, key, match string, write bool) (sc.AccountChange, error) {
	var c sc.AccountChange
	if err := validateAccountRequest(r, key, match); err != nil {
		return c, err
	}
	opts := &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}
	if write {
		opts = nil
	}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return c, err
	}
	defer tx.Rollback()
	bill, err := s.pgGetTenantBillingRecordTx(ctx, tx, r.Tenant, write)
	if err != nil {
		return c, err
	}
	requestHash := sc.Digest([]any{r, match})
	now := time.Now().UTC()
	if !*r.Preview {
		old, hash, err := readAccountChange(ctx, tx, r.Tenant, "", key)
		if err == nil {
			if hash != requestHash {
				return c, sc.Reject("storage_order_key_conflict", "idempotency key belongs to a different request", "use the original request or a new key")
			}
			return old, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return c, err
		}
		if !r.Expires.After(now) || r.Expires.After(now.Add(accountQuoteTTL)) {
			return c, sc.RevisionChanged()
		}
	} else {
		r.Expires = now.Add(accountQuoteTTL).Truncate(time.Second)
	}
	a, err := readAccountQuota(ctx, tx, r.Tenant)
	if err != nil {
		return c, err
	}
	if a.change != "" {
		return c, sc.Reject("storage_account_change_pending", "a storage change is already pending", "check the existing order")
	}
	if r.Capacity*accountGiB <= a.confirmed {
		if !*r.Preview {
			return c, sc.RevisionChanged()
		}
		return c, sc.Reject("storage_shrink_unsupported", "only a larger workspace capacity can be requested", "keep the current capacity until a fenced reduction is supported")
	}
	state, err := s.pgLoadTenantBillingStateTx(ctx, tx, r.Tenant)
	if err != nil {
		return c, err
	}
	budget, _ := storageTotals(state, bill)
	other := budget.Authorized - a.confirmed
	if other < 0 || other > math.MaxInt64-r.Capacity*accountGiB {
		return c, sc.Invalid("inconsistent storage commitments")
	}
	c = sc.AccountChange{State: "preview", AllowIncrease: r.AllowIncrease, Tenant: r.Tenant, Runtime: r.Runtime, Revision: a.ack, Capacity: r.Capacity, Previous: a.confirmed / accountGiB, Other: other, Total: bill.ManagedCap.StorageGibibytes, Expires: r.Expires.UTC()}
	c.MinimumTotal = 1 + (other+r.Capacity*accountGiB-1)/accountGiB
	c.TargetTotal = max(c.Total, c.MinimumTotal)
	if err = priceAccountChange(&c, bill, state); err != nil {
		return c, err
	}
	reject := func(err error) (sc.AccountChange, error) {
		if *r.Preview && errors.As(err, &c.Blocker) {
			return c, nil
		}
		return c, err
	}
	if c.TargetTotal > c.Total && !r.AllowIncrease {
		return reject(sc.Shortage("storage_budget_exceeded", r.Capacity*accountGiB-a.confirmed, budget.Available))
	}
	if bill.BalanceMicroCents <= 0 {
		return reject(sc.Reject("storage_account_balance_required", "a positive balance is required", "top up the account"))
	}
	if err = eligibleAccountResources(ctx, tx, bill, state); err != nil {
		return reject(err)
	}
	if write {
		var rev int64
		if err = tx.QueryRowContext(ctx, `SELECT revision FROM fugue_storage_policies WHERE runtime_id=$1 FOR SHARE`, r.Runtime).Scan(&rev); errors.Is(err, sql.ErrNoRows) {
			return c, sc.RevisionChanged()
		} else if err != nil {
			return c, err
		}
	}
	policy, err := readRuntimeStoragePolicy(ctx, tx, r.Runtime)
	if err != nil {
		return c, err
	}
	p, err := accountDestination(ctx, tx, a, r, policy, write)
	if err != nil {
		return reject(err)
	}
	c.Node, c.NodeUID = p.Device.Node, p.Device.NodeUID
	c.FileLimit = p.Limits.Inodes
	c.Executable = true
	envelope := accountEnvelope(bill)
	c.Digest = sc.Digest([]any{c, envelope, policy, a.id, a.generation, p.ID, p.Domain, p.Revision, p.Fingerprint, p.Limits})
	if *r.Preview {
		return c, nil
	}
	if c.Digest != r.Digest || c.TargetTotal != r.TargetTotal || !time.Now().Before(c.Expires) {
		return c, sc.RevisionChanged()
	}
	if !write {
		return c, nil
	}
	c.ID = model.NewID("storageaccount")
	c.State = "pending"
	hold := min(budget.Available, r.Capacity*accountGiB-a.confirmed)
	if err = reserveAccountChange(ctx, tx, a, p, c, envelope, hold, key, requestHash); err != nil {
		return c, err
	}
	return c, tx.Commit()
}

func reserveAccountChange(ctx context.Context, tx *sql.Tx, a accountQuota, p sc.NodePool, c sc.AccountChange, envelope string, hold int64, key, hash string) error {
	var project int64
	err := tx.QueryRowContext(ctx, `UPDATE fugue_storage_node_pools SET allocation_revision=allocation_revision+1,
 next_project=next_project+CASE WHEN $2 THEN 1 ELSE 0 END WHERE domain_id=$1 RETURNING next_project-1`, p.Domain, a.id == "").Scan(&project)
	if err != nil {
		return err
	}
	target := c.Capacity * accountGiB
	if a.id == "" {
		a.id = model.NewID("quota")
		_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_account_quotas(quota_id,tenant_id,runtime_id,domain_id,pool_id,node_epoch,project_id,inode_limit,state,target_bytes,revision)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,'preparing',$9,1)`, a.id, c.Tenant, c.Runtime, p.Domain, p.ID, p.Device.Epoch, project, p.Limits.Inodes, target)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_storage_account_quotas SET target_bytes=$2,revision=revision+1 WHERE quota_id=$1`, a.id, target)
	}
	if err != nil {
		return mapDBErr(err)
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_storage_account_changes(id,tenant_id,quota_id,revision,request_key,request_hash,quote,envelope_hash,old_budget_hold)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, c.ID, c.Tenant, a.id, c.Revision+1, key, hash, raw, envelope, hold)
	return mapDBErr(err)
}

func readAccountChange(ctx context.Context, q sqlQueryer, tenant, id, key string) (sc.AccountChange, string, error) {
	var c sc.AccountChange
	var raw []byte
	var hash string
	var failed bool
	var completed *time.Time
	err := q.QueryRowContext(ctx, `SELECT quote,request_hash,execution_failed,completed_at FROM fugue_storage_account_changes
 WHERE tenant_id=$1 AND (($2<>'' AND id=$2) OR ($2='' AND request_key=$3))`, tenant, id, key).Scan(&raw, &hash, &failed, &completed)
	if err != nil {
		return c, "", mapDBErr(err)
	}
	if err = json.Unmarshal(raw, &c); err != nil {
		return c, "", err
	}
	if completed != nil {
		c.Completed = completed
		c.State = "completed"
	} else if failed {
		c.State = "blocked"
		c.Blocker = sc.AccountUnavailable("the platform must verify the storage device before retrying the original order")
	}
	return c, hash, nil
}
func (s *Store) GetAccountStorageChange(ctx context.Context, tenant, id string) (sc.AccountChange, error) {
	if tenant == "" || id == "" {
		return sc.AccountChange{}, ErrInvalidInput
	}
	c, _, err := readAccountChange(ctx, s.db, tenant, id, "")
	return c, err
}
