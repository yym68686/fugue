package edgeactivationpg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/bodycache"
	"fugue/internal/store/internal/edgeactivation"

	"github.com/jackc/pgx/v5/pgconn"
)

// Readiness still reads every identity, health field and SHA-256 of the actual
// node JSON in its repeatable-read transaction. Only unchanged bytes are reused;
// no readiness result, membership, fence, timestamp or authorization is cached.
var edgeReadinessBodies = NewReader(4<<20, 4096)

// Reader owns the bounded body cache, not any health or membership state.
type Reader struct{ bodies *bodycache.Cache }

func NewReader(maxBytes, maxEntries int) *Reader {
	return &Reader{bodies: bodycache.New(maxBytes, maxEntries)}
}

const edgeReadinessIdentityColumns = "edge_id, edge_group_id, slot, instance_uid, release_epoch"

var edgeReadinessReferencesSQL = "SELECT " + strings.Replace(instanceSelectColumns, "node_json,", "octet_length(convert_to(node_json::text,'UTF8')), encode(sha256(convert_to(node_json::text,'UTF8')),'hex'),", 1) + " FROM fugue_edge_node_instances ORDER BY edge_group_id, edge_id, slot, instance_uid, release_epoch"

type edgeReadinessReference struct {
	instance model.EdgeNodeInstance
	size     int
	hash     string
	body     []byte
}

// db must be the caller's fixed repeatable-read snapshot. Body refetches cannot
// mix a newer node with earlier membership or health fields.
func (r *Reader) ReadInstances(ctx context.Context, db Queryer) ([]model.EdgeNodeInstance, error) {
	rows, err := db.QueryContext(ctx, edgeReadinessReferencesSQL)
	if err != nil {
		return nil, fmt.Errorf("read edge readiness references: %w", err)
	}
	defer rows.Close()
	refs := []*edgeReadinessReference{}
	missing := []*edgeReadinessReference{}
	for rows.Next() {
		ref := &edgeReadinessReference{}
		instance := &ref.instance
		var healthSince, heartbeat sql.NullTime
		if err := rows.Scan(&instance.EdgeID, &instance.EdgeGroupID, &instance.Slot, &instance.InstanceUID, &instance.ReleaseEpoch,
			&ref.size, &ref.hash, &instance.FailureClass, &instance.EffectiveHealthy, &instance.ConsecutiveHealthy,
			&instance.ConsecutiveUnhealthy, &healthSince, &heartbeat, &instance.CreatedAt, &instance.UpdatedAt); err != nil {
			return nil, err
		}
		hash, err := hex.DecodeString(ref.hash)
		if err != nil || len(hash) != sha256.Size || hex.EncodeToString(hash) != ref.hash || ref.size < 0 {
			return nil, fmt.Errorf("invalid edge readiness body reference")
		}
		if healthSince.Valid {
			instance.HealthStateSince = healthSince.Time.UTC()
		}
		if heartbeat.Valid {
			instance.LastHeartbeatAt = heartbeat.Time.UTC()
		}
		instance.CreatedAt, instance.UpdatedAt = instance.CreatedAt.UTC(), instance.UpdatedAt.UTC()
		if body, ok := r.bodies.Get(ref.hash, ref.hash); ok && len(body) == ref.size {
			ref.body = body
		} else {
			missing = append(missing, ref)
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for first := 0; first < len(missing); first += 128 {
		if err := pgReadEdgeReadinessBodies(ctx, db, missing[first:min(first+128, len(missing))], r.bodies); err != nil {
			return nil, err
		}
	}
	instances := make([]model.EdgeNodeInstance, 0, len(refs))
	for _, ref := range refs {
		// Decode into a new value on every use, including cache hits, so caller
		// mutations never affect another request and malformed data still fails.
		if err := json.Unmarshal(ref.body, &ref.instance.Node); err != nil {
			return nil, fmt.Errorf("decode edge readiness node: %w", err)
		}
		instance, err := edgeactivation.NormalizeStoredInstance(ref.instance)
		if err != nil {
			return nil, err
		}
		instances = append(instances, instance)
	}
	return instances, nil
}

func pgReadEdgeReadinessBodies(ctx context.Context, db Queryer, refs []*edgeReadinessReference, cache *bodycache.Cache) error {
	args := make([]any, 0, 5*len(refs))
	tuples := make([]string, 0, len(refs))
	pending := make(map[string]*edgeReadinessReference, len(refs))
	for _, ref := range refs {
		key := edgeactivation.InstanceKey(ref.instance)
		if _, exists := pending[key]; exists {
			return fmt.Errorf("duplicate edge readiness identity")
		}
		pending[key] = ref
		tuples = append(tuples, "("+sqlPlaceholderList(len(args)+1, 5)+")")
		i := ref.instance
		args = append(args, i.EdgeID, i.EdgeGroupID, i.Slot, i.InstanceUID, i.ReleaseEpoch)
	}
	rows, err := db.QueryContext(ctx, "SELECT "+edgeReadinessIdentityColumns+", node_json::text FROM fugue_edge_node_instances WHERE ("+edgeReadinessIdentityColumns+") IN ("+strings.Join(tuples, ",")+")", args...)
	if err != nil {
		return fmt.Errorf("read edge readiness bodies: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var identity model.EdgeNodeInstance
		var body []byte
		if err := rows.Scan(&identity.EdgeID, &identity.EdgeGroupID, &identity.Slot, &identity.InstanceUID, &identity.ReleaseEpoch, &body); err != nil {
			return err
		}
		key := edgeactivation.InstanceKey(identity)
		ref, ok := pending[key]
		if !ok {
			return fmt.Errorf("unexpected edge readiness body")
		}
		hash := sha256.Sum256(body)
		if len(body) != ref.size || hex.EncodeToString(hash[:]) != ref.hash {
			return fmt.Errorf("edge readiness body differs from fresh reference")
		}
		ref.body = body
		cache.Put(ref.hash, ref.hash, body)
		delete(pending, key)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(pending) != 0 {
		return fmt.Errorf("edge readiness body missing")
	}
	return rows.Close()
}

const instanceSelectColumns = `edge_id, edge_group_id, slot, instance_uid, release_epoch,
	node_json, failure_class, effective_healthy, consecutive_healthy, consecutive_unhealthy,
	health_state_since, last_heartbeat_at, created_at, updated_at`

const edgeActiveEpochSelectColumns = `edge_group_id, slot, release_epoch, fence_sequence,
	min_healthy_instances, activated_at, created_at, updated_at`

type Queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func VerifySnapshot(ctx context.Context, db Queryer) error {
	activation, err := ReadActivation(ctx, db)
	if err != nil {
		return err
	}
	instances, err := edgeReadinessBodies.ReadInstances(ctx, db)
	if err != nil {
		return err
	}
	epochs, err := ReadEpochs(ctx, db, "")
	if err != nil {
		return err
	}
	controls, err := ReadControlNodes(ctx, db)
	if err != nil {
		return err
	}
	if err := edgeactivation.VerifyReadiness(instances, epochs, controls, activation); err != nil {
		return err
	}
	return nil
}

func ReadActivation(ctx context.Context, db Queryer) (model.EdgeActivationState, error) {
	return readActivation(ctx, db, false)
}

func readActivation(ctx context.Context, db Queryer, forUpdate bool) (model.EdgeActivationState, error) {
	query := `SELECT phase,generation,state_json,created_at,updated_at FROM fugue_edge_activation WHERE singleton=true`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	var phase string
	var generation int64
	var payload []byte
	var createdAt, updatedAt time.Time
	if err := db.QueryRowContext(ctx, query).Scan(&phase, &generation, &payload, &createdAt, &updatedAt); err != nil {
		return model.EdgeActivationState{}, readError(err)
	}
	if generation <= 0 {
		return model.EdgeActivationState{}, edgeactivation.ErrNotReady
	}
	var state model.EdgeActivationState
	if err := json.Unmarshal(payload, &state); err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("decode edge activation: %w", err)
	}
	if state.Phase != phase || state.Generation != uint64(generation) || !state.CreatedAt.Equal(createdAt.UTC()) || !state.UpdatedAt.Equal(updatedAt.UTC()) {
		return model.EdgeActivationState{}, edgeactivation.ErrNotReady
	}
	return edgeactivation.NormalizeState(state)
}

func ReadInstances(ctx context.Context, db Queryer, edgeGroupID string) ([]model.EdgeNodeInstance, error) {
	query := `SELECT ` + instanceSelectColumns + ` FROM fugue_edge_node_instances`
	args := []any{}
	if edgeGroupID != "" {
		query += ` WHERE edge_group_id=$1`
		args = append(args, edgeGroupID)
	}
	query += ` ORDER BY edge_group_id, edge_id, slot, instance_uid, release_epoch`
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list edge node instances: %w", err)
	}
	defer rows.Close()
	instances := []model.EdgeNodeInstance{}
	for rows.Next() {
		instance, err := scanEdgeNodeInstance(rows)
		if err != nil {
			return nil, err
		}
		instances = append(instances, instance)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate edge node instances: %w", err)
	}
	return instances, nil
}

func scanEdgeNodeInstance(scanner interface{ Scan(...any) error }) (model.EdgeNodeInstance, error) {
	var instance model.EdgeNodeInstance
	var nodeJSON []byte
	var healthStateSince, lastHeartbeatAt sql.NullTime
	if err := scanner.Scan(
		&instance.EdgeID, &instance.EdgeGroupID, &instance.Slot, &instance.InstanceUID, &instance.ReleaseEpoch,
		&nodeJSON, &instance.FailureClass, &instance.EffectiveHealthy, &instance.ConsecutiveHealthy,
		&instance.ConsecutiveUnhealthy, &healthStateSince, &lastHeartbeatAt, &instance.CreatedAt, &instance.UpdatedAt,
	); err != nil {
		return model.EdgeNodeInstance{}, err
	}
	if err := json.Unmarshal(nodeJSON, &instance.Node); err != nil {
		return model.EdgeNodeInstance{}, fmt.Errorf("decode edge instance node: %w", err)
	}
	if healthStateSince.Valid {
		instance.HealthStateSince = healthStateSince.Time.UTC()
	}
	if lastHeartbeatAt.Valid {
		instance.LastHeartbeatAt = lastHeartbeatAt.Time.UTC()
	}
	instance.CreatedAt = instance.CreatedAt.UTC()
	instance.UpdatedAt = instance.UpdatedAt.UTC()
	return edgeactivation.NormalizeStoredInstance(instance)
}

func ReadEpochs(ctx context.Context, db Queryer, edgeGroupID string) ([]model.EdgeActiveEpoch, error) {
	query := `SELECT ` + edgeActiveEpochSelectColumns + ` FROM fugue_edge_active_epochs`
	args := []any{}
	if edgeGroupID != "" {
		query += ` WHERE edge_group_id=$1`
		args = append(args, edgeGroupID)
	}
	query += ` ORDER BY edge_group_id`
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list active edge epochs: %w", err)
	}
	defer rows.Close()
	epochs := []model.EdgeActiveEpoch{}
	for rows.Next() {
		epoch, err := scanEdgeActiveEpoch(rows)
		if err != nil {
			return nil, err
		}
		epochs = append(epochs, epoch)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active edge epochs: %w", err)
	}
	return epochs, nil
}

func scanEdgeActiveEpoch(scanner interface{ Scan(...any) error }) (model.EdgeActiveEpoch, error) {
	var epoch model.EdgeActiveEpoch
	var fenceSequence int64
	if err := scanner.Scan(&epoch.EdgeGroupID, &epoch.Slot, &epoch.ReleaseEpoch, &fenceSequence,
		&epoch.MinHealthyInstances, &epoch.ActivatedAt, &epoch.CreatedAt, &epoch.UpdatedAt); err != nil {
		return model.EdgeActiveEpoch{}, err
	}
	if fenceSequence <= 0 {
		return model.EdgeActiveEpoch{}, edgeactivation.ErrNotReady
	}
	epoch.FenceSequence = uint64(fenceSequence)
	return edgeactivation.NormalizeEpoch(epoch)
}

func ReadControlNodes(ctx context.Context, db Queryer) ([]model.EdgeNode, error) {
	rows, err := db.QueryContext(ctx, `SELECT edge_id, edge_group_id
FROM fugue_edge_node_instances
GROUP BY edge_id, edge_group_id
ORDER BY edge_id`)
	if err != nil {
		return nil, fmt.Errorf("list edge control identities from instances: %w", err)
	}
	defer rows.Close()
	controls := []model.EdgeNode{}
	for rows.Next() {
		var node model.EdgeNode
		if err := rows.Scan(&node.ID, &node.EdgeGroupID); err != nil {
			return nil, err
		}
		controls = append(controls, node)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate edge control identities from instances: %w", err)
	}
	return controls, nil
}

func sqlPlaceholderList(start, count int) string {
	placeholders := make([]string, count)
	for i := range placeholders {
		placeholders[i] = fmt.Sprintf("$%d", start+i)
	}
	return strings.Join(placeholders, ", ")
}

func readError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return contract.ErrNotFound
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && (pg.Code == "23505" || pg.Code == "40001") {
		return contract.ErrConflict
	}
	return err
}

type ExclusionEvidence struct {
	Activation model.EdgeActivationState
	Instances  []model.EdgeNodeInstance
	Epochs     []model.EdgeActiveEpoch
	ObservedAt time.Time
}

// ReadExclusionEvidence reads the policy-clear evidence in the policy writer's
// transaction. When lock is true, the existing edge table lock and row lock
// must remain held until that transaction commits the policy CAS.
func ReadExclusionEvidence(ctx context.Context, tx *sql.Tx, lock bool) (ExclusionEvidence, error) {
	if lock {
		// SHARE conflicts with heartbeat and activation writers.
		if _, err := tx.ExecContext(ctx, `LOCK TABLE fugue_edge_activation, fugue_edge_active_epochs, fugue_edge_node_instances, fugue_edge_nodes IN SHARE MODE`); err != nil {
			return ExclusionEvidence{}, fmt.Errorf("lock edge exclusion clear evidence: %w", err)
		}
	}
	activation, err := readActivation(ctx, tx, lock)
	if err != nil {
		return ExclusionEvidence{}, err
	}
	instances, err := ReadInstances(ctx, tx, "")
	if err != nil {
		return ExclusionEvidence{}, err
	}
	epochs, err := ReadEpochs(ctx, tx, "")
	if err != nil {
		return ExclusionEvidence{}, err
	}
	controls, err := ReadControlNodes(ctx, tx)
	if err != nil {
		return ExclusionEvidence{}, err
	}
	if err := edgeactivation.VerifyReadiness(instances, epochs, controls, activation); err != nil {
		return ExclusionEvidence{}, err
	}
	now, err := ServerTime(ctx, tx)
	if err != nil {
		return ExclusionEvidence{}, err
	}
	return ExclusionEvidence{Activation: activation, Instances: instances, Epochs: epochs, ObservedAt: now}, nil
}
