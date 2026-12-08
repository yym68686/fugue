package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/tlsissuance"
	"sort"
	"strings"
	"time"
)

const (
	defaultDNSACMEChallengeTTL = 60
	maxDNSACMEChallengeTTL     = 3600
)

func (s *Store) ListDNSACMEChallenges(zone string, includeExpired bool) ([]model.DNSACMEChallenge, error) {
	zone = normalizeDNSZone(zone)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.DNSACMEChallenge, error) {

		query := `
SELECT id, zone, name, value, ttl, owner, created_by, expires_at, created_at, updated_at
FROM fugue_dns_acme_challenges`
		args := []any{}
		where := []string{}
		if zone != "" {
			args = append(args, zone)
			where = append(where, fmt.Sprintf("zone = $%d", len(args)))
		}
		if !includeExpired {
			args = append(args, time.Now().UTC())
			where = append(where, fmt.Sprintf("expires_at > $%d", len(args)))
		}
		for index, clause := range where {
			if index == 0 {
				query += " WHERE " + clause
			} else {
				query += " AND " + clause
			}
		}
		query += ` ORDER BY zone ASC, name ASC, expires_at ASC, id ASC`

		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("list dns acme challenges: %w", err)
		}
		defer rows.Close()

		challenges := []model.DNSACMEChallenge{}
		for rows.Next() {
			challenge, err := scanDNSACMEChallenge(rows)
			if err != nil {
				return nil, err
			}
			challenges = append(challenges, challenge)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate dns acme challenges: %w", err)
		}
		return challenges, nil
	})
}

func (s *Store) UpsertDNSACMEChallenge(challenge model.DNSACMEChallenge, actors ...model.Principal) (model.DNSACMEChallenge, error) {
	challenge, err := normalizeDNSACMEChallengeForStore(challenge)
	if err != nil {
		return model.DNSACMEChallenge{}, err
	}
	return s.pgUpsertDNSACMEChallenge(context.Background(), challenge, actors, nil)
}

func (s *Store) PresentIssuerDNSChallenge(ctx context.Context, challenge model.DNSACMEChallenge, effect TLSIssuanceEffect) (model.DNSACMEChallenge, error) {
	challenge, err := normalizeDNSACMEChallengeForStore(challenge)
	if err != nil {
		return model.DNSACMEChallenge{}, err
	}
	if !matchesIssuerDNSChallenge(challenge, effect) {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	return s.pgUpsertDNSACMEChallenge(ctx, challenge, nil, &effect)
}

func (s *Store) RemoveIssuerDNSChallenge(ctx context.Context, challenge model.DNSACMEChallenge, effect TLSIssuanceEffect) (model.DNSACMEChallenge, error) {
	if !matchesIssuerDNSChallenge(challenge, effect) || challenge.UpdatedAt.IsZero() {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	return s.pgDeleteDNSACMEChallenge(ctx, challenge.ID, nil, nil, &effect, challenge.UpdatedAt)
}

func matchesIssuerDNSChallenge(challenge model.DNSACMEChallenge, effect TLSIssuanceEffect) bool {
	return effect.Domain.Mode == "dns-01" && challenge.Zone == effect.Domain.DNSZone && challenge.Name == "_acme-challenge."+effect.Domain.Hostname &&
		challenge.Owner == effect.Policy.IssuerID && challenge.CreatedBy == "tls-issuer" && challenge.ID == dnsACMEChallengeID(challenge.Zone, challenge.Name, challenge.Value)
}

func (s *Store) DeleteDNSACMEChallenge(id string) (model.DNSACMEChallenge, error) {
	return s.deleteDNSACMEChallenge(id, nil, nil)
}

func (s *Store) DeleteAuthorizedDNSACMEChallenge(id string, domains []string, actor model.Principal) (model.DNSACMEChallenge, error) {
	return s.deleteDNSACMEChallenge(id, domains, []model.Principal{actor})
}

func (s *Store) deleteDNSACMEChallenge(id string, domains []string, actors []model.Principal) (model.DNSACMEChallenge, error) {
	id = normalizeDNSACMEChallengeID(id)
	if id == "" {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	return s.pgDeleteDNSACMEChallenge(context.Background(), id, domains, actors, nil, time.Time{})
}

func normalizeDNSACMEChallengeForStore(challenge model.DNSACMEChallenge) (model.DNSACMEChallenge, error) {
	challenge.Zone = normalizeDNSZone(challenge.Zone)
	challenge.Name = normalizeDNSZone(challenge.Name)
	challenge.Value = strings.TrimSpace(challenge.Value)
	challenge.Owner = strings.TrimSpace(challenge.Owner)
	challenge.CreatedBy = strings.TrimSpace(challenge.CreatedBy)
	if challenge.Zone == "" && strings.HasPrefix(challenge.Name, "_acme-challenge.") {
		challenge.Zone = strings.TrimPrefix(challenge.Name, "_acme-challenge.")
	}
	if challenge.Zone == "" || challenge.Name == "" || challenge.Value == "" {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	if !strings.HasPrefix(challenge.Name, "_acme-challenge.") || !edgeDNSTargetWithinStoreZone(challenge.Name, challenge.Zone) {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	if challenge.TTL <= 0 {
		challenge.TTL = defaultDNSACMEChallengeTTL
	}
	if challenge.TTL > maxDNSACMEChallengeTTL {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	if !challenge.ExpiresAt.After(time.Now().UTC()) {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	if challenge.ID == "" {
		challenge.ID = dnsACMEChallengeID(challenge.Zone, challenge.Name, challenge.Value)
	} else {
		challenge.ID = normalizeDNSACMEChallengeID(challenge.ID)
	}
	if challenge.ID == "" {
		return model.DNSACMEChallenge{}, ErrInvalidInput
	}
	return challenge, nil
}

func normalizeDNSACMEChallengeForRead(challenge *model.DNSACMEChallenge) {
	if challenge == nil {
		return
	}
	challenge.ID = normalizeDNSACMEChallengeID(challenge.ID)
	challenge.Zone = normalizeDNSZone(challenge.Zone)
	challenge.Name = normalizeDNSZone(challenge.Name)
	challenge.Value = strings.TrimSpace(challenge.Value)
	challenge.Owner = strings.TrimSpace(challenge.Owner)
	challenge.CreatedBy = strings.TrimSpace(challenge.CreatedBy)
	if challenge.TTL <= 0 {
		challenge.TTL = defaultDNSACMEChallengeTTL
	}
}

func sortDNSACMEChallenges(challenges []model.DNSACMEChallenge) {
	sort.Slice(challenges, func(i, j int) bool {
		if challenges[i].Zone != challenges[j].Zone {
			return challenges[i].Zone < challenges[j].Zone
		}
		if challenges[i].Name != challenges[j].Name {
			return challenges[i].Name < challenges[j].Name
		}
		if !challenges[i].ExpiresAt.Equal(challenges[j].ExpiresAt) {
			return challenges[i].ExpiresAt.Before(challenges[j].ExpiresAt)
		}
		return challenges[i].ID < challenges[j].ID
	})
}

func dnsACMEChallengeID(zone, name, value string) string {
	material := normalizeDNSZone(zone) + "\x00" + normalizeDNSZone(name) + "\x00" + strings.TrimSpace(value)
	sum := sha256.Sum256([]byte(material))
	return "dnsacme_" + hex.EncodeToString(sum[:])[:20]
}

func normalizeDNSACMEChallengeID(id string) string {
	return strings.TrimSpace(strings.ToLower(id))
}

func edgeDNSTargetWithinStoreZone(target, zone string) bool {
	target = normalizeDNSZone(target)
	zone = normalizeDNSZone(zone)
	return target != "" && zone != "" && (target == zone || strings.HasSuffix(target, "."+zone))
}

func (s *Store) pgUpsertDNSACMEChallenge(parent context.Context, challenge model.DNSACMEChallenge, actors []model.Principal, effect *TLSIssuanceEffect) (model.DNSACMEChallenge, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	if challenge.CreatedAt.IsZero() {
		challenge.CreatedAt = now
	}
	challenge.UpdatedAt = now
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.DNSACMEChallenge{}, err
	}
	defer tx.Rollback()
	if err = admitTLSIssuanceEffect(ctx, tx, effect); err != nil {
		return model.DNSACMEChallenge{}, err
	}
	if effect != nil {
		var allowed int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM fugue_app_domains
WHERE hostname=$1 AND app_id=$2 AND tenant_id=$3 AND status=$4 FOR SHARE`, effect.Domain.Hostname,
			effect.Domain.AppID, effect.Domain.TenantID, model.AppDomainStatusVerified).Scan(&allowed)
		if errors.Is(err, sql.ErrNoRows) {
			return model.DNSACMEChallenge{}, tlsissuance.ErrLeaseLost
		}
		if err != nil {
			return model.DNSACMEChallenge{}, err
		}
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM fugue_dns_zones
WHERE zone_name=$1 AND tenant_id=$2 AND status='active' AND delegation_status='ready' FOR SHARE`, challenge.Zone, effect.Domain.TenantID).Scan(&allowed)
		if errors.Is(err, sql.ErrNoRows) {
			return model.DNSACMEChallenge{}, tlsissuance.ErrLeaseLost
		}
		if err != nil {
			return model.DNSACMEChallenge{}, err
		}
	}
	row := tx.QueryRowContext(ctx, `
INSERT INTO fugue_dns_acme_challenges (id, zone, name, value, ttl, owner, created_by, expires_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (id) DO UPDATE SET
	zone = EXCLUDED.zone,
	name = EXCLUDED.name,
	value = EXCLUDED.value,
	ttl = EXCLUDED.ttl,
	owner = EXCLUDED.owner,
	created_by = EXCLUDED.created_by,
	expires_at = EXCLUDED.expires_at,
	updated_at = EXCLUDED.updated_at
WHERE $11 OR fugue_dns_acme_challenges.created_by=EXCLUDED.created_by
RETURNING id, zone, name, value, ttl, owner, created_by, expires_at, created_at, updated_at
`, challenge.ID, challenge.Zone, challenge.Name, challenge.Value, challenge.TTL, challenge.Owner, challenge.CreatedBy, challenge.ExpiresAt, challenge.CreatedAt, challenge.UpdatedAt, effect == nil && (len(actors) == 0 || actors[0].IsPlatformAdmin()))
	stored, err := scanDNSACMEChallenge(row)
	if err != nil {
		return model.DNSACMEChallenge{}, mapDBErr(err)
	}
	return stored, s.commitMutation(ctx, tx, mutationEvent(actors, "dns_acme_challenge.upsert", "dns_acme_challenge", stored.ID, ""))
}

func (s *Store) pgDeleteDNSACMEChallenge(parent context.Context, id string, domains []string, actors []model.Principal, effect *TLSIssuanceEffect, publishedAt time.Time) (model.DNSACMEChallenge, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.DNSACMEChallenge{}, err
	}
	defer tx.Rollback()
	if err = admitTLSIssuanceEffect(ctx, tx, effect); err != nil {
		return model.DNSACMEChallenge{}, err
	}
	if effect != nil {
		challenge, err := scanDNSACMEChallenge(tx.QueryRowContext(ctx, `DELETE FROM fugue_dns_acme_challenges
WHERE id=$1 AND updated_at=$2 AND zone=$3 AND name=$4 AND owner=$5 AND created_by='tls-issuer'
RETURNING id, zone, name, value, ttl, owner, created_by, expires_at, created_at, updated_at`,
			id, publishedAt, effect.Domain.DNSZone, "_acme-challenge."+effect.Domain.Hostname, effect.Policy.IssuerID))
		if err != nil {
			return model.DNSACMEChallenge{}, mapDBErr(err)
		}
		return challenge, tx.Commit()
	}
	creator := ""
	if len(actors) > 0 {
		creator = actors[0].ActorType + ":" + actors[0].ActorID
	}
	challenge, err := scanDNSACMEChallenge(tx.QueryRowContext(ctx, `
DELETE FROM fugue_dns_acme_challenges
WHERE id = $1 AND ($2 OR (zone=ANY($3::text[]) AND name='_acme-challenge.'||zone AND created_by=$4))
RETURNING id, zone, name, value, ttl, owner, created_by, expires_at, created_at, updated_at
`, id, len(actors) == 0 || actors[0].IsPlatformAdmin(), domains, creator))
	if err != nil {
		return model.DNSACMEChallenge{}, mapDBErr(err)
	}
	return challenge, s.commitMutation(ctx, tx, mutationEvent(actors, "dns_acme_challenge.delete", "dns_acme_challenge", challenge.ID, ""))
}

func scanDNSACMEChallenge(scanner sqlScanner) (model.DNSACMEChallenge, error) {
	var challenge model.DNSACMEChallenge
	if err := scanner.Scan(
		&challenge.ID,
		&challenge.Zone,
		&challenge.Name,
		&challenge.Value,
		&challenge.TTL,
		&challenge.Owner,
		&challenge.CreatedBy,
		&challenge.ExpiresAt,
		&challenge.CreatedAt,
		&challenge.UpdatedAt,
	); err != nil {
		return model.DNSACMEChallenge{}, err
	}
	normalizeDNSACMEChallengeForRead(&challenge)
	return challenge, nil
}
