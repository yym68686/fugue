package artifacttrust

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strings"
	"sync"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/store/contract"
)

type State struct {
	mu       sync.RWMutex
	current  bundleauth.Keyring
	revision uint64
}

type Snapshot struct {
	keyring  bundleauth.Keyring
	Revision uint64
}

func (s *State) Configure(keys bundleauth.Keyring) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current = cloneKeyring(keys)
	s.revision++
}

func (s *State) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Snapshot{keyring: s.current, Revision: s.revision}
}

func (s Snapshot) Keyring() bundleauth.Keyring {
	return cloneKeyring(s.keyring)
}

// WithCurrent holds the rotation lock through the final dependent operation.
// Callbacks use the supplied snapshot when they need signing material.
func (s *State) WithCurrent(revision uint64, expires time.Time, apply func(Snapshot) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.revision != revision || !time.Now().Before(expires) {
		return contract.ErrConflict
	}
	return apply(Snapshot{keyring: s.current, Revision: s.revision})
}

func cloneKeyring(keys bundleauth.Keyring) bundleauth.Keyring {
	revoked := make([]string, 0, len(keys.RevokedKeyIDs))
	for id := range keys.RevokedKeyIDs {
		revoked = append(revoked, id)
	}
	return bundleauth.NewKeyring(keys.PrimaryKey, keys.PrimaryKeyID, keys.PreviousKey, keys.PreviousKeyID, revoked)
}

type preparationPurpose string

const (
	TaskPreparation        preparationPurpose = "fugue.task-input-preparation.ed25519.v1"
	ConsumerPreparation    preparationPurpose = "fugue.consumer-input-preparation.ed25519.v1"
	PublicationPreparation preparationPurpose = "fugue.publication-input-preparation.ed25519.v1"
)

func (s Snapshot) SignPreparation(purpose preparationPurpose, payload []byte) (verificationKey, signature string, err error) {
	private, err := s.preparationKey(purpose)
	if err != nil {
		return "", "", err
	}
	return encodeVerificationKey(private), base64.StdEncoding.EncodeToString(ed25519.Sign(private, payload)), nil
}

func (s Snapshot) PreparationVerificationKey(purpose preparationPurpose) (string, error) {
	private, err := s.preparationKey(purpose)
	if err != nil {
		return "", err
	}
	return encodeVerificationKey(private), nil
}

func encodeVerificationKey(private ed25519.PrivateKey) string {
	return base64.StdEncoding.EncodeToString(private.Public().(ed25519.PublicKey))
}

func (s Snapshot) preparationKey(purpose preparationPurpose) (ed25519.PrivateKey, error) {
	keys := s.keyring
	if keys.PrimaryKey == "" || keys.PrimaryKeyID == "" {
		return nil, contract.ErrConflict
	}
	if _, revoked := keys.RevokedKeyIDs[strings.ToLower(keys.PrimaryKeyID)]; revoked {
		return nil, contract.ErrConflict
	}
	mac := hmac.New(sha256.New, []byte(keys.PrimaryKey))
	_, _ = mac.Write([]byte(string(purpose) + "\x00" + keys.PrimaryKeyID))
	return ed25519.NewKeyFromSeed(mac.Sum(nil)), nil
}
