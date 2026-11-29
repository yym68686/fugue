// Package backupcredential seals storage credentials for backup processes.
package backupcredential

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"fugue/internal/model"
)

const EnvKey = "FUGUE_BACKUP_CREDENTIAL_ENCRYPTION_KEY"

type Envelope struct {
	aead cipher.AEAD
}

func New(encodedKey string) (*Envelope, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encodedKey))
	if err != nil || len(key) != 32 {
		return nil, errors.New("backup credential key must contain 32 base64-encoded bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Envelope{aead: aead}, nil
}

type Binding struct {
	SecretID, TenantID, BackendID, Revision string
}

func (b Binding) associatedData() ([]byte, error) {
	if b.SecretID == "" || b.BackendID == "" || b.Revision == "" {
		return nil, errors.New("backup credential is missing a storage identity")
	}
	return json.Marshal([5]string{"fugue/backup-credential/v1", b.SecretID, b.TenantID, b.BackendID, b.Revision})
}

func (e *Envelope) Seal(binding Binding, credentials model.DataBackendCredentials) (string, error) {
	associatedData, err := binding.associatedData()
	if err != nil {
		return "", err
	}
	plain, err := json.Marshal(credentials)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, e.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := e.aead.Seal(nonce, nonce, plain, associatedData)
	return base64.StdEncoding.EncodeToString(sealed), nil
}

func (e *Envelope) Open(binding Binding, encoded string) (model.DataBackendCredentials, error) {
	associatedData, err := binding.associatedData()
	if err != nil {
		return model.DataBackendCredentials{}, err
	}
	sealed, err := base64.StdEncoding.DecodeString(encoded)
	nonceSize := e.aead.NonceSize()
	if err != nil || len(sealed) < nonceSize+e.aead.Overhead() {
		return model.DataBackendCredentials{}, errors.New("invalid backup credential envelope")
	}
	plain, err := e.aead.Open(nil, sealed[:nonceSize], sealed[nonceSize:], associatedData)
	if err != nil {
		return model.DataBackendCredentials{}, errors.New("backup credential authentication failed")
	}
	var credentials model.DataBackendCredentials
	if err := json.Unmarshal(plain, &credentials); err != nil {
		return model.DataBackendCredentials{}, errors.New("invalid backup credential payload")
	}
	return credentials, nil
}
