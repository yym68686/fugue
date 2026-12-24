package store

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
)

// Only the controller needs the short-lived launch variables. Never persist
// them as clear JSON in a job, operation, audit record or status projection.
type jobInputs struct {
	Command   []string `json:"command"`
	Variables []byte   `json:"variables,omitempty"`
}

func jobEnvelope() (cipher.AEAD, error) {
	// Use the platform's configured storage key hierarchy, with a distinct
	// key for this envelope. The development fallback cannot protect inputs.
	master, source := dataBackendSecretKey()
	if source == "development-fallback" {
		return nil, errors.New("job variable encryption is not configured")
	}
	key, err := hkdf.Key(sha256.New, master, nil, "fugue/compute-jobs/variables/v1", 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func encodeJobInputs(id string, r ComputeJobRequest) ([]byte, error) {
	in := jobInputs{Command: r.Command}
	if len(r.SecretEnv) > 0 {
		aead, err := jobEnvelope()
		if err != nil {
			return nil, err
		}
		data, err := json.Marshal(r.SecretEnv)
		if err != nil {
			return nil, err
		}
		in.Variables = aead.Seal(nil, nil, data, []byte("compute-job:"+id))
	}
	return json.Marshal(in)
}

func decodeJobInputs(id string, body []byte) (*ComputeJobRequest, error) {
	var in jobInputs
	if err := json.Unmarshal(body, &in); err != nil || len(in.Command) == 0 {
		return nil, fmt.Errorf("invalid launch data for job %s", id)
	}
	r := &ComputeJobRequest{Command: in.Command}
	if len(in.Variables) > 0 {
		aead, err := jobEnvelope()
		if err != nil {
			return nil, err
		}
		plain, err := aead.Open(nil, nil, in.Variables, []byte("compute-job:"+id))
		if err != nil || json.Unmarshal(plain, &r.SecretEnv) != nil {
			return nil, fmt.Errorf("failed to open variables for job %s", id)
		}
	}
	return r, nil
}
