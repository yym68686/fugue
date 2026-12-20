package backuprestore

import (
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func sampleProof(data []byte) []byte {
	h := sha512.Sum512(data[:4096])
	return []byte(fmt.Sprintf(`{"Parameters":{"backup-block-size":"4096"},"Blocks":[{"Offset":0,"BlockChecksum":"%x"}]}`, h[:32]))
}
func TestLonghornRepositoryBlockSize(t *testing.T) {
	for raw, want := range map[string]int64{"": 2 << 20, "0": 2 << 20, "2Mi": 2 << 20, "2097152": 2 << 20, "4Ki": 4096, "16Mi": 16 << 20} {
		got, err := RepositoryBlockSize(map[string]string{"backup-block-size": raw})
		if err != nil || got != want {
			t.Errorf("%q = %d, %v", raw, got, err)
		}
	}
	for _, raw := range []string{"3Mi", "128Mi", "4095.5", "tiny", "-4096", "1Ki", "2M"} {
		if _, err := RepositoryBlockSize(map[string]string{"backup-block-size": raw}); err == nil {
			t.Errorf("unsupported size accepted: %q", raw)
		}
	}
}

func TestSparseBlockVerification(t *testing.T) {
	fixture := make([]byte, 8192)
	copy(fixture, []byte("protected data"))
	proof, err := ExpectedProof(sampleProof(fixture), 8192)
	if err != nil || proof.Verify(bytes.NewReader(fixture)) != nil {
		t.Fatal("valid sparse data rejected", err)
	}
	for _, changed := range [][]byte{append([]byte{0x99}, fixture[1:]...), append(fixture[:8191:8191], 1), fixture[:4096], append(fixture, 1)} {
		if proof.Verify(bytes.NewReader(changed)) == nil {
			t.Fatal("changed block, dirty hole or length accepted")
		}
	}
	if _, err := ExpectedProof(sampleProof(fixture), 8191); err == nil {
		t.Fatal("invalid device geometry")
	}
}

var absent = errors.New("not found")

type simulatedCluster struct {
	resources                                      map[string]object
	order                                          []string
	noIsolation, blockedDelete, corrupt, restoring bool
	data                                           []byte
	volumePath                                     string
	t                                              *testing.T
}

func (s *simulatedCluster) IsNotFound(err error) bool { return errors.Is(err, absent) }
func (s *simulatedCluster) GetJSON(_ context.Context, path string, out any) error {
	switch path {
	case "/api/v1/namespaces/drill":
		if s.noIsolation {
			return absent
		}
		*out.(*object) = object{"metadata": object{"uid": "ns-uid", "labels": object{"fugue.pro/isolated-restore": "true"}}}
		return nil
	case "/apis/networking.k8s.io/v1/namespaces/drill/networkpolicies?limit=2":
		*out.(*object) = object{"items": []any{object{"spec": object{"policyTypes": []any{"Ingress", "Egress"}, "podSelector": object{}}}}}
		return nil
	}
	if got, ok := s.resources[path]; ok {
		if got["kind"] == "Volume" && !s.restoring {
			got["status"] = object{"state": "detached", "restoreRequired": false}
		}
		*out.(*object) = got
		return nil
	}
	return absent
}
func (s *simulatedCluster) CreateJSON(_ context.Context, path string, body, out any) error {
	b := body.(object)
	meta := nested(b, "metadata")
	key := path + "/" + meta["name"].(string)
	if s.resources[key] != nil {
		return errors.New("duplicate create")
	}
	kind := b["kind"].(string)
	s.order = append(s.order, "create:"+kind)
	meta["uid"], meta["resourceVersion"] = "uid-"+kind, "1"
	spec := nested(b, "spec")
	switch kind {
	case "Volume":
		if spec["fromBackup"] != "s3://isolated@auto/drill?backup=b&volume=v" || spec["size"] != "8192" {
			s.t.Fatal("wrong backup or size")
		}
		data := bytes.Clone(s.data)
		if s.corrupt {
			data[6000]++
		}
		if err := os.WriteFile(s.volumePath, data, 0600); err != nil {
			return err
		}
		b["status"] = object{"state": "attached", "restoreRequired": true}
	case "PersistentVolumeClaim":
		b["status"] = object{"phase": "Bound"}
	case "Job":
		pod := nested(nested(spec, "template"), "spec")
		if pod["automountServiceAccountToken"] != false {
			s.t.Fatal("unexpected token")
		}
		args := pod["containers"].([]any)[0].(object)["args"].([]any)
		if args[0] != "--verify-recovery-blocks" {
			s.t.Fatal("unexpected payload")
		}
		proof := Proof{Size: 8192, BlockSize: 4096, Digest: args[3].(string)}
		data, err := os.ReadFile(s.volumePath)
		if err != nil {
			return err
		}
		state := "Complete"
		if proof.Verify(bytes.NewReader(data)) != nil {
			state = "Failed"
		}
		b["status"] = object{"conditions": []any{object{"type": state, "status": "True"}}}
	}
	s.resources[key] = b
	*out.(*object) = b
	return nil
}
func (s *simulatedCluster) DeleteJSON(_ context.Context, key string, body any) error {
	if s.blockedDelete {
		return errors.New("offline")
	}
	b, ok := s.resources[key]
	if !ok {
		return absent
	}
	p := nested(body.(object), "preconditions")
	if p["uid"] != nested(b, "metadata")["uid"] || p["resourceVersion"] != "1" {
		s.t.Fatal("unfenced delete")
	}
	s.order = append(s.order, "delete:"+b["kind"].(string))
	if b["kind"] == "Volume" {
		if err := os.Remove(s.volumePath); err != nil {
			return err
		}
	}
	delete(s.resources, key)
	return nil
}

func TestIsolatedRecoveryWithOriginalUnavailable(t *testing.T) {
	for _, scenario := range []string{"verified", "missing_config", "damaged_block", "network_loss", "lost_lease", "same_name", "network_policy_missing", "restore_pending"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			a, b := filepath.Join(root, "service-a"), filepath.Join(root, "service-b")
			data := make([]byte, 8192)
			copy(data, []byte("point A"))
			if err := os.WriteFile(a, data, 0600); err != nil {
				t.Fatal(err)
			}
			remote, err := os.ReadFile(a)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(a, []byte("late A"), 0600); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(b, []byte("late B"), 0600); err != nil {
				t.Fatal(err)
			}
			before, _ := os.Stat(b)
			if err = os.Remove(a); err != nil {
				t.Fatal(err)
			}
			s := &simulatedCluster{resources: map[string]object{}, t: t, volumePath: filepath.Join(root, "copy"), data: remote,
				noIsolation: scenario == "network_policy_missing", corrupt: scenario == "damaged_block", restoring: scenario == "restore_pending"}
			env := Environment{Cluster: s, Namespace: "drill", NamespaceUID: "ns-uid", LonghornNamespace: "longhorn-system", Image: "local/controller@sha256:" + strings.Repeat("a", 64)}
			c := Claim{Run: model.BackupRestoreRun{ID: "r", ExecutionVersion: 2, Mode: "clone", PlanID: "p", ArtifactID: "a", Stage: "verify_remote", Status: "running"},
				Artifact: model.BackupArtifact{ID: "a", LogicalBytes: 8192, Manifest: model.BackupManifest{Metadata: map[string]string{"longhorn_backup_url": "s3://isolated@auto/drill?backup=b&volume=v"}}},
				Plan:     model.BackupRestorePlan{ID: "p"}}
			c.Plan.PlanDigest = PlanDigest(c.Plan, c.Artifact)
			read := func(context.Context, model.BackupArtifact) ([]byte, error) {
				if scenario == "missing_config" {
					return nil, absent
				}
				return sampleProof(remote), nil
			}
			guard := func(context.Context) error {
				if scenario == "lost_lease" {
					return errors.New("lease lost")
				}
				return nil
			}
			for i := 0; i < 20 && c.Run.Stage != "finished"; i++ {
				if scenario == "same_name" && i == 2 {
					for _, obj := range s.resources {
						nested(obj, "metadata")["uid"] = "new"
					}
				}
				if scenario == "network_loss" {
					s.blockedDelete = c.Run.Stage == "cleanup" && i < 9
				}
				err := env.Step(t.Context(), &c, read, guard, time.Now().UTC())
				if scenario == "same_name" && i == 2 {
					if !errors.Is(err, ErrOwnership) || len(s.order) != 1 {
						t.Fatalf("adopted a different volume: %v", err)
					}
					return
				}
				if scenario == "restore_pending" && i == 3 {
					if len(s.order) != 1 || c.Run.Stage != "restore_volume" {
						t.Fatal("bound before restoration")
					}
					s.restoring = false
				}
				if scenario == "lost_lease" && i == 1 || scenario == "network_policy_missing" {
					if err == nil || len(s.order) != 0 {
						t.Fatal("resource created without ownership or isolation")
					}
					return
				}
				if errors.Is(err, ErrVerification) {
					c.Fail("restore_verification_failed", time.Now().UTC())
				} else if err != nil && !errors.Is(err, ErrPending) && !s.blockedDelete {
					t.Fatal(err)
				}
				if s.blockedDelete && c.Run.Status != "running" {
					t.Fatal("unknown cleanup released budget")
				}
				if c.Run.Stage == "cleanup" && c.Run.VerifiedAt != nil && len(s.resources) == 4 {
					v, err := os.ReadFile(s.volumePath)
					if err != nil || !bytes.Equal(v, data) || bytes.Contains(v, []byte("late")) {
						t.Fatal("wrong point")
					}
				}
				// Round-trip private receipts to simulate a new controller after every mutation.
				encoded, err := json.Marshal(c.Receipt)
				if err != nil {
					t.Fatal(err)
				}
				c.Receipt = Receipt{}
				if err = json.Unmarshal(encoded, &c.Receipt); err != nil {
					t.Fatal(err)
				}
			}
			failed := scenario == "damaged_block" || scenario == "missing_config"
			if failed != (c.Run.Status == "failed") || failed != (c.Run.VerifiedAt == nil) || len(s.resources) != 0 || c.Run.Stage != "finished" {
				t.Fatalf("unexpected result: %+v %v", c.Run, s.order)
			}
			if !failed && len(s.order) != 8 {
				t.Fatal(s.order)
			}
			if _, err = os.Stat(s.volumePath); !os.IsNotExist(err) {
				t.Fatal("temporary volume leaked")
			}
			current, _ := os.Stat(b)
			content, _ := os.ReadFile(b)
			if !os.SameFile(before, current) || string(content) != "late B" {
				t.Fatal("neighbor changed")
			}
		})
	}
}
