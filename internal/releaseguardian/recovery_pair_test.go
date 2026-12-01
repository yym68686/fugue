package releaseguardian

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
)

func TestObserveSealedRecoveryPair(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	key := Key{Component: "api", Group: "api"}
	history, prior, priorReceipt, predecessor := guardianStableFixture(t, key, now)
	forward, current, receipt := sealedRecoverySuccessor(t, guardianCandidateFixture(t, key, predecessor, priorReceipt.TopDigest, []byte(history["forward.json"]), now))
	immutable := true
	state, _, err := declarativerelease.NewMonitorState(current, declarativerelease.MonitorState{}, true, "", now)
	if err != nil {
		t.Fatal(err)
	}
	newMap := func(name string, monitor declarativerelease.MonitorRecord, data map[string]string) *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "fugue-system",
			UID: types.UID(name + "-uid"), ResourceVersion: "10",
			Labels: map[string]string{"app.kubernetes.io/managed-by": "fugue-declarative-release", "fugue.pro/component": key.Component, "fugue.pro/config-sha": monitor.ConfigSHA}},
			Data: data}
	}
	stateJSON, _ := declarativerelease.CanonicalJSON(state)
	currentName := monitorRecordNameFromDigest(key.Component, current.RecordDigest)
	pointer := newMap("fugue-release-monitor-api", current, map[string]string{"recordName": currentName, "state.json": string(stateJSON)})
	forwardMap := newMap(currentName, current, forward)
	priorMap := newMap(monitorRecordNameFromDigest(key.Component, prior.RecordDigest), prior, history)
	forwardMap.Immutable, priorMap.Immutable = &immutable, &immutable

	changed := make(map[string][]byte, len(history))
	for k, v := range history {
		changed[k] = []byte(v)
	}
	var prepared declarativerelease.ExecutionPlan
	if err := decodeStrict(changed["execution-plan.json"], &prepared); err != nil {
		t.Fatal(err)
	}
	prepared.PreparedAt, prepared.PlanDigest = now.Add(time.Second).Format(time.RFC3339Nano), ""
	raw, _ := declarativerelease.CanonicalJSON(prepared)
	prepared.PlanDigest = digest(raw)
	changed["execution-plan.json"], _ = declarativerelease.CanonicalJSON(prepared)
	duplicateData, alternate, _ := sealedRecoverySuccessor(t, changed)
	duplicate := newMap(monitorRecordNameFromDigest(key.Component, alternate.RecordDigest), alternate, duplicateData)
	duplicate.Immutable = &immutable

	for _, tc := range []struct {
		name, want string
		edit       func(*fake.Clientset, *corev1.ConfigMap, *corev1.ConfigMap, *corev1.ConfigMap)
	}{
		{name: "exact immutable records"},
		{name: "missing predecessor", want: "no sealed record", edit: func(_ *fake.Clientset, _, _, p *corev1.ConfigMap) {
			delete(p.Labels, "fugue.pro/config-sha")
		}},
		{name: "mutable predecessor", want: "invalid sealed record", edit: func(_ *fake.Clientset, _, _, p *corev1.ConfigMap) {
			p.Immutable = nil
		}},
		{name: "tampered rollback manifest", want: "does not bind", edit: func(_ *fake.Clientset, _, f, _ *corev1.ConfigMap) {
			f.Data["lkg.json"] = f.Data["forward.json"]
		}},
		{name: "record content differs from pointer", want: "differs from its sealed record", edit: func(_ *fake.Clientset, p, _, h *corev1.ConfigMap) {
			p.Data["recordName"] = h.Name
		}},
		{name: "pointer reports rollback", want: "rolled-back", edit: func(_ *fake.Clientset, p, _, _ *corev1.ConfigMap) {
			rolled := state
			rolled.RollbackStatus = "lkg-restored"
			raw, _ := declarativerelease.CanonicalJSON(rolled)
			p.Data["state.json"] = string(raw)
		}},
		{name: "too much matching history", want: "observation bound", edit: func(c *fake.Clientset, _, _, _ *corev1.ConfigMap) {
			c.PrependReactor("list", "configmaps", func(kubetesting.Action) (bool, runtime.Object, error) {
				return true, &corev1.ConfigMapList{ListMeta: metav1.ListMeta{Continue: "too-many"}}, nil
			})
		}},
		{name: "pointer changes mid-read", want: "changed during observation", edit: func(c *fake.Clientset, p, _, _ *corev1.ConfigMap) {
			reads := 0
			c.PrependReactor("get", "configmaps", func(action kubetesting.Action) (bool, runtime.Object, error) {
				if action.(kubetesting.GetAction).GetName() == p.Name {
					reads++
					if reads == 2 {
						latest := p.DeepCopy()
						latest.ResourceVersion = "11"
						return true, latest, nil
					}
				}
				return false, nil, nil
			})
		}},
		{name: "predecessor recreated with same resource version", want: "changed during observation", edit: func(c *fake.Clientset, _, _, h *corev1.ConfigMap) {
			c.PrependReactor("get", "configmaps", func(action kubetesting.Action) (bool, runtime.Object, error) {
				if action.(kubetesting.GetAction).GetName() != h.Name {
					return false, nil, nil
				}
				latest := h.DeepCopy()
				latest.UID = "recreated-uid"
				return true, latest, nil
			})
		}},
		{name: "exact predecessor is ambiguous", want: "multiple sealed records", edit: func(c *fake.Clientset, _, _, h *corev1.ConfigMap) {
			c.PrependReactor("list", "configmaps", func(kubetesting.Action) (bool, runtime.Object, error) {
				return true, &corev1.ConfigMapList{Items: []corev1.ConfigMap{*h, *duplicate}}, nil
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, f, h := pointer.DeepCopy(), forwardMap.DeepCopy(), priorMap.DeepCopy()
			client := fake.NewSimpleClientset()
			if tc.edit != nil {
				tc.edit(client, p, f, h)
			}
			for _, object := range []*corev1.ConfigMap{p, f, h} {
				if err := client.Tracker().Add(object); err != nil {
					t.Fatal(err)
				}
			}
			pair, err := ObserveSealedRecoveryPair(context.Background(), client.CoreV1(), p.Namespace, key.Component)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || pair != (SealedRecoveryPair{}) {
					t.Fatalf("pair=%+v err=%v, want %q with no evidence", pair, err, tc.want)
				}
			} else if err != nil || pair.Pointer != recoveryRef(p) || pair.Forward.Receipt != receipt || pair.Rollback.Receipt != priorReceipt ||
				pair.Forward.Monitor != current || pair.Rollback.Monitor != prior {
				t.Fatalf("pair=%+v err=%v", pair, err)
			} else {
				checkReleaseRecoveryArchive(t, client, pair, f.Data, h.Data)
			}
			for _, action := range client.Actions() {
				if action.GetResource().Resource != "configmaps" || action.GetNamespace() != p.Namespace ||
					(action.GetVerb() != "get" && action.GetVerb() != "list") {
					t.Fatalf("unexpected recovery provider request: %v", action)
				}
				if list, ok := action.(kubetesting.ListAction); ok &&
					!strings.Contains(list.GetListRestrictions().Labels.String(), "fugue.pro/config-sha="+predecessor.ConfigSHA) {
					t.Fatalf("unscoped rollback history request: %v", list)
				}
			}
		})
	}
}

func TestSealedLegacyRollbackChecksEveryDeclaredArtifactTarget(t *testing.T) {
	key := Key{Component: "worker", Group: "global"}
	baseSHA, previousSHA, currentSHA := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	baseImage, previousImage, currentImage := digest([]byte("base")), digest([]byte("previous")), digest([]byte("current"))
	previousRelease := guardianPlanRelease(key, previousSHA, baseSHA, baseImage, nil)
	currentRelease := guardianPlanRelease(key, currentSHA, previousSHA, previousImage, nil)
	previousRelease.ArtifactTargets = []declarativerelease.ArtifactTarget{
		{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "edge-control-de", Container: "edge-control", ContainerType: "container"},
		{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "worker-companion", Container: "edge-control", ContainerType: "container"},
	}
	currentRelease.ArtifactTargets = previousRelease.ArtifactTargets
	template := func(name string) string {
		return `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"` + name + `","namespace":"fugue-system"},"spec":{"replicas":1,"strategy":{"type":"Recreate"},"template":{"metadata":{},"spec":{"containers":[{"name":"edge-control","image":"placeholder"}]}}}}`
	}
	manifest := `{"apiVersion":"release.fugue.dev/v2","kind":"ComponentResourceSet","items":[` + template("edge-control-de") + `,` + template("worker-companion") + `]}`
	previousPlan := guardianPlan(t, baseSHA, previousSHA, previousRelease)
	previousReceipt := guardianArtifact(t, previousPlan, previousImage)
	previousManifest, err := declarativerelease.RenderManifests(previousPlan, key.Component, previousReceipt, strings.NewReader(manifest), strings.NewReader(manifest))
	if err != nil {
		t.Fatal(err)
	}
	currentPlan := guardianPlan(t, previousSHA, currentSHA, currentRelease)
	currentReceipt := guardianArtifact(t, currentPlan, currentImage)
	currentManifest, err := declarativerelease.RenderManifests(currentPlan, key.Component, currentReceipt, strings.NewReader(manifest), bytes.NewReader(previousManifest.Forward))
	if err != nil {
		t.Fatal(err)
	}
	previousTarget := declarativerelease.TargetIdentity{Present: true, ImageRef: previousReceipt.ImmutableRef,
		ConfigSHA: previousSHA, ManifestSHA: previousSHA, OCIRevision: previousSHA, ManifestDigest: previousManifest.ForwardDigest}
	previous := sealedRecoveryRecord{
		version:  SealedRecoveryVersion{Record: RecoveryRecordRef{Name: "previous"}, Receipt: previousReceipt},
		prepared: declarativerelease.ExecutionPlan{Forward: previousTarget},
		workload: previousRelease.Workload, release: previousRelease, forward: previousManifest.Forward,
	}
	lkg := previousTarget
	lkg.ManifestDigest = currentManifest.LKGDigest
	current := sealedRecoveryRecord{
		version:  SealedRecoveryVersion{Record: RecoveryRecordRef{Name: "current"}, Receipt: currentReceipt},
		prepared: declarativerelease.ExecutionPlan{LKG: lkg, ReleasePlanDigest: currentPlan.PlanDigest, ArtifactDigest: currentReceipt.ReceiptDigest},
		workload: currentRelease.Workload, release: currentRelease, lkg: currentManifest.LKG,
	}
	if got := sealedRollbackBinding(current, previous); got != recoveryRollbackLegacyRender {
		t.Fatalf("sealed multi-target rollback did not match: %q", got)
	}
	changed := current
	changed.lkg = bytes.Replace(current.lkg, []byte(`"name":"worker-companion","namespace":"fugue-system"},"spec":{"replicas":1`),
		[]byte(`"name":"worker-companion","namespace":"fugue-system"},"spec":{"replicas":2`), 1)
	if bytes.Equal(current.lkg, changed.lkg) || sealedRollbackBinding(changed, previous) != "" {
		t.Fatal("a changed companion workload was accepted")
	}
	previous.release.ArtifactTargets = previous.release.ArtifactTargets[:1]
	if sealedRollbackBinding(current, previous) != "" {
		t.Fatal("a changed artifact target list was accepted")
	}
}

func TestObserveSealedLegacyRollbackPreservesVerifiedSource(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	key := Key{Component: "worker", Group: "global"}
	history, prior, priorReceipt, predecessor := guardianStableFixture(t, key, now)
	stableForward := history["forward.json"]
	currentSHA := strings.Repeat("2", 40)
	release := guardianPlanRelease(key, currentSHA, predecessor.ConfigSHA, priorReceipt.TopDigest, nil)
	plan := guardianPlan(t, predecessor.ConfigSHA, currentSHA, release)
	artifact := guardianArtifact(t, plan, "sha256:"+strings.Repeat("c", 64))
	forward, _ := guardianManifests(t, plan, artifact)

	for _, tc := range []struct {
		name, template string
		wantBinding    bool
	}{
		{name: "same predecessor with direct release annotations", template: stableForward, wantBinding: true},
		{name: "same image with altered pod configuration", template: strings.Replace(stableForward, `"containers":`, `"hostNetwork":true,"containers":`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered, err := declarativerelease.RenderManifests(plan, key.Component, artifact,
				bytes.NewReader(forward), strings.NewReader(tc.template))
			if err != nil {
				t.Fatal(err)
			}
			lkg := predecessor
			lkg.ManifestDigest = rendered.LKGDigest
			if lkg.ManifestDigest == predecessor.ManifestDigest {
				t.Fatal("fixture did not reproduce the direct rollback re-render")
			}
			target := declarativerelease.TargetIdentity{Present: true, ImageRef: artifact.ImmutableRef, ConfigSHA: currentSHA,
				ManifestSHA: currentSHA, OCIRevision: currentSHA, ManifestDigest: rendered.ForwardDigest}
			prepared := guardianPrepared(t, plan, release, artifact, target, lkg, now)
			files := map[string][]byte{"forward.json": rendered.Forward, "lkg.json": rendered.LKG}
			for name, value := range map[string]any{"release-plan.json": plan, "artifact-receipt.json": artifact, "execution-plan.json": prepared} {
				files[name], _ = declarativerelease.CanonicalJSON(value)
			}
			data, current, _ := sealedRecoverySuccessor(t, files)
			state, _, err := declarativerelease.NewMonitorState(current, declarativerelease.MonitorState{}, true, "", now)
			if err != nil {
				t.Fatal(err)
			}
			stateRaw, _ := declarativerelease.CanonicalJSON(state)
			currentName := monitorRecordNameFromDigest(key.Component, current.RecordDigest)
			priorName := monitorRecordNameFromDigest(key.Component, prior.RecordDigest)
			client := fake.NewSimpleClientset(
				retentionConfigMap("fugue-release-monitor-"+key.Component, now, recoveryMonitorLabels(current), nil,
					map[string]string{"recordName": currentName, "state.json": string(stateRaw)}, false),
				retentionConfigMap(currentName, now, recoveryMonitorLabels(current), nil, data, true),
				retentionConfigMap(priorName, now.Add(-72*time.Hour), recoveryMonitorLabels(prior), nil, history, true),
			)
			raw, report, err := CaptureReleaseRecoveryArchive(context.Background(), client.CoreV1(), release.Workload.Namespace, key.Component)
			if !tc.wantBinding {
				if err == nil || !strings.Contains(err.Error(), "no sealed record") {
					t.Fatalf("rollback with an altered PodSpec yielded an archive: %v", err)
				}
				return
			}
			if err != nil || report.Pair.Rollback.Receipt != priorReceipt {
				t.Fatalf("capture legacy rollback: %v", err)
			}
			var archive sealedRecoveryArchive
			if err := decodeStrict(raw, &archive); err != nil || archive.Schema != recoveryArchiveLegacyRenderSchema ||
				archive.Forward.Files["lkg.json"] != string(rendered.LKG) || archive.Rollback.Files["forward.json"] != stableForward {
				t.Fatalf("legacy archive did not preserve both sealed manifests: %v", err)
			}
			archive.Schema = recoveryArchiveSchema
			downgraded, _ := declarativerelease.CanonicalJSON(archive)
			if _, err := VerifyReleaseRecoveryArchive(downgraded, digest(downgraded)); err == nil {
				t.Fatal("direct rollback reconstruction was accepted under the exact-only archive schema")
			}

			for i := 0; i < 8; i++ {
				at := now.Add(-time.Duration(24-i) * time.Hour)
				data, monitor, _, _ := guardianStableFixtureWithImage(t, key, at, "sha256:"+strings.Repeat("7", 64))
				name := monitorRecordNameFromDigest(key.Component, monitor.RecordDigest)
				if err := client.Tracker().Add(retentionConfigMap(name, at, recoveryMonitorLabels(monitor), nil, data, true)); err != nil {
					t.Fatal(err)
				}
			}
			pruner, err := NewArtifactPruner(client, release.Workload.Namespace, ArtifactRetentionPolicy{
				MinimumAge: time.Hour, MinimumHistory: 8, MaximumDeletes: 10,
			})
			if err != nil {
				t.Fatal(err)
			}
			if result, err := pruner.Prune(context.Background(), now); err != nil || result.Deleted == 0 {
				t.Fatalf("prune older records: %+v, %v", result, err)
			}
			if _, err := client.CoreV1().ConfigMaps(release.Workload.Namespace).Get(context.Background(), priorName, metav1.GetOptions{}); err != nil {
				t.Fatalf("active direct release lost its verified rollback: %v", err)
			}
		})
	}
}

func checkReleaseRecoveryArchive(t *testing.T, client *fake.Clientset, pair SealedRecoveryPair, forward, rollback map[string]string) {
	t.Helper()
	raw, expected, err := CaptureReleaseRecoveryArchive(context.Background(), client.CoreV1(), pair.Namespace, pair.Component)
	if err != nil || expected.Pair != pair {
		t.Fatalf("archive capture report=%+v err=%v", expected, err)
	}
	got, err := VerifyReleaseRecoveryArchive(raw, expected.ArchiveDigest)
	if err != nil || got != expected {
		t.Fatalf("offline archive verification report=%+v err=%v", got, err)
	}
	if _, err := VerifyReleaseRecoveryArchive(raw, otherDigest); err == nil {
		t.Fatal("a mismatched external digest accepted a valid archive")
	}
	var archive sealedRecoveryArchive
	if err := decodeStrict(raw, &archive); err != nil {
		t.Fatal(err)
	}
	for name, value := range forward {
		if archive.Forward.Files[name] != value || archive.Rollback.Files[name] != rollback[name] {
			t.Fatalf("archive changed source bytes for %s", name)
		}
	}
	unrelated, unrelatedMonitor, _, _ := guardianStableFixtureWithImage(t, Key{Component: pair.Component, Group: pair.Component},
		time.Unix(90, 0).UTC(), "sha256:"+strings.Repeat("7", 64))
	for _, tc := range []struct {
		name string
		edit func(*sealedRecoveryArchive)
	}{
		{"swapped versions", func(a *sealedRecoveryArchive) { a.Forward, a.Rollback = a.Rollback, a.Forward }},
		{"truncated pointer digest", func(a *sealedRecoveryArchive) {
			a.State.RecordDigest = a.State.RecordDigest[:len("sha256:")+16] + strings.Repeat("0", 48)
		}},
		{"changed verified manifest", func(a *sealedRecoveryArchive) { a.Forward.Files["lkg.json"] = a.Forward.Files["forward.json"] }},
		{"missing original terminal result", func(a *sealedRecoveryArchive) { delete(a.Rollback.Files, "terminal-result.json") }},
		{"valid but unrelated predecessor", func(a *sealedRecoveryArchive) {
			a.Rollback.Ref.Name = monitorRecordNameFromDigest(a.Component, unrelatedMonitor.RecordDigest)
			a.Rollback.Files = unrelated
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var altered sealedRecoveryArchive
			if err := decodeStrict(raw, &altered); err != nil {
				t.Fatal(err)
			}
			tc.edit(&altered)
			alteredRaw, err := declarativerelease.CanonicalJSON(altered)
			if err != nil {
				t.Fatal(err)
			}
			// Even a correctly hashed malformed envelope is not a
			// verified pair; the forward and rollback seals must bind.
			if _, err := VerifyReleaseRecoveryArchive(alteredRaw, digest(alteredRaw)); err == nil {
				t.Fatal("invalid recovery archive accepted")
			}
		})
	}
	withSuffix := append(bytes.Clone(raw), '\n')
	if _, err := VerifyReleaseRecoveryArchive(withSuffix, digest(withSuffix)); err == nil {
		t.Fatal("noncanonical archive accepted")
	}
}

func sealedRecoverySuccessor(t *testing.T, files map[string][]byte) (map[string]string, declarativerelease.MonitorRecord, declarativerelease.ArtifactReceipt) {
	t.Helper()
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(files["release-plan.json"]))
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := declarativerelease.DecodeArtifactReceipt(bytes.NewReader(files["artifact-receipt.json"]))
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := declarativerelease.DecodeRecordedExecutionPlan(bytes.NewReader(files["execution-plan.json"]), plan, files["forward.json"], files["lkg.json"])
	if err != nil {
		t.Fatal(err)
	}
	terminal := declarativerelease.ExecutionResult{APIVersion: declarativerelease.ExecutionPlanAPIVersion, Kind: declarativerelease.ExecutionResultKind,
		Component: prepared.Component, ConfigSHA: prepared.ConfigSHA, ExecutionPlanDigest: prepared.PlanDigest, Status: "verified",
		Reason: "forward-verified", ForwardApplyCount: 1, Final: guardianObservation(prepared.Forward)}
	terminal.Final.Primary = prepared.Prewrite.Primary
	terminal.Final.FieldManagers = prepared.Prewrite.FieldManagers
	terminal.Final.Resources[0].Identity = prepared.Prewrite.Primary
	terminal.Final.Resources[0].FieldManagers = prepared.Prewrite.FieldManagers
	raw, _ := declarativerelease.CanonicalJSON(terminal)
	terminal.ReceiptDigest = digest(raw)
	record, err := declarativerelease.NewMonitorRecord(plan, artifact, prepared, terminal, files["forward.json"], files["lkg.json"])
	if err != nil {
		t.Fatal(err)
	}
	data := map[string]string{}
	for k, v := range files {
		data[k] = string(v)
	}
	raw, _ = declarativerelease.CanonicalJSON(terminal)
	data["terminal-result.json"] = string(raw)
	raw, _ = declarativerelease.CanonicalJSON(record)
	data["record.json"] = string(raw)
	return data, record, artifact
}
