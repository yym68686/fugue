package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestConfiguredDataTransferBlobPageLimit(t *testing.T) {
	t.Setenv("FUGUE_DATA_BLOB_PAGE_LIMIT", "64")
	if got := configuredDataTransferBlobPageLimit(); got != 64 {
		t.Fatalf("expected env-configured page limit 64, got %d", got)
	}

	t.Setenv("FUGUE_DATA_BLOB_PAGE_LIMIT", "not-a-number")
	if got := configuredDataTransferBlobPageLimit(); got != defaultDataTransferBlobPageLimit {
		t.Fatalf("expected invalid env to fall back to %d, got %d", defaultDataTransferBlobPageLimit, got)
	}

	t.Setenv("FUGUE_DATA_BLOB_PAGE_LIMIT", "0")
	if got := configuredDataTransferBlobPageLimit(); got != defaultDataTransferBlobPageLimit {
		t.Fatalf("expected non-positive env to fall back to %d, got %d", defaultDataTransferBlobPageLimit, got)
	}
}

func TestDataAssetSelectorsMatchPathAndReportAmbiguity(t *testing.T) {
	cfg := dataConfig{Assets: normalizeConfigAssets([]model.DataAsset{
		{Name: "root-kernel", Path: "./kernel.pt", Required: true},
		{Name: "a-kernel", Path: "./a/kernel.pt", Required: true},
		{Name: "b-kernel", Path: "./b/kernel.pt", Required: true},
	})}
	selected, err := selectDataAssets(cfg, []string{"kernel.pt", "./a/kernel.pt", "b-kernel"})
	mustNoErr(t, err)
	got := []string{}
	for _, asset := range selected {
		got = append(got, asset.Name)
	}
	testkit.Requiref(t, strings.Join(got, ",") == "root-kernel,a-kernel,b-kernel", "unexpected selected assets: %v", got)

	ambiguousCfg := dataConfig{Assets: normalizeConfigAssets([]model.DataAsset{
		{Name: "a-kernel", Path: "./a/kernel.pt", Required: true},
		{Name: "b-kernel", Path: "./b/kernel.pt", Required: true},
	})}
	if _, err := selectDataAssets(ambiguousCfg, []string{"kernel.pt"}); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguous selector error, got %v", err)
	}
}

func TestDownloadDataBlobMultipartResume(t *testing.T) {
	content := []byte("abcdefghijklmnopqrstuvwxyz")
	sum := sha256.Sum256(content)
	expectedSHA := hex.EncodeToString(sum[:])
	var mu sync.Mutex
	requestedRanges := map[string]int{}
	blobServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int
		rangeHeader := r.Header.Get("Range")
		if _, err := fmt.Sscanf(rangeHeader, "bytes=%d-%d", &start, &end); err != nil {
			t.Fatalf("expected range request, got %q", rangeHeader)
		}
		testkit.Requiref(t, !(start < 0 || end >= len(content) || start > end), "invalid range request %q", rangeHeader)
		mu.Lock()
		requestedRanges[rangeHeader]++
		mu.Unlock()
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(content)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(content[start : end+1])
	}))
	defer blobServer.Close()

	root := t.TempDir()
	previous, err := os.Getwd()
	mustNoErr(t, err)
	mustNoErr(t, os.Chdir(root))
	defer os.Chdir(previous)

	partDir := filepath.Join(root, ".fugue", "tmp", expectedSHA+".download-parts")
	mustNoErr(t, os.MkdirAll(partDir, 0o700))
	mustNoErr(t, os.WriteFile(filepath.Join(partDir, "000001.part"), content[:5], 0o600))
	apiAttempts := 0
	client := &Client{
		httpClient: &http.Client{
			Transport: retryRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				apiAttempts++
				return nil, fmt.Errorf("API client should not handle ranged data object downloads")
			}),
			Timeout: time.Nanosecond,
		},
		dataObjectHTTPClient: http.DefaultClient,
	}
	targetPath := filepath.Join(root, "data", "sample.bin")
	mustNoErr(t, client.downloadDataBlobMultipart(blobServer.URL, targetPath, expectedSHA, int64(len(content)), true, true, 3, 5, nil))
	restored, err := os.ReadFile(targetPath)
	mustNoErr(t, err)
	if string(restored) != string(content) {
		t.Fatalf("unexpected restored content %q", string(restored))
	}
	testkit.Requiref(t, requestedRanges["bytes=0-4"] == 0, "expected completed first part to be skipped, got ranges %+v", requestedRanges)
	testkit.Requiref(t, len(requestedRanges) == 5, "expected five missing ranges, got %+v", requestedRanges)
	testkit.Requiref(t, apiAttempts == 0, "expected API client to be skipped, got %d attempts", apiAttempts)
}

func TestDownloadDataBlobUsesDedicatedObjectClientWithoutAPITimeout(t *testing.T) {
	content := []byte("slow-object-download")
	sum := sha256.Sum256(content)
	expectedSHA := hex.EncodeToString(sum[:])
	apiAttempts := 0
	objectAttempts := 0
	client := &Client{
		httpClient: &http.Client{
			Transport: retryRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				apiAttempts++
				return nil, fmt.Errorf("API client should not handle data object downloads")
			}),
			Timeout: time.Nanosecond,
		},
		dataObjectHTTPClient: &http.Client{
			Transport: retryRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				objectAttempts++
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Length": []string{fmt.Sprintf("%d", len(content))}},
					Body:       io.NopCloser(bytes.NewReader(content)),
				}, nil
			}),
		},
	}

	root := t.TempDir()
	previous, err := os.Getwd()
	mustNoErr(t, err)
	mustNoErr(t, os.Chdir(root))
	defer os.Chdir(previous)

	targetPath := filepath.Join(root, "data", "slow.bin")
	mustNoErr(t, client.DownloadDataBlobWithProgress("https://r2.example.com/bucket/slow.bin", targetPath, expectedSHA, int64(len(content)), true, true, 1, nil))
	restored, err := os.ReadFile(targetPath)
	mustNoErr(t, err)
	testkit.Requiref(t, string(restored) == string(content), "unexpected restored content %q", restored)
	testkit.Requiref(t, apiAttempts == 0, "expected API client to be skipped, got %d attempts", apiAttempts)
	testkit.Requiref(t, objectAttempts == 1, "expected one data object request, got %d", objectAttempts)
}

func TestDataConfigParserPathIgnoreScannerAndLargeDirectoryHint(t *testing.T) {
	root := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(root, ".fugue"), 0o755))
	rawConfig := []byte(`
version: 1
workspace: parser-test
assets:
  - name: dataset
    path: ./data
ignore:
  - "*.tmp"
  - cache
`)
	mustNoErr(t, os.WriteFile(filepath.Join(root, dataConfigPath), rawConfig, 0o644))
	cfg, err := readDataConfig(root)
	mustNoErr(t, err)
	testkit.Requiref(t, !(cfg.Workspace != "parser-test" || len(cfg.Assets) != 1 || cfg.Assets[0].Name != "dataset"), "unexpected config: %+v", cfg)
	if cleaned, err := cleanConfigPath("data/../data"); err != nil || cleaned != "./data" {
		t.Fatalf("unexpected clean path %q err=%v", cleaned, err)
	}
	if _, err := cleanConfigPath("../outside"); err == nil {
		t.Fatal("expected escaping path to fail")
	}
	testkit.Require(t, !(!shouldIgnoreDataPath("nested/file.tmp", "file.tmp", cfg.Ignore) || !shouldIgnoreDataPath("cache", "cache", cfg.Ignore)), "expected ignore rules to match")
	mustNoErr(t, os.MkdirAll(filepath.Join(root, "data"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(root, "data", "sample.txt"), []byte("sample"), 0o644))
	mustNoErr(t, os.WriteFile(filepath.Join(root, "data", "skip.tmp"), []byte("skip"), 0o644))
	estimate, err := estimateDataManifestScan(root, cfg, "")
	mustNoErr(t, err)
	testkit.Requiref(t, !(estimate.Files != 1 || estimate.Bytes != int64(len("sample"))), "unexpected scan estimate: %+v", estimate)
	manifest, paths, err := scanDataManifest(root, cfg, "")
	mustNoErr(t, err)
	testkit.Requiref(t, !(manifest.FileCount != 1 || manifest.TotalBytes != int64(len("sample")) || len(paths) != 1), "unexpected manifest: %+v paths=%+v", manifest, paths)
	mustNoErr(t, os.MkdirAll(filepath.Join(root, "large-untracked"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(root, "large-untracked", "blob.bin"), []byte("0123456789"), 0o644))
	dirs, err := findUntrackedLargeDataDirectories(root, cfg, 5)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(dirs) != 1 || dirs[0].Path != "./large-untracked"), "unexpected large dir hints: %+v", dirs)
}

func TestDataManifestHashCacheReusesUnchangedFilesAndInvalidatesChangedFiles(t *testing.T) {
	root := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(root, ".fugue"), 0o755))
	mustNoErr(t, os.MkdirAll(filepath.Join(root, "data"), 0o755))
	cfg := dataConfig{Assets: []model.DataAsset{{Name: "dataset", Path: "./data"}}}
	source := filepath.Join(root, "data", "sample.txt")
	mustNoErr(t, os.WriteFile(source, []byte("sample"), 0o644))
	fileTime := time.Unix(100, 0)
	mustNoErr(t, os.Chtimes(source, fileTime, fileTime))

	originalNow := dataHashCacheNow
	defer func() { dataHashCacheNow = originalNow }()
	firstComputedAt := time.Unix(1000, 0).UTC().Format(time.RFC3339Nano)
	secondComputedAt := time.Unix(2000, 0).UTC().Format(time.RFC3339Nano)
	dataHashCacheNow = func() time.Time { return time.Unix(1000, 0) }

	firstManifest, _, err := scanDataManifest(root, cfg, "")
	mustNoErr(t, err)
	firstDigest := manifestDigestForTest(t, firstManifest, "sample.txt")
	firstEntry := dataHashCacheEntryForTest(t, root, "./data/sample.txt")
	testkit.Requiref(t, !(firstEntry.SHA256 != firstDigest || firstEntry.ComputedAt != firstComputedAt), "unexpected first cache entry %+v digest=%s", firstEntry, firstDigest)

	dataHashCacheNow = func() time.Time { return time.Unix(2000, 0) }
	secondManifest, _, err := scanDataManifest(root, cfg, "")
	mustNoErr(t, err)
	secondDigest := manifestDigestForTest(t, secondManifest, "sample.txt")
	secondEntry := dataHashCacheEntryForTest(t, root, "./data/sample.txt")
	testkit.Requiref(t, secondDigest == firstDigest, "expected cached digest %s, got %s", firstDigest, secondDigest)
	testkit.Requiref(t, secondEntry.ComputedAt == firstComputedAt, "expected unchanged cache computed_at %q, got %+v", firstComputedAt, secondEntry)

	mustNoErr(t, os.WriteFile(source, []byte("changed"), 0o644))
	changedTime := time.Unix(200, 0)
	mustNoErr(t, os.Chtimes(source, changedTime, changedTime))
	changedManifest, _, err := scanDataManifest(root, cfg, "")
	mustNoErr(t, err)
	changedDigest := manifestDigestForTest(t, changedManifest, "sample.txt")
	changedEntry := dataHashCacheEntryForTest(t, root, "./data/sample.txt")
	testkit.Requiref(t, changedDigest != firstDigest, "expected changed digest, got %s", changedDigest)
	testkit.Requiref(t, changedEntry.ComputedAt == secondComputedAt, "expected changed cache computed_at %q, got %+v", secondComputedAt, changedEntry)

	if key := dataHashCacheIdentityKey(changedEntry.Device, changedEntry.Inode, changedEntry.Size, changedEntry.MTimeUnixNano); key != "" {
		renamed := filepath.Join(root, "data", "renamed.txt")
		mustNoErr(t, os.Rename(source, renamed))
		dataHashCacheNow = func() time.Time { return time.Unix(3000, 0) }
		renamedManifest, _, err := scanDataManifest(root, cfg, "")
		mustNoErr(t, err)
		renamedDigest := manifestDigestForTest(t, renamedManifest, "renamed.txt")
		renamedEntry := dataHashCacheEntryForTest(t, root, "./data/renamed.txt")
		testkit.Requiref(t, renamedDigest == changedDigest, "expected renamed digest %s, got %s", changedDigest, renamedDigest)
		testkit.Requiref(t, renamedEntry.ComputedAt == secondComputedAt, "expected rename to reuse cache computed_at %q, got %+v", secondComputedAt, renamedEntry)
		cache, err := loadDataHashCache(root)
		mustNoErr(t, err)
		for _, entry := range cache.Entries {
			if entry.Path == "./data/sample.txt" {
				t.Fatalf("expected deleted path to be removed from cache, got %+v", cache.Entries)
			}
		}
	}
}

func TestDataManifestHashCachePreservesUnscannedAssets(t *testing.T) {
	root := t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(root, ".fugue"), 0o755))
	cfg := dataConfig{Assets: normalizeConfigAssets([]model.DataAsset{
		{Name: "kernel-pt", Path: "./kernel.pt", Required: true},
		{Name: "other-pt", Path: "./other.pt", Required: true},
	})}
	kernelPath := filepath.Join(root, "kernel.pt")
	otherPath := filepath.Join(root, "other.pt")
	mustNoErr(t, os.WriteFile(kernelPath, []byte("kernel"), 0o644))
	mustNoErr(t, os.WriteFile(otherPath, []byte("other"), 0o644))
	fileTime := time.Unix(100, 0)
	mustNoErr(t, os.Chtimes(kernelPath, fileTime, fileTime))
	mustNoErr(t, os.Chtimes(otherPath, fileTime, fileTime))

	originalNow := dataHashCacheNow
	defer func() { dataHashCacheNow = originalNow }()
	firstComputedAt := time.Unix(1000, 0).UTC().Format(time.RFC3339Nano)
	dataHashCacheNow = func() time.Time { return time.Unix(1000, 0) }
	if _, _, err := scanDataManifest(root, cfg, ""); err != nil {
		t.Fatalf("full scan: %v", err)
	}
	otherEntry := dataHashCacheEntryForTest(t, root, "./other.pt")
	testkit.Requiref(t, otherEntry.ComputedAt == firstComputedAt, "unexpected other cache entry %+v", otherEntry)

	mustNoErr(t, os.Remove(kernelPath))
	dataHashCacheNow = func() time.Time { return time.Unix(2000, 0) }
	selectedCfg := dataConfig{Assets: []model.DataAsset{cfg.Assets[dataConfigAssetIndex(cfg, "kernel-pt")]}}
	if _, _, _, err := scanDataManifestWithConcurrencyAllowMissing(root, selectedCfg, "", nil, 1); err != nil {
		t.Fatalf("selected missing scan: %v", err)
	}
	cache, err := loadDataHashCache(root)
	mustNoErr(t, err)
	for _, entry := range cache.Entries {
		if entry.Path == "./kernel.pt" {
			t.Fatalf("expected evicted asset cache to be removed, got %+v", cache.Entries)
		}
	}
	otherEntry = dataHashCacheEntryForTest(t, root, "./other.pt")
	testkit.Requiref(t, otherEntry.ComputedAt == firstComputedAt, "expected unscanned asset cache to be preserved, got %+v", otherEntry)

	if _, _, err := scanDataManifest(root, dataConfig{Assets: []model.DataAsset{cfg.Assets[dataConfigAssetIndex(cfg, "other-pt")]}}, ""); err != nil {
		t.Fatalf("other scan: %v", err)
	}
	otherEntry = dataHashCacheEntryForTest(t, root, "./other.pt")
	testkit.Requiref(t, otherEntry.ComputedAt == firstComputedAt, "expected preserved cache to avoid rehash, got %+v", otherEntry)
}

func TestBuildPullPlanConflictsAndPolicies(t *testing.T) {
	root := t.TempDir()
	cfg := dataConfig{Assets: []model.DataAsset{{Name: "data", Path: "./data"}}}
	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{
		{AssetName: "data", RelativePath: ".", Kind: model.DataManifestEntryKindDir},
		{AssetName: "data", RelativePath: "sample.txt", Kind: model.DataManifestEntryKindFile, Size: 6, SHA256: testCLIDigest("remote")},
	}})
	mustNoErr(t, os.WriteFile(filepath.Join(root, "data"), []byte("local-file"), 0o644))
	plan, err := buildPullPlan(root, cfg, manifest, false, false, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plan.Conflicts) == 0 || !strings.Contains(plan.Conflicts[0].Reason, "directory")), "expected file-vs-dir conflict, got %+v", plan)

	root = t.TempDir()
	mustNoErr(t, os.MkdirAll(filepath.Join(root, "data"), 0o755))
	mustNoErr(t, os.WriteFile(filepath.Join(root, "data", "sample.txt"), []byte("local"), 0o644))
	mustNoErr(t, os.WriteFile(filepath.Join(root, "data", "extra.txt"), []byte("extra"), 0o644))
	plan, err = buildPullPlan(root, cfg, manifest, false, false, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plan.Conflicts) != 1 || len(plan.Warnings) != 1), "expected checksum conflict and extra warning, got %+v", plan)
	keepPlan, err := buildPullPlan(root, cfg, manifest, false, true, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(keepPlan.Conflicts) != 0 || len(keepPlan.Warnings) < 2), "expected keep-local warnings without conflicts, got %+v", keepPlan)
	overwritePlan, err := buildPullPlan(root, cfg, manifest, true, false, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(overwritePlan.Conflicts) != 0 || len(overwritePlan.Download) == 0), "expected overwrite download without conflicts, got %+v", overwritePlan)
	prunePlan, err := buildPullPlan(root, cfg, manifest, true, false, true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(prunePlan.Prune) != 1 || !strings.HasSuffix(prunePlan.Prune[0], "extra.txt")), "expected extra file prune, got %+v", prunePlan)
}

func TestManifestDiffTransferStateAndProgressRenderer(t *testing.T) {
	from := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{{AssetName: "data", RelativePath: "a.txt", Kind: model.DataManifestEntryKindFile, Size: 1, SHA256: testCLIDigest("a")}}})
	to := model.NormalizeDataManifest(model.DataManifest{Entries: []model.DataManifestEntry{
		{AssetName: "data", RelativePath: "a.txt", Kind: model.DataManifestEntryKindFile, Size: 1, SHA256: testCLIDigest("b")},
		{AssetName: "data", RelativePath: "b.txt", Kind: model.DataManifestEntryKindFile, Size: 1, SHA256: testCLIDigest("c")},
	}})
	diff := diffDataManifests(from, to)
	testkit.Requiref(t, !(len(diff["changed"]) != 1 || len(diff["added"]) != 1), "unexpected manifest diff: %+v", diff)
	root := t.TempDir()
	mustNoErr(t, saveDataTransferState(root, dataTransferState{TransferID: "transfer_1", Direction: model.DataTransferDirectionUpload}))
	if _, ok, err := loadDataTransferState(root, "transfer_1"); err != nil || !ok {
		t.Fatalf("load transfer state ok=%t err=%v", ok, err)
	}
	mustNoErr(t, os.WriteFile(dataTransferStatePath(root, "broken"), []byte("{"), 0o600))
	if _, _, err := loadDataTransferState(root, "broken"); err == nil {
		t.Fatal("expected broken transfer state to fail")
	}
	if state, ok, err := findDataTransferState(root, model.DataTransferDirectionUpload, "", "", ""); err != nil || !ok || state.TransferID != "transfer_1" {
		t.Fatalf("expected find transfer state to skip broken state, got state=%+v ok=%t err=%v", state, ok, err)
	}
	var out bytes.Buffer
	progress := newDataProgressRenderer(&out, true, "Upload", 10)
	progress.advance(5)
	progress.advance(5)
	if !strings.Contains(out.String(), "Upload") {
		t.Fatalf("expected progress output, got %q", out.String())
	}
	if !strings.Contains(out.String(), "ETA") || !strings.Contains(out.String(), "█") {
		t.Fatalf("expected progress bar with ETA, got %q", out.String())
	}
	payload := []byte("progress-hash")
	source := filepath.Join(root, "source.bin")
	mustNoErr(t, os.WriteFile(source, payload, 0o600))
	var progressed int64
	gotDigest, err := sha256LocalFileWithProgress(source, func(delta int64) {
		progressed += delta
	})
	mustNoErr(t, err)
	if progressed != int64(len(payload)) {
		t.Fatalf("expected hash progress %d, got %d", len(payload), progressed)
	}
	testkit.Requiref(t, gotDigest == testCLIDigest(string(payload)), "unexpected digest %s", gotDigest)
}

func TestUploadDataPlanBlobsUsesConcurrencyForSingleBlobUploads(t *testing.T) {
	root := t.TempDir()
	var mu sync.Mutex
	var active, maxActive, puts, checkpoints int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/upload/"):
			mu.Lock()
			active++
			if active > maxActive {
				maxActive = active
			}
			mu.Unlock()
			time.Sleep(100 * time.Millisecond)
			_, _ = io.Copy(io.Discard, r.Body)
			mu.Lock()
			active--
			puts++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/data/transfers/transfer-1/checkpoint":
			mu.Lock()
			checkpoints++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	mustNoErr(t, err)
	blobs := make([]dataBlobPlan, 0, 4)
	pathsByDigest := map[string]string{}
	for idx := 0; idx < 4; idx++ {
		digest := fmt.Sprintf("%064d", idx+1)
		filePath := filepath.Join(root, fmt.Sprintf("file-%d.bin", idx))
		mustNoErr(t, os.WriteFile(filePath, []byte(strings.Repeat("x", 1024)), 0o600))
		pathsByDigest[digest] = filePath
		blobs = append(blobs, dataBlobPlan{
			SHA256:     digest,
			Size:       1024,
			UploadMode: model.DataBlobUploadModeSingle,
			UploadURL:  server.URL + "/upload/" + digest,
		})
	}
	cli := &CLI{stdout: io.Discard, stderr: io.Discard}
	mustNoErr(t, cli.uploadDataPlanBlobs(client, "workspace-1", "transfer-1", "manifest-1", blobs, pathsByDigest, false, true, 4, 4096, 0, 4, nil))
	mu.Lock()
	defer mu.Unlock()
	testkit.Requiref(t, puts == 4, "expected 4 uploads, got %d", puts)
	testkit.Requiref(t, maxActive > 1, "expected concurrent uploads, max active=%d", maxActive)
	testkit.Requiref(t, checkpoints == 1, "expected final checkpoint, got %d", checkpoints)
}

func TestUploadDataPlanBlobsContinuesAfterTransientCheckpointFailure(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	oldSleep := dataControlPlaneRetrySleep
	dataControlPlaneRetrySleep = func(time.Duration) {}
	t.Cleanup(func() { dataControlPlaneRetrySleep = oldSleep })

	var mu sync.Mutex
	var puts, checkpoints int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/upload/blob":
			_, _ = io.Copy(io.Discard, r.Body)
			mu.Lock()
			puts++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/data/transfers/transfer-1/checkpoint":
			mu.Lock()
			checkpoints++
			mu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("write failed: write tcp 10.0.0.1:1234->10.0.0.2:5432: write: connection reset by peer"))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	mustNoErr(t, err)
	digest := strings.Repeat("a", 64)
	source := filepath.Join(root, "blob.bin")
	mustNoErr(t, os.WriteFile(source, []byte("payload"), 0o600))
	var stderr bytes.Buffer
	cli := &CLI{stdout: io.Discard, stderr: &stderr}
	err = cli.uploadDataPlanBlobs(client, "workspace-1", "transfer-1", "manifest-1", []dataBlobPlan{{
		SHA256:     digest,
		Size:       7,
		UploadMode: model.DataBlobUploadModeSingle,
		UploadURL:  server.URL + "/upload/blob",
	}}, map[string]string{digest: source}, true, true, 1, 7, 0, 1, nil)
	mustNoErr(t, err)
	mu.Lock()
	gotPuts := puts
	gotCheckpoints := checkpoints
	mu.Unlock()
	testkit.Requiref(t, gotPuts == 1, "expected upload to complete, got puts=%d", gotPuts)
	testkit.Requiref(t, gotCheckpoints == dataControlPlaneTransferMaxAttempts, "expected checkpoint retries, got %d", gotCheckpoints)
	if !strings.Contains(stderr.String(), "checkpoint sync was delayed") {
		t.Fatalf("expected checkpoint warning, got %q", stderr.String())
	}
}

func TestPutDataBlobRetriesTransientObjectFailure(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "blob.bin")
	payload := []byte(strings.Repeat("x", 4096))
	mustNoErr(t, os.WriteFile(source, payload, 0o600))
	var mu sync.Mutex
	var attempts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/upload/blob" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		attempts++
		current := attempts
		mu.Unlock()
		if current == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("try again"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	mustNoErr(t, err)
	var progressed int64
	if err := client.PutDataBlobWithProgress(server.URL+"/upload/blob", source, func(delta int64) {
		progressed += delta
	}); err != nil {
		t.Fatalf("put blob: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	testkit.Requiref(t, attempts == 2, "expected retry, got %d attempts", attempts)
	if progressed != int64(len(payload)) {
		t.Fatalf("expected progress %d, got %d", len(payload), progressed)
	}
}

func TestCheckpointDataTransferRetriesTransientReadFailure(t *testing.T) {
	var mu sync.Mutex
	var attempts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/data/transfers/transfer-1/checkpoint" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		attempts++
		current := attempts
		mu.Unlock()
		if current == 1 {
			w.Header().Set("Content-Length", "64")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"checkpointed":true}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	mustNoErr(t, err)
	mustNoErr(t, client.CheckpointDataTransfer("transfer-1", -1, -1, []dataBlobPlan{{SHA256: strings.Repeat("a", 64), Size: 1}}))
	mu.Lock()
	defer mu.Unlock()
	testkit.Requiref(t, attempts == 2, "expected retry, got %d attempts", attempts)
}

func TestRefreshDataTransferAuthorizationRetriesTransientStatus(t *testing.T) {
	var mu sync.Mutex
	var attempts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/data/transfers/transfer-1/refresh" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
		mu.Lock()
		attempts++
		current := attempts
		mu.Unlock()
		if current == 1 {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":"gateway reset"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"transfer":{"id":"transfer-1"},"blobs":[]}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	mustNoErr(t, err)
	if _, err := client.RefreshDataTransferAuthorizationPage("transfer-1", 0, 10); err != nil {
		t.Fatalf("refresh transfer authorization: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	testkit.Requiref(t, attempts == 2, "expected retry, got %d attempts", attempts)
}

func TestUploadResumeStatePreservesCompletedBlobs(t *testing.T) {
	completedDigest := strings.Repeat("a", 64)
	otherDigest := strings.Repeat("b", 64)
	newDigest := strings.Repeat("c", 64)
	loaded := dataTransferState{
		TransferID:     "transfer-1",
		Direction:      model.DataTransferDirectionUpload,
		WorkspaceID:    "workspace-1",
		Version:        "old-version",
		ManifestDigest: "old-manifest",
		Blobs: []dataBlobPlan{
			{SHA256: completedDigest, Exists: true, UploadURL: "https://old.example/upload"},
			{SHA256: otherDigest, Exists: true},
		},
	}
	refresh := dataTransferAuthorizationResponse{
		Transfer: model.DataTransfer{ID: "transfer-1", WorkspaceID: "workspace-1", Version: "new-version"},
		Blobs: []dataBlobPlan{
			{SHA256: completedDigest, UploadURL: "https://new.example/upload"},
			{SHA256: newDigest, UploadURL: "https://new.example/new"},
		},
	}

	state := uploadResumeStateFromRefresh(refresh, "new-manifest", loaded, true)

	testkit.Requiref(t, !(state.Version != "new-version" || state.ManifestDigest != "new-manifest"), "resume metadata was not refreshed: %+v", state)
	completed, ok := dataPlanBlobByDigest(state.Blobs, completedDigest)
	testkit.Requiref(t, !(!ok || !completed.Exists), "expected completed blob to remain completed, got %+v ok=%t", completed, ok)
	testkit.Requiref(t, completed.UploadURL == "", "expected stored completed blob to be sanitized, got upload url %q", completed.UploadURL)
	if _, ok := dataPlanBlobByDigest(state.Blobs, otherDigest); !ok {
		t.Fatalf("expected completed blob from another page to be preserved")
	}
	if fresh, ok := dataPlanBlobByDigest(state.Blobs, newDigest); !ok || fresh.Exists {
		t.Fatalf("expected new refreshed blob to be tracked as pending, got %+v ok=%t", fresh, ok)
	}
}

func TestDataControlPlanePlainStatusErrorsAreTransient(t *testing.T) {
	for _, err := range []error{
		fmt.Errorf("request failed: status=401 body=unauthorized"),
		fmt.Errorf("request failed: status=500 body=app lookup failed"),
	} {
		if !isTransientDataControlPlaneError(err) {
			t.Fatalf("expected %q to be transient", err.Error())
		}
	}
}

func TestUpdateDataTransferStateMergesConcurrentBlobUpdates(t *testing.T) {
	root := t.TempDir()
	transferID := "data_transfer_concurrent"
	if err := saveDataTransferState(root, dataTransferState{
		TransferID:     transferID,
		Direction:      model.DataTransferDirectionUpload,
		WorkspaceID:    "data_ws_123",
		ManifestDigest: "manifest",
	}); err != nil {
		t.Fatalf("seed transfer state: %v", err)
	}

	const blobCount = 16
	var wg sync.WaitGroup
	errCh := make(chan error, blobCount)
	for idx := 0; idx < blobCount; idx++ {
		idx := idx
		wg.Add(1)
		go func() {
			defer wg.Done()
			sha := fmt.Sprintf("%064x", idx+1)
			_, err := updateDataTransferState(root, transferID, func(state dataTransferState, ok bool) (dataTransferState, error) {
				if !ok {
					return dataTransferState{}, fmt.Errorf("seed state missing")
				}
				partNumber := int32(idx + 1)
				state = upsertDataTransferStateBlob(state, dataBlobPlan{
					SHA256:     sha,
					Size:       64,
					UploadMode: model.DataBlobUploadModeMultipart,
					Parts: []model.DataTransferPart{{
						PartNumber: partNumber,
						Size:       64,
						ETag:       fmt.Sprintf("etag-%d", partNumber),
						Completed:  true,
					}},
				})
				return state, nil
			})
			if err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		mustNoErr(t, err)
	}

	state, ok, err := loadDataTransferState(root, transferID)
	mustNoErr(t, err)
	testkit.Require(t, ok, "transfer state missing")
	if len(state.Blobs) != blobCount {
		t.Fatalf("expected %d blobs, got %d: %+v", blobCount, len(state.Blobs), state.Blobs)
	}
	for _, blob := range state.Blobs {
		testkit.Requiref(t, !(len(blob.Parts) != 1 || !blob.Parts[0].Completed || strings.TrimSpace(blob.Parts[0].ETag) == ""), "blob was not fully persisted: %+v", blob)
	}
	matches, err := filepath.Glob(filepath.Join(root, dataTransferStateDir, ".*.tmp"))
	mustNoErr(t, err)
	testkit.Requiref(t, len(matches) == 0, "temporary transfer state files were not cleaned up: %v", matches)
}

func testCLIDigest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func manifestDigestForTest(t *testing.T, manifest model.DataManifest, relativePath string) string {
	t.Helper()
	for _, entry := range manifest.Entries {
		if entry.Kind == model.DataManifestEntryKindFile && entry.RelativePath == relativePath {
			return entry.SHA256
		}
	}
	t.Fatalf("manifest entry %s not found in %+v", relativePath, manifest.Entries)
	return ""
}

func dataHashCacheEntryForTest(t *testing.T, root, cachePath string) dataHashCacheEntry {
	t.Helper()
	cache, err := loadDataHashCache(root)
	mustNoErr(t, err)
	for _, entry := range cache.Entries {
		if entry.Path == cachePath {
			return entry
		}
	}
	t.Fatalf("cache entry %s not found in %+v", cachePath, cache.Entries)
	return dataHashCacheEntry{}
}

func runDataCLIInDir(t *testing.T, dir string, args ...string) string {
	t.Helper()
	stdout, _, err := runDataCLIInDirErr(dir, args...)
	mustNoErr(t, err)
	return stdout
}

func runDataCLIInDirErr(dir string, args ...string) (string, string, error) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	previous, err := os.Getwd()
	if err != nil {
		return "", "", err
	}
	if err := os.Chdir(dir); err != nil {
		return "", "", err
	}
	defer os.Chdir(previous)
	err = runWithStreams(args, &stdout, &stderr)
	return stdout.String(), stderr.String(), err
}
