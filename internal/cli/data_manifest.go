package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"

	"gopkg.in/yaml.v3"
)

func (c *CLI) ensureRemoteDataWorkspace(client *Client, cfg dataConfig) (model.DataWorkspace, error) {
	if strings.TrimSpace(cfg.Workspace) == "" {
		return model.DataWorkspace{}, fmt.Errorf("data workspace is missing from .fugue/data.yaml")
	}
	resp, err := client.GetDataWorkspace(cfg.Workspace)
	if err == nil {
		if !dataAssetsEqual(resp.Workspace.Assets, cfg.Assets) {
			updated, patchErr := client.PatchDataWorkspace(resp.Workspace.ID, map[string]any{"assets": cfg.Assets})
			if patchErr != nil {
				return model.DataWorkspace{}, patchErr
			}
			return updated.Workspace, nil
		}
		return resp.Workspace, nil
	}
	workspace, createErr := client.CreateDataWorkspace(map[string]any{"name": cfg.Workspace, "assets": cfg.Assets})
	if createErr != nil {
		return model.DataWorkspace{}, err
	}
	return workspace, nil
}

func ensureDataConfig(root, workspaceName, projectName string, detect bool) (dataConfig, bool, error) {
	if cfg, err := readDataConfig(root); err == nil {
		return cfg, false, nil
	}
	cwd, err := os.Getwd()
	if err != nil {
		return dataConfig{}, false, err
	}
	if workspaceName == "" {
		workspaceName = filepath.Base(cwd)
	}
	cfg := dataConfig{
		Version:   1,
		Workspace: workspaceName,
		Project:   projectName,
		Ignore:    append([]string(nil), defaultDataIgnore...),
	}
	if detect {
		for _, name := range []string{"data", "datasets", "checkpoints", "ckpt", "outputs", "runs", "wandb", "logs", "cache", "features"} {
			if info, err := os.Lstat(filepath.Join(root, name)); err == nil && (info.IsDir() || info.Mode().IsRegular()) {
				cfg.Assets = append(cfg.Assets, model.NormalizeDataAsset(model.DataAsset{Name: assetNameFromPath(name), Path: "./" + name, Required: true}))
			}
		}
	}
	if err := writeDataConfig(root, cfg); err != nil {
		return dataConfig{}, false, err
	}
	return cfg, true, nil
}

func readDataConfig(root string) (dataConfig, error) {
	raw, err := os.ReadFile(filepath.Join(root, dataConfigPath))
	if err != nil {
		return dataConfig{}, err
	}
	var cfg dataConfig
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return dataConfig{}, err
	}
	if cfg.Version == 0 {
		cfg.Version = 1
	}
	cfg.Workspace = strings.TrimSpace(cfg.Workspace)
	cfg.Ignore = append([]string(nil), cfg.Ignore...)
	cfg.Assets = normalizeConfigAssets(cfg.Assets)
	if cfg.Workspace == "" {
		return dataConfig{}, fmt.Errorf("workspace is required in %s", dataConfigPath)
	}
	return cfg, nil
}

func writeDataConfig(root string, cfg dataConfig) error {
	cfg.Assets = normalizeConfigAssets(cfg.Assets)
	if cfg.Version == 0 {
		cfg.Version = 1
	}
	if len(cfg.Ignore) == 0 {
		cfg.Ignore = append([]string(nil), defaultDataIgnore...)
	}
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	target := filepath.Join(root, dataConfigPath)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	return os.WriteFile(target, raw, 0o644)
}

func cleanConfigPath(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("path is required")
	}
	if filepath.IsAbs(raw) {
		return "", fmt.Errorf("data asset paths must be relative; use pull --to for absolute restore targets")
	}
	clean := filepath.Clean(raw)
	if clean == "." || strings.HasPrefix(clean, "..") {
		return "", fmt.Errorf("data asset path %q escapes the project", raw)
	}
	if !strings.HasPrefix(clean, ".") {
		clean = "." + string(os.PathSeparator) + clean
	}
	return filepath.ToSlash(clean), nil
}

func assetNameFromPath(raw string) string {
	clean := strings.Trim(strings.TrimSpace(filepath.ToSlash(raw)), "/")
	clean = strings.TrimPrefix(clean, "./")
	name := path.Base(clean)
	if name == "." || name == "/" || name == "" {
		name = "data"
	}
	return model.Slugify(name)
}

func normalizeConfigAssets(assets []model.DataAsset) []model.DataAsset {
	out := make([]model.DataAsset, 0, len(assets))
	seen := map[string]struct{}{}
	for _, asset := range assets {
		asset = model.NormalizeDataAsset(asset)
		if asset.Name == "" || asset.Path == "" {
			continue
		}
		if _, exists := seen[asset.Name]; exists {
			continue
		}
		seen[asset.Name] = struct{}{}
		out = append(out, asset)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func sortDataConfigAssets(cfg *dataConfig) {
	cfg.Assets = normalizeConfigAssets(cfg.Assets)
}

func dataConfigAssetIndex(cfg dataConfig, name string) int {
	for idx, asset := range cfg.Assets {
		if asset.Name == name {
			return idx
		}
	}
	return -1
}

func selectDataPullAssets(cfg dataConfig, assetFlag string, args []string) ([]model.DataAsset, error) {
	assetFlag = strings.TrimSpace(assetFlag)
	if assetFlag != "" && len(args) > 0 {
		return nil, fmt.Errorf("use either --asset or positional asset selectors, not both")
	}
	if assetFlag != "" {
		return selectDataAssets(cfg, []string{assetFlag})
	}
	if len(args) == 0 {
		return nil, nil
	}
	return selectDataAssets(cfg, args)
}

func selectDataEvictAssets(cfg dataConfig, selectors []string) ([]model.DataAsset, error) {
	if len(selectors) == 0 {
		return append([]model.DataAsset(nil), cfg.Assets...), nil
	}
	return selectDataAssets(cfg, selectors)
}

func selectDataAssets(cfg dataConfig, selectors []string) ([]model.DataAsset, error) {
	selected := []model.DataAsset{}
	seen := map[string]struct{}{}
	for _, selector := range selectors {
		asset, err := resolveDataAssetSelector(cfg, selector)
		if err != nil {
			return nil, err
		}
		if asset.Name == "" {
			continue
		}
		if _, ok := seen[asset.Name]; ok {
			continue
		}
		seen[asset.Name] = struct{}{}
		selected = append(selected, asset)
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("no assets selected")
	}
	return selected, nil
}

func resolveDataAssetSelector(cfg dataConfig, raw string) (model.DataAsset, error) {
	selector := strings.TrimSpace(filepath.ToSlash(raw))
	if selector == "" {
		return model.DataAsset{}, nil
	}
	if matches := dataAssetSelectorMatches(cfg, selector, dataAssetSelectorNameMatch); len(matches) > 0 {
		return matches[0], nil
	}
	if matches := dataAssetSelectorMatches(cfg, selector, dataAssetSelectorPathMatch); len(matches) > 0 {
		if len(matches) > 1 {
			return model.DataAsset{}, ambiguousDataAssetSelectorError(selector, matches)
		}
		return matches[0], nil
	}
	if matches := dataAssetSelectorMatches(cfg, selector, dataAssetSelectorBasenameMatch); len(matches) > 0 {
		if len(matches) > 1 {
			return model.DataAsset{}, ambiguousDataAssetSelectorError(selector, matches)
		}
		return matches[0], nil
	}
	return model.DataAsset{}, fmt.Errorf("asset %q is not tracked", raw)
}

type dataAssetSelectorMatchMode int

const (
	dataAssetSelectorNameMatch dataAssetSelectorMatchMode = iota
	dataAssetSelectorPathMatch
	dataAssetSelectorBasenameMatch
)

func dataAssetSelectorMatches(cfg dataConfig, selector string, mode dataAssetSelectorMatchMode) []model.DataAsset {
	cleanPath := ""
	if cleaned, err := cleanConfigPath(selector); err == nil {
		cleanPath = cleaned
	}
	matches := []model.DataAsset{}
	for _, asset := range cfg.Assets {
		assetPath := filepath.ToSlash(asset.Path)
		switch mode {
		case dataAssetSelectorNameMatch:
			if asset.Name == selector {
				matches = append(matches, asset)
			}
		case dataAssetSelectorPathMatch:
			if assetPath == selector || (cleanPath != "" && assetPath == cleanPath) {
				matches = append(matches, asset)
			}
		case dataAssetSelectorBasenameMatch:
			if path.Base(strings.TrimPrefix(assetPath, "./")) == selector {
				matches = append(matches, asset)
			}
		}
	}
	return matches
}

func ambiguousDataAssetSelectorError(selector string, matches []model.DataAsset) error {
	labels := make([]string, 0, len(matches))
	for _, asset := range matches {
		labels = append(labels, fmt.Sprintf("%s (%s)", asset.Name, asset.Path))
	}
	sort.Strings(labels)
	return fmt.Errorf("asset selector %q is ambiguous; use an asset name or tracked path: %s", selector, strings.Join(labels, ", "))
}

func estimateDataManifestScan(root string, cfg dataConfig, onlyAsset string) (dataScanEstimate, error) {
	return estimateDataManifestScanWithMissing(root, cfg, onlyAsset, false)
}

func estimateDataManifestScanAllowMissing(root string, cfg dataConfig, onlyAsset string) (dataScanEstimate, error) {
	return estimateDataManifestScanWithMissing(root, cfg, onlyAsset, true)
}

func estimateDataManifestScanWithMissing(root string, cfg dataConfig, onlyAsset string, allowMissing bool) (dataScanEstimate, error) {
	var estimate dataScanEstimate
	for _, asset := range cfg.Assets {
		if onlyAsset != "" && asset.Name != onlyAsset {
			continue
		}
		assetPath := filepath.Join(root, filepath.FromSlash(asset.Path))
		info, err := os.Lstat(assetPath)
		if err != nil {
			if asset.Required && !allowMissing {
				return dataScanEstimate{}, err
			}
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if info.IsDir() {
			err := filepath.WalkDir(assetPath, func(current string, dirEntry os.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				rel, err := filepath.Rel(assetPath, current)
				if err != nil {
					return err
				}
				relSlash := filepath.ToSlash(rel)
				if relSlash == "." {
					return nil
				}
				if shouldIgnoreDataPath(relSlash, dirEntry.Name(), append(cfg.Ignore, asset.Ignore...)) {
					if dirEntry.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				info, err := dirEntry.Info()
				if err != nil {
					return err
				}
				if info.Mode().IsRegular() {
					estimate.Files++
					estimate.Bytes += info.Size()
				}
				return nil
			})
			if err != nil {
				return dataScanEstimate{}, err
			}
			continue
		}
		if info.Mode().IsRegular() {
			estimate.Files++
			estimate.Bytes += info.Size()
		}
	}
	return estimate, nil
}

func scanDataManifest(root string, cfg dataConfig, onlyAsset string) (model.DataManifest, map[string]string, error) {
	return scanDataManifestWithProgress(root, cfg, onlyAsset, nil)
}

func scanDataManifestWithProgress(root string, cfg dataConfig, onlyAsset string, progress dataTransferProgress) (model.DataManifest, map[string]string, error) {
	return scanDataManifestWithConcurrency(root, cfg, onlyAsset, progress, defaultDataHashWorkerCount())
}

type dataManifestHashJob struct {
	EntryIndex int
	Path       string
	Info       os.FileInfo
}

type dataManifestHashResult struct {
	EntryIndex int
	Path       string
	SHA256     string
	CacheEntry dataHashCacheEntry
	Err        error
}

func scanDataManifestWithConcurrency(root string, cfg dataConfig, onlyAsset string, progress dataTransferProgress, hashConcurrency int) (model.DataManifest, map[string]string, error) {
	manifest, pathsByDigest, _, err := scanDataManifestWithConcurrencyAndMissing(root, cfg, onlyAsset, progress, hashConcurrency, false)
	return manifest, pathsByDigest, err
}

func scanDataManifestWithConcurrencyAllowMissing(root string, cfg dataConfig, onlyAsset string, progress dataTransferProgress, hashConcurrency int) (model.DataManifest, map[string]string, []string, error) {
	return scanDataManifestWithConcurrencyAndMissing(root, cfg, onlyAsset, progress, hashConcurrency, true)
}

func scanDataManifestWithConcurrencyAndMissing(root string, cfg dataConfig, onlyAsset string, progress dataTransferProgress, hashConcurrency int, allowMissing bool) (model.DataManifest, map[string]string, []string, error) {
	entries := []model.DataManifestEntry{}
	pathsByDigest := map[string]string{}
	missingAssets := []string{}
	cache, _ := loadDataHashCache(root)
	cacheLookup := newDataHashCacheLookup(cache)
	nextCacheEntries := []dataHashCacheEntry{}
	hashJobs := []dataManifestHashJob{}
	for _, asset := range cfg.Assets {
		if onlyAsset != "" && asset.Name != onlyAsset {
			continue
		}
		assetPath := filepath.Join(root, filepath.FromSlash(asset.Path))
		info, err := os.Lstat(assetPath)
		if err != nil {
			if asset.Required && !allowMissing {
				return model.DataManifest{}, nil, nil, err
			}
			if asset.Required {
				missingAssets = append(missingAssets, asset.Name)
				continue
			}
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			target, _ := os.Readlink(assetPath)
			entries = append(entries, model.DataManifestEntry{AssetName: asset.Name, RelativePath: ".", Kind: model.DataManifestEntryKindSymlink, Mode: int64(info.Mode()), MTime: info.ModTime().UTC(), LinkTarget: target})
			continue
		}
		if info.IsDir() {
			err := filepath.WalkDir(assetPath, func(current string, dirEntry os.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				rel, err := filepath.Rel(assetPath, current)
				if err != nil {
					return err
				}
				relSlash := filepath.ToSlash(rel)
				if relSlash == "." {
					entries = append(entries, model.DataManifestEntry{AssetName: asset.Name, RelativePath: ".", Kind: model.DataManifestEntryKindDir, Mode: int64(info.Mode()), MTime: info.ModTime().UTC()})
					return nil
				}
				if shouldIgnoreDataPath(relSlash, dirEntry.Name(), append(cfg.Ignore, asset.Ignore...)) {
					if dirEntry.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				info, err := dirEntry.Info()
				if err != nil {
					return err
				}
				entry := model.DataManifestEntry{AssetName: asset.Name, RelativePath: relSlash, Mode: int64(info.Mode()), MTime: info.ModTime().UTC()}
				if info.Mode()&os.ModeSymlink != 0 {
					target, _ := os.Readlink(current)
					entry.Kind = model.DataManifestEntryKindSymlink
					entry.LinkTarget = target
				} else if info.IsDir() {
					entry.Kind = model.DataManifestEntryKindDir
				} else if info.Mode().IsRegular() {
					entry.Kind = model.DataManifestEntryKindFile
					entry.Size = info.Size()
				} else {
					return nil
				}
				entries = append(entries, entry)
				if entry.Kind == model.DataManifestEntryKindFile {
					hashJobs = append(hashJobs, dataManifestHashJob{EntryIndex: len(entries) - 1, Path: current, Info: info})
				}
				return nil
			})
			if err != nil {
				return model.DataManifest{}, nil, nil, err
			}
			continue
		}
		if info.Mode().IsRegular() {
			entry := model.DataManifestEntry{AssetName: asset.Name, RelativePath: ".", Kind: model.DataManifestEntryKindFile, Size: info.Size(), Mode: int64(info.Mode()), MTime: info.ModTime().UTC()}
			entries = append(entries, entry)
			hashJobs = append(hashJobs, dataManifestHashJob{EntryIndex: len(entries) - 1, Path: assetPath, Info: info})
		}
	}
	hashResults, err := hashDataManifestFiles(root, cacheLookup, hashJobs, progress, hashConcurrency)
	if err != nil {
		return model.DataManifest{}, nil, nil, err
	}
	for _, result := range hashResults {
		entries[result.EntryIndex].SHA256 = result.SHA256
		entries[result.EntryIndex].ObjectKey = model.DataObjectKey(result.SHA256)
		pathsByDigest[result.SHA256] = result.Path
		nextCacheEntries = append(nextCacheEntries, result.CacheEntry)
	}
	_ = saveDataHashCache(root, cfg, onlyAsset, cache, nextCacheEntries)
	manifest := model.NormalizeDataManifest(model.DataManifest{Entries: entries})
	return manifest, pathsByDigest, missingAssets, nil
}

func hashDataManifestFiles(root string, cache dataHashCacheLookup, jobs []dataManifestHashJob, progress dataTransferProgress, concurrency int) ([]dataManifestHashResult, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	workerCount := normalizeDataConcurrency(concurrency, defaultDataHashWorkerCount(), len(jobs))
	results := make([]dataManifestHashResult, len(jobs))
	if workerCount <= 1 {
		for idx, job := range jobs {
			sum, cacheEntry, err := sha256LocalFileWithCache(root, job.Path, job.Info, cache, progress)
			if err != nil {
				return nil, err
			}
			results[idx] = dataManifestHashResult{EntryIndex: job.EntryIndex, Path: job.Path, SHA256: sum, CacheEntry: cacheEntry}
		}
		return results, nil
	}
	jobCh := make(chan int)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for idx := range jobCh {
			job := jobs[idx]
			sum, cacheEntry, err := sha256LocalFileWithCache(root, job.Path, job.Info, cache, progress)
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			results[idx] = dataManifestHashResult{EntryIndex: job.EntryIndex, Path: job.Path, SHA256: sum, CacheEntry: cacheEntry}
		}
	}
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go worker()
	}
	for idx := range jobs {
		select {
		case err := <-errCh:
			close(jobCh)
			wg.Wait()
			return nil, err
		case jobCh <- idx:
		}
	}
	close(jobCh)
	wg.Wait()
	select {
	case err := <-errCh:
		return nil, err
	default:
		return results, nil
	}
}

func shouldIgnoreDataPath(rel, base string, patterns []string) bool {
	rel = filepath.ToSlash(rel)
	if base == ".fugue" || rel == ".fugue" || strings.HasPrefix(rel, ".fugue/") {
		return true
	}
	for _, pattern := range patterns {
		pattern = strings.TrimSpace(filepath.ToSlash(pattern))
		if pattern == "" {
			continue
		}
		if pattern == rel || pattern == base {
			return true
		}
		if ok, _ := path.Match(pattern, rel); ok {
			return true
		}
		if ok, _ := path.Match(pattern, base); ok {
			return true
		}
	}
	return false
}

func loadDataHashCache(root string) (dataHashCache, error) {
	cachePath := filepath.Join(root, filepath.FromSlash(dataHashCachePath))
	raw, err := os.ReadFile(cachePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return dataHashCache{Version: dataHashCacheVersion}, nil
		}
		return dataHashCache{Version: dataHashCacheVersion}, err
	}
	var cache dataHashCache
	if err := yaml.Unmarshal(raw, &cache); err != nil {
		return dataHashCache{Version: dataHashCacheVersion}, err
	}
	if cache.Version == 0 {
		cache.Version = dataHashCacheVersion
	}
	return cache, nil
}

func saveDataHashCache(root string, cfg dataConfig, onlyAsset string, previous dataHashCache, scanned []dataHashCacheEntry) error {
	cachePath := filepath.Join(root, filepath.FromSlash(dataHashCachePath))
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		return err
	}
	byPath := map[string]dataHashCacheEntry{}
	for _, entry := range previous.Entries {
		entry.Path = normalizeDataCachePath(entry.Path)
		if entry.Path == "" || dataCacheEntryInScanScope(entry.Path, cfg, onlyAsset) {
			continue
		}
		byPath[entry.Path] = entry
	}
	for _, entry := range scanned {
		entry.Path = normalizeDataCachePath(entry.Path)
		if entry.Path == "" || strings.TrimSpace(entry.SHA256) == "" {
			continue
		}
		byPath[entry.Path] = entry
	}
	entries := make([]dataHashCacheEntry, 0, len(byPath))
	for _, entry := range byPath {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	raw, err := yaml.Marshal(dataHashCache{Version: dataHashCacheVersion, Entries: entries})
	if err != nil {
		return err
	}
	return os.WriteFile(cachePath, raw, dataHashCachePerm)
}

func newDataHashCacheLookup(cache dataHashCache) dataHashCacheLookup {
	lookup := dataHashCacheLookup{
		byPath:     map[string]dataHashCacheEntry{},
		byIdentity: map[string]dataHashCacheEntry{},
	}
	for _, entry := range cache.Entries {
		entry.Path = normalizeDataCachePath(entry.Path)
		if entry.Path == "" || strings.TrimSpace(entry.SHA256) == "" {
			continue
		}
		lookup.byPath[entry.Path] = entry
		if key := dataHashCacheIdentityKey(entry.Device, entry.Inode, entry.Size, entry.MTimeUnixNano); key != "" {
			lookup.byIdentity[key] = entry
		}
	}
	return lookup
}

func sha256LocalFileWithCache(root, filePath string, info os.FileInfo, cache dataHashCacheLookup, progress dataTransferProgress) (string, dataHashCacheEntry, error) {
	cachePath, err := dataCachePathForFile(root, filePath)
	if err != nil {
		return "", dataHashCacheEntry{}, err
	}
	identity := dataFileIdentity(info)
	baseEntry := dataHashCacheEntry{
		Path:          cachePath,
		Size:          info.Size(),
		MTimeUnixNano: info.ModTime().UnixNano(),
		Device:        identity.Device,
		Inode:         identity.Inode,
	}
	if cached, ok := cache.byPath[cachePath]; ok && dataHashCacheEntryMatchesFile(cached, baseEntry, true) {
		if progress != nil {
			progress(info.Size())
		}
		cached.Path = cachePath
		return cached.SHA256, cached, nil
	}
	if key := dataHashCacheIdentityKey(identity.Device, identity.Inode, info.Size(), info.ModTime().UnixNano()); key != "" {
		if cached, ok := cache.byIdentity[key]; ok && dataHashCacheEntryMatchesFile(cached, baseEntry, false) {
			if progress != nil {
				progress(info.Size())
			}
			cached.Path = cachePath
			return cached.SHA256, cached, nil
		}
	}
	sum, err := sha256LocalFileWithProgress(filePath, progress)
	if err != nil {
		return "", dataHashCacheEntry{}, err
	}
	baseEntry.SHA256 = sum
	baseEntry.ComputedAt = dataHashCacheNow().UTC().Format(time.RFC3339Nano)
	return sum, baseEntry, nil
}

func dataHashCacheEntryMatchesFile(cached, current dataHashCacheEntry, requirePath bool) bool {
	if strings.TrimSpace(cached.SHA256) == "" {
		return false
	}
	if requirePath && normalizeDataCachePath(cached.Path) != normalizeDataCachePath(current.Path) {
		return false
	}
	return cached.Size == current.Size &&
		cached.MTimeUnixNano == current.MTimeUnixNano &&
		cached.Device == current.Device &&
		cached.Inode == current.Inode
}

func dataCachePathForFile(root, filePath string) (string, error) {
	rel, err := filepath.Rel(root, filePath)
	if err != nil {
		return "", err
	}
	return normalizeDataCachePath(rel), nil
}

func normalizeDataCachePath(value string) string {
	value = strings.TrimSpace(filepath.ToSlash(value))
	if value == "" || value == "." {
		return ""
	}
	value = path.Clean(value)
	if strings.HasPrefix(value, "../") || value == ".." {
		return ""
	}
	value = strings.TrimPrefix(value, "./")
	return "./" + value
}

func dataHashCacheIdentityKey(device, inode uint64, size, mtimeUnixNano int64) string {
	if device == 0 && inode == 0 {
		return ""
	}
	return fmt.Sprintf("%d:%d:%d:%d", device, inode, size, mtimeUnixNano)
}

func dataCacheEntryInScanScope(cachePath string, cfg dataConfig, onlyAsset string) bool {
	onlyAsset = strings.TrimSpace(onlyAsset)
	if onlyAsset != "" {
		return dataCacheEntryInAsset(cachePath, cfg, onlyAsset)
	}
	for _, asset := range cfg.Assets {
		if dataCacheEntryInAsset(cachePath, dataConfig{Assets: []model.DataAsset{asset}}, asset.Name) {
			return true
		}
	}
	return false
}

func dataCacheEntryInAsset(cachePath string, cfg dataConfig, assetName string) bool {
	cachePath = normalizeDataCachePath(cachePath)
	if cachePath == "" {
		return false
	}
	for _, asset := range cfg.Assets {
		if asset.Name != assetName {
			continue
		}
		assetPath := normalizeDataCachePath(asset.Path)
		if assetPath == "" {
			continue
		}
		return cachePath == assetPath || strings.HasPrefix(cachePath, strings.TrimSuffix(assetPath, "/")+"/")
	}
	return false
}

func dataUntrackedLargeDirThreshold() int64 {
	raw := strings.TrimSpace(os.Getenv("FUGUE_DATA_LARGE_DIR_THRESHOLD_BYTES"))
	if raw == "" {
		return defaultUntrackedLargeDirThreshold
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value <= 0 {
		return defaultUntrackedLargeDirThreshold
	}
	return value
}

func findUntrackedLargeDataDirectories(root string, cfg dataConfig, threshold int64) ([]untrackedDataDirectory, error) {
	if threshold <= 0 {
		threshold = defaultUntrackedLargeDirThreshold
	}
	tracked := map[string]struct{}{}
	for _, asset := range cfg.Assets {
		clean, err := cleanConfigPath(asset.Path)
		if err != nil {
			continue
		}
		tracked[filepath.Clean(filepath.Join(root, filepath.FromSlash(clean)))] = struct{}{}
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	type untrackedDirJob struct {
		name     string
		fullPath string
	}
	jobs := []untrackedDirJob{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		rel := filepath.ToSlash(name)
		if shouldIgnoreDataPath(rel, name, cfg.Ignore) || strings.HasPrefix(name, ".") {
			continue
		}
		fullPath := filepath.Clean(filepath.Join(root, name))
		if _, ok := tracked[fullPath]; ok {
			continue
		}
		jobs = append(jobs, untrackedDirJob{name: name, fullPath: fullPath})
	}
	var out []untrackedDataDirectory
	if len(jobs) == 0 {
		return out, nil
	}
	workerCount := normalizeDataConcurrency(defaultDataHashWorkerCount(), defaultDataHashConcurrency, len(jobs))
	if workerCount <= 1 {
		for _, job := range jobs {
			dir, err := scanUntrackedLargeDataDirectory(job.fullPath, job.name, cfg, threshold)
			if err != nil {
				return nil, err
			}
			if dir.Bytes >= threshold {
				out = append(out, dir)
			}
		}
	} else {
		jobCh := make(chan untrackedDirJob)
		errCh := make(chan error, 1)
		var mu sync.Mutex
		var wg sync.WaitGroup
		worker := func() {
			defer wg.Done()
			for job := range jobCh {
				dir, err := scanUntrackedLargeDataDirectory(job.fullPath, job.name, cfg, threshold)
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				if dir.Bytes >= threshold {
					mu.Lock()
					out = append(out, dir)
					mu.Unlock()
				}
			}
		}
		for i := 0; i < workerCount; i++ {
			wg.Add(1)
			go worker()
		}
		for _, job := range jobs {
			select {
			case err := <-errCh:
				close(jobCh)
				wg.Wait()
				return nil, err
			case jobCh <- job:
			}
		}
		close(jobCh)
		wg.Wait()
		select {
		case err := <-errCh:
			return nil, err
		default:
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bytes == out[j].Bytes {
			return out[i].Path < out[j].Path
		}
		return out[i].Bytes > out[j].Bytes
	})
	return out, nil
}

func scanUntrackedLargeDataDirectory(fullPath, name string, cfg dataConfig, threshold int64) (untrackedDataDirectory, error) {
	var bytes int64
	err := filepath.WalkDir(fullPath, func(current string, dirEntry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if dirEntry.IsDir() {
			if current != fullPath && shouldIgnoreDataPath(filepath.ToSlash(strings.TrimPrefix(current, fullPath+string(os.PathSeparator))), dirEntry.Name(), cfg.Ignore) {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := dirEntry.Info()
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			bytes += info.Size()
		}
		return nil
	})
	if err != nil {
		return untrackedDataDirectory{}, err
	}
	if bytes < threshold {
		return untrackedDataDirectory{}, nil
	}
	return untrackedDataDirectory{Path: "./" + filepath.ToSlash(name), Bytes: bytes}, nil
}

func sha256LocalFile(filePath string) (string, error) {
	return sha256LocalFileWithProgress(filePath, nil)
}

type dataProgressReader struct {
	r        io.Reader
	progress dataTransferProgress
}

func (r dataProgressReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 && r.progress != nil {
		r.progress(int64(n))
	}
	return n, err
}

func sha256LocalFileWithProgress(filePath string, progress dataTransferProgress) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hasher := sha256.New()
	reader := io.Reader(file)
	if progress != nil {
		reader = dataProgressReader{r: file, progress: progress}
	}
	if _, err := io.Copy(hasher, reader); err != nil {
		return "", err
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

func buildPullPlan(root string, cfg dataConfig, manifest model.DataManifest, overwrite, keepLocal, prune bool) (pullPlan, error) {
	return buildPullPlanWithProgress(root, cfg, manifest, overwrite, keepLocal, prune, nil)
}

func buildPullPlanWithProgress(root string, cfg dataConfig, manifest model.DataManifest, overwrite, keepLocal, prune bool, progress dataTransferProgress) (pullPlan, error) {
	return buildPullPlanWithConcurrency(root, cfg, manifest, overwrite, keepLocal, prune, progress, defaultDataHashWorkerCount())
}

type pullPlanHashJob struct {
	Index  int
	Entry  model.DataManifestEntry
	Target string
}

type pullPlanHashResult struct {
	Index  int
	Entry  model.DataManifestEntry
	Target string
	SHA256 string
	Err    error
}

func buildPullPlanWithConcurrency(root string, cfg dataConfig, manifest model.DataManifest, overwrite, keepLocal, prune bool, progress dataTransferProgress, hashConcurrency int) (pullPlan, error) {
	var plan pullPlan
	expectedByAsset := map[string]map[string]struct{}{}
	hashJobs := []pullPlanHashJob{}
	hashJobIndex := 0
	for _, entry := range manifest.Entries {
		target, err := targetPathForEntry(root, cfg, entry)
		if err != nil {
			return plan, err
		}
		if expectedByAsset[entry.AssetName] == nil {
			expectedByAsset[entry.AssetName] = map[string]struct{}{}
		}
		expectedByAsset[entry.AssetName][target] = struct{}{}
		info, err := os.Lstat(target)
		if err != nil {
			if os.IsNotExist(err) {
				plan.Download = append(plan.Download, entry)
				continue
			}
			if strings.Contains(err.Error(), "not a directory") {
				plan.Conflicts = append(plan.Conflicts, pullConflict{"type", target, "parent path is a file, remote asset requires a directory"})
				continue
			}
			return plan, err
		}
		if entry.Kind == model.DataManifestEntryKindDir {
			if !info.IsDir() {
				plan.Conflicts = append(plan.Conflicts, pullConflict{"type", target, "remote asset is a directory, local path is a file"})
			} else {
				plan.Skip = append(plan.Skip, entry)
			}
			continue
		}
		if info.IsDir() && entry.Kind == model.DataManifestEntryKindFile {
			plan.Conflicts = append(plan.Conflicts, pullConflict{"type", target, "remote asset is a file, local path is a directory"})
			continue
		}
		if entry.Kind == model.DataManifestEntryKindFile && info.Mode().IsRegular() {
			hashJobs = append(hashJobs, pullPlanHashJob{Index: hashJobIndex, Entry: entry, Target: target})
			hashJobIndex++
			continue
		}
		if entry.Kind == model.DataManifestEntryKindSymlink {
			if info.Mode()&os.ModeSymlink == 0 && !overwrite {
				plan.Conflicts = append(plan.Conflicts, pullConflict{"type", target, "remote asset is a symlink, local path is not a symlink"})
			} else if localTarget, err := os.Readlink(target); err == nil && localTarget == entry.LinkTarget {
				plan.Skip = append(plan.Skip, entry)
			} else if overwrite {
				plan.Download = append(plan.Download, entry)
			} else if keepLocal {
				plan.Warnings = append(plan.Warnings, pullConflict{"changed", target, "symlink target differs from version manifest, keeping local symlink"})
			} else {
				plan.Conflicts = append(plan.Conflicts, pullConflict{"changed", target, "symlink target differs from version manifest"})
			}
		}
	}
	hashResults, err := hashPullPlanFiles(hashJobs, progress, hashConcurrency)
	if err != nil {
		return plan, err
	}
	for _, result := range hashResults {
		if result.SHA256 == result.Entry.SHA256 {
			plan.Skip = append(plan.Skip, result.Entry)
		} else if overwrite {
			plan.Download = append(plan.Download, result.Entry)
		} else if keepLocal {
			plan.Warnings = append(plan.Warnings, pullConflict{"changed", result.Target, "checksum differs from version manifest, keeping local file"})
		} else {
			plan.Conflicts = append(plan.Conflicts, pullConflict{"changed", result.Target, "checksum differs from version manifest"})
		}
	}
	for _, asset := range cfg.Assets {
		expected := expectedByAsset[asset.Name]
		if expected == nil {
			continue
		}
		rootPath := filepath.Join(root, filepath.FromSlash(asset.Path))
		info, err := os.Lstat(rootPath)
		if err != nil || !info.IsDir() {
			continue
		}
		_ = filepath.WalkDir(rootPath, func(current string, dirEntry os.DirEntry, err error) error {
			if err != nil || dirEntry.IsDir() {
				return nil
			}
			if _, ok := expected[current]; !ok {
				if prune {
					plan.Prune = append(plan.Prune, current)
				} else {
					plan.Warnings = append(plan.Warnings, pullConflict{"extra", current, "local file is not in version manifest, preserved by default"})
				}
			}
			return nil
		})
	}
	if err := checkPullDiskSpace(root, plan.Download); err != nil {
		return plan, err
	}
	if err := checkPullWriteAccess(root, cfg, plan.Download, plan.Prune); err != nil {
		return plan, err
	}
	return plan, nil
}

func hashPullPlanFiles(jobs []pullPlanHashJob, progress dataTransferProgress, concurrency int) ([]pullPlanHashResult, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	workerCount := normalizeDataConcurrency(concurrency, defaultDataHashWorkerCount(), len(jobs))
	results := make([]pullPlanHashResult, len(jobs))
	if workerCount <= 1 {
		for idx, job := range jobs {
			sum, err := sha256LocalFileWithProgress(job.Target, progress)
			if err != nil {
				return nil, err
			}
			results[idx] = pullPlanHashResult{Index: job.Index, Entry: job.Entry, Target: job.Target, SHA256: sum}
		}
		return results, nil
	}
	jobCh := make(chan int)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for idx := range jobCh {
			job := jobs[idx]
			sum, err := sha256LocalFileWithProgress(job.Target, progress)
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			results[idx] = pullPlanHashResult{Index: job.Index, Entry: job.Entry, Target: job.Target, SHA256: sum}
		}
	}
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go worker()
	}
	for idx := range jobs {
		select {
		case err := <-errCh:
			close(jobCh)
			wg.Wait()
			return nil, err
		case jobCh <- idx:
		}
	}
	close(jobCh)
	wg.Wait()
	select {
	case err := <-errCh:
		return nil, err
	default:
		return results, nil
	}
}

func estimatePullPreflightHashBytes(root string, cfg dataConfig, manifest model.DataManifest) (int64, error) {
	var total int64
	for _, entry := range manifest.Entries {
		if entry.Kind != model.DataManifestEntryKindFile {
			continue
		}
		target, err := targetPathForEntry(root, cfg, entry)
		if err != nil {
			return 0, err
		}
		info, err := os.Lstat(target)
		if err != nil {
			if os.IsNotExist(err) || strings.Contains(err.Error(), "not a directory") {
				continue
			}
			return 0, err
		}
		if info.Mode().IsRegular() {
			total += info.Size()
		}
	}
	return total, nil
}

func targetPathForEntry(root string, cfg dataConfig, entry model.DataManifestEntry) (string, error) {
	for _, asset := range cfg.Assets {
		if asset.Name != entry.AssetName {
			continue
		}
		base := filepath.Join(root, filepath.FromSlash(asset.Path))
		if entry.RelativePath == "." || entry.RelativePath == "" {
			return base, nil
		}
		clean := filepath.Clean(filepath.FromSlash(entry.RelativePath))
		if strings.HasPrefix(clean, "..") {
			return "", fmt.Errorf("manifest path %q escapes asset %s", entry.RelativePath, asset.Name)
		}
		return filepath.Join(base, clean), nil
	}
	return "", fmt.Errorf("manifest references unknown asset %s", entry.AssetName)
}

func dataAssetLocalPath(root string, asset model.DataAsset) (string, error) {
	clean, err := cleanConfigPath(asset.Path)
	if err != nil {
		return "", err
	}
	target := filepath.Join(root, filepath.FromSlash(clean))
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil {
		return "", err
	}
	if rel == "." || filepath.IsAbs(rel) || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || rel == ".." {
		return "", fmt.Errorf("data asset path %q escapes the project", asset.Path)
	}
	return target, nil
}

func removeDataAssetPath(root string, asset model.DataAsset) error {
	target, err := dataAssetLocalPath(root, asset)
	if err != nil {
		return err
	}
	info, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
		return os.RemoveAll(target)
	}
	return os.Remove(target)
}

func checkPullDiskSpace(root string, entries []model.DataManifestEntry) error {
	var needed uint64
	for _, entry := range entries {
		if entry.Kind == model.DataManifestEntryKindFile && entry.Size > 0 {
			needed += uint64(entry.Size)
		}
	}
	if needed == 0 {
		return nil
	}
	available, ok := pullAvailableDiskBytes(root)
	if !ok {
		return nil
	}
	if available < needed {
		return fmt.Errorf("not enough disk space: need %s, available %s", formatBytes(int64(needed)), formatBytes(int64(available)))
	}
	return nil
}

func checkPullWriteAccess(root string, cfg dataConfig, entries []model.DataManifestEntry, prune []string) error {
	seen := map[string]struct{}{}
	for _, entry := range entries {
		target, err := targetPathForEntry(root, cfg, entry)
		if err != nil {
			return err
		}
		dir := target
		if entry.Kind != model.DataManifestEntryKindDir {
			dir = filepath.Dir(target)
		}
		existing, err := nearestExistingDir(dir)
		if err != nil {
			return err
		}
		if _, ok := seen[existing]; ok {
			continue
		}
		seen[existing] = struct{}{}
		if err := checkDirectoryWritable(existing); err != nil {
			return fmt.Errorf("target directory is not writable: %s", existing)
		}
	}
	for _, removePath := range prune {
		dir := filepath.Dir(removePath)
		if _, ok := seen[dir]; ok {
			continue
		}
		seen[dir] = struct{}{}
		if err := checkDirectoryWritable(dir); err != nil {
			return fmt.Errorf("directory is not writable for prune: %s", dir)
		}
	}
	return nil
}

func checkDirectoryWritable(dir string) error {
	file, err := os.CreateTemp(dir, ".fugue-write-check-*")
	if err != nil {
		return err
	}
	name := file.Name()
	closeErr := file.Close()
	removeErr := os.Remove(name)
	if closeErr != nil {
		return closeErr
	}
	return removeErr
}

func nearestExistingDir(dir string) (string, error) {
	for {
		info, err := os.Stat(dir)
		if err == nil {
			if !info.IsDir() {
				return "", fmt.Errorf("parent path is not a directory: %s", dir)
			}
			return dir, nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", err
		}
		dir = parent
	}
}

func manifestStatsByAsset(manifest model.DataManifest) map[string]struct {
	Files int
	Bytes int64
} {
	out := map[string]struct {
		Files int
		Bytes int64
	}{}
	for _, entry := range manifest.Entries {
		if entry.Kind != model.DataManifestEntryKindFile {
			continue
		}
		stats := out[entry.AssetName]
		stats.Files++
		stats.Bytes += entry.Size
		out[entry.AssetName] = stats
	}
	return out
}

func dataSnapshotFileCount(snapshot model.DataSnapshot) int {
	if snapshot.FileCount > 0 {
		return snapshot.FileCount
	}
	return snapshot.Manifest.FileCount
}

func dataSnapshotTotalBytes(snapshot model.DataSnapshot) int64 {
	if snapshot.TotalBytes > 0 {
		return snapshot.TotalBytes
	}
	return snapshot.Manifest.TotalBytes
}

func manifestHasAsset(manifest model.DataManifest, assetName string) bool {
	for _, entry := range manifest.Entries {
		if entry.AssetName == assetName {
			return true
		}
	}
	return false
}

func buildDataEvictPlan(root string, assets []model.DataAsset, localManifest, latestManifest model.DataManifest) (dataEvictPlan, error) {
	var plan dataEvictPlan
	localByAsset := manifestStatsByAsset(localManifest)
	remoteByAsset := manifestStatsByAsset(latestManifest)
	for _, asset := range assets {
		target, err := dataAssetLocalPath(root, asset)
		if err != nil {
			return plan, err
		}
		remoteStats := remoteByAsset[asset.Name]
		localStats := localByAsset[asset.Name]
		item := dataEvictPlanAsset{
			Name:  asset.Name,
			Path:  asset.Path,
			Files: remoteStats.Files,
			Bytes: remoteStats.Bytes,
		}
		if item.Files == 0 && item.Bytes == 0 {
			item.Files = localStats.Files
			item.Bytes = localStats.Bytes
		}
		if !manifestHasAsset(latestManifest, asset.Name) {
			item.Status = "blocked"
			item.Reason = "asset is not present in the latest remote version"
			plan.Blocked = append(plan.Blocked, item)
			continue
		}
		if _, err := os.Lstat(target); err != nil {
			if os.IsNotExist(err) {
				item.Status = "already evicted"
				plan.Skip = append(plan.Skip, item)
				continue
			}
			item.Status = "blocked"
			item.Reason = err.Error()
			plan.Blocked = append(plan.Blocked, item)
			continue
		}
		if !manifestHasAsset(localManifest, asset.Name) {
			item.Status = "blocked"
			item.Reason = "local path exists but no manifest entries were produced"
			plan.Blocked = append(plan.Blocked, item)
			continue
		}
		if manifestAssetDigest(localManifest, asset.Name) != manifestAssetDigest(latestManifest, asset.Name) {
			item.Status = "blocked"
			item.Reason = "local content differs from the latest remote version; run fugue data push first"
			plan.Blocked = append(plan.Blocked, item)
			continue
		}
		item.Status = "evict"
		plan.Evict = append(plan.Evict, item)
	}
	return plan, nil
}

func totalDataEvictPlanBytes(items []dataEvictPlanAsset) int64 {
	var total int64
	for _, item := range items {
		total += item.Bytes
	}
	return total
}

func manifestAssetDigest(manifest model.DataManifest, assetName string) string {
	var b strings.Builder
	for _, entry := range manifest.Entries {
		if entry.AssetName != assetName {
			continue
		}
		b.WriteString(entry.RelativePath)
		b.WriteByte(0)
		b.WriteString(entry.SHA256)
		b.WriteByte(0)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

func dataAssetsEqual(a, b []model.DataAsset) bool {
	rawA, _ := json.Marshal(normalizeConfigAssets(a))
	rawB, _ := json.Marshal(normalizeConfigAssets(b))
	return bytes.Equal(rawA, rawB)
}

func compactStrings(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

func diffDataManifests(from, to model.DataManifest) map[string][]model.DataManifestEntry {
	fromByPath := manifestEntriesByStablePath(from)
	toByPath := manifestEntriesByStablePath(to)
	diff := map[string][]model.DataManifestEntry{
		"added":   {},
		"removed": {},
		"changed": {},
	}
	for key, toEntry := range toByPath {
		fromEntry, exists := fromByPath[key]
		if !exists {
			diff["added"] = append(diff["added"], toEntry)
			continue
		}
		if fromEntry.Kind != toEntry.Kind || fromEntry.SHA256 != toEntry.SHA256 || fromEntry.LinkTarget != toEntry.LinkTarget {
			diff["changed"] = append(diff["changed"], toEntry)
		}
	}
	for key, fromEntry := range fromByPath {
		if _, exists := toByPath[key]; !exists {
			diff["removed"] = append(diff["removed"], fromEntry)
		}
	}
	return diff
}

func manifestEntriesByStablePath(manifest model.DataManifest) map[string]model.DataManifestEntry {
	out := map[string]model.DataManifestEntry{}
	for _, entry := range manifest.Entries {
		out[entry.AssetName+"/"+entry.RelativePath] = entry
	}
	return out
}
