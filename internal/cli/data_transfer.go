package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/model"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type dataDownloadFileJob struct {
	Entry  model.DataManifestEntry
	Target string
}

func dataBlobPlanMap(blobs []dataBlobPlan) map[string]dataBlobPlan {
	out := map[string]dataBlobPlan{}
	for _, blob := range blobs {
		digest := strings.TrimSpace(strings.ToLower(blob.SHA256))
		if digest == "" {
			continue
		}
		out[digest] = blob
	}
	return out
}

func splitDataManifestDownloadEntriesByKind(entries []model.DataManifestEntry) ([]model.DataManifestEntry, []model.DataManifestEntry) {
	nonFiles := []model.DataManifestEntry{}
	files := []model.DataManifestEntry{}
	for _, entry := range entries {
		if entry.Kind == model.DataManifestEntryKindFile {
			files = append(files, entry)
		} else {
			nonFiles = append(nonFiles, entry)
		}
	}
	return nonFiles, files
}

func filterDataManifestEntriesByBlobPage(entries []model.DataManifestEntry, blobs []dataBlobPlan) []model.DataManifestEntry {
	digests := map[string]struct{}{}
	for _, blob := range blobs {
		digest := strings.TrimSpace(strings.ToLower(blob.SHA256))
		if digest == "" {
			continue
		}
		digests[digest] = struct{}{}
	}
	if len(digests) == 0 {
		return nil
	}
	out := []model.DataManifestEntry{}
	for _, entry := range entries {
		digest := strings.TrimSpace(strings.ToLower(entry.SHA256))
		if _, ok := digests[digest]; ok {
			out = append(out, entry)
		}
	}
	return out
}

type dataDownloadCheckpointRecorder struct {
	mu                sync.Mutex
	client            *Client
	transferID        string
	bytesDone         int64
	filesDone         int
	lastCheckpointB   int64
	lastCheckpointF   int
	checkpointEnabled bool
}

func (r *dataDownloadCheckpointRecorder) add(size int64) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.bytesDone += size
	r.filesDone++
	shouldCheckpoint := r.checkpointEnabled &&
		(r.filesDone-r.lastCheckpointF >= dataCheckpointBlobThreshold || r.bytesDone-r.lastCheckpointB >= dataCheckpointByteThreshold)
	bytesDone := r.bytesDone
	filesDone := r.filesDone
	if shouldCheckpoint {
		r.lastCheckpointB = bytesDone
		r.lastCheckpointF = filesDone
	}
	r.mu.Unlock()
	if shouldCheckpoint {
		return r.client.CheckpointDataTransfer(r.transferID, bytesDone, filesDone, nil)
	}
	return nil
}

func (r *dataDownloadCheckpointRecorder) flush() (int64, int, error) {
	if r == nil {
		return 0, 0, nil
	}
	r.mu.Lock()
	bytesDone := r.bytesDone
	filesDone := r.filesDone
	shouldCheckpoint := r.checkpointEnabled && filesDone > 0 && (bytesDone != r.lastCheckpointB || filesDone != r.lastCheckpointF)
	if shouldCheckpoint {
		r.lastCheckpointB = bytesDone
		r.lastCheckpointF = filesDone
	}
	r.mu.Unlock()
	if shouldCheckpoint {
		if err := r.client.CheckpointDataTransfer(r.transferID, bytesDone, filesDone, nil); err != nil {
			return bytesDone, filesDone, err
		}
	}
	return bytesDone, filesDone, nil
}

func (c *CLI) downloadDataManifestEntriesPaged(client *Client, transferID, root string, cfg dataConfig, entries []model.DataManifestEntry, firstBlobs []dataBlobPlan, pageOffset, pageLimit int, nextOffset *int, resume, overwrite, noProgress bool, concurrency int, progress *dataProgressRenderer) (int64, int, error) {
	nonFiles, fileEntries := splitDataManifestDownloadEntriesByKind(entries)
	if len(nonFiles) > 0 {
		if _, _, err := c.downloadDataManifestEntries(client, transferID, root, cfg, nonFiles, nil, resume, overwrite, noProgress, concurrency, progress, pageOffset, pageLimit); err != nil {
			return 0, 0, err
		}
	}
	if len(fileEntries) == 0 {
		return 0, 0, nil
	}
	if pageLimit <= 0 {
		pageLimit = dataTransferBlobPageLimit
	}
	currentBlobs := firstBlobs
	currentOffset := pageOffset
	var totalBytes int64
	var totalFiles int
	for {
		pageEntries := filterDataManifestEntriesByBlobPage(fileEntries, currentBlobs)
		if len(pageEntries) > 0 {
			blobByDigest := dataBlobPlanMap(currentBlobs)
			if err := validatePullBlobs(blobByDigest, pageEntries); err != nil {
				return totalBytes, totalFiles, err
			}
			bytesDone, filesDone, err := c.downloadDataManifestEntries(client, transferID, root, cfg, pageEntries, blobByDigest, resume, overwrite, noProgress, concurrency, progress, currentOffset, pageLimit)
			totalBytes += bytesDone
			totalFiles += filesDone
			if err != nil {
				return totalBytes, totalFiles, err
			}
		}
		if nextOffset == nil {
			break
		}
		currentOffset = *nextOffset
		refresh, err := client.RefreshDataTransferAuthorizationPage(transferID, currentOffset, pageLimit)
		if err != nil {
			return totalBytes, totalFiles, err
		}
		currentBlobs = refresh.Blobs
		nextOffset = refresh.BlobsNextOffset
		if len(currentBlobs) == 0 && nextOffset != nil {
			return totalBytes, totalFiles, fmt.Errorf("transfer blob page at offset %d was empty", currentOffset)
		}
	}
	return totalBytes, totalFiles, nil
}

func (c *CLI) downloadDataManifestEntries(client *Client, transferID, root string, cfg dataConfig, entries []model.DataManifestEntry, blobByDigest map[string]dataBlobPlan, resume, overwrite, noProgress bool, concurrency int, progress *dataProgressRenderer, refreshOffset, refreshLimit int) (int64, int, error) {
	fileJobs := []dataDownloadFileJob{}
	for _, entry := range entries {
		target, err := targetPathForEntry(root, cfg, entry)
		if err != nil {
			return 0, 0, err
		}
		switch entry.Kind {
		case model.DataManifestEntryKindDir:
			if err := os.MkdirAll(target, os.FileMode(entry.Mode)); err != nil {
				return 0, 0, err
			}
		case model.DataManifestEntryKindSymlink:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return 0, 0, err
			}
			if overwrite {
				_ = os.Remove(target)
			}
			if err := os.Symlink(entry.LinkTarget, target); err != nil && !os.IsExist(err) {
				return 0, 0, err
			}
		case model.DataManifestEntryKindFile:
			fileJobs = append(fileJobs, dataDownloadFileJob{Entry: entry, Target: target})
		}
	}
	recorder := &dataDownloadCheckpointRecorder{client: client, transferID: transferID, checkpointEnabled: strings.TrimSpace(transferID) != ""}
	if len(fileJobs) == 0 {
		return recorder.flush()
	}
	totalConcurrency := normalizeDataConcurrency(concurrency, 8, 0)
	workerCount := normalizeDataConcurrency(totalConcurrency, 8, len(fileJobs))
	perFileConcurrency := totalConcurrency / workerCount
	if perFileConcurrency < 1 {
		perFileConcurrency = 1
	}
	blobMu := sync.Mutex{}
	refreshMu := sync.Mutex{}
	printMu := sync.Mutex{}
	digestLocks := map[string]*sync.Mutex{}
	digestLockMu := sync.Mutex{}
	digestLock := func(digest string) *sync.Mutex {
		digestLockMu.Lock()
		defer digestLockMu.Unlock()
		lock := digestLocks[digest]
		if lock == nil {
			lock = &sync.Mutex{}
			digestLocks[digest] = lock
		}
		return lock
	}
	jobCh := make(chan dataDownloadFileJob)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for job := range jobCh {
			entry := job.Entry
			blobMu.Lock()
			blob := blobByDigest[entry.SHA256]
			blobMu.Unlock()
			if blob.DownloadURL == "" {
				select {
				case errCh <- fmt.Errorf("download url missing for %s", entry.SHA256):
				default:
				}
				return
			}
			if noProgress && !c.wantsJSON() {
				printMu.Lock()
				fmt.Fprintf(c.stdout, "Downloading %s  %s\n", job.Target, formatBytes(entry.Size))
				printMu.Unlock()
			}
			lock := digestLock(entry.SHA256)
			lock.Lock()
			if err := retryDataAuthorization(func() error {
				return client.DownloadDataBlobWithProgress(blob.DownloadURL, job.Target, entry.SHA256, entry.Size, resume, overwrite, perFileConcurrency, progress.advance)
			}, func() error {
				refreshMu.Lock()
				defer refreshMu.Unlock()
				var refresh dataTransferAuthorizationResponse
				var err error
				if refreshLimit > 0 {
					refresh, err = client.RefreshDataTransferAuthorizationPage(transferID, refreshOffset, refreshLimit)
				} else {
					refresh, err = client.RefreshDataTransferAuthorization(transferID)
				}
				if err != nil {
					return err
				}
				blobMu.Lock()
				for _, refreshed := range refresh.Blobs {
					blobByDigest[refreshed.SHA256] = refreshed
				}
				refreshed, ok := blobByDigest[entry.SHA256]
				blobMu.Unlock()
				if !ok {
					return fmt.Errorf("refreshed transfer plan is missing blob %s", entry.SHA256)
				}
				blob = refreshed
				return nil
			}); err != nil {
				lock.Unlock()
				select {
				case errCh <- err:
				default:
				}
				return
			}
			lock.Unlock()
			if err := recorder.add(entry.Size); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
		}
	}
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go worker()
	}
	for _, job := range fileJobs {
		select {
		case err := <-errCh:
			close(jobCh)
			wg.Wait()
			return 0, 0, err
		case jobCh <- job:
		}
	}
	close(jobCh)
	wg.Wait()
	select {
	case err := <-errCh:
		return 0, 0, err
	default:
		return recorder.flush()
	}
}

func validatePullBlobs(blobs map[string]dataBlobPlan, entries []model.DataManifestEntry) error {
	for _, entry := range entries {
		if entry.Kind != model.DataManifestEntryKindFile {
			continue
		}
		blob := blobs[entry.SHA256]
		if strings.TrimSpace(blob.DownloadURL) == "" || !blob.Exists {
			return fmt.Errorf("remote blob is missing for %s (%s)", entry.AssetName+"/"+entry.RelativePath, entry.SHA256)
		}
	}
	return nil
}

func verifyPulledManifestWithConcurrency(root string, cfg dataConfig, manifest model.DataManifest, progress dataTransferProgress, hashConcurrency int) error {
	type verifyHashJob struct {
		Entry  model.DataManifestEntry
		Target string
	}
	jobs := []verifyHashJob{}
	for _, entry := range manifest.Entries {
		target, err := targetPathForEntry(root, cfg, entry)
		if err != nil {
			return err
		}
		info, err := os.Lstat(target)
		if err != nil {
			return fmt.Errorf("verify %s: %w", target, err)
		}
		switch entry.Kind {
		case model.DataManifestEntryKindDir:
			if !info.IsDir() {
				return fmt.Errorf("verify %s: expected directory", target)
			}
		case model.DataManifestEntryKindSymlink:
			if info.Mode()&os.ModeSymlink == 0 {
				return fmt.Errorf("verify %s: expected symlink", target)
			}
			got, err := os.Readlink(target)
			if err != nil {
				return err
			}
			if got != entry.LinkTarget {
				return fmt.Errorf("verify %s: expected symlink target %q, got %q", target, entry.LinkTarget, got)
			}
		case model.DataManifestEntryKindFile:
			if !info.Mode().IsRegular() {
				return fmt.Errorf("verify %s: expected file", target)
			}
			jobs = append(jobs, verifyHashJob{Entry: entry, Target: target})
		}
	}
	if len(jobs) == 0 {
		return nil
	}
	workerCount := normalizeDataConcurrency(hashConcurrency, defaultDataHashWorkerCount(), len(jobs))
	if workerCount <= 1 {
		for _, job := range jobs {
			got, err := sha256LocalFileWithProgress(job.Target, progress)
			if err != nil {
				return err
			}
			if got != job.Entry.SHA256 {
				return fmt.Errorf("verify %s: checksum mismatch", job.Target)
			}
		}
		return nil
	}
	jobCh := make(chan verifyHashJob)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for job := range jobCh {
			got, err := sha256LocalFileWithProgress(job.Target, progress)
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			if got != job.Entry.SHA256 {
				select {
				case errCh <- fmt.Errorf("verify %s: checksum mismatch", job.Target):
				default:
				}
				return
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
			return err
		case jobCh <- job:
		}
	}
	close(jobCh)
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func (c *CLI) uploadDataPlanBlobs(client *Client, workspaceID, transferID, manifestDigest string, blobs []dataBlobPlan, pathsByDigest map[string]string, resume, noProgress bool, concurrency int, totalBytes int64, pageOffset, pageLimit int, nextOffset *int) error {
	if concurrency <= 0 {
		concurrency = defaultDataTransferConcurrency
	}
	if totalBytes <= 0 {
		totalBytes = totalDataBlobBytes(blobs)
	}
	if pageLimit <= 0 {
		pageLimit = dataTransferBlobPageLimit
	}
	progress := newDataProgressRenderer(c.stdout, !noProgress && !c.wantsJSON(), "Upload", totalBytes)
	uploader, err := c.newDataUploadExecutor(client, workspaceID, transferID, manifestDigest, pathsByDigest, resume, noProgress, concurrency, pageLimit, progress)
	if err != nil {
		return err
	}
	currentBlobs := blobs
	currentOffset := pageOffset
	for {
		if err := uploader.uploadPage(currentBlobs, currentOffset); err != nil {
			return err
		}
		if nextOffset == nil {
			break
		}
		currentOffset = *nextOffset
		refresh, err := client.RefreshDataTransferAuthorizationPage(transferID, currentOffset, pageLimit)
		if err != nil {
			return err
		}
		currentBlobs = refresh.Blobs
		nextOffset = refresh.BlobsNextOffset
		if len(currentBlobs) == 0 && nextOffset != nil {
			return fmt.Errorf("transfer blob page at offset %d was empty", currentOffset)
		}
	}
	if err := uploader.flushCheckpoints(true); err != nil {
		return err
	}
	progress.finish()
	uploader.printCheckpointWarning()
	return nil
}

type dataUploadExecutor struct {
	cli             *CLI
	client          *Client
	workspaceID     string
	transferID      string
	manifestDigest  string
	pathsByDigest   map[string]string
	resume          bool
	noProgress      bool
	concurrency     int
	pageLimit       int
	progress        *dataProgressRenderer
	mu              sync.Mutex
	state           dataTransferState
	checkpointBlobs []dataBlobPlan
	checkpointBytes int64
	checkpointWarns int
	checkpointErr   error
}

func (c *CLI) newDataUploadExecutor(client *Client, workspaceID, transferID, manifestDigest string, pathsByDigest map[string]string, resume, noProgress bool, concurrency, pageLimit int, progress *dataProgressRenderer) (*dataUploadExecutor, error) {
	state := dataTransferState{TransferID: transferID, Direction: model.DataTransferDirectionUpload, WorkspaceID: workspaceID, ManifestDigest: manifestDigest}
	if resume {
		loaded, ok, err := loadDataTransferState(".", transferID)
		if err != nil {
			return nil, err
		}
		if ok {
			state = loaded
			if state.TransferID == "" {
				state.TransferID = transferID
			}
			if state.Direction == "" {
				state.Direction = model.DataTransferDirectionUpload
			}
			if state.WorkspaceID == "" {
				state.WorkspaceID = workspaceID
			}
			if state.ManifestDigest == "" {
				state.ManifestDigest = manifestDigest
			}
		}
	}
	return &dataUploadExecutor{
		cli:            c,
		client:         client,
		workspaceID:    workspaceID,
		transferID:     transferID,
		manifestDigest: manifestDigest,
		pathsByDigest:  pathsByDigest,
		resume:         resume,
		noProgress:     noProgress,
		concurrency:    concurrency,
		pageLimit:      pageLimit,
		progress:       progress,
		state:          state,
	}, nil
}

func (u *dataUploadExecutor) uploadPage(blobs []dataBlobPlan, pageOffset int) error {
	if len(blobs) == 0 {
		return nil
	}
	if u.concurrency <= 1 {
		for _, blob := range blobs {
			if err := u.uploadOne(blob, pageOffset, 1); err != nil {
				return err
			}
		}
		return nil
	}
	var uploadBlobs []dataBlobPlan
	for _, blob := range blobs {
		blob = u.mergeBlob(blob)
		if blob.Exists {
			u.progress.advance(blob.Size)
			continue
		}
		uploadBlobs = append(uploadBlobs, blob)
	}
	if len(uploadBlobs) == 0 {
		return nil
	}
	workerCount := u.concurrency
	if workerCount > len(uploadBlobs) {
		workerCount = len(uploadBlobs)
	}
	perBlobConcurrency := u.concurrency / workerCount
	if perBlobConcurrency < 1 {
		perBlobConcurrency = 1
	}
	jobs := make(chan dataBlobPlan)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for blob := range jobs {
			if err := u.uploadOne(blob, pageOffset, perBlobConcurrency); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
		}
	}
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go worker()
	}
	for _, blob := range uploadBlobs {
		select {
		case err := <-errCh:
			close(jobs)
			wg.Wait()
			return err
		case jobs <- blob:
		}
	}
	close(jobs)
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func (u *dataUploadExecutor) uploadOne(blob dataBlobPlan, pageOffset, blobConcurrency int) error {
	blob = u.mergeBlob(blob)
	if blob.Exists {
		u.progress.advance(blob.Size)
		return nil
	}
	if blob.UploadMode != model.DataBlobUploadModeMultipart && strings.TrimSpace(blob.UploadURL) == "" {
		return fmt.Errorf("upload url missing for blob %s (mode=%q object_key=%q parts=%d exists=%t)", blob.SHA256, blob.UploadMode, blob.ObjectKey, len(blob.Parts), blob.Exists)
	}
	sourcePath := u.pathsByDigest[blob.SHA256]
	if sourcePath == "" {
		return fmt.Errorf("missing local source for blob %s", blob.SHA256)
	}
	u.printUploadLine(blob)
	if blob.UploadMode == model.DataBlobUploadModeMultipart {
		return u.uploadMultipart(blob, sourcePath, pageOffset, blobConcurrency)
	}
	if strings.TrimSpace(blob.UploadURL) == "" {
		return nil
	}
	err := retryDataAuthorization(func() error {
		return u.client.PutDataBlobWithProgress(blob.UploadURL, sourcePath, u.progress.advance)
	}, func() error {
		refresh, err := u.client.RefreshDataTransferAuthorizationPage(u.transferID, pageOffset, u.pageLimit)
		if err != nil {
			return err
		}
		refreshed, ok := dataPlanBlobByDigest(refresh.Blobs, blob.SHA256)
		if !ok {
			return fmt.Errorf("refreshed transfer plan is missing blob %s", blob.SHA256)
		}
		blob = u.mergeBlob(refreshed)
		return nil
	})
	if err != nil {
		return err
	}
	return u.recordCompletedBlob(markDataBlobUploaded(blob, nil))
}

func (u *dataUploadExecutor) uploadMultipart(blob dataBlobPlan, sourcePath string, pageOffset, blobConcurrency int) error {
	var completed []model.DataTransferPart
	err := retryDataAuthorization(func() error {
		var uploadErr error
		completed, uploadErr = u.cli.uploadMultipartDataBlob(u.client, sourcePath, u.transferID, blob, u.resume, blobConcurrency, u.progress.advance)
		return uploadErr
	}, func() error {
		refresh, err := u.client.RefreshDataTransferAuthorizationPage(u.transferID, pageOffset, u.pageLimit)
		if err != nil {
			return err
		}
		refreshed, ok := dataPlanBlobByDigest(refresh.Blobs, blob.SHA256)
		if !ok {
			return fmt.Errorf("refreshed transfer plan is missing blob %s", blob.SHA256)
		}
		blob = u.mergeBlob(refreshed)
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := u.client.CompleteDataMultipartUpload(u.transferID, blob.SHA256, blob.UploadID, completed); err != nil {
		return err
	}
	return u.recordCompletedBlob(markDataBlobUploaded(blob, completed))
}

func (u *dataUploadExecutor) mergeBlob(blob dataBlobPlan) dataBlobPlan {
	u.mu.Lock()
	defer u.mu.Unlock()
	return mergeDataBlobWithState(blob, u.state)
}

func (u *dataUploadExecutor) printUploadLine(blob dataBlobPlan) {
	if !u.noProgress || u.cli.wantsJSON() {
		return
	}
	mode := blob.UploadMode
	if mode == "" {
		mode = model.DataBlobUploadModeSingle
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	fmt.Fprintf(u.cli.stdout, "Uploading %s  %s  %s\n", shortDataDigest(blob.SHA256), formatBytes(blob.Size), mode)
}

func (u *dataUploadExecutor) recordCompletedBlob(blob dataBlobPlan) error {
	u.mu.Lock()
	u.state = upsertDataTransferStateBlob(u.state, blob)
	u.checkpointBlobs = append(u.checkpointBlobs, blob)
	if blob.Size > 0 {
		u.checkpointBytes += blob.Size
	}
	u.mu.Unlock()
	return u.flushCheckpoints(false)
}

func (u *dataUploadExecutor) flushCheckpoints(force bool) error {
	u.mu.Lock()
	if len(u.checkpointBlobs) == 0 {
		u.mu.Unlock()
		return nil
	}
	if !force && len(u.checkpointBlobs) < dataCheckpointBlobThreshold && u.checkpointBytes < dataCheckpointByteThreshold {
		u.mu.Unlock()
		return nil
	}
	batch := append([]dataBlobPlan(nil), u.checkpointBlobs...)
	state := cloneDataTransferState(u.state)
	u.checkpointBlobs = u.checkpointBlobs[:0]
	u.checkpointBytes = 0
	u.mu.Unlock()
	if u.resume {
		if err := saveDataTransferState(".", state); err != nil {
			return err
		}
	}
	if err := u.client.CheckpointDataTransfer(u.transferID, -1, -1, batch); err != nil {
		if isTransientDataControlPlaneError(err) {
			u.noteCheckpointWarning(err)
			return nil
		}
		return err
	}
	return nil
}

func (u *dataUploadExecutor) noteCheckpointWarning(err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.checkpointWarns++
	u.checkpointErr = err
}

func (u *dataUploadExecutor) printCheckpointWarning() {
	u.mu.Lock()
	count := u.checkpointWarns
	err := u.checkpointErr
	u.mu.Unlock()
	if count == 0 || err == nil || u.cli == nil || u.cli.wantsJSON() {
		return
	}
	u.cli.progressf("warning=data transfer checkpoint sync was delayed for %d batch(es); upload continued and the final snapshot remains authoritative: %v", count, err)
}

func (c *CLI) uploadMultipartDataBlob(client *Client, sourcePath, transferID string, blob dataBlobPlan, resume bool, concurrency int, progress dataTransferProgress) ([]model.DataTransferPart, error) {
	if blob.UploadID == "" {
		return nil, fmt.Errorf("multipart upload id is missing for %s", blob.SHA256)
	}
	if len(blob.Parts) == 0 {
		return nil, fmt.Errorf("multipart upload plan has no parts for %s", blob.SHA256)
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > len(blob.Parts) {
		concurrency = len(blob.Parts)
	}
	parts := append([]model.DataTransferPart(nil), blob.Parts...)
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartNumber < parts[j].PartNumber })
	if resume {
		if remoteParts, err := doOpenAPIQueryField[[]model.DataTransferPart](client, opListDataMultipartParts, queryValues("sha256", blob.SHA256), nil, "parts", transferID); err == nil {
			remoteByNumber := map[int32]model.DataTransferPart{}
			for _, part := range remoteParts {
				remoteByNumber[part.PartNumber] = part
			}
			for idx := range parts {
				if remote, ok := remoteByNumber[parts[idx].PartNumber]; ok && remote.ETag != "" {
					parts[idx].Completed = true
					parts[idx].ETag = remote.ETag
				}
			}
		}
	}
	for _, part := range parts {
		if part.Completed && strings.TrimSpace(part.ETag) != "" && progress != nil {
			progress(part.Size)
		}
	}
	jobs := make(chan int)
	errCh := make(chan error, 1)
	var mu sync.Mutex
	var wg sync.WaitGroup
	stateSave := func() error {
		if !resume {
			return nil
		}
		current := blob
		current.Parts = append([]model.DataTransferPart(nil), parts...)
		if _, err := updateDataTransferState(".", transferID, func(loaded dataTransferState, ok bool) (dataTransferState, error) {
			if !ok {
				loaded = dataTransferState{TransferID: transferID, Direction: model.DataTransferDirectionUpload}
			}
			loaded = upsertDataTransferStateBlob(loaded, current)
			return loaded, nil
		}); err != nil {
			return err
		}
		return client.CheckpointDataTransfer(transferID, -1, -1, []dataBlobPlan{current})
	}
	worker := func() {
		defer wg.Done()
		for idx := range jobs {
			mu.Lock()
			part := parts[idx]
			mu.Unlock()
			if part.Completed && strings.TrimSpace(part.ETag) != "" {
				continue
			}
			etag, err := client.UploadDataBlobPartWithProgress(part.UploadURL, sourcePath, part.Offset, part.Size, progress)
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			mu.Lock()
			parts[idx].ETag = etag
			parts[idx].Completed = true
			saveErr := stateSave()
			mu.Unlock()
			if saveErr != nil {
				select {
				case errCh <- saveErr:
				default:
				}
				return
			}
		}
	}
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go worker()
	}
	for idx := range parts {
		if parts[idx].Completed && strings.TrimSpace(parts[idx].ETag) != "" {
			continue
		}
		select {
		case err := <-errCh:
			close(jobs)
			wg.Wait()
			return nil, err
		case jobs <- idx:
		}
	}
	close(jobs)
	wg.Wait()
	select {
	case err := <-errCh:
		return nil, err
	default:
	}
	for _, part := range parts {
		if strings.TrimSpace(part.ETag) == "" {
			return nil, fmt.Errorf("multipart part %d for %s did not return an etag", part.PartNumber, blob.SHA256)
		}
	}
	return parts, nil
}

func retryDataAuthorization(run func() error, refresh func() error) error {
	err := run()
	if !errors.Is(err, errDataAuthorizationExpired) {
		return err
	}
	if refreshErr := refresh(); refreshErr != nil {
		return refreshErr
	}
	return run()
}

func totalDataBlobBytes(blobs []dataBlobPlan) int64 {
	var total int64
	for _, blob := range blobs {
		if blob.Size > 0 {
			total += blob.Size
		}
	}
	return total
}

func totalManifestFileBytes(entries []model.DataManifestEntry) int64 {
	var total int64
	for _, entry := range entries {
		if entry.Kind == model.DataManifestEntryKindFile && entry.Size > 0 {
			total += entry.Size
		}
	}
	return total
}

func digestDataManifest(manifest model.DataManifest) string {
	manifest = model.NormalizeDataManifest(manifest)
	raw, _ := json.Marshal(manifest.Entries)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func shortDataDigest(digest string) string {
	digest = strings.TrimSpace(digest)
	if len(digest) <= 12 {
		return digest
	}
	return digest[:12]
}

func dataPlanBlobByDigest(blobs []dataBlobPlan, digest string) (dataBlobPlan, bool) {
	for _, blob := range blobs {
		if strings.EqualFold(blob.SHA256, digest) {
			return blob, true
		}
	}
	return dataBlobPlan{}, false
}

func mergeDataPlanBlobsWithState(blobs []dataBlobPlan, state dataTransferState) []dataBlobPlan {
	out := make([]dataBlobPlan, 0, len(blobs))
	for _, blob := range blobs {
		out = append(out, mergeDataBlobWithState(blob, state))
	}
	return out
}

func uploadResumeStateFromRefresh(refresh dataTransferAuthorizationResponse, manifestDigest string, loaded dataTransferState, loadedOK bool) dataTransferState {
	state := dataTransferState{
		TransferID:     refresh.Transfer.ID,
		Direction:      model.DataTransferDirectionUpload,
		WorkspaceID:    refresh.Transfer.WorkspaceID,
		Version:        refresh.Transfer.Version,
		ManifestDigest: manifestDigest,
	}
	if loadedOK {
		state = loaded
	}
	state.TransferID = refresh.Transfer.ID
	state.Direction = model.DataTransferDirectionUpload
	state.WorkspaceID = refresh.Transfer.WorkspaceID
	state.Version = refresh.Transfer.Version
	state.ManifestDigest = manifestDigest
	for _, blob := range refresh.Blobs {
		state = upsertDataTransferStateBlob(state, mergeDataBlobWithState(blob, state))
	}
	return state
}

func mergeDataBlobWithState(blob dataBlobPlan, state dataTransferState) dataBlobPlan {
	for _, saved := range state.Blobs {
		if !strings.EqualFold(saved.SHA256, blob.SHA256) {
			continue
		}
		if saved.UploadID != "" && blob.UploadID != "" && saved.UploadID != blob.UploadID {
			return blob
		}
		completedByNumber := map[int32]model.DataTransferPart{}
		for _, part := range saved.Parts {
			if part.Completed || strings.TrimSpace(part.ETag) != "" {
				completedByNumber[part.PartNumber] = part
			}
		}
		for idx := range blob.Parts {
			if part, ok := completedByNumber[blob.Parts[idx].PartNumber]; ok {
				blob.Parts[idx].Completed = true
				blob.Parts[idx].ETag = part.ETag
			}
		}
		if saved.Exists {
			blob.Exists = true
		}
		return blob
	}
	return blob
}

func markDataBlobUploaded(blob dataBlobPlan, parts []model.DataTransferPart) dataBlobPlan {
	blob.Exists = true
	if len(parts) > 0 {
		blob.Parts = append([]model.DataTransferPart(nil), parts...)
		for idx := range blob.Parts {
			blob.Parts[idx].Completed = true
		}
	}
	blob.UploadURL = ""
	blob.DownloadURL = ""
	for idx := range blob.Parts {
		blob.Parts[idx].UploadURL = ""
		blob.Parts[idx].DownloadURL = ""
	}
	return blob
}

func upsertDataTransferStateBlob(state dataTransferState, blob dataBlobPlan) dataTransferState {
	for idx := range state.Blobs {
		if strings.EqualFold(state.Blobs[idx].SHA256, blob.SHA256) {
			state.Blobs[idx] = sanitizeDataStateBlob(blob)
			return state
		}
	}
	state.Blobs = append(state.Blobs, sanitizeDataStateBlob(blob))
	return state
}

func sanitizeDataStateBlob(blob dataBlobPlan) dataBlobPlan {
	blob.Parts = append([]model.DataTransferPart(nil), blob.Parts...)
	blob.UploadURL = ""
	blob.DownloadURL = ""
	blob.ExpiresAt = time.Time{}
	for idx := range blob.Parts {
		blob.Parts[idx].UploadURL = ""
		blob.Parts[idx].DownloadURL = ""
		blob.Parts[idx].ExpiresAt = time.Time{}
	}
	return blob
}

func cloneDataTransferState(state dataTransferState) dataTransferState {
	state.Blobs = append([]dataBlobPlan(nil), state.Blobs...)
	for idx := range state.Blobs {
		state.Blobs[idx] = sanitizeDataStateBlob(state.Blobs[idx])
	}
	return state
}

func dataTransferStatePath(root, transferID string) string {
	return filepath.Join(root, dataTransferStateDir, strings.TrimSpace(transferID)+".json")
}

func saveDataTransferState(root string, state dataTransferState) error {
	dataTransferStateMu.Lock()
	defer dataTransferStateMu.Unlock()
	return saveDataTransferStateLocked(root, state)
}

func saveDataTransferStateLocked(root string, state dataTransferState) error {
	if strings.TrimSpace(state.TransferID) == "" {
		return fmt.Errorf("transfer id is required for transfer state")
	}
	now := time.Now().UTC()
	if state.CreatedAt.IsZero() {
		state.CreatedAt = now
	}
	state.UpdatedAt = now
	state.Blobs = append([]dataBlobPlan(nil), state.Blobs...)
	for idx := range state.Blobs {
		state.Blobs[idx] = sanitizeDataStateBlob(state.Blobs[idx])
	}
	dir := filepath.Join(root, dataTransferStateDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	targetPath := dataTransferStatePath(root, state.TransferID)
	tmp, err := os.CreateTemp(dir, "."+strings.TrimSpace(state.TransferID)+".*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(dataTransferStatePerm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, targetPath)
}

func loadDataTransferState(root, transferID string) (dataTransferState, bool, error) {
	dataTransferStateMu.Lock()
	defer dataTransferStateMu.Unlock()
	return loadDataTransferStateLocked(root, transferID)
}

func loadDataTransferStateLocked(root, transferID string) (dataTransferState, bool, error) {
	raw, err := os.ReadFile(dataTransferStatePath(root, transferID))
	if err != nil {
		if os.IsNotExist(err) {
			return dataTransferState{}, false, nil
		}
		return dataTransferState{}, false, err
	}
	var state dataTransferState
	if err := json.Unmarshal(raw, &state); err != nil {
		return dataTransferState{}, false, fmt.Errorf("read transfer state %s: %w", transferID, err)
	}
	return state, true, nil
}

func updateDataTransferState(root, transferID string, update func(dataTransferState, bool) (dataTransferState, error)) (dataTransferState, error) {
	if strings.TrimSpace(transferID) == "" {
		return dataTransferState{}, fmt.Errorf("transfer id is required for transfer state")
	}
	if update == nil {
		return dataTransferState{}, fmt.Errorf("transfer state update function is required")
	}
	dataTransferStateMu.Lock()
	defer dataTransferStateMu.Unlock()
	loaded, ok, err := loadDataTransferStateLocked(root, transferID)
	if err != nil {
		return dataTransferState{}, err
	}
	next, err := update(loaded, ok)
	if err != nil {
		return dataTransferState{}, err
	}
	if next.TransferID == "" {
		next.TransferID = transferID
	}
	if err := saveDataTransferStateLocked(root, next); err != nil {
		return dataTransferState{}, err
	}
	return next, nil
}

func findDataTransferState(root, direction, workspaceID, snapshotID, manifestDigest string) (dataTransferState, bool, error) {
	dataTransferStateMu.Lock()
	defer dataTransferStateMu.Unlock()
	return findDataTransferStateLocked(root, direction, workspaceID, snapshotID, manifestDigest)
}

func findDataTransferStateLocked(root, direction, workspaceID, snapshotID, manifestDigest string) (dataTransferState, bool, error) {
	dir := filepath.Join(root, dataTransferStateDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return dataTransferState{}, false, nil
		}
		return dataTransferState{}, false, err
	}
	var best dataTransferState
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return dataTransferState{}, false, err
		}
		var state dataTransferState
		if err := json.Unmarshal(raw, &state); err != nil {
			continue
		}
		if direction != "" && state.Direction != direction {
			continue
		}
		if workspaceID != "" && state.WorkspaceID != workspaceID {
			continue
		}
		if snapshotID != "" && state.SnapshotID != snapshotID {
			continue
		}
		if manifestDigest != "" && state.ManifestDigest != manifestDigest {
			continue
		}
		if best.TransferID == "" || state.UpdatedAt.After(best.UpdatedAt) {
			best = state
		}
	}
	if best.TransferID == "" {
		return dataTransferState{}, false, nil
	}
	return best, true, nil
}

func removeDataTransferState(root, transferID string) error {
	dataTransferStateMu.Lock()
	defer dataTransferStateMu.Unlock()
	err := os.Remove(dataTransferStatePath(root, transferID))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
