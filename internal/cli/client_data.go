package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
)

func (c *Client) ListDataWorkspaces() ([]model.DataWorkspace, error) {
	return doOpenAPIQueryField[[]model.DataWorkspace](c, opListDataWorkspaces, nil, nil, "workspaces")
}

func (c *Client) CreateDataWorkspace(req map[string]any) (model.DataWorkspace, error) {
	return doOpenAPIQueryField[model.DataWorkspace](c, opCreateDataWorkspace, nil, req, "workspace")
}

func (c *Client) GetDataWorkspace(idOrName string) (dataWorkspaceEnvelope, error) {
	return doOpenAPI[dataWorkspaceEnvelope](c, opGetDataWorkspace, nil, idOrName)
}

func (c *Client) PatchDataWorkspace(id string, req map[string]any) (dataWorkspaceEnvelope, error) {
	return doOpenAPI[dataWorkspaceEnvelope](c, opPatchDataWorkspace, req, id)
}

func (c *Client) SweepDataWorkspaceGC(workspaceID string, retentionDays int, dryRun, confirm bool) (dataGCSweepResponse, error) {
	req := map[string]any{"retention_days": retentionDays, "dry_run": dryRun, "confirm": confirm}
	return doOpenAPI[dataGCSweepResponse](c, opSweepDataWorkspaceGC, req, workspaceID)
}

func (c *Client) ListDataSnapshots(workspaceID string) ([]model.DataSnapshot, error) {
	return doOpenAPIQueryField[[]model.DataSnapshot](c, opListDataSnapshots, nil, nil, "snapshots", workspaceID)
}

func (c *Client) GetDataSnapshot(workspaceID, snapshotID string) (dataSnapshotEnvelope, error) {
	return doOpenAPI[dataSnapshotEnvelope](c, opGetDataSnapshot, nil, workspaceID, snapshotID)
}

func (c *Client) PlanDataUpload(workspaceID, version, message string, manifest model.DataManifest) (dataUploadPlanResponse, error) {
	query := queryValues("blob_limit", strconv.Itoa(dataTransferBlobPageLimit))
	body := map[string]any{"version": version, "message": message, "manifest": manifest}
	return doOpenAPIQueryWithTimeout[dataUploadPlanResponse](c, opPlanDataUpload, query, body, dataControlPlaneRequestTimeout, workspaceID)
}

func (c *Client) PlanDataDownload(workspaceID, version string, assets []string) (dataDownloadPlanResponse, error) {
	query := queryValues("blob_limit", strconv.Itoa(dataTransferBlobPageLimit))
	body := map[string]any{"version": version, "assets": assets}
	return doOpenAPIQueryWithTimeout[dataDownloadPlanResponse](c, opPlanDataDownload, query, body, dataControlPlaneRequestTimeout, workspaceID)
}

func (c *Client) CompleteDataTransfer(transferID string, req map[string]any) (dataTransferCompleteResponse, error) {
	return doOpenAPIQueryWithTimeout[dataTransferCompleteResponse](c, opCompleteDataTransfer, nil, req, dataControlPlaneRequestTimeout, transferID)
}

func (c *Client) RefreshDataTransferAuthorization(transferID string) (dataTransferAuthorizationResponse, error) {
	return c.RefreshDataTransferAuthorizationPage(transferID, -1, 0)
}

func (c *Client) RefreshDataTransferAuthorizationPage(transferID string, offset, limit int) (dataTransferAuthorizationResponse, error) {
	var resp dataTransferAuthorizationResponse
	query := url.Values{}
	if offset >= 0 {
		query.Set("blob_offset", strconv.Itoa(offset))
	}
	setPositiveIntQuery(query, "blob_limit", limit)
	relative := opRefreshDataTransferAuthorization.buildURL(query, transferID)
	if err := c.doDataTransferControlPlaneJSONWithRetry(opRefreshDataTransferAuthorization.Method, relative, nil, &resp, dataControlPlaneRequestTimeout); err != nil {
		return dataTransferAuthorizationResponse{}, err
	}
	return resp, nil
}

func (c *Client) CheckpointDataTransfer(transferID string, bytesDone int64, filesDone int, blobs []dataBlobPlan) error {
	req := map[string]any{}
	if bytesDone >= 0 {
		req["bytes_done"] = bytesDone
	}
	if filesDone >= 0 {
		req["files_done"] = filesDone
	}
	if len(blobs) > 0 {
		req["blobs"] = blobs
	}
	if len(req) == 0 {
		return nil
	}
	var resp map[string]any
	return c.doDataTransferControlPlaneJSONWithRetry(opCheckpointDataTransfer.Method, opCheckpointDataTransfer.buildPath(transferID), req, &resp, dataControlPlaneRequestTimeout)
}

func (c *Client) doDataTransferControlPlaneJSONWithRetry(method, relativePath string, requestBody any, responseBody any, timeout time.Duration) error {
	var lastErr error
	for attempt := 1; attempt <= dataControlPlaneTransferMaxAttempts; attempt++ {
		err := c.doDataTransferControlPlaneJSON(method, relativePath, requestBody, responseBody, timeout)
		if err == nil {
			return nil
		}
		lastErr = err
		if !isTransientDataControlPlaneError(err) || attempt == dataControlPlaneTransferMaxAttempts {
			return err
		}
		dataControlPlaneRetrySleep(dataControlPlaneRetryDelay(attempt))
	}
	return lastErr
}

func (c *Client) doDataTransferControlPlaneJSON(method, relativePath string, requestBody any, responseBody any, timeout time.Duration) error {
	payload, err := c.doDataTransferControlPlaneJSONRaw(method, relativePath, requestBody, timeout)
	if err != nil {
		return err
	}
	if responseBody == nil {
		return nil
	}
	if err := json.Unmarshal(payload, responseBody); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

func (c *Client) doDataTransferControlPlaneJSONRaw(method, relativePath string, requestBody any, timeout time.Duration) ([]byte, error) {
	var body io.Reader
	if requestBody != nil {
		raw, err := json.Marshal(requestBody)
		if err != nil {
			return nil, fmt.Errorf("marshal request: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	ctx := context.Background()
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, c.resolveURL(relativePath), body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.token)
	if requestBody != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	return c.do(httpReq)
}

func isTransientDataControlPlaneError(err error) bool {
	if err == nil {
		return false
	}
	if isRetryableHTTPClientError(err) {
		return true
	}
	if statusCode, retryable, ok := dataControlPlaneErrorStatus(err); ok {
		if retryable {
			return true
		}
		switch statusCode {
		case http.StatusUnauthorized, http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "unexpected eof") ||
		strings.Contains(lower, "connection reset") ||
		strings.Contains(lower, "connection refused") ||
		strings.Contains(lower, "server closed idle connection")
}

func dataControlPlaneErrorStatus(err error) (int, bool, bool) {
	var apiErr *apiServerError
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode, apiErr.IsRetryable(), true
	}
	lower := strings.ToLower(err.Error())
	idx := strings.Index(lower, "status=")
	if idx < 0 {
		return 0, false, false
	}
	start := idx + len("status=")
	end := start
	for end < len(lower) && lower[end] >= '0' && lower[end] <= '9' {
		end++
	}
	if end == start {
		return 0, false, false
	}
	statusCode, parseErr := strconv.Atoi(lower[start:end])
	if parseErr != nil {
		return 0, false, false
	}
	return statusCode, false, true
}

func dataControlPlaneRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := time.Duration(250*(1<<(attempt-1))) * time.Millisecond
	if delay > 5*time.Second {
		return 5 * time.Second
	}
	return delay
}

func (c *Client) ListDataMultipartParts(transferID, sha256Digest string) ([]model.DataTransferPart, error) {
	return doOpenAPIQueryField[[]model.DataTransferPart](c, opListDataMultipartParts, queryValues("sha256", sha256Digest), nil, "parts", transferID)
}

func (c *Client) CompleteDataMultipartUpload(transferID, sha256Digest, uploadID string, parts []model.DataTransferPart) (map[string]any, error) {
	req := map[string]any{"sha256": sha256Digest, "upload_id": uploadID, "parts": parts}
	return doOpenAPI[map[string]any](c, opCompleteDataMultipartUpload, req, transferID)
}

func retryDataObjectWithProgress[T any](progress dataTransferProgress, run func(attemptProgress dataTransferProgress) (T, error)) (T, error) {
	var zero, last T
	var lastErr error
	for attempt := 1; attempt <= dataObjectTransferMaxAttempts; attempt++ {
		var attemptBytes int64
		val, err := run(func(delta int64) {
			attemptBytes += delta
			if progress != nil {
				progress(delta)
			}
		})
		if err == nil {
			return val, nil
		}
		last, lastErr = val, err
		if !isTransientDataObjectError(err) || attempt == dataObjectTransferMaxAttempts {
			return zero, err
		}
		if progress != nil && attemptBytes > 0 {
			progress(-attemptBytes)
		}
		time.Sleep(dataObjectRetryDelay(attempt))
	}
	return last, lastErr
}

func (c *Client) PutDataBlobWithProgress(uploadURL, sourcePath string, progress dataTransferProgress) error {
	_, err := retryDataObjectWithProgress(progress, func(attemptProgress dataTransferProgress) (struct{}, error) {
		return struct{}{}, c.putDataBlobWithProgressOnce(uploadURL, sourcePath, attemptProgress)
	})
	return err
}

func (c *Client) UploadDataBlobPartWithProgress(uploadURL, sourcePath string, offset, size int64, progress dataTransferProgress) (string, error) {
	return retryDataObjectWithProgress(progress, func(attemptProgress dataTransferProgress) (string, error) {
		return c.uploadDataBlobPartWithProgressOnce(uploadURL, sourcePath, offset, size, attemptProgress)
	})
}

func (c *Client) putDataBlobWithProgressOnce(uploadURL, sourcePath string, progress dataTransferProgress) error {
	file, err := os.Open(sourcePath)
	if err != nil {
		return err
	}
	defer file.Close()
	body := io.Reader(file)
	if progress != nil {
		body = dataProgressReader{r: file, progress: progress}
	}
	req, err := http.NewRequest(http.MethodPut, uploadURL, body)
	if err != nil {
		return err
	}
	if info, err := file.Stat(); err == nil {
		req.ContentLength = info.Size()
	}
	if isFugueManagedDataBlobURL(uploadURL) {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	return c.doDataObjectRequest(req)
}

func (c *Client) uploadDataBlobPartWithProgressOnce(uploadURL, sourcePath string, offset, size int64, progress dataTransferProgress) (string, error) {
	if strings.TrimSpace(uploadURL) == "" {
		return "", fmt.Errorf("multipart part upload url is missing")
	}
	if size <= 0 {
		return "", fmt.Errorf("multipart part size must be positive")
	}
	file, err := os.Open(sourcePath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	body := io.Reader(io.NewSectionReader(file, offset, size))
	if progress != nil {
		body = dataProgressReader{r: body, progress: progress}
	}
	req, err := http.NewRequest(http.MethodPut, uploadURL, body)
	if err != nil {
		return "", err
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.doDataObjectRequestWithResponse(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	etag := strings.Trim(resp.Header.Get("ETag"), "\"")
	if etag == "" {
		return "", fmt.Errorf("multipart part upload did not return an ETag")
	}
	return etag, nil
}

func (c *Client) DownloadDataBlobWithProgress(downloadURL, targetPath, expectedSHA string, size int64, resume, overwrite bool, concurrency int, progress dataTransferProgress) error {
	if size > dataDownloadPartSize && concurrency > 1 {
		return c.downloadDataBlobMultipart(downloadURL, targetPath, expectedSHA, size, resume, overwrite, concurrency, dataDownloadPartSize, progress)
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return err
	}
	tmpDir := filepath.Join(".fugue", "tmp")
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return err
	}
	tmpPath := filepath.Join(tmpDir, expectedSHA+".part")
	if !resume {
		_ = os.Remove(tmpPath)
	}
	var offset int64
	if info, err := os.Stat(tmpPath); err == nil {
		offset = info.Size()
		if offset > 0 {
			if sum, err := sha256LocalFile(tmpPath); err == nil && sum == expectedSHA {
				if overwrite {
					_ = os.Remove(targetPath)
				}
				if progress != nil {
					progress(size)
				}
				return os.Rename(tmpPath, targetPath)
			}
			if progress != nil {
				progress(offset)
			}
		}
	}
	flags := os.O_CREATE | os.O_WRONLY
	if offset > 0 {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	tmp, err := os.OpenFile(tmpPath, flags, 0o600)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodGet, downloadURL, nil)
	if err != nil {
		tmp.Close()
		return err
	}
	if isFugueManagedDataBlobURL(downloadURL) {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	resp, err := c.doRawDataObjectRequest(req)
	if err != nil {
		tmp.Close()
		return err
	}
	defer resp.Body.Close()
	if offset > 0 && resp.StatusCode == http.StatusOK {
		if err := tmp.Truncate(0); err != nil {
			tmp.Close()
			return err
		}
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			tmp.Close()
			return err
		}
		if progress != nil {
			progress(-offset)
		}
		offset = 0
	}
	if offset > 0 && resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		tmp.Close()
		_ = os.Remove(tmpPath)
		if progress != nil {
			progress(-offset)
		}
		return c.DownloadDataBlobWithProgress(downloadURL, targetPath, expectedSHA, size, false, overwrite, concurrency, progress)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusBadRequest {
		tmp.Close()
		return errDataAuthorizationExpired
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		tmp.Close()
		return fmt.Errorf("download failed: status=%d", resp.StatusCode)
	}
	body := io.Reader(resp.Body)
	if progress != nil {
		body = dataProgressReader{r: resp.Body, progress: progress}
	}
	if _, err := io.Copy(tmp, body); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	sum, err := sha256LocalFile(tmpPath)
	if err != nil {
		return err
	}
	if sum != expectedSHA {
		return fmt.Errorf("download checksum mismatch for %s", targetPath)
	}
	if overwrite {
		_ = os.Remove(targetPath)
	}
	return os.Rename(tmpPath, targetPath)
}

func (c *Client) downloadDataBlobMultipart(downloadURL, targetPath, expectedSHA string, size int64, resume, overwrite bool, concurrency int, partSize int64, progress dataTransferProgress) error {
	if size <= 0 {
		return c.DownloadDataBlobWithProgress(downloadURL, targetPath, expectedSHA, size, resume, overwrite, 1, progress)
	}
	if partSize <= 0 {
		partSize = dataDownloadPartSize
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return err
	}
	tmpDir := filepath.Join(".fugue", "tmp")
	partDir := filepath.Join(tmpDir, expectedSHA+".download-parts")
	tmpPath := filepath.Join(tmpDir, expectedSHA+".part")
	if !resume {
		_ = os.Remove(tmpPath)
		_ = os.RemoveAll(partDir)
	}
	if err := os.MkdirAll(partDir, 0o700); err != nil {
		return err
	}
	partCount := int((size + partSize - 1) / partSize)
	if concurrency > partCount {
		concurrency = partCount
	}
	type downloadPart struct {
		index  int
		offset int64
		size   int64
		path   string
	}
	parts := make([]downloadPart, 0, partCount)
	for idx := 0; idx < partCount; idx++ {
		offset := int64(idx) * partSize
		currentSize := partSize
		if remaining := size - offset; remaining < currentSize {
			currentSize = remaining
		}
		parts = append(parts, downloadPart{
			index:  idx,
			offset: offset,
			size:   currentSize,
			path:   filepath.Join(partDir, fmt.Sprintf("%06d.part", idx+1)),
		})
	}
	jobs := make(chan downloadPart)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for part := range jobs {
			if err := c.downloadDataBlobRangePart(downloadURL, part.path, part.offset, part.size, resume, progress); err != nil {
				select {
				case errCh <- err:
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
	for _, part := range parts {
		select {
		case err := <-errCh:
			close(jobs)
			wg.Wait()
			return err
		case jobs <- part:
		}
	}
	close(jobs)
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
	}
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	for _, part := range parts {
		file, err := os.Open(part.path)
		if err != nil {
			_ = tmp.Close()
			return err
		}
		if _, err := io.Copy(tmp, file); err != nil {
			_ = file.Close()
			_ = tmp.Close()
			return err
		}
		if err := file.Close(); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	sum, err := sha256LocalFile(tmpPath)
	if err != nil {
		return err
	}
	if sum != expectedSHA {
		return fmt.Errorf("download checksum mismatch for %s", targetPath)
	}
	if overwrite {
		_ = os.Remove(targetPath)
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	_ = os.RemoveAll(partDir)
	return nil
}

func (c *Client) downloadDataBlobRangePart(downloadURL, partPath string, offset, size int64, resume bool, progress dataTransferProgress) error {
	if size <= 0 {
		return nil
	}
	if !resume {
		_ = os.Remove(partPath)
	}
	var existing int64
	if info, err := os.Stat(partPath); err == nil {
		existing = info.Size()
		if existing == size {
			if progress != nil {
				progress(size)
			}
			return nil
		}
		if existing > size {
			if err := os.Remove(partPath); err != nil {
				return err
			}
			existing = 0
		} else if existing > 0 && progress != nil {
			progress(existing)
		}
	}
	file, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	start := offset + existing
	end := offset + size - 1
	req, err := http.NewRequest(http.MethodGet, downloadURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	if isFugueManagedDataBlobURL(downloadURL) {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.doRawDataObjectRequest(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusBadRequest {
		return errDataAuthorizationExpired
	}
	if resp.StatusCode != http.StatusPartialContent {
		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			_ = os.Remove(partPath)
			if existing > 0 && progress != nil {
				progress(-existing)
			}
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if trimmed := strings.TrimSpace(string(body)); trimmed != "" {
			return fmt.Errorf("range download failed: status=%d body=%s", resp.StatusCode, trimmed)
		}
		return fmt.Errorf("range download failed: status=%d", resp.StatusCode)
	}
	body := io.Reader(resp.Body)
	if progress != nil {
		body = dataProgressReader{r: resp.Body, progress: progress}
	}
	if _, err := io.Copy(file, body); err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() != size {
		return fmt.Errorf("range download incomplete for %s: got %d, expected %d", partPath, info.Size(), size)
	}
	return nil
}

func (c *Client) doDataObjectRequest(req *http.Request) error {
	resp, err := c.doDataObjectRequestWithResponse(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	return err
}

func (c *Client) doDataObjectRequestWithResponse(req *http.Request) (*http.Response, error) {
	resp, err := c.doRawDataObjectRequest(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusBadRequest {
		_ = resp.Body.Close()
		return nil, errDataAuthorizationExpired
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, dataObjectTransferError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(body))}
	}
	return resp, nil
}

func (c *Client) doRawDataObjectRequest(req *http.Request) (*http.Response, error) {
	if isFugueManagedDataBlobURL(req.URL.String()) && strings.TrimSpace(req.Header.Get("Authorization")) == "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	httpClient := c.dataObjectHTTPClient
	if httpClient == nil {
		httpClient = c.httpClient
	}
	if httpClient == nil {
		return nil, fmt.Errorf("data object http client is not configured")
	}
	return httpClient.Do(req)
}

func newDataObjectHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{
		Timeout:   dataObjectDialTimeout,
		KeepAlive: 30 * time.Second,
	}).DialContext
	transport.TLSHandshakeTimeout = dataObjectTLSHandshakeTimeout
	transport.ResponseHeaderTimeout = dataObjectResponseHeaderTimeout
	transport.ExpectContinueTimeout = time.Second
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 64
	transport.IdleConnTimeout = 90 * time.Second
	return &http.Client{Transport: transport}
}

type dataObjectTransferError struct {
	StatusCode int
	Body       string
}

func (e dataObjectTransferError) Error() string {
	if strings.TrimSpace(e.Body) != "" {
		return fmt.Sprintf("object transfer failed: status=%d body=%s", e.StatusCode, e.Body)
	}
	return fmt.Sprintf("object transfer failed: status=%d", e.StatusCode)
}

func isTransientDataObjectError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) && (netErr.Timeout() || netErr.Temporary()) {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Timeout() || strings.Contains(strings.ToLower(urlErr.Error()), "connection reset") || strings.Contains(strings.ToLower(urlErr.Error()), "connection refused") {
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "connection reset") || strings.Contains(lower, "connection refused") || strings.Contains(lower, "unexpected eof") {
		return true
	}
	var objectErr dataObjectTransferError
	if !errors.As(err, &objectErr) {
		return false
	}
	switch objectErr.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func dataObjectRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := time.Duration(200*(1<<(attempt-1))) * time.Millisecond
	if delay > 3*time.Second {
		return 3 * time.Second
	}
	return delay
}

func isFugueManagedDataBlobURL(rawURL string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	return strings.Contains(parsed.Path, "/v1/data/blobs/")
}

func (c *Client) ListDataTransfers() ([]model.DataTransfer, error) {
	return doOpenAPI[[]model.DataTransfer](c, opListDataTransfers, nil)
}

func (c *Client) GetDataTransfer(id string) (map[string]any, error) {
	return doOpenAPIQuery[map[string]any](c, opGetDataTransfer, queryValues("summary", "true"), nil, id)
}

func (c *Client) GetDataTransferModel(id string) (model.DataTransfer, error) {
	return doOpenAPIQueryField[model.DataTransfer](c, opGetDataTransfer, queryValues("summary", "true"), nil, "transfer", id)
}

func (c *Client) CancelDataTransfer(id string) (map[string]any, error) {
	return doOpenAPI[map[string]any](c, opCancelDataTransfer, nil, id)
}

func (c *Client) ListDataBackends() ([]model.DataBackend, error) {
	return doOpenAPIQueryField[[]model.DataBackend](c, opListDataBackends, nil, nil, "backends")
}

func (c *Client) CreateDataBackend(req map[string]any) (model.DataBackend, error) {
	return doOpenAPIQueryField[model.DataBackend](c, opCreateDataBackend, nil, req, "backend")
}

func (c *Client) GetDataBackend(id string) (model.DataBackend, error) {
	return doOpenAPIQueryField[model.DataBackend](c, opGetDataBackend, nil, nil, "backend", id)
}

func (c *Client) DeleteDataBackend(id string) (map[string]any, error) {
	return doOpenAPI[map[string]any](c, opDeleteDataBackend, nil, id)
}

func (c *Client) RotateDataBackendCredentials(id string, credentials model.DataBackendCredentials) (model.DataBackend, error) {
	return doOpenAPIQueryField[model.DataBackend](c, opRotateDataBackendCredentials, nil, map[string]any{"credentials": credentials}, "backend", id)
}

func (c *Client) CreateDataBackendMigration(workspaceID, targetBackendID string, dryRun, cutover bool) (dataBackendMigrationResponse, error) {
	req := map[string]any{"target_backend_id": targetBackendID, "dry_run": dryRun, "cutover": cutover}
	return doOpenAPI[dataBackendMigrationResponse](c, opCreateDataBackendMigration, req, workspaceID)
}

func (c *Client) RollbackDataBackendMigration(workspaceID, transferID string) (dataBackendMigrationResponse, error) {
	return doOpenAPI[dataBackendMigrationResponse](c, opRollbackDataBackendMigration, nil, workspaceID, transferID)
}

func (c *Client) CreateDataGrant(workspaceID, snapshotID, mode string, expiresInMinutes int) (map[string]any, error) {
	req := map[string]any{"snapshot_id": snapshotID, "mode": mode, "expires_in_minutes": expiresInMinutes}
	return doOpenAPI[map[string]any](c, opCreateDataGrant, req, workspaceID)
}

func (c *Client) RevokeDataGrant(id string) (map[string]any, error) {
	return doOpenAPI[map[string]any](c, opRevokeDataGrant, nil, id)
}

func (c *Client) ListDataWorkspaceAccessGrants(workspaceID string) ([]model.DataWorkspaceAccessGrant, error) {
	return doOpenAPIQueryField[[]model.DataWorkspaceAccessGrant](c, opListDataWorkspaceAccess, nil, nil, "grants", workspaceID)
}

func (c *Client) GrantDataWorkspaceAccess(workspaceID, subjectType, subjectID, role string) (model.DataWorkspaceAccessGrant, error) {
	req := map[string]any{"subject_type": subjectType, "subject_id": subjectID, "role": role}
	return doOpenAPIQueryField[model.DataWorkspaceAccessGrant](c, opGrantDataWorkspaceAccess, nil, req, "grant", workspaceID)
}

func (c *Client) RevokeDataWorkspaceAccess(workspaceID, subjectType, subjectID string) (bool, error) {
	return doOpenAPIQueryField[bool](c, opRevokeDataWorkspaceAccess, nil, nil, "removed", workspaceID, subjectType, subjectID)
}

var errDataAuthorizationExpired = errors.New("data object authorization expired")
