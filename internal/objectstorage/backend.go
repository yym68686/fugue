package objectstorage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
)

const (
	DefaultPresignTTL                 = 15 * time.Minute
	MinPresignTTL                     = 5 * time.Minute
	MaxPresignTTL                     = 24 * time.Hour
	MultipartPartSize           int64 = 64 * 1024 * 1024
	MultipartMinPartSize        int64 = 5 * 1024 * 1024
	MultipartMaxPartSize        int64 = 5 * 1024 * 1024 * 1024
	MultipartMaxParts           int64 = 10000
	dataMultipartAbortTimeout         = 30 * time.Second
	dataObjectDeleteConcurrency       = 8
)

type S3Backend struct {
	backend model.DataBackend
	client  *s3.Client
	presign *s3.PresignClient
}

type ObjectInfo struct {
	ObservedAt   time.Time
	Key          string
	Size         int64
	LastModified time.Time
	ETag         string
}

func NewS3Backend(backend model.DataBackend) (*S3Backend, error) {
	backend, client, err := OpenS3(backend)
	if err != nil {
		return nil, err
	}
	return &S3Backend{backend: backend, client: client, presign: s3.NewPresignClient(client)}, nil
}

func PresignTTL() time.Duration {
	raw := strings.TrimSpace(os.Getenv("FUGUE_DATA_PRESIGN_TTL"))
	if raw == "" {
		return DefaultPresignTTL
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return DefaultPresignTTL
	}
	if value < MinPresignTTL {
		return MinPresignTTL
	}
	if value > MaxPresignTTL {
		return MaxPresignTTL
	}
	return value
}

func (b *S3Backend) ObjectKey(key string) string {
	return PhysicalKey(b.backend.Prefix, key)
}

// LogicalObjectKey reverses ObjectKey only for an exact backend-prefix match.
func (b *S3Backend) LogicalObjectKey(key string) (string, bool) {
	return LogicalKey(b.backend.Prefix, key)
}

func (b *S3Backend) HeadObject(ctx context.Context, objectKey string) (bool, error) {
	_, exists, err := b.HeadObjectInfo(ctx, objectKey)
	return exists, err
}

func (b *S3Backend) HeadObjectInfo(ctx context.Context, objectKey string) (ObjectInfo, bool, error) {
	resp, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b.backend.Bucket), Key: aws.String(b.ObjectKey(objectKey))})
	if err == nil {
		return ObjectInfo{Key: b.ObjectKey(objectKey), Size: aws.ToInt64(resp.ContentLength), LastModified: aws.ToTime(resp.LastModified), ETag: strings.Trim(aws.ToString(resp.ETag), `"`)}, true, nil
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NotFound", "NoSuchKey", "404":
			return ObjectInfo{}, false, nil
		}
	}
	return ObjectInfo{}, false, err
}

func (b *S3Backend) PresignPut(ctx context.Context, objectKey string, ttl time.Duration) (string, time.Time, error) {
	expires := time.Now().UTC().Add(ttl)
	req, err := b.presign.PresignPutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b.backend.Bucket), Key: aws.String(b.ObjectKey(objectKey))}, func(options *s3.PresignOptions) {
		options.Expires = ttl
	})
	if err != nil {
		return "", time.Time{}, err
	}
	return req.URL, expires, nil
}

func (b *S3Backend) PresignGet(ctx context.Context, objectKey string, ttl time.Duration) (string, time.Time, error) {
	expires := time.Now().UTC().Add(ttl)
	req, err := b.presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.backend.Bucket), Key: aws.String(b.ObjectKey(objectKey))}, func(options *s3.PresignOptions) {
		options.Expires = ttl
	})
	if err != nil {
		return "", time.Time{}, err
	}
	return req.URL, expires, nil
}

func (b *S3Backend) GetObject(ctx context.Context, objectKey string) (io.ReadCloser, int64, error) {
	resp, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.backend.Bucket), Key: aws.String(b.ObjectKey(objectKey))})
	if err != nil {
		return nil, 0, err
	}
	return resp.Body, aws.ToInt64(resp.ContentLength), nil
}

func (b *S3Backend) PutObject(ctx context.Context, objectKey string, body io.Reader, size int64) error {
	if size > MultipartPartSize {
		partSize, err := MultipartPartSizeForObject(size)
		if err != nil {
			return err
		}
		return b.PutObjectMultipart(ctx, objectKey, body, size, partSize)
	}
	return b.putObjectSingle(ctx, objectKey, body, size)
}

func (b *S3Backend) putObjectSingle(ctx context.Context, objectKey string, body io.Reader, size int64) error {
	url, _, err := b.PresignPut(ctx, objectKey, PresignTTL())
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, body)
	if err != nil {
		return err
	}
	if size >= 0 {
		req.ContentLength = size
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("put object %s returned %s: %s", objectKey, resp.Status, strings.TrimSpace(string(message)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (b *S3Backend) PutObjectMultipart(ctx context.Context, objectKey string, body io.Reader, size int64, partSize int64) (err error) {
	if size < 0 {
		return fmt.Errorf("multipart upload for %s requires a known object size", objectKey)
	}
	if size == 0 {
		return b.putObjectSingle(ctx, objectKey, body, size)
	}
	if partSize < MultipartMinPartSize {
		partSize = MultipartMinPartSize
	}
	if partSize > MultipartMaxPartSize {
		return fmt.Errorf("multipart part size %d exceeds maximum %d", partSize, MultipartMaxPartSize)
	}
	if ((size-1)/partSize)+1 > MultipartMaxParts {
		if dynamicPartSize, partSizeErr := MultipartPartSizeForObject(size); partSizeErr != nil {
			return partSizeErr
		} else {
			partSize = dynamicPartSize
		}
	}

	uploadID, err := b.CreateMultipartUpload(ctx, objectKey)
	if err != nil {
		return err
	}
	completed := false
	defer func() {
		if completed {
			return
		}
		abortParent := context.Background()
		if ctx != nil {
			abortParent = context.WithoutCancel(ctx)
		}
		abortCtx, cancel := context.WithTimeout(abortParent, dataMultipartAbortTimeout)
		defer cancel()
		if abortErr := b.AbortMultipartUpload(abortCtx, objectKey, uploadID); abortErr != nil {
			err = errors.Join(err, fmt.Errorf("abort multipart upload %s: %w", objectKey, abortErr))
		}
	}()

	parts := make([]model.DataTransferPart, 0, int(((size-1)/partSize)+1))
	remaining := size
	for partNumber := int32(1); remaining > 0; partNumber++ {
		if int64(partNumber) > MultipartMaxParts {
			return fmt.Errorf("multipart upload for %s requires more than %d parts", objectKey, MultipartMaxParts)
		}
		currentPartSize := partSize
		if remaining < currentPartSize {
			currentPartSize = remaining
		}
		partReader := &countingReader{r: io.LimitReader(body, currentPartSize)}
		etag, uploadErr := b.putMultipartPart(ctx, objectKey, uploadID, partNumber, partReader, currentPartSize)
		if uploadErr != nil {
			return fmt.Errorf("upload multipart part %d for %s: %w", partNumber, objectKey, uploadErr)
		}
		if partReader.n != currentPartSize {
			return fmt.Errorf("upload multipart part %d for %s read %d bytes, expected %d", partNumber, objectKey, partReader.n, currentPartSize)
		}
		parts = append(parts, model.DataTransferPart{
			PartNumber: partNumber,
			Size:       currentPartSize,
			ETag:       etag,
			Completed:  true,
		})
		remaining -= currentPartSize
	}
	if err := b.CompleteMultipartUpload(ctx, objectKey, uploadID, parts); err != nil {
		return fmt.Errorf("complete multipart upload for %s: %w", objectKey, err)
	}
	completed = true
	return nil
}

func (b *S3Backend) putMultipartPart(ctx context.Context, objectKey, uploadID string, partNumber int32, body io.Reader, size int64) (string, error) {
	url, _, err := b.PresignUploadPart(ctx, objectKey, uploadID, partNumber, PresignTTL())
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, body)
	if err != nil {
		return "", err
	}
	req.ContentLength = size
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("put multipart part %d for object %s returned %s: %s", partNumber, objectKey, resp.Status, strings.TrimSpace(string(message)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	etag := strings.Trim(resp.Header.Get("ETag"), "\"")
	if etag == "" {
		return "", fmt.Errorf("put multipart part %d for object %s returned empty etag", partNumber, objectKey)
	}
	return etag, nil
}

func MultipartPartSizeForObject(size int64) (int64, error) {
	partSize := MultipartPartSize
	if size <= 0 {
		return partSize, nil
	}
	minPartSize := ((size - 1) / MultipartMaxParts) + 1
	if minPartSize > partSize {
		partSize = roundUpToMultiple(minPartSize, MultipartMinPartSize)
	}
	if partSize > MultipartMaxPartSize {
		return 0, fmt.Errorf("object size %d exceeds multipart upload limit", size)
	}
	return partSize, nil
}

func roundUpToMultiple(value, multiple int64) int64 {
	if multiple <= 0 {
		return value
	}
	remainder := value % multiple
	if remainder == 0 {
		return value
	}
	return value + multiple - remainder
}

type countingReader struct {
	r io.Reader
	n int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.n += int64(n)
	return n, err
}

func (b *S3Backend) CreateMultipartUpload(ctx context.Context, objectKey string) (string, error) {
	out, err := b.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(b.backend.Bucket), Key: aws.String(b.ObjectKey(objectKey))})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.UploadId), nil
}

func (b *S3Backend) PresignUploadPart(ctx context.Context, objectKey, uploadID string, partNumber int32, ttl time.Duration) (string, time.Time, error) {
	expires := time.Now().UTC().Add(ttl)
	req, err := b.presign.PresignUploadPart(ctx, &s3.UploadPartInput{
		Bucket:     aws.String(b.backend.Bucket),
		Key:        aws.String(b.ObjectKey(objectKey)),
		UploadId:   aws.String(uploadID),
		PartNumber: aws.Int32(partNumber),
	}, func(options *s3.PresignOptions) {
		options.Expires = ttl
	})
	if err != nil {
		return "", time.Time{}, err
	}
	return req.URL, expires, nil
}

func (b *S3Backend) ListMultipartParts(ctx context.Context, objectKey, uploadID string) ([]model.DataTransferPart, error) {
	var marker *string
	var out []model.DataTransferPart
	for {
		resp, err := b.client.ListParts(ctx, &s3.ListPartsInput{
			Bucket:           aws.String(b.backend.Bucket),
			Key:              aws.String(b.ObjectKey(objectKey)),
			UploadId:         aws.String(uploadID),
			PartNumberMarker: marker,
		})
		if err != nil {
			return nil, err
		}
		for _, part := range resp.Parts {
			out = append(out, model.DataTransferPart{
				PartNumber: aws.ToInt32(part.PartNumber),
				Size:       aws.ToInt64(part.Size),
				ETag:       strings.Trim(aws.ToString(part.ETag), "\""),
				Completed:  true,
			})
		}
		if !aws.ToBool(resp.IsTruncated) {
			break
		}
		marker = resp.NextPartNumberMarker
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PartNumber < out[j].PartNumber })
	return out, nil
}

func (b *S3Backend) CompleteMultipartUpload(ctx context.Context, objectKey, uploadID string, parts []model.DataTransferPart) error {
	completed := make([]types.CompletedPart, 0, len(parts))
	for _, part := range parts {
		if part.PartNumber <= 0 || strings.TrimSpace(part.ETag) == "" {
			return fmt.Errorf("part %d is missing etag", part.PartNumber)
		}
		etag := strings.Trim(part.ETag, "\"")
		completed = append(completed, types.CompletedPart{PartNumber: aws.Int32(part.PartNumber), ETag: aws.String(etag)})
	}
	sort.Slice(completed, func(i, j int) bool {
		return aws.ToInt32(completed[i].PartNumber) < aws.ToInt32(completed[j].PartNumber)
	})
	_, err := b.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(b.backend.Bucket),
		Key:             aws.String(b.ObjectKey(objectKey)),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
	return err
}

func (b *S3Backend) AbortMultipartUpload(ctx context.Context, objectKey, uploadID string) error {
	_, err := b.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(b.backend.Bucket),
		Key:      aws.String(b.ObjectKey(objectKey)),
		UploadId: aws.String(uploadID),
	})
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchUpload" {
		return nil
	}
	return err
}

func (b *S3Backend) ListObjects(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	directory := strings.HasSuffix(prefix, "/")
	prefix = b.ObjectKey(prefix)
	if directory && prefix != "" {
		prefix += "/"
	}
	var token *string
	seen := map[string]bool{}
	var out []ObjectInfo
	for {
		resp, err := b.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(b.backend.Bucket), Prefix: aws.String(prefix), ContinuationToken: token})
		if err != nil {
			return nil, err
		}
		for _, obj := range resp.Contents {
			out = append(out, ObjectInfo{Key: aws.ToString(obj.Key), Size: aws.ToInt64(obj.Size), LastModified: aws.ToTime(obj.LastModified), ETag: strings.Trim(aws.ToString(obj.ETag), `"`)})
		}
		if !aws.ToBool(resp.IsTruncated) {
			break
		}
		token = resp.NextContinuationToken
		if aws.ToString(token) == "" || seen[aws.ToString(token)] {
			return nil, errors.New("incomplete object inventory: missing or repeated continuation token")
		}
		seen[aws.ToString(token)] = true
	}
	return out, nil
}

func (b *S3Backend) DeleteObjects(ctx context.Context, keys []string) error {
	batches := make([][]string, 0, (len(keys)+999)/1000)
	for len(keys) > 0 {
		batch := keys
		if len(batch) > 1000 {
			batch = keys[:1000]
		}
		batches = append(batches, batch)
		keys = keys[len(batch):]
	}
	if len(batches) == 0 {
		return nil
	}
	workerCount := dataObjectDeleteConcurrency
	if workerCount > len(batches) {
		workerCount = len(batches)
	}
	jobs := make(chan []string)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for batch := range jobs {
			if err := b.deleteObjectBatch(ctx, batch); err != nil {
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
	for _, batch := range batches {
		select {
		case err := <-errCh:
			close(jobs)
			wg.Wait()
			return err
		case jobs <- batch:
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

// deleteLogicalObjects accepts the same logical keys used by putObject and
// applies the backend prefix exactly once. deleteObjects itself intentionally
// continues to accept physical keys because listObjects returns physical S3
// keys and the data-workspace GC passes those through directly.
func (b *S3Backend) DeleteLogicalObjects(ctx context.Context, keys []string) error {
	physical := make([]string, 0, len(keys))
	for _, key := range keys {
		physical = append(physical, b.ObjectKey(key))
	}
	return b.DeleteObjects(ctx, physical)
}

// deleteObjectIfMatch rechecks the object identity immediately before issuing
// the exact-key deletion. R2's S3 API does not document conditional DELETE,
// so the platform-wide cleanup lock and the terminal, immutable backup-run key
// are also required to keep Fugue writers from replacing the object here.
func (b *S3Backend) DeleteObjectIfMatch(ctx context.Context, physicalKey, etag string) error {
	etag = strings.Trim(strings.TrimSpace(etag), `"`)
	logicalKey, ok := b.LogicalObjectKey(physicalKey)
	if !ok || etag == "" {
		return errors.New("conditional object deletion requires a canonical object key in this backend and an ETag")
	}
	current, exists, err := b.HeadObjectInfo(ctx, logicalKey)
	if err != nil {
		return fmt.Errorf("recheck object before deletion: %w", err)
	}
	if !exists || current.ETag != etag {
		return errors.New("object changed or disappeared after preview; refusing deletion")
	}
	_, err = b.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b.backend.Bucket), Key: aws.String(physicalKey)})
	return err
}

func (b *S3Backend) deleteObjectBatch(ctx context.Context, batch []string) error {
	objects := make([]types.ObjectIdentifier, 0, len(batch))
	for _, key := range batch {
		objects = append(objects, types.ObjectIdentifier{Key: aws.String(key)})
	}
	resp, err := b.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(b.backend.Bucket),
		Delete: &types.Delete{Objects: objects, Quiet: aws.Bool(true)},
	})
	if err != nil {
		return err
	}
	if resp != nil && len(resp.Errors) > 0 {
		first := resp.Errors[0]
		return fmt.Errorf("delete object %s failed (%s): %s", aws.ToString(first.Key), aws.ToString(first.Code), aws.ToString(first.Message))
	}
	return nil
}

// PutObjectStream uses bounded memory and never spools an unknown-size backup to
// local disk. A producer error aborts the upload before publication.
func (b *S3Backend) PutObjectStream(ctx context.Context, key string, body io.Reader, partSize int64) (err error) {
	if partSize < MultipartMinPartSize || partSize > MultipartPartSize {
		return fmt.Errorf("invalid backup streaming part size: %d", partSize)
	}
	buffer := make([]byte, int(partSize))
	n, readErr := io.ReadFull(body, buffer)
	if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
		return b.putObjectSingle(ctx, key, bytes.NewReader(buffer[:n]), int64(n))
	}
	if readErr != nil {
		return readErr
	}
	uploadID, err := b.CreateMultipartUpload(ctx, key)
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		if !complete {
			abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dataMultipartAbortTimeout)
			defer cancel()
			if abortErr := b.AbortMultipartUpload(abortCtx, key, uploadID); abortErr != nil {
				err = errors.Join(err, fmt.Errorf("abort backup stream: %w", abortErr))
			}
		}
	}()
	var parts []model.DataTransferPart
	for number := int32(1); ; number++ {
		if int64(number) > MultipartMaxParts {
			return fmt.Errorf("backup stream exceeds multipart limit")
		}
		etag, uploadErr := b.putMultipartPart(ctx, key, uploadID, number, bytes.NewReader(buffer[:n]), int64(n))
		if uploadErr != nil {
			return uploadErr
		}
		parts = append(parts, model.DataTransferPart{PartNumber: number, Size: int64(n), ETag: etag, Completed: true})
		if readErr == io.ErrUnexpectedEOF {
			break
		}
		n, readErr = io.ReadFull(body, buffer)
		if readErr == io.EOF {
			break
		}
		if readErr != nil && readErr != io.ErrUnexpectedEOF {
			return readErr
		}
	}
	if err := b.CompleteMultipartUpload(ctx, key, uploadID, parts); err != nil {
		return err
	}
	complete = true
	return nil
}

// Configuration returns the non-secret backend settings used to address physical objects.
func (b *S3Backend) Configuration() model.DataBackend {
	configuration := b.backend
	configuration.Credentials = model.DataBackendCredentials{}
	return configuration
}

// ReadPhysicalObjectVersion reads one exact object version for manifest inspection.
func (b *S3Backend) ReadPhysicalObjectVersion(ctx context.Context, key, etag string) (io.ReadCloser, error) {
	resp, err := b.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(b.backend.Bucket), Key: aws.String(key), IfMatch: aws.String(etag),
	})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// IsOnlyPhysicalObject proves that a prefix contains the required exact key alone.
func (b *S3Backend) IsOnlyPhysicalObject(ctx context.Context, prefix, key string) (bool, error) {
	page, err := b.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.backend.Bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(2),
	})
	if err != nil {
		return false, err
	}
	return !aws.ToBool(page.IsTruncated) && len(page.Contents) == 1 && aws.ToString(page.Contents[0].Key) == key, nil
}
