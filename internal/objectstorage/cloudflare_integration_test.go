package objectstorage

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"os"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Explicit opt-in. Creates uniquely named disposable buckets and credentials,
// verifies real S3 authorization, and removes only its own test resources.
func TestR2ObjectStorageIntegration(t *testing.T) {
	if os.Getenv("FUGUE_S3_INTEGRATION") != "1" {
		t.Skip("set FUGUE_S3_INTEGRATION=1 with R2 management credentials")
	}
	c := New(os.Getenv("FUGUE_DATA_R2_ACCOUNT_ID"), os.Getenv("FUGUE_S3_CF_API_TOKEN"))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	testkit.NoErr(t, c.Verify(ctx))
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	suffix := hex.EncodeToString(b)
	bucket := "fugue-s3-test-" + suffix
	testkit.NoErr(t, c.EnsureBucket(ctx, bucket))
	defer func() {
		if err := c.call(context.Background(), "DELETE", "/r2/buckets/"+bucket, nil, nil); err != nil {
			t.Errorf("cleanup bucket %s: %v", bucket, err)
		}
	}()
	tokenName := "fugue-s3-test-" + suffix
	defer func() {
		if err := c.RevokeNamed(context.Background(), tokenName); err != nil {
			t.Errorf("cleanup named credential: %v", err)
		}
	}()
	token, err := c.CreateCredential(ctx, tokenName, bucket, "read-write")
	testkit.NoErr(t, err)
	keyValue := token.Value
	cli := s3.New(s3.Options{Region: "auto", BaseEndpoint: aws.String("https://" + c.AccountID + ".r2.cloudflarestorage.com"), UsePathStyle: true, Credentials: credentials.NewStaticCredentialsProvider(token.ID, SecretAccessKey(keyValue), "")})
	backend := model.DataBackend{Bucket: bucket, Endpoint: "https://" + c.AccountID + ".r2.cloudflarestorage.com", Region: "auto", Credentials: model.DataBackendCredentials{AccessKeyID: token.ID, SecretAccessKey: SecretAccessKey(keyValue)}}
	// Exercise cleanup immediately after token creation, before another call
	// has accidentally warmed up authorization propagation.
	initial, err := EmptyBucketBatch(ctx, backend)
	testkit.Requiref(t, !(err != nil || !initial.Empty || initial.DeletedObjects != 0), "fresh scoped credential cleanup failed: %+v, %v", initial, err)
	var putErr error
	for i := 0; i < 12; i++ {
		_, putErr = cli.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("probe"), Body: bytes.NewBufferString("object-storage-probe")})
		if putErr == nil {
			break
		}
		time.Sleep(time.Second)
	}
	testkit.Require(t, putErr == nil, "scoped S3 write failed", putErr)
	defer func() {
		_, _ = cli.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("probe")})
	}()
	get, err := cli.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("probe")})
	testkit.NoErr(t, err)
	raw, err := io.ReadAll(get.Body)
	_ = get.Body.Close()
	testkit.Require(t, !(err != nil || string(raw) != "object-storage-probe"), "round trip mismatch")
	cleanup, err := EmptyBucketBatch(ctx, backend)
	testkit.Requiref(t, !(err != nil || !cleanup.Empty || cleanup.DeletedObjects != 1), "real R2 batch cleanup failed: %+v, %v", cleanup, err)
	testkit.NoErr(t, c.Revoke(ctx, token.ID))
	revoked := false
	for i := 0; i < 15; i++ {
		_, err = cli.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
		if err != nil {
			revoked = true
			break
		}
		time.Sleep(time.Second)
	}
	testkit.Require(t, revoked, "revoked credential still accesses bucket")
	t.Log("R2 bucket provisioning, S3 credentials, round trip and revocation verified")
}
