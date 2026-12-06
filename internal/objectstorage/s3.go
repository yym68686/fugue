package objectstorage

import (
	"fmt"
	"strings"

	"fugue/internal/model"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// OpenS3 preserves the addressing and credential rules for Fugue data backends.
func OpenS3(backend model.DataBackend) (model.DataBackend, *s3.Client, error) {
	backend.Provider = model.NormalizeDataBackendProvider(backend.Provider)
	if !backend.Capabilities.S3Compatible && backend.Provider != model.DataBackendProviderCloudflareR2 {
		return backend, nil, fmt.Errorf("data backend %s is not S3-compatible", backend.Name)
	}
	if strings.TrimSpace(backend.Bucket) == "" {
		return backend, nil, fmt.Errorf("data backend %s has no bucket configured", backend.Name)
	}
	if strings.TrimSpace(backend.Credentials.AccessKeyID) == "" || strings.TrimSpace(backend.Credentials.SecretAccessKey) == "" {
		return backend, nil, fmt.Errorf("data backend %s has no access key credentials configured", backend.Name)
	}
	opts := s3.Options{
		Region:       s3Region(backend.Region),
		Credentials:  credentials.NewStaticCredentialsProvider(backend.Credentials.AccessKeyID, backend.Credentials.SecretAccessKey, backend.Credentials.Token),
		UsePathStyle: strings.TrimSpace(backend.Endpoint) != "",
	}
	if endpoint := s3Endpoint(backend.Endpoint); endpoint != "" {
		opts.BaseEndpoint = aws.String(endpoint)
	}
	return backend, s3.New(opts), nil
}

func s3Region(region string) string {
	if region = strings.TrimSpace(region); region != "" {
		return region
	}
	return "auto"
}

func s3Endpoint(endpoint string) string {
	return strings.TrimRight(strings.TrimSpace(endpoint), "/")
}
