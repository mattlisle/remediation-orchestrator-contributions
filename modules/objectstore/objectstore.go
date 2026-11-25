// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	MaxPresignedDuration = 7 * 24 * time.Hour

	// The text is an activity input, and Temporal terminates a workflow whose activity input is over its payload size limit.
	maxUploadTextBytes = 1 << 20

	backendS3  = "s3"
	backendGCS = "gcs"
)

// ModuleConfig configures one object store bucket.
//
//moduleforms:title Object Store
//moduleforms:summary Reads, lists and uploads objects in an S3 or GCS bucket
type ModuleConfig struct {
	// Backend selects the storage backend: "s3" (default) or "gcs".
	Backend string `toml:"backend"`

	// AccessKeyID is the S3 access key. Required for the s3 backend.
	AccessKeyID string `toml:"access_key_id"`
	// SecretAccessKey is the secret for access_key_id. Required for the s3
	// backend.
	SecretAccessKey string `toml:"secret_access_key" form:"secret"`
	// RoleArn is an IAM role S3 requests run as, assumed with the access key
	// above. Leave it blank to use the access key directly.
	RoleArn string `toml:"role_arn"`

	// BucketName is the bucket the module reads and writes.
	BucketName string `toml:"bucket_name" form:"required"`

	// BaseEndpoint is the URL of the S3 service. Required for the s3 backend.
	BaseEndpoint string `toml:"base_endpoint"`
	// Region is the S3 region of the bucket. Leave it blank to use auto,
	// unless role_arn is set, which needs it.
	Region string `toml:"region"`
	// DisableIntegrityProtections limits the S3 client's request and response
	// checksums to the operations that require them, for S3-compatible stores
	// that reject them.
	DisableIntegrityProtections bool `toml:"disable_integrity_protections"`

	// SignerServiceAccountEmail is the service account that signs GCS URLs.
	// For the gcs backend only.
	SignerServiceAccountEmail string `toml:"signer_service_account_email"`
	// CredentialsFile optionally scopes GCS authentication to this module
	// instead of changing process-wide Google application credentials. For the
	// gcs backend only, as an absolute path.
	CredentialsFile string `toml:"credentials_file"`
}

func (mc ModuleConfig) Validate() error {
	if mc.BucketName == "" {
		return errors.New("bucket name must be specified")
	}

	switch mc.backend() {
	case backendS3:
		if mc.CredentialsFile != "" {
			return errors.New("credentials file is only supported for gcs backend")
		}
		if mc.SignerServiceAccountEmail != "" {
			return errors.New("signer service account email is only supported for gcs backend")
		}
		if mc.AccessKeyID == "" {
			return errors.New("access key id must be specified")
		}
		if mc.SecretAccessKey == "" {
			return errors.New("secret access key must be specified")
		}
		if mc.RoleArn != "" && mc.Region == "" {
			return errors.New("region must be specified when role arn is set")
		}
		if mc.BaseEndpoint == "" {
			return errors.New("endpoint must be specified")
		}
	case backendGCS:
		// GCS uses default Google credentials; no extra config needed.
		if mc.CredentialsFile != "" && (!filepath.IsAbs(mc.CredentialsFile) || filepath.Clean(mc.CredentialsFile) == string(filepath.Separator)) {
			return errors.New("credentials file must be an absolute non-root path")
		}
	default:
		return fmt.Errorf("unsupported backend: %s", mc.Backend)
	}

	return nil
}

func (mc ModuleConfig) backend() string {
	if mc.Backend == "" {
		return backendS3
	}
	return mc.Backend
}

type Module struct {
	activity                         *objectStoreActivities
	fileSourceName                   string
	fileSource                       scriptrt.FileSource
	getFileFn                        temporalutil.ExecuteActivityFunc[getFileArgs, getFileResult]
	listFn                           temporalutil.ExecuteActivityFunc[ListArgs, ListResult]
	uploadFileFn                     temporalutil.ExecuteActivityFunc[UploadFileArgs, UploadFileResult]
	uploadTextFn                     temporalutil.ExecuteActivityFunc[UploadTextArgs, UploadTextResult]
	createReadOnlyPresignedRequestFn temporalutil.ExecuteActivityFunc[CreateReadOnlyPresignedRequestArgs, CreateReadOnlyPresignedRequestResult]
	createWritePresignedPostFn       temporalutil.ExecuteActivityFunc[CreateWritePresignedPostArgs, CreateWritePresignedPostResult]
	createImmutableWriteRequestFn    temporalutil.ExecuteActivityFunc[CreateImmutableWritePresignedRequestArgs, CreateImmutableWritePresignedRequestResult]
	verifyObjectFn                   temporalutil.ExecuteActivityFunc[VerifyObjectArgs, VerifyObjectResult]
}

func NewModule(moduleName string, mc *ModuleConfig, w worker.Worker) (*Module, error) {
	if err := mc.Validate(); err != nil {
		return nil, err
	}

	objectStoreProvider := newTenantScopedObjectStoreProvider(newLazyObjectStoreProvider(mc))

	fileSourceName := moduleName
	if moduleName == "objectstore" {
		// hardcoding the file source name to "ObjectStoreFileSource" when module name is "objectstore" for backwards compatibility
		fileSourceName = "ObjectStoreFileSource"
	}

	activity := newActivity(objectStoreProvider, mc.BucketName, fileSourceName)
	fs := newFileSource(objectStoreProvider)

	m := &Module{
		activity:       activity,
		fileSourceName: fileSourceName,
		fileSource:     fs,
	}

	m.getFileFn = temporalutil.RegisterActivity(w, moduleName, "get_file", activity.getFile, temporalutil.DefaultSlowTimeout)
	m.listFn = temporalutil.RegisterActivity(w, moduleName, "list", activity.list, temporalutil.DefaultFastTimeout)
	m.uploadFileFn = temporalutil.RegisterActivity(w, moduleName, "upload_file", activity.uploadFile, temporalutil.DefaultSlowTimeout)
	m.uploadTextFn = temporalutil.RegisterActivity(w, moduleName, "upload_text", activity.uploadText, temporalutil.DefaultSlowTimeout)
	m.createReadOnlyPresignedRequestFn = temporalutil.RegisterActivity(w, moduleName, "create_read_only_presigned_url", activity.createReadOnlyPresignedRequest, temporalutil.DefaultSlowTimeout)
	m.createWritePresignedPostFn = temporalutil.RegisterActivity(w, moduleName, "create_write_presigned_post", activity.createWritePresignedPost, temporalutil.DefaultSlowTimeout)
	m.createImmutableWriteRequestFn = temporalutil.RegisterActivity(w, moduleName, "create_immutable_write_presigned_url", activity.createImmutableWritePresignedRequest, temporalutil.DefaultSlowTimeout)
	m.verifyObjectFn = temporalutil.RegisterActivity(w, moduleName, "verify_object", activity.verifyObject, temporalutil.DefaultSlowTimeout)

	return m, nil
}

func (m *Module) FileSourceSpecs() []scriptrt.FileSourceSpec {
	return []scriptrt.FileSourceSpec{{Name: m.fileSourceName, Source: m.fileSource}}
}

func (m *Module) Doc() string {
	return "This module provides utilities for interacting with object storage."
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"get_file": scriptrt.MakeStarFn(
			"Get a file from object storage.",
			[]scriptrt.Param{
				{Name: "file_path", Doc: "The path to the file in object storage."},
			},
			[]scriptrt.Return{
				{Name: "file", Doc: "The file object."},
			},
			func(ctx workflow.Context, filePath string) (*scriptrt.File, error) {
				result, err := m.GetFile(ctx, filePath)
				if err != nil {
					return nil, fmt.Errorf("failed to get file: %w", err)
				}
				return result.File, nil
			},
		),
		"list": scriptrt.MakeStarFn(
			"List objects in object storage.",
			[]scriptrt.Param{
				{Name: "prefix", Doc: "The prefix to list objects for."},
			},
			[]scriptrt.Return{
				{Name: "files", Doc: "The list of file paths."},
			},
			func(ctx workflow.Context, prefix string) ([]string, error) {
				result, err := m.List(ctx, prefix)
				if err != nil {
					return nil, fmt.Errorf("failed to list objects: %w", err)
				}

				return result.Objects, nil
			},
		),
		"upload_file": scriptrt.MakeStarFn(
			"Upload a file to object storage.",
			[]scriptrt.Param{
				{Name: "file", Doc: "The file object."},
				{Name: "prefix", Doc: "The path to the file in object storage."},
			},
			[]scriptrt.Return{
				{Name: "file_path", Doc: "The path to the file in object storage."},
			},
			func(ctx workflow.Context, file *scriptrt.File, prefix string) (string, error) {
				result, err := m.UploadFile(ctx, file, prefix)
				if err != nil {
					return "", fmt.Errorf("failed to upload file: %w", err)
				}
				return result.FilePath, nil
			},
		),
		"upload_text": scriptrt.MakeStarFn(
			"Write a string to object storage.",
			[]scriptrt.Param{
				{Name: "text", Doc: "The text to write. It cannot be empty or larger than 1 MiB."},
				{Name: "path", Doc: "The path of the object in object storage."},
			},
			[]scriptrt.Return{
				{Name: "file_path", Doc: "The path to the file in object storage."},
			},
			func(ctx workflow.Context, text, path string) (string, error) {
				if err := validateUploadText(text); err != nil {
					return "", err
				}

				result, err := m.uploadTextFn(ctx, UploadTextArgs{Text: text, Path: path}).Get(ctx)
				if err != nil {
					return "", fmt.Errorf("failed to upload text: %w", err)
				}
				return result.FilePath, nil
			},
		),
		"create_read_only_presigned_request": scriptrt.MakeStarFn(
			"Create a read-only presigned request for a file in object storage.",
			[]scriptrt.Param{
				{Name: "file_path", Doc: "The path to the file in object storage which should be readable via the generated presigned URL."},
				{Name: "duration", Doc: "The Go-style duration for which the presigned URL should be valid. Duration cannot exceed '168h' or 7 days. Default value is '1h'.", Optional: true, Default: "1h"},
			},
			[]scriptrt.Return{
				{Name: "request", Doc: "The presigned request for the file."},
			},
			func(ctx workflow.Context, path string, duration string) (*PresignedRequest, error) {
				d, err := validatePresignedURLDuration(duration)
				if err != nil {
					return nil, err
				}

				request, err := m.CreateReadOnlyPresignedURL(ctx, path, d)
				if err != nil {
					return nil, fmt.Errorf("failed to create read-only presigned URL: %w", err)
				}
				return request, nil
			},
		),
		"create_write_presigned_post": scriptrt.MakeStarFn(
			"Create a write presigned post request, which allows uploading multiple files in object storage.",
			[]scriptrt.Param{
				{Name: "path", Doc: "The object storage path where files will be uploaded to using the generated presigned post."},
				{Name: "duration", Doc: "The Go-style duration for which the presigned post should be valid. Duration cannot exceed '168h' or 7 days. Default value is '1h'.", Optional: true, Default: "1h"},
			},
			[]scriptrt.Return{
				{Name: "post", Doc: "The presigned post."},
			},
			func(ctx workflow.Context, path string, duration string) (*PresignedPost, error) {
				d, err := validatePresignedURLDuration(duration)
				if err != nil {
					return nil, err
				}

				post, err := m.CreateWritePresignedPost(ctx, path, d)
				if err != nil {
					return nil, fmt.Errorf("failed to create write presigned post: %w", err)
				}
				return post, nil
			},
		),
	}
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A presigned request for a file in object storage.", &PresignedRequest{}),
		scriptrt.MakeStarType("A presigned post for uploading multiple files in object storage.", &PresignedPost{}),
		scriptrt.MakeStarType("Metadata for an immutable object verified by SHA-256.", &VerifiedObject{}),
	}
}

func (m *Module) GetFile(ctx workflow.Context, filePath string) (*getFileResult, error) {
	result, err := m.getFileFn(ctx, getFileArgs{FilePath: filePath}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get file: %w", err)
	}

	return result, nil
}

func (m *Module) List(ctx workflow.Context, prefix string) (*ListResult, error) {
	result, err := m.listFn(ctx, ListArgs{Prefix: prefix}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list objects: %w", err)
	}
	return result, nil
}

func (m *Module) UploadFile(ctx workflow.Context, file *scriptrt.File, prefix string) (*UploadFileResult, error) {
	result, err := m.uploadFileFn(ctx, UploadFileArgs{File: file, Prefix: prefix}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to upload file: %w", err)
	}
	return result, nil
}

// CreateFile is used by other modules that want to create a durable `*scriptrt.File` from a `io.ReadCloser`.
func (m *Module) CreateFile(ctx context.Context, bucketPath string, fileContents io.ReadCloser) (*scriptrt.File, error) {
	bucketName, filePath, err := parsePath(bucketPath, m.activity.bucketName)
	if err != nil {
		return nil, fmt.Errorf("failed to parse path: %w", err)
	}

	err = m.activity.objectStoreProvider.Upload(ctx, bucketName, filePath, fileContents)
	if err != nil {
		return nil, fmt.Errorf("failed to create file: %w", err)
	}

	result, err := m.activity.getFile(ctx, getFileArgs{FilePath: bucketPath})
	if err != nil {
		return nil, fmt.Errorf("failed to get created file: %w", err)
	}

	return result.File, nil
}

// DownloadFile downloads a file from object storage and returns the path to the temp file.
// This function is used by other modules that want to download a file from object storage.
func (m *Module) DownloadFile(ctx context.Context, filePath string) (string, error) {
	result, err := m.activity.getFile(ctx, getFileArgs{FilePath: filePath})
	if err != nil {
		return "", fmt.Errorf("failed to get file: %w", err)
	}

	// Create temp file
	tmpFile, err := os.CreateTemp("", "objectstore-*")
	if err != nil {
		return "", fmt.Errorf("failed to create temp file: %w", err)
	}
	defer tmpFile.Close()

	// Open the file and write its contents to temp file
	contents, err := result.File.Open(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to open file: %w", err)
	}
	defer contents.Close()

	_, err = io.Copy(tmpFile, contents)
	if err != nil {
		return "", fmt.Errorf("failed to write to temp file: %w", err)
	}
	return tmpFile.Name(), nil
}

func validateUploadText(text string) error {
	if text == "" {
		return errors.New("text is empty")
	}
	if len(text) > maxUploadTextBytes {
		return fmt.Errorf("text is too large (%d bytes, max %d); use upload_file for larger content", len(text), maxUploadTextBytes)
	}

	return nil
}

func validatePresignedURLDuration(duration string) (time.Duration, error) {
	d, err := time.ParseDuration(duration)
	if err != nil {
		return 0, fmt.Errorf("failed to parse duration: %w", err)
	}

	if d <= 0 {
		return 0, fmt.Errorf("duration must be greater than 0")
	} else if d > MaxPresignedDuration {
		return 0, fmt.Errorf("duration cannot exceed %s", MaxPresignedDuration)
	}

	return d, nil
}

// CreateReadOnlyPresignedURLDirect generates a presigned URL bypassing Temporal activities.
func (m *Module) CreateReadOnlyPresignedURLDirect(ctx context.Context, path string, duration time.Duration, l *slog.Logger) (*PresignedRequest, error) {
	if path == "" {
		return nil, fmt.Errorf("path is required")
	}

	if duration <= 0 || duration > MaxPresignedDuration {
		return nil, fmt.Errorf("duration must be between 0 and %s", MaxPresignedDuration)
	}

	bucketName, objectKey, err := parsePath(path, m.activity.bucketName)
	if err != nil {
		return nil, fmt.Errorf("parsing object path: %w", err)
	}

	return m.activity.objectStoreProvider.CreateReadOnlyPresignedURL(ctx, bucketName, objectKey, duration, l)
}

// CreateReadOnlyPresignedURL creates a presigned request that allows read access to a path in object storage.
func (m *Module) CreateReadOnlyPresignedURL(ctx workflow.Context, path string, duration time.Duration) (*PresignedRequest, error) {
	if path == "" {
		return nil, fmt.Errorf("path is required")
	}

	result, err := m.createReadOnlyPresignedRequestFn(ctx, CreateReadOnlyPresignedRequestArgs{Path: path, Duration: duration}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create read-only presigned URL: %w", err)
	}

	return result.Request, nil
}

// CreateWritePresignedPost creates a presigned post that allows uploading multiple files to a path in object storage.
func (m *Module) CreateWritePresignedPost(ctx workflow.Context, path string, duration time.Duration) (*PresignedPost, error) {
	if path == "" {
		return nil, fmt.Errorf("path is required")
	}

	result, err := m.createWritePresignedPostFn(ctx, CreateWritePresignedPostArgs{Path: path, Duration: duration}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create write presigned post: %w", err)
	}

	return result.Post, nil
}

// CreateImmutableWritePresignedURL authorizes one create-only upload to an exact object path.
func (m *Module) CreateImmutableWritePresignedURL(ctx workflow.Context, path string, duration time.Duration) (*PresignedRequest, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("path is required")
	}
	result, err := m.createImmutableWriteRequestFn(ctx, CreateImmutableWritePresignedRequestArgs{Path: path, Duration: duration}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create immutable write URL: %w", err)
	}
	return result.Request, nil
}

// VerifyObject reads back one generation and verifies its size and SHA-256.
func (m *Module) VerifyObject(ctx workflow.Context, path, expectedSHA256 string, expectedSize int64) (*VerifiedObject, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("path is required")
	}
	result, err := m.verifyObjectFn(ctx, VerifyObjectArgs{
		Path:           path,
		ExpectedSHA256: expectedSHA256,
		ExpectedSize:   expectedSize,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to verify object: %w", err)
	}
	return result.Object, nil
}

type PresignedRequest struct {
	URL          string
	Method       string
	SignedHeader map[string][]string
}

func (r *PresignedRequest) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"url":           scriptrt.MakeStarValue("The presigned URL.", r.URL),
		"method":        scriptrt.MakeStarValue("The method of the presigned URL.", r.Method),
		"signed_header": scriptrt.MakeStarValue("The signed header of the presigned URL.", r.SignedHeader),
	}
}

func (o *VerifiedObject) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"uri":         scriptrt.MakeStarValue("The provider-native URI for the exact object.", o.URI),
		"object_path": scriptrt.MakeStarValue("The physical object path, including any tenant scope.", o.ObjectPath),
		"generation":  scriptrt.MakeStarValue("The immutable GCS object generation.", o.Generation),
		"sha256":      scriptrt.MakeStarValue("The verified lowercase SHA-256 digest.", o.SHA256),
		"size":        scriptrt.MakeStarValue("The verified object size in bytes.", o.Size),
	}
}

type PresignedPost struct {
	URL    string
	Fields map[string]string
}

func (r *PresignedPost) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"url":    scriptrt.MakeStarValue("The presigned URL.", r.URL),
		"fields": scriptrt.MakeStarValue("The fields of the presigned post.", r.Fields),
	}
}

func newProvider(ctx context.Context, mc *ModuleConfig) (ObjectStoreProvider, error) {
	switch mc.backend() {
	case backendS3:
		return newS3ObjectStoreProviderFromConfig(ctx, mc)
	case backendGCS:
		return newGCSObjectStoreProviderFromConfig(ctx, mc)
	default:
		return nil, fmt.Errorf("unsupported backend: %s", mc.Backend)
	}
}
