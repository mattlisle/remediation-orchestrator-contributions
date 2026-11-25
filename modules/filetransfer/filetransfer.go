// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package filetransfer

import (
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// ModuleName is the public name of the file transfer module.
const ModuleName = "filetransfer"

type commandExecutor interface {
	ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error)
}

type writePresignedPostCreator interface {
	CreateWritePresignedPost(ctx workflow.Context, path string, duration time.Duration) (*objectstore.PresignedPost, error)
}

type immutableObjectStore interface {
	writePresignedPostCreator
	CreateImmutableWritePresignedURL(ctx workflow.Context, path string, duration time.Duration) (*objectstore.PresignedRequest, error)
	VerifyObject(ctx workflow.Context, path, expectedSHA256 string, expectedSize int64) (*objectstore.VerifiedObject, error)
}

// ModuleConfig configures the file transfer module. Transfer credentials and
// provider settings are owned by the objectstore dependency.
//
//moduleforms:title File Transfer
//moduleforms:summary Uploads files from nodes to an object store
type ModuleConfig struct {
	// ObjectStoreModule selects a configured objectstore module, objectstore
	// or one named objectstore_<name>. The default is objectstore. A named
	// store needs its [objectstore_<name>] table in Advanced Config.
	ObjectStoreModule string `toml:"objectstore_module" form:"label=Object Store Module"`
}

// Dependencies lets onboarding reject a filetransfer table without command,
// ssh or the object store it names. NewModule loads command and the object
// store, and command cannot load without ssh. A name such as
// objectstore_reports needs its [objectstore_reports] table in the same
// config.
func (c ModuleConfig) Dependencies() []string {
	return []string{"command", "ssh", c.objectStoreModuleName()}
}

// objectStoreModuleName is the object store module NewModule loads.
func (c ModuleConfig) objectStoreModuleName() string {
	if c.ObjectStoreModule == "" {
		return "objectstore"
	}
	return c.ObjectStoreModule
}

// Validate validates the file transfer module configuration.
func (c ModuleConfig) Validate() error {
	if c.ObjectStoreModule != "" && c.ObjectStoreModule != "objectstore" && !strings.HasPrefix(c.ObjectStoreModule, "objectstore_") {
		return fmt.Errorf("objectstore_module must be objectstore or start with objectstore_")
	}
	return nil
}

// Module uploads node-local files through short-lived object-store requests.
type Module struct {
	command     commandExecutor
	objectstore immutableObjectStore
}

// NewModule creates a file transfer module with its point-of-use dependencies.
func NewModule(config *ModuleConfig, commandModule commandExecutor, objectstoreModule immutableObjectStore) (*Module, error) {
	if config == nil {
		return nil, fmt.Errorf("module config is required")
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid module config: %w", err)
	}
	if commandModule == nil {
		return nil, fmt.Errorf("command module is required")
	}
	if objectstoreModule == nil {
		return nil, fmt.Errorf("objectstore module is required")
	}

	return &Module{
		command:     commandModule,
		objectstore: objectstoreModule,
	}, nil
}

// Doc describes the file transfer module.
func (*Module) Doc() string {
	return "This module provides utilities for transferring files from nodes to object storage."
}

// ToStarDict exposes file transfer operations to Starlark workflows.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"upload_directory": scriptrt.MakeStarFn(
			"Upload regular files from a node-local directory to an object-store prefix. "+
				"Example: filetransfer.upload_directory(node.node_id, '/var/log/diagnostics', 'uploads/diagnostics').",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node ID containing the source directory."},
				{Name: "directory", Doc: "Absolute non-root source directory on the node."},
				{Name: "prefix", Doc: "Logical object-store prefix for uploaded files."},
				{Name: "clear_after_success", Doc: "Remove source-directory children after every upload succeeds.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID, directory, prefix string, clearAfterSuccess bool) error {
				return m.UploadDirectory(ctx, UploadDirectoryArgs{
					NodeID:            nodeID,
					Directory:         directory,
					Prefix:            prefix,
					ClearAfterSuccess: clearAfterSuccess,
				})
			},
		),
		"upload_verified_gzip": scriptrt.MakeStarFn(
			"Validate a gzip archive on a node, upload it create-only to an exact provider-repair object path, then verify and return its URI, generation, SHA-256, and size. "+
				"Example: filetransfer.upload_verified_gzip(node.node_id, '/tmp/report.log.gz', 'provider-repair/workflow/node/signature/report.log.gz', 'required marker').",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node ID containing the source archive."},
				{Name: "source_file", Doc: "Absolute path to the .gz archive on the node."},
				{Name: "object_path", Doc: "Normalized provider-repair/.../*.log.gz destination path."},
				{Name: "required_content", Doc: "Literal text that must be present in the decompressed archive."},
				{Name: "max_size_bytes", Doc: "Maximum allowed archive size. Defaults to 512 MiB and cannot exceed 2 GiB.", Optional: true, Default: int64(0)},
			},
			[]scriptrt.Return{{Name: "object", Doc: "Verified immutable object metadata."}},
			func(ctx workflow.Context, nodeID, sourceFile, objectPath, requiredContent string, maxSizeBytes int64) (*objectstore.VerifiedObject, error) {
				return m.UploadVerifiedGzip(ctx, UploadVerifiedGzipArgs{
					NodeID:          nodeID,
					SourceFile:      sourceFile,
					ObjectPath:      objectPath,
					RequiredContent: requiredContent,
					MaxSizeBytes:    maxSizeBytes,
				})
			},
		),
	}
}
