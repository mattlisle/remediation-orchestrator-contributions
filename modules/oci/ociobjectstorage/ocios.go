// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ociobjectstorage

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ModuleName               = "ociobjectstorage"
	legacyTemporalModuleName = "oci_object_storage"

	activityModuleNameChangeID = "ociobjectstorage-module-name-activity-types"

	activityCreatePreauthenticatedRequestURL = "create_preauthenticated_request_url"
)

// ModuleConfig configures the OCI Object Storage module.
//
//moduleforms:title OCI Object Storage
//moduleforms:summary Creates pre-authenticated request URLs for OCI Object Storage
type ModuleConfig struct {
	oci.BaseModuleConfig

	// Namespace is the Object Storage namespace of the bucket to use.
	Namespace string `toml:"namespace" form:"required"`

	// ObjectStorageAPIEndpointOverride sends object storage calls to this URL
	// instead of the regional OCI endpoint. This is typically used with
	// integration testing.
	ObjectStorageAPIEndpointOverride string `toml:"object_storage_api_endpoint_override" form:"-"`
}

func (mc ModuleConfig) Validate() error {
	if err := mc.BaseModuleConfig.Validate(); err != nil {
		return err
	}

	if mc.Namespace == "" {
		return fmt.Errorf("namespace is required")
	}

	return nil
}

type Module struct {
	createPreauthenticatedRequestURLFn temporalutil.ExecuteActivityFunc[createPreauthenticatedRequestURLArgs, createPreauthenticatedRequestURLResult]
}

func NewModule(mc *ModuleConfig, w worker.Worker) (*Module, error) {
	activity := newOCIObjectStorageActivity(mc.BaseModuleConfig, mc.Namespace, mc.ObjectStorageAPIEndpointOverride)

	rm := temporalutil.RenameModule{
		LegacyName:    legacyTemporalModuleName,
		CanonicalName: ModuleName,
		ChangeID:      activityModuleNameChangeID,
	}

	module := &Module{
		createPreauthenticatedRequestURLFn: temporalutil.RegisterRenamedActivity(w, rm, activityCreatePreauthenticatedRequestURL, activity.createPreauthenticatedRequestURL, temporalutil.DefaultFastTimeout),
	}

	return module, nil
}

func (m *Module) Doc() string {
	return "This module provides utilities for interacting with OCI core APIs."
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"create_preauthenticated_request_url": scriptrt.MakeStarFn(
			"Create a preauthenticated request URL for a given OCI instance.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A friendly name to identify the preauthenticated request (PAR)."},
				{Name: "bucket_name", Doc: "The name of the bucket containing the directory or object to create PAR URL for."},
				{Name: "object_path", Doc: "The directory or object path to create a PAR URL for."},
				{Name: "access_type", Doc: "The access type of the PAR. Valid values are 'ObjectRead', 'ObjectWrite', 'ObjectReadWrite', 'AnyObjectRead', 'AnyObjectWrite', and 'AnyObjectReadWrite'."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The preauthenticated request URL."},
			},
			func(ctx workflow.Context, name, bucketName, objectPath, accessType string) (string, error) {
				if name == "" {
					return "", fmt.Errorf("name is required")
				}
				if bucketName == "" {
					return "", fmt.Errorf("bucket name is required")
				}
				if objectPath == "" {
					return "", fmt.Errorf("object path is required")
				}
				if accessType == "" {
					return "", fmt.Errorf("access type is required")
				}

				result, err := m.createPreauthenticatedRequestURLFn(ctx, createPreauthenticatedRequestURLArgs{
					Name:         name,
					BucketName:   bucketName,
					ObjectPrefix: objectPath,
					AccessType:   accessType,
				}).Get(ctx)
				if err != nil {
					return "", err
				}
				return result.PreauthenticatedRequestURL, nil
			},
		),
	}
}
