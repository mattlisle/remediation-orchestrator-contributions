// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enroot

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// ModuleName keeps loader and Starlark registration aligned on the runtime-specific name.
const ModuleName = "enroot"

type commandExecutor interface {
	ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error)
}

type directoryUploader interface {
	UploadDirectory(ctx workflow.Context, args filetransfer.UploadDirectoryArgs) error
}

// ExecutionRetryPolicy controls repeated workload executions within one outer
// attempt group when the workload reports a retryable result.
type ExecutionRetryPolicy struct {
	MaximumAttempts uint
	Interval        time.Duration
}

// RetryPolicy controls outer transport and caller-selected result retry groups.
type RetryPolicy struct {
	MaximumAttempts     uint
	InitialInterval     time.Duration
	BackoffFactor       float64
	RetryableCategories []string
	Execution           ExecutionRetryPolicy
}

// Mount describes one ordered Enroot bind mount.
type Mount struct {
	Source   string
	Target   string
	ReadOnly bool
}

// SecretReference holds an existing command-module secret placeholder.
type SecretReference struct {
	Placeholder string
}

// RegistryCredentials supplies registry authentication without recording raw secrets.
type RegistryCredentials struct {
	Username        SecretReference
	LiteralUsername string
	Password        SecretReference
}

// RunRequest keeps caller-owned workload policy separate from the Enroot shell protocol.
type RunRequest struct {
	NodeID              string
	ImageRef            string
	Command             []string
	Timeout             time.Duration
	Environment         map[string]string
	Mounts              []Mount
	RegistryCredentials *RegistryCredentials
	RunAsRoot           bool
	RetryPolicy         RetryPolicy
	OutputRoot          string
	LogUploadPrefix     string
}

// Module executes OCI images through Enroot and optionally uploads their logs.
type Module struct {
	command              commandExecutor
	filetransfer         directoryUploader
	imageImportTimeout   time.Duration
	importRetryAllowance time.Duration
}

// NewModule accepts public module dependencies so Enroot execution remains usable in the OSS projection.
func NewModule(config *ModuleConfig, commandModule commandExecutor, filetransferModule directoryUploader) (*Module, error) {
	if config == nil {
		return nil, fmt.Errorf("module config is required")
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid module config: %w", err)
	}
	if commandModule == nil {
		return nil, fmt.Errorf("command module is required")
	}
	imageImportTimeout, retryAllowance, err := config.durations()
	if err != nil {
		return nil, fmt.Errorf("invalid module config: %w", err)
	}
	// Optional loaders return a typed nil when filetransfer is not configured;
	// normalize it before the interface obscures the dependency's absence.
	if concreteModule, ok := filetransferModule.(*filetransfer.Module); ok && concreteModule == nil {
		filetransferModule = nil
	}
	return &Module{
		command:              commandModule,
		filetransfer:         filetransferModule,
		imageImportTimeout:   imageImportTimeout,
		importRetryAllowance: retryAllowance,
	}, nil
}

// Doc names Enroot explicitly so callers do not assume the module selects among container runtimes.
func (*Module) Doc() string {
	return "This module imports and executes OCI images through Enroot on remote nodes."
}

// StarTypes registers the public result types returned to Starlark.
func (*Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A container execution attempt.", &Attempt{}),
		scriptrt.MakeStarType("An optional container log-upload result.", &LogUploadResult{}),
		scriptrt.MakeStarType("A container execution result.", &RunResult{}),
	}
}

// ToStarDict keeps runbook policy out of the runtime-specific execution seam.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"run": scriptrt.MakeStarFn(
			"Run an OCI image on a remote node and return its bounded result.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node ID on which to execute the container."},
				{Name: "image", Doc: "OCI image reference, with an optional docker:// prefix."},
				{Name: "command", Doc: "Executable and literal argument list."},
				{Name: "timeout", Doc: "Workload timeout such as 30m."},
				{Name: "environment", Doc: "Literal container environment values.", Optional: true, Default: map[string]string{}},
				{Name: "mounts", Doc: "Ordered mount dicts with source, target, and read_only fields.", Optional: true, Default: []map[string]any{}},
				{Name: "registry_username_secret", Doc: "Secret placeholder for the registry username.", Optional: true, Default: ""},
				{Name: "registry_password_secret", Doc: "Secret placeholder for the registry password.", Optional: true, Default: ""},
				{Name: "run_as_root", Doc: "Run the Enroot container lifecycle with non-interactive sudo.", Optional: true, Default: false},
				{Name: "maximum_attempts", Doc: "Maximum transport or selected-result attempt groups.", Optional: true, Default: 1},
				{Name: "retry_initial_interval", Doc: "Delay before the first retry.", Optional: true, Default: "0s"},
				{Name: "retry_backoff_factor", Doc: "Retry delay multiplier.", Optional: true, Default: 1.0},
				{Name: "retryable_categories", Doc: "Result categories eligible for retry; a trailing * matches a prefix.", Optional: true, Default: []string{}},
				{Name: "execution_maximum_attempts", Doc: "Maximum workload executions within one outer attempt group.", Optional: true, Default: 1},
				{Name: "execution_retry_interval", Doc: "Constant delay between workload executions within one group.", Optional: true, Default: "0s"},
				{Name: "output_root", Doc: "Absolute node-local root owned by this invocation.", Optional: true, Default: defaultOutputRoot},
				{Name: "log_upload_prefix", Doc: "Optional logical filetransfer prefix.", Optional: true, Default: ""},
				{Name: "registry_username", Doc: "Literal non-secret registry username.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "result", Doc: "Bounded container execution result."}},
			func(
				ctx workflow.Context,
				nodeID string,
				image string,
				commandArgs []string,
				timeout string,
				environment map[string]string,
				mountInputs []map[string]any,
				registryUsernameSecret string,
				registryPasswordSecret string,
				runAsRoot bool,
				maximumAttempts int,
				retryInitialInterval string,
				retryBackoffFactor float64,
				retryableCategories []string,
				executionMaximumAttempts int,
				executionRetryInterval string,
				outputRoot string,
				logUploadPrefix string,
				registryUsername string,
			) (*RunResult, error) {
				request, err := runRequestFromStarArgs(
					nodeID,
					image,
					commandArgs,
					timeout,
					environment,
					mountInputs,
					registryUsernameSecret,
					registryPasswordSecret,
					runAsRoot,
					maximumAttempts,
					retryInitialInterval,
					retryBackoffFactor,
					retryableCategories,
					executionMaximumAttempts,
					executionRetryInterval,
					outputRoot,
					logUploadPrefix,
					registryUsername,
				)
				if err != nil {
					return nil, err
				}
				result, err := m.Run(ctx, request)
				return &result, err
			},
		),
	}
}

// Convert textual Starlark durations and secret placeholders before the public
// Go validation boundary records any workflow-visible state.
func runRequestFromStarArgs(
	nodeID string,
	image string,
	commandArgs []string,
	timeoutValue string,
	environment map[string]string,
	mountInputs []map[string]any,
	registryUsernameSecret string,
	registryPasswordSecret string,
	runAsRoot bool,
	maximumAttempts int,
	retryInitialIntervalValue string,
	retryBackoffFactor float64,
	retryableCategories []string,
	executionMaximumAttempts int,
	executionRetryIntervalValue string,
	outputRoot string,
	logUploadPrefix string,
	registryUsername string,
) (RunRequest, error) {
	timeout, err := time.ParseDuration(timeoutValue)
	if err != nil {
		return RunRequest{}, fmt.Errorf("timeout is invalid: %w", err)
	}
	retryInitialInterval, err := time.ParseDuration(retryInitialIntervalValue)
	if err != nil {
		return RunRequest{}, fmt.Errorf("retry initial interval is invalid: %w", err)
	}
	if maximumAttempts < 0 {
		return RunRequest{}, fmt.Errorf("maximum attempts must not be negative")
	}
	executionRetryInterval, err := time.ParseDuration(executionRetryIntervalValue)
	if err != nil {
		return RunRequest{}, fmt.Errorf("execution retry interval is invalid: %w", err)
	}
	if executionMaximumAttempts < 0 {
		return RunRequest{}, fmt.Errorf("execution maximum attempts must not be negative")
	}
	mounts, err := mountsFromStarArgs(mountInputs)
	if err != nil {
		return RunRequest{}, err
	}
	var credentials *RegistryCredentials
	if registryUsernameSecret != "" || registryUsername != "" || registryPasswordSecret != "" {
		credentials = &RegistryCredentials{
			Username:        SecretReference{Placeholder: registryUsernameSecret},
			LiteralUsername: registryUsername,
			Password:        SecretReference{Placeholder: registryPasswordSecret},
		}
	}
	return RunRequest{
		NodeID:              nodeID,
		ImageRef:            image,
		Command:             commandArgs,
		Timeout:             timeout,
		Environment:         environment,
		Mounts:              mounts,
		RegistryCredentials: credentials,
		RunAsRoot:           runAsRoot,
		RetryPolicy: RetryPolicy{
			MaximumAttempts:     uint(maximumAttempts),
			InitialInterval:     retryInitialInterval,
			BackoffFactor:       retryBackoffFactor,
			RetryableCategories: retryableCategories,
			Execution: ExecutionRetryPolicy{
				MaximumAttempts: uint(executionMaximumAttempts),
				Interval:        executionRetryInterval,
			},
		},
		OutputRoot:      outputRoot,
		LogUploadPrefix: logUploadPrefix,
	}, nil
}

// Require the complete mount shape so ignored or misspelled fields cannot
// silently change container filesystem access.
func mountsFromStarArgs(inputs []map[string]any) ([]Mount, error) {
	mounts := make([]Mount, 0, len(inputs))
	for index, input := range inputs {
		source, sourceOK := input["source"].(string)
		target, targetOK := input["target"].(string)
		readOnly, readOnlyOK := input["read_only"].(bool)
		if !sourceOK || !targetOK || !readOnlyOK || len(input) != 3 {
			return nil, fmt.Errorf("mount %d must contain string source, string target, and bool read_only", index)
		}
		mounts = append(mounts, Mount{Source: source, Target: target, ReadOnly: readOnly})
	}
	return mounts, nil
}
