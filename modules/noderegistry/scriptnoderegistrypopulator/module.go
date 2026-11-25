// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptnoderegistrypopulator

import (
	"encoding/json"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const EntrypointTypeScriptNodeRegistryPopulator = scriptrt.EntrypointTypeScriptNodeRegistryPopulator

// ExecuteChildWorkflowFunc executes a script as a child workflow.
type ExecuteChildWorkflowFunc func(ctx workflow.Context, req core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error)

// QueryWorkflowResultFunc queries a completed workflow for its result.
type QueryWorkflowResultFunc func(ctx workflow.Context, workflowID, runID, workflowName, queryName string, failOnUnknownQueryError bool) (any, error)

// RegisterEntrypointFunc registers an entrypoint for a workflow in memory.
type RegisterEntrypointFunc func(
	s *scriptrt.Session,
	wf *scriptrt.Workflow,
	name string,
	et scriptrt.EntrypointType,
	rawArgs map[string]any,
	opts map[string]any,
) error

// GetEntrypointsFunc retrieves entrypoints of a given type from the store.
type GetEntrypointsFunc func(ctx workflow.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error)

type Module struct {
	taskQueue            string
	executeChildWorkflow ExecuteChildWorkflowFunc
	queryWorkflowResult  QueryWorkflowResultFunc
	getEntrypoints       GetEntrypointsFunc
	registerEntrypoint   RegisterEntrypointFunc
}

func NewModule(
	cfg *ModuleConfig,
	taskQueue string,
	executeChildWorkflow ExecuteChildWorkflowFunc,
	queryWorkflowResult QueryWorkflowResultFunc,
	getEntrypoints GetEntrypointsFunc,
	registerEntrypoint RegisterEntrypointFunc,
) (*Module, error) {
	m := &Module{
		taskQueue:            taskQueue,
		executeChildWorkflow: executeChildWorkflow,
		queryWorkflowResult:  queryWorkflowResult,
		getEntrypoints:       getEntrypoints,
		registerEntrypoint:   registerEntrypoint,
	}

	return m, nil
}

func (m *Module) taskQueueForChildWorkflow(ctx workflow.Context) string {
	if m.taskQueue != "" {
		return m.taskQueue
	}
	return workflow.GetInfo(ctx).TaskQueueName
}

func (m *Module) Doc() string {
	return "Script Node Registry Module"
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A noderegistry DatacenterNode", &noderegistry.DatacenterNode{}),
		scriptrt.MakeStarType("A noderegistry SystemNodeIdentifier", &noderegistry.SystemNodeIdentifier{}),
	}
}

const (
	// OptKeySkipIndexing is the key used to store the skip indexing flag in entrypoint opts.
	OptKeySkipIndexing = "skip_indexing"
	// OptKeyDataSource is the key used to store the data source display name in entrypoint opts.
	OptKeyDataSource = "data_source"
)

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"set_noderegistry_populator": scriptrt.MakeStarFn(
			"Sets the node registry populator callback",
			[]scriptrt.Param{
				{Name: "callback", Doc: "The callback that will be called to populate the node registry"},
				{Name: "workflow", Doc: "The workflow to be used for populating the node registry"},
				{Name: "skip_indexing", Doc: "Whether to skip indexing workflow runs. Defaults to true.", Optional: true, Default: true},
				{Name: "data_source", Doc: "Display name of the data source (e.g. BCM, GCP API, or another provider). Shown in the UI tooltip.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, skipIndexing bool, dataSource string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				opts := map[string]any{
					OptKeySkipIndexing: skipIndexing,
					OptKeyDataSource:   dataSource,
				}

				err = m.registerEntrypoint(
					s,
					wf.Spec,
					callbackName,
					EntrypointTypeScriptNodeRegistryPopulator,
					nil,
					opts,
				)
				if err != nil {
					return fmt.Errorf("scriptnoderegistrypopulator: failed to register entrypoint: %w", err)
				}

				return nil
			},
			scriptrt.AllowDuringValidation(),
		),
	}
}

// This function is the implementation of syncnoderegistry.Populator interface.
// It gets called by the syncnoderegistry module on the configured schedule to
// populate nodes.
func (m *Module) GetAllNodes(ctx workflow.Context) ([]*noderegistry.DatacenterNode, error) {
	entrypoints, err := m.getEntrypoints(ctx, EntrypointTypeScriptNodeRegistryPopulator)
	if err != nil {
		return nil, fmt.Errorf("scriptnoderegistrypopulator: failed to get entrypoint for %s: %w", EntrypointTypeScriptNodeRegistryPopulator, err)
	}

	// Bail out if we don't have exactly one entrypoint.  At least 1 is required to work, and more than one doesn't make any sense.
	//
	// TODO(pfrieden,ichiles): Implement logic to handle multiple entrypoints.  In the future, it may be useful to allow multiple
	// entrypoints to be registered.  Only one would be active at a time, but this would allow for runtime switching.
	if len(entrypoints) != 1 {
		return nil, fmt.Errorf("scriptnoderegistrypopulator: Expected 1 for %s, got %d\n", EntrypointTypeScriptNodeRegistryPopulator, len(entrypoints))
	}

	entrypoint := entrypoints[0]

	workflowID := fmt.Sprintf("scriptnoderegistrypopulator-%s", entrypoint.WorkflowName())

	opts := []core.ExecuteWorkflowOption{}
	if skipIndexing, optErr := scriptrt.GetOptionalEntrypointOpt[bool](entrypoint, OptKeySkipIndexing); optErr == nil && skipIndexing != nil {
		opts = append(opts, core.WithSkipIndexing(*skipIndexing))
	}

	run, err := m.executeChildWorkflow(ctx, core.WorkflowExecutionRequest{
		TaskQueue:    m.taskQueueForChildWorkflow(ctx),
		WorkflowName: entrypoint.WorkflowName(),
		ScriptName:   entrypoint.ScriptName(),
		WorkflowID:   workflowID,
		Options:      opts,
	})
	if err != nil {
		return nil, fmt.Errorf("scriptnoderegistrypopulator: failed to execute workflow %s: %w", entrypoint.WorkflowName(), err)
	}

	err = run.Future.Get(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("scriptnoderegistrypopulator: workflow %s returned an error: %v", entrypoint.WorkflowName(), err)
	}

	qResult, qErr := m.queryWorkflowResult(ctx, run.WorkflowID, run.RunID, entrypoint.WorkflowName(), scriptrt.WorkFlowQueryName, true)
	if qErr != nil {
		return nil, fmt.Errorf("scriptnoderegistry: failed to query workflow %s result: %w", entrypoint.WorkflowName(), qErr)
	}

	// We get back an unknown type, so the easiest way to get it to a known
	// type is to round-trip it to JSON and back as the desired type.

	// Marshal to JSON
	jsonBytes, err := json.Marshal(qResult)
	if err != nil {
		return nil, err
	}

	// Unmarshal from JSON to nodes
	var nodes []*noderegistry.DatacenterNode
	err = json.Unmarshal(jsonBytes, &nodes)
	if err != nil {
		return nil, err
	}

	return nodes, nil
}
