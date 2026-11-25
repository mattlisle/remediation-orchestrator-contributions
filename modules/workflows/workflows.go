// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package workflows

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
)

type workflowsModule struct {
	s store.Store
}

type Workflow struct {
	Name   string
	Script string

	Spec *scriptrt.Workflow
}

func (w *Workflow) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":   scriptrt.MakeStarValue("the name of the workflow", w.Name),
		"script": scriptrt.MakeStarValue("the script of the workflow", w.Script),
	}
}

func NewModule(s store.Store) *workflowsModule {
	return &workflowsModule{
		s: s,
	}
}

func (wm *workflowsModule) Doc() string {
	return "This module provides functionality for registering workflows."
}

func (wm *workflowsModule) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A workflow object.", &Workflow{}),
	}
}

func (wm *workflowsModule) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"register_workflow": scriptrt.MakeStarFn(
			"Register a workflow.",
			[]scriptrt.Param{
				{Name: "workflow_function", Doc: "The Starlark function to register as a workflow. The function must have a docstring with argument and return types."},
				{Name: "workflow_id", Doc: "The Starlark function used to generate a logical, tenant-local workflow execution ID. This should accept the same arguments as the workflow function. Tenant prefixes are applied by Remediation Orchestrator and must not be returned by this function.", Optional: true, Default: nil},
				{Name: "on_failure", Doc: "The Starlark function to call if the workflow fails. This should accept the same arguments as the workflow function. An additional argument, `errors` of type `list[string]` or `string` can be specified for the error history to be passed in.", Optional: true, Default: nil},
				{Name: "on_cancel", Doc: "The Starlark function to call if the workflow is canceled. This should accept the same arguments as the workflow function.", Optional: true, Default: nil},
				{Name: "query", Doc: "The Starlark function to call to query the workflow. This should accept the same arguments as the workflow function.", Optional: true, Default: nil},
				{Name: "max_concurrency", Doc: "The maximum number of concurrent workflow executions. Defaults to infinite. This is best-effort enforced due to Temporal Count queries lack of strong consistency.", Optional: true, Default: 0},
				{Name: "circuit_breaker", Doc: "DEPRECATED: Circuit breakers are now managed through the web UI, not during registration", Optional: true, Default: make(map[string]any)},
			},
			[]scriptrt.Return{
				{Name: "workflow", Doc: "The workflow object."},
			},
			func(t *starlark.Thread,
				mainFn *starlark.Function,
				workflowIDFunc *starlark.Function,
				onErrorFunc *starlark.Function,
				onCancelFunc *starlark.Function,
				queryFunc *starlark.Function,
				maxConcurrency int,
				circuitBreaker map[string]any,
			) (*Workflow, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return nil, fmt.Errorf("cannot call register_workflow in a temporal workflow")
				}

				if err = s.ValidateWorkflowDocstring(mainFn); err != nil {
					return nil, fmt.Errorf("invalid docstring for workflow function %s: %w", mainFn.Name(), err)
				}

				// Circuit breakers are now managed through the web UI, not during registration
				wf, err := s.RegisterWorkflow(mainFn, workflowIDFunc, onErrorFunc, onCancelFunc, queryFunc, maxConcurrency, nil)
				if err != nil {
					return nil, fmt.Errorf("failed to register workflow: %w", err)
				}

				err = core.RegisterEntrypoint(s, wf, mainFn.Name(), scriptrt.EntrypointTypeHTTP, nil, nil)
				if err != nil {
					return nil, fmt.Errorf("failed to register workflow entrypoint: %w", err)
				}

				return &Workflow{Name: mainFn.Name(), Script: s.Script().Name, Spec: wf}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
	}
}
