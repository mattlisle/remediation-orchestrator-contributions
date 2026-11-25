// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package childworkflows

import (
	"errors"
	"fmt"
	"hash/fnv"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/patterns"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type Module struct {
	maestro   *core.Maestro
	taskQueue string
}

func New(m *core.Maestro, taskQueue string) *Module {
	return &Module{
		maestro:   m,
		taskQueue: taskQueue,
	}
}

func (m *Module) Doc() string {
	return "Launch child workflows. Returns a handle that can be awaited directly via get() or used as an event source with patterns.select()."
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarTypeWithName("Temporal parent-close policies for child workflows.", &parentClosePolicyConstants{}, "childworkflow.ParentClosePolicy"),
		scriptrt.MakeStarType("A handle to a running child workflow. Use get() to block for the result, or pass as a key to patterns.select() for event-driven composition.", &ChildWorkflowHandle{}),
		scriptrt.MakeStarType("Result of a completed child workflow execution.", &WorkflowResult{}),
	}
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"ParentClosePolicy": scriptrt.MakeStarValue("Temporal policies controlling a child when its parent closes.", &parentClosePolicyConstants{}),
		"run_workflow": scriptrt.MakeStarFn(
			"Launch a child workflow. Returns immediately with a handle. Call handle.get() to block for the result, or use the handle as a key in patterns.select() for event-driven composition.",
			[]scriptrt.Param{
				{Name: "script_name", Doc: "Registered Remediation Orchestrator script containing the workflow."},
				{Name: "workflow_name", Doc: "Starlark function name to invoke in the child script."},
				{Name: "args", Doc: "Arguments dict passed to the child workflow function."},
				{Name: "workflow_id", Doc: "Explicit Temporal workflow ID. If empty, uses the workflow's id_function or generates one.", Optional: true, Default: ""},
				{Name: "detached", Doc: "If true, use a disconnected workflow context so parent-context cancellation, including REPL cell exit, does not propagate to the child. The parent_close_policy still applies when the parent closes. To survive both, use detached=True with ParentClosePolicy.ABANDON.", Optional: true, Default: false},
				{Name: "parent_close_policy", Doc: "A childworkflow.ParentClosePolicy value applied to a running child after its parent closes, including completion, failure, cancellation, or termination. Applies even when detached=True. ABANDON does not prevent cancellation through an attached parent context. Omitted or unsupported values use ABANDON.", Optional: true, Default: int64(enums.PARENT_CLOSE_POLICY_ABANDON)},
			},
			[]scriptrt.Return{
				{Name: "handle", Doc: "ChildWorkflowHandle with get() method and patterns.select() compatibility."},
			},
			func(ctx workflow.Context, scriptName string, workflowName string, args map[string]any, workflowID string, detached bool, parentClosePolicy int64) (*ChildWorkflowHandle, error) {
				return m.launch(ctx, scriptName, workflowName, args, workflowID, detached, parentClosePolicy)
			},
		),
	}
}

// ChildWorkflowHandle is returned by run_workflow. It holds the Temporal future
// and can be used either synchronously via get() or as an event source in
// patterns.select().
type ChildWorkflowHandle struct {
	child        *core.ChildWorkflowResult
	workflowName string
	maestro      *core.Maestro

	// Set when the launch itself failed (before a future was created).
	launchErr error
}

func (h *ChildWorkflowHandle) Attrs() scriptrt.StarDict {
	wfID := ""
	runID := ""
	if h.child != nil {
		wfID = h.child.WorkflowID
		runID = h.child.RunID
	}
	return scriptrt.StarDict{
		"workflow_id": scriptrt.MakeStarValue("Child workflow's Temporal workflow ID.", wfID),
		"run_id":      scriptrt.MakeStarValue("Child workflow's Temporal run ID.", runID),
		"get": scriptrt.MakeStarFn(
			"Block until the child workflow completes and return a WorkflowResult.",
			nil,
			[]scriptrt.Return{
				{Name: "result", Doc: "WorkflowResult with status, data, err, workflow_id, and run_id."},
			},
			func(ctx workflow.Context) (*WorkflowResult, error) {
				return h.get(ctx)
			},
		),
	}
}

// Hash implements scriptrt.HashableStarValue so the handle can be used as a
// dict key in patterns.select().
func (h *ChildWorkflowHandle) Hash() (uint32, error) {
	hasher := fnv.New32a()
	if h.child != nil {
		hasher.Write([]byte(h.child.WorkflowID))
	}
	return hasher.Sum32(), nil
}

// futureUnwrapper is satisfied by interceptor wrappers (e.g. the analysis
// replay wrapper) that hide the SDK's concrete child workflow future.
// workflow.Selector requires internal SDK types the wrapper cannot implement,
// so we unwrap before handing the future to patterns.select().
type futureUnwrapper interface {
	UnwrapFuture() workflow.Future
}

// SourceEvents implements patterns.EventSourceProvider so the handle works as
// a case key in patterns.select().
func (h *ChildWorkflowHandle) SourceEvents(ctx workflow.Context, _ *patterns.Precursor, sink *patterns.EventSink) {
	if h.child == nil {
		// Launch failed; fire immediately via a resolved future.
		f, s := workflow.NewFuture(ctx)
		s.Set(nil, h.launchErr)
		sink.AddFuture(ctx, f, nil)
		return
	}
	fut := workflow.Future(h.child.Future)
	if uw, ok := h.child.Future.(futureUnwrapper); ok {
		fut = uw.UnwrapFuture()
	}
	sink.AddFuture(ctx, fut, nil)
}

func (h *ChildWorkflowHandle) get(ctx workflow.Context) (*WorkflowResult, error) {
	if h.launchErr != nil {
		return &WorkflowResult{
			Status: "exception",
			Err:    h.launchErr.Error(),
		}, nil
	}

	if err := h.child.Future.Get(ctx, nil); err != nil {
		return buildErrorResult(h.child.WorkflowID, h.child.RunID, err), nil
	}

	data, err := queryData(ctx, h.maestro, h.child.WorkflowID, h.child.RunID, h.workflowName)
	if err != nil {
		return &WorkflowResult{
			Status:     "exception",
			Err:        fmt.Sprintf("child workflow passed but failed to retrieve result: %v", err),
			WorkflowID: h.child.WorkflowID,
			RunID:      h.child.RunID,
		}, nil
	}

	return &WorkflowResult{
		Status:     "passed",
		Data:       data,
		WorkflowID: h.child.WorkflowID,
		RunID:      h.child.RunID,
	}, nil
}

// WorkflowResult is the Starlark-visible result of a completed child workflow.
type WorkflowResult struct {
	Status     string `json:"status"`
	Data       any    `json:"data"`
	Err        string `json:"err"`
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
}

func (r *WorkflowResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status":      scriptrt.MakeStarValue("Outcome: 'passed', 'failed', or 'exception'.", r.Status),
		"data":        scriptrt.MakeStarValue("Return value from the child workflow. For dict returns, access fields directly (e.g. data['node']). None if the workflow returned nothing or failed.", r.Data),
		"err":         scriptrt.MakeStarValue("Error message when status is 'failed' or 'exception', empty string otherwise.", r.Err),
		"workflow_id": scriptrt.MakeStarValue("Child workflow's Temporal workflow ID.", r.WorkflowID),
		"run_id":      scriptrt.MakeStarValue("Child workflow's Temporal run ID.", r.RunID),
	}
}

func (m *Module) launch(ctx workflow.Context, scriptName, workflowName string, args map[string]any, workflowID string, detached bool, parentClosePolicy int64) (*ChildWorkflowHandle, error) {
	if detached {
		// Disconnect from the parent's workflow context so cancellation propagated
		// through it (e.g. REPL cell exit, parent cancel) does not flow to the child.
		ctx, _ = workflow.NewDisconnectedContext(ctx)
	}
	// A pinned config ref (e.g. an onboarding smoke test running against a draft
	// config) is inherited from the parent workflow context by ExecuteChildWorkflow,
	// so the child runs against the same config version as its parent.
	child, err := m.maestro.ExecuteChildWorkflow(ctx, core.WorkflowExecutionRequest{
		TaskQueue:    m.taskQueue,
		ScriptName:   scriptName,
		WorkflowName: workflowName,
		WorkflowID:   workflowID,
		Args:         args,
		Options: []core.ExecuteWorkflowOption{
			core.WithParentClosePolicy(toParentClosePolicy(parentClosePolicy)),
		},
	})
	if err != nil {
		return &ChildWorkflowHandle{
			workflowName: workflowName,
			maestro:      m.maestro,
			launchErr:    err,
		}, nil
	}

	return &ChildWorkflowHandle{
		child:        child,
		workflowName: workflowName,
		maestro:      m.maestro,
	}, nil
}

func buildErrorResult(workflowID, runID string, err error) *WorkflowResult {
	status := "exception"
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		status = "failed"
	}
	return &WorkflowResult{
		Status:     status,
		Err:        err.Error(),
		WorkflowID: workflowID,
		RunID:      runID,
	}
}

func queryData(ctx workflow.Context, m *core.Maestro, workflowID, runID, workflowName string) (any, error) {
	result, err := m.QueryWorkflowResult(ctx, workflowID, runID, workflowName, scriptrt.WorkFlowQueryName, true)
	if err != nil {
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) && appErr.Type() == "UnknownQueryType" {
			return nil, nil
		}
		return nil, err
	}
	return result, nil
}

func toParentClosePolicy(policy int64) enums.ParentClosePolicy {
	switch policy {
	case int64(enums.PARENT_CLOSE_POLICY_TERMINATE), int64(enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL):
		return enums.ParentClosePolicy(policy)
	default:
		return enums.PARENT_CLOSE_POLICY_ABANDON
	}
}
