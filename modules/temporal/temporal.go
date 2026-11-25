// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package temporal

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ScheduleCreatedByKey = "temporal.schedule"

	// ScheduleOptKeySkipIndexing is the entrypoint opts key used to flag a
	// schedule's runs as skip_indexing=true. Read by createOrUpdateEntrypointSchedule.
	ScheduleOptKeySkipIndexing = "skip_indexing"
	ScheduleOptKeyOverlap      = "overlap"
	ScheduleOptKeyCatchup      = "catchup_window"
)

func parseScheduleOverlap(value string) (enums.ScheduleOverlapPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "":
		return enums.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED, nil
	case "skip":
		return enums.SCHEDULE_OVERLAP_POLICY_SKIP, nil
	default:
		return enums.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED, fmt.Errorf("overlap must be empty or %q", "skip")
	}
}

func parseScheduleCatchupWindow(value string) (time.Duration, error) {
	if strings.TrimSpace(value) == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid catchup_window: %w", err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("catchup_window must be positive")
	}
	return d, nil
}

// NewModule returns a new temporal module
// temporalUIBaseURL should look like https://temporal.example.com/temporal/namespaces/default/
func NewModule(
	temporalUIBaseURL string,
	maestroHostname string,
	w worker.Worker,
) (*Module, error) {
	// Construct hostname URL from the provided hostname
	hostname := "http://localhost:6787" // default
	if maestroHostname != "" {
		if maestroHostname == "localhost" {
			hostname = "http://localhost:6787"
		} else {
			hostname = "https://" + maestroHostname
		}
	}

	a := &activities{}

	m := &Module{
		temporalUIBaseURL: temporalUIBaseURL,
		hostname:          hostname,
	}

	m.cancelHostWorkflowsFn = temporalutil.RegisterActivity(w, "temporal", "cancel_host_workflows", a.cancelHostWorkflows, temporalutil.DefaultFastTimeout)

	return m, nil
}

type Schedule struct {
	ID  string `json:"id"`
	URL string `json:"url"`
}

func (s *Schedule) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"id":  scriptrt.MakeStarValue("The Temporal schedule ID.", s.ID),
		"url": scriptrt.MakeStarValue("The URL of the Temporal schedule.", s.URL),
	}
}

type Module struct {
	temporalUIBaseURL string
	hostname          string

	mu sync.Mutex

	cancelHostWorkflowsFn temporalutil.ExecuteActivityFunc[cancelHostWorkflowsArgs, cancelHostWorkflowsResult]
}

func (tm *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	newTemporalUI(tm.temporalUIBaseURL).registerRoutes(mux)
}

func (tm *Module) Doc() string {
	return "This module provides functionality for interacting with Temporal."
}

// GetHostname returns the hostname of the Remediation Orchestrator instance using workflow.SideEffect for deterministic behavior
func (tm *Module) GetHostname(ctx workflow.Context) (string, error) {
	var hostname string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return tm.hostname
	})
	err := encoded.Get(&hostname)
	if err != nil {
		return "", fmt.Errorf("failed to get hostname from SideEffect: %w", err)
	}
	return hostname, nil
}

func (tm *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A Temporal schedule spec.", &Schedule{}),
	}
}

func (tm *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"workflow_id": scriptrt.MakeStarFn(
			"Gets the ID of the current workflow. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "workflow_id", Doc: "The workflow ID."},
			},
			func(ctx workflow.Context) (string, error) {
				return workflow.GetInfo(ctx).WorkflowExecution.ID, nil
			},
		),
		"run_id": scriptrt.MakeStarFn(
			"Gets the run ID of the current workflow. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "run_id", Doc: "The run ID."},
			},
			func(ctx workflow.Context) (string, error) {
				return workflow.GetInfo(ctx).WorkflowExecution.RunID, nil
			},
		),
		"url": scriptrt.MakeStarFn(
			"Gets the URL to the Temporal UI for the current workflow. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "url", Doc: "The URL to the Temporal UI."},
			},
			func(ctx workflow.Context) (string, error) {
				workflowID := workflow.GetInfo(ctx).WorkflowExecution.ID
				workflowRunID := workflow.GetInfo(ctx).WorkflowExecution.RunID

				// example full URL
				// https://temporal.example.com/temporal/namespaces/default/workflows/4a697048-509a-47e5-ac2b-60b4d4ef0118
				return tm.temporalUIBaseURL + fmt.Sprintf("workflows/%s/%s/history", workflowID, workflowRunID), nil
			},
		),
		"hostname": scriptrt.MakeStarFn(
			"Gets the hostname of the Remediation Orchestrator instance. This is configured via the MAESTRO_HOSTNAME environment variable.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "hostname", Doc: "The hostname of the Remediation Orchestrator instance."},
			},
			func(ctx workflow.Context) (string, error) {
				return tm.GetHostname(ctx)
			},
		),
		"schedule": scriptrt.MakeStarFn(
			"Creates a Temporal schedule for a workflow. Cannot be called from within a Temporal workflow. Polling schedules should set overlap='skip' and a finite catchup_window.",
			[]scriptrt.Param{
				{Name: "schedule_name", Doc: "The name of the schedule. This will be used in the Temporal schedule ID."},
				{Name: "workflow", Doc: "The workflow object to schedule."},
				{Name: "crons", Doc: "The cron expressions to schedule the workflow with."},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
				{
					Name: "skip_indexing", Doc: "If true, runs started by this schedule are flagged skip_indexing=true: " +
						"the indexer does not pull events into script_workflow_events and the run uses the shorter " +
						"SkippedWorkflowRetention. Use for high-frequency internal schedules whose per-run history " +
						"is not needed in the workflow runs dashboard. Defaults to false.",
					Optional: true, Default: false,
				},
				{Name: "overlap", Doc: "Overlap policy. Empty preserves the existing default; 'skip' prevents a new run while the prior run is active.", Optional: true, Default: ""},
				{Name: "catchup_window", Doc: "Finite duration in which a missed action may catch up. Empty preserves the existing default.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "schedule", Doc: "The schedule object."},
			},
			func(t *starlark.Thread, scheduleName string, wf *workflows.Workflow, crons []string, args map[string]any, skipIndexing bool, overlap, catchupWindow string) (*Schedule, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				_, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if ok {
					return nil, fmt.Errorf("cannot call schedule from temporal workflow")
				}
				if _, err := parseScheduleOverlap(overlap); err != nil {
					return nil, err
				}
				if _, err := parseScheduleCatchupWindow(catchupWindow); err != nil {
					return nil, err
				}

				opts := map[string]any{
					"crons":                    crons,
					ScheduleOptKeySkipIndexing: skipIndexing,
					ScheduleOptKeyOverlap:      overlap,
					ScheduleOptKeyCatchup:      catchupWindow,
				}

				if err := core.RegisterEntrypoint(s, wf.Spec, scheduleName, scriptrt.EntrypointTypeSchedule, args, opts); err != nil {
					return nil, fmt.Errorf("couldn't register schedule %s: %w", scheduleName, err)
				}

				// The actual Temporal schedule is created/managed by the sync schedules workflow.
				// The schedule ID here is informational; tenant ID is resolved by the reconciler.
				scheduleID := GetScheduleID("", s.Script().Name, scheduleName)
				return &Schedule{ID: scheduleID, URL: tm.temporalUIBaseURL + scheduleID}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_workflow_toggle": scriptrt.MakeStarFn(
			"Register a callback workflow to be launched when a workflow is enabled or disabled through the Remediation Orchestrator UI. Cannot be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the entrypoint"},
				{Name: "workflow", Doc: "The workflow object to register the entrypoint for"},
				{Name: "target_script", Doc: "The script name to monitor for workflow toggles (e.g., 'monitoring.star'). Leave empty to monitor all scripts.", Optional: true, Default: ""},
				{Name: "target_workflow", Doc: "The workflow name to monitor for toggles (e.g., 'health_check'). Leave empty to monitor all workflows.", Optional: true, Default: ""},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, targetScript, targetWorkflow string, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_workflow_toggle in a temporal workflow")
				}
				opts := make(map[string]any)
				if targetScript != "" || targetWorkflow != "" {
					targetConfig := make(map[string]any)
					if targetScript != "" {
						targetConfig["script"] = targetScript
					}
					if targetWorkflow != "" {
						targetConfig["workflow"] = targetWorkflow
					}
					opts["target_config"] = targetConfig
				}

				err = core.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnWorkflowToggled, args, opts)
				if err != nil {
					return fmt.Errorf("failed to register the entrypoint: %w", err)
				}

				return nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_circuit_breaker_toggled": scriptrt.MakeStarFn(
			"Register a callback workflow to be launched when a circuit breaker trips or resets. Cannot be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the entrypoint"},
				{Name: "workflow", Doc: "The workflow object to register the entrypoint for"},
				{Name: "target_script", Doc: "The script name to monitor for circuit breaker state changes (e.g., 'monitoring.star'). Leave empty to monitor all scripts.", Optional: true, Default: ""},
				{Name: "target_workflow", Doc: "The workflow name to monitor for circuit breaker state changes (e.g., 'health_check'). Leave empty to monitor all workflows.", Optional: true, Default: ""},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, targetScript, targetWorkflow string, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_circuit_breaker_toggled in a temporal workflow")
				}
				opts := make(map[string]any)
				if targetScript != "" || targetWorkflow != "" {
					targetConfig := make(map[string]any)
					if targetScript != "" {
						targetConfig["script"] = targetScript
					}
					if targetWorkflow != "" {
						targetConfig["workflow"] = targetWorkflow
					}
					opts["target_config"] = targetConfig
				}

				err = core.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnCircuitBreakerToggled, args, opts)
				if err != nil {
					return fmt.Errorf("failed to register the entrypoint: %w", err)
				}

				return nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"cancel_host_workflows": scriptrt.MakeStarFn(
			"Cancel running script workflows for a single host. Matches by the Hostname search attribute "+
				"(workflows started without it are skipped) and triggers on_cancel handlers. "+
				"Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "Target hostname (e.g., 'node-001')."},
				{Name: "script_name", Doc: "Only cancel workflows from this script (e.g., 'breakfix.star'). Empty cancels all matching workflows.", Optional: true, Default: ""},
				{Name: "exclude_self", Doc: "If true, skip the calling workflow even if its ID matches the hostname. Prevents accidental self-cancellation.", Optional: true, Default: true},
				{Name: "wait_timeout", Doc: "Max total time for on_cancel handlers to finish, parallel (e.g. '30s', '5m', '72h'). Use '0' for fire-and-forget.", Optional: true, Default: "5m"},
			},
			[]scriptrt.Return{
				{Name: "cancelled_ids", Doc: "List of workflow IDs that were cancelled. Use len() for the count."},
			},
			func(ctx workflow.Context, hostname, scriptName string, excludeSelf bool, waitTimeoutStr string) ([]string, error) {
				waitTimeout, err := time.ParseDuration(waitTimeoutStr)
				if err != nil {
					return nil, fmt.Errorf("invalid wait_timeout %q: %w", waitTimeoutStr, err)
				}
				excludeID := ""
				if excludeSelf {
					excludeID = workflow.GetInfo(ctx).WorkflowExecution.ID
				}
				// Three phases: list, cancel, wait. List+cancel get a 5m buffer;
				// the wait phase is bounded by waitTimeout.
				activityTimeout := waitTimeout + 5*time.Minute
				r, err := tm.cancelHostWorkflowsFn(ctx, cancelHostWorkflowsArgs{
					Hostname:          hostname,
					ScriptName:        scriptName,
					ExcludeWorkflowID: excludeID,
					WaitTimeout:       waitTimeout,
				}, func(opts *workflow.ActivityOptions) {
					opts.StartToCloseTimeout = activityTimeout
					opts.HeartbeatTimeout = 30 * time.Second
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to cancel workflows for host %s: %w", hostname, err)
				}
				return r.CancelledIDs, nil
			},
		),
	}
}

// GetScheduleID returns the Temporal schedule ID for a given entrypoint.
// Callers that have the tenant UUID should use GetTenantScheduleID instead.
func GetScheduleID(tenantID, scriptName, scheduleName string) string {
	return GetTenantScheduleID("", tenantID, scriptName, scheduleName)
}

// GetTenantScheduleID returns the Temporal schedule ID for a given entrypoint.
// Default tenant keeps the legacy ID format; non-default tenants include both
// human-readable ID and stable UUID so GC survives tenant ID renames.
func GetTenantScheduleID(tenantUUID, tenantID, scriptName, scheduleName string) string {
	prefix := getScheduleIDPrefix(scriptName)
	return core.TenantScopedScheduleID(tenantUUID, tenantID, fmt.Sprintf("%s-%s", prefix, scheduleName))
}

func getScheduleIDPrefix(scriptName string) string {
	return fmt.Sprintf("%s_%s", scriptrt.EntrypointTypeSchedule, strings.TrimSuffix(scriptName, ".star"))
}
