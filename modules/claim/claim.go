// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package claim

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dpurecovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ModuleName                   = "claim"
	scheduledCleanupWorkflowName = "claim_cleanup"
	cleanupScheduleID            = "schedule_claim_cleanup"
	cleanupIntervalMinutes       = 5
)

// ModuleConfig holds the configuration for the claim module.
//
//moduleforms:title Claim
//moduleforms:summary Limits how many workflows hold a resource at once
type ModuleConfig struct {
	// EnableDurableClaims lets workflows take durable claims and complete DPU
	// recovery under them. It is off by default until verified completion and
	// operator recovery are available.
	EnableDurableClaims bool `toml:"enable_durable_claims"`
}

// Validate checks if the configuration is valid.
func (c ModuleConfig) Validate() error { return nil }

// Module provides resource allocation/claim functionality
type Module struct {
	pool   *pgxpool.Pool
	config *ModuleConfig
	logger *slog.Logger
	worker worker.Worker

	// Activity functions
	upToFn                   temporalutil.ExecuteActivityFunc[upToArgs, upToResult]
	releaseFn                temporalutil.ExecuteActivityFunc[releaseArgs, releaseResult]
	listClaimsFn             temporalutil.ExecuteActivityFunc[listClaimsArgs, listClaimsResult]
	checkWorkflowIsRunningFn temporalutil.ExecuteActivityFunc[checkWorkflowIsRunningArgs, checkWorkflowIsRunningResult]
	releaseClaimFn           temporalutil.ExecuteActivityFunc[releaseClaimArgs, releaseClaimResult]
	completeDpuRecoveryFn    temporalutil.ExecuteActivityFunc[completeDpuRecoveryArgs, completeDpuRecoveryResult]
}

// New creates a new claim module
func New(cfg *ModuleConfig, w worker.Worker, pool *pgxpool.Pool, logger *slog.Logger) (*Module, error) {
	if cfg == nil {
		return nil, errors.New("claim module config is nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("claim module config: %w", err)
	}
	if cfg.EnableDurableClaims && pool == nil {
		return nil, errors.New("durable claims require a database pool")
	}
	m := &Module{
		pool:   pool,
		config: cfg,
		worker: w,
		logger: logger.With("module", ModuleName),
	}

	m.upToFn = temporalutil.RegisterActivity(w, ModuleName, "up_to", m.upToActivity, temporalutil.DefaultFastTimeout)
	m.releaseFn = temporalutil.RegisterActivity(w, ModuleName, "release", m.releaseActivity, temporalutil.DefaultFastTimeout)
	m.listClaimsFn = temporalutil.RegisterActivity(w, ModuleName, "list_claims", m.listClaimsActivity, temporalutil.DefaultFastTimeout)
	m.checkWorkflowIsRunningFn = temporalutil.RegisterActivity(w, ModuleName, "check_workflow_is_running", m.checkWorkflowIsRunningActivity, temporalutil.DefaultFastTimeout)
	m.releaseClaimFn = temporalutil.RegisterActivity(w, ModuleName, "release_claim", m.releaseClaimActivity, temporalutil.DefaultFastTimeout)

	m.completeDpuRecoveryFn = temporalutil.RegisterActivity(w, ModuleName, "complete_dpu_recovery", m.completeDpuRecoveryActivity, temporalutil.DefaultFastTimeout, temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 3, InitialInterval: time.Second}))

	// Schedule created by moduleloader via ScheduleSpecs.
	w.RegisterWorkflow(scheduledCleanupWorkflowName, m.scheduledCleanupWorkflow)

	return m, nil
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	return []client.ScheduleOptions{{
		ID: cleanupScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: cleanupIntervalMinutes * time.Minute}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        cleanupScheduleID,
			Workflow:  scheduledCleanupWorkflowName,
			TaskQueue: taskQueue,
		},
	}}
}

// scheduledCleanupWorkflow runs periodically to clean up orphaned allocations
func (m *Module) scheduledCleanupWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting claim cleanup workflow")

	// 1. List this tenant's claims
	listResult, err := m.listClaimsFn(ctx, listClaimsArgs{Limit: 1000}).Get(ctx)
	if err != nil {
		logger.Error("Failed to list claims", "error", err)
		return err
	}

	logger.Info("Found claims to check", "count", len(listResult.Claims))

	orphanedCount := 0
	checkErrors := 0
	releaseErrors := 0

	// 2. Check each workflow individually to see if it's still running
	for _, claim := range listResult.Claims {
		checkResult, err := m.checkWorkflowIsRunningFn(ctx, checkWorkflowIsRunningArgs{
			WorkflowID: claim.WorkflowID,
			RunID:      claim.RunID,
		}).Get(ctx)
		if err != nil {
			logger.Warn("Failed to check if workflow is running",
				"workflow_id", claim.WorkflowID,
				"run_id", claim.RunID,
				"error", err)
			checkErrors++
			continue
		}

		// 3. Release claims for workflows that are no longer running
		if !checkResult.IsRunning {
			releaseResult, err := m.releaseClaimFn(ctx, releaseClaimArgs{
				ClaimID: claim.ID,
			}).Get(ctx)
			if err != nil {
				logger.Error("Failed to release orphaned claim",
					"claim_id", claim.ID,
					"workflow_id", claim.WorkflowID,
					"run_id", claim.RunID,
					"error", err)
				releaseErrors++
				continue
			}

			if releaseResult.Released {
				orphanedCount++
				logger.Info("Released orphaned claim",
					"claim_id", claim.ID,
					"workflow_id", claim.WorkflowID,
					"run_id", claim.RunID)
			}
		}
	}

	logger.Info("Cleanup completed",
		"total_checked", len(listResult.Claims),
		"orphaned_cleaned", orphanedCount,
		"check_errors", checkErrors,
		"release_errors", releaseErrors)

	return nil
}

// Doc returns module documentation
func (m *Module) Doc() string {
	return "Tenant-scoped resource claim management. Counter claims have automatic cleanup; opt-in durable claims remain held until verified completion."
}

// StarTypes exposes the recovery result type to Starlark so workflows can pass
// the NICo monitor's typed evidence to complete_dpu_recovery before releasing
// a durable host claim.
func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{scriptrt.MakeStarType("Verified DPU recovery or escalation", &dpurecovery.Result{})}
}

// ToStarDict returns the Starlark API for this module
func (m *Module) ToStarDict() scriptrt.StarDict {
	dict := scriptrt.StarDict{
		"up_to": scriptrt.MakeStarFn(
			"Claim one resource below the pool limit. Optional caller-supplied durable policy requires limit=1 and an exclusive stable pool per resource; failed workflows retain ownership. Completion requires typed verified evidence from the NICo recovery monitor. "+
				"Examples: claim.up_to(5, pool=\"repairs\"); claim.up_to(1, pool=\"nico-host/\" + host_machine_id, retain_on_failure=True, identity=data_hall + \"/\" + site_id, incident_key=incident_key, max_attempts=2, attempt_window=\"1h\", cooldown=\"10m\"). "+
				"Durable mode requires enable_durable_claims; identity and policy are immutable for an existing pool. A denial raises an error so repair cannot continue without ownership.",
			[]scriptrt.Param{
				{Name: "limit", Doc: "Maximum number of resources that can be claimed (i.e., claim succeeds if current claims < limit)"},
				{Name: "pool", Doc: "Stable resource namespace, e.g. nico-host/<machine-id>; all repair types must share it.", Optional: true, Default: "default"},
				{Name: "retain_on_failure", Doc: "Opt into durable, owner-only claims that cleanup never releases.", Optional: true, Default: false},
				{Name: "identity", Doc: "Immutable authoritative resource identity, e.g. data hall and site.", Optional: true, Default: ""},
				{Name: "incident_key", Doc: "Stable incident key for idempotent retries.", Optional: true, Default: ""},
				{Name: "max_attempts", Doc: "Positive attempt budget in the fixed window.", Optional: true, Default: 0},
				{Name: "attempt_window", Doc: "Positive Go duration for the attempt budget, e.g. 1h.", Optional: true, Default: ""},
				{Name: "cooldown", Doc: "Positive Go duration after verified owner completion, e.g. 10m.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "success", Doc: "Whether the claim was successful"},
			},
			func(ctx workflow.Context, limit int, pool string, retainOnFailure bool, identity, incidentKey string, maxAttempts int, attemptWindow, cooldown string) (bool, error) {
				if pool == "" {
					pool = "default"
				}
				args := upToArgs{Limit: limit, Pool: pool}
				if retainOnFailure {
					policy, err := parseClaimPolicy(maxAttempts, attemptWindow, cooldown)
					if err != nil {
						return false, err
					}
					args.Durable = &durableClaimArgs{Identity: identity, IncidentKey: incidentKey, Policy: policy}
				} else if identity != "" || incidentKey != "" || maxAttempts != 0 || attemptWindow != "" || cooldown != "" {
					return false, errors.New("durable policy requires retain_on_failure=True")
				}
				result, err := m.upToFn(ctx, args).Get(ctx)
				if err != nil {
					return false, err
				}
				return result.Success, nil
			},
		),
	}
	m.addDpuCompletionBinding(dict)
	return dict
}

// CleanupWorkflow implements the cleanup interface for when workflows complete
func (m *Module) CleanupWorkflow(ctx workflow.Context) error {
	if ctx == nil {
		return nil
	}

	info := workflow.GetInfo(ctx)

	// do not run for existing workflows
	v := workflow.GetVersion(ctx, "cleanup-workflow", workflow.DefaultVersion, 1)
	if v == workflow.DefaultVersion {
		return nil
	}

	// Release all allocations for this workflow
	_, err := m.releaseFn(ctx, releaseArgs{
		WorkflowID: info.WorkflowExecution.ID,
		RunID:      info.WorkflowExecution.RunID,
	}).Get(ctx)

	return err
}
