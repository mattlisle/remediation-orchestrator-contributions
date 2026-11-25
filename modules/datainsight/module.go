// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package datainsight

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	LakehouseSyncScheduleID   = "schedule_lakehouse_sync"
	LakehouseSyncWorkflowName = "datainsight/lakehouse_sync"

	lakehouseSyncCron     = "0 1 * * *" // 1am daily
	lakehouseSyncTimeZone = "America/Los_Angeles"
)

// lakehouseSyncTimeout sets generous bounds: per-table snapshotTimeout caps
// each table at 5min, so a single attempt has room for ~36 tables in the
// worst case. ScheduleToClose is set to bleed off well before the next
// daily 01:00 PT tick so a stuck sync can't pile up on tomorrow's run.
var lakehouseSyncTimeout = temporalutil.Timeout{
	StartToClose:    3 * time.Hour,
	ScheduleToClose: 12 * time.Hour,
}

// lakehouseSyncRetryPolicy is tuned for a heavy, daily, non-time-sensitive
// activity: long backoff to avoid hammering Databricks or PG on transient
// failure, capped attempts so a persistent breakage stops retrying within
// the day instead of spinning until ScheduleToClose.
var lakehouseSyncRetryPolicy = &temporal.RetryPolicy{
	InitialInterval:    1 * time.Minute,
	BackoffCoefficient: 2.0,
	MaximumInterval:    30 * time.Minute,
	MaximumAttempts:    5,
}

// Module schedules snapshots of configured PostgreSQL tables to Databricks.
type Module struct {
	logger          *slog.Logger
	pool            *pgxpool.Pool
	cfg             *ModuleConfig
	lakehouseSyncFn temporalutil.ExecuteActivityFunc[lakehouseSyncArgs, lakehouseSyncResult]
}

// NewModule creates a new datainsight module
func NewModule(
	mc *ModuleConfig,
	w worker.Worker,
	pool *pgxpool.Pool,
	logger *slog.Logger,
) (*Module, error) {
	mc.InitDefaults()
	if err := mc.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config in datainsight module: %w", err)
	}

	mod := &Module{
		logger: logger,
		pool:   pool,
		cfg:    mc,
	}

	// Lakehouse sync activity + workflow are only registered when Databricks is
	// configured. ScheduleSpecs also skips the schedule in that case.
	if mc.DatabricksHTTPPath != "" && mc.DatabricksPAT != "" && mc.ZerobusEndpoint != "" {
		mod.lakehouseSyncFn = temporalutil.RegisterActivity(
			w,
			"datainsight",
			"lakehouse_sync",
			mod.lakehouseSyncActivity,
			lakehouseSyncTimeout,
			temporalutil.WithActivityRetryPolicy(lakehouseSyncRetryPolicy),
		)
		w.RegisterWorkflow(LakehouseSyncWorkflowName, mod.lakehouseSyncWorkflow)
	}

	logger.Info("datainsight module initialized successfully")
	return mod, nil
}

// Doc describes the module
func (mod *Module) Doc() string {
	return "The datainsight module schedules snapshots of configured PostgreSQL tables to Databricks Delta tables."
}

// ToStarDict exposes module functions to Starlark scripts
func (mod *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		// Future: Add Starlark functions here if needed
	}
}

func (mod *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	var specs []client.ScheduleOptions

	// Temporal schedule guarantees single-instance execution across all
	// Remediation Orchestrator pods (vs. a per-pod goroutine).
	if mod.cfg.DatabricksHTTPPath != "" && mod.cfg.DatabricksPAT != "" && mod.cfg.ZerobusEndpoint != "" {
		specs = append(specs, client.ScheduleOptions{
			ID: LakehouseSyncScheduleID,
			Spec: client.ScheduleSpec{
				CronExpressions: []string{lakehouseSyncCron},
				TimeZoneName:    lakehouseSyncTimeZone,
			},
			Action: &client.ScheduleWorkflowAction{
				ID:        LakehouseSyncScheduleID,
				Workflow:  LakehouseSyncWorkflowName,
				TaskQueue: taskQueue,
			},
		})
	}

	return specs
}

// lakehouseSyncWorkflow invokes the activity once per schedule tick. Workflow
// stays thin since Temporal workflows must be deterministic (all I/O lives in
// the activity).
func (mod *Module) lakehouseSyncWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("lakehouse sync workflow: starting")

	if _, err := mod.lakehouseSyncFn(ctx, lakehouseSyncArgs{}).Get(ctx); err != nil {
		logger.Error("lakehouse sync workflow: activity failed", "error", err)
		return fmt.Errorf("lakehouse sync activity: %w", err)
	}

	logger.Info("lakehouse sync workflow: done")
	return nil
}
