// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package results

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	// ModuleName is the name of the results module
	ModuleName = "screentest_results"

	// ActivityNameParseAndStoreResults is the activity name for parsing and storing results
	ActivityNameParseAndStoreResults = "parse_and_store_results"
)

// ModuleConfig configures the results module
type ModuleConfig struct {
	// No configuration needed currently - reserved for future settings
}

// Validate validates the module configuration.
// Required by modules.ModuleConfig interface.
func (mc ModuleConfig) Validate() error {
	return nil
}

// ParentModule loads results whenever screentest's table is present, since
// screentest cannot run without it. results cannot import screentest, so the
// name is spelled out.
func (ModuleConfig) ParentModule() string {
	return "screentest"
}

// Module is the screentest results module
type Module struct {
	config     ModuleConfig // Reserved for future configuration options
	store      *Store
	activities *Activities
	logger     *slog.Logger

	// Activity function for use in workflows
	parseAndStoreResultsFn temporalutil.ExecuteActivityFunc[ParseAndStoreResultsArgs, ParseAndStoreResultsResult]
}

// NewModule creates a new results module.
//
// parserMetrics and storeMetrics come from the caller, which builds them with
// the tenant's datacenter label; passing nil for either is acceptable and
// disables the corresponding metric recording (the receivers are nil-safe).
func NewModule(
	config ModuleConfig,
	pool *pgxpool.Pool,
	logger *slog.Logger,
	w worker.Worker,
	parserMetrics *ParserMetrics,
	storeMetrics *StoreMetrics,
) (*Module, error) {
	store := NewStore(pool, storeMetrics)
	activities := NewActivities(store, logger, parserMetrics)

	m := &Module{
		config:     config,
		store:      store,
		activities: activities,
		logger:     logger,
	}

	// Register activity with Temporal worker
	m.parseAndStoreResultsFn = temporalutil.RegisterActivity(
		w,
		ModuleName,
		ActivityNameParseAndStoreResults,
		activities.ParseAndStoreResultsActivity,
		temporalutil.DefaultFastTimeout,
	)

	return m, nil
}

// Store returns the underlying store for direct access when needed
func (m *Module) Store() *Store {
	return m.store
}

// Doc returns the module documentation
func (m *Module) Doc() string {
	return "Screentest results parsing and storage module"
}

// ToStarDict implements scriptrt.Module. results has no Starlark-facing
// surface of its own: its behavior is re-exposed under the screentest
// module name via parse_results/reparse_results.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{}
}

// ParseAndStoreResults is the workflow function for parsing and storing results
// This is called from Starlark scripts via the screentest module
func (m *Module) ParseAndStoreResults(ctx workflow.Context, args ParseAndStoreResultsArgs) (*ParseAndStoreResultsResult, error) {
	result, err := m.parseAndStoreResultsFn(ctx, args).Get(ctx)
	if err != nil {
		// Activity failed - propagate error to fail the workflow
		logger := workflow.GetLogger(ctx)
		logger.Error("parse_and_store_results activity failed",
			"run_id", args.RunID,
			"error", err)
		return nil, err
	}

	return result, nil
}

// Attrs implements the StarStruct interface for ParseAndStoreResultsResult
func (r *ParseAndStoreResultsResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"summary_id":        scriptrt.MakeStarValue("Database ID of the stored summary", r.SummaryID),
		"is_overall_passed": scriptrt.MakeStarValue("Whether the screen test passed overall", r.IsOverallPassed),
		"failed_hostnames":  scriptrt.MakeStarValue("List of hostnames whose per-host status was FAILED", r.FailedHostnames),
		"failed_tests":      scriptrt.MakeStarValue("List of test names that failed", r.FailedTests),
		"total_test_count":  scriptrt.MakeStarValue("Total number of tests in the run", r.TotalTestCount),
		"passed_test_count": scriptrt.MakeStarValue("Number of passed tests", r.PassedTestCount),
		"failed_test_count": scriptrt.MakeStarValue("Number of failed tests", r.FailedTestCount),
	}
}
