// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package validation

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"go.temporal.io/sdk/workflow"
)

const (
	validationModuleName             = "validation"
	aggregateResultsToFileMethodName = "aggregate_results_to_file"
)

// ModuleConfig takes no settings, since the insights module holds the
// validation settings. Its form lets the wizard turn validation on.
//
//moduleforms:title Validation
//moduleforms:summary Aggregates node validation results into a report file
type ModuleConfig struct{}

type Module struct {
	aggregateResultsToFileFn temporalutil.ExecuteActivityFunc[aggregateResultsToFileArgs, aggregateResultsToFileResult]

	config *ModuleConfig
}

func (mc ModuleConfig) Validate() error {
	return nil
}

// Dependencies makes onboarding turn on objectstore with validation, since
// aggregate_results_to_file is registered only when objectstore is loaded.
func (mc ModuleConfig) Dependencies() []string {
	return []string{"objectstore"}
}

func (m *Module) Doc() string {
	return "This module provides utilities for interacting with node validation workflows and results."
}

func NewModule(mc *ModuleConfig, w worker.Worker, objectstore *objectstore.Module, logger *slog.Logger) (*Module, error) {
	if w == nil {
		return nil, errors.New("worker is required")
	}

	if err := mc.Validate(); err != nil {
		return nil, fmt.Errorf("invalid module config: %w", err)
	}

	m := &Module{
		config: mc,
	}

	if objectstore != nil {
		ba := validationActivities{
			objectstore: objectstore,
		}
		m.aggregateResultsToFileFn = temporalutil.RegisterActivity(w, validationModuleName, aggregateResultsToFileMethodName, ba.aggregateResultsToFile, temporalutil.DefaultFastTimeout)
	}

	return m, nil
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("Aggregated node validation results.", &AggregatedResults{}),
	}
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		aggregateResultsToFileMethodName: scriptrt.MakeStarFn(
			"Aggregate results from a list of node validation result files into a single file.",
			[]scriptrt.Param{
				{Name: "src_files", Doc: "Array of validation result files to aggregate."},
				{Name: "results_dir", Doc: "Directory to store the aggregated results under (e.g. snst or mnst)."},
				{Name: "workflow_url", Doc: "A reference to the workflow that was run. Usually the result of temporal.url()."},
				{Name: "target", Doc: "The target we are aggregating results for."},
				{Name: "members", Doc: "The members we are aggregating results for."},
			},
			[]scriptrt.Return{
				{Name: "results", Doc: "The aggregated results."},
			},
			m.aggregateResultsToFile,
		),
	}
}

func (m *Module) aggregateResultsToFile(ctx workflow.Context, srcFiles []*scriptrt.File, resultsDir string, workflow string, target string, members []string) (*AggregatedResults, error) {
	if m.aggregateResultsToFileFn == nil {
		return nil, errors.New("validation module not fully initialized - missing required dependencies")
	}
	results, err := m.aggregateResultsToFileFn(ctx, aggregateResultsToFileArgs{
		ResultsDir: resultsDir,
		SrcFiles:   srcFiles,
		Workflow:   workflow,
		Target:     target,
		Members:    members,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to execute activity: %w", err)
	}
	return results.AggregatedResults, nil
}
