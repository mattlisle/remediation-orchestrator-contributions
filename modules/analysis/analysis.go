// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package analysis

import (
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/causalgraph"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const defaultLogsPromptTemplate = `Analyze the following GPU compute machine failure logs and recommendations to provide guidance for datacenter providers. Your response should:

	1. Classify the severity (Critical/High/Medium/Low)
	2. Provide a single, clear paragraph explaining:
	- What specific hardware or infrastructure components to investigate
	- Why these components are likely involved
	%s
	3. %s

	When analyzing, focus on hardware-level issues, infrastructure patterns, and GPU-specific error codes (XIDs) if present.

	Original slurm healthcheck failure reason:

	%s

	Recommendations:

	%s`

// ModuleConfig contains the configuration for the analysis module
//
//moduleforms:title Analysis
//moduleforms:summary LLM summaries of node failure logs and breakfix history
type ModuleConfig struct {
	// LogsPromptTemplate replaces the built-in prompt for log analysis. A
	// multi-line template has no form field, so it stays in raw TOML.
	LogsPromptTemplate string `toml:"logs_prompt_template" form:"-"`
	// DefaultCapability is the llm capability analysis requests use. The
	// default is standard.
	DefaultCapability string `toml:"default_capability"`
	// DefaultModel is the model analysis requests try first. Leave it blank
	// to use the capability's model ladder.
	DefaultModel string `toml:"default_model"`
}

// Dependencies lets onboarding reject an analysis table without llm, which
// NewModule needs for every analysis.
func (ModuleConfig) Dependencies() []string {
	return []string{"llm"}
}

// Validate ensures the configuration is valid
func (mc ModuleConfig) Validate() error {
	return nil
}

// WithDefaults returns a new ModuleConfig with default values set for empty fields
func (mc ModuleConfig) WithDefaults() ModuleConfig {
	cfg := mc

	if cfg.LogsPromptTemplate == "" {
		cfg.LogsPromptTemplate = defaultLogsPromptTemplate
	}
	if cfg.DefaultCapability == "" {
		cfg.DefaultCapability = "standard"
	}

	return cfg
}

// Module is the main struct for the analysis module
type Module struct {
	llm                      *llm.Module
	config                   ModuleConfig
	causalGraphBuilder       *causalgraph.Builder
	dbPool                   *pgxpool.Pool
	analyzeLogs              temporalutil.ExecuteActivityFunc[analyzeLogsArgs, analyzeLogsResult]
	nodeWorkflowHistory      temporalutil.ExecuteActivityFunc[nodeWorkflowHistoryArgs, nodeWorkflowHistoryResult]
	queryWorkflowCausalGraph temporalutil.ExecuteActivityFunc[queryWorkflowCausalGraphArgs, queryWorkflowCausalGraphResult]
	nodeBreakfixChronology   temporalutil.ExecuteActivityFunc[nodeBreakfixChronologyArgs, nodeBreakfixChronologyResult]
}

type ModuleOption func(*Module)

func WithCausalGraphBuilder(builder *causalgraph.Builder) ModuleOption {
	return func(mod *Module) {
		mod.causalGraphBuilder = builder
	}
}

func WithDBPool(pool *pgxpool.Pool) ModuleOption {
	return func(mod *Module) {
		mod.dbPool = pool
	}
}

// NewModule creates a new analysis module
func NewModule(config ModuleConfig, llm *llm.Module, _ *scriptrt.Runtime, _ *slog.Logger, w worker.Worker, options ...ModuleOption) (*Module, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	config = config.WithDefaults()

	m := &Module{
		llm:    llm,
		config: config,
	}
	for _, option := range options {
		option(m)
	}

	m.analyzeLogs = temporalutil.RegisterActivity(w, "analysis", "analyze_logs", m.analyzeLogsActivity, temporalutil.DefaultFastTimeout)
	m.nodeWorkflowHistory = temporalutil.RegisterActivity(w, "analysis", "summarize_node_workflow_history", m.summarizeNodeWorkflowHistoryActivity, temporalutil.DefaultSlowTimeout)
	m.queryWorkflowCausalGraph = temporalutil.RegisterActivity(w, "analysis", "query_workflow_causal_graph", m.queryWorkflowCausalGraphActivity, temporalutil.DefaultSlowTimeout)
	m.nodeBreakfixChronology = temporalutil.RegisterActivity(w, "analysis", "query_node_breakfix_chronology", m.queryNodeBreakfixChronologyActivity, temporalutil.DefaultSlowTimeout)

	return m, nil
}

// ToStarDict implements the scriptrt.Module interface
func (mod *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"analyze_logs": scriptrt.MakeStarFn(
			"Analyze logs using LLM to provide insights for datacenter providers.",
			[]scriptrt.Param{
				{Name: "recommendations", Doc: "Collected recommendations from system analysis"},
				{Name: "drain_reason", Doc: "Optional. The original reason for the node being drained", Optional: true, Default: ""},
				{Name: "known_issue_owner", Doc: "Optional. The owner of the known issue; leave empty if unknown.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "analysis", Doc: "The LLM's analysis and recommendations"},
			},
			func(wctx workflow.Context, recommendations, drainReason, knownIssueOwner string) (string, error) {
				result, err := mod.analyzeLogs(wctx, analyzeLogsArgs{
					DrainReason:     drainReason,
					Recommendations: recommendations,
					KnownIssueOwner: knownIssueOwner,
				}).Get(wctx)
				if err != nil {
					return "", err
				}
				return result.Analysis, nil
			},
		),
		"summarize_node_workflow_history": scriptrt.MakeStarFn(
			"Summarize recent causal workflow signals for a node into a recidivism-agent brief.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node hostname to summarize."},
				{Name: "limit", Doc: "Optional. Maximum number of workflows to summarize.", Optional: true, Default: defaultNodeWorkflowHistoryLimit},
				{Name: "lookback_days", Doc: "Optional. Look back this many days in node history.", Optional: true, Default: defaultNodeWorkflowHistoryLookbackDays},
				{Name: "include_current", Doc: "Optional. Include the current workflow first when called from a workflow.", Optional: true, Default: true},
				{Name: "show_evidence", Doc: "Optional. Include LLM input packets used to produce the summary.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "summary", Doc: "Dict containing an agent brief, ticket text, and per-workflow signals."},
			},
			func(wctx workflow.Context, nodeID string, limit, lookbackDays int, includeCurrent, showEvidence bool) (map[string]any, error) {
				args := nodeWorkflowHistoryArgs{
					NodeID:         nodeID,
					Limit:          limit,
					LookbackDays:   lookbackDays,
					IncludeCurrent: includeCurrent,
					ShowEvidence:   showEvidence,
					Now:            workflow.Now(wctx),
				}
				args.CurrentWorkflowID, args.CurrentRunID = currentWorkflowExecution(wctx, includeCurrent)
				result, err := mod.nodeWorkflowHistory(wctx, args).Get(wctx)
				if err != nil {
					return nil, err
				}
				return result.Summary, nil
			},
		),
		"query_workflow_causal_graph": scriptrt.MakeStarFn(
			"Query deterministic causal graph views for recent node workflows.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node hostname to inspect."},
				{Name: "view", Doc: "Optional. One of index, graph_brief, failure_evidence, resolution_evidence, symptom_clusters.", Optional: true, Default: queryWorkflowCausalGraphViewIndex},
				{Name: "limit", Doc: "Optional. Maximum number of workflows to inspect.", Optional: true, Default: defaultNodeWorkflowHistoryLimit},
				{Name: "lookback_days", Doc: "Optional. Look back this many days in node history.", Optional: true, Default: defaultNodeWorkflowHistoryLookbackDays},
				{Name: "include_current", Doc: "Optional. Include the current workflow first when called from a workflow.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Dict containing deterministic causal graph query results."},
			},
			func(wctx workflow.Context, nodeID, view string, limit, lookbackDays int, includeCurrent bool) (map[string]any, error) {
				args := queryWorkflowCausalGraphArgs{
					NodeID:         nodeID,
					View:           view,
					Limit:          limit,
					LookbackDays:   lookbackDays,
					IncludeCurrent: includeCurrent,
					Now:            workflow.Now(wctx),
				}
				args.CurrentWorkflowID, args.CurrentRunID = currentWorkflowExecution(wctx, includeCurrent)
				result, err := mod.queryWorkflowCausalGraph(wctx, args).Get(wctx)
				if err != nil {
					return nil, err
				}
				return result.Result, nil
			},
		),
		"query_node_breakfix_chronology": scriptrt.MakeStarFn(
			"Query node_history ENTERED_BREAKFIX and EXITED_BREAKFIX chronology for a node.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node hostname to inspect."},
				{Name: "limit", Doc: "Optional. Maximum number of breakfix entries to inspect.", Optional: true, Default: defaultNodeWorkflowHistoryLimit},
				{Name: "lookback_days", Doc: "Optional. Look back this many days in node history.", Optional: true, Default: defaultNodeWorkflowHistoryLookbackDays},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Dict containing node breakfix entry/exit chronology."},
			},
			func(wctx workflow.Context, nodeID string, limit, lookbackDays int) (map[string]any, error) {
				result, err := mod.nodeBreakfixChronology(wctx, nodeBreakfixChronologyArgs{
					NodeID:       nodeID,
					Limit:        limit,
					LookbackDays: lookbackDays,
					Now:          workflow.Now(wctx),
				}).Get(wctx)
				if err != nil {
					return nil, err
				}
				return result.Result, nil
			},
		),
	}
}

func currentWorkflowExecution(wctx workflow.Context, includeCurrent bool) (string, string) {
	if !includeCurrent {
		return "", ""
	}
	wfInfo := workflow.GetInfo(wctx)
	return wfInfo.WorkflowExecution.ID, wfInfo.WorkflowExecution.RunID
}

func (mod *Module) Doc() string {
	return "This module provides LLM-backed log analysis, node workflow summaries, deterministic causal graph query views, and node breakfix chronology."
}

type (
	analyzeLogsArgs struct {
		DrainReason     string
		Recommendations string
		KnownIssueOwner string
	}
	analyzeLogsResult struct {
		Analysis string
	}
	causalWorkflowSignalArgs struct {
		WorkflowRunID int64
		WorkflowID    string
		RunID         string
		ShowEvidence  bool
	}
	causalWorkflowSignalResult struct {
		Signal map[string]any
	}
)
