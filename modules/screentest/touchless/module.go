// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package touchless exposes the orchestration primitives that drive a
// spec-defined screen test pipeline.
//
// The layering is deliberate. A pure-data spec describes the pipeline's shape;
// a thin Starlark engine sequences the primitives; each primitive is a pure
// planner paired with a thin executor over capability interfaces. Mechanics
// live here in Go where they can be unit tested, so the engine holds no set
// math, no loops over nodes, and no recording.
//
// Every primitive is tick-incremental. A tick reads recorded state, acts on
// what is due, and exits; no workflow holds a poll-to-terminal loop, and no
// state is carried in workflow memory between ticks. That shape is what keeps
// a workflow history bounded regardless of how long a phase takes or how many
// racks it spans.
//
// The substrate vocabulary: evidence is the per-test statuses (dispositions
// are decided over it); a story is the projection's last transition claim
// (it thins restatements only, never decides); a snapshot is the fold's
// per-phase verdict; participation is run-history nomination
package touchless

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Module is the Starlark-facing touchless module: capability access is
// injected, so primitives drive against fakes or a simulator without
// knowing which. A run's scope and the spec's bindings aren't known
// until begin_tick, so build assembles capabilities there, not here
type Module struct {
	build func(*pipelineSpec, pipeline.ResolvedScope) (Deps, error)
	// platform picks which registry entry parses a resolved spec's platform block
	platform string
}

// New returns a module that answers every tick with the given capabilities,
// ignoring the resolved spec and the run's scope, for driving primitives
// against fakes directly; its specs parse as Slurm-wired
func New(deps Deps) *Module {
	return &Module{platform: PlatformSlurm, build: func(*pipelineSpec, pipeline.ResolvedScope) (Deps, error) {
		return deps, nil
	}}
}

// Doc implements scriptrt.Module
func (m *Module) Doc() string {
	return "Orchestration primitives for spec-defined screen test pipelines. Each primitive is " +
		"tick-incremental: it reads recorded evidence and live cluster state, acts on what is " +
		"due, and returns; nothing is carried in workflow memory between ticks."
}

// StarTypes registers every type a primitive returns.
//
// A return type that implements Attrs() but is missing from this list compiles
// cleanly and then fails at runtime when the engine first touches it, so the
// list is pinned by a test against the package's Attrs() implementors
func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A loaded, validated pipeline spec", &pipelineSpec{}),
		scriptrt.MakeStarType("Discovered nodes for a phase, classified by launchability", &DiscoverResult{}),
		scriptrt.MakeStarType("Placement reconciliation outcome for a phase", &ReconcileResult{}),
		scriptrt.MakeStarType("Readiness gate outcome for a phase", &SelectResult{}),
		scriptrt.MakeStarType("One phase's outcome for one tick", &PhaseOutcome{}),
		scriptrt.MakeStarType("The tick's one snapshot of the operator-set and recorded world", &TickContext{}),
		scriptrt.MakeStarType("One primitive's notification conditions, bound for the tick's flush", &ConditionSet{}),
		scriptrt.MakeStarType("Notification flush outcome for a tick", &FlushResult{}),
		scriptrt.MakeStarType("One tick's whole pass over a spec's phases", &PipelineRunResult{}),
	}
}

// PipelinePhaseErrors is one phase's reconcile/execute effect failures for
// one tick, carried as data rather than raised so a bad phase never drops
// the flush the rest of the tick's phases earned
type PipelinePhaseErrors struct {
	Phase           pipeline.PhaseType
	ReconcileErrors []string
	ExecuteErrors   []string
}

// PipelineRunResult is what run_pipeline returns: every phase's effect
// failures plus the tick's one notification flush
type PipelineRunResult struct {
	PhaseErrors []PipelinePhaseErrors
	// Flush is always set: a dry tick has no run id to send under, and
	// flush_notifications answers that case with an empty result rather than
	// leaving this nil
	Flush *FlushResult
}

func (r *PipelineRunResult) Attrs() scriptrt.StarDict {
	var out PipelineRunResult
	if r != nil {
		out = *r
	}
	reconcileErrors := map[string][]string{}
	executeErrors := map[string][]string{}
	for _, phase := range out.PhaseErrors {
		if len(phase.ReconcileErrors) > 0 {
			reconcileErrors[string(phase.Phase)] = phase.ReconcileErrors
		}
		if len(phase.ExecuteErrors) > 0 {
			executeErrors[string(phase.Phase)] = phase.ExecuteErrors
		}
	}
	return scriptrt.StarDict{
		"reconcile_errors": scriptrt.MakeStarValue("phase name to reconcile errors hit this tick; the next tick replans them", reconcileErrors),
		"execute_errors":   scriptrt.MakeStarValue("phase name to execute errors hit this tick; the next tick replans them", executeErrors),
		"flushed":          scriptrt.MakeStarValue("the tick's notification flush outcome", out.Flush),
	}
}

// runPipeline is touchless.run_pipeline's whole body: a pipeline script
// calls it whole
func (m *Module) runPipeline(ctx workflow.Context, spec *pipelineSpec, scope pipeline.ResolvedScope, dryRun bool) (*PipelineRunResult, error) {
	tick, err := m.beginTick(ctx, spec, scope, dryRun)
	if err != nil {
		return nil, err
	}

	result := &PipelineRunResult{}
	var conditions []*ConditionSet
	for _, phase := range spec.Phases {
		discovered, dconds, discoverErr := m.discoverAndClassify(ctx, tick, phase)
		if discoverErr != nil {
			return nil, discoverErr
		}
		selected, sconds, selectErr := m.selectReady(ctx, tick, phase, discovered)
		if selectErr != nil {
			return nil, selectErr
		}
		reconciled, rconds, reconcileErr := m.reconcilePlacement(ctx, tick, phase, discovered)
		if reconcileErr != nil {
			return nil, reconcileErr
		}
		outcome, oconds, executeErr := m.executeTestRounds(ctx, tick, phase, discovered, selected)
		if executeErr != nil {
			return nil, executeErr
		}
		for _, phaseConditions := range [][]NotificationCondition{dconds, sconds, rconds, oconds} {
			set, keyErr := newConditionSet(tick, phaseConditions)
			if keyErr != nil {
				return nil, keyErr
			}
			conditions = append(conditions, set)
		}
		if len(reconciled.Errors) > 0 || len(outcome.Errors) > 0 {
			result.PhaseErrors = append(result.PhaseErrors, PipelinePhaseErrors{
				Phase: phase.Name, ReconcileErrors: reconciled.Errors, ExecuteErrors: outcome.Errors,
			})
		}
	}

	flushed, flushErr := m.flushNotifications(ctx, tick, conditions)
	if flushErr != nil {
		return nil, flushErr
	}
	result.Flush = flushed
	return result, nil
}

// ToStarDict implements scriptrt.Module, exposing the primitives the
// Starlark engine sequences; conditions accumulate across the tick so
// flush_notifications is the one place raise/clear pairing happens
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"begin_tick": scriptrt.MakeStarFn(
			"The tick preamble and its one snapshot: resolves the pipeline from the registered workflow this run executes, verifies the assembly and the cluster's role contract, mints the tick's pipeline run id, then reads threshold overrides for every phase, launch stamps, and run participation. Later primitives take the returned handle.",
			[]scriptrt.Param{
				{Name: "spec", Doc: "The handle from touchless.resolve_spec."},
				{Name: "dry_run", Doc: "When true, mints no run id and plans without recording; a dry-run entrypoint must pass True.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "tick", Doc: "The tick context every later primitive takes."},
			},
			func(ctx workflow.Context, spec *pipelineSpec, dryRun bool) (*TickContext, error) {
				if spec == nil {
					return nil, fmt.Errorf("begin_tick: spec is required; pass the handle from touchless.resolve_spec")
				}
				scope, err := pipeline.ResolveRunningScope(ctx, spec.Name)
				if err != nil {
					return nil, fmt.Errorf("begin_tick: %w", err)
				}
				return m.beginTick(ctx, spec, scope, dryRun)
			},
		),
		"resolve_spec": scriptrt.MakeStarFn(
			"Parse and validate a pipeline spec, including its bindings section.",
			[]scriptrt.Param{
				{Name: "spec", Doc: "The pipeline spec dict: name, suites (one test dict each), phases, bindings."},
			},
			[]scriptrt.Return{
				{Name: "spec", Doc: "The loaded spec handle later primitives take."},
			},
			func(ctx workflow.Context, raw map[string]any) (*pipelineSpec, error) {
				return m.resolveSpec(raw)
			},
		),
		"discover_and_classify": scriptrt.MakeStarFn(
			"Discover the phase's cohort in its role and classify each node's launchability.",
			[]scriptrt.Param{
				{Name: "tick", Doc: "The handle from touchless.begin_tick."},
				{Name: "phase", Doc: "The phase name to discover for."},
			},
			[]scriptrt.Return{
				{Name: "discovered", Doc: "The classified cohort."},
				{Name: "conditions", Doc: "Notification conditions for the tick's flush."},
			},
			func(ctx workflow.Context, tick *TickContext, phase string) (*DiscoverResult, *ConditionSet, error) {
				if tick == nil {
					return nil, nil, fmt.Errorf("discover_and_classify: tick is required; pass the handle from touchless.begin_tick")
				}
				resolved, err := tick.spec.phaseByName(pipeline.PhaseType(phase))
				if err != nil {
					return nil, nil, err
				}
				discovered, conditions, err := m.discoverAndClassify(ctx, tick, resolved)
				if err != nil {
					return discovered, nil, err
				}
				set, err := newConditionSet(tick, conditions)
				return discovered, set, err
			},
		),
		"select_ready_nodes": scriptrt.MakeStarFn(
			"Judge each discovered group's readiness to launch the phase, accounting the prerequisite phase's evidence.",
			[]scriptrt.Param{
				{Name: "tick", Doc: "The handle from touchless.begin_tick."},
				{Name: "phase", Doc: "The phase name being gated."},
				{Name: "discovered", Doc: "The result of touchless.discover_and_classify for the same phase."},
			},
			[]scriptrt.Return{
				{Name: "selected", Doc: "Ready and withheld groups with their reasons."},
				{Name: "conditions", Doc: "Notification conditions for the tick's flush."},
			},
			func(ctx workflow.Context, tick *TickContext, phase string, discovered *DiscoverResult) (*SelectResult, *ConditionSet, error) {
				if tick == nil {
					return nil, nil, fmt.Errorf("select_ready_nodes: tick is required; pass the handle from touchless.begin_tick")
				}
				resolved, err := tick.spec.phaseByName(pipeline.PhaseType(phase))
				if err != nil {
					return nil, nil, err
				}
				selected, conditions, err := m.selectReady(ctx, tick, resolved, discovered)
				if err != nil {
					return selected, nil, err
				}
				set, err := newConditionSet(tick, conditions)
				return selected, set, err
			},
		),
		"reconcile_placement": scriptrt.MakeStarFn(
			"Correct placement drift for the phase: move back unambiguous strays, pull in routed nodes returned to no placement, replay interrupted deliveries, observe and hold the rest, lift the pipeline's own stale quiesces, and record exclusions. Dry-run is the tick's own, set once at begin_tick.",
			[]scriptrt.Param{
				{Name: "tick", Doc: "The handle from touchless.begin_tick."},
				{Name: "phase", Doc: "The phase name being reconciled."},
				{Name: "discovered", Doc: "The result of touchless.discover_and_classify for the same phase."},
			},
			[]scriptrt.Return{
				{Name: "reconciled", Doc: "Hostnames moved back and hostnames held elsewhere."},
				{Name: "conditions", Doc: "Notification conditions for the tick's flush."},
			},
			func(ctx workflow.Context, tick *TickContext, phase string, discovered *DiscoverResult) (*ReconcileResult, *ConditionSet, error) {
				if tick == nil {
					return nil, nil, fmt.Errorf("reconcile_placement: tick is required; pass the handle from touchless.begin_tick")
				}
				resolved, err := tick.spec.phaseByName(pipeline.PhaseType(phase))
				if err != nil {
					return nil, nil, err
				}
				reconciled, conditions, err := m.reconcilePlacement(ctx, tick, resolved, discovered)
				if err != nil {
					return reconciled, nil, err
				}
				set, err := newConditionSet(tick, conditions)
				return reconciled, set, err
			},
		),
		"execute_test_rounds": scriptrt.MakeStarFn(
			"Run one phase's tick over its gate-cleared groups: route settled evidence, launch due work, receipt the dispatches. Dry-run is the tick's own, set once at begin_tick.",
			[]scriptrt.Param{
				{Name: "tick", Doc: "The handle from touchless.begin_tick."},
				{Name: "phase", Doc: "The phase name to execute."},
				{Name: "discovered", Doc: "The result of touchless.discover_and_classify for the same phase."},
				{Name: "selected", Doc: "The result of touchless.select_ready_nodes for the same phase."},
			},
			[]scriptrt.Return{
				{Name: "outcome", Doc: "The phase's tick summary."},
				{Name: "conditions", Doc: "Notification conditions for the tick's flush."},
			},
			func(ctx workflow.Context, tick *TickContext, phase string, discovered *DiscoverResult, selected *SelectResult) (*PhaseOutcome, *ConditionSet, error) {
				if tick == nil {
					return nil, nil, fmt.Errorf("execute_test_rounds: tick is required; pass the handle from touchless.begin_tick")
				}
				resolved, err := tick.spec.phaseByName(pipeline.PhaseType(phase))
				if err != nil {
					return nil, nil, err
				}
				outcome, conditions, err := m.executeTestRounds(ctx, tick, resolved, discovered, selected)
				if err != nil {
					return outcome, nil, err
				}
				set, err := newConditionSet(tick, conditions)
				return outcome, set, err
			},
		),
		"flush_notifications": scriptrt.MakeStarFn(
			"Send the tick's accumulated notification conditions: a raise posts once per key, a keep leaves its standing key as it stands, and a standing key no primitive spoke for at a judged phase clears.",
			[]scriptrt.Param{
				{Name: "tick", Doc: "The handle from touchless.begin_tick."},
				{Name: "conditions", Doc: "The condition sets returned by this tick's primitives."},
			},
			[]scriptrt.Return{
				{Name: "flushed", Doc: "Keys raised and cleared, and any send failures in errors; whether to continue past them is the script's choice."},
			},
			func(ctx workflow.Context, tick *TickContext, sets []*ConditionSet) (*FlushResult, error) {
				return m.flushNotifications(ctx, tick, sets)
			},
		),
		"run_pipeline": scriptrt.MakeStarFn(
			"Sequence one tick's whole pass over the spec's phases, under the registered workflow this run executes: begin_tick, then each phase's discover_and_classify, select_ready_nodes, reconcile_placement, and execute_test_rounds in spec order, then the flush every phase's conditions earned. Reconcile and execute errors travel in the result rather than aborting the tick.",
			[]scriptrt.Param{
				{Name: "spec", Doc: "The pipeline spec dict: name, suites (one test dict each), phases, bindings."},
				{Name: "dry_run", Doc: "When true, mints no run id and plans without recording; the flush still runs but a dry tick has nothing to send. A dry-run entrypoint must pass True.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "This tick's per-phase effect errors and notification flush outcome."},
			},
			func(ctx workflow.Context, raw map[string]any, dryRun bool) (*PipelineRunResult, error) {
				spec, err := m.resolveSpec(raw)
				if err != nil {
					return nil, err
				}
				scope, err := pipeline.ResolveRunningScope(ctx, spec.Name)
				if err != nil {
					return nil, fmt.Errorf("run_pipeline: %w", err)
				}
				return m.runPipeline(ctx, spec, scope, dryRun)
			},
		),
	}
}
