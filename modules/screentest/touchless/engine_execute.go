// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Every loop over nodes and every decision stays in Go where a table test can pin it
package touchless

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// engine-minted labels that are not group names; each carries the marker, so
// no real group can shadow one and mis-key its conditions and roll-up
const (
	batchWithheld     = engineLabelMarker + "withheld"
	batchUnlaunchable = engineLabelMarker + "unlaunchable"
)

// reservedBatchLabel reports whether label is one of the engine-minted
// labels rather than a real group name
func reservedBatchLabel(label string) bool {
	return label == batchWithheld || label == batchUnlaunchable
}

// groupBatch is one isolation unit of the tick's plan: the batch boundary is
// the isolation boundary, so one group's failure quarantines that group and
// every other group still runs this tick
type groupBatch struct {
	// label is the batch's identity — a group name, a pair label, or an
	// engine-reserved label — so nothing reads it as one group's name
	label   string
	actions []PlannedAction
	// groups names the real groups this batch's effects quarantine on failure
	groups []string
}

// newGroupBatch mints a batch, refusing at construction rather than letting
// an empty group set surface later as a silent no-op quarantine: only the
// engine-reserved labels are allowed to carry no groups
func newGroupBatch(label string, actions []PlannedAction, groups []string) (groupBatch, error) {
	if len(groups) == 0 && !reservedBatchLabel(label) {
		return groupBatch{}, fmt.Errorf("batch %s carries no groups; refusing a producer bug", label)
	}
	return groupBatch{label: label, actions: actions, groups: groups}, nil
}

// conditionKeys names what a batch's action_failed condition raises and
// clears against: real member groups for a plain or pair batch, or the
// reserved label itself, so a raise correlates with the absent-batch clear
// derived against that same label
func (b groupBatch) conditionKeys() []string {
	if reservedBatchLabel(b.label) {
		return []string{b.label}
	}
	return b.groups
}

// dueLaunches is one group's lifted launch plan awaiting composition
type dueLaunches struct {
	cohort []NodeRef
	// waiting is the cohort's due members, the only ones a wait names
	waiting   []NodeRef
	testNames map[string]bool
	// groups' cohorts are disjoint, so the maps merge without collision
	launchReasons map[string]string
}

// groupTick is one group's working state across the stages, kept so the later stages judge from one record rather than re-deriving it
type groupTick struct {
	batchIndex   int
	allGraduated bool
	failed       bool
	due          *dueLaunches
	// refused and refusalReason are the gate-refused launch: who was blocked
	// and why, the first reason winning
	refused       []string
	refusalReason string
	// routedAtCap collects the hostnames whose exhausted evidence the tick
	// routed away; the cap condition posts from it
	routedAtCap []string
}

// tickRun is one phase tick's working state, threaded through the stages in order
type tickRun struct {
	m     *Module
	tick  *TickContext
	phase phaseSpec
	// classificationByHostname is the tick's discovery snapshot, kept so a
	// member's NodeRef resolves without a re-discovery round trip
	classificationByHostname map[string]NodeClassification
	// members is the phase's one record per member, the one the gate judged
	members *phaseMembers

	outcome    *PhaseOutcome
	conditions []NotificationCondition
	batches    []groupBatch

	groups map[string]*groupTick
	// dueGroups orders the groups with a due launch plan, for composition
	dueGroups []string

	failureRoute failureRoute
	// refusedLaunchCount counts one per platform-refused launch, whatever the
	// batch's member-group fan-out: a pair's refusal reaches every member
	// group's raise, but the launch itself refused once
	refusedLaunchCount int
	// unknownLaunchCount counts one per launch whose start may have happened
	unknownLaunchCount int
	// failures collects what could not be performed; they leave the tick as
	// outcome data, never as the primitive's error
	failures    []error
	stageCursor int
}

type tickStage string

const (
	stageWithheldObservations      tickStage = "withheld_observations"
	stageUnlaunchablePass          tickStage = "unlaunchable_pass"
	stageReadyGroups               tickStage = "ready_groups"
	stageComposeLaunches           tickStage = "compose_launches"
	stageFinalizeBatches           tickStage = "finalize_batches"
	stagePerformBatches            tickStage = "perform_batches"
	stageConsumeThresholdOverrides tickStage = "consume_threshold_overrides"
	stageTickConditions            tickStage = "tick_conditions"
	stageDecideFitness             tickStage = "decide_fitness"
)

// each stage enters through the cursor so a reordered or skipped call refuses whole instead of judging over half-built state
var tickStageOrder = []tickStage{
	stageWithheldObservations, stageUnlaunchablePass, stageReadyGroups, stageComposeLaunches,
	stageFinalizeBatches, stagePerformBatches, stageConsumeThresholdOverrides, stageTickConditions,
	stageDecideFitness,
}

func (t *tickRun) enterStage(stage tickStage) error {
	next := tickStage("nothing: every stage already ran")
	if t.stageCursor < len(tickStageOrder) {
		next = tickStageOrder[t.stageCursor]
	}
	if stage != next {
		return fmt.Errorf("tick stage %s entered out of order: %s is next; refusing a producer bug", stage, next)
	}
	t.stageCursor++
	return nil
}

// classificationOf reads a member's discovery classification, refusing the
// producer bug of a node that cleared the gate without ever being discovered
func (t *tickRun) classificationOf(hostname string) (NodeClassification, error) {
	classification, tracked := t.classificationByHostname[hostname]
	if !tracked {
		return NodeClassification{}, fmt.Errorf("node %s cleared the gate but was never discovered; refusing a producer bug", hostname)
	}
	return classification, nil
}

func (t *tickRun) memberRefs(hostnames []string) ([]NodeRef, error) {
	refs := make([]NodeRef, 0, len(hostnames))
	for _, hostname := range hostnames {
		classification, err := t.classificationOf(hostname)
		if err != nil {
			return nil, err
		}
		refs = append(refs, classification.NodeRef)
	}
	return refs, nil
}

// markFailed marks a batch's failure on every group it carries, so a pair
// batch's failure reaches both member groups, not just its display label
func (t *tickRun) markFailed(batch groupBatch) {
	for _, group := range batch.groups {
		t.group(group).failed = true
	}
}

func (t *tickRun) group(name string) *groupTick {
	g, ok := t.groups[name]
	if !ok {
		g = &groupTick{}
		t.groups[name] = g
	}
	return g
}

// executeTestRounds is incremental by construction: it reads recorded state and exits; "poll to terminal" happens across ticks via that state, never inside one
func (m *Module) executeTestRounds(
	ctx workflow.Context,
	tick *TickContext,
	phase phaseSpec,
	discovered *DiscoverResult,
	selected *SelectResult,
) (*PhaseOutcome, []NotificationCondition, error) {
	// nil is a missing read, not an empty cohort
	if tick == nil || discovered == nil || selected == nil {
		return nil, nil, fmt.Errorf("phase %s tick is missing its tick context, discovery, or readiness input; refusing a producer bug", phase.Name)
	}
	if discovered.Phase != phase.Name || selected.Phase != phase.Name {
		return nil, nil, fmt.Errorf("phase %s tick got handles stamped %s/%s; a phase consumes only its own gate results",
			phase.Name, discovered.Phase, selected.Phase)
	}
	// a dry tick carries run id 0: nothing durable consumes the id on a
	// plan-only pass
	if tick.pipelineRunID < 1 && !tick.dryRun {
		return nil, nil, fmt.Errorf("phase %s tick got pipeline run id %d; refusing a producer bug", phase.Name, tick.pipelineRunID)
	}
	route, err := failureRouteRole(tick.spec, phase)
	if err != nil {
		return nil, nil, err
	}
	// one read per test across every discovered member, up front, so later
	// per-group evidence reads answer from the memo instead of re-reading
	// the same test once per group
	refs := make([]NodeRef, 0, len(discovered.Nodes))
	for _, node := range discovered.Nodes {
		refs = append(refs, node.NodeRef)
	}
	if _, _, warmErr := m.readPhaseSnapshots(ctx, tick, phase, refs); warmErr != nil {
		return nil, nil, warmErr
	}
	members, err := m.members(ctx, tick, phase, discovered)
	if err != nil {
		return nil, nil, err
	}
	classificationByHostname := discovered.byHostname()
	t := &tickRun{
		m: m, tick: tick, phase: phase,
		failureRoute:             route,
		classificationByHostname: classificationByHostname,
		members:                  members,
		outcome:                  newPhaseOutcome(),
		groups:                   map[string]*groupTick{},
	}
	if err := t.judgeWithheldGroups(ctx, selected); err != nil {
		return nil, nil, err
	}
	if err := t.judgeUnlaunchablePass(ctx, discovered); err != nil {
		return nil, nil, err
	}
	if err := t.judgeReadyGroups(ctx, selected); err != nil {
		return nil, nil, err
	}
	if err := t.composeLaunches(); err != nil {
		return nil, nil, err
	}
	if err := t.finalizeBatches(ctx); err != nil {
		return nil, nil, err
	}
	if tick.dryRun {
		// nothing was attempted, so no refusal can be derived; the plan-time
		// conditions still surface
		t.raiseFailureCap()
		t.printPhase(ctx, discovered, selected)
		return t.outcome, t.conditions, nil
	}
	if err := t.performBatches(ctx); err != nil {
		return nil, nil, err
	}
	// the same tick's later gates judge over these dispatches whether or not
	// their evidence reads can see them yet
	t.tick.noteLaunches(t.outcome.Launched)
	// a node routed away this tick sits in no reservation before the next
	// phase's placement read, which only the routing record can account for
	for _, execution := range t.outcome.Executions {
		for _, action := range execution.Performed {
			if action.Kind == ActionRecord && action.TransitionType == pipeline.NodeTransitionRoutedToBreakfix {
				t.tick.routed = append(t.tick.routed, hostnamesOf(action.Nodes)...)
			}
		}
	}
	if err := t.consumeThresholdOverrides(ctx, selected); err != nil {
		return nil, nil, err
	}
	if err := t.deriveTickConditions(selected); err != nil {
		return nil, nil, err
	}
	if err := t.decideMovedFitness(ctx); err != nil {
		return nil, nil, err
	}
	t.observeTickMetrics(ctx)
	// collected effect failures ride the outcome as data: a Go error here
	// would drop the tuple at the script boundary, skipping later phases, the
	// flush, and the action_failed raise that reports the very failure
	for _, failure := range t.failures {
		t.outcome.Errors = append(t.outcome.Errors, failure.Error())
	}
	t.printPhase(ctx, discovered, selected)
	return t.outcome, t.conditions, nil
}
