// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the launcher wrapper: tag composition, the all-or-nothing gate,
// and producer-bug refusals
package touchless

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
)

// launchInWorkflow runs Launch inside a real workflow context: it reads its
// parallelism through a SideEffect, which panics outside one
func launchInWorkflow(t *testing.T, l *screentestLauncher, req LaunchRequest) (*LaunchOutcome, error) {
	t.Helper()
	var outcome *LaunchOutcome
	var launchErr error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		test := suite{SuiteName: req.SuiteName, ScriptName: req.TestScriptName, WorkflowName: req.TestWorkflowName, Invocations: req.Invocations}
		if err := l.ResolveTests(ctx, req.Phase, []suite{test}); err != nil {
			return err
		}
		outcome, launchErr = l.Launch(ctx, liveScope(t), req)
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	return outcome, launchErr
}

func launchRequest() LaunchRequest {
	return LaunchRequest{
		Nodes: []NodeRef{
			{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "d001", Rack: "d001-r1"},
			{DatacenterNodeID: "d-n2", Hostname: "n2", Domain: "d001", Rack: "d001-r2"},
		},
		TestScriptName:   "screen_test",
		TestWorkflowName: "snst",
		Phase:            pipeline.PhaseSNST,
		RunTags:          []string{string(pipeline.PhaseSNST), "d001", "tick-tag"},
		MinLaunchable:    2,
	}
}

func TestLauncherStampsTags(t *testing.T) {
	fake := &fakeScreentest{}
	launcher := newScreentestLauncher(fake, validBindings())

	outcome, err := launchInWorkflow(t, launcher, launchRequest())
	if err != nil {
		t.Fatalf("Launch: %v", err)
	}
	if outcome.IsRefused || outcome.WorkflowID == "" {
		t.Errorf("outcome = %+v, want a started run", outcome)
	}
	if len(fake.started) != 1 {
		t.Fatalf("started = %d launches, want 1", len(fake.started))
	}
	started := fake.started[0]
	if started.LaunchArgs != nil {
		t.Errorf("legacy launch arguments = %v, want nil", started.LaunchArgs)
	}
	if started.PhaseName != "" {
		t.Errorf("legacy phase override = %q, want none", started.PhaseName)
	}
	if started.WorkflowIDPipelineName != "" {
		t.Errorf("non-dispatch workflow ID pipeline = %q, want unchanged naming", started.WorkflowIDPipelineName)
	}
	if started.Script != "screen_test" || started.Workflow != "snst" {
		t.Errorf("dispatched %s/%s, want screen_test/snst", started.Script, started.Workflow)
	}
	if !slices.Equal(started.Hostnames, []string{"n1", "n2"}) {
		t.Errorf("hostnames = %v, want the planned set verbatim", started.Hostnames)
	}
	// the engine states its parallelism instead of deferring to the
	// module's interactive-sized default
	if started.MaxParallel != defaultMaxParallelTests {
		t.Errorf("max parallel = %d, want the default cap %d", started.MaxParallel, defaultMaxParallelTests)
	}
	// the pipeline's identity, then the plan-stated tags verbatim
	want := []string{liveScope(t).RunSelectionTag(), string(pipeline.PhaseSNST), "d001", "tick-tag"}
	if !slices.Equal(started.Tags, want) {
		t.Errorf("tags = %v, want %v", started.Tags, want)
	}
}

func TestLauncherPassesConfiguredParallelism(t *testing.T) {
	fake := &fakeScreentest{}
	cfg := validBindings()
	cfg.maxParallelTests = 32
	if _, err := launchInWorkflow(t, newScreentestLauncher(fake, cfg), launchRequest()); err != nil {
		t.Fatalf("Launch: %v", err)
	}
	if len(fake.started) != 1 || fake.started[0].MaxParallel != 32 {
		t.Errorf("started = %+v, want the configured parallelism relayed", fake.started)
	}
}

// a floor below the cohort lets the gate's subset launch, and the outcome
// names exactly who started so receipts follow the truth
func TestLauncherFloorBelowCohortLaunchesTheSubset(t *testing.T) {
	fake := &fakeScreentest{launchable: []string{"n1"}}
	req := launchRequest()
	req.MinLaunchable = 1
	outcome, err := launchInWorkflow(t, newScreentestLauncher(fake, validBindings()), req)
	if err != nil || outcome.IsRefused || outcome.WorkflowID == "" {
		t.Fatalf("available-mode subset launch = (%+v, %v), want a started run", outcome, err)
	}
	if len(outcome.Launched) != 1 || outcome.Launched[0] != "n1" {
		t.Errorf("launched = %v, want the gate's subset reported", outcome.Launched)
	}
	if len(fake.started) != 1 || len(fake.started[0].Hostnames) != 1 || fake.started[0].Hostnames[0] != "n1" {
		t.Errorf("started = %+v, want the gate's subset only", fake.started)
	}
}

// a request the gate only partially accepts is refused whole: launching a
// subset would re-plan the action, and the lock race resolves next tick. The
// refusal is a verdict, not an error
func TestLauncherRefusesPartialCanLaunch(t *testing.T) {
	fake := &fakeScreentest{launchable: []string{"n1"}}
	launcher := newScreentestLauncher(fake, validBindings())

	outcome, err := launchInWorkflow(t, launcher, launchRequest())
	if err != nil {
		t.Fatalf("a refusal must be a verdict, not an error: %v", err)
	}
	if !outcome.IsRefused || !strings.Contains(outcome.Reason, "n2") {
		t.Errorf("outcome = %+v, want a refusal naming the blocked node", outcome)
	}
	if len(fake.started) != 0 {
		t.Errorf("a launch was started despite the refusal: %+v", fake.started)
	}
}

func TestLauncherFailsClosedOnProducerBugs(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*LaunchRequest)
	}{
		{name: "no nodes", mutate: func(r *LaunchRequest) { r.Nodes = nil }},
		{name: "no test identity", mutate: func(r *LaunchRequest) { r.TestScriptName = "" }},
		{name: "no phase", mutate: func(r *LaunchRequest) { r.Phase = "" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeScreentest{}
			req := launchRequest()
			tc.mutate(&req)
			if _, err := launchInWorkflow(t, newScreentestLauncher(fake, validBindings()), req); err == nil {
				t.Error("a malformed launch request was dispatched")
			}
			if len(fake.started) != 0 {
				t.Errorf("a launch was started despite the malformed request: %+v", fake.started)
			}
		})
	}
}

// fakeCluster's Launch shares the real launcher's producer-bug check rather
// than restating it, so a malformed request is refused identically whether
// a test drives it through screentestLauncher or the world fake
func TestFakeClusterLaunchSharesProducerBugCheck(t *testing.T) {
	cluster := newFakeCluster()
	req := launchRequest()
	req.Nodes = nil
	if _, err := cluster.Launch(nil, liveScope(t), req); err == nil {
		t.Error("fakeCluster.Launch dispatched a request with no nodes")
	}
}

func TestLauncherPropagatesPipelineRunErrors(t *testing.T) {
	fake := &fakeScreentest{pipelineRunErr: errBoom}
	if _, err := newScreentestLauncher(fake, validBindings()).GetOrCreatePipelineRun(nil, liveScope(t)); err == nil {
		t.Error("a pipeline-run mint failure was swallowed")
	}
}

func TestLauncherPropagatesLaunchErrors(t *testing.T) {
	fake := &fakeScreentest{launchErr: errBoom}
	if _, err := launchInWorkflow(t, newScreentestLauncher(fake, validBindings()), launchRequest()); err == nil {
		t.Error("a launch flow error was swallowed")
	}
}

// each lookup records the whole script in history
func TestLauncherResolvesEachTestOncePerTick(t *testing.T) {
	fake := &fakeScreentest{}
	launcher := newScreentestLauncher(fake, validBindings())
	snst := suite{ScriptName: "screen_test", WorkflowName: "snst"}
	mnst := suite{ScriptName: "screen_test", WorkflowName: "mnst"}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		if err := launcher.ResolveTests(ctx, pipeline.PhaseSNST, []suite{snst, mnst}); err != nil {
			return err
		}
		if err := launcher.ResolveTests(ctx, pipeline.PhaseMNST, []suite{mnst}); err != nil {
			return err
		}
		for range 3 {
			if _, err := launcher.Launch(ctx, liveScope(t), launchRequest()); err != nil {
				return err
			}
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	if want := []string{"screen_test/snst", "screen_test/mnst"}; !slices.Equal(fake.resolves, want) {
		t.Errorf("lookups = %v, want each test once: %v", fake.resolves, want)
	}
	if len(fake.started) != 3 {
		t.Fatalf("started = %d launches, want 3", len(fake.started))
	}
	for _, started := range fake.started {
		if started.Resolved != (fakeResolved{scriptName: "screen_test", workflowName: "snst"}) {
			t.Errorf("launch carried %v, want the handle resolved for screen_test/snst", started.Resolved)
		}
	}
}

func TestLauncherRefusesUnresolvedTest(t *testing.T) {
	fake := &fakeScreentest{}
	launcher := newScreentestLauncher(fake, validBindings())
	var launchErr error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		_, launchErr = launcher.Launch(ctx, liveScope(t), launchRequest())
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	if launchErr == nil || !strings.Contains(launchErr.Error(), "never resolved") {
		t.Errorf("Launch error = %v, want the unresolved-test refusal", launchErr)
	}
	if len(fake.resolves) != 0 || len(fake.started) != 0 {
		t.Errorf("lookups %v, launches %+v; want neither", fake.resolves, fake.started)
	}
}

func TestLauncherPropagatesResolveErrors(t *testing.T) {
	fake := &fakeScreentest{resolveErr: errBoom}
	launcher := newScreentestLauncher(fake, validBindings())
	var resolveErr error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		resolveErr = launcher.ResolveTests(ctx, pipeline.PhaseSNST, []suite{{ScriptName: "screen_test", WorkflowName: "snst"}})
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	err := resolveErr
	if err == nil || !strings.Contains(err.Error(), "screen_test/snst") {
		t.Errorf("ResolveTests error = %v, want the lookup failure naming the test", err)
	}
}

func TestLauncherValidatesDispatchContractBindingBeforeLaunch(t *testing.T) {
	identity := testIdentity{scriptName: "screen.star", workflowName: "dispatch"}
	cases := []struct {
		name               string
		declaredLaunchArgs []string
		invocations        []specInvocation
		wantErrorSubstring string
	}{
		{name: "legacy validator and suite", wantErrorSubstring: ""},
		{
			name:               "dispatch validator and suite",
			declaredLaunchArgs: []string{sharedresultstore.DispatchContractLaunchArg},
			invocations:        []specInvocation{{}},
		},
		{
			name:               "invocations without dispatch validator",
			invocations:        []specInvocation{{}},
			wantErrorSubstring: "does not declare launch argument",
		},
		{
			name:               "dispatch validator without invocations",
			declaredLaunchArgs: []string{sharedresultstore.DispatchContractLaunchArg},
			wantErrorSubstring: "declares no invocations",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeScreentest{
				declaredLaunchArgs: map[testIdentity][]string{identity: tc.declaredLaunchArgs},
			}
			launcher := newScreentestLauncher(fake, validBindings())
			test := suite{
				SuiteName:    "suite-a",
				ScriptName:   identity.scriptName,
				WorkflowName: identity.workflowName,
				Invocations:  tc.invocations,
			}
			var resolveErr error
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			testWf := func(ctx workflow.Context) error {
				resolveErr = launcher.ResolveTests(ctx, pipeline.PhaseSNST, []suite{test})
				return nil
			}
			env.RegisterWorkflow(testWf)
			env.ExecuteWorkflow(testWf)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("test workflow: %v", err)
			}
			if tc.wantErrorSubstring == "" {
				if resolveErr != nil {
					t.Fatalf("ResolveTests: %v", resolveErr)
				}
				return
			}
			if resolveErr == nil || !strings.Contains(resolveErr.Error(), tc.wantErrorSubstring) {
				t.Errorf("ResolveTests error = %v, want %q", resolveErr, tc.wantErrorSubstring)
			}
			if len(fake.started) != 0 {
				t.Errorf("started = %+v, want validation before launch", fake.started)
			}
		})
	}
}

// the launcher hands the request's domain and rack and its nodes' ids and
// hostnames to the store under the engine's identity, and scopes a dispatch
// suite's cutoff to the suite name its history records
func TestLauncherPassesTheResetRequestThrough(t *testing.T) {
	fake := &fakeScreentest{}
	launcher := newScreentestLauncher(fake, validBindings())
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	var resetErr error
	wf := func(ctx workflow.Context) error {
		resetErr = launcher.ResetPhaseTest(ctx, liveScope(t), ResetPhaseTestRequest{
			Phase: pipeline.PhaseSNST, Tests: []suite{
				{ScriptName: "st", WorkflowName: "snst"},
				{SuiteName: "burn", ScriptName: "dispatch", WorkflowName: "validator", Invocations: []specInvocation{{}}},
			},
			Nodes: []NodeRef{
				{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "dom1", Rack: "r1"},
				{DatacenterNodeID: "d-n2", Hostname: "n2", Domain: "dom1", Rack: "r1"},
			},
			DomainName: "dom1", RackName: "r1",
		})
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil || resetErr != nil {
		t.Fatalf("reset: %v / %v", err, resetErr)
	}
	if len(fake.storeResetCalls) != 1 {
		t.Fatalf("resets = %+v, want one", fake.storeResetCalls)
	}
	got := fake.storeResetCalls[0]
	if got.DomainName != "dom1" || got.RackName != "r1" || got.CreatedBy != touchlessEngineIdentity {
		t.Errorf("reset = %+v, want domain dom1 rack r1 under the engine's identity", got)
	}
	if !slices.Equal(got.DatacenterNodeIDs, []string{"d-n1", "d-n2"}) || got.DatacenterNodeHostnames["d-n2"] != "n2" {
		t.Errorf("reset = %+v, want the unit's ids and hostnames", got)
	}
	wantTests := []pipeline.ResetTest{
		{ScriptName: "st", WorkflowName: "snst"},
		{ScriptName: "dispatch", WorkflowName: "validator", SuiteName: "burn"},
	}
	if !slices.Equal(got.Tests, wantTests) {
		t.Errorf("reset tests = %+v, want %+v", got.Tests, wantTests)
	}
}

// launchAllInWorkflow resolves every request's test, then sends each batch
// as its own LaunchAll call within one tick
func launchAllInWorkflow(t *testing.T, l *screentestLauncher, batches ...[]LaunchRequest) [][]LaunchAnswer {
	t.Helper()
	var answers [][]LaunchAnswer
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		for _, reqs := range batches {
			for _, req := range reqs {
				test := suite{SuiteName: req.SuiteName, ScriptName: req.TestScriptName, WorkflowName: req.TestWorkflowName, Invocations: req.Invocations}
				if err := l.ResolveTests(ctx, req.Phase, []suite{test}); err != nil {
					return err
				}
			}
			answers = append(answers, l.LaunchAll(ctx, liveScope(t), reqs, 5, false))
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	return answers
}

func dispatchRequest(suiteName string) LaunchRequest {
	test := sharedValidatorTest(suiteName)
	req := launchRequest()
	req.TestScriptName, req.TestWorkflowName = test.ScriptName, test.WorkflowName
	req.SuiteName, req.Invocations, req.Group = test.SuiteName, test.Invocations, "rack-a"
	return req
}

func dispatchFake() *fakeScreentest {
	return &fakeScreentest{declaredLaunchArgs: map[testIdentity][]string{
		{scriptName: "example.star", workflowName: "dispatch"}: {sharedresultstore.DispatchContractLaunchArg},
	}}
}

// every request names its phase and the pipeline, and a dispatch request its
// suite and a launch sequence that keeps counting across the tick's calls
func TestLauncherLaunchAllBuildsTheBatchCall(t *testing.T) {
	t.Parallel()
	fake := dispatchFake()
	launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()),
		[]LaunchRequest{dispatchRequest("smoke"), dispatchRequest("full")},
		[]LaunchRequest{dispatchRequest("smoke")},
	)

	if len(fake.batchCalls) != 2 {
		t.Fatalf("batch calls = %d, want one per LaunchAll", len(fake.batchCalls))
	}
	first := fake.batchCalls[0]
	if first.StaggerSeconds != 5 || first.StartedEarlier || first.DispatchSender != dispatchSenderTouchless {
		t.Errorf("call = %+v, want the stagger, start and sender relayed", first)
	}
	if len(first.DispatchInvocations["smoke"]) == 0 || len(first.DispatchInvocations["full"]) == 0 {
		t.Errorf("invocations = %v, want one set per suite", first.DispatchInvocations)
	}
	var sequences []uint64
	for _, call := range fake.batchCalls {
		for _, req := range call.Requests {
			if req.Phase != pipeline.PhaseSNST || req.Group != "rack-a" || req.WorkflowIDPipelineName != liveScope(t).RunSelectionTag() {
				t.Errorf("request = %+v, want its phase, group and the pipeline's registry name", req)
			}
			if req.MaxParallelTests != defaultMaxParallelTests || !slices.Equal(req.Tags, []string{liveScope(t).RunSelectionTag(), string(pipeline.PhaseSNST), "d001", "tick-tag"}) {
				t.Errorf("request = %+v, want the parallelism and tags the serial launch carries", req)
			}
			if req.Dispatch == nil || req.PhaseName == "" || req.Dispatch.InvocationsKey != req.PhaseName || !slices.Equal(req.Dispatch.DatacenterNodeIDs, []string{"d-n1", "d-n2"}) {
				t.Errorf("request = %+v, want a dispatch naming its suite and node IDs", req)
				continue
			}
			sequences = append(sequences, req.Dispatch.LaunchSequence)
		}
	}
	if !slices.Equal(sequences, []uint64{1, 2, 3}) {
		t.Errorf("launch sequences = %v, want them unique across the tick's calls", sequences)
	}
}

func TestLauncherLaunchAllLeavesAPlainLaunchUnscoped(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), []LaunchRequest{launchRequest()})

	req := fake.batchCalls[0].Requests[0]
	if req.Dispatch != nil || req.PhaseName != "" || fake.batchCalls[0].DispatchInvocations != nil {
		t.Errorf("request = %+v, want no dispatch or suite on a plain launch", req)
	}
}

func TestLauncherLaunchAllMapsEachResultKind(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{batchResults: []pipeline.LaunchScreenTestResult{
		{Kind: pipeline.LaunchScreenTestLaunched, WorkflowID: "w1"},
		{Kind: pipeline.LaunchScreenTestPartial, Accepted: []string{"n1"}, WorkflowID: "w2"},
		{Kind: pipeline.LaunchScreenTestRefused, Accepted: []string{"n1"}},
		{Kind: pipeline.LaunchScreenTestRefused},
		{Kind: pipeline.LaunchScreenTestErrored, Error: "gate failed"},
		{Kind: pipeline.LaunchScreenTestUnknown, Error: "start timed out"},
		{Kind: "later"},
	}}
	reqs := make([]LaunchRequest, len(fake.batchResults))
	for i := range reqs {
		reqs[i] = launchRequest()
	}
	answers := launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), reqs)[0]

	both := []string{"n1", "n2"}
	for i, want := range []LaunchAnswer{
		{Outcome: LaunchOutcome{WorkflowID: "w1", Launched: both}},
		{Outcome: LaunchOutcome{WorkflowID: "w2", Launched: []string{"n1"}}},
		{Outcome: refusedOutcome(both, []string{"n1"})},
		{Outcome: refusedOutcome(both, nil)},
		{Err: errors.New("gate failed")},
		{Outcome: LaunchOutcome{Unknown: true, Launched: both, Reason: "start timed out"}},
		{Outcome: LaunchOutcome{Unknown: true, Launched: both, Reason: `launch answered unrecognized result kind "later"`}},
	} {
		got := answers[i]
		if !reflect.DeepEqual(got.Outcome, want.Outcome) || fmt.Sprint(got.Err) != fmt.Sprint(want.Err) {
			t.Errorf("answer %d = %+v, want %+v", i, got, want)
		}
	}
	if blocked := answers[3].Outcome.Blocked; !slices.Equal(blocked, both) {
		t.Errorf("refusal with no accepted nodes blocked %v, want every requested node", blocked)
	}
}

func TestLauncherLaunchAllTreatsACountMismatchAsUnknown(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{batchResults: []pipeline.LaunchScreenTestResult{{Kind: pipeline.LaunchScreenTestLaunched}}}
	answers := launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), []LaunchRequest{launchRequest(), launchRequest()})[0]

	for i, answer := range answers {
		if !answer.Outcome.Unknown || len(answer.Outcome.Launched) != 2 {
			t.Errorf("answer %d = %+v, want unknown on every requested node", i, answer)
		}
	}
}

// a request the wrapper refuses never reaches the call, and its neighbours still do
func TestLauncherLaunchAllAnswersARefusedRequestWithoutSendingIt(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	unnamed := launchRequest()
	unnamed.Phase = ""
	answers := launchAllInWorkflow(t, newScreentestLauncher(fake, validBindings()), []LaunchRequest{unnamed, launchRequest()})[0]

	if answers[0].Err == nil || answers[1].Err != nil || len(answers[1].Outcome.Launched) != 2 {
		t.Errorf("answers = %+v, want the phaseless request refused and the other launched", answers)
	}
	if len(fake.batchCalls) != 1 || len(fake.batchCalls[0].Requests) != 1 {
		t.Errorf("batch calls = %+v, want only the valid request sent", fake.batchCalls)
	}
}
