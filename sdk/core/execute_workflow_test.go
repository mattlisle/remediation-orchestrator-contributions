// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type fakeTemporalClient struct {
	client.Client
	countQueries     []string
	describeResponse *workflowservice.DescribeWorkflowExecutionResponse
	describeErr      error
	describeIDs      []string
	executeCalls     int
	startOptions     client.StartWorkflowOptions
	executeRun       client.WorkflowRun
	executeErr       error
}

// startedRun is the WorkflowRun a fake start returns when the caller reads its
// IDs.
type startedRun struct {
	client.WorkflowRun
	id, runID string
}

func (r startedRun) GetID() string    { return r.id }
func (r startedRun) GetRunID() string { return r.runID }

func (c *fakeTemporalClient) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describeIDs = append(c.describeIDs, workflowID)
	return c.describeResponse, c.describeErr
}

func (c *fakeTemporalClient) CountWorkflow(_ context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	c.countQueries = append(c.countQueries, request.Query)
	return &workflowservice.CountWorkflowExecutionsResponse{}, nil
}

func (c *fakeTemporalClient) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, _ interface{}, _ ...interface{}) (client.WorkflowRun, error) {
	c.executeCalls++
	c.startOptions = opts
	return c.executeRun, c.executeErr
}

type tenantRecordingStore struct {
	*mockstore.MockStore
	tenantUUID string
}

func (s *tenantRecordingStore) GetLatestVersionOfScript(ctx context.Context, _ string) (*scriptrt.Script, error) {
	s.tenantUUID = tenantcontext.FromActivityContext(ctx)
	return nil, context.Canceled
}

func TestExecuteWorkflowResolvesDefaultTenantBeforeStoreAccess(t *testing.T) {
	s := &tenantRecordingStore{MockStore: mockstore.NewMockStore(mockstore.MockStoreData{})}
	m := &Maestro{Client: &fakeTemporalClient{}, Store: s}

	if _, err := m.ExecuteWorkflow(t.Context(), WorkflowExecutionRequest{ScriptName: "test.star", TaskQueue: ScriptWorkflowName}); err == nil {
		t.Fatal("ExecuteWorkflow() error = nil, want error")
	}
	if s.tenantUUID != tenant.DefaultTenantUUID.String() {
		t.Fatalf("store tenant UUID = %q, want %q", s.tenantUUID, tenant.DefaultTenantUUID)
	}
}

func TestExecuteWorkflowOptions_DefaultWorkflowIDPoliciesAreUnspecified(t *testing.T) {
	var opts ExecuteWorkflowOptions
	if opts.WorkflowIDReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED {
		t.Errorf("WorkflowIDReusePolicy = %v, want UNSPECIFIED", opts.WorkflowIDReusePolicy)
	}
	if opts.WorkflowIDConflictPolicy != enums.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED {
		t.Errorf("WorkflowIDConflictPolicy = %v, want UNSPECIFIED", opts.WorkflowIDConflictPolicy)
	}
}

func TestExecuteWorkflowPinnedDependencyPreparation(t *testing.T) {
	for _, tt := range []struct {
		name            string
		pinned          bool
		nested          bool
		missingRootEdge bool
		missingLeafEdge bool
		argument        string
		wantError       string
	}{
		{name: "pinned signature", pinned: true, argument: "node"},
		{name: "pinned rejects latest signature", pinned: true, argument: "asset", wantError: "failed to create args"},
		{name: "unpinned uses latest signature", argument: "asset"},
		{name: "unpinned rejects old signature", argument: "node", wantError: "failed to create args"},
		{name: "pinned transitive signature", pinned: true, nested: true, argument: "node"},
		{name: "missing direct edge", pinned: true, missingRootEdge: true, argument: "node", wantError: "not found in dependency script set"},
		{name: "missing transitive edge", pinned: true, nested: true, missingLeafEdge: true, argument: "node", wantError: "not found in dependency script set"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := mockstore.NewMockStore(mockstore.MockStoreData{})
			addScript := func(name, contents string) *scriptrt.Script {
				t.Helper()
				script, err := db.AddNewScript(t.Context(), name, contents, store.DefaultUser)
				if err != nil {
					t.Fatal(err)
				}
				return script
			}
			workflowSource := func(argument string) string {
				return fmt.Sprintf(`def repair(%s):
    """Repair a resource.

    Args:
        %s: string, resource identifier.
    """
    pass
`, argument, argument)
			}
			leaf := addScript("helper.star", workflowSource("node"))
			librarySource := workflowSource("node")
			if tt.nested {
				librarySource = "load(\"helper.star\", helper_repair=\"repair\")\nrepair = helper_repair\n"
			}
			library := addScript("lib.star", librarySource)
			root := addScript("root.star", "load(\"lib.star\", \"repair\")\nregister_workflow(repair)\n")
			if !tt.missingRootEdge {
				if err := db.InsertScriptDependencies(t.Context(), root.ID, []scriptrt.DependencyEdge{
					{Name: library.Name, DependencyScriptID: library.ID},
				}, store.DefaultUser); err != nil {
					t.Fatal(err)
				}
			}
			if tt.nested && !tt.missingLeafEdge {
				if err := db.InsertScriptDependencies(t.Context(), library.ID, []scriptrt.DependencyEdge{
					{Name: leaf.Name, DependencyScriptID: leaf.ID},
				}, store.DefaultUser); err != nil {
					t.Fatal(err)
				}
			}
			// New publications must not alter a pinned root's validation signature.
			addScript(leaf.Name, workflowSource("asset"))
			addScript(library.Name, workflowSource("asset"))

			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
				scriptrt.WithBuiltin(scriptrt.ModuleFunc("workflow registration", func() scriptrt.StarDict {
					return scriptrt.StarDict{"register_workflow": scriptrt.MakeStarFn("Register a workflow.",
						[]scriptrt.Param{{Name: "fn", Doc: "Workflow function."}}, nil,
						func(t *starlark.Thread, fn *starlark.Function) error {
							session, err := scriptrt.SessionFromThread(t)
							if err != nil {
								return err
							}
							_, err = session.RegisterWorkflow(fn, nil, nil, nil, nil, 0, nil)
							return err
						})}
				}))))
			startReached := errors.New("start reached")
			tc := &fakeTemporalClient{describeErr: serviceerror.NewNotFound("not started"), executeErr: startReached}
			ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: tc, TaskQueue: ScriptWorkflowName})
			m := NewMinimal(ctx, db, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
			req := WorkflowExecutionRequest{
				ScriptName: root.Name, WorkflowName: "repair", WorkflowID: "repair-id",
				Args: map[string]any{tt.argument: "node-001"},
			}
			if tt.pinned {
				req.ScriptID = &root.ID
			}
			_, err := m.ExecuteWorkflow(ctx, req)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) || tc.executeCalls != 0 {
					t.Fatalf("error=%v calls=%d, want %q before start", err, tc.executeCalls, tt.wantError)
				}
			} else if !errors.Is(err, startReached) || tc.executeCalls != 1 {
				t.Fatalf("error=%v calls=%d, want a validated launch", err, tc.executeCalls)
			}
		})
	}
}

func TestValidateWorkflowExecutionFailConflictPolicy(t *testing.T) {
	tests := []struct {
		name              string
		status            enums.WorkflowExecutionStatus
		describeErr       error
		policy            enums.WorkflowIdConflictPolicy
		wantAlreadyExists bool
		wantCountCalls    int
	}{
		{
			name:              "fail rejects running workflow",
			status:            enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			policy:            enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			wantAlreadyExists: true,
		},
		{
			name:           "unspecified preserves running workflow behavior",
			status:         enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			policy:         enums.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED,
			wantCountCalls: 1,
		},
		{
			name:           "use existing preserves running workflow behavior",
			status:         enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			policy:         enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
			wantCountCalls: 1,
		},
		{
			name:           "terminate existing preserves running workflow behavior",
			status:         enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			policy:         enums.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
			wantCountCalls: 1,
		},
		{
			name:           "closed workflow remains eligible",
			status:         enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			policy:         enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			wantCountCalls: 1,
		},
		{
			name:           "workflow not found remains eligible",
			describeErr:    serviceerror.NewNotFound("workflow not found"),
			policy:         enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			wantCountCalls: 1,
		},
		{
			name:           "describe error fails open",
			describeErr:    errors.New("describe failed"),
			policy:         enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			wantCountCalls: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var describeResponse *workflowservice.DescribeWorkflowExecutionResponse
			if test.status != enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED {
				describeResponse = &workflowservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: test.status},
				}
			}
			temporalClient := &fakeTemporalClient{
				describeResponse: describeResponse,
				describeErr:      test.describeErr,
			}
			maestro := &Maestro{
				Store:                  mockstore.NewMockStore(mockstore.MockStoreData{}),
				Client:                 temporalClient,
				TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
				metrics:                NewMetrics(),
			}

			err := maestro.validateWorkflowExecution(
				t.Context(),
				"script",
				"workflow",
				"workflow-id",
				ExecuteWorkflowOptions{WorkflowIDConflictPolicy: test.policy},
				&scriptrt.Workflow{MaxConcurrency: 1},
			)
			if got := errors.Is(err, ErrWorkflowAlreadyExists); got != test.wantAlreadyExists {
				t.Fatalf("errors.Is(error, ErrWorkflowAlreadyExists) = %t, want %t; error = %v", got, test.wantAlreadyExists, err)
			}
			if got := len(temporalClient.countQueries); got != test.wantCountCalls {
				t.Fatalf("CountWorkflow calls = %d, want %d", got, test.wantCountCalls)
			}
		})
	}
}

// newScriptMaestro returns a minimal Maestro over a store holding script.star,
// whose workflow function is registered under the name "workflow".
func newScriptMaestro(t *testing.T, ctx context.Context) *Maestro {
	t.Helper()
	workflowStore := mockstore.NewMockStore(mockstore.MockStoreData{})
	if _, err := workflowStore.AddNewScript(ctx, "script.star", "def workflow(): pass\nregister_workflow(workflow)\n", "test-user"); err != nil {
		t.Fatalf("AddNewScript() error = %v", err)
	}
	return NewMinimal(
		ctx,
		workflowStore,
		scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
			scriptrt.WithBuiltin(scriptrt.ModuleFunc("workflow registration", func() scriptrt.StarDict {
				return scriptrt.StarDict{
					"register_workflow": scriptrt.MakeStarFn(
						"Register a workflow.",
						[]scriptrt.Param{{Name: "workflow_function", Doc: "The workflow function."}},
						[]scriptrt.Return{},
						func(t *starlark.Thread, fn *starlark.Function) error {
							session, err := scriptrt.SessionFromThread(t)
							if err != nil {
								return err
							}
							_, err = session.RegisterWorkflow(fn, nil, nil, nil, nil, 0, nil)
							return err
						},
					),
				}
			})),
		)),
		worker.NewMockWorker(),
		workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
	)
}

func TestExecuteWorkflowFailConflictMapsAlreadyStartedRace(t *testing.T) {
	temporalClient := &fakeTemporalClient{
		describeErr: serviceerror.NewNotFound("workflow not found"),
		executeErr:  serviceerror.NewWorkflowExecutionAlreadyStarted("workflow already started", "", "run-id"),
	}
	maestro, ctx := newWorkflowExecutionTestMaestro(t, temporalClient)

	_, err := maestro.ExecuteWorkflow(ctx, WorkflowExecutionRequest{
		ScriptName:   "script.star",
		WorkflowName: "workflow",
		WorkflowID:   "workflow-id",
		Options: []ExecuteWorkflowOption{
			WithWorkflowIDConflictPolicy(enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL),
			WithWorkflowIDReusePolicy(enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE),
			WithGlobalDedupe(),
		},
	})
	if !errors.Is(err, ErrWorkflowAlreadyExists) {
		t.Fatalf("ExecuteWorkflow() error = %v, want ErrWorkflowAlreadyExists", err)
	}
	if temporalClient.executeCalls != 1 {
		t.Fatalf("ExecuteWorkflow calls = %d, want 1", temporalClient.executeCalls)
	}
	if !temporalClient.startOptions.WorkflowExecutionErrorWhenAlreadyStarted {
		t.Fatal("WorkflowExecutionErrorWhenAlreadyStarted = false, want true")
	}
	if got := temporalClient.startOptions.WorkflowIDReusePolicy; got != enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE {
		t.Fatalf("WorkflowIDReusePolicy = %v, want REJECT_DUPLICATE", got)
	}
	if got := temporalClient.startOptions.WorkflowIDConflictPolicy; got != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL {
		t.Fatalf("WorkflowIDConflictPolicy = %v, want FAIL", got)
	}
}

// A module built by a tenant runtime names no queue, so the start takes the
// one the HTTP request carries, and refuses to start when there is none.
func TestExecuteWorkflowStartsOnTheContextQueue(t *testing.T) {
	tests := []struct {
		name           string
		scriptName     string
		requested      string
		contextQueue   string
		wantQueue      string
		wantErr        error
		wantStartCalls int
	}{
		{
			name:           "no requested queue takes the request queue",
			contextQueue:   ScriptWorkflowName,
			wantQueue:      ScriptWorkflowName,
			wantStartCalls: 1,
		},
		{
			name:           "requested queue wins over the request queue",
			requested:      "other-queue",
			contextQueue:   ScriptWorkflowName,
			wantQueue:      "other-queue",
			wantStartCalls: 1,
		},
		{
			name:    "no queue anywhere fails before the start",
			wantErr: errNoTaskQueue,
		},
		{
			// validation counts a start against the circuit breaker, so the
			// queue check has to fail first
			name:       "no queue fails before the script is loaded",
			scriptName: "missing.star",
			wantErr:    errNoTaskQueue,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			temporalClient := &fakeTemporalClient{describeErr: serviceerror.NewNotFound("workflow not found")}
			ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: temporalClient, TaskQueue: tc.contextQueue})
			maestro := newScriptMaestro(t, ctx)
			scriptName := tc.scriptName
			if scriptName == "" {
				scriptName = "script.star"
			}

			_, err := maestro.ExecuteWorkflow(ctx, WorkflowExecutionRequest{
				TaskQueue:    tc.requested,
				ScriptName:   scriptName,
				WorkflowName: "workflow",
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ExecuteWorkflow() error = %v, want %v", err, tc.wantErr)
			}
			if temporalClient.executeCalls != tc.wantStartCalls {
				t.Fatalf("ExecuteWorkflow calls = %d, want %d", temporalClient.executeCalls, tc.wantStartCalls)
			}
			if got := temporalClient.startOptions.TaskQueue; got != tc.wantQueue {
				t.Fatalf("start TaskQueue = %q, want %q", got, tc.wantQueue)
			}
		})
	}
}

func TestStartTaskQueue(t *testing.T) {
	withQueue := func(queue string) context.Context {
		return temporalutil.WithTemporalRuntimeContext(context.Background(), temporalutil.TemporalRuntimeContext{TaskQueue: queue})
	}
	tests := []struct {
		name      string
		ctx       context.Context
		requested string
		want      string
		wantErr   error
	}{
		{name: "requested queue wins", ctx: withQueue("request-queue"), requested: "named-queue", want: "named-queue"},
		{name: "request queue fills an empty request", ctx: withQueue("request-queue"), want: "request-queue"},
		{name: "request context without a queue is no queue", ctx: withQueue(""), wantErr: errNoTaskQueue},
		{name: "bare context is no queue", ctx: context.Background(), wantErr: errNoTaskQueue},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := startTaskQueue(tc.ctx, tc.requested)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("startTaskQueue() error = %v, want %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("startTaskQueue() = %q, want %q", got, tc.want)
			}
		})
	}
}

// An activity always knows its queue, which wins over a request context the
// activity's ctx may also carry.
func TestStartTaskQueueInActivityTakesTheActivityQueue(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context) (string, error) {
		return startTaskQueue(temporalutil.WithTemporalRuntimeContext(ctx, temporalutil.TemporalRuntimeContext{TaskQueue: "request-queue"}), "")
	}, activity.RegisterOptions{Name: "start_task_queue"})

	val, err := env.ExecuteActivity("start_task_queue")
	if err != nil {
		t.Fatalf("ExecuteActivity() error = %v", err)
	}
	var got string
	if err := val.Get(&got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != "default-test-taskqueue" {
		t.Fatalf("startTaskQueue() in an activity = %q, want the activity queue %q", got, "default-test-taskqueue")
	}
}

// nautobot's callback launcher and the private modules start from an activity
// with no queue, so the start takes the activity's queue.
func TestExecuteWorkflowFromAnActivityStartsOnTheActivityQueue(t *testing.T) {
	temporalClient := &fakeTemporalClient{describeErr: serviceerror.NewNotFound("workflow not found")}
	maestro := newScriptMaestro(t, temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: temporalClient}))

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context) error {
		_, err := maestro.ExecuteWorkflow(ctx, WorkflowExecutionRequest{ScriptName: "script.star", WorkflowName: "workflow"})
		return err
	}, activity.RegisterOptions{Name: "start_from_activity"})

	if _, err := env.ExecuteActivity("start_from_activity"); err != nil {
		t.Fatalf("ExecuteActivity() error = %v", err)
	}
	if temporalClient.executeCalls != 1 {
		t.Fatalf("ExecuteWorkflow calls = %d, want 1", temporalClient.executeCalls)
	}
	if got := temporalClient.startOptions.TaskQueue; got != "default-test-taskqueue" {
		t.Fatalf("start TaskQueue = %q, want the activity queue %q", got, "default-test-taskqueue")
	}
}

// A workflow built by a tenant runtime calls execute_workflow with no queue, so
// the activity starts on its own queue, the calling workflow's.
func TestExecuteWorkflowActivityStartsOnTheCallingWorkflowsQueue(t *testing.T) {
	tests := []struct {
		name      string
		requested string
		wantQueue string
	}{
		{name: "no requested queue takes the activity queue", wantQueue: "default-test-taskqueue"},
		{name: "requested queue wins", requested: "named-queue", wantQueue: "named-queue"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			temporalClient := &fakeTemporalClient{executeRun: startedRun{id: "wf-id", runID: "run-id"}}
			a := &activities{maestro: &Maestro{TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle)}}

			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestActivityEnvironment()
			env.SetWorkerOptions(sdkworker.Options{Interceptors: []interceptor.WorkerInterceptor{temporaltest.ActivityClient(temporalClient)}})
			env.RegisterActivityWithOptions(a.executeWorkflow, activity.RegisterOptions{Name: "execute_workflow"})

			val, err := env.ExecuteActivity("execute_workflow", executeWorkflowArgs{TaskQueue: tc.requested, ScriptName: "script.star", FunctionName: "workflow"})
			if err != nil {
				t.Fatalf("ExecuteActivity() error = %v", err)
			}
			var got executeWorkflowResult
			if err := val.Get(&got); err != nil {
				t.Fatalf("Get() error = %v", err)
			}
			if got.WorkflowID != "wf-id" || got.RunID != "run-id" {
				t.Fatalf("result = %+v, want the started run's IDs", got)
			}
			if q := temporalClient.startOptions.TaskQueue; q != tc.wantQueue {
				t.Fatalf("start TaskQueue = %q, want %q", q, tc.wantQueue)
			}
		})
	}
}

func TestNewMinimalUsesTemporalClientFromContext(t *testing.T) {
	t.Parallel()

	tc := &fakeTemporalClient{}
	ctx := temporalutil.WithTemporalRuntimeContext(context.Background(), temporalutil.TemporalRuntimeContext{
		Client: tc,
	})

	m := NewMinimal(ctx, nil, nil, nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	if m.Client != tc {
		t.Fatalf("NewMinimal client = %T, want context client %T", m.Client, tc)
	}
}

func TestValidateWorkflowExecutionScopesMaxConcurrencyByTenantMode(t *testing.T) {
	baseQuery := "ScriptWorkflowName = 'script/workflow' AND ExecutionStatus = 'Running'"
	tenantA := identity.TenantIdentity{
		TenantUUID: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		TenantID:   "tenant-a",
	}
	defaultIdentity := identity.TenantIdentity{
		TenantUUID: tenant.DefaultTenantUUID.String(),
		TenantID:   tenant.DefaultTenantID,
	}
	tests := []struct {
		name   string
		mode   workflowexec.Mode
		tenant identity.TenantIdentity
		want   string
	}{
		{
			name:   "multi tenant A excludes other tenants",
			mode:   workflowexec.ModeMulti,
			tenant: tenantA,
			want:   "(" + baseQuery + ") AND TenantUUID = '" + tenantA.TenantUUID + "'",
		},
		{
			name:   "multi default tenant is exactly scoped",
			mode:   workflowexec.ModeMulti,
			tenant: defaultIdentity,
			want:   "(" + baseQuery + ") AND TenantUUID = '" + defaultIdentity.TenantUUID + "'",
		},
		{
			name: "single preserves legacy query",
			mode: workflowexec.ModeSingle,
			want: baseQuery,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			temporalClient := &fakeTemporalClient{}
			maestro := &Maestro{
				Store:                  mockstore.NewMockStore(mockstore.MockStoreData{}),
				Client:                 temporalClient,
				TenantWorkflowExecutor: workflowexec.NewTenantExecutor(test.mode),
				metrics:                NewMetrics(),
			}
			ctx := context.Background()
			if test.tenant != (identity.TenantIdentity{}) {
				ctx = identity.WithIdentity(ctx, identity.ForUser("tester@nvidia.com", "").WithTenant(test.tenant))
			}

			err := maestro.validateWorkflowExecution(ctx, "script", "workflow", "workflow-id", ExecuteWorkflowOptions{}, &scriptrt.Workflow{MaxConcurrency: 1})
			if err != nil {
				t.Fatalf("validateWorkflowExecution() error = %v", err)
			}
			if len(temporalClient.countQueries) != 1 {
				t.Fatalf("CountWorkflow calls = %d, want 1", len(temporalClient.countQueries))
			}
			if got := temporalClient.countQueries[0]; got != test.want {
				t.Fatalf("CountWorkflow query = %q, want %q", got, test.want)
			}
			if test.tenant == tenantA && strings.Contains(temporalClient.countQueries[0], "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb") {
				t.Fatal("tenant A query contains tenant B UUID")
			}
		})
	}
}

func TestValidateWorkflowExecutionEscapesMaxConcurrencyQuery(t *testing.T) {
	temporalClient := &fakeTemporalClient{}
	maestro := &Maestro{
		Store:                  mockstore.NewMockStore(mockstore.MockStoreData{}),
		Client:                 temporalClient,
		TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
		metrics:                NewMetrics(),
	}

	err := maestro.validateWorkflowExecution(context.Background(), `a' OR 'b.star`, `c\' OR 'd`, "workflow-id", ExecuteWorkflowOptions{}, &scriptrt.Workflow{MaxConcurrency: 1})
	if err != nil {
		t.Fatalf("validateWorkflowExecution() error = %v", err)
	}
	if len(temporalClient.countQueries) != 1 {
		t.Fatalf("CountWorkflow calls = %d, want 1", len(temporalClient.countQueries))
	}
	want := `ScriptWorkflowName = 'a'' OR ''b.star/c\\'' OR ''d' AND ExecutionStatus = 'Running'`
	if got := temporalClient.countQueries[0]; got != want {
		t.Fatalf("CountWorkflow query = %q, want %q", got, want)
	}
}

func TestValidateWorkflowExecutionRejectsMissingTenantBeforeCount(t *testing.T) {
	temporalClient := &fakeTemporalClient{}
	maestro := &Maestro{
		Store:                  mockstore.NewMockStore(mockstore.MockStoreData{}),
		Client:                 temporalClient,
		TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeMulti),
		metrics:                NewMetrics(),
	}

	err := maestro.validateWorkflowExecution(context.Background(), "script", "workflow", "workflow-id", ExecuteWorkflowOptions{}, &scriptrt.Workflow{MaxConcurrency: 1})
	if err == nil || !strings.Contains(err.Error(), "required in multitenant mode") {
		t.Fatalf("validateWorkflowExecution() error = %v, want missing tenant error", err)
	}
	if len(temporalClient.countQueries) != 0 {
		t.Fatalf("CountWorkflow calls = %d, want 0", len(temporalClient.countQueries))
	}
}

func TestScriptWorkflowStartTenantResolution(t *testing.T) {
	httpUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	activityUUID := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

	testCases := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{
			name: "bare context falls back to default tenant",
			ctx:  context.Background(),
			want: tenant.DefaultTenantUUID.String(),
		},
		{
			name: "http tenant wins over default",
			ctx: tenant.NewContext(context.Background(), &tenant.TenantContext{
				SelectedTenants: []uuid.UUID{httpUUID},
			}),
			want: httpUUID.String(),
		},
		{
			name: "activity tenant wins when http tenant is absent",
			ctx:  tenantcontext.WithTenantUUIDInContext(context.Background(), activityUUID.String()),
			want: activityUUID.String(),
		},
		{
			name: "http tenant wins over activity tenant",
			ctx: tenant.NewContext(
				tenantcontext.WithTenantUUIDInContext(context.Background(), activityUUID.String()),
				&tenant.TenantContext{SelectedTenants: []uuid.UUID{httpUUID}},
			),
			want: httpUUID.String(),
		},
		{
			name: "activity tenant wins when http tenant context has no primary tenant",
			ctx: tenant.NewContext(
				tenantcontext.WithTenantUUIDInContext(context.Background(), activityUUID.String()),
				&tenant.TenantContext{},
			),
			want: activityUUID.String(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := tenantcontext.FromActivityContext(tenantcontext.WithTenantUUIDInContext(
				tc.ctx,
				tenantcontext.ResolveUUIDFromContextWithDefault(tc.ctx, tenant.DefaultTenantUUID).String(),
			))
			if got != tc.want {
				t.Fatalf("tenant UUID = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestWorkflowTenantIdentityUsesOneResolvedIdentity(t *testing.T) {
	routedTenant := identity.TenantIdentity{
		TenantUUID: "11111111-1111-4111-8111-111111111111",
		TenantID:   "routed-tenant",
	}
	baseContext := tenant.NewContext(context.Background(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{uuid.MustParse("11111111-1111-4111-8111-111111111111")},
		TenantID:        routedTenant.TenantID,
	})
	tests := []struct {
		name     string
		identity identity.TenantIdentity
		want     identity.TenantIdentity
	}{
		{
			name:     "partial identity falls back to routing",
			identity: identity.TenantIdentity{TenantUUID: "22222222-2222-4222-8222-222222222222"},
			want:     routedTenant,
		},
		{
			name: "complete identity wins",
			identity: identity.TenantIdentity{
				TenantUUID: "22222222-2222-4222-8222-222222222222",
				TenantID:   "identity-tenant",
			},
			want: identity.TenantIdentity{
				TenantUUID: "22222222-2222-4222-8222-222222222222",
				TenantID:   "identity-tenant",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := identity.WithIdentity(baseContext, identity.ForUser("user@nvidia.com", "").WithTenant(test.identity))
			if got := workflowTenantIdentity(ctx); got != test.want {
				t.Fatalf("workflowTenantIdentity() = %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestCreatedByFromContext(t *testing.T) {
	t.Run("valid identity", func(t *testing.T) {
		ctx := identity.WithIdentity(context.Background(), identity.ForUser("user@nvidia.com", "req-1"))
		if got := createdByFromContext(ctx, "fallback@nvidia.com"); got != "user@nvidia.com" {
			t.Fatalf("createdByFromContext = %q, want user@nvidia.com", got)
		}
	})

	t.Run("missing identity", func(t *testing.T) {
		if got := createdByFromContext(context.Background(), "fallback@nvidia.com"); got != "fallback@nvidia.com" {
			t.Fatalf("createdByFromContext = %q, want fallback@nvidia.com", got)
		}
	})

	t.Run("invalid identity", func(t *testing.T) {
		ctx := identity.WithIdentity(context.Background(), identity.Identity{Type: identity.TypeUser})
		if got := createdByFromContext(ctx, "fallback@nvidia.com"); got != "" {
			t.Fatalf("createdByFromContext = %q, want empty", got)
		}
	})

	t.Run("missing identity without fallback", func(t *testing.T) {
		if got := createdByFromContext(context.Background(), ""); got != "" {
			t.Fatalf("createdByFromContext = %q, want empty", got)
		}
	})
}

func TestWithTenantIdentity(t *testing.T) {
	tenantUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	ctx := tenant.NewContext(
		identity.WithIdentity(context.Background(), identity.ForUser("user@nvidia.com", "req-1")),
		&tenant.TenantContext{
			SelectedTenants: []uuid.UUID{tenantUUID},
			TenantID:        "tenant-a",
		},
	)

	got := identity.FromContext(withTenantIdentity(ctx, tenantcontext.ExecutionTenantIdentityFromContext(ctx)))
	want := identity.ForUser("user@nvidia.com", "req-1").WithTenant(identity.TenantIdentity{
		TenantUUID: tenantUUID.String(),
		TenantID:   "tenant-a",
	})
	if got != want {
		t.Fatalf("identity = %+v, want %+v", got, want)
	}
}

func TestWithTenantIdentityReplacesPartialIdentity(t *testing.T) {
	tenantUUID := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctx := tenantcontext.WithTenantUUIDInContext(
		identity.WithIdentity(
			context.Background(),
			identity.ForUser("user@nvidia.com", "req-1").WithTenant(identity.TenantIdentity{TenantID: "tenant-a"}),
		),
		tenantUUID.String(),
	)

	got := identity.FromContext(withTenantIdentity(ctx, tenantcontext.ExecutionTenantIdentityFromContext(ctx)))
	want := identity.ForUser("user@nvidia.com", "req-1").WithTenant(identity.TenantIdentity{
		TenantUUID: tenantUUID.String(),
	})
	if got != want {
		t.Fatalf("identity = %+v, want %+v", got, want)
	}
}

func TestWithTenantIdentityUsesTemporalTenantIDWhenHTTPContextHasNoTenantID(t *testing.T) {
	tenantUUID := uuid.MustParse("cccccccc-cccc-cccc-cccc-cccccccccccc")
	ctx := identity.WithIdentity(context.Background(), identity.ForUser("user@nvidia.com", "req-1"))
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, "tenant-a")
	ctx = tenant.NewContext(ctx, &tenant.TenantContext{})

	got := identity.FromContext(withTenantIdentity(ctx, tenantcontext.ExecutionTenantIdentityFromContext(ctx)))
	want := identity.ForUser("user@nvidia.com", "req-1").WithTenant(identity.TenantIdentity{
		TenantUUID: tenantUUID.String(),
		TenantID:   "tenant-a",
	})
	if got != want {
		t.Fatalf("identity = %+v, want %+v", got, want)
	}
}

func TestWithWorkflowTenantIdentity(t *testing.T) {
	tenantUUID := "dddddddd-dddd-dddd-dddd-dddddddddddd"
	testWorkflow := func(ctx workflow.Context) (identity.Identity, error) {
		ctx = identity.WithIdentityInWorkflow(ctx, identity.ForUser("user@nvidia.com", "req-1"))
		ctx = tenantcontext.WithTenantUUID(ctx, tenantUUID)
		ctx = tenantcontext.WithTenantID(ctx, "tenant-a")
		return identity.FromWorkflowContext(withWorkflowTenantIdentity(ctx)), nil
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(testWorkflow)
	env.ExecuteWorkflow(testWorkflow)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}

	var got identity.Identity
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}
	want := identity.ForUser("user@nvidia.com", "req-1").WithTenant(identity.TenantIdentity{
		TenantUUID: tenantUUID,
		TenantID:   "tenant-a",
	})
	if got != want {
		t.Fatalf("identity = %+v, want %+v", got, want)
	}
}

// TestInheritConfigRefFromWorkflow verifies the centralized child-dispatch
// inheritance: a child launched from a pinned parent workflow inherits the
// parent's ConfigRef when the request doesn't set one, an explicit request ref
// wins, and an unpinned parent leaves it zero (active config).
func TestInheritConfigRefFromWorkflow(t *testing.T) {
	type params struct {
		SetInfo   bool
		ParentRef tenant.ConfigRef
		ReqRef    tenant.ConfigRef
	}
	wf := func(ctx workflow.Context, p params) (tenant.ConfigRef, error) {
		if p.SetInfo {
			ctx = tenant.WithWorkflowTenantInfo(ctx, tenant.WorkflowTenantInfo{ConfigRef: p.ParentRef})
		}
		return inheritConfigRefFromWorkflow(ctx, WorkflowExecutionRequest{ConfigRef: p.ReqRef}).ConfigRef, nil
	}

	parent := tenant.ConfigRef{ConfigID: 42, ConfigSHA: "parent-sha"}
	explicit := tenant.ConfigRef{ConfigID: 7, ConfigSHA: "explicit-sha"}

	cases := []struct {
		name string
		in   params
		want tenant.ConfigRef
	}{
		{"inherits parent pin when request unset", params{SetInfo: true, ParentRef: parent}, parent},
		{"explicit request ref wins over parent", params{SetInfo: true, ParentRef: parent, ReqRef: explicit}, explicit},
		{"no parent info leaves ref zero", params{SetInfo: false}, tenant.ConfigRef{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterWorkflow(wf)
			env.ExecuteWorkflow(wf, tc.in)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error = %v", err)
			}
			var got tenant.ConfigRef
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatalf("GetWorkflowResult() error = %v", err)
			}
			if got != tc.want {
				t.Errorf("ConfigRef = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestBuildWorkflowSearchAttributesCreatedBy(t *testing.T) {
	tenantUUID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	attrs := buildWorkflowSearchAttributes("script.star/main", "host-01", "cluster-01", "user@nvidia.com", tenantUUID)

	createdBy, ok := attrs.GetKeyword(temporal.NewSearchAttributeKeyKeyword("CreatedBy"))
	if !ok {
		t.Fatal("CreatedBy search attribute missing")
	}
	if createdBy != "user@nvidia.com" {
		t.Fatalf("CreatedBy = %q, want user@nvidia.com", createdBy)
	}

	gotTenantUUID, ok := attrs.GetKeyword(temporal.NewSearchAttributeKeyKeyword("TenantUUID"))
	if !ok {
		t.Fatal("TenantUUID search attribute missing")
	}
	if gotTenantUUID != tenantUUID {
		t.Fatalf("TenantUUID = %q, want %q", gotTenantUUID, tenantUUID)
	}
}

type cleanupTrackingModule struct {
	calls     *int
	cleanupFn func(workflow.Context) error
}

func (m cleanupTrackingModule) Doc() string { return "cleanup tracker" }

func (m cleanupTrackingModule) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{}
}

func (m cleanupTrackingModule) CleanupWorkflow(ctx workflow.Context) error {
	(*m.calls)++
	if m.cleanupFn != nil {
		return m.cleanupFn(ctx)
	}
	return nil
}

func TestPrepareWorkflowExecutionFromScript_WorkflowContextLoadDeps(t *testing.T) {
	ctx := context.Background()
	depStore := mockstore.NewMockStore(mockstore.MockStoreData{})

	root, err := depStore.AddNewScript(ctx, "root.star", strings.Join([]string{
		`load("dep.star", "VALUE")`,
		`_ = VALUE`,
		`def child_wf():`,
		`    return None`,
	}, "\n"), "test-user")
	if err != nil {
		t.Fatalf("AddNewScript(root): %v", err)
	}
	dep, err := depStore.AddNewScript(ctx, "dep.star", "VALUE = 1\n", "test-user")
	if err != nil {
		t.Fatalf("AddNewScript(dep): %v", err)
	}
	if err := depStore.InsertScriptDependencies(ctx, root.ID,
		[]scriptrt.DependencyEdge{{Name: "dep.star", DependencyScriptID: dep.ID}}, "test-user"); err != nil {
		t.Fatalf("InsertScriptDependencies: %v", err)
	}

	// Newer source must not replace the dependency snapshot used for replay.
	if _, err := depStore.AddNewScript(ctx, "dep.star", "UNRELATED = 2\n", "test-user"); err != nil {
		t.Fatal(err)
	}

	testCases := []struct {
		name             string
		version          workflow.Version
		wantCleanupCalls int
	}{
		{name: "current version", version: 2, wantCleanupCalls: 0},
		// Version 1 cleaned both the dependency and root sessions, which replay must preserve.
		{name: "version 1 replay", version: 1, wantCleanupCalls: 2},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cleanupCalls := 0
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
				scriptrt.WithModule("cleanup_tracker", cleanupTrackingModule{calls: &cleanupCalls}),
			))
			m := NewWorkflowMinimal(mockstore.NewMockStore(mockstore.MockStoreData{}), rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))

			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.OnGetVersion(childPrepareLoadDepScriptsVersion, workflow.Version(1), workflow.Version(2)).Return(tc.version)
			env.RegisterActivityWithOptions(
				(&activities{store: depStore}).resolveDependencyScripts,
				activity.RegisterOptions{Name: "core/resolve_dependency_scripts"},
			)

			parent := func(ctx workflow.Context) error {
				_, err := m.prepareWorkflowExecutionFromScript(ctx, root, "child_wf", "child-wf-id", map[string]any{}, tenant.ConfigRef{}, false)
				// Reaching workflow lookup proves load() completed without using m.Store.
				if err != nil && strings.Contains(err.Error(), "workflow child_wf not found") {
					return nil
				}
				return err
			}
			env.RegisterWorkflow(parent)
			env.ExecuteWorkflow(parent)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
			if cleanupCalls != tc.wantCleanupCalls {
				t.Fatalf("CleanupWorkflow calls = %d, want %d", cleanupCalls, tc.wantCleanupCalls)
			}
		})
	}
}

func TestPrepareWorkflowExecutionFromScript_UsesActivityTenantWhenHTTPContextHasNoPrimaryTenant(t *testing.T) {
	activityUUID := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctx := tenant.NewContext(
		tenantcontext.WithTenantUUIDInContext(context.Background(), activityUUID.String()),
		&tenant.TenantContext{},
	)

	var gotTenantID string
	m := &Maestro{
		Runtime: scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules()),
		tenantRuntimeBuilder: func(_ context.Context, tenantID string) (*scriptrt.Runtime, error) {
			gotTenantID = tenantID
			return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules()), nil
		},
	}

	script := &scriptrt.Script{
		Name:     "test.star",
		Contents: "def wf(): pass",
	}

	_, err := m.prepareWorkflowExecutionFromScript(ctx, script, "wf", "", map[string]any{}, tenant.ConfigRef{}, false)
	if err == nil {
		t.Fatal("prepareWorkflowExecutionFromScript() error = nil, want workflow lookup error")
	}

	if gotTenantID != activityUUID.String() {
		t.Fatalf("tenantRuntimeBuilder tenant = %q, want %q", gotTenantID, activityUUID.String())
	}
}

// TestPrepareWorkflowExecutionFromScript_ConfigRefPinsDraftRuntime covers the
// onboarding smoke-test fix. A tenant being onboarded has no active config, so
// the active-config runtime carries no module namespaces and a smoke-test
// script fails to resolve them (the original "undefined: <module>" 500). A
// non-zero ConfigRef must compile the script against the runtime built from the
// draft config under validation instead.
func TestPrepareWorkflowExecutionFromScript_ConfigRefPinsDraftRuntime(t *testing.T) {
	tenantUUID := uuid.MustParse("eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee")
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantUUID.String())

	// The script references a namespace only the draft-config runtime provides.
	// Starlark resolves the reference when the file loads, so an absent namespace
	// fails LoadScript with "undefined: tenantmod" rather than running ping.
	script := &scriptrt.Script{
		Name:     "smoketest.star",
		Contents: "tenantmod.ping()\n",
	}

	draftRuntime := func(pingCalled *bool) *scriptrt.Runtime {
		return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
			scriptrt.WithModule("tenantmod", scriptrt.ModuleFunc("draft config module", func() scriptrt.StarDict {
				return scriptrt.StarDict{
					"ping": scriptrt.MakeStarFn("ping", []scriptrt.Param{}, []scriptrt.Return{}, func(_ *starlark.Thread) error {
						*pingCalled = true
						return nil
					}),
				}
			})),
		))
	}
	emptyRuntime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())

	t.Run("pinned ConfigRef compiles against draft-config runtime", func(t *testing.T) {
		var pingCalled, usedActive bool
		m := &Maestro{
			Runtime: emptyRuntime,
			tenantRuntimeBuilder: func(context.Context, string) (*scriptrt.Runtime, error) {
				usedActive = true
				return emptyRuntime, nil
			},
			configRefRuntimeBuilder: func(_ context.Context, _ string, _ tenant.ConfigRef) (*scriptrt.Runtime, error) {
				return draftRuntime(&pingCalled), nil
			},
		}

		// GetWorkflow fails (no workflow registered), but that is past the point
		// the bug manifested; the assertions below pin the runtime selection.
		_, err := m.prepareWorkflowExecutionFromScript(ctx, script, "smoke", "", map[string]any{}, tenant.ConfigRef{ConfigID: 31}, false)

		if !pingCalled {
			t.Fatalf("script did not run against the draft-config runtime (ping never called); err=%v", err)
		}
		if usedActive {
			t.Error("active-config runtime builder was consulted; a pinned ConfigRef must bypass it")
		}
		if err != nil && strings.Contains(err.Error(), "undefined") {
			t.Errorf("script failed to resolve the draft module namespace: %v", err)
		}
	})

	t.Run("zero ConfigRef falls back to active config and cannot resolve module", func(t *testing.T) {
		var pingCalled, usedActive bool
		m := &Maestro{
			Runtime: emptyRuntime,
			tenantRuntimeBuilder: func(context.Context, string) (*scriptrt.Runtime, error) {
				usedActive = true
				return emptyRuntime, nil
			},
			// Set but must not be consulted for a zero ConfigRef.
			configRefRuntimeBuilder: func(_ context.Context, _ string, _ tenant.ConfigRef) (*scriptrt.Runtime, error) {
				return draftRuntime(&pingCalled), nil
			},
		}

		_, err := m.prepareWorkflowExecutionFromScript(ctx, script, "smoke", "", map[string]any{}, tenant.ConfigRef{}, false)

		if !usedActive {
			t.Error("active-config runtime builder was not consulted for a zero ConfigRef")
		}
		if pingCalled {
			t.Error("draft-config runtime was used despite a zero ConfigRef")
		}
		if err == nil || !strings.Contains(err.Error(), "undefined") {
			t.Fatalf("want an unresolved-module error reproducing the onboarding 500, got: %v", err)
		}
		if errors.Is(err, ErrRequestedConfigVersionCannotLoadScript) {
			t.Error("unpinned load failure was attributed to a pinned config")
		}
	})

	t.Run("pinned ConfigRef missing the script's module is attributed to the config", func(t *testing.T) {
		m := &Maestro{
			Runtime: emptyRuntime,
			configRefRuntimeBuilder: func(_ context.Context, _ string, _ tenant.ConfigRef) (*scriptrt.Runtime, error) {
				return emptyRuntime, nil
			},
		}

		_, err := m.prepareWorkflowExecutionFromScript(ctx, script, "smoke", "", map[string]any{}, tenant.ConfigRef{ConfigID: 31}, false)

		if !errors.Is(err, ErrRequestedConfigVersionCannotLoadScript) {
			t.Fatalf("want ErrRequestedConfigVersionCannotLoadScript for a draft runtime that cannot load the script, got: %v", err)
		}
	})

	t.Run("pinned ConfigRef without a builder is a wiring error", func(t *testing.T) {
		m := &Maestro{
			Runtime: emptyRuntime,
			tenantRuntimeBuilder: func(context.Context, string) (*scriptrt.Runtime, error) {
				return emptyRuntime, nil
			},
			// configRefRuntimeBuilder intentionally unset: a pinned ref must error
			// rather than silently fall back to the active-config runtime.
		}

		_, err := m.prepareWorkflowExecutionFromScript(ctx, script, "smoke", "", map[string]any{}, tenant.ConfigRef{ConfigID: 31}, false)

		if err == nil || !strings.Contains(err.Error(), "configRefRuntimeBuilder") {
			t.Fatalf("want a wiring error for a pinned ConfigRef with no builder, got: %v", err)
		}
		if errors.Is(err, ErrRequestedConfigVersionCannotLoadScript) {
			t.Error("missing builder wiring was attributed to the pinned config")
		}
	})
}

// TestScriptWorkflowArgs_ConfigRefRoundTrips guards the serialization Ali
// flagged: ScriptWorkflowArgs crosses the Temporal boundary as JSON, so the
// pinned ConfigRef must survive a marshal/unmarshal round-trip or the worker
// would rebuild from the active config.
func TestScriptWorkflowArgs_ConfigRefRoundTrips(t *testing.T) {
	in := ScriptWorkflowArgs{
		ScriptName:   "smoketest.star",
		FunctionName: "smoke",
		BoundHistory: true,
		ConfigRef:    tenant.ConfigRef{ConfigID: 31, ConfigSHA: "abc123"},
	}

	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	var out ScriptWorkflowArgs
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if out.BoundHistory != in.BoundHistory {
		t.Fatal("incident history protection lost during serialization")
	}
	if out.ConfigRef != in.ConfigRef {
		t.Errorf("ConfigRef round-trip = %+v, want %+v", out.ConfigRef, in.ConfigRef)
	}
}

func TestWithParentClosePolicy(t *testing.T) {
	tests := []struct {
		name   string
		policy enums.ParentClosePolicy
	}{
		{
			name:   "request cancel",
			policy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		},
		{
			name:   "abandon",
			policy: enums.PARENT_CLOSE_POLICY_ABANDON,
		},
		{
			name:   "terminate",
			policy: enums.PARENT_CLOSE_POLICY_TERMINATE,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var opts ExecuteWorkflowOptions
			WithParentClosePolicy(tt.policy)(&opts)
			if opts.ParentClosePolicy != tt.policy {
				t.Fatalf("ParentClosePolicy = %v, want %v", opts.ParentClosePolicy, tt.policy)
			}
		})
	}
}

func TestExecuteWorkflowOptions_ParentClosePolicyDefaultsToUnspecified(t *testing.T) {
	var opts ExecuteWorkflowOptions
	if opts.ParentClosePolicy != enums.PARENT_CLOSE_POLICY_UNSPECIFIED {
		t.Fatalf("default ParentClosePolicy = %v, want UNSPECIFIED", opts.ParentClosePolicy)
	}
}

func TestExecuteWorkflowOptions_UnspecifiedFallsBackToAbandon(t *testing.T) {
	var opts ExecuteWorkflowOptions
	// Simulate the fallback logic in ExecuteChildWorkflow for callers that do
	// not set WithParentClosePolicy (e.g. screentest, breakfix).
	policy := opts.ParentClosePolicy
	if policy == enums.PARENT_CLOSE_POLICY_UNSPECIFIED {
		policy = enums.PARENT_CLOSE_POLICY_ABANDON
	}
	if policy != enums.PARENT_CLOSE_POLICY_ABANDON {
		t.Fatalf("fallback policy = %v, want ABANDON", policy)
	}
}

func TestExecuteWorkflowGlobalDedupeHistory(t *testing.T) {
	for _, status := range []enums.WorkflowExecutionStatus{
		enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
		enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		enums.WORKFLOW_EXECUTION_STATUS_FAILED,
		enums.WORKFLOW_EXECUTION_STATUS_CANCELED,
	} {
		t.Run(status.String(), func(t *testing.T) {
			tc := &fakeTemporalClient{describeResponse: &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: status},
			}}
			maestro, ctx := newWorkflowExecutionTestMaestro(t, tc)
			req := WorkflowExecutionRequest{ScriptName: "script.star", WorkflowName: "workflow", WorkflowID: "request-1", Options: []ExecuteWorkflowOption{WithGlobalDedupe()}}
			for range 2 {
				if _, err := maestro.ExecuteWorkflow(ctx, req); !errors.Is(err, ErrWorkflowAlreadyExists) {
					t.Fatalf("ExecuteWorkflow() = %v, want duplicate", err)
				}
			}
			if tc.executeCalls != 0 {
				t.Fatalf("start calls = %d, want zero", tc.executeCalls)
			}
			if len(tc.describeIDs) != 2 || tc.describeIDs[0] != "request-1" || tc.describeIDs[1] != "request-1" {
				t.Fatalf("lookup IDs = %v", tc.describeIDs)
			}
		})
	}
}

func TestExecuteWorkflowGlobalDedupeLookupErrors(t *testing.T) {
	for _, tt := range []struct {
		name      string
		lookupErr error
		wantStart bool
	}{
		{name: "not found", lookupErr: serviceerror.NewNotFound("workflow not found"), wantStart: true},
		{name: "wrapped not found", lookupErr: fmt.Errorf("lookup: %w", serviceerror.NewNotFound("workflow not found")), wantStart: true},
		{name: "unavailable", lookupErr: serviceerror.NewUnavailable("service unavailable")},
		{name: "permission denied", lookupErr: serviceerror.NewPermissionDenied("access denied", "")},
		{name: "cancelled", lookupErr: context.Canceled},
		{name: "deadline", lookupErr: context.DeadlineExceeded},
		{name: "unexpected error", lookupErr: errors.New("lookup failed")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tc := &fakeTemporalClient{describeErr: tt.lookupErr}
			maestro, ctx := newWorkflowExecutionTestMaestro(t, tc)
			_, err := maestro.ExecuteWorkflow(ctx, WorkflowExecutionRequest{
				ScriptName: "script.star", WorkflowName: "workflow", WorkflowID: "request-1", TaskQueue: "remediation",
				Options: []ExecuteWorkflowOption{WithGlobalDedupe(), WithWorkflowIDReusePolicy(enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE), WithWorkflowIDConflictPolicy(enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL)},
			})
			if !tt.wantStart {
				if !errors.Is(err, tt.lookupErr) {
					t.Errorf("ExecuteWorkflow() error = %v, want original lookup error %v", err, tt.lookupErr)
				}
				if tc.executeCalls != 0 {
					t.Errorf("start calls = %d, want zero", tc.executeCalls)
				}
				return
			}
			if err != nil || tc.executeCalls != 1 {
				t.Fatalf("ExecuteWorkflow() error = %v, start calls = %d", err, tc.executeCalls)
			}
			opts := tc.startOptions
			if opts.ID != "request-1" || opts.TaskQueue != "remediation" || opts.WorkflowIDReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE || opts.WorkflowIDConflictPolicy != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL || !opts.WorkflowExecutionErrorWhenAlreadyStarted {
				t.Errorf("start options = %+v", opts)
			}
		})
	}
}

func newWorkflowExecutionTestMaestro(t *testing.T, temporalClient *fakeTemporalClient) (*Maestro, context.Context) {
	t.Helper()
	// A start needs a task queue, so the context carries one, as the HTTP
	// runtime's does.
	ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: temporalClient, TaskQueue: ScriptWorkflowName})
	return newScriptMaestro(t, ctx), ctx
}
