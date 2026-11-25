// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package orchestration

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	knowledgestar "github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type launchHooks struct {
	prepares, successes, failures atomic.Int32
	reportErr                     error
	prepare                       func() (*PreparedLaunch, error)
}

func (h *launchHooks) PrepareFactLaunch(_ context.Context, _ *scriptrt.Entrypoint, _ Trigger, _ *knowledge.Fact, id string) (*PreparedLaunch, error) {
	h.prepares.Add(1)
	if h.prepare != nil {
		return h.prepare()
	}
	return &PreparedLaunch{Args: map[string]any{"run": id}}, nil
}

func (h *launchHooks) FactLaunchSucceeded(context.Context, *PreparedLaunch, client.WorkflowRun) error {
	h.successes.Add(1)
	return h.reportErr
}

func (h *launchHooks) FactLaunchFailed(context.Context, *PreparedLaunch, error) error {
	h.failures.Add(1)
	return h.reportErr
}

type confirmedRun struct {
	client.WorkflowRun
	id, runID string
}

func (r *confirmedRun) GetID() string    { return r.id }
func (r *confirmedRun) GetRunID() string { return r.runID }

type orchestrationClient struct {
	client.Client
	runs        map[string]*workflowservice.DescribeWorkflowExecutionResponse
	describeErr error
	describeFn  func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
}

func (c *orchestrationClient) DescribeWorkflowExecution(ctx context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if c.describeFn != nil {
		return c.describeFn(ctx, id, runID)
	}
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	if response, ok := c.runs[id]; ok {
		return response, nil
	}
	return nil, serviceerror.NewNotFound("not started")
}

func (c *orchestrationClient) GetWorkflow(_ context.Context, id, runID string) client.WorkflowRun {
	return &confirmedRun{id: id, runID: runID}
}

func (c *orchestrationClient) confirm(id, runID string, status enums.WorkflowExecutionStatus) {
	c.runs[id] = &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &common.WorkflowExecution{WorkflowId: id, RunId: runID}, Status: status,
	}}
}

type countingGraph struct {
	knowledge.Graph
	queries      int
	queryErr     error
	observations []*knowledge.Fact
}

func (g *countingGraph) Query(ctx context.Context, q *knowledge.Query, options ...knowledge.QueryOption) (iter.Seq2[*knowledge.Fact, error], *knowledge.QueryStats, error) {
	g.queries++
	if g.queryErr != nil {
		return nil, nil, g.queryErr
	}
	if g.observations != nil {
		return func(yield func(*knowledge.Fact, error) bool) {
			for _, fact := range g.observations {
				if !yield(fact, nil) {
					return
				}
			}
		}, &knowledge.QueryStats{}, nil
	}
	return g.Graph.Query(ctx, q, options...)
}

type controllerFixture struct {
	controller *Controller
	ctx        context.Context
	pool       *pgxpool.Pool
	store      *mockstore.MockStore
	runs       *RunStore
	graph      *countingGraph
	client     *orchestrationClient
	hooks      *launchHooks
	worker     *workertest.RecordingWorker
	entrypoint *scriptrt.Entrypoint
	trigger    Trigger
	fact       *knowledge.Fact
	starts     int
	request    core.WorkflowExecutionRequest
	executeErr error
}

func newControllerFixture(t *testing.T, suffix string) *controllerFixture {
	t.Helper()
	f := &controllerFixture{
		pool: dbtest.NewMaestroTestDB(t), hooks: &launchHooks{},
		client: &orchestrationClient{runs: make(map[string]*workflowservice.DescribeWorkflowExecutionResponse)},
		worker: workertest.NewRecordingWorker(),
	}
	f.ctx = tenantcontext.WithTenantIDInContext(tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString()), "tenant-test")
	f.ctx = temporalutil.WithClient(f.ctx, f.client)
	f.runs = NewRunStore(f.pool)
	f.graph = &countingGraph{Graph: knowledge.New(f.pool)}
	script := scriptrt.Script{ID: uuid.New(), Name: "facts.star", Contents: factWorkflowScript + `
breakfix.on_fact("repair_drain", wf, "slurm", slurm.facts.node_state, match={"state": "DRAIN"})
` + suffix}
	f.store = mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{script}})
	var rt *scriptrt.Runtime
	runtime := &ControllerRuntime{
		Graph: f.graph, Store: f.store, Runs: f.runs,
		WorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeMulti),
		ExecuteWorkflow: func(_ context.Context, request core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
			f.starts++
			f.request = request
			if f.executeErr != nil {
				return nil, f.executeErr
			}
			runID := uuid.NewString()
			f.client.confirm(request.WorkflowID, runID, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
			return &confirmedRun{id: request.WorkflowID, runID: runID}, nil
		},
	}
	var err error
	f.controller, err = NewController("breakfix", f.hooks, f.worker, ControllerConfig{
		Runtime: runtime,
	})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := knowledgestar.NewFactCatalog(map[string]*knowledge.Fact{
		"node_state":        {System: "slurm", Properties: []knowledge.Property{{Type: "fact_type", Value: "node_state"}}},
		"all_nodes":         {System: "slurm"},
		"all_nodes_alias":   {System: "slurm"},
		"down_nodes":        {System: "slurm", Properties: []knowledge.Property{{Type: "state", Value: "DOWN"}}},
		"multi_state":       {System: "slurm", Properties: []knowledge.Property{{Type: "state", Value: "DOWN"}, {Type: "state", Value: "DRAIN"}}},
		"multi_state_alias": {System: "slurm", Properties: []knowledge.Property{{Type: "state", Value: "DRAIN"}, {Type: "state", Value: "DOWN"}, {Type: "state", Value: "DOWN"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	otherController, err := NewController("other", f.hooks, workertest.NewRecordingWorker(), ControllerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	rt = scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)), scriptrt.WithModule("breakfix", f.controller),
		scriptrt.WithModule("other", otherController),
		scriptrt.WithModule("slurm", scriptrt.ModuleFunc("Slurm facts", func() scriptrt.StarDict {
			return scriptrt.StarDict{"facts": scriptrt.MakeStarValue("Facts", catalog)}
		}))))
	session, err := rt.LoadScript(&script)
	if err != nil {
		t.Fatal(err)
	}
	if err = core.PersistEntrypoints(f.ctx, f.store, session); err != nil {
		t.Fatal(err)
	}
	f.entrypoint, err = session.GetEntrypoint(scriptrt.EntrypointTypeOnFact, "repair_drain")
	if err != nil {
		t.Fatal(err)
	}
	trigger, err := scriptrt.GetEntrypointOpt[Trigger](f.entrypoint, "opts")
	if err != nil {
		t.Fatal(err)
	}
	f.trigger = *trigger
	_, err = f.graph.Insert(f.ctx, []*knowledge.Fact{{System: "slurm", SystemKey: "node-001", Properties: []knowledge.Property{
		{Type: "fact_type", Value: "node_state"},
		{Type: "hostname", Value: "node-001"},
		{Type: "state", Value: "DOWN"},
		{Type: "state", Value: "DRAIN"},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	observations, err := f.controller.queryFacts(f.ctx, f.trigger)
	if err != nil || len(observations) != 1 {
		t.Fatalf("observations=%v error=%v", observations, err)
	}
	f.fact = observations[0]
	f.graph.queries = 0
	return f
}

func (f *controllerFixture) loadRun(t *testing.T) *Run {
	t.Helper()
	id, err := f.controller.workflowID(f.ctx, f.entrypoint, f.fact)
	if err != nil {
		t.Fatal(err)
	}
	run, err := f.runs.Get(f.ctx, "breakfix", id)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

func TestControllerPollLaunchAndDeduplication(t *testing.T) {
	f := newControllerFixture(t, `
breakfix.on_fact("repair_down", wf, "slurm", slurm.facts.node_state, match={"state": "DOWN"})
other.on_fact("other_drain", wf, "slurm", slurm.facts.node_state, match={"state": "DRAIN"})
`)
	if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if f.graph.queries != 1 || f.starts != 2 || f.hooks.prepares.Load() != 2 {
		t.Fatalf("queries=%d starts=%d prepares=%d", f.graph.queries, f.starts, f.hooks.prepares.Load())
	}
	run := f.loadRun(t)
	if run.TemporalRunID == nil || run.IngestionState != Ingesting || run.Source != "slurm" || run.SystemKey != "node-001" || run.Fact != "node_state" {
		t.Fatalf("unexpected run: %+v", run)
	}
	if f.request.ScriptID == nil || *f.request.ScriptID != f.entrypoint.ScriptID() || f.request.TaskQueue != f.worker.TaskQueue() {
		t.Fatalf("unpinned workflow request: %+v", f.request)
	}
	var opts core.ExecuteWorkflowOptions
	for _, apply := range f.request.Options {
		apply(&opts)
	}
	if !opts.AuthoritativeWorkflowID || opts.WorkflowIDReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE || opts.WorkflowIDConflictPolicy != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL {
		t.Fatalf("unsafe workflow options: %+v", opts)
	}
	if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if f.starts != 2 || f.hooks.prepares.Load() != 2 {
		t.Fatalf("repeated poll relaunched: starts=%d", f.starts)
	}
	later := *f.fact
	later.ValidFrom = later.ValidFrom.Add(time.Minute)
	started, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, &later)
	if err != nil || !started {
		t.Fatalf("later observation started=%v error=%v", started, err)
	}
}

func TestControllerMaintenanceDefersAdmission(t *testing.T) {
	f := newControllerFixture(t, "")
	if err := f.store.SetWorkflowPauseOnMaintenance(f.ctx, f.entrypoint.ScriptName(), f.entrypoint.WorkflowName(), true); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.BulkDisableWorkflowsForMaintenance(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if f.starts != 0 || f.graph.queries != 0 {
		t.Fatal("paused workflow queried or launched")
	}
	pending, err := f.runs.ListPending(f.ctx, "breakfix")
	if err != nil || len(pending) != 0 {
		t.Fatalf("maintenance created runs: %v error=%v", pending, err)
	}
	if _, err = f.store.BulkEnableWorkflowsForMaintenance(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err = f.controller.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if f.starts != 1 {
		t.Fatalf("starts after maintenance=%d", f.starts)
	}
}

func TestControllerLaunchOutcomes(t *testing.T) {
	for _, scenario := range []string{"skip", "prepare failure", "start failure", "ambiguous start", "canceled start", "maintenance race", "circuit breaker race", "capacity race"} {
		t.Run(scenario, func(t *testing.T) {
			f := newControllerFixture(t, "")
			switch scenario {
			case "skip":
				f.hooks.prepare = func() (*PreparedLaunch, error) { return nil, nil }
			case "prepare failure":
				f.hooks.prepare = func() (*PreparedLaunch, error) { return nil, fmt.Errorf("prepare failed") }
			case "start failure":
				f.executeErr = errors.New("launch rejected")
			case "ambiguous start":
				f.executeErr = context.DeadlineExceeded
			case "canceled start":
				f.executeErr = serviceerror.NewCanceled("start request canceled")
			case "maintenance race":
				f.executeErr = core.ErrEntrypointDisabled
			case "circuit breaker race":
				f.executeErr = core.ErrCircuitBreakerOpen
			case "capacity race":
				f.executeErr = core.ErrMaxConcurrencyExceeded
			}
			started, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
			if scenario == "maintenance race" || scenario == "circuit breaker race" || scenario == "capacity race" {
				id, idErr := f.controller.workflowID(f.ctx, f.entrypoint, f.fact)
				if idErr != nil {
					t.Fatal(idErr)
				}
				blocked, getErr := f.runs.Get(f.ctx, "breakfix", id)
				if getErr != nil || blocked.IngestionState != Blocked || blocked.LaunchAttemptedAt != nil || blocked.IngestionReason != f.executeErr.Error() {
					t.Fatalf("deferral not blocked: %+v error=%v", blocked, getErr)
				}
				if err != nil || started {
					t.Fatalf("deferral started=%v error=%v", started, err)
				}
				f.executeErr = nil
				if err = f.controller.ReconcileFactTriggers(f.ctx); err != nil {
					t.Fatal(err)
				}
				retried := f.loadRun(t)
				if f.starts != 2 || retried.TemporalRunID == nil || retried.ID != blocked.ID || !retried.IngestionDeadline.After(blocked.IngestionDeadline) {
					t.Fatal("blocked observation did not retry with the same run and a fresh deadline")
				}
				return
			}
			run := f.loadRun(t)
			switch scenario {
			case "skip":
				if err != nil || started || run.IngestionState != Skipped || f.starts != 0 {
					t.Fatalf("skip: %+v error=%v", run, err)
				}
			case "prepare failure", "start failure":
				if err == nil || started || run.IngestionState != IngestionFailed {
					t.Fatalf("failure: %+v error=%v", run, err)
				}
				if scenario == "prepare failure" && f.starts != 0 {
					t.Fatal("preparation failure attempted a Temporal start")
				}
			case "ambiguous start", "canceled start":
				if !errors.Is(err, f.executeErr) || started || run.TemporalRunID != nil || run.IngestionState != Ingesting || f.hooks.failures.Load() != 0 {
					t.Fatalf("uncertain start: %+v error=%v", run, err)
				}
				f.client.confirm(run.WorkflowID, uuid.NewString(), enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
				if err = f.controller.ReconcileFactTriggers(f.ctx); err != nil {
					t.Fatal(err)
				}
				if f.starts != 1 || f.hooks.prepares.Load() != 1 || f.loadRun(t).TemporalRunID == nil {
					t.Fatal("confirmation relaunched or remained incomplete")
				}
			}
		})
	}
}

func TestControllerBlockingAfterIngestionTimeout(t *testing.T) {
	for _, rejection := range []struct {
		name  string
		cause error
	}{
		{"maintenance", core.ErrEntrypointDisabled},
		{"circuit breaker", core.ErrCircuitBreakerOpen},
		{"capacity", core.ErrMaxConcurrencyExceeded},
	} {
		t.Run(rejection.name, func(t *testing.T) {
			f := newControllerFixture(t, "")
			f.executeErr = rejection.cause
			f.controller.config.IngestionTimeout = time.Second
			execute := f.controller.config.Runtime.ExecuteWorkflow
			var originalID uuid.UUID
			f.controller.config.Runtime.ExecuteWorkflow = func(ctx context.Context, request core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				execution, launchErr := execute(ctx, request)
				if launchErr == nil {
					return execution, nil
				}
				// Expire the run after rejection but before blockLaunch records it.
				run := f.loadRun(t)
				originalID = run.ID
				<-ctx.Done()
				if reconcileErr := f.controller.reconcileRuns(f.ctx); reconcileErr != nil {
					t.Fatal(reconcileErr)
				}
				if stored := f.loadRun(t); stored.IngestionState != IngestionTimeout || stored.LaunchAttemptedAt == nil {
					t.Fatalf("run did not time out before blocking: %+v", stored)
				}
				return execution, launchErr
			}
			started, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
			if err != nil || started {
				t.Fatalf("deferral started=%v error=%v", started, err)
			}
			id, err := f.controller.workflowID(f.ctx, f.entrypoint, f.fact)
			if err != nil {
				t.Fatal(err)
			}
			blocked, err := f.runs.Get(f.ctx, "breakfix", id)
			if err != nil || blocked.ID != originalID || blocked.IngestionState != Blocked || blocked.LaunchAttemptedAt != nil || blocked.IngestionCompletedAt != nil {
				t.Fatalf("timed-out deferral did not become blocked: %+v error=%v", blocked, err)
			}
			f.executeErr = nil
			if err = f.controller.ReconcileFactTriggers(f.ctx); err != nil {
				t.Fatal(err)
			}
			if run := f.loadRun(t); f.starts != 2 || run.ID != originalID || run.TemporalRunID == nil {
				t.Fatalf("observation did not launch after unblocking: run=%+v attempts=%d", run, f.starts)
			}
		})
	}
}

func TestControllerConcurrentBlockedRetries(t *testing.T) {
	f := newControllerFixture(t, "")
	f.executeErr = core.ErrMaxConcurrencyExceeded
	if _, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact); err != nil {
		t.Fatal(err)
	}
	blocked := f.loadRun(t)
	f.executeErr = nil
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			_, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if run := f.loadRun(t); run.ID != blocked.ID || run.TemporalRunID == nil || f.starts != 2 || f.hooks.prepares.Load() != 2 {
		t.Fatalf("concurrent polls repeated a blocked launch: run=%+v attempts=%d", run, f.starts)
	}
}

func TestControllerBlockedRetryAfterRestart(t *testing.T) {
	f := newControllerFixture(t, "")
	f.executeErr = core.ErrCircuitBreakerOpen
	if _, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact); err != nil {
		t.Fatal(err)
	}
	blocked := f.loadRun(t)
	// Waiting for capacity does not consume the next admission attempt's budget.
	if _, err := f.pool.Exec(f.ctx, `UPDATE orchestration_runs
		SET ingestion_deadline = now() - interval '1 minute' WHERE id = @id`, pgx.NamedArgs{"id": blocked.ID}); err != nil {
		t.Fatal(err)
	}
	f.client.describeFn = func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		t.Fatal("blocked run queried Temporal")
		return nil, nil
	}
	restarted, err := NewController("breakfix", f.hooks, workertest.NewRecordingWorker(), f.controller.config)
	if err != nil {
		t.Fatal(err)
	}
	if err = restarted.reconcileRuns(f.ctx); err != nil {
		t.Fatal(err)
	}
	if run := f.loadRun(t); run.IngestionState != Blocked {
		t.Fatalf("blocked run expired: %+v", run)
	}
	f.executeErr = nil
	if err = restarted.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if run := f.loadRun(t); run.ID != blocked.ID || run.TemporalRunID == nil || run.IngestionState != Ingesting || !time.Now().Before(run.IngestionDeadline) {
		t.Fatalf("blocked run did not recover after restart: %+v", run)
	}
}

func TestControllerReportingErrorsPreserveLaunchOutcome(t *testing.T) {
	for _, scenario := range []string{"confirmed", "failed", "deferred"} {
		t.Run(scenario, func(t *testing.T) {
			f := newControllerFixture(t, "")
			reportErr := errors.New("reporting unavailable")
			f.hooks.reportErr = reportErr
			switch scenario {
			case "failed":
				f.executeErr = errors.New("launch rejected")
			case "deferred":
				f.executeErr = core.ErrEntrypointDisabled
			}
			started, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
			if !errors.Is(err, reportErr) || started != (scenario == "confirmed") {
				t.Fatalf("started=%v error=%v", started, err)
			}
			if scenario == "deferred" {
				id, idErr := f.controller.workflowID(f.ctx, f.entrypoint, f.fact)
				if idErr != nil {
					t.Fatal(idErr)
				}
				blocked, getErr := f.runs.Get(f.ctx, "breakfix", id)
				if getErr != nil || blocked.IngestionState != Blocked {
					t.Fatalf("reporting error prevented blocking: %+v error=%v", blocked, getErr)
				}
				if f.hooks.failures.Load() != 1 {
					t.Fatal("deferral was not reported")
				}
				return
			}
			run := f.loadRun(t)
			if scenario == "confirmed" && (run.TemporalRunID == nil || f.hooks.failures.Load() != 0 || f.hooks.successes.Load() != 1) {
				t.Fatal("reporting error changed a confirmed start")
			}
			if scenario == "failed" && (run.IngestionState != IngestionFailed || f.hooks.failures.Load() != 1) {
				t.Fatal("reporting error changed a failed start")
			}
			if err = f.controller.ReconcileFactTriggers(f.ctx); err != nil {
				t.Fatal(err)
			}
			if f.starts != 1 || f.hooks.successes.Load()+f.hooks.failures.Load() != 1 {
				t.Fatal("reconciliation repeated launch or reporting")
			}
		})
	}
}

func TestControllerScheduleAndPollingWorkflow(t *testing.T) {
	f := newControllerFixture(t, "")
	schedules := f.controller.ScheduleSpecs("loader-queue")
	if len(schedules) != 1 || schedules[0].Spec.Intervals[0].Every != time.Minute || schedules[0].Overlap != enums.SCHEDULE_OVERLAP_POLICY_SKIP {
		t.Fatalf("schedules=%+v", schedules)
	}
	action := schedules[0].Action.(*client.ScheduleWorkflowAction)
	if action.TaskQueue != "loader-queue" {
		t.Fatalf("task queue=%s", action.TaskQueue)
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	for name, fn := range f.worker.Activities {
		env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
	}
	for _, fn := range f.worker.Workflows {
		env.RegisterWorkflow(fn)
	}
	// The test activity needs the same explicit tenant context as a real worker.
	env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: f.ctx})
	env.ExecuteWorkflow(f.worker.Workflows["breakfix/poll_fact_triggers"])
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if f.starts != 1 {
		t.Fatalf("scheduled poll starts=%d", f.starts)
	}
}

func TestControllerPollSkipsInvalidMatchingObservation(t *testing.T) {
	f := newControllerFixture(t, "")
	invalid := *f.fact
	invalid.SystemKey = " "
	valid := *f.fact
	valid.SystemKey = "node-002"
	f.graph.observations = []*knowledge.Fact{&invalid, &valid}
	err := f.controller.ReconcileFactTriggers(f.ctx)
	if err == nil || !strings.Contains(err.Error(), "system key") {
		t.Fatalf("poll error = %v, want invalid identity error", err)
	}
	if f.starts != 1 || f.hooks.prepares.Load() != 1 {
		t.Fatalf("invalid observation blocked or performed launch work: starts=%d prepares=%d", f.starts, f.hooks.prepares.Load())
	}
	rows, err := f.pool.Query(f.ctx, "SELECT system_key FROM orchestration_runs")
	if err != nil {
		t.Fatal(err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0] != "node-002" {
		t.Fatalf("runs created for keys %v, want only node-002", keys)
	}
}

func TestControllerConcurrentObservationClaims(t *testing.T) {
	f := newControllerFixture(t, "")
	var wg sync.WaitGroup
	started := make(chan bool, 8)
	errorsCh := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			launched, err := f.controller.triggerFact(f.ctx, f.entrypoint, f.trigger, f.fact)
			started <- launched
			errorsCh <- err
		})
	}
	wg.Wait()
	close(started)
	close(errorsCh)
	for err := range errorsCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	count := 0
	for launched := range started {
		if launched {
			count++
		}
	}
	if count != 1 || f.starts != 1 || f.hooks.prepares.Load() != 1 {
		t.Fatalf("concurrent claims launched=%d starts=%d prepares=%d", count, f.starts, f.hooks.prepares.Load())
	}
}

func TestControllerValidationAndIdentity(t *testing.T) {
	f := newControllerFixture(t, "")
	for _, config := range []ControllerConfig{
		{PollInterval: -time.Second},
		{ActivityTimeout: -time.Second},
		{IngestionTimeout: -time.Second},
		{Runtime: &ControllerRuntime{}},
	} {
		if _, err := NewController("breakfix", f.hooks, f.worker, config); err == nil {
			t.Fatalf("accepted invalid config: %+v", config)
		}
	}
	if _, err := f.controller.queryFacts(t.Context(), f.trigger); err == nil {
		t.Fatal("query accepted missing tenant")
	}
	if _, err := f.controller.workflowID(t.Context(), f.entrypoint, f.fact); err == nil {
		t.Fatal("identity accepted missing tenant")
	}
	if err := f.controller.ReconcileFactTriggers(t.Context()); err == nil {
		t.Fatal("poll accepted missing tenant")
	}
	var err error
	for _, change := range []func(*knowledge.Fact){
		func(f *knowledge.Fact) { f.SystemKey = " " },
		func(f *knowledge.Fact) {
			f.Properties = slices.DeleteFunc(f.Properties, func(p knowledge.Property) bool { return p.Type == "fact_type" })
		},
		func(f *knowledge.Fact) {
			f.Properties = slices.DeleteFunc(f.Properties, func(p knowledge.Property) bool { return p.Type == "state" })
		},
		func(f *knowledge.Fact) { f.System = "other" },
		func(f *knowledge.Fact) { f.ValidFrom = time.Time{} },
	} {
		fact := *f.fact
		fact.Properties = slices.Clone(f.fact.Properties)
		change(&fact)
		if err = validateFact(f.trigger, &fact); err == nil {
			t.Fatalf("invalid fact accepted: %+v", fact)
		}
	}
	originalID, err := f.controller.workflowID(f.ctx, f.entrypoint, f.fact)
	if err != nil {
		t.Fatal(err)
	}
	otherCtx := tenantcontext.WithTenantUUIDInContext(f.ctx, uuid.NewString())
	otherID, err := f.controller.workflowID(otherCtx, f.entrypoint, f.fact)
	if err != nil || otherID == originalID {
		t.Fatalf("tenant identity collided: %q error=%v", otherID, err)
	}
	unsupported := f.trigger
	definition := *f.trigger.Fact
	definition.System = "other"
	unsupported.Fact = &definition
	if err = f.controller.validateTrigger(unsupported); err == nil {
		t.Fatal("selector with mismatched system accepted")
	}
	f.graph.queryErr = errors.New("graph failed")
	if err = f.controller.ReconcileFactTriggers(f.ctx); !errors.Is(err, f.graph.queryErr) {
		t.Fatalf("graph error lost: %v", err)
	}
	if f.starts != 0 || f.hooks.prepares.Load() != 0 {
		t.Fatal("invalid input performed launch work")
	}
}

type entrypointOverrideStore struct {
	*mockstore.MockStore
	entrypoints []*scriptrt.Entrypoint
}

func (s *entrypointOverrideStore) GetLatestEntrypoints(context.Context, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	return s.entrypoints, nil
}

func TestControllerPollRejectsUnpersistedEntrypoints(t *testing.T) {
	for _, tt := range []struct {
		name       string
		entrypoint *scriptrt.Entrypoint
	}{
		{name: "nil"},
		{name: "missing script ID", entrypoint: &scriptrt.Entrypoint{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newControllerFixture(t, "")
			f.controller.config.Runtime.Store = &entrypointOverrideStore{
				MockStore:   f.store,
				entrypoints: []*scriptrt.Entrypoint{tt.entrypoint, f.entrypoint},
			}
			if err := f.controller.ReconcileFactTriggers(f.ctx); err == nil || !strings.Contains(err.Error(), "a persisted fact entrypoint is required") {
				t.Fatalf("poll error = %v, want invalid entrypoint error", err)
			}
			if f.starts != 1 || f.hooks.prepares.Load() != 1 {
				t.Fatalf("poll did not isolate invalid entrypoint: starts=%d prepares=%d", f.starts, f.hooks.prepares.Load())
			}
		})
	}
}

type unboundWorker struct{ *workertest.RecordingWorker }

func (*unboundWorker) TaskQueue() string { return "" }

func TestControllerDynamicDispatchTaskQueue(t *testing.T) {
	f := newControllerFixture(t, "")
	f.controller.worker = &unboundWorker{f.worker}
	if err := f.controller.ReconcileFactTriggers(f.ctx); err == nil {
		t.Fatal("launch without an execution queue succeeded")
	}
	if f.starts != 0 {
		t.Fatal("missing queue started a workflow")
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: f.ctx})
	for name, fn := range f.worker.Activities {
		env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
	}
	env.ExecuteWorkflow(f.worker.Workflows["breakfix/poll_fact_triggers"])
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if f.starts != 1 || f.request.TaskQueue == "" {
		t.Fatalf("dynamic launch starts=%d queue=%q", f.starts, f.request.TaskQueue)
	}
}

func TestControllerPollUsesFullSelectors(t *testing.T) {
	f := newControllerFixture(t, `
breakfix.on_fact("all", wf, "slurm", slurm.facts.all_nodes)
breakfix.on_fact("all_alias", wf, "slurm", slurm.facts.all_nodes_alias)
breakfix.on_fact("down", wf, "slurm", slurm.facts.down_nodes)
breakfix.on_fact("both", wf, "slurm", slurm.facts.multi_state)
breakfix.on_fact("both_alias", wf, "slurm", slurm.facts.multi_state_alias)
`)
	// A valid observation needs no fact_type, hostname, or declared payload schema.
	if _, err := f.graph.Insert(f.ctx, []*knowledge.Fact{{
		System: "slurm", SystemKey: "node-002",
		Properties: []knowledge.Property{{Type: "state", Value: "DOWN"}},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := f.controller.ReconcileFactTriggers(f.ctx); err != nil {
		t.Fatal(err)
	}
	observations, queryErr := f.controller.queryFacts(f.ctx, Trigger{
		Fact: &knowledge.Fact{System: "slurm", Properties: []knowledge.Property{{Type: "state", Value: "DOWN"}, {Type: "state", Value: "DRAIN"}}},
	})
	if queryErr != nil || len(observations) != 1 || len(observations[0].Properties) != len(f.fact.Properties) {
		t.Fatalf("multi-property selector changed observation properties: %v, error=%v", observations, queryErr)
	}
	if f.graph.queries != 5 || f.starts != 9 {
		t.Fatalf("queries=%d starts=%d, want 4 shared polling queries, 1 direct query, and 9 matching runs", f.graph.queries, f.starts)
	}
}

func TestControllerValidatesGraphResults(t *testing.T) {
	for _, scenario := range []string{"nil", "other tenant", "wrong selector"} {
		t.Run(scenario, func(t *testing.T) {
			f := newControllerFixture(t, "")
			fact := *f.fact
			switch scenario {
			case "nil":
				f.graph.observations = []*knowledge.Fact{nil}
			case "other tenant":
				fact.TenantUUID = uuid.New()
				f.graph.observations = []*knowledge.Fact{&fact}
			case "wrong selector":
				fact.Properties = []knowledge.Property{{Type: "state", Value: "DRAIN"}}
				f.graph.observations = []*knowledge.Fact{&fact}
			}
			pollErr := f.controller.ReconcileFactTriggers(f.ctx)
			if scenario == "wrong selector" {
				if pollErr != nil {
					t.Fatalf("nonmatching candidate should be skipped: %v", pollErr)
				}
			} else if pollErr == nil {
				t.Fatal("invalid graph result accepted")
			}
			if f.starts != 0 || f.hooks.prepares.Load() != 0 {
				t.Fatal("invalid graph result performed launch work")
			}
		})
	}
}
