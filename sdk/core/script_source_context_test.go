// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type scriptContextRecordingStore struct {
	store.Store
	contexts         []context.Context
	cancelDependency context.CancelFunc
}

func (s *scriptContextRecordingStore) GetLatestVersionOfScript(ctx context.Context, name string) (*scriptrt.Script, error) {
	s.contexts = append(s.contexts, ctx)
	if name == "repair.star" && s.cancelDependency != nil {
		s.cancelDependency()
	}
	return s.Store.GetLatestVersionOfScript(ctx, name)
}

func (s *scriptContextRecordingStore) GetScript(ctx context.Context, id uuid.UUID) (*scriptrt.Script, error) {
	s.contexts = append(s.contexts, ctx)
	return s.Store.GetScript(ctx, id)
}

func TestCoreScriptSourcesPreserveTenantContext(t *testing.T) {
	logger := slogt.New(t)
	rt := scriptrt.NewRuntimeWithModules(logger, testScheduleRegistrar())
	pool := dbtest.NewMaestroTestDB(t)
	db, cleanup, err := pgxstore.NewPGXStore(t.Context(), pool.Config().ConnString(), rt, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)

	activeTenant := uuid.New()
	otherTenant := uuid.New()
	for _, id := range []uuid.UUID{activeTenant, tenant.DefaultTenantUUID, otherTenant} {
		_, insertErr := pool.Exec(t.Context(), `INSERT INTO tenants (uuid, id, status)
            VALUES (@uuid, @id, 'active') ON CONFLICT (uuid) DO NOTHING`,
			pgx.NamedArgs{"uuid": id, "id": "test-" + id.String()})
		if insertErr != nil {
			t.Fatal(insertErr)
		}
	}
	activityCtx := tenantcontext.WithTenantIDInContext(
		tenantcontext.WithTenantUUIDInContext(t.Context(), activeTenant.String()), "test-active")
	root, err := db.AddNewScript(activityCtx, "child.star", `load("verification.star", "verify")
def child():
    return verify()
testmod.register(child)
`, store.DefaultUser)
	if err != nil {
		t.Fatal(err)
	}
	for name, contents := range map[string]string{
		"verification.star": "load(\"repair.star\", \"latest_verification\")\ndef verify():\n    return latest_verification()\n",
		"repair.star":       "def latest_verification():\n    return \"tenant-result\"\n",
	} {
		if _, err := db.AddNewScript(activityCtx, name, contents, store.DefaultUser); err != nil {
			t.Fatal(err)
		}
	}

	paths := []struct {
		name      string
		load      func(context.Context, *Maestro) error
		wantReads int
	}{
		{"validation latest", func(ctx context.Context, m *Maestro) error {
			_, err := (&activities{store: m.Store, maestro: m}).validateWorkflowExecution(ctx, validateWorkflowArgs{
				ScriptName: root.Name, WorkflowName: "child", WorkflowID: "child-id",
			})
			return err
		}, 3},
		{"validation script ID", func(ctx context.Context, m *Maestro) error {
			_, err := (&activities{store: m.Store, maestro: m}).validateWorkflowExecution(ctx, validateWorkflowArgs{
				ScriptName: root.Name, ScriptID: &root.ID, WorkflowName: "child", WorkflowID: "child-id",
			})
			return err
		}, 3},
		{"request preparation", func(ctx context.Context, m *Maestro) error {
			_, err := m.prepareWorkflowExecutionFromScript(ctx, root, "child", "child-id", nil, tenant.ConfigRef{}, false)
			return err
		}, 2},
	}

	for _, conflictTenant := range []uuid.UUID{tenant.DefaultTenantUUID, otherTenant} {
		// A newer same-named script in another tenant must not replace the active tenant's dependency.
		conflictCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), conflictTenant.String())
		if _, err := db.AddNewScript(conflictCtx, "repair.star", "old_value = True\n", store.DefaultUser); err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			for _, cancelDependency := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/cancel=%t", conflictTenant, path.name, cancelDependency), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(activityCtx, time.Minute)
					defer cancel()
					recording := &scriptContextRecordingStore{Store: db}
					if cancelDependency {
						recording.cancelDependency = cancel
					}
					m := &Maestro{
						Store: recording, Runtime: rt, metrics: NewMetrics(),
						Client:                 &fakeTemporalClient{describeErr: serviceerror.NewNotFound("not found")},
						TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeMulti),
						tenantRuntimeBuilder:   func(context.Context, string) (*scriptrt.Runtime, error) { return rt, nil },
					}
					err := path.load(ctx, m)
					if cancelDependency {
						if !errors.Is(err, context.Canceled) {
							t.Errorf("load error = %v, want context.Canceled", err)
						}
					} else if err != nil {
						t.Errorf("load error = %v", err)
					}
					if len(recording.contexts) != path.wantReads {
						t.Fatalf("script reads = %d, want %d", len(recording.contexts), path.wantReads)
					}
					for i, got := range recording.contexts {
						if got != ctx {
							t.Errorf("script read %d lost the caller context (tenant = %v)", i, tenantcontext.ResolveUUIDFromContext(got))
						}
					}
				})
			}
		}
	}
}

func TestExecuteFnDoesNotReloadTheScript(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	var suite testsuite.WorkflowTestSuite
	suite.SetMetricsHandler(opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{
		Meter: sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"),
	}))
	env := suite.NewTestActivityEnvironment()

	rt := scriptrt.NewRuntime(slogt.New(t))
	session, err := rt.LoadScript(
		&scriptrt.Script{Name: "callback.star", Contents: "load(\"verification.star\", \"verify\")\ndef callback():\n    return verify()\ndef failing_callback():\n    fail(\"callback failed\")\n"},
		scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{
			"verification.star": {Name: "verification.star", Contents: "def verify():\n    return \"dependency-result\"\n"},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	// The nil Store fails the call on any script read.
	m := &Maestro{Runtime: rt}
	env.RegisterActivityWithOptions(func(ctx context.Context, name string) (any, error) {
		fn, globalErr := session.GetGlobal(name)
		if globalErr != nil {
			return nil, globalErr
		}
		handle, executeErr := m.ExecuteFn(ctx, fn.(*starlark.Function), nil)
		if executeErr != nil {
			return nil, executeErr
		}
		return handle.Value(), nil
	}, activity.RegisterOptions{Name: "execute_fn"})

	value, err := env.ExecuteActivity("execute_fn", "callback")
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := value.Get(&got); err != nil {
		t.Fatal(err)
	}
	if got != "dependency-result" {
		t.Errorf("result = %q, want %q", got, "dependency-result")
	}
	if _, failErr := env.ExecuteActivity("execute_fn", "failing_callback"); failErr == nil || !strings.Contains(failErr.Error(), "runtime: failed to call function") {
		t.Errorf("failing_callback error = %v, want a function call failure", failErr)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	want := map[string]map[string]int64{
		scriptrt.MetricStarlarkFunctionCallsTotal:  {"callback": 1, "failing_callback": 1},
		scriptrt.MetricStarlarkFunctionCallsFailed: {"failing_callback": 1},
	}
	calls := map[string]map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, metric := range sm.Metrics {
			sum, ok := metric.Data.(metricdata.Sum[int64])
			if _, wanted := want[metric.Name]; !ok || !wanted {
				continue
			}
			if calls[metric.Name] == nil {
				calls[metric.Name] = map[string]int64{}
			}
			for _, dp := range sum.DataPoints {
				function, _ := dp.Attributes.Value("function")
				calls[metric.Name][function.AsString()] += dp.Value
			}
		}
	}
	for name, wantCalls := range want {
		if !maps.Equal(calls[name], wantCalls) {
			t.Errorf("%s by function = %v, want %v", name, calls[name], wantCalls)
		}
	}
}

func TestExecuteWorkflowDoesNotReloadTheEntrypointScript(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("testmod", scriptrt.ModuleFunc(
		"Test-only helper for registering a callback entrypoint with a workflow ID function.",
		func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"register": scriptrt.MakeStarFn(
					"Register the given function as a drain callback entrypoint under its own name.",
					[]scriptrt.Param{
						{Name: "fn", Doc: "The Starlark function to register."},
						{Name: "id_fn", Doc: "The Starlark function that returns the workflow ID."},
					},
					[]scriptrt.Return{},
					func(t *starlark.Thread, fn, idFn *starlark.Function) error {
						s, err := scriptrt.SessionFromThread(t)
						if err != nil {
							return err
						}
						wf, err := s.RegisterWorkflow(fn, idFn, nil, nil, nil, 0, nil)
						if err != nil {
							return err
						}
						return RegisterEntrypoint(s, wf, fn.Name(), scriptrt.EntrypointTypeOnDrainNode, nil, nil)
					},
				),
			}
		},
	))))
	db := mockstore.NewMockStore(mockstore.MockStoreData{})
	// callback_id has no docstring: its arguments take their types from the workflow function.
	pinnedLib, err := db.AddNewScript(t.Context(), "lib.star", `def callback_id(node):
    return node + "-pinned"
`, store.DefaultUser)
	if err != nil {
		t.Fatal(err)
	}
	script, err := db.AddNewScript(t.Context(), "callback.star", `load("lib.star", "callback_id")

def callback(node):
    """Handle a drained node.

    Args:
        node: string, the node name.
    """
    return None

testmod.register(callback, callback_id)
`, store.DefaultUser)
	if err != nil {
		t.Fatal(err)
	}
	err = db.InsertScriptDependencies(t.Context(), script.ID, []scriptrt.DependencyEdge{
		{Name: pinnedLib.Name, DependencyScriptID: pinnedLib.ID},
	}, store.DefaultUser)
	if err != nil {
		t.Fatal(err)
	}
	// A later lib.star version that callback.star does not pin.
	_, err = db.AddNewScript(t.Context(), "lib.star", `def callback_id(node):
    return node + "-latest"
`, store.DefaultUser)
	if err != nil {
		t.Fatal(err)
	}
	session, err := scriptrt.LoadScriptWithPinnedDependencies(t.Context(), rt, db, script)
	if err != nil {
		t.Fatal(err)
	}
	entrypoints, err := session.GetEntrypoints()
	if err != nil {
		t.Fatal(err)
	}
	if len(entrypoints) != 1 {
		t.Fatalf("entrypoints = %d, want 1", len(entrypoints))
	}
	args := map[string]any{"node": "node-1"}

	requests := []struct {
		name      string
		request   func(context.Context) WorkflowExecutionRequest
		wantReads int
		wantID    string
		wantErr   string
	}{
		{"entrypoint callback", func(ctx context.Context) WorkflowExecutionRequest {
			return NewEntrypointWorkflowExecutionRequestFromActivity(ctx, "task-queue", &FilteredEntrypoint{
				Entrypoint: entrypoints[0], Args: args,
			}, false)
		}, 0, "node-1-pinned", ""},
		{"entrypoint callback with authoritative identity", func(ctx context.Context) WorkflowExecutionRequest {
			req := NewEntrypointWorkflowExecutionRequestFromActivity(ctx, "task-queue", &FilteredEntrypoint{
				Entrypoint: entrypoints[0], Args: args,
			}, false)
			req.WorkflowID = "controller-owned"
			req.Options = append(req.Options, WithAuthoritativeWorkflowID())
			return req
		}, 0, "controller-owned", ""},
		{"entrypoint callback with empty authoritative identity", func(ctx context.Context) WorkflowExecutionRequest {
			req := NewEntrypointWorkflowExecutionRequestFromActivity(ctx, "task-queue", &FilteredEntrypoint{
				Entrypoint: entrypoints[0], Args: args,
			}, false)
			req.WorkflowID = ""
			req.Options = append(req.Options, WithAuthoritativeWorkflowID())
			return req
		}, 0, "", "authoritative workflow ID must not be empty"},
		{"script and workflow name", func(context.Context) WorkflowExecutionRequest {
			return WorkflowExecutionRequest{TaskQueue: "task-queue", ScriptName: script.Name, WorkflowName: "callback", Args: args}
		}, 2, "node-1-latest", ""},
		{"entrypoint callback with pinned config", func(ctx context.Context) WorkflowExecutionRequest {
			req := NewEntrypointWorkflowExecutionRequestFromActivity(ctx, "task-queue", &FilteredEntrypoint{
				Entrypoint: entrypoints[0], Args: args,
			}, false)
			req.ConfigRef = tenant.ConfigRef{ConfigID: 31}
			return req
		}, 0, "", "does not support pinned config 31"},
		{"entrypoint callback with a different workflow name", func(ctx context.Context) WorkflowExecutionRequest {
			req := NewEntrypointWorkflowExecutionRequestFromActivity(ctx, "task-queue", &FilteredEntrypoint{
				Entrypoint: entrypoints[0], Args: args,
			}, false)
			req.WorkflowName = "other"
			return req
		}, 0, "", `loaded workflow definition is "callback", not the requested workflow "other"`},
	}
	for _, tc := range requests {
		t.Run(tc.name, func(t *testing.T) {
			recording := &scriptContextRecordingStore{Store: db}
			temporalClient := &fakeTemporalClient{describeErr: serviceerror.NewNotFound("not found")}
			m := &Maestro{
				Store: recording, Runtime: rt, metrics: NewMetrics(),
				Client:                 temporalClient,
				TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
			}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestActivityEnvironment()
			env.RegisterActivityWithOptions(func(ctx context.Context) error {
				_, executeErr := m.ExecuteWorkflow(ctx, tc.request(ctx))
				return executeErr
			}, activity.RegisterOptions{Name: "start"})

			_, err := env.ExecuteActivity("start")
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("ExecuteWorkflow() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(recording.contexts) != tc.wantReads {
				t.Errorf("script reads = %d, want %d", len(recording.contexts), tc.wantReads)
			}
			if temporalClient.executeCalls != 1 {
				t.Errorf("workflow starts = %d, want 1", temporalClient.executeCalls)
			}
			if got := temporalClient.startOptions.ID; got != tc.wantID {
				t.Errorf("workflow ID = %q, want %q", got, tc.wantID)
			}
		})
	}

	t.Run("entrypoint callback outside an activity", func(t *testing.T) {
		m := &Maestro{
			Store: db, Runtime: rt, metrics: NewMetrics(),
			Client:                 &fakeTemporalClient{describeErr: serviceerror.NewNotFound("not found")},
			TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
		}
		_, executeErr := m.ExecuteWorkflow(t.Context(), NewEntrypointWorkflowExecutionRequestFromActivity(t.Context(), "task-queue", &FilteredEntrypoint{
			Entrypoint: entrypoints[0], Args: args,
		}, false))
		wantErr := "loaded workflow definition needs an activity context"
		if executeErr == nil || !strings.Contains(executeErr.Error(), wantErr) {
			t.Fatalf("ExecuteWorkflow() error = %v, want %q", executeErr, wantErr)
		}
	})
}
