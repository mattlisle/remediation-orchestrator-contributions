// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	common "github.com/nebius/gosdk/proto/nebius/common/v1"
	compute "github.com/nebius/gosdk/proto/nebius/compute/v1"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestWaitForMaintenanceEventFilter(t *testing.T) {
	signals := []signalstore.Signal{
		{WorkflowID: "normal-match", Metadata: map[string]any{"instance_id": "maintenance", "invert": false}},
		{WorkflowID: "normal-miss", Metadata: map[string]any{"instance_id": "healthy", "invert": false}},
		{WorkflowID: "inverted-match", Metadata: map[string]any{"instance_id": "healthy", "invert": true}},
		{WorkflowID: "inverted-miss", Metadata: map[string]any{"instance_id": "maintenance", "invert": true}},
		{WorkflowID: "missing-id"},
		{WorkflowID: "invalid-id", Metadata: map[string]any{"instance_id": 42}},
		{WorkflowID: "default-invert-match", Metadata: map[string]any{"instance_id": "maintenance"}},
		{WorkflowID: "default-invert-miss", Metadata: map[string]any{"instance_id": "healthy"}},
		{WorkflowID: "invalid-invert-match", Metadata: map[string]any{"instance_id": "maintenance", "invert": "true"}},
		{WorkflowID: "invalid-invert-miss", Metadata: map[string]any{"instance_id": "healthy", "invert": "true"}},
		// These cases preserve existing behavior: an instance absent from the
		// listing qualifies as not in maintenance. Deciding whether a missing
		// instance should instead fail the wait is outside this test-only change.
		{WorkflowID: "unknown-normal", Metadata: map[string]any{"instance_id": "unknown", "invert": false}},
		{WorkflowID: "unknown-inverted", Metadata: map[string]any{"instance_id": "unknown", "invert": true}},
	}
	instances := WrapInstances([]*compute.Instance{
		{Metadata: &common.ResourceMetadata{Id: "maintenance"}, Status: &compute.InstanceStatus{MaintenanceEventId: "event-1"}},
		{Metadata: &common.ResourceMetadata{Id: "healthy"}, Status: &compute.InstanceStatus{}},
	})
	for _, test := range []struct {
		name      string
		signals   []signalstore.Signal
		instances []*MnInstance
		listError bool
		want      []signalstore.Signal
	}{
		{name: "mixed signals", signals: signals, instances: instances, want: []signalstore.Signal{signals[0], signals[2], signals[6], signals[8], signals[11]}},
		{name: "empty signals", instances: instances, want: []signalstore.Signal{}},
		{name: "empty instances", signals: signals[:4], want: []signalstore.Signal{signals[2], signals[3]}},
		{name: "listing fails", signals: signals, listError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			m := &module{listInstancesFn: temporalutil.NewExecuteActivityFunc[listInstancesArgs, listInstancesResult]("test", "list", nil, temporalutil.DefaultFastTimeout)}
			listCalls := 0
			env.RegisterActivityWithOptions(func(_ context.Context, _ listInstancesArgs) (*listInstancesResult, error) {
				listCalls++
				if test.listError {
					return nil, temporal.NewNonRetryableApplicationError("listing unavailable", "test", nil)
				}
				return &listInstancesResult{Instances: test.instances}, nil
			}, activity.RegisterOptions{Name: "test/list"})
			var result *signalstore.SignalFilterResult
			var filterErr error
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, filterErr = m.waitForMaintenanceEventFilter(ctx, signalstore.SignalFilterArgs{Signals: test.signals})
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
			if listCalls != 1 {
				t.Errorf("list calls = %d, want 1", listCalls)
			}
			if test.listError {
				if result != nil || filterErr == nil || !strings.Contains(filterErr.Error(), "failed to list instances") || !strings.Contains(filterErr.Error(), "listing unavailable") {
					t.Fatalf("result = %+v, error = %v, want listing failure", result, filterErr)
				}
				return
			}
			if filterErr != nil || result == nil {
				t.Fatalf("result = %+v, error = %v", result, filterErr)
			}
			if !reflect.DeepEqual(result.Filtered, test.want) || result.Args != nil {
				t.Errorf("result = %+v, want signals %+v and no arguments", result, test.want)
			}
		})
	}
}

func TestWaitForMaintenanceEvent(t *testing.T) {
	for _, test := range []struct {
		name        string
		call        string
		signal      bool
		createError bool
		removeError bool
		wantError   string
		wantCreates int
		wantRemoves int
		wantInvert  bool
		wantElapsed time.Duration
	}{
		{name: "signal arrives with defaults", call: `nebius.wait_for_maintenance_event("instance-1")`, signal: true, wantCreates: 1, wantRemoves: 1, wantElapsed: time.Second},
		{name: "inverted signal arrives", call: `nebius.wait_for_maintenance_event("instance-1", invert=True, timeout="2m")`, signal: true, wantCreates: 1, wantRemoves: 1, wantInvert: true, wantElapsed: time.Second},
		{name: "default timeout", call: `nebius.wait_for_maintenance_event("instance-1")`, wantError: "timed out for instance instance-1", wantCreates: 1, wantRemoves: 1, wantElapsed: time.Hour},
		{name: "explicit timeout", call: `nebius.wait_for_maintenance_event("instance-1", timeout="2m")`, wantError: "timed out for instance instance-1", wantCreates: 1, wantRemoves: 1, wantElapsed: 2 * time.Minute},
		{name: "timeout cleanup fails", call: `nebius.wait_for_maintenance_event("instance-1", timeout="2m")`, removeError: true, wantError: "timed out for instance instance-1", wantCreates: 1, wantRemoves: 1, wantElapsed: 2 * time.Minute},
		{name: "create fails", call: `nebius.wait_for_maintenance_event("instance-1")`, createError: true, wantError: "failed to create poller for instance instance-1", wantCreates: 1},
		{name: "remove fails after signal", call: `nebius.wait_for_maintenance_event("instance-1")`, signal: true, removeError: true, wantError: "failed to remove poller for instance instance-1", wantCreates: 1, wantRemoves: 1, wantElapsed: time.Second},
		{name: "invalid timeout", call: `nebius.wait_for_maintenance_event("instance-1", timeout="invalid")`, wantError: "invalid timeout duration"},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := &module{
				sigstoreCreatePollerFn: signalstore.CreatePollerSignalFunc(temporalutil.NewExecuteActivityFunc[signalstore.CreatePollerSignalArgs, signalstore.CreateSignalResult]("test", "create", nil, temporalutil.DefaultFastTimeout)),
				sigstoreRemovePollerFn: signalstore.RemovePollerSignalFunc(temporalutil.NewExecuteActivityFunc[signalstore.RemoveSignalArgs, signalstore.RemoveSignalResult]("test", "remove", nil, temporalutil.DefaultFastTimeout)),
			}
			runtime, main := maintenanceWaitScript(t, m, test.call)
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var creates []signalstore.CreatePollerSignalArgs
			var removes []signalstore.RemoveSignalArgs
			env.RegisterActivityWithOptions(func(_ context.Context, args signalstore.CreatePollerSignalArgs) (*signalstore.CreateSignalResult, error) {
				creates = append(creates, args)
				if test.createError {
					return nil, temporal.NewNonRetryableApplicationError("create failed", "test", nil)
				}
				return &signalstore.CreateSignalResult{SignalName: "maintenance-signal"}, nil
			}, activity.RegisterOptions{Name: "test/create"})
			env.RegisterActivityWithOptions(func(_ context.Context, args signalstore.RemoveSignalArgs) (*signalstore.RemoveSignalResult, error) {
				removes = append(removes, args)
				if test.removeError {
					return nil, temporal.NewNonRetryableApplicationError("remove failed", "test", nil)
				}
				return &signalstore.RemoveSignalResult{}, nil
			}, activity.RegisterOptions{Name: "test/remove"})
			if test.signal {
				env.RegisterDelayedCallback(func() { env.SignalWorkflow("maintenance-signal", nil) }, time.Second)
			}
			start := env.Now()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := scriptrt.ExecuteFn(ctx, runtime, main, nil)
				return err
			})
			err := env.GetWorkflowError()
			if test.wantError == "" {
				if err != nil {
					t.Fatalf("wait failed: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("error = %v, want %q", err, test.wantError)
			}
			if len(creates) != test.wantCreates || len(removes) != test.wantRemoves {
				t.Fatalf("create/remove calls = %d/%d, want %d/%d", len(creates), len(removes), test.wantCreates, test.wantRemoves)
			}
			for _, args := range creates {
				want := map[string]any{"instance_id": "instance-1", "invert": test.wantInvert}
				if !reflect.DeepEqual(args.Metadata, want) {
					t.Errorf("poller metadata = %+v, want %+v", args.Metadata, want)
				}
			}
			for _, args := range removes {
				if args.SignalName != "maintenance-signal" {
					t.Errorf("removed signal = %q, want maintenance-signal", args.SignalName)
				}
			}
			if elapsed := env.Now().Sub(start); elapsed != test.wantElapsed {
				t.Errorf("elapsed workflow time = %v, want %v", elapsed, test.wantElapsed)
			}
			if test.createError && !strings.Contains(err.Error(), "create failed") {
				t.Errorf("error lost create failure: %v", err)
			}
			if test.signal && test.removeError && !strings.Contains(err.Error(), "remove failed") {
				t.Errorf("error lost remove failure: %v", err)
			}
		})
	}
}

func TestWaitForMaintenanceEventOutsideWorkflow(t *testing.T) {
	fn, err := waitForMaintEvtStarFn(&module{}).ToStarValue(scriptrt.NewRuntime(slogt.New(t)), "wait_for_maintenance_event")
	if err != nil {
		t.Fatalf("ToStarValue() failed: %v", err)
	}
	_, err = starlark.Call(&starlark.Thread{}, fn, starlark.Tuple{starlark.String("instance-1")}, nil)
	if err == nil || !strings.Contains(err.Error(), "outside of a Temporal workflow") {
		t.Fatalf("error = %v, want workflow context error", err)
	}
}

func maintenanceWaitScript(t *testing.T, m *module, call string) (*scriptrt.Runtime, *starlark.Function) {
	t.Helper()
	modules := scriptrt.NewModules(scriptrt.WithModule("nebius", scriptrt.ModuleFunc(m.Doc(),
		func() scriptrt.StarDict {
			return scriptrt.StarDict{"wait_for_maintenance_event": waitForMaintEvtStarFn(m)}
		})))
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "wait_test.star", Contents: fmt.Sprintf("def main():\n    %s\n", call)})
	if err != nil {
		t.Fatalf("LoadScript() failed: %v", err)
	}
	value, err := session.GetGlobal("main")
	if err != nil {
		t.Fatalf("GetGlobal() failed: %v", err)
	}
	main, ok := value.(*starlark.Function)
	if !ok {
		t.Fatalf("main has type %T, want Starlark function", value)
	}
	return runtime, main
}
