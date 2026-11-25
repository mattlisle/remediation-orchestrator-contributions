// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package firebird

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	temporalactivity "go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestCreateMaintenanceEventStarFunctionHasValidParameterOrder(t *testing.T) {
	t.Parallel()
	fn := createMaintenanceEventStarFn(&module{})
	params, err := fn.Params(scriptrt.NewRuntime(slog.Default()))
	if err != nil {
		t.Fatalf("create_maintenance_event parameters are invalid: %v", err)
	}
	if len(params) != 5 ||
		params[0].Name != "bm" ||
		params[1].Name != "severity" ||
		params[2].Name != "code" ||
		params[2].Optional ||
		params[3].Name != "project" ||
		!params[3].Optional {
		t.Fatalf("unexpected create_maintenance_event parameters: %+v", params)
	}
}

func TestStarFunctionsUseSupportedExecutionContext(t *testing.T) {
	t.Parallel()
	functions := (&module{}).ToStarDict().Functions()
	for name, function := range functions {
		firstParameter := function.ReflectType().In(0)
		if name == "on_maintenance_event" {
			if firstParameter != reflect.TypeFor[*starlark.Thread]() {
				t.Fatalf("%s first parameter = %v, want *starlark.Thread", name, firstParameter)
			}
			continue
		}
		if firstParameter != reflect.TypeFor[workflow.Context]() {
			t.Errorf("%s first parameter = %v, want workflow.Context", name, firstParameter)
		}
	}
}

func TestOperationWaitStarFunctionsPassFrozenTimeoutToActivity(t *testing.T) {
	t.Parallel()
	const (
		powerActivity = "firebird-test/power-bm"
		waitActivity  = "firebird-test/wait-operation"
	)
	m := &module{config: ModuleConfig{OperationWaitTimeout: "2m"}}
	m.powerBMFn = temporalutil.NewExecuteActivityFunc[powerBMArgs, operationResult](
		"firebird-test", "power-bm", nil, temporalutil.DefaultFastTimeout,
	)
	m.waitOperationFn = temporalutil.NewExecuteActivityFunc[waitOperationArgs, operationResult](
		"firebird-test", "wait-operation", nil, temporalutil.DefaultFastTimeout,
	)
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
			m.Doc(),
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			m.StarTypes()...,
		)),
	)
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    firebird.wait_operation("standalone")
    firebird.power_on_bm("bm.1")
    firebird.wait_operation("explicit", timeout="90s")

def invalid_timeout():
    firebird.power_on_bm("bm.1", timeout="invalid")
`})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args powerBMArgs) (*operationResult, error) {
			if args.Action != "power_on" {
				return nil, fmt.Errorf("power action = %q, want power_on", args.Action)
			}
			return &operationResult{Operation: &Operation{ID: "from-power"}}, nil
		},
		temporalactivity.RegisterOptions{Name: powerActivity},
	)
	var waitArgs []waitOperationArgs
	env.RegisterActivityWithOptions(
		func(_ context.Context, args waitOperationArgs) (*operationResult, error) {
			waitArgs = append(waitArgs, args)
			return &operationResult{Operation: &Operation{ID: args.OperationID, Status: "COMPLETED"}}, nil
		},
		temporalactivity.RegisterOptions{Name: waitActivity},
	)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return fmt.Errorf("main has type %T, want *starlark.Function", mainValue)
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, runtime, mainFn, nil)
		return executeErr
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("Firebird operation functions error = %v", err)
	}
	want := []waitOperationArgs{
		{OperationID: "standalone", Timeout: "2m0s"},
		{OperationID: "from-power", Timeout: "2m0s"},
		{OperationID: "explicit", Timeout: "1m30s"},
	}
	if !reflect.DeepEqual(waitArgs, want) {
		t.Fatalf("wait operation arguments = %#v, want %#v", waitArgs, want)
	}

	invalidEnv := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	powerCalls := 0
	invalidEnv.RegisterActivityWithOptions(
		func(_ context.Context, _ powerBMArgs) (*operationResult, error) {
			powerCalls++
			return &operationResult{Operation: &Operation{ID: "unexpected"}}, nil
		},
		temporalactivity.RegisterOptions{Name: powerActivity},
	)
	invalidEnv.ExecuteWorkflow(func(ctx workflow.Context) error {
		invalidValue, getErr := session.GetGlobal("invalid_timeout")
		if getErr != nil {
			return getErr
		}
		invalidFn, ok := invalidValue.(*starlark.Function)
		if !ok {
			return fmt.Errorf("invalid_timeout has type %T, want *starlark.Function", invalidValue)
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, runtime, invalidFn, nil)
		return executeErr
	})
	invalidErr := invalidEnv.GetWorkflowError()
	if invalidErr == nil || !strings.Contains(invalidErr.Error(), "timeout") {
		t.Fatalf("invalid timeout error = %v", invalidErr)
	}
	if powerCalls != 0 {
		t.Fatalf("power activity calls = %d, want zero before timeout validation", powerCalls)
	}
}

func TestActivityRetryPoliciesSeparateReadsAndMutations(t *testing.T) {
	t.Parallel()
	var readOptions workflow.ActivityOptions
	readOnlyActivityRetry(&readOptions)
	if readOptions.RetryPolicy == nil || readOptions.RetryPolicy.MaximumAttempts != 3 {
		t.Fatalf("read retry policy = %#v, want three attempts", readOptions.RetryPolicy)
	}

	var mutationOptions workflow.ActivityOptions
	singleAttemptActivity(&mutationOptions)
	if mutationOptions.RetryPolicy == nil || mutationOptions.RetryPolicy.MaximumAttempts != 1 {
		t.Fatalf("mutation retry policy = %#v, want one attempt", mutationOptions.RetryPolicy)
	}
}

func TestOperationWaitActivityTimeoutAllowsAFullRequestBetweenHeartbeats(t *testing.T) {
	t.Parallel()
	config := ModuleConfig{RequestTimeout: "59s", OperationWaitTimeout: "10m"}
	timeout := operationWaitActivityTimeout(config)
	if timeout.StartToClose != 11*time.Minute || timeout.ScheduleToClose != 11*time.Minute {
		t.Fatalf("operation activity timeout = %#v, want 11m start and schedule timeout", timeout)
	}
	if timeout.HeartbeatTimeout != 119*time.Second {
		t.Fatalf("heartbeat timeout = %s, want 1m59s", timeout.HeartbeatTimeout)
	}
	if timeout.HeartbeatTimeout <= config.requestTimeout() {
		t.Fatalf("heartbeat timeout %s must exceed request timeout %s", timeout.HeartbeatTimeout, config.requestTimeout())
	}
}
