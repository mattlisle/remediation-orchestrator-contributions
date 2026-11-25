// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package signalstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	internalsignalstore "github.com/dsx-ai-factory/remediation-orchestrator/sdk/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func testStarlarkModule() *Module {
	return &Module{
		createSignalFn: temporalutil.NewExecuteActivityFunc[createSignalArgs, CreateSignalResult](
			ModuleName, ActivityNameCreateSignal, nil, temporalutil.DefaultFastTimeout,
		),
		querySignalsFn: temporalutil.NewExecuteActivityFunc[querySignalsArgs, querySignalsResult](
			ModuleName, ActivityNameQuerySignals, nil, temporalutil.DefaultFastTimeout,
		),
		removeSignalFn: temporalutil.NewExecuteActivityFunc[RemoveSignalArgs, RemoveSignalResult](
			ModuleName, ActivityNameRemoveSignal, nil, temporalutil.DefaultFastTimeout,
		),
		removeSignalsFn: temporalutil.NewExecuteActivityFunc[RemoveSignalsArgs, RemoveSignalResult](
			ModuleName, ActivityNameRemoveSignals, nil, temporalutil.DefaultFastTimeout,
		),
	}
}

func TestStarlarkSurfaceIsMinimal(t *testing.T) {
	functions := testStarlarkModule().ToStarDict().Functions()
	if len(functions) != 5 {
		t.Fatalf("signalstore functions = %d, want 5", len(functions))
	}
	for _, name := range []string{"register", "wait", "query", "deliver", "cleanup"} {
		if _, ok := functions[name]; !ok {
			t.Errorf("signalstore module missing %q", name)
		}
	}
}

func TestRegisterCreatesDurableRowsWithoutTimers(t *testing.T) {
	const waiterCount = 8
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	created := 0
	timers := 0
	env.SetOnTimerScheduledListener(func(string, time.Duration) { timers++ })
	env.RegisterActivityWithOptions(
		func(_ context.Context, args createSignalArgs) (*CreateSignalResult, error) {
			created++
			return &CreateSignalResult{SignalName: args.SignalName}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameCreateSignal},
	)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		for i := 0; i < waiterCount; i++ {
			if _, err := m.register(ctx, "synthetic_kind", map[string]any{"ordinal": i}); err != nil {
				return err
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if created != waiterCount {
		t.Fatalf("durable rows = %d, want %d", created, waiterCount)
	}
	if timers != 0 {
		t.Fatalf("workflow timers = %d, want 0", timers)
	}
}

func TestRegisterRetriesWithOneReplayRecordedSignalName(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	var names []string
	env.RegisterActivityWithOptions(
		func(_ context.Context, args createSignalArgs) (*CreateSignalResult, error) {
			names = append(names, args.SignalName)
			if len(names) == 1 {
				return nil, errors.New("ambiguous completion")
			}
			return &CreateSignalResult{SignalName: args.SignalName}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameCreateSignal},
	)
	var registered string
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		registered, err = m.register(ctx, "synthetic_kind", map[string]any{"key": "value"})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if len(names) != 2 || names[0] == "" || names[0] != names[1] || registered != names[0] {
		t.Fatalf("activity signal names = %v, registered = %q; want one stable nonempty name", names, registered)
	}
}

func TestWaitUsesNoTimerAndCleansUp(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	removed := 0
	timers := 0
	env.SetOnTimerScheduledListener(func(string, time.Duration) { timers++ })
	env.RegisterActivityWithOptions(
		func(context.Context, RemoveSignalArgs) (*RemoveSignalResult, error) {
			removed++
			return &RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameRemoveSignal},
	)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("signal-1", nil) }, time.Second)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return m.wait(ctx, "signal-1", "")
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if timers != 0 {
		t.Fatalf("workflow timers = %d, want 0", timers)
	}
	if removed != 1 {
		t.Fatalf("cleanup removals = %d, want 1", removed)
	}
}

func TestWaitTimeoutRemovesDurableRow(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	removed := 0
	env.RegisterActivityWithOptions(
		func(context.Context, RemoveSignalArgs) (*RemoveSignalResult, error) {
			removed++
			return &RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameRemoveSignal},
	)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return m.wait(ctx, "signal-1", "1m")
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "wait timed out") {
		t.Fatalf("workflow error = %v, want timeout", err)
	}
	if removed != 1 {
		t.Fatalf("cleanup removals = %d, want 1", removed)
	}
}

func TestWaitReturnsWhenSignaledBeforeTimeout(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	removed := 0
	env.RegisterActivityWithOptions(
		func(context.Context, RemoveSignalArgs) (*RemoveSignalResult, error) {
			removed++
			return &RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameRemoveSignal},
	)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("signal-1", nil) }, time.Second)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return m.wait(ctx, "signal-1", "1m")
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v, want signal delivery", err)
	}
	if removed != 1 {
		t.Fatalf("cleanup removals = %d, want 1", removed)
	}
}

func TestWaitCancellationRemovesDurableRow(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	removed := 0
	env.RegisterActivityWithOptions(
		func(context.Context, RemoveSignalArgs) (*RemoveSignalResult, error) {
			removed++
			return &RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameRemoveSignal},
	)
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return m.wait(ctx, "signal-1", "1m")
	})
	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("workflow error = nil, want cancellation")
	}
	if removed != 1 {
		t.Fatalf("cleanup removals = %d, want 1", removed)
	}
}

func TestWaitRejectsInvalidTimeoutBeforeCleanup(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return m.wait(ctx, "signal-1", "0s")
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "positive duration") {
		t.Fatalf("workflow error = %v, want invalid timeout", err)
	}
}

func TestStarlarkWaitAcceptsTimeout(t *testing.T) {
	m := testStarlarkModule()
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule(ModuleName, m),
	))
	session, err := runtime.LoadScript(&scriptrt.Script{
		Name: "timed_wait.star",
		Contents: `
def main():
    signalstore.wait("signal-1", timeout = "1m")
`,
	})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	mainFn, err := session.GetGlobal("main")
	if err != nil {
		t.Fatalf("GetGlobal() error = %v", err)
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	removed := 0
	env.RegisterActivityWithOptions(
		func(context.Context, RemoveSignalArgs) (*RemoveSignalResult, error) {
			removed++
			return &RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameRemoveSignal},
	)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := session.Execute(mainFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "wait timed out") {
		t.Fatalf("workflow error = %v, want timeout", err)
	}
	if removed != 1 {
		t.Fatalf("cleanup removals = %d, want 1", removed)
	}
}

func TestQueryFailsExplicitlyAtWaiterLimit(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	var gotArgs querySignalsArgs
	rows := make([]internalsignalstore.Signal, maxStarlarkWaiters+1)
	for i := range rows {
		rows[i] = internalsignalstore.Signal{ID: uuid.New(), WorkflowID: fmt.Sprintf("workflow-%d", i), RunID: fmt.Sprintf("run-%d", i)}
	}
	env.RegisterActivityWithOptions(
		func(_ context.Context, args querySignalsArgs) (*querySignalsResult, error) {
			gotArgs = args
			return &querySignalsResult{Signals: rows}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameQuerySignals},
	)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := m.query(ctx, "synthetic_kind")
		if err == nil || !strings.Contains(err.Error(), "waiter limit of 50 exceeded") {
			return fmt.Errorf("query error = %v, want explicit saturation", err)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if gotArgs.PageSize != maxStarlarkWaiters+1 || !gotArgs.NoAttemptLimit {
		t.Fatalf("query args = %+v, want 51 rows without attempt filtering", gotArgs)
	}
}

func TestMaximumTickFanoutUsesTwoSignalstoreActivities(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	rows := make([]internalsignalstore.Signal, maxStarlarkWaiters)
	for i := range rows {
		rows[i] = internalsignalstore.Signal{
			ID:         uuid.New(),
			WorkflowID: fmt.Sprintf("workflow-%d", i),
			RunID:      fmt.Sprintf("run-%d", i),
		}
		env.OnSignalExternalWorkflow(
			"default-test-namespace",
			rows[i].WorkflowID,
			rows[i].RunID,
			rows[i].ID.String(),
			nil,
		).Return(nil).Once()
	}
	queryActivities := 0
	cleanupActivities := 0
	env.RegisterActivityWithOptions(
		func(context.Context, querySignalsArgs) (*querySignalsResult, error) {
			queryActivities++
			return &querySignalsResult{Signals: rows}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameQuerySignals},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args RemoveSignalsArgs) (*RemoveSignalResult, error) {
			cleanupActivities++
			if len(args.SignalNames) != maxStarlarkWaiters {
				return nil, fmt.Errorf("cleanup rows = %d, want %d", len(args.SignalNames), maxStarlarkWaiters)
			}
			return &RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameRemoveSignals},
	)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		signals, err := m.query(ctx, "synthetic_kind")
		if err != nil {
			return err
		}
		for _, signal := range signals {
			delivered, err := m.deliver(ctx, signal)
			if err != nil {
				return err
			}
			if !delivered {
				return fmt.Errorf("signal %q was not delivered", signal.SignalName)
			}
		}
		return m.cleanup(ctx, signals)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if queryActivities != 1 || cleanupActivities != 1 {
		t.Fatalf("signalstore activities = query %d + cleanup %d, want 1 + 1", queryActivities, cleanupActivities)
	}
}

func TestDeliverReturnsFalseForMissingWorkflow(t *testing.T) {
	m := testStarlarkModule()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	signal := &WorkflowSignal{
		SignalName: "waiter-signal",
		WorkflowID: "missing-workflow",
		RunID:      "missing-run",
	}
	env.OnSignalExternalWorkflow(
		"default-test-namespace",
		signal.WorkflowID,
		signal.RunID,
		signal.SignalName,
		nil,
	).Return(&temporal.UnknownExternalWorkflowExecutionError{}).Once()

	var delivered bool
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		delivered, err = m.deliver(ctx, signal)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if delivered {
		t.Fatal("deliver() = true, want false for a missing workflow")
	}
}

func TestStarlarkQueryExposesOnlyMatchingFields(t *testing.T) {
	m := testStarlarkModule()
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule(ModuleName, m),
	))
	session, err := runtime.LoadScript(&scriptrt.Script{
		Name: "signalstore.star",
		Contents: `
def main():
    signals = signalstore.query("synthetic_kind")
    if len(signals) != 1:
        fail("expected one signal")
    signal = signals[0]
    if signal.signal_name != "11111111-1111-1111-1111-111111111111":
        fail("unexpected signal name")
    if signal.metadata["key"] != "value":
        fail("unexpected metadata")
    if not signalstore.deliver(signal):
        fail("expected signal delivery")
    signalstore.cleanup(signals)
    return ",".join(dir(signal))
`,
	})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	mainFn, err := session.GetGlobal("main")
	if err != nil {
		t.Fatalf("GetGlobal() error = %v", err)
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.OnSignalExternalWorkflow(
		"default-test-namespace",
		"waiter-workflow",
		"waiter-run",
		"11111111-1111-1111-1111-111111111111",
		nil,
	).Return(nil).Once()
	env.RegisterActivityWithOptions(
		func(context.Context, querySignalsArgs) (*querySignalsResult, error) {
			return &querySignalsResult{Signals: []internalsignalstore.Signal{{
				ID:         uuid.MustParse("11111111-1111-1111-1111-111111111111"),
				WorkflowID: "waiter-workflow",
				RunID:      "waiter-run",
				Metadata:   map[string]any{"key": "value"},
			}}}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameQuerySignals},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args RemoveSignalsArgs) (*RemoveSignalResult, error) {
			if len(args.SignalNames) != 1 || args.SignalNames[0] != "11111111-1111-1111-1111-111111111111" {
				return nil, fmt.Errorf("cleanup signal names = %v", args.SignalNames)
			}
			return &RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityNameRemoveSignals},
	)
	var attrs string
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		result, executeErr := session.Execute(mainFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		if executeErr != nil {
			return executeErr
		}
		return result.Get(&attrs)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if attrs != "metadata,signal_name" {
		t.Fatalf("signal attributes = %q, want metadata,signal_name", attrs)
	}
}
