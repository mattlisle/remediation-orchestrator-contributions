// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// runOverrideStarlark drives the real screentest.override_run binding against
// a stubbed activity (no database) and reports the marshalled args, whether
// the activity was invoked, and the resulting workflow error.
func runOverrideStarlark(t *testing.T, starBody string) (gotArgs OverrideRunArgs, called bool, wfErr error) {
	t.Helper()

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	activityFn := func(_ context.Context, args OverrideRunArgs) (*OverrideRunResult, error) {
		called = true
		gotArgs = args
		return &OverrideRunResult{NodesOverridden: 2, Hostnames: []string{"node01", "node02"}}, nil
	}

	m := &Module{config: &ModuleConfig{}}
	m.overrideRunFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"override_run",
		activityFn,
		temporalutil.DefaultFastTimeout,
	)
	env.RegisterActivityWithOptions(activityFn, activity.RegisterOptions{Name: "screentest/override_run"})

	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(
			m.Doc(),
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			m.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: starBody})
	if err != nil {
		t.Fatalf("load script: %v", err)
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return errors.New("main is not a Starlark function")
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, rt, mainFn, nil)
		return executeErr
	})

	return gotArgs, called, env.GetWorkflowError()
}

func TestOverrideRunBinding_ExplicitArgsMarshalCorrectly(t *testing.T) {
	gotArgs, called, wfErr := runOverrideStarlark(t, `
def main():
    screentest.override_run("run-explicit", "checked by hand", nodes = "node[01-02]", result = "FAILED")
`)
	if wfErr != nil {
		t.Fatalf("workflow failed: %v", wfErr)
	}
	if !called {
		t.Fatal("expected override_run activity to be called")
	}
	want := OverrideRunArgs{RunID: "run-explicit", Reason: "checked by hand", Nodes: "node[01-02]", Result: "FAILED"}
	if gotArgs != want {
		t.Fatalf("activity args = %+v, want %+v", gotArgs, want)
	}
}

func TestOverrideRunBinding_DefaultsApply(t *testing.T) {
	gotArgs, called, wfErr := runOverrideStarlark(t, `
def main():
    screentest.override_run("run-default", "looks good")
`)
	if wfErr != nil {
		t.Fatalf("workflow failed: %v", wfErr)
	}
	if !called {
		t.Fatal("expected override_run activity to be called")
	}
	want := OverrideRunArgs{RunID: "run-default", Reason: "looks good", Nodes: "", Result: "PASSED"}
	if gotArgs != want {
		t.Fatalf("activity args = %+v, want %+v", gotArgs, want)
	}
}

func TestOverrideRunBinding_EmptyReasonRejectedBeforeActivity(t *testing.T) {
	_, called, wfErr := runOverrideStarlark(t, `
def main():
    screentest.override_run("run-x", "   ")
`)
	if wfErr == nil {
		t.Fatal("expected workflow error for empty reason")
	}
	if called {
		t.Fatal("expected override_run activity not to be called for empty reason")
	}
}

func TestOverrideRunBinding_BadResultRejectedBeforeActivity(t *testing.T) {
	_, called, wfErr := runOverrideStarlark(t, `
def main():
    screentest.override_run("run-x", "reason", result = "MAYBE")
`)
	if wfErr == nil {
		t.Fatal("expected workflow error for invalid result")
	}
	if called {
		t.Fatal("expected override_run activity not to be called for invalid result")
	}
}
