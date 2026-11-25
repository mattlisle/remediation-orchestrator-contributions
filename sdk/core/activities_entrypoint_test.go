// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestPersistEntrypointsSynchronizesWorkflowCatalog(t *testing.T) {
	ctx := t.Context()
	st := mockstore.NewMockStore(mockstore.MockStoreData{})
	rt := scriptrt.NewRuntime(slogt.New(t))

	persist := func(contents string, entrypointTypes ...scriptrt.EntrypointType) {
		t.Helper()
		script, err := st.AddNewScript(ctx, "script.star", contents, store.DefaultUser)
		if err != nil {
			t.Fatal(err)
		}
		session, err := rt.LoadScript(script)
		if err != nil {
			t.Fatal(err)
		}
		if len(entrypointTypes) > 0 {
			value, err := session.GetGlobal("workflow")
			if err != nil {
				t.Fatal(err)
			}
			fn, ok := value.(*starlark.Function)
			if !ok {
				t.Fatalf("workflow global has type %T, want *starlark.Function", value)
			}
			workflow, err := session.RegisterWorkflow(fn, nil, nil, nil, nil, 5, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, entrypointType := range entrypointTypes {
				if err := RegisterEntrypoint(session, workflow, string(entrypointType), entrypointType, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := PersistEntrypoints(ctx, st, session); err != nil {
			t.Fatal(err)
		}
	}

	persist("def workflow():\n    pass\n", scriptrt.EntrypointTypeHTTP, scriptrt.EntrypointTypeSchedule)
	workflows, err := st.GetWorkflows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(workflows) != 1 || workflows[0].WorkflowName != "workflow" {
		t.Fatalf("workflows = %+v, want one deduplicated workflow", workflows)
	}

	persist("def workflow():\n    return None\n", scriptrt.EntrypointTypeHTTP)
	workflows, err = st.GetWorkflows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(workflows) != 1 || workflows[0].WorkflowName != "workflow" {
		t.Fatalf("workflows = %+v, want workflow to remain while one entrypoint exists", workflows)
	}

	persist("def workflow():\n    return True\n")
	workflows, err = st.GetWorkflows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(workflows) != 0 {
		t.Fatalf("workflows = %+v, want empty after final entrypoint removal", workflows)
	}
}

func TestGetEntrypointsFromStoreSupportsExistenceAndUnfilteredLookups(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	targetScript, err := s.AddNewScript(ctx, "target.star", "target = True\n", store.DefaultUser)
	if err != nil {
		t.Fatalf("AddNewScript(target.star) error = %v", err)
	}
	dependencyScript, err := s.AddNewScript(ctx, "dependency.star", "value = 1\n", store.DefaultUser)
	if err != nil {
		t.Fatalf("AddNewScript(dependency.star) error = %v", err)
	}
	otherScript, err := s.AddNewScript(ctx, "other.star", "other = True\n", store.DefaultUser)
	if err != nil {
		t.Fatalf("AddNewScript(other.star) error = %v", err)
	}
	insertDependencyErr := s.InsertScriptDependencies(ctx, targetScript.ID, []scriptrt.DependencyEdge{{
		Name:               dependencyScript.Name,
		DependencyScriptID: dependencyScript.ID,
	}}, store.DefaultUser)
	if insertDependencyErr != nil {
		t.Fatalf("InsertScriptDependencies() error = %v", insertDependencyErr)
	}
	addTargetErr := s.AddOrUpdateEntrypoint(ctx, scriptrt.NewTestEntrypoint(
		"target_entrypoint", scriptrt.EntrypointTypeSchedule, targetScript.ID, targetScript.Name,
	))
	if addTargetErr != nil {
		t.Fatalf("AddOrUpdateEntrypoint(target) error = %v", addTargetErr)
	}
	addOtherErr := s.AddOrUpdateEntrypoint(ctx, scriptrt.NewTestEntrypoint(
		"other_entrypoint", scriptrt.EntrypointTypeSchedule, otherScript.ID, otherScript.Name,
	))
	if addOtherErr != nil {
		t.Fatalf("AddOrUpdateEntrypoint(other) error = %v", addOtherErr)
	}

	got, err := (&activities{store: s}).getEntrypointsFromStore(ctx, getEntrypointsFromStoreArgs{
		EntrypointType: scriptrt.EntrypointTypeSchedule,
		ExistenceCheck: &entrypointLookup{
			ScriptName:     targetScript.Name,
			EntrypointName: "target_entrypoint",
		},
	})
	if err != nil {
		t.Fatalf("getEntrypointsFromStore() error = %v", err)
	}
	if !got.EntrypointExists {
		t.Fatal("getEntrypointsFromStore() EntrypointExists = false, want true")
	}
	if len(got.Entrypoints) != 0 {
		t.Fatalf("getEntrypointsFromStore() Entrypoints = %+v, want empty existence-only payload", got.Entrypoints)
	}
	if len(got.DependencyScripts) != 0 {
		t.Fatalf("getEntrypointsFromStore() DependencyScripts = %+v, want empty existence-only payload", got.DependencyScripts)
	}

	unfiltered, err := (&activities{store: s}).getEntrypointsFromStore(ctx, getEntrypointsFromStoreArgs{
		EntrypointType: scriptrt.EntrypointTypeSchedule,
	})
	if err != nil {
		t.Fatalf("getEntrypointsFromStore(unfiltered) error = %v", err)
	}
	if len(unfiltered.Entrypoints) != 2 || len(unfiltered.DependencyScripts) != 2 {
		t.Fatalf("getEntrypointsFromStore(unfiltered) = %+v, want both entrypoints and dependency closures", unfiltered)
	}
}

// TestGetEntrypointsFromStoreScopedLookupReturnsOnlyMatchAndItsDeps guards the
// production defect where get_validator's unscoped fetch returned every
// entrypoint of a type across the tenant's store, which exceeded Temporal's
// activity result size limit on large stores. A scoped Lookup must return
// exactly the requested entrypoint and only its own dependency closure, not
// the type-wide list this test would otherwise get back.
func TestGetEntrypointsFromStoreScopedLookupReturnsOnlyMatchAndItsDeps(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	targetScript, err := s.AddNewScript(ctx, "target.star", "target = True\n", store.DefaultUser)
	if err != nil {
		t.Fatalf("AddNewScript(target.star) error = %v", err)
	}
	dependencyScript, err := s.AddNewScript(ctx, "dependency.star", "value = 1\n", store.DefaultUser)
	if err != nil {
		t.Fatalf("AddNewScript(dependency.star) error = %v", err)
	}
	otherScript, err := s.AddNewScript(ctx, "other.star", "other = True\n", store.DefaultUser)
	if err != nil {
		t.Fatalf("AddNewScript(other.star) error = %v", err)
	}
	insertDependencyErr := s.InsertScriptDependencies(ctx, targetScript.ID, []scriptrt.DependencyEdge{{
		Name:               dependencyScript.Name,
		DependencyScriptID: dependencyScript.ID,
	}}, store.DefaultUser)
	if insertDependencyErr != nil {
		t.Fatalf("InsertScriptDependencies() error = %v", insertDependencyErr)
	}
	addTargetErr := s.AddOrUpdateEntrypoint(ctx, scriptrt.NewTestEntrypoint(
		"target_entrypoint", scriptrt.EntrypointTypeSchedule, targetScript.ID, targetScript.Name,
	))
	if addTargetErr != nil {
		t.Fatalf("AddOrUpdateEntrypoint(target) error = %v", addTargetErr)
	}
	addOtherErr := s.AddOrUpdateEntrypoint(ctx, scriptrt.NewTestEntrypoint(
		"other_entrypoint", scriptrt.EntrypointTypeSchedule, otherScript.ID, otherScript.Name,
	))
	if addOtherErr != nil {
		t.Fatalf("AddOrUpdateEntrypoint(other) error = %v", addOtherErr)
	}

	got, err := (&activities{store: s}).getEntrypointsFromStore(ctx, getEntrypointsFromStoreArgs{
		EntrypointType: scriptrt.EntrypointTypeSchedule,
		Lookup: &entrypointLookup{
			ScriptName:     targetScript.Name,
			EntrypointName: "target_entrypoint",
		},
	})
	if err != nil {
		t.Fatalf("getEntrypointsFromStore() error = %v", err)
	}
	if len(got.Entrypoints) != 1 {
		t.Fatalf("getEntrypointsFromStore() Entrypoints = %+v, want exactly one scoped entrypoint, not the type-wide list", got.Entrypoints)
	}
	if got.Entrypoints[0].Name != "target_entrypoint" || got.Entrypoints[0].Script.Name != targetScript.Name {
		t.Fatalf("getEntrypointsFromStore() Entrypoints[0] = %+v, want target_entrypoint on %s", got.Entrypoints[0], targetScript.Name)
	}
	if len(got.DependencyScripts) != 1 {
		t.Fatalf("getEntrypointsFromStore() DependencyScripts = %+v, want deps for only the matched entrypoint's script", got.DependencyScripts)
	}
	if _, ok := got.DependencyScripts[targetScript.ID]; !ok {
		t.Fatalf("getEntrypointsFromStore() DependencyScripts missing target script %s", targetScript.ID)
	}
}

func TestGetEntrypointsFromStoreScopedLookupUnknownNameReturnsEmptyResult(t *testing.T) {
	t.Parallel()

	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	got, err := (&activities{store: s}).getEntrypointsFromStore(context.Background(), getEntrypointsFromStoreArgs{
		EntrypointType: scriptrt.EntrypointTypeSchedule,
		Lookup: &entrypointLookup{
			ScriptName:     "missing.star",
			EntrypointName: "missing_entrypoint",
		},
	})
	if err != nil {
		t.Fatalf("getEntrypointsFromStore() error = %v", err)
	}
	if len(got.Entrypoints) != 0 || len(got.DependencyScripts) != 0 {
		t.Fatalf("getEntrypointsFromStore() = %+v, want empty result for unknown scoped lookup", got)
	}
}

func TestGetEntrypointsFromStoreReturnsEmptyResultWhenFilterDoesNotMatch(t *testing.T) {
	t.Parallel()

	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	got, err := (&activities{store: s}).getEntrypointsFromStore(context.Background(), getEntrypointsFromStoreArgs{
		EntrypointType: scriptrt.EntrypointTypeSchedule,
		ExistenceCheck: &entrypointLookup{
			ScriptName:     "missing.star",
			EntrypointName: "missing_entrypoint",
		},
	})
	if err != nil {
		t.Fatalf("getEntrypointsFromStore() error = %v", err)
	}
	if got.EntrypointExists {
		t.Fatal("getEntrypointsFromStore() EntrypointExists = true, want false")
	}
}

func TestEntrypointExistsSupportsRecordedEntrypointPayloads(t *testing.T) {
	t.Parallel()

	res := &getEntrypointsFromStoreResult{Entrypoints: []*store.Entrypoint{
		{Name: "other_entrypoint", Script: &scriptrt.Script{Name: "other.star"}},
		{Name: "target_entrypoint", Script: &scriptrt.Script{Name: "target.star"}},
	}}
	if !entrypointExists(res, "target.star", "target_entrypoint") {
		t.Fatal("entrypointExists() = false, want true for recorded matching entrypoint")
	}
	if entrypointExists(res, "missing.star", "missing_entrypoint") {
		t.Fatal("entrypointExists() = true, want false for recorded missing entrypoint")
	}
}

const getEntrypointsFromStoreActivityName = "core/get_entrypoints_from_store"

// testScheduleRegistrar is a minimal inline module exposing a "register"
// builtin that calls RegisterWorkflow+RegisterEntrypoint, so a script's own
// top-level Starlark code can self-register a schedule entrypoint the same
// way production modules do. This is required for
// loadEntrypointsWithDeps to resolve an entrypoint on a freshly reloaded
// session: entrypoints live in a session's in-memory map populated only by
// executing the script, never by copying an earlier session's registrations.
func testScheduleRegistrar() *scriptrt.Modules {
	return scriptrt.NewModules(scriptrt.WithModule("testmod", scriptrt.ModuleFunc(
		"Test-only helper for registering a schedule entrypoint.",
		func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"register": scriptrt.MakeStarFn(
					"Register the given function as a schedule entrypoint under its own name.",
					[]scriptrt.Param{
						{Name: "fn", Doc: "The Starlark function to register."},
					},
					[]scriptrt.Return{},
					func(t *starlark.Thread, fn *starlark.Function) error {
						s, err := scriptrt.SessionFromThread(t)
						if err != nil {
							return err
						}
						wf, err := s.RegisterWorkflow(fn, nil, nil, nil, nil, 5, nil)
						if err != nil {
							return err
						}
						return RegisterEntrypoint(s, wf, fn.Name(), scriptrt.EntrypointTypeSchedule, nil, nil)
					},
				),
			}
		},
	)))
}

// persistScheduleEntrypoint registers a real, loadable schedule entrypoint in
// st via testScheduleRegistrar, so GetEntrypoint's workflow-side reload-and-load
// step (loadEntrypointsWithDeps) resolves it end to end,
// the same way PersistEntrypoints indexes a production script's registrations.
func persistScheduleEntrypoint(t *testing.T, ctx context.Context, st store.Store, rt *scriptrt.Runtime, scriptName, entrypointName string) {
	t.Helper()
	contents := fmt.Sprintf("def %s():\n    pass\n\ntestmod.register(%s)\n", entrypointName, entrypointName)
	script, err := st.AddNewScript(ctx, scriptName, contents, store.DefaultUser)
	if err != nil {
		t.Fatalf("AddNewScript(%s) error = %v", scriptName, err)
	}
	session, err := rt.LoadScript(script)
	if err != nil {
		t.Fatalf("LoadScript(%s) error = %v", scriptName, err)
	}
	if err := PersistEntrypoints(ctx, st, session); err != nil {
		t.Fatalf("PersistEntrypoints(%s) error = %v", scriptName, err)
	}
}

func newGetEntrypointTestMaestro(t *testing.T) (*Maestro, *mockstore.MockStore) {
	t.Helper()
	st := mockstore.NewMockStore(mockstore.MockStoreData{})
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), testScheduleRegistrar())
	m := &Maestro{Store: st, Runtime: rt}
	m.getEntrypointsFromStoreFn = temporalutil.NewExecuteActivityFunc[getEntrypointsFromStoreArgs, getEntrypointsFromStoreResult](
		"core", "get_entrypoints_from_store", nil, temporalutil.DefaultFastTimeout,
	)
	return m, st
}

// TestGetEntrypointIssuesScopedLookupAndResolves guards the production defect:
// the nil-script-id get_validator path must schedule a scoped Lookup and
// resolve the matching entrypoint through it, not fetch the type-wide list
// that exceeded Temporal's activity result size limit on large stores.
func TestGetEntrypointIssuesScopedLookupAndResolves(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	m, st := newGetEntrypointTestMaestro(t)
	persistScheduleEntrypoint(t, ctx, st, m.Runtime, "target.star", "target_entrypoint")
	persistScheduleEntrypoint(t, ctx, st, m.Runtime, "other.star", "other_entrypoint")

	cleanupCalls := 0
	m.Runtime.LoadModules(scriptrt.NewModules(scriptrt.WithModule("cleanup_tracker", cleanupTrackingModule{calls: &cleanupCalls})))

	a := &activities{store: st, runtime: m.Runtime, maestro: m}
	var gotArgs getEntrypointsFromStoreArgs
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(actCtx context.Context, args getEntrypointsFromStoreArgs) (*getEntrypointsFromStoreResult, error) {
		gotArgs = args
		return a.getEntrypointsFromStore(actCtx, args)
	}, activity.RegisterOptions{Name: getEntrypointsFromStoreActivityName})

	var got *scriptrt.Entrypoint
	env.ExecuteWorkflow(func(wfCtx workflow.Context) error {
		var err error
		got, err = m.GetEntrypoint(wfCtx, scriptrt.EntrypointTypeSchedule, "target.star", "target_entrypoint")
		return err
	})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if cleanupCalls != 1 {
		t.Fatalf("cleanup calls = %d, want 1 for the scoped result", cleanupCalls)
	}
	if gotArgs.Lookup == nil {
		t.Fatal("GetEntrypoint() did not issue a scoped Lookup; it must not fall back to the type-wide fetch")
	}
	if gotArgs.Lookup.ScriptName != "target.star" || gotArgs.Lookup.EntrypointName != "target_entrypoint" {
		t.Fatalf("GetEntrypoint() Lookup = %+v, want script=target.star entrypoint=target_entrypoint", gotArgs.Lookup)
	}
	if got == nil || got.Name() != "target_entrypoint" || got.ScriptName() != "target.star" {
		t.Fatalf("GetEntrypoint() = %+v, want target_entrypoint on target.star", got)
	}
}

func TestGetEntrypointResolvesFromLegacyUnscopedResult(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name             string
		entrypointName   string
		wantCleanupCalls int
	}{
		{name: "found", entrypointName: "target_entrypoint", wantCleanupCalls: 2},
		{name: "missing", entrypointName: "missing", wantCleanupCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, st := newGetEntrypointTestMaestro(t)
			persistScheduleEntrypoint(t, t.Context(), st, m.Runtime, "target.star", "target_entrypoint")
			persistScheduleEntrypoint(t, t.Context(), st, m.Runtime, "other.star", "other_entrypoint")

			cleanupCalls := 0
			m.Runtime.LoadModules(scriptrt.NewModules(scriptrt.WithModule("cleanup_tracker", cleanupTrackingModule{
				calls: &cleanupCalls,
				cleanupFn: func(ctx workflow.Context) error {
					cleanup := temporalutil.NewExecuteActivityFunc[struct{}, struct{}](
						"test", "cleanup", nil, temporalutil.DefaultFastTimeout,
					)
					_, err := cleanup(ctx, struct{}{}).Get(ctx)
					return err
				},
			})))

			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			cleanupActivities := 0
			env.RegisterActivityWithOptions(func(context.Context, struct{}) (struct{}, error) {
				cleanupActivities++
				return struct{}{}, nil
			}, activity.RegisterOptions{Name: "test/cleanup"})
			env.RegisterActivityWithOptions(func(ctx context.Context, _ getEntrypointsFromStoreArgs) (*getEntrypointsFromStoreResult, error) {
				// Replaying an old history returns the full list even though the new request is scoped.
				return (&activities{store: st, runtime: m.Runtime, maestro: m}).getEntrypointsFromStore(ctx, getEntrypointsFromStoreArgs{
					EntrypointType: scriptrt.EntrypointTypeSchedule,
				})
			}, activity.RegisterOptions{Name: getEntrypointsFromStoreActivityName})

			var got *scriptrt.Entrypoint
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				got, err = m.GetEntrypoint(ctx, scriptrt.EntrypointTypeSchedule, "target.star", tc.entrypointName)
				return err
			})

			err := env.GetWorkflowError()
			if tc.entrypointName == "missing" {
				if err == nil || !strings.Contains(err.Error(), "entrypoint not found") {
					t.Fatalf("workflow error = %v, want entrypoint-not-found error", err)
				}
			} else {
				if err != nil {
					t.Fatalf("workflow error = %v", err)
				}
				if got == nil || got.Name() != tc.entrypointName || got.ScriptName() != "target.star" {
					t.Fatalf("GetEntrypoint() = %+v, want target_entrypoint on target.star", got)
				}
			}
			if cleanupCalls != tc.wantCleanupCalls || cleanupActivities != tc.wantCleanupCalls {
				t.Fatalf("cleanup calls = %d, activities = %d, want %d each", cleanupCalls, cleanupActivities, tc.wantCleanupCalls)
			}
		})
	}
}

func TestGetEntrypointReturnsNotFoundError(t *testing.T) {
	t.Parallel()

	m, st := newGetEntrypointTestMaestro(t)
	a := &activities{store: st, runtime: m.Runtime, maestro: m}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(actCtx context.Context, args getEntrypointsFromStoreArgs) (*getEntrypointsFromStoreResult, error) {
		return a.getEntrypointsFromStore(actCtx, args)
	}, activity.RegisterOptions{Name: getEntrypointsFromStoreActivityName})

	env.ExecuteWorkflow(func(wfCtx workflow.Context) error {
		_, err := m.GetEntrypoint(wfCtx, scriptrt.EntrypointTypeSchedule, "missing.star", "missing_phase")
		return err
	})

	err := env.GetWorkflowError()
	if err == nil || !strings.Contains(err.Error(), "entrypoint not found") {
		t.Fatalf("workflow error = %v, want entrypoint-not-found error", err)
	}
}

func TestGetEntrypointsFromStoreRejectsPartialFilter(t *testing.T) {
	t.Parallel()

	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	_, err := (&activities{store: s}).getEntrypointsFromStore(context.Background(), getEntrypointsFromStoreArgs{
		EntrypointType: scriptrt.EntrypointTypeSchedule,
		ExistenceCheck: &entrypointLookup{
			ScriptName: "test.star",
		},
	})
	if err == nil {
		t.Fatal("getEntrypointsFromStore() error = nil, want partial-filter error")
	}
}
