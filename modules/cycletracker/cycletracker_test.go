// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cycletracker

import (
	"context"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestCycleTrackerModule_Increment(t *testing.T) {
	script := `
def test():
    cycletracker.increment()
    cycletracker.increment()
    cycletracker.fail_if(1)
`

	modules := scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))
	s, err := scriptrt.NewRuntimeWithModules(slogt.New(t), modules).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("test")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	_, err = s.Execute(test, &scriptrt.Args{})
	if err == nil {
		t.Errorf("Expected error, got: %v", err)
	}
}

func TestCycleTrackerModule_Reset(t *testing.T) {
	script := `
def test():
    cycletracker.increment()
    cycletracker.reset()
    return cycletracker.fail_if(0)
`

	modules := scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))
	s, err := scriptrt.NewRuntimeWithModules(slogt.New(t), modules).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("test")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	_, err = s.Execute(test, &scriptrt.Args{})
	if err != nil {
		t.Errorf("Expected no error, got: %v", err)
	}
}

func TestCycleTrackerModuleRecursion(t *testing.T) {
	script := `
# this script is kind of goofy but it's just to test that the cycle tracker and script runtime
# can handle recursion without blowing up the stack
def main_fn():
	print("main_fn")
	cycletracker.increment()
	if cycletracker.get() > 200:
		return
	if cycletracker.get() > 100:
		fn2()

	main_fn()

def fn2():
	print("fn2")
	cycletracker.increment()
	main_fn()
`

	s, err := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("main_fn")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	// this should be allowed to recurse without crashing or blowing up the stack
	_, err = s.Execute(test, &scriptrt.Args{})
	if err != nil {
		t.Errorf("Expected no error, got: %v", err)
	}
}

func TestCycleTrackerModule_FailIf(t *testing.T) {
	script := `
def test():
    return cycletracker.fail_if(0)
`

	modules := scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule()))
	s, err := scriptrt.NewRuntimeWithModules(slogt.New(t), modules).
		LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	testValue, err := s.GetGlobal("test")
	if err != nil {
		t.Fatal(err)
	}

	var test *starlark.Function
	if fn, ok := testValue.(*starlark.Function); ok {
		test = fn
	} else {
		t.Fatal("Expected test to be a starlark function")
	}

	_, err = s.Execute(test, &scriptrt.Args{})
	if err != nil {
		t.Errorf("Expected no error, got: %v", err)
	}
}

func TestCycleTrackerCountPerSession(t *testing.T) {
	source := func(_ context.Context, name string) (*scriptrt.Script, error) {
		if name != "dep.star" {
			return nil, nil
		}
		return &scriptrt.Script{Name: name, Contents: `
def bump():
    cycletracker.increment()
    return cycletracker.get()
`}, nil
	}
	script := `
load("dep.star", "bump")

cycletracker.increment()
cycletracker.increment()
MAIN = cycletracker.get()
DEP = bump()
`
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule())))
	s, err := rt.LoadScript(&scriptrt.Script{Name: "main.star", Contents: script}, scriptrt.WithScriptSource(source))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]int{"MAIN": 2, "DEP": 1} {
		got, err := s.GetGlobal(name)
		if err != nil {
			t.Fatal(err)
		}
		if eq, err := starlark.Equal(got, starlark.MakeInt(want)); err != nil || !eq {
			t.Fatalf("%s = %v, want %d", name, got, want)
		}
	}
}

func TestCycleTrackerCountLivesAcrossREPLInputs(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("cycletracker", NewModule())))
	repl := scriptrt.NewREPLSession(rt, nil)
	if _, _, err := repl.Execute("cycletracker.increment()"); err != nil {
		t.Fatal(err)
	}
	got, _, err := repl.Execute("cycletracker.get()")
	if err != nil {
		t.Fatal(err)
	}
	if eq, err := starlark.Equal(got, starlark.MakeInt(1)); err != nil || !eq {
		t.Fatalf("count = %v, want 1", got)
	}
}
