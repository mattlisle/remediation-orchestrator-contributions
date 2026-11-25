// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"bytes"
	"encoding/json"
	"fmt"
	"iter"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestRuntime_NestedTypeNamespaces(t *testing.T) {
	tests := []struct {
		name           string
		moduleName     string
		declaredName   string
		registeredName string
	}{
		{name: "no namespace", registeredName: "ValidStarArgType"},
		{name: "namespace.Type", moduleName: "abc", registeredName: "abc.ValidStarArgType"},
		{name: "one nested namespace", moduleName: "abc", declaredName: "scriptrt.grpc.Request", registeredName: "abc.grpc.Request"},
		{name: "two nested namespaces", moduleName: "abc", declaredName: "scriptrt.xyz.foo.Request", registeredName: "abc.xyz.foo.Request"},
		{name: "deeply nested namespace", moduleName: "abc", declaredName: "scriptrt.xyz.foo.bar.MyType", registeredName: "abc.xyz.foo.bar.MyType"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			prototype := &validStarArgType{}
			want := MakeStarType("Example type.", prototype)
			if test.declaredName != "" {
				want = MakeStarTypeWithName("Example type.", prototype, test.declaredName)
			}
			module := ModuleFunc("Example module.", func() StarDict {
				return StarDict{}
			}, want)
			option := WithBuiltin(module)
			if test.moduleName != "" {
				option = WithModule(test.moduleName, module)
			}
			runtime := NewRuntimeWithModules(slogt.New(t), NewModules(option))
			wantName, nameErr := want.StarType(runtime)
			if nameErr != nil {
				t.Fatal(nameErr)
			}
			for _, name := range []string{test.registeredName, wantName, want.realStarType} {
				got, err := runtime.GetStarType(name)
				if err != nil || got != want {
					t.Errorf("GetStarType(%q) = %v, %v; want %v", name, got, err, want)
				}
				gotReflectType, err := toReflectType(runtime, name)
				if err != nil || gotReflectType != want.ReflectType() {
					t.Errorf("toReflectType(%q) = %v, %v; want %v", name, gotReflectType, err, want.ReflectType())
				}
			}
			conversionNames := []string{wantName, reflect.TypeOf(prototype).String()}
			// Go-to-Starlark conversion receives qualified Go type names; bare
			// builtin names are handled by registry lookup and toReflectType above.
			if test.moduleName != "" {
				conversionNames = append(conversionNames, test.registeredName)
			}
			for _, name := range conversionNames {
				gotName, err := toStarType(runtime, name)
				if err != nil || gotName != wantName {
					t.Errorf("toStarType(%q) = %q, %v; want %q", name, gotName, err, wantName)
				}
			}
			moduleTypes := runtime.StarModules()[test.moduleName].Types
			if moduleTypes[test.registeredName] != want {
				t.Errorf("registered types = %v; missing %q", moduleTypes, test.registeredName)
			}
			docs, err := GenerateModuleDocs(runtime, MarkdownDocGenerator())
			if err != nil {
				t.Fatalf("GenerateModuleDocs() error = %v", err)
			}
			docName := test.registeredName
			if test.moduleName == "" {
				docName = "builtins." + docName
			}
			if !strings.Contains(docs, docName) {
				t.Errorf("generated documentation is missing %q", docName)
			}
		})
	}
}

func TestRuntime_NestedTypesDoNotOverwriteEachOther(t *testing.T) {
	topLevel := MakeStarTypeWithName("Top-level request.", &validStarArgType{}, "scriptrt.Request")
	nestedRequest := MakeStarTypeWithName("Nested request.", &File{}, "scriptrt.grpc.Request")
	nestedResponse := MakeStarTypeWithName("Nested response.", &someNestedStructType{}, "scriptrt.grpc.Response")
	runtime := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("abc", ModuleFunc("Example module.", func() StarDict {
			return StarDict{}
		}, topLevel, nestedRequest, nestedResponse)),
	))
	for name, want := range map[string]StarType{
		"abc.Request":       topLevel,
		"abc.grpc.Request":  nestedRequest,
		"abc.grpc.Response": nestedResponse,
	} {
		got, err := runtime.GetStarType(name)
		if err != nil || got != want {
			t.Errorf("GetStarType(%q) = %v, %v; want %v", name, got, err, want)
		}
	}
}

func TestRuntime_ExecuteSimpleScript(t *testing.T) {
	script := "print('Hello World')"
	_, err := NewRuntimeWithModules(slogt.New(t), NewModules()).
		LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRuntime_ExecuteSimpleScriptWithModule(t *testing.T) {
	script := "example.coolfunc()"
	called := false
	_, err := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("example", ModuleFunc("some module", func() StarDict {
			return StarDict{
				"coolfunc": MakeStarFn(
					"Some cool function.",
					[]Param{},
					[]Return{},
					func(t *starlark.Thread) error {
						called = true
						return nil
					},
				),
			}
		})),
	)).
		LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	if !called {
		t.Fatal("expected called to be set to true, but it wasn't")
	}
}

func TestRuntime_ExecuteSimpleScriptWithModuleWithoutWorkflowContext(t *testing.T) {
	script := "example.coolfunc()"
	_, err := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("example", ModuleFunc("some module", func() StarDict {
			return StarDict{
				"coolfunc": MakeStarFn(
					"Some cool function.",
					[]Param{},
					[]Return{},
					func(ctx workflow.Context) error {
						return nil
					},
				),
			}
		})),
	)).
		LoadScript(&Script{Name: "test.star", Contents: script})
	if err == nil {
		// we expect an error because the function requires a workflow context
		// and we don't have one here
		t.Fatal("expected error, got none")
	}
}

func TestRuntime_ExecuteSimpleScriptWithModuleWithWorkflowContext(t *testing.T) {
	script := `
def main():
	example.coolfunc()
`
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("example", ModuleFunc("some module", func() StarDict {
			return StarDict{
				"coolfunc": MakeStarFn(
					"Some cool function.",
					[]Param{},
					[]Return{},
					func(ctx workflow.Context) error {
						return nil
					},
				),
			}
		})),
	))

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	testWf := func(ctx workflow.Context) error {
		ses, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
		if err != nil {
			t.Fatal("expected no error, got none")
		}

		_, err = ses.Execute(ses.globals["main"], &Args{}, WithTemporalThreadModifier(ctx))
		if err != nil {
			t.Fatalf("expected no error, got %s", err.Error())
		}

		err = env.GetWorkflowError()
		if err != nil {
			t.Fatalf("expected no error, got %s", err.Error())
		}

		return nil
	}

	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)

	err := env.GetWorkflowError()
	if err != nil {
		t.Fatalf("expected no error, got %s", err.Error())
	}
}

func TestRuntime_ExecuteModuleFunctionWithWorkflowContextAndThread(t *testing.T) {
	script := `
def main():
	example.coolfunc("value")
`
	called := false
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("example", ModuleFunc("some module", func() StarDict {
			return StarDict{
				"coolfunc": MakeStarFn(
					"Some cool function.",
					[]Param{{Name: "value", Doc: "A value."}},
					[]Return{},
					func(ctx workflow.Context, thread *starlark.Thread, value string) error {
						threadCtx, ok := TemporalWorkflowContextFromThread(thread)
						if !ok || workflow.GetInfo(threadCtx).WorkflowExecution.ID != workflow.GetInfo(ctx).WorkflowExecution.ID {
							return fmt.Errorf("function did not receive the current workflow context and thread")
						}
						called = value == "value"
						return nil
					},
				),
			}
		})),
	))

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ses, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
		if err != nil {
			return err
		}
		_, err = ses.Execute(ses.globals["main"], &Args{}, WithTemporalThreadModifier(ctx))
		return err
	})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("function was not called")
	}
}

func TestRuntime_NonexistentModuleStaticError(t *testing.T) {
	script := `
def entrypoint():
	# we want this script to fail to load because this module doesn't exist
	unloadedmodule.run_thing()`

	_, err := NewRuntimeWithModules(slogt.New(t), NewModules()).
		LoadScript(&Script{Name: "test.star", Contents: script})
	if err == nil {
		t.Fatal("expected error, got none")
	}
	if !strings.Contains(err.Error(), "undefined: unloadedmodule") {
		t.Fatalf("expected err (%s) to contain text 'undefined: unloadedmodule'", err.Error())
	}
}

func TestRuntime_ExecuteFunctionCall(t *testing.T) {
	var recordedF *starlark.Function
	var printVal string
	modules := NewModules(WithBuiltin(ModuleFunc("some module", func() StarDict {
		dict := make(StarDict)
		dict["register"] = MakeStarFn(
			"This registers a function.",
			[]Param{
				{Name: "fn", Doc: "The function to register."},
			},
			[]Return{},
			func(t *starlark.Thread, v *starlark.Function) error {
				recordedF = v
				return nil
			},
		)

		dict["test_print"] = MakeStarFn(
			"This prints a string.",
			[]Param{
				{Name: "s", Doc: "The string to print."},
			},
			[]Return{},
			func(t *starlark.Thread, s string) error {
				printVal = s
				return nil
			},
		)

		return dict
	})))

	script := `
def greet(): 
	test_print('Hello')
	
register(greet)`

	s, err := NewRuntimeWithModules(slogt.New(t), modules).
		LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	args := &Args{}
	if _, err := s.Execute(recordedF, args); err != nil {
		t.Errorf("Expected no error, got: %v", err)
	}

	if printVal != "Hello" {
		t.Fatalf("did not actually call function, got %q", printVal)
	}
}

func TestRuntime_ExecuteScriptWithListIterator(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("This is a thing.", &Thing{}))

	script := `
def test_things():
	things = []
	for thing in get_things():
		print(thing.something)
		things.append(thing)

	assert(len(things), 3)
	assert(things[0].something, "thing1")
	assert(things[1].something, "thing2")
	assert(things[2].something, "thing3")

	check_things(things)
	check_things(list(get_things()))

register(test_things)
`

	things := []*Thing{
		{Something: "thing1"},
		{Something: "thing2"},
		{Something: "thing3"},
	}

	var recordedF *starlark.Function

	modules := NewModules(WithBuiltin(ModuleFunc("some module", func() StarDict {
		return StarDict{
			"register": MakeStarFn(
				"This registers a function.",
				[]Param{
					{Name: "fn", Doc: "The function to register."},
				},
				[]Return{},
				func(t *starlark.Thread, v *starlark.Function) error {
					recordedF = v
					return nil
				},
			),
			"assert": MakeStarFn(
				"This asserts equality between two values.",
				[]Param{
					{Name: "a", Doc: "The first value."},
					{Name: "b", Doc: "The second value."},
				},
				[]Return{},
				func(t *starlark.Thread, a, b any) error {
					if !reflect.DeepEqual(a, b) {
						return fmt.Errorf("%v != %v", a, b)
					}
					return nil
				},
			),
			"get_things": MakeStarFn(
				"This returns a list of things.",
				[]Param{},
				[]Return{
					{Name: "things", Doc: "A list of things."},
				},
				func(t *starlark.Thread) (*ListIterator[*Thing], error) {
					var seq iter.Seq[*Thing] = func(yield func(*Thing) bool) {
						for _, thing := range things {
							if !yield(thing) {
								break
							}
						}
					}
					return NewListIterator(seq), nil
				},
			),
			"check_things": MakeStarFn(
				"This checks a list of things.",
				[]Param{
					{Name: "things", Doc: "A list of things."},
				},
				[]Return{},
				func(t *starlark.Thread, got []*Thing) error {
					if !reflect.DeepEqual(got, things) {
						return fmt.Errorf("expected things %v, got %v", things, got)
					}
					return nil
				},
			),
		}
	})))

	rt.LoadModules(modules)

	s, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}

	_, err = s.Execute(recordedF, &Args{})
	if err != nil {
		t.Fatalf("failed to execute test_things() starlark function: %v", err)
	}
}

func TestRuntime_FailedListCallReturnsItsError(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("This is a thing.", &Thing{}))
	rt.LoadModules(NewModules(WithBuiltin(ModuleFunc("some module", func() StarDict {
		return StarDict{
			"get_things": MakeStarFn(
				"This fails to list things.",
				[]Param{},
				[]Return{{Name: "things", Doc: "A list of things."}},
				func(t *starlark.Thread) (*ListIterator[*Thing], error) {
					return nil, fmt.Errorf("listing failed")
				},
			),
		}
	}))))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: "get_things()\n"})
	if err == nil || !strings.Contains(err.Error(), "listing failed") {
		t.Fatalf("got %v, want the call's error", err)
	}
}

func TestRuntime_ExecuteScriptWithStructArgs(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("This is a thing.", &Thing{}))

	script := `
def main_fn(int_list, float_list, string_list, bool_list, test_dict):
	"""This function is used to just test.

    Args:
        int_list: list[int], list of random integers
        float_list: list[float], list of random floats
        string_list: list[string], list of random strings
        bool_list: list[bool], list of random booleans
        test_dict: dict[string:string], a dict of random strings
	"""
	pass

thing = register(main_fn, ["s1", "s2", 3], {"s1": 1, "s2": "s2", "s3": True, "s4": 4.5}, args={"h": "i", "a": 1})
do_thing(thing)`

	modules := NewModules(WithBuiltin(ModuleFunc("some module", func() StarDict {
		return StarDict{
			"do_thing": MakeStarFn(
				"This does a thing.",
				[]Param{
					{Name: "thing", Doc: "The thing to do."},
				},
				[]Return{},
				func(t *starlark.Thread, thing *Thing) error {
					if thing == nil {
						return fmt.Errorf("expecting non-nil thing")
					}
					if thing.Something != "a thing" {
						return fmt.Errorf("got %s thing, want a thing", thing.Something)
					}
					return nil
				},
			),
			"register": MakeStarFn(
				"This registers a thing.",
				[]Param{
					{Name: "main_fn", Doc: "The main function to register."},
					{Name: "l", Doc: "A list."},
					{Name: "d", Doc: "A dict."},
					{Name: "args", Doc: "Some args.", Optional: true, Default: map[string]any{}},
				},
				[]Return{
					{Name: "thing", Doc: "A thing."},
				},
				func(t *starlark.Thread, mainFn *starlark.Function, l []any, d map[string]any, args map[string]any) (*Thing, error) {
					var rawArgs map[string]any
					err := json.Unmarshal([]byte(`
					{
						"int_list": [1, 2, 3],
						"float_list": [1.1, 2.2, 3.3],
						"string_list": ["hello", "there"],
						"bool_list": [true, false, true],
						"test_dict": {
							"a": "one",
							"b": "two",
							"c": "hello",
							"d": "there"
						}
					}`), &rawArgs)
					if err != nil {
						return nil, fmt.Errorf("couldn't unmarshal args: %w", err)
					}

					fnArgs, err := NewArgsFromMap(
						rt,
						mainFn,
						rawArgs,
					)
					if err != nil {
						return nil, fmt.Errorf("couldn't create fn args from json: %w", err)
					}

					_, _, err = fnArgs.ToStarlarkTuple(rt)
					if err != nil {
						return nil, fmt.Errorf("couldn't convert fn args to starlark tuple: %w", err)
					}

					foundString := false
					foundInt := false
					foundBool := false
					foundFloat := false

					for _, v := range d {
						switch v.(type) {
						case string:
							foundString = true
						case int64:
							foundInt = true
						case bool:
							foundBool = true
						case float64:
							foundFloat = true
						}
					}

					errs := make([]error, 0)

					if !foundString {
						errs = append(errs, fmt.Errorf("expecting string in dict"))
					}
					if !foundInt {
						errs = append(errs, fmt.Errorf("expecting int in dict"))
					}
					if !foundBool {
						errs = append(errs, fmt.Errorf("expecting bool in dict"))
					}
					if !foundFloat {
						errs = append(errs, fmt.Errorf("expecting float in dict"))
					}

					if len(errs) > 0 {
						return nil, fmt.Errorf("%v", errs)
					}

					return &Thing{Something: "a thing"}, nil
				},
			),
		}
	})))

	rt.LoadModules(modules)

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}
}

type Thing struct {
	Something string
	Other     string
	Strings   []string
}

func (t *Thing) Attrs() StarDict {
	return StarDict{
		"print": MakeStarFn(
			"This function prints the thing.",
			[]Param{},
			[]Return{},
			func(_ *starlark.Thread) error {
				fmt.Println("From Thing.print():")
				fmt.Printf("Something: %s\n", t.Something)
				fmt.Printf("Other: %s\n", t.Other)
				return nil
			},
		),
		"something": MakeStarValue("This is the something attribute.", t.Something),
		"strings":   MakeStarValue("This is the strings attribute.", t.Strings),
	}
}

type testModule struct{}

func (t *testModule) Doc() string {
	return "This is a test module."
}

func (t *testModule) ToStarDict() StarDict {
	return StarDict{
		"get_thing": MakeStarFn(
			"This returns a thing.",
			[]Param{},
			[]Return{
				{Name: "thing", Doc: "The thing to return."},
			},
			func(t *starlark.Thread) (*Thing, error) {
				return &Thing{Something: "some thing", Other: "other thing"}, nil
			}),
		"print_thing": MakeStarFn(
			"This prints a thing.",
			[]Param{
				{Name: "thing", Doc: "The thing to print."},
			},
			[]Return{},
			func(t *starlark.Thread, thing *Thing) error {
				fmt.Println("From scriptrt.print_thing():")
				fmt.Printf("Something: %s\n", thing.Something)
				fmt.Printf("Other: %s\n", thing.Other)
				return nil
			}),
		"SOME_STRING_ENUM": MakeStarValue("This is a string.", someStringType("some string")),
		"print_string_enum": MakeStarFn(
			"This prints a string.",
			[]Param{
				{Name: "string", Doc: "Some string."},
			},
			[]Return{},
			func(t *starlark.Thread, string someStringType) error {
				fmt.Printf("scriptrt.SomeStringType: %s\n", string)
				return nil
			},
		),
	}
}

func TestRuntime_Module(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("This is a thing.", &Thing{}))
	rt.registerStarType("scriptrt", MakeStarType("This is a string.", someStringType("")))

	module := &testModule{}
	modules := NewModules(WithModule("scriptrt", module))
	rt.LoadModules(modules)

	docs, err := GenerateModuleDocs(rt, MarkdownDocGenerator())
	if err != nil {
		t.Fatalf("couldn't generate module docs: %s", err)
	}
	fmt.Println(docs)

	script := `
def print_info(thing):
	"""Prints contents of a thing.

	Args:
		thing: scriptrt.Thing, a thing
	"""
	print(thing.something)
	thing.print()

	# These won't work.
	# print(thing.Other)
	# print(thing.other)

# Builtin functions in Go will wrap structs as Starlark values.
thing = scriptrt.get_thing()

# Passing it to a Starlark function will pass it as a Starlark value,
# so only exported Starlark attributes can be used in this function.
print_info(thing) 

# Passing it back to a builtin function in Go will unwrap it back to
# the original struct.
scriptrt.print_thing(thing)

# Basic type aliases also work.
scriptrt.print_string_enum(scriptrt.SOME_STRING_ENUM)
`

	_, err = rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatal(err)
	}
}

// TestRuntime_ThreadLocalHook tests setting the hook via a ThreadModifier
func TestRuntime_ThreadLocalHook(t *testing.T) {
	var hookLog bytes.Buffer
	hook := func(funcName string, thread *starlark.Thread, args starlark.Tuple, kwargs []starlark.Tuple, position string) error {
		fmt.Fprintf(&hookLog, "Hook called for: %s, Args: %s\n", funcName, args.String())
		return nil
	}

	var recordedF *starlark.Function
	called := false

	rt := NewRuntime(slogt.New(t))
	modules := NewModules(
		WithModule("hooktest3", ModuleFunc("hook test module 3", func() StarDict {
			return StarDict{
				"register": MakeStarFn(
					"Registers the main func",
					[]Param{{Name: "fn", Doc: "Function"}},
					[]Return{},
					func(t *starlark.Thread, fn *starlark.Function) error {
						recordedF = fn
						return nil
					},
				),
				"do_hook_thing": MakeStarFn(
					"Calls the hook",
					[]Param{{Name: "val", Doc: "A value"}},
					[]Return{},
					func(t *starlark.Thread, val int) error {
						called = true
						return nil
					},
				),
			}
		})),
	)
	rt.LoadModules(modules)

	script := `
def main():
    hooktest3.do_hook_thing(123)

hooktest3.register(main)
`
	s, err := rt.LoadScript(&Script{Name: "hook_test3.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}

	if recordedF == nil {
		t.Fatal("Main function was not registered")
	}

	// Execute WITHOUT the hook modifier first
	_, err = s.Execute(recordedF, &Args{})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if !called {
		t.Fatal("Go function not called in first execution")
	}
	if hookLog.Len() != 0 {
		t.Fatalf("Hook log should be empty after first execution, got: %s", hookLog.String())
	}

	// Execute WITH the hook modifier
	called = false
	_, err = s.Execute(recordedF, &Args{}, WithFunctionHooks(hook)) // Pass the modifier
	if err != nil {
		t.Fatalf("Execute with hook failed: %v", err)
	}
	if !called {
		t.Fatal("Go function not called in second execution")
	}

	expectedLog := "Hook called for: main, Args: ()\n" +
		"Hook called for: hooktest3.do_hook_thing, Args: (123,)\n"
	if hookLog.String() != expectedLog {
		t.Errorf("Hook log mismatch:\nExpected: %s\nGot:      %s", expectedLog, hookLog.String())
	}
}

type sessionCleanerModuleFunc func(workflow.Context) error

func (fn sessionCleanerModuleFunc) CleanupWorkflow(ctx workflow.Context) error {
	return fn(ctx)
}

func (fn sessionCleanerModuleFunc) Doc() string {
	return "doc"
}

func (fn sessionCleanerModuleFunc) ToStarDict() StarDict {
	return make(StarDict)
}

func TestSession_CleanupSimpleScript(t *testing.T) {
	script := "fail('this is a test')"
	called := 0
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("cleaner", sessionCleanerModuleFunc(func(ctx workflow.Context) error {
			info := workflow.GetInfo(ctx)
			if info.WorkflowExecution.ID != "default-test-workflow-id" {
				return fmt.Errorf("unknown workflow id: %s", info.WorkflowExecution.ID)
			}
			called++
			return nil
		})),
	))

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	testWf := func(ctx workflow.Context) error {
		_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script}, WithWorkflowContext(ctx))
		if err == nil {
			t.Fatal("unexpected success")
		}
		if err.Error() != `error executing script: couldn't exec file: fail: this is a test` {
			t.Fatalf("unexpected error: %v", err)
		}
		err = env.GetWorkflowError()
		if err != nil {
			t.Fatalf("expected no error, got %s", err.Error())
		}

		return nil
	}

	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)

	err := env.GetWorkflowError()
	if err != nil {
		t.Fatalf("expected no error, got %s", err.Error())
	}

	if called != 1 {
		t.Fatalf("expected called to be set to 1, but it was %d", called)
	}
}

func TestSession_CleanupFunctionCall(t *testing.T) {
	script := `
def main():
  fail("expected failure")
`
	called := 0
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("cleaner", sessionCleanerModuleFunc(func(ctx workflow.Context) error {
			info := workflow.GetInfo(ctx)
			if info.WorkflowExecution.ID != "default-test-workflow-id" {
				return fmt.Errorf("unknown workflow id: %s", info.WorkflowExecution.ID)
			}
			called++
			return nil
		})),
	))

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	testWf := func(ctx workflow.Context) error {
		ses, err := rt.LoadScript(&Script{Name: "test.star", Contents: script}, WithWorkflowContext(ctx))
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		_, err = ses.Execute(ses.globals["main"], &Args{}, WithTemporalThreadModifier(ctx))
		if err == nil {
			t.Fatal("unexpected success")
		}
		if err.Error() != `runtime: failed to call function "<function main>" "fail: expected failure": fail: expected failure` {
			t.Fatalf("unexpected error: %v", err)
		}
		err = env.GetWorkflowError()
		if err != nil {
			t.Fatalf("expected no error, got %s", err.Error())
		}

		return nil
	}

	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)

	err := env.GetWorkflowError()
	if err != nil {
		t.Fatalf("expected no error, got %s", err.Error())
	}

	// we expect the be cleaned up twice, once for the executeGlobal() call in LoadScript
	// and then again in the Execute() call.
	if called != 2 {
		t.Fatalf("expected called to be set to 2, but it was %d", called)
	}
}

func TestScriptRT_StructFunction(t *testing.T) {
	tests := []struct {
		name     string
		script   string
		expected interface{}
	}{
		{
			name:     "simple struct creation",
			script:   `result = struct(name="test", value=42, enabled=True)`,
			expected: "not nil",
		},
		{
			name:     "empty struct creation",
			script:   `result = struct()`,
			expected: "not nil",
		},
		{
			name: "struct with various types",
			script: `result = struct(
				string_field="hello",
				int_field=123,
				float_field=3.14,
				bool_field=True,
				list_field=[1, 2, 3],
				dict_field={"nested": "value"}
			)`,
			expected: "not nil",
		},
		{
			name: "accessing struct fields",
			script: `person = struct(name="Alice", age=30)
name_result = person.name
age_result = person.age
result = [name_result, age_result]`,
			expected: []interface{}{"Alice", int64(30)},
		},
		{
			name: "struct immutability test",
			script: `person = struct(name="Bob")
result = person.name`,
			expected: "Bob",
		},
		{
			name: "struct usage within functions",
			script: `def create_person(name, age):
	return struct(name=name, age=age, type="person")

def get_person_info(person):
	return "Name: " + person.name + ", Age: " + str(person.age)

alice = create_person("Alice", 25)
bob = create_person("Bob", 30)

alice_info = get_person_info(alice)
bob_info = get_person_info(bob)

result = [alice_info, bob_info, alice.type]`,
			expected: []interface{}{"Name: Alice, Age: 25", "Name: Bob, Age: 30", "person"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := NewRuntime(slogt.New(t))
			rt.LoadModules(NewModules())

			script := &Script{
				Name:     tt.name + ".star",
				Contents: tt.script,
			}

			session, err := rt.LoadScript(script)
			if err != nil {
				t.Fatalf("Failed to load script: %v", err)
			}

			resultVal, err := session.GetGlobal("result")
			if err != nil {
				t.Fatalf("Script must define a 'result' variable: %v", err)
			}

			goResult, err := FromStarValue(resultVal)
			if err != nil {
				t.Fatalf("Failed to convert result: %v", err)
			}

			if tt.expected == "not nil" {
				if goResult == nil {
					t.Errorf("Expected non-nil result, got nil")
				}
			} else {
				if !reflect.DeepEqual(goResult, tt.expected) {
					t.Errorf("Expected %v, got %v", tt.expected, goResult)
				}
			}
		})
	}
}

func TestRuntime_ExecuteScriptWithOptionalArgs_BugReproduction(t *testing.T) {
	// This test reproduces the bug where optional arguments were incorrectly
	// appended to positional arguments instead of being passed as kwargs
	script := `
def test_function(required_arg, optional_arg=None):
    """Test function with optional argument.

    Args:
        required_arg: string, required argument
    Kwargs:
        optional_arg: dict[string:string], optional argument with default None
    """
    if not optional_arg:
        val = "None"
    else:
        val = optional_arg["key"]
    return "required: {required_arg}, optional: {optional_arg}".format(required_arg=required_arg, optional_arg=val)
`

	rt := NewRuntimeWithModules(slogt.New(t), NewModules())

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	testWf := func(ctx workflow.Context) error {
		ses, err := rt.LoadScript(&Script{Name: "test.star", Contents: script}, WithWorkflowContext(ctx))
		if err != nil {
			return fmt.Errorf("failed to load script: %w", err)
		}

		// Get the main function
		mainFn, err := ses.GetGlobal("test_function")
		if err != nil {
			return fmt.Errorf("failed to get main function: %w", err)
		}

		mainFnFunc, ok := mainFn.(*starlark.Function)
		if !ok {
			return fmt.Errorf("expected starlark.Function, got %T", mainFn)
		}

		fnArgs, err := NewArgsFromMap(
			ses.rt,
			mainFnFunc,
			map[string]any{
				"required_arg": "hello",
				"optional_arg": map[string]string{
					"key": "value",
				},
			},
		)
		if err != nil {
			return fmt.Errorf("couldn't create fn args from map: %w", err)
		}
		// Execute the main function
		handle, err := ses.Execute(mainFn, fnArgs, WithTemporalThreadModifier(ctx))
		if err != nil {
			return fmt.Errorf("failed to execute main function: %w", err)
		}

		// Get the result
		var result string
		if err := handle.Get(&result); err != nil {
			return fmt.Errorf("failed to get result: %w", err)
		}

		expected := "required: hello, optional: value"
		if result != expected {
			t.Errorf("expected result %q, got %q", expected, result)
		}

		return nil
	}

	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)

	err := env.GetWorkflowError()
	if err != nil {
		t.Fatalf("expected no error, got %s", err.Error())
	}
}

func TestRuntime_ExecuteScriptWithStructArgsAndOptionalKwargs_BugReproduction(t *testing.T) {
	// This test reproduces the bug specifically with struct arguments and optional kwargs
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("This is a thing.", &Thing{}))

	script := `
def main_fn(required_arg, optional_arg=None):
    """Test function with required and optional arguments.

    Args:
        required_arg: string, required argument
        optional_arg: string, optional argument with default None
    """
    return "required: {required_arg}, optional: {optional_arg}".format(required_arg=required_arg, optional_arg=optional_arg)

def main():
    # This would fail before the fix because kwargs were incorrectly appended to positional args
    result = main_fn("hello", optional_arg="world")
    return result
`

	modules := NewModules(WithBuiltin(ModuleFunc("test module", func() StarDict {
		return StarDict{
			"test_execution": MakeStarFn(
				"This tests execution with optional arguments.",
				[]Param{
					{Name: "main_fn", Doc: "The main function to test."},
					{Name: "args", Doc: "Arguments to pass.", Optional: true, Default: map[string]any{}},
				},
				[]Return{
					{Name: "result", Doc: "The result of execution."},
				},
				func(t *starlark.Thread, mainFn *starlark.Function, args map[string]any) (string, error) {
					s, err := SessionFromThread(t)
					if err != nil {
						return "", err
					}
					// Create args from map - this is where the bug would occur
					fnArgs, err := NewArgsFromMap(
						s.rt,
						mainFn,
						args,
					)
					if err != nil {
						return "", fmt.Errorf("couldn't create fn args from map: %w", err)
					}

					// Convert to starlark tuple - this is where the fix was applied
					starArgs, starKwargs, err := fnArgs.ToStarlarkTuple(s.rt)
					if err != nil {
						return "", fmt.Errorf("couldn't convert fn args to starlark tuple: %w", err)
					}

					// Verify that positional and keyword arguments are properly separated
					if len(starArgs) != 1 {
						return "", fmt.Errorf("expected 1 positional argument, got %d", len(starArgs))
					}

					if len(starKwargs) != 1 {
						return "", fmt.Errorf("expected 1 keyword argument, got %d", len(starKwargs))
					}

					// Verify the keyword argument name
					kwargName := starKwargs[0].Index(0).(starlark.String)
					if kwargName.GoString() != "optional_arg" {
						return "", fmt.Errorf("expected keyword argument name 'optional_arg', got %s", kwargName.GoString())
					}

					// Execute the function with proper args and kwargs
					result, err := starlark.Call(t, mainFn, starArgs, starKwargs)
					if err != nil {
						return "", fmt.Errorf("failed to call function: %w", err)
					}

					return result.String(), nil
				},
			),
		}
	})))

	rt.LoadModules(modules)

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	testWf := func(ctx workflow.Context) error {
		ses, err := rt.LoadScript(&Script{Name: "test.star", Contents: script}, WithWorkflowContext(ctx))
		if err != nil {
			return fmt.Errorf("failed to load script: %w", err)
		}

		// Get the main function
		mainFn, err := ses.GetGlobal("main")
		if err != nil {
			return fmt.Errorf("failed to get main function: %w", err)
		}

		// Execute the main function
		handle, err := ses.Execute(mainFn, &Args{}, WithTemporalThreadModifier(ctx))
		if err != nil {
			return fmt.Errorf("failed to execute main function: %w", err)
		}

		// Get the result
		var result string
		if err := handle.Get(&result); err != nil {
			return fmt.Errorf("failed to get result: %w", err)
		}

		expected := "required: hello, optional: world"
		if result != expected {
			t.Errorf("expected result %q, got %q", expected, result)
		}

		return nil
	}

	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)

	err := env.GetWorkflowError()
	if err != nil {
		t.Fatalf("expected no error, got %s", err.Error())
	}
}

func TestToStarlarkTuple_OptionalArgsSeparation(t *testing.T) {
	// This test specifically verifies that ToStarlarkTuple properly separates
	// positional and keyword arguments
	rt := NewRuntime(slogt.New(t))

	script := `
def test_function(required_arg, optional_arg=None):
    """Test function with optional argument.

    Args:
      required_arg: string, required argument
    Kwargs:
      optional_arg: string, optional argument with default None
    """
    pass
`

	ses, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("failed to load script: %s", err)
	}

	// Get the function
	fn, err := ses.GetGlobal("test_function")
	if err != nil {
		t.Fatalf("failed to get function: %s", err)
	}

	starlarkFn, ok := fn.(*starlark.Function)
	if !ok {
		t.Fatalf("expected starlark.Function, got %T", fn)
	}

	// Create args with both positional and keyword arguments
	argsMap := map[string]any{
		"required_arg": "hello",
		"optional_arg": "world",
	}

	args, err := NewArgsFromMap(rt, starlarkFn, argsMap)
	if err != nil {
		t.Fatalf("failed to create args: %s", err)
	}

	// Convert to starlark tuple
	starArgs, starKwargs, err := args.ToStarlarkTuple(rt)
	if err != nil {
		t.Fatalf("failed to convert to starlark tuple: %s", err)
	}

	// Verify positional arguments
	if len(starArgs) != 1 {
		t.Errorf("expected 1 positional argument, got %d", len(starArgs))
	}

	requiredArg := starArgs[0].(starlark.String)
	if requiredArg.GoString() != "hello" {
		t.Errorf("expected positional argument 'hello', got %s", requiredArg.GoString())
	}

	// Verify keyword arguments
	if len(starKwargs) != 1 {
		t.Errorf("expected 1 keyword argument, got %d", len(starKwargs))
	}

	kwargName := starKwargs[0].Index(0).(starlark.String)
	kwargValue := starKwargs[0].Index(1).(starlark.String)

	if kwargName.GoString() != "optional_arg" {
		t.Errorf("expected keyword argument name 'optional_arg', got %s", kwargName.GoString())
	}

	if kwargValue.GoString() != "world" {
		t.Errorf("expected keyword argument value 'world', got %s", kwargValue.GoString())
	}
}

func TestToStarlarkTuple_OnlyOptionalArgs(t *testing.T) {
	// This test verifies that optional arguments work correctly when only
	// optional arguments are provided (no positional args)
	rt := NewRuntime(slogt.New(t))

	script := `
def test_function(optional_arg=None):
    """Test function with only optional argument.

    Kwargs:
        optional_arg: string, optional argument with default None
    """
    pass
`

	ses, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("failed to load script: %s", err)
	}

	// Get the function
	fn, err := ses.GetGlobal("test_function")
	if err != nil {
		t.Fatalf("failed to get function: %s", err)
	}

	starlarkFn, ok := fn.(*starlark.Function)
	if !ok {
		t.Fatalf("expected starlark.Function, got %T", fn)
	}

	// Create args with only keyword arguments
	argsMap := map[string]any{
		"optional_arg": "world",
	}

	args, err := NewArgsFromMap(rt, starlarkFn, argsMap)
	if err != nil {
		t.Fatalf("failed to create args: %s", err)
	}

	// Convert to starlark tuple
	starArgs, starKwargs, err := args.ToStarlarkTuple(rt)
	if err != nil {
		t.Fatalf("failed to convert to starlark tuple: %s", err)
	}

	// Verify no positional arguments
	if len(starArgs) != 0 {
		t.Errorf("expected 0 positional arguments, got %d", len(starArgs))
	}

	// Verify keyword arguments
	if len(starKwargs) != 1 {
		t.Errorf("expected 1 keyword argument, got %d", len(starKwargs))
	}

	kwargName := starKwargs[0].Index(0).(starlark.String)
	kwargValue := starKwargs[0].Index(1).(starlark.String)

	if kwargName.GoString() != "optional_arg" {
		t.Errorf("expected keyword argument name 'optional_arg', got %s", kwargName.GoString())
	}

	if kwargValue.GoString() != "world" {
		t.Errorf("expected keyword argument value 'world', got %s", kwargValue.GoString())
	}
}

func TestMaestroKwarg_AutomaticAvailability(t *testing.T) {
	// Test that all functions automatically accept maestro kwarg
	script := `
def test():
	# Functions should accept maestro kwarg without declaring it
	result1 = example.returns_string(maestro={})
	result2 = example.returns_int(maestro={"use_result": False})
	return [result1, result2]

test()`

	var callCount int
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("example", ModuleFunc("test module", func() StarDict {
			return StarDict{
				"returns_string": MakeStarFn(
					"Returns a string value",
					[]Param{},
					[]Return{{Name: "value", Doc: "A string value"}},
					func(t *starlark.Thread) (string, error) {
						callCount++
						return "hello", nil
					},
				),
				"returns_int": MakeStarFn(
					"Returns an int value",
					[]Param{},
					[]Return{{Name: "value", Doc: "An int value"}},
					func(t *starlark.Thread) (int, error) {
						callCount++
						return 42, nil
					},
				),
			}
		})),
	))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}

	if callCount != 2 {
		t.Errorf("Expected 2 function calls, got %d", callCount)
	}
}

func TestMaestroKwarg_UseResult(t *testing.T) {
	// Test that use_result wraps return values in Result type
	script := `
# Test successful result
result_ok = example.returns_string(maestro={"use_result": True})
assert(result_ok.is_ok())
assert(not result_ok.is_err())
assert(result_ok.unwrap() == "hello")
assert(result_ok.unwrap_or("default") == "hello")
assert(result_ok.expect("Should not fail") == "hello")

# Test error result
result_err = example.returns_error(maestro={"use_result": True})
assert(result_err.is_err())
assert(not result_err.is_ok())
assert(result_err.unwrap_or("default") == "default")

# Test that normal calls still work
normal_result = example.returns_string()
assert(normal_result == "hello")
`

	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithBuiltin(ModuleFunc("test module", func() StarDict {
			return StarDict{
				"assert": MakeStarFn(
					"Assert a condition",
					[]Param{
						{Name: "condition", Doc: "The condition to check"},
					},
					[]Return{},
					func(t *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
		WithModule("example", ModuleFunc("example module", func() StarDict {
			return StarDict{
				"returns_string": MakeStarFn(
					"Returns a string value",
					[]Param{},
					[]Return{{Name: "value", Doc: "A string value"}},
					func(t *starlark.Thread) (string, error) {
						return "hello", nil
					},
				),
				"returns_error": MakeStarFn(
					"Returns an error",
					[]Param{},
					[]Return{{Name: "value", Doc: "Never returned"}},
					func(t *starlark.Thread) (string, error) {
						return "", fmt.Errorf("intentional error")
					},
				),
			}
		})),
	))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}
}

func TestMaestroKwarg_ResultConstructors(t *testing.T) {
	// Test the ok(), err(), and result() constructors
	script := `
# Test ok() constructor
ok_result = ok("success")
assert(ok_result.is_ok())
assert(ok_result.value == "success")
assert(ok_result.error == None)

# Test err() constructor
err_result = err("failure")
assert(err_result.is_err())
assert(err_result.error == "failure")
assert(err_result.value == None)

# Test result() constructor with both value and error
mixed_result = result(value="val", error="err")
assert(mixed_result.error == "err")
assert(mixed_result.value == "val")

# Test result() constructor with defaults
default_result = result()
assert(default_result.value == None)
assert(default_result.error == None)
`

	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithBuiltin(ModuleFunc("test module", func() StarDict {
			return StarDict{
				"assert": MakeStarFn(
					"Assert a condition",
					[]Param{
						{Name: "condition", Doc: "The condition to check"},
					},
					[]Return{},
					func(t *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
	))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}
}

func TestMaestroKwarg_ErrorHandling(t *testing.T) {
	// Test error handling with Result type
	script := `
def safe_divide(a, b):
	if b == 0:
		return err("division by zero")
	return ok(a / b)

# Test successful division
result = safe_divide(10, 2)
assert(result.is_ok())
assert(result.unwrap() == 5)

# Test division by zero
result_err = safe_divide(10, 0)
assert(result_err.is_err())
assert(result_err.unwrap_or(999) == 999)

# Test that we can check the error message
assert(result_err.error == "division by zero")

# Calling functions that would fail on error results is tested separately
# since Starlark doesn't have try/except
`

	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithBuiltin(ModuleFunc("test module", func() StarDict {
			return StarDict{
				"assert": MakeStarFn(
					"Assert a condition",
					[]Param{
						{Name: "condition", Doc: "The condition to check"},
					},
					[]Return{},
					func(t *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
	))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}

	// Test that unwrap() on error fails as expected
	scriptUnwrapFail := `
result_err = err("test error")
result_err.unwrap()  # This should fail
`
	_, err = rt.LoadScript(&Script{Name: "test_unwrap_fail.star", Contents: scriptUnwrapFail})
	if err == nil {
		t.Fatalf("Expected unwrap() on Err to fail")
	}
	if !strings.Contains(err.Error(), "called unwrap() on an Err value") {
		t.Errorf("Expected error message to contain 'called unwrap() on an Err value', got: %v", err)
	}

	// Test that expect() on error fails as expected
	scriptExpectFail := `
result_err = err("test error")
result_err.expect("Custom message")  # This should fail
`
	_, err = rt.LoadScript(&Script{Name: "test_expect_fail.star", Contents: scriptExpectFail})
	if err == nil {
		t.Fatalf("Expected expect() on Err to fail")
	}
	if !strings.Contains(err.Error(), "Custom message") {
		t.Errorf("Expected error message to contain custom message, got: %v", err)
	}
}

func TestMaestroKwarg_WithOptionalParams(t *testing.T) {
	// Test that maestro kwarg works alongside optional parameters
	script := `
# Test with no optional params and no maestro
result1 = example.process("required")
assert(result1 == "processed: required with default")

# Test with optional param but no maestro
result2 = example.process("required", optional="custom")
assert(result2 == "processed: required with custom")

# Test with maestro but no optional param
result3 = example.process("required", maestro={"use_result": True})
assert(result3.is_ok())
assert(result3.unwrap() == "processed: required with default")

# Test with both optional param and maestro
result4 = example.process("required", optional="custom", maestro={"use_result": True})
assert(result4.is_ok())
assert(result4.unwrap() == "processed: required with custom")

# Test with maestro as positional arg should still work with other kwargs
result5 = example.process("required", maestro={}, optional="positional")
assert(result5 == "processed: required with positional")
`

	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithBuiltin(ModuleFunc("test module", func() StarDict {
			return StarDict{
				"assert": MakeStarFn(
					"Assert a condition",
					[]Param{
						{Name: "condition", Doc: "The condition to check"},
					},
					[]Return{},
					func(t *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
		WithModule("example", ModuleFunc("example module", func() StarDict {
			return StarDict{
				"process": MakeStarFn(
					"Process a value with optional parameter",
					[]Param{
						{Name: "required", Doc: "Required parameter"},
						{Name: "optional", Doc: "Optional parameter", Optional: true, Default: "default"},
					},
					[]Return{{Name: "result", Doc: "Processed result"}},
					func(t *starlark.Thread, required string, optional string) (string, error) {
						return fmt.Sprintf("processed: %s with %s", required, optional), nil
					},
				),
			}
		})),
	))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}
}

func TestMaestroKwarg_MultipleReturns(t *testing.T) {
	// Test that use_result works with functions that return multiple values
	script := `
# Test function with multiple returns and use_result
result = example.get_pair(maestro={"use_result": True})
assert(result.is_ok())

# The unwrapped value should be a tuple
pair = result.unwrap()
assert(len(pair) == 2)
assert(pair[0] == "first")
assert(pair[1] == 42)

# Test without use_result
normal = example.get_pair()
assert(len(normal) == 2)
assert(normal[0] == "first")
assert(normal[1] == 42)
`

	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithBuiltin(ModuleFunc("test module", func() StarDict {
			return StarDict{
				"assert": MakeStarFn(
					"Assert a condition",
					[]Param{
						{Name: "condition", Doc: "The condition to check"},
					},
					[]Return{},
					func(t *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
		WithModule("example", ModuleFunc("example module", func() StarDict {
			return StarDict{
				"get_pair": MakeStarFn(
					"Returns a pair of values",
					[]Param{},
					[]Return{
						{Name: "first", Doc: "First value"},
						{Name: "second", Doc: "Second value"},
					},
					func(t *starlark.Thread) (string, int, error) {
						return "first", 42, nil
					},
				),
			}
		})),
	))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}
}

func TestSetEnabled(t *testing.T) {
	script := `
a = set(["foo", "bar"])
b = set(["bar", "baz"])
c = a | b
assert(c == set(["foo", "bar", "baz"]))
assert(c - a == set(["baz"]))
`

	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithBuiltin(ModuleFunc("assert", func() StarDict {
			return StarDict{
				"assert": MakeStarFn(
					"Assert a condition",
					[]Param{
						{Name: "condition", Doc: "The condition to check"},
					},
					[]Return{},
					func(t *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
	))

	_, err := rt.LoadScript(&Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("Failed to load script: %v", err)
	}
}

type utCustom struct{}

func (u *utCustom) Attrs() StarDict { return StarDict{} }

func TestMakeStarType_AutoRegistersDurable(t *testing.T) {
	// Ensure type is not pre-registered
	typ := reflect.TypeFor[utCustom]()
	if _, ok := typedValueRegistry[typeToString(typ)]; ok {
		t.Fatalf("test precondition failed: utCustom already registered")
	}

	rt := NewRuntime(nil)
	rt.registerStarType("", MakeStarType("doc", &utCustom{}))

	// Should be registered for DurableValue roundtrip
	if _, ok := typedValueRegistry[typeToString(typ)]; !ok {
		t.Fatalf("utCustom not registered by MakeStarType")
	}

	// sanity: DurableValue marshals/unmarshals
	b, err := json.Marshal(&DurableValue{Value: &utCustom{}})
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var dv DurableValue
	if err := json.Unmarshal(b, &dv); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if _, ok := dv.Value.(*utCustom); !ok {
		t.Fatalf("unexpected roundtrip type: %T", dv.Value)
	}
}

func TestParamBuiltin_Stub(t *testing.T) {
	rt := NewRuntime(slogt.New(t))

	script := &Script{
		Name: "test.star",
		Contents: `
def tool():
    x = param("module", "key")
    return x
`,
	}

	_, err := rt.LoadScript(script, WithValidationSession())
	if err != nil {
		t.Errorf("Script with param() should parse successfully: %v", err)
	}
}

func TestRuntime_DeprecatedParam(t *testing.T) {
	type capture struct {
		host   string
		reason string
		suffix string
		calls  int
	}

	run := func(t *testing.T, script string) (capture, error) {
		var c capture
		_, err := NewRuntimeWithModules(slogt.New(t), NewModules(
			WithBuiltin(ModuleFunc("deprecated_param_test_module", func() StarDict {
				return StarDict{
					"drain_node": MakeStarFn(
						"Drain a node.",
						[]Param{
							{Name: "cluster_id", Doc: "Deprecated; ignored.", Deprecated: true},
							{Name: "hostname", Doc: "Node hostname."},
							{Name: "reason", Doc: "Drain reason."},
							{Name: "suffix", Doc: "Optional suffix.", Optional: true, Default: ""},
						},
						[]Return{},
						func(t *starlark.Thread, hostname, reason, suffix string) error {
							c.host = hostname
							c.reason = reason
							c.suffix = suffix
							c.calls++
							return nil
						},
					),
				}
			})),
		)).LoadScript(&Script{Name: "test.star", Contents: script})
		return c, err
	}

	tests := []struct {
		name    string
		script  string
		want    capture
		wantErr []string
	}{
		{
			name:   "old call shape with deprecated positional arg",
			script: `drain_node("cluster-a", "node-01", "stuck")`,
			want:   capture{host: "node-01", reason: "stuck", calls: 1},
		},
		{
			name:   "old call shape with named reason",
			script: `drain_node("cluster-a", "node-01", reason="stuck")`,
			want:   capture{host: "node-01", reason: "stuck", calls: 1},
		},
		{
			name:   "old call shape with named hostname and reason",
			script: `drain_node("cluster-a", hostname="node-01", reason="stuck")`,
			want:   capture{host: "node-01", reason: "stuck", calls: 1},
		},
		{
			name:   "new call shape without deprecated arg",
			script: `drain_node("node-02", "broken")`,
			want:   capture{host: "node-02", reason: "broken", calls: 1},
		},
		{
			name:   "new call shape with named reason",
			script: `drain_node("node-02", reason="broken")`,
			want:   capture{host: "node-02", reason: "broken", calls: 1},
		},
		{
			name:   "named required args without deprecated arg",
			script: `drain_node(reason="broken", hostname="node-02")`,
			want:   capture{host: "node-02", reason: "broken", calls: 1},
		},
		{
			name:   "deprecated kwarg silently dropped",
			script: `drain_node("node-03", "draining", cluster_id="cluster-b")`,
			want:   capture{host: "node-03", reason: "draining", calls: 1},
		},
		{
			name:   "original signature with all named args",
			script: `drain_node(reason="stuck", hostname="node-01", cluster_id="cluster-a")`,
			want:   capture{host: "node-01", reason: "stuck", calls: 1},
		},
		{
			name:   "original signature with optional and maestro options",
			script: `drain_node("cluster-a", "node-01", reason="stuck", suffix="custom", maestro={"use_result": True}).unwrap()`,
			want:   capture{host: "node-01", reason: "stuck", suffix: "custom", calls: 1},
		},
		{
			name:   "shortened signature with optional and maestro options",
			script: `drain_node("node-02", reason="broken", suffix="custom", maestro={"use_result": True}).unwrap()`,
			want:   capture{host: "node-02", reason: "broken", suffix: "custom", calls: 1},
		},
		{
			name:   "both signatures reject duplicate",
			script: `drain_node("private-value", hostname="node-01", reason="stuck", cluster_id="cluster-a")`,
			wantErr: []string{
				"arguments match neither signature",
				"with deprecated parameters (cluster_id, hostname, reason)",
				`multiple values for argument "cluster_id"`,
				"without deprecated parameters (hostname, reason)",
				`multiple values for argument "hostname"`,
			},
		},
		{
			name:    "unknown keyword",
			script:  `drain_node("node-01", "stuck", other="private-value")`,
			wantErr: []string{`error in drain_node: unknown kwarg "other"`},
		},
		{
			name:    "too many positional args",
			script:  `drain_node("a", "b", "c", "d")`,
			wantErr: []string{"expected at most 3 positional arguments, got 4", "expected at most 2 positional arguments, got 4"},
		},
		{
			name:    "conversion failure after original binding",
			script:  `drain_node("cluster-a", "node-01", reason=True)`,
			wantErr: []string{"couldn't convert arg 1"},
		},
		{
			name:    "optional conversion failure after shortened binding",
			script:  `drain_node("node-01", "stuck", suffix=True)`,
			wantErr: []string{`couldn't convert reflect value for kwarg "suffix"`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := run(t, test.script)
			if len(test.wantErr) > 0 {
				if got != (capture{}) {
					t.Errorf("callback invoked for invalid call: %+v", got)
				}
				if err == nil {
					t.Fatal("expected error, got none")
				}
				for _, message := range test.wantErr {
					if !strings.Contains(err.Error(), message) {
						t.Errorf("error = %v, want substring %q", err, message)
					}
				}
				if strings.Contains(err.Error(), "private-value") {
					t.Errorf("binding error exposes an argument value: %v", err)
				}
				if strings.Contains(test.name, "conversion failure") && strings.Contains(err.Error(), "arguments match neither signature") {
					t.Errorf("conversion failure triggered signature fallback: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadScript() error = %v; callback = %+v", err, got)
			}
			if got != test.want {
				t.Errorf("callback = %+v, want %+v", got, test.want)
			}
		})
	}

	t.Run("wrong arity rejected with informative message", func(t *testing.T) {
		_, err := run(t, `drain_node("only-one-arg")`)
		if err == nil {
			t.Fatal("expected arity error, got none")
		}
		want := `expected 2 required arguments, got 1: missing required argument "reason"`
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("expected %q in error, got: %v", want, err)
		}
	})

	t.Run("Params view exposes deprecated flag", func(t *testing.T) {
		rt := NewRuntime(slogt.New(t))
		fn := MakeStarFn(
			"Drain a node.",
			[]Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored.", Deprecated: true},
				{Name: "hostname", Doc: "Node hostname."},
				{Name: "reason", Doc: "Drain reason."},
			},
			[]Return{},
			func(t *starlark.Thread, hostname, reason string) error { return nil },
		)
		params, err := fn.Params(rt)
		if err != nil {
			t.Fatalf("Params() error: %v", err)
		}
		if len(params) != 3 {
			t.Fatalf("expected 3 declared params, got %d", len(params))
		}
		if !params[0].Deprecated || params[1].Deprecated || params[2].Deprecated {
			t.Fatalf("expected only params[0] to be Deprecated, got: %+v", params)
		}
		if params[0].ReflectType != nil {
			t.Fatalf("deprecated param should not carry a ReflectType, got %v", params[0].ReflectType)
		}
	})

	t.Run("Deprecated is rejected for other parameters", func(t *testing.T) {
		fn := MakeStarFn(
			"Invalid deprecated parameter.",
			[]Param{{Name: "hostname", Doc: "Node hostname.", Deprecated: true}},
			[]Return{},
			func(t *starlark.Thread) error { return nil },
		)
		_, err := fn.Params(NewRuntime(slogt.New(t)))
		want := "param hostname: Deprecated is only supported for cluster_id"
		if err == nil || err.Error() != want {
			t.Fatalf("Params() error = %v, want %q", err, want)
		}
	})

	t.Run("Deprecated and Optional are mutually exclusive", func(t *testing.T) {
		fn := MakeStarFn(
			"bad.",
			[]Param{{Name: "cluster_id", Doc: "Deprecated; ignored.", Deprecated: true, Optional: true, Default: ""}},
			[]Return{},
			func(t *starlark.Thread) error { return nil },
		)
		_, err := fn.Params(NewRuntime(slogt.New(t)))
		if err == nil {
			t.Fatal("expected error from Deprecated+Optional combination, got none")
		}
		if !strings.Contains(err.Error(), "Deprecated and Optional are mutually exclusive") {
			t.Fatalf("expected mutual-exclusion error, got: %v", err)
		}
	})

	t.Run("More than one Deprecated param is rejected", func(t *testing.T) {
		fn := MakeStarFn(
			"bad.",
			[]Param{
				{Name: "old_a", Doc: "deprecated a", Deprecated: true},
				{Name: "keep", Doc: "kept param"},
				{Name: "old_b", Doc: "deprecated b", Deprecated: true},
			},
			[]Return{},
			func(t *starlark.Thread, keep string) error { return nil },
		)
		_, err := fn.Params(NewRuntime(slogt.New(t)))
		if err == nil {
			t.Fatal("expected error for multiple Deprecated params, got none")
		}
		if !strings.Contains(err.Error(), "at most one Deprecated param") {
			t.Fatalf("expected multiple-Deprecated error, got: %v", err)
		}
	})
}

// a storage no script workflow recorded into reports no running workflow,
// so a caller can tell the REPL or an agent from a script run
func TestThreadLocalStorageRunningWorkflow(t *testing.T) {
	t.Parallel()
	tls := NewThreadLocalStorage("", "")
	if _, ok := tls.RunningWorkflow(); ok {
		t.Fatal("fresh storage reports a running workflow")
	}
	want := RunningWorkflow{ScriptID: uuid.New(), ScriptName: "pipeline.star", Workflow: "pipeline_main"}
	tls.SetRunningWorkflow(want)
	if got, ok := tls.RunningWorkflow(); !ok || got != want {
		t.Errorf("RunningWorkflow() = (%+v, %v), want %+v", got, ok, want)
	}
	// a run started before its script version was known names no version
	tls.SetRunningWorkflow(RunningWorkflow{ScriptName: "pipeline.star", Workflow: "pipeline_main"})
	if _, ok := tls.RunningWorkflow(); ok {
		t.Error("storage without a script id reports a running workflow")
	}
}
