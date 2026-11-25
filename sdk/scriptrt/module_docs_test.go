// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestStarFn_SourceLocation(t *testing.T) {
	fn := MakeStarFn("does a thing", []Param{}, []Return{}, func(t *starlark.Thread) error {
		return nil
	})
	loc := fn.SourceLocation()
	if loc.File == "" {
		t.Fatal("expected non-empty file in source location")
	}
	if loc.Line == 0 {
		t.Fatal("expected non-zero line in source location")
	}
	if !strings.HasSuffix(loc.File, "module_docs_test.go") {
		t.Fatalf("expected file to end with module_docs_test.go, got %s", loc.File)
	}
}

func TestCustomStarType_SourceLocation(t *testing.T) {
	st := MakeStarType("a test type", &File{})
	loc := st.SourceLocation()
	if loc.File == "" {
		t.Fatal("expected non-empty file in source location")
	}
	if loc.Line == 0 {
		t.Fatal("expected non-zero line in source location")
	}
	if !strings.HasSuffix(loc.File, "module_docs_test.go") {
		t.Fatalf("expected file to end with module_docs_test.go, got %s", loc.File)
	}
}

func TestCustomStarTypeWithName_SourceLocation(t *testing.T) {
	st := MakeStarTypeWithName("a test type", &File{}, "custom.File")
	loc := st.SourceLocation()
	if loc.File == "" {
		t.Fatal("expected non-empty file in source location")
	}
	if !strings.HasSuffix(loc.File, "module_docs_test.go") {
		t.Fatalf("expected file to end with module_docs_test.go, got %s", loc.File)
	}
}

func TestGenericStarValue_SourceLocation(t *testing.T) {
	v := MakeStarValue("a constant", "hello")
	loc := v.SourceLocation()
	if loc.File == "" {
		t.Fatal("expected non-empty file in source location")
	}
	if loc.Line == 0 {
		t.Fatal("expected non-zero line in source location")
	}
	if !strings.HasSuffix(loc.File, "module_docs_test.go") {
		t.Fatalf("expected file to end with module_docs_test.go, got %s", loc.File)
	}
}

func TestJSONDocWithLocationGenerator(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	modules := NewModules(WithModule("testmod", ModuleFunc("test module", func() StarDict {
		return StarDict{
			"do_thing": MakeStarFn("Does a thing.", []Param{}, []Return{}, func(t *starlark.Thread) error {
				return nil
			}),
			"MY_CONST": MakeStarValue("A constant.", "value"),
		}
	})))
	rt.LoadModules(modules)

	docs, err := GenerateModuleDocs(rt, JSONDocWithLocationGenerator())
	if err != nil {
		t.Fatalf("failed to generate docs: %v", err)
	}

	var parsed StarDocs
	if err := json.Unmarshal([]byte(docs), &parsed); err != nil {
		t.Fatalf("failed to parse docs JSON: %v", err)
	}

	// Find the testmod module
	var testmod *StarModuleDoc
	for i := range parsed {
		if parsed[i].Name == "testmod" {
			testmod = &parsed[i]
			break
		}
	}
	if testmod == nil {
		t.Fatal("expected to find testmod in docs")
	}

	// Verify functions have locations
	if len(testmod.Functions) == 0 {
		t.Fatal("expected at least one function in testmod")
	}
	for _, fn := range testmod.Functions {
		if fn.Location == nil {
			t.Errorf("expected location for function %s", fn.Name)
		} else if fn.Location.File == "" || fn.Location.Line == 0 {
			t.Errorf("expected non-empty location for function %s, got %+v", fn.Name, fn.Location)
		}
	}

	// Verify constants have locations
	if len(testmod.Constants) == 0 {
		t.Fatal("expected at least one constant in testmod")
	}
	for _, c := range testmod.Constants {
		if c.Location == nil {
			t.Errorf("expected location for constant %s", c.Name)
		} else if c.Location.File == "" || c.Location.Line == 0 {
			t.Errorf("expected non-empty location for constant %s, got %+v", c.Name, c.Location)
		}
	}
}

func TestJSONDocGenerator_NoLocationField(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	modules := NewModules(WithModule("testmod", ModuleFunc("test module", func() StarDict {
		return StarDict{
			"do_thing": MakeStarFn("Does a thing.", []Param{}, []Return{}, func(t *starlark.Thread) error {
				return nil
			}),
		}
	})))
	rt.LoadModules(modules)

	docs, err := GenerateModuleDocs(rt, JSONDocGenerator())
	if err != nil {
		t.Fatalf("failed to generate docs: %v", err)
	}

	// The original generator should not include SourceLocation objects in JSON.
	// Check for the location-as-object pattern (has "file" and "line" keys),
	// not just the string "location" which can appear as a parameter name.
	var parsed StarDocs
	if err := json.Unmarshal([]byte(docs), &parsed); err != nil {
		t.Fatalf("failed to parse docs JSON: %v", err)
	}
	for _, mod := range parsed {
		for _, fn := range mod.Functions {
			if fn.Location != nil {
				t.Errorf("function %s.%s should not have a location in basic JSONDocGenerator", mod.Name, fn.Name)
			}
		}
		for _, c := range mod.Constants {
			if c.Location != nil {
				t.Errorf("constant %s.%s should not have a location in basic JSONDocGenerator", mod.Name, c.Name)
			}
		}
	}
}

func TestJSONDocGenerators_DeprecatedParameterIsOptional(t *testing.T) {
	for name, generator := range map[string]DocGenerator{
		"json":          JSONDocGenerator(),
		"with_location": JSONDocWithLocationGenerator(),
	} {
		t.Run(name, func(t *testing.T) {
			rt := NewRuntime(slogt.New(t))
			modules := NewModules(WithModule("testmod", ModuleFunc("test module", func() StarDict {
				return StarDict{
					"lookup": MakeStarFn("Look up a node.", []Param{
						{Name: "cluster_id", Doc: "Deprecated; ignored.", Deprecated: true},
						{Name: "hostname", Doc: "Node hostname."},
						{Name: "version", Doc: "Node version.", Optional: true, Default: 0},
					}, []Return{}, func(t *starlark.Thread, hostname string, version int) error {
						return nil
					}),
				}
			})))
			rt.LoadModules(modules)

			docs, err := GenerateModuleDocs(rt, generator)
			if err != nil {
				t.Fatalf("failed to generate docs: %v", err)
			}

			var parsed StarDocs
			if err := json.Unmarshal([]byte(docs), &parsed); err != nil {
				t.Fatalf("failed to parse docs JSON: %v", err)
			}
			for _, module := range parsed {
				if module.Name != "testmod" {
					continue
				}
				if len(module.Functions) != 1 || len(module.Functions[0].Params) != 3 {
					t.Fatalf("expected lookup with three parameters, got %+v", module.Functions)
				}
				for _, param := range module.Functions[0].Params {
					wantOptional := param.Name != "hostname"
					if param.Optional == nil || *param.Optional != wantOptional {
						t.Errorf("parameter %s: optional = %v, want %v", param.Name, param.Optional, wantOptional)
					}
				}
				return
			}
			t.Fatal("expected testmod in generated docs")
		})
	}
}

func TestCoreBuiltinModulesInJSONDocs(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.LoadModules(NewModules())

	docs, err := GenerateModuleDocs(rt, JSONDocGenerator())
	if err != nil {
		t.Fatalf("failed to generate docs: %v", err)
	}

	var parsed StarDocs
	if err := json.Unmarshal([]byte(docs), &parsed); err != nil {
		t.Fatalf("failed to parse docs JSON: %v", err)
	}

	findModule := func(name string) *StarModuleDoc {
		for i := range parsed {
			if parsed[i].Name == name {
				return &parsed[i]
			}
		}
		return nil
	}

	fnNames := func(mod *StarModuleDoc) map[string]bool {
		m := make(map[string]bool)
		for _, fn := range mod.Functions {
			m[fn.Name] = true
		}
		return m
	}

	constNames := func(mod *StarModuleDoc) map[string]bool {
		m := make(map[string]bool)
		for _, c := range mod.Constants {
			m[c.Name] = true
		}
		return m
	}

	typeNames := func(mod *StarModuleDoc) map[string]bool {
		m := make(map[string]bool)
		for _, typ := range mod.Types {
			m[typ.Name] = true
		}
		return m
	}

	// Verify time module
	timeMod := findModule("time")
	if timeMod == nil {
		t.Fatal("expected to find time module in docs")
	}
	timeFns := fnNames(timeMod)
	for _, expected := range []string{"now", "parse_time", "parse_duration", "from_timestamp", "is_valid_timezone", "time"} {
		if !timeFns[expected] {
			t.Errorf("expected time module to have function %q", expected)
		}
	}
	timeConsts := constNames(timeMod)
	for _, expected := range []string{"second", "minute", "hour", "nanosecond", "microsecond", "millisecond"} {
		if !timeConsts[expected] {
			t.Errorf("expected time module to have constant %q", expected)
		}
	}

	// Verify json module
	jsonMod := findModule("json")
	if jsonMod == nil {
		t.Fatal("expected to find json module in docs")
	}
	jsonFns := fnNames(jsonMod)
	for _, expected := range []string{"encode", "decode", "indent"} {
		if !jsonFns[expected] {
			t.Errorf("expected json module to have function %q", expected)
		}
	}

	// Verify math module
	mathMod := findModule("math")
	if mathMod == nil {
		t.Fatal("expected to find math module in docs")
	}
	mathFns := fnNames(mathMod)
	for _, expected := range []string{"ceil", "floor", "sin", "cos", "sqrt", "log"} {
		if !mathFns[expected] {
			t.Errorf("expected math module to have function %q", expected)
		}
	}
	mathConsts := constNames(mathMod)
	for _, expected := range []string{"e", "pi"} {
		if !mathConsts[expected] {
			t.Errorf("expected math module to have constant %q", expected)
		}
	}

	// Verify struct is in builtins
	builtinsMod := findModule("")
	if builtinsMod == nil {
		t.Fatal("expected to find builtins module in docs")
	}
	builtinFns := fnNames(builtinsMod)
	for _, expected := range []string{"struct", "result", "ok", "err"} {
		if !builtinFns[expected] {
			t.Errorf("expected builtins to have function %q", expected)
		}
	}
	builtinTypes := typeNames(builtinsMod)
	if !builtinTypes["Result"] {
		t.Error("expected Result type in builtins")
	}
	for _, typ := range builtinsMod.Types {
		if typ.Name != "Result" {
			continue
		}
		attrNames := make(map[string]bool)
		for _, attr := range typ.Attributes {
			attrNames[attr.Name] = true
		}
		for _, expected := range []string{"value", "error"} {
			if !attrNames[expected] {
				t.Errorf("expected Result type to have attribute %q", expected)
			}
		}
		methodNames := make(map[string]bool)
		for _, fn := range typ.Functions {
			methodNames[fn.Name] = true
		}
		for _, expected := range []string{"is_ok", "is_err", "unwrap", "unwrap_or", "expect"} {
			if !methodNames[expected] {
				t.Errorf("expected Result type to have method %q", expected)
			}
		}
		break
	}

	// Verify the old markdown listing is gone from builtins doc
	if strings.Contains(builtinsMod.Doc, "Core builtin functions") {
		t.Error("builtins doc should no longer contain 'Core builtin functions' markdown section")
	}
}

func TestCoreBuiltinModuleFunctionParams(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.LoadModules(NewModules())

	docs, err := GenerateModuleDocs(rt, JSONDocGenerator())
	if err != nil {
		t.Fatalf("failed to generate docs: %v", err)
	}

	var parsed StarDocs
	if err := json.Unmarshal([]byte(docs), &parsed); err != nil {
		t.Fatalf("failed to parse docs JSON: %v", err)
	}

	var timeMod *StarModuleDoc
	for i := range parsed {
		if parsed[i].Name == "time" {
			timeMod = &parsed[i]
			break
		}
	}
	if timeMod == nil {
		t.Fatal("expected time module")
	}

	for _, fn := range timeMod.Functions {
		if fn.Name == "parse_time" {
			if len(fn.Params) == 0 {
				t.Error("expected parse_time to have params")
			}
			if len(fn.Returns) == 0 {
				t.Error("expected parse_time to have returns")
			}
			if fn.Doc == "" {
				t.Error("expected parse_time to have a doc string")
			}
			return
		}
	}
	t.Error("parse_time not found in time module")
}

func TestRelativePath(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "bazel module path",
			input: "/sandbox/execroot/github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh/ssh.go",
			want:  "modules/ssh/ssh.go",
		},
		{
			name:  "bazel external repository path",
			input: "external/nv_maestro+/modules/ssh/ssh.go",
			want:  "modules/ssh/ssh.go",
		},
		{
			name:  "unknown path passthrough",
			input: "/some/random/path.go",
			want:  "/some/random/path.go",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := relativePath(tt.input)
			if got != tt.want {
				t.Errorf("relativePath(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}

	t.Run("filesystem path relative to repo root", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(root, "modules", "ssh", "ssh.go")
		if got := relativePath(file); got != "modules/ssh/ssh.go" {
			t.Errorf("relativePath(%q) = %q, want %q", file, got, "modules/ssh/ssh.go")
		}
	})
}

func TestDocGeneratorMultiInstanceTypeNames(t *testing.T) {
	fileType := MakeStarType("A file.", &File{})

	rt := NewRuntime(slogt.New(t))
	modules := NewModules(
		WithModule("testmod_a", ModuleFunc("test module a", func() StarDict {
			return StarDict{
				"get_file": MakeStarFn("Gets a file.", []Param{}, []Return{
					{Name: "file", Doc: "The file."},
				}, func(t *starlark.Thread) (*File, error) {
					return nil, nil
				}),
			}
		}, fileType)),
		WithModule("testmod_b", ModuleFunc("test module b", func() StarDict {
			return StarDict{
				"get_file": MakeStarFn("Gets a file.", []Param{}, []Return{
					{Name: "file", Doc: "The file."},
				}, func(t *starlark.Thread) (*File, error) {
					return nil, nil
				}),
			}
		}, fileType)),
	)
	rt.LoadModules(modules)

	docs, err := GenerateModuleDocs(rt, JSONDocGenerator())
	if err != nil {
		t.Fatalf("failed to generate docs: %v", err)
	}

	var parsed StarDocs
	if err := json.Unmarshal([]byte(docs), &parsed); err != nil {
		t.Fatalf("failed to parse docs JSON: %v", err)
	}

	for _, modName := range []string{"testmod_a", "testmod_b"} {
		var mod *StarModuleDoc
		for i := range parsed {
			if parsed[i].Name == modName {
				mod = &parsed[i]
				break
			}
		}
		if mod == nil {
			t.Fatalf("expected to find %s in docs", modName)
		}

		if len(mod.Functions) == 0 {
			t.Fatalf("expected functions in %s", modName)
		}

		fn := mod.Functions[0]
		if len(fn.Returns) == 0 {
			t.Fatalf("expected returns in %s.get_file", modName)
		}

		expectedType := modName + ".File"
		if fn.Returns[0].Type != expectedType {
			t.Errorf("%s.get_file return type = %q, want %q", modName, fn.Returns[0].Type, expectedType)
		}
	}
}
