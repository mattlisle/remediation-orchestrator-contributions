// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// helpTestModule implements Module for testing help resolution.
type helpTestModule struct {
	doc   string
	dict  StarDict
	types []StarType
}

func (m *helpTestModule) Doc() string           { return m.doc }
func (m *helpTestModule) ToStarDict() StarDict  { return m.dict }
func (m *helpTestModule) StarTypes() []StarType { return m.types }

type helpTestNested struct{}

func (*helpTestNested) Attrs() StarDict {
	return StarDict{
		"find_machine_ids": MakeStarFn(
			"Find matching machine IDs.",
			[]Param{{Name: "request", Doc: "Search criteria."}},
			[]Return{{Name: "result", Doc: "Matching IDs."}},
			func(_ *starlark.Thread, request string) (string, error) { return request, nil },
		),
	}
}

func TestHelpBuiltinResolvesCorrectModule(t *testing.T) {
	// Create two modules that both have an "execute" function with distinct docs.
	// "alpha" sorts before "beta", so the old code would always return alpha's docs.
	alphaModule := &helpTestModule{
		doc: "Alpha module",
		dict: StarDict{
			"execute": MakeStarFn(
				"Alpha execute doc.",
				[]Param{{Name: "cmd", Doc: "command to run"}},
				nil,
				func(thread *starlark.Thread, cmd string) error { return nil },
			),
		},
	}

	betaModule := &helpTestModule{
		doc: "Beta module",
		dict: StarDict{
			"execute": MakeStarFn(
				"Beta execute doc.",
				[]Param{{Name: "cmd", Doc: "command to run"}},
				nil,
				func(thread *starlark.Thread, cmd string) error { return nil },
			),
		},
	}

	rt := NewRuntime(slog.Default())
	rt.LoadModules(NewModules(
		WithModule("alpha", alphaModule),
		WithModule("beta", betaModule),
	))

	repl := NewREPLSession(rt, nil)
	if err := repl.initialize(); err != nil {
		t.Fatalf("failed to initialize REPL session: %v", err)
	}

	tests := []struct {
		name           string
		code           string
		wantContains   string
		wantNotContain string
	}{
		{
			name:           "help(beta.execute) shows beta docs",
			code:           "help(beta.execute)",
			wantContains:   "Beta execute doc.",
			wantNotContain: "Alpha execute doc.",
		},
		{
			name:           "help(alpha.execute) shows alpha docs",
			code:           "help(alpha.execute)",
			wantContains:   "Alpha execute doc.",
			wantNotContain: "Beta execute doc.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, output, err := repl.Execute(tt.code)
			if err != nil {
				t.Fatalf("Execute(%q) failed: %v", tt.code, err)
			}

			if !strings.Contains(output, tt.wantContains) {
				t.Errorf("expected output to contain %q, got:\n%s", tt.wantContains, output)
			}

			if tt.wantNotContain != "" && strings.Contains(output, tt.wantNotContain) {
				t.Errorf("expected output NOT to contain %q, got:\n%s", tt.wantNotContain, output)
			}
		})
	}
}

func TestHelpBuiltinResolvesNestedBindings(t *testing.T) {
	nested := &helpTestNested{}
	module := &helpTestModule{
		doc: "Example module.",
		dict: StarDict{
			"nested": MakeStarValue("Nested bindings.", nested),
		},
		types: []StarType{MakeStarType("Nested bindings.", nested)},
	}
	rt := NewRuntime(slog.Default())
	rt.LoadModules(NewModules(WithModule("example", module)))
	repl := NewREPLSession(rt, nil)
	if err := repl.initialize(); err != nil {
		t.Fatalf("initialize REPL: %v", err)
	}

	for _, test := range []struct {
		code string
		want string
	}{
		{code: "help(example.nested)", want: "example.nested"},
		{code: `help("example.nested")`, want: "find_machine_ids"},
		{code: "help(example.nested.find_machine_ids)", want: "example.nested.find_machine_ids(request)"},
		{code: `help("example.nested.find_machine_ids")`, want: "Find matching machine IDs."},
	} {
		t.Run(test.code, func(t *testing.T) {
			_, output, err := repl.Execute(test.code)
			if err != nil {
				t.Fatalf("Execute(%q): %v", test.code, err)
			}
			if !strings.Contains(output, test.want) {
				t.Errorf("output = %q; want %q", output, test.want)
			}
		})
	}
}
