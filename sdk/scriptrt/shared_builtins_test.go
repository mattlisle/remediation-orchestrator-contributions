// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// probeModule gives built-ins that report the session that a call gets.
type probeModule struct {
	builds  int
	scripts []string
}

func (p *probeModule) Doc() string { return "Session probe." }

func (p *probeModule) ToStarDict() StarDict {
	p.builds++
	return StarDict{
		"whoami": MakeStarFn("Returns the script of the caller's session and logs it.",
			[]Param{},
			[]Return{{Name: "script", Doc: "The script name."}},
			func(t *starlark.Thread) (string, error) {
				s, err := SessionFromThread(t)
				if err != nil {
					return "", err
				}
				s.Logger().Info("whoami", "script", s.Script().Name)
				p.scripts = append(p.scripts, s.Script().Name)
				return s.Script().Name, nil
			},
		),
		"register": MakeStarFn("Registers fn as an HTTP entrypoint of the caller's session.",
			[]Param{{Name: "fn", Doc: "The workflow function."}},
			[]Return{},
			func(t *starlark.Thread, fn *starlark.Function) error {
				s, err := SessionFromThread(t)
				if err != nil {
					return err
				}
				_, err = s.RegisterEntrypoint(&Workflow{MainFn: fn}, "probe", EntrypointTypeHTTP, nil, nil)
				return err
			},
		),
	}
}

const probeDepScript = `
def handler():
    pass

register(handler)

def call_whoami():
    return whoami()

def call_given(fn):
    return fn()
`

const probeMainScript = `
load("dep.star", "call_whoami", "call_given")

DEP = call_whoami()
GIVEN = call_given(whoami)
MAIN = whoami()
`

func probeSource(scripts map[string]string) ScriptSource {
	return func(_ context.Context, name string) (*Script, error) {
		contents, ok := scripts[name]
		if !ok {
			return nil, nil
		}
		return &Script{Name: name, Contents: contents}, nil
	}
}

// logLines returns the JSON log lines with message msg.
func logLines(t *testing.T, buf *bytes.Buffer, msg string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		if rec["msg"] == msg {
			lines = append(lines, rec)
		}
	}
	return lines
}

func globalString(t *testing.T, s *Session, name string) string {
	t.Helper()
	v, err := s.GetGlobal(name)
	if err != nil {
		t.Fatal(err)
	}
	str, ok := v.(starlark.String)
	if !ok {
		t.Fatalf("%s = %v, want a string", name, v)
	}
	return string(str)
}

func TestSharedBuiltInsBuiltOncePerRuntime(t *testing.T) {
	probe := &probeModule{}
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(probe)))
	source := probeSource(map[string]string{
		"a.star": `A = 1`,
		"b.star": `B = 2`,
	})
	for _, name := range []string{"main1.star", "main2.star"} {
		script := &Script{Name: name, Contents: "load(\"a.star\", \"A\")\nload(\"b.star\", \"B\")\nX = A + B\n"}
		if _, err := rt.LoadScript(script, WithScriptSource(source)); err != nil {
			t.Fatal(err)
		}
	}
	if probe.builds != 1 {
		t.Fatalf("ToStarDict ran %d times, want 1", probe.builds)
	}
}

func TestBuiltInActsOnCallerSession(t *testing.T) {
	var buf bytes.Buffer
	rt := NewRuntimeWithModules(slog.New(slog.NewJSONHandler(&buf, nil)), NewModules(WithBuiltin(&probeModule{})))
	source := probeSource(map[string]string{"dep.star": probeDepScript})

	s, err := rt.LoadScript(&Script{Name: "main.star", Contents: probeMainScript}, WithScriptSource(source))
	if err != nil {
		t.Fatal(err)
	}

	// A registration at the top level of a loaded script stays in the loaded session.
	if _, err := s.GetEntrypoint(EntrypointTypeHTTP, "probe"); err == nil {
		t.Fatal("the registration of dep.star reached the importer")
	}
	// A built-in in a function of the loaded script gets the loaded session.
	if got := globalString(t, s, "DEP"); got != "dep.star" {
		t.Fatalf("DEP = %q, want dep.star", got)
	}
	// A built-in value given to a function of the loaded script gets the loaded session.
	if got := globalString(t, s, "GIVEN"); got != "dep.star" {
		t.Fatalf("GIVEN = %q, want dep.star", got)
	}
	if got := globalString(t, s, "MAIN"); got != "main.star" {
		t.Fatalf("MAIN = %q, want main.star", got)
	}

	lines := logLines(t, &buf, "whoami")
	if len(lines) != 3 {
		t.Fatalf("got %d whoami log lines, want 3: %v", len(lines), lines)
	}
	for _, line := range lines {
		want := ""
		if line["script"] == "dep.star" {
			want = "dep.star"
		}
		if got, _ := line["loaded_script"].(string); got != want {
			t.Fatalf("loaded_script = %q, want %q in %v", got, want, line)
		}
	}
}

func TestBuiltInWithoutSession(t *testing.T) {
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(&probeModule{})))
	builtIns, err := rt.sharedBuiltIns()
	if err != nil {
		t.Fatal(err)
	}
	_, err = starlark.Call(&starlark.Thread{}, builtIns["whoami"], nil, nil)
	if !errors.Is(err, errNoSession) {
		t.Fatalf("err = %v, want %v", err, errNoSession)
	}
}

func TestExecuteFnInActivityUsesLoadingSession(t *testing.T) {
	var buf bytes.Buffer
	probe := &probeModule{}
	rt := NewRuntimeWithModules(slog.New(slog.NewJSONHandler(&buf, nil)), NewModules(WithBuiltin(probe)))
	source := probeSource(map[string]string{"dep.star": probeDepScript})
	s, err := rt.LoadScript(&Script{Name: "main.star", Contents: "load(\"dep.star\", \"call_whoami\")\nCALL = call_whoami\n"}, WithScriptSource(source))
	if err != nil {
		t.Fatal(err)
	}
	fn, err := s.GetGlobal("CALL")
	if err != nil {
		t.Fatal(err)
	}
	probe.scripts = nil
	buf.Reset()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context) error {
		_, err := ExecuteFnInActivity(ctx, rt, fn.(*starlark.Function), nil)
		return err
	}, activity.RegisterOptions{Name: "call"})
	if _, err := env.ExecuteActivity("call"); err != nil {
		t.Fatal(err)
	}

	if len(probe.scripts) != 1 || probe.scripts[0] != "dep.star" {
		t.Fatalf("whoami got sessions %v, want [dep.star]", probe.scripts)
	}
	lines := logLines(t, &buf, "whoami")
	if len(lines) != 1 || lines[0]["loaded_script"] != "dep.star" {
		t.Fatalf("whoami log lines = %v, want one with loaded_script dep.star", lines)
	}
}

func TestMapDefaultIsCopiedPerCall(t *testing.T) {
	module := ModuleFunc("Map defaults.", func() StarDict {
		return StarDict{
			"put": MakeStarFn("Writes key into m and returns the size of m.",
				[]Param{
					{Name: "key", Doc: "The key."},
					{Name: "m", Doc: "The map.", Optional: true, Default: map[string]any{}},
				},
				[]Return{{Name: "size", Doc: "The size of m."}},
				func(_ *starlark.Thread, key string, m map[string]any) (int, error) {
					m[key] = true
					return len(m), nil
				},
			),
			"is_nil": MakeStarFn("Reports whether m is nil.",
				[]Param{{Name: "m", Doc: "The map.", Optional: true, Default: map[string]any(nil)}},
				[]Return{{Name: "nil", Doc: "True when m is nil."}},
				func(_ *starlark.Thread, m map[string]any) (bool, error) {
					return m == nil, nil
				},
			),
		}
	})
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(module)))
	s, err := rt.LoadScript(&Script{Name: "main.star", Contents: "A = put(\"a\")\nB = put(\"b\")\nN = is_nil()\n"})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]starlark.Value{"A": starlark.MakeInt(1), "B": starlark.MakeInt(1), "N": starlark.True} {
		got, err := s.GetGlobal(name)
		if err != nil {
			t.Fatal(err)
		}
		if eq, err := starlark.Equal(got, want); err != nil || !eq {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
	}
}

func TestSharedValuesAreFrozen(t *testing.T) {
	module := ModuleFunc("Mutable values.", func() StarDict {
		return StarDict{
			"items": MakeStarValue("A list.", []string{"a"}),
			"add": MakeStarFn("Appends to the default list.",
				[]Param{{Name: "l", Doc: "The list.", Optional: true, Default: starlark.NewList(nil)}},
				[]Return{},
				func(_ *starlark.Thread, l starlark.Value) error {
					return l.(*starlark.List).Append(starlark.String("b"))
				},
			),
		}
	})
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithModule("m", module)))
	for _, script := range []string{`m.items.append("b")`, `m.add()`} {
		_, err := rt.LoadScript(&Script{Name: "main.star", Contents: script})
		if err == nil || !strings.Contains(err.Error(), "frozen") {
			t.Fatalf("%s: err = %v, want a frozen error", script, err)
		}
	}
}

func TestREPLVariableStaysInREPL(t *testing.T) {
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(&probeModule{})))
	repl := NewREPLSession(rt, nil)
	if _, _, err := repl.Execute("leak = 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.LoadScript(&Script{Name: "main.star", Contents: "x = leak"}); err == nil {
		t.Fatal("a REPL variable reached a script session")
	}
	if _, _, err := NewREPLSession(rt, nil).Execute("leak"); err == nil {
		t.Fatal("a REPL variable reached a second REPL")
	}
}

func TestREPLSessionHasNoScript(t *testing.T) {
	var got *Session
	module := ModuleFunc("Session probe.", func() StarDict {
		return StarDict{
			"session": MakeStarFn("Records the caller's session.",
				[]Param{},
				[]Return{},
				func(t *starlark.Thread) error {
					s, err := SessionFromThread(t)
					got = s
					return err
				},
			),
		}
	})
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(module)))
	repl := NewREPLSession(rt, func(context.Context, string) (*Script, error) { return nil, nil })
	if _, _, err := repl.Execute("session()"); err != nil {
		t.Fatal(err)
	}
	first := got
	if first == nil || first.Script() != nil || first.depScriptLoader != nil || first.Runtime() != rt {
		t.Fatalf("REPL session = %+v, want the Runtime with no script and no loader", first)
	}
	if _, _, err := repl.Execute("def f():\n    session()\n\nf()"); err != nil {
		t.Fatal(err)
	}
	if got != first {
		t.Fatal("a second REPL input got a different session")
	}
}

func TestREPLFunctionKeepsSessionOnNewThread(t *testing.T) {
	var got []*Session
	module := ModuleFunc("Session probe.", func() StarDict {
		return StarDict{
			"session": MakeStarFn("Records the caller's session.",
				[]Param{},
				[]Return{},
				func(t *starlark.Thread) error {
					s, err := SessionFromThread(t)
					got = append(got, s)
					return err
				},
			),
		}
	})
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(module)))
	repl := NewREPLSession(rt, nil)
	if _, _, err := repl.Execute("def f():\n    session()\n"); err != nil {
		t.Fatal(err)
	}
	lambda, _, err := repl.Execute("lambda: session()")
	if err != nil {
		t.Fatal(err)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context) error {
		for _, fn := range []starlark.Value{repl.globals["f"], lambda} {
			if _, err := ExecuteFnInActivity(ctx, rt, fn.(*starlark.Function), nil); err != nil {
				return err
			}
		}
		return nil
	}, activity.RegisterOptions{Name: "call"})
	if _, err := env.ExecuteActivity("call"); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != repl.session || got[1] != repl.session {
		t.Fatalf("sessions = %v, want the REPL session twice", got)
	}
}

func TestREPLRegistrationReturnsError(t *testing.T) {
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(&probeModule{})))
	repl := NewREPLSession(rt, nil)
	if _, _, err := repl.Execute("def handler():\n    pass\n\nregister(handler)"); err == nil || !strings.Contains(err.Error(), "no script") {
		t.Fatalf("err = %v, want a no script error", err)
	}
}

func TestSessionDataIsSafeForConcurrentUse(t *testing.T) {
	s := &Session{}
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := strconv.Itoa(i)
			s.SetAny(key, i)
			s.GetAny(key)
		}(i)
	}
	wg.Wait()
	for i := range 100 {
		if got := s.GetAny(strconv.Itoa(i)); got != i {
			t.Fatalf("GetAny(%d) = %v", i, got)
		}
	}
}

func TestLoadModulesResetsSharedBuiltIns(t *testing.T) {
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(WithBuiltin(&probeModule{})))
	if _, err := rt.LoadScript(&Script{Name: "main.star", Contents: `x = 1`}); err != nil {
		t.Fatal(err)
	}
	rt.LoadModules(NewModules(WithModule("late", ModuleFunc("Added late.", func() StarDict {
		return StarDict{"value": MakeStarValue("A value.", 1)}
	}))))
	if _, err := rt.LoadScript(&Script{Name: "main.star", Contents: `x = late.value`}); err != nil {
		t.Fatalf("a module added after the first load is not visible: %v", err)
	}
}
