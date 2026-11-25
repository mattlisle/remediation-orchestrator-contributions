// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestMetadataValidationSessionAllowsMarkedBindings(t *testing.T) {
	unsafeCalls := 0
	safeCalls := 0
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("guard", ModuleFunc("test module", func() StarDict {
			return StarDict{
				"unsafe": MakeStarFn("unsafe", nil, nil, func(*starlark.Thread) error {
					unsafeCalls++
					return nil
				}),
				"safe": MakeStarFn("safe", nil, nil, func(*starlark.Thread) error {
					safeCalls++
					return nil
				}, AllowDuringValidation()),
			}
		})),
	))

	_, err := rt.LoadScript(
		&Script{Name: "unsafe.star", Contents: "guard.unsafe()"},
		WithMetadataValidationSession(),
	)
	if err == nil || !strings.Contains(err.Error(), "guard.unsafe is not allowed while collecting script metadata") {
		t.Fatalf("LoadScript() error = %v", err)
	}
	if unsafeCalls != 0 {
		t.Fatalf("unsafe calls = %d, want 0", unsafeCalls)
	}

	_, err = rt.LoadScript(
		&Script{Name: "safe.star", Contents: "guard.safe()"},
		WithMetadataValidationSession(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if safeCalls != 1 {
		t.Fatalf("safe calls = %d, want 1", safeCalls)
	}

	_, err = rt.LoadScript(&Script{Name: "normal.star", Contents: "guard.unsafe()"})
	if err != nil {
		t.Fatal(err)
	}
	if unsafeCalls != 1 {
		t.Fatalf("normal unsafe calls = %d, want 1", unsafeCalls)
	}
}

func TestMetadataValidationSessionAppliesToDependencies(t *testing.T) {
	calls := 0
	rt := NewRuntimeWithModules(slogt.New(t), NewModules(
		WithModule("guard", ModuleFunc("test module", func() StarDict {
			return StarDict{
				"unsafe": MakeStarFn("unsafe", nil, nil, func(*starlark.Thread) error {
					calls++
					return nil
				}),
			}
		})),
	))
	dependency := &Script{Name: "dependency.star", Contents: "guard.unsafe()\nvalue = 1"}

	_, err := rt.LoadScript(
		&Script{Name: "main.star", Contents: `load("dependency.star", "value")`},
		WithMetadataValidationSession(),
		WithDependencyScripts(map[string]*Script{dependency.Name: dependency}),
	)
	if err == nil || !strings.Contains(err.Error(), "guard.unsafe is not allowed while collecting script metadata") {
		t.Fatalf("LoadScript() error = %v", err)
	}
	if calls != 0 {
		t.Fatalf("dependency calls = %d, want 0", calls)
	}
}

func TestValidationSessionsSuppressPrint(t *testing.T) {
	for _, sessionOption := range []SessionOption{WithValidationSession(), WithMetadataValidationSession()} {
		var logs bytes.Buffer
		rt := NewRuntime(slog.New(slog.NewTextHandler(&logs, nil)))
		_, err := rt.LoadScript(
			&Script{Name: "validation.star", Contents: `print("validation output")`},
			sessionOption,
		)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs.String(), "validation output") {
			t.Fatalf("validation print reached logs: %s", logs.String())
		}
	}

	var logs bytes.Buffer
	rt := NewRuntime(slog.New(slog.NewTextHandler(&logs, nil)))
	_, err := rt.LoadScript(&Script{Name: "normal.star", Contents: `print("normal output")`})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "normal output") {
		t.Fatalf("normal print missing from logs: %s", logs.String())
	}
}
