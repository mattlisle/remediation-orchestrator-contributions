// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// buildRunbooksModuleRuntime constructs a Starlark runtime exposing the provided runbooks Module under the name "runbooks".
func buildRunbooksModuleRuntime(t *testing.T, m *Module) *scriptrt.Runtime {
	t.Helper()
	// Ensure starlark-exposed types are registered for the module
	starTypes := m.StarTypes()
	modules := scriptrt.NewModules(
		scriptrt.WithModule("runbooks", scriptrt.ModuleFunc(
			"runbooks module",
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			starTypes...,
		)),
	)
	return scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
}

// loadMainScript loads a simple script that constructs a minimal cluster_config and calls the provided body inside main().
func loadMainScript(t *testing.T, rt *scriptrt.Runtime, body string) *scriptrt.Session {
	t.Helper()
	script := `
def main():
    cfg = runbooks.cluster_config("test-cluster")
    ` + body + `
`
	ses, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err != nil {
		t.Fatalf("failed to load script: %v", err)
	}
	return ses
}

// Break caught: reintroducing a drained Go collector through the public
// runbooks Starlark module after callers have moved to the shared library.
func TestRunbooksModuleDoesNotExposeLegacyLogCollectionBindings(t *testing.T) {
	t.Parallel()

	bindings := (&Module{}).ToStarDict()
	for _, name := range []string{"prepare_logs", "forge_log_collection"} {
		if _, ok := bindings[name]; ok {
			t.Errorf("runbooks module exposes retired %q binding", name)
		}
	}
}

func TestGPUResetStarlarkDocumentationIncludesExample(t *testing.T) {
	t.Parallel()

	bindings := (&Module{}).ToStarDict()
	gpuResetFn, ok := bindings["gpu_reset"]
	if !ok {
		t.Fatal("runbooks module does not expose gpu_reset")
	}
	if !strings.Contains(gpuResetFn.Doc(), "Example:") {
		t.Errorf("gpu_reset documentation is missing an example: %q", gpuResetFn.Doc())
	}
}

func TestConfigurationConstructorsInMetadataValidationSession(t *testing.T) {
	runtime := buildRunbooksModuleRuntime(t, &Module{})
	_, err := runtime.LoadScript(
		&scriptrt.Script{Name: "test.star", Contents: `
health_image = runbooks.image_config("registry.example.com", "org", "team", "health", "latest")
cluster_config = runbooks.cluster_config("test", health_image = health_image)
`},
		scriptrt.WithMetadataValidationSession(),
	)
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
}

func TestPowerCycleNode_Starlark_PropagatesError_WhenFailOnErrorTrue(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	m := &Module{}
	m.powerCycleNodeImpl = func(ctx workflow.Context, mm *Module, args *PowerCycleNodeArgs) (*PowerCycleNodeResult, error) {
		return nil, fmt.Errorf("simulated power cycle failure")
	}

	rt := buildRunbooksModuleRuntime(t, m)
	ses := loadMainScript(t, rt, `return runbooks.power_cycle_node(cfg, "node-1", fail_on_error=True)`)

	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		mainFn, err := ses.GetGlobal("main")
		if err != nil {
			return "", err
		}
		fn, ok := mainFn.(*starlark.Function)
		if !ok {
			return "", fmt.Errorf("main is not a function")
		}
		_, err = scriptrt.ExecuteFn(ctx, rt, fn, nil)
		if err != nil {
			return "", err
		}
		return "unexpected-success", nil
	})

	if err := env.GetWorkflowError(); err == nil {
		t.Fatalf("expected error when fail_on_error = true, got none")
	}
}

func TestPowerCycleNode_Starlark_NonFatal_WhenFailOnErrorFalse(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	m := &Module{}
	m.powerCycleNodeImpl = func(ctx workflow.Context, mm *Module, args *PowerCycleNodeArgs) (*PowerCycleNodeResult, error) {
		return nil, fmt.Errorf("simulated power cycle failure")
	}

	rt := buildRunbooksModuleRuntime(t, m)
	ses := loadMainScript(t, rt, `return runbooks.power_cycle_node(cfg, "node-1", fail_on_error=False)`)

	env.ExecuteWorkflow(func(ctx workflow.Context) (*OperationResult, error) {
		mainFn, err := ses.GetGlobal("main")
		if err != nil {
			return nil, err
		}
		fn, ok := mainFn.(*starlark.Function)
		if !ok {
			return nil, fmt.Errorf("main is not a function")
		}
		eh, err := scriptrt.ExecuteFn(ctx, rt, fn, nil)
		if err != nil {
			return nil, err
		}
		val, ok := eh.Value().(*OperationResult)
		if !ok {
			return nil, fmt.Errorf("unexpected return type: %T", eh.Value())
		}
		return val, nil
	})

	var res *OperationResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatalf("unexpected error when fail_on_error = false: %v", err)
	}
	if res.Success {
		t.Fatalf("expected success=false, got true")
	}
	if res.Message == "" {
		t.Fatalf("expected non-empty message, got empty")
	}
}

func TestPowerResetNode_Starlark_NonFatal_WhenFailOnErrorFalse(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	m := &Module{}
	m.powerResetNodeImpl = func(ctx workflow.Context, mm *Module, args *PowerResetNodeArgs) (*PowerResetNodeResult, error) {
		return nil, fmt.Errorf("simulated power reset failure")
	}

	rt := buildRunbooksModuleRuntime(t, m)
	ses := loadMainScript(t, rt, `return runbooks.power_reset_node(cfg, "node-1", fail_on_error=False)`)

	env.ExecuteWorkflow(func(ctx workflow.Context) (*OperationResult, error) {
		mainFn, err := ses.GetGlobal("main")
		if err != nil {
			return nil, err
		}
		fn, ok := mainFn.(*starlark.Function)
		if !ok {
			return nil, fmt.Errorf("main is not a function")
		}
		eh, err := scriptrt.ExecuteFn(ctx, rt, fn, nil)
		if err != nil {
			return nil, err
		}
		val, ok := eh.Value().(*OperationResult)
		if !ok {
			return nil, fmt.Errorf("unexpected return type: %T", eh.Value())
		}
		return val, nil
	})

	var res *OperationResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatalf("unexpected error when fail_on_error = false: %v", err)
	}
	if res.Success {
		t.Fatalf("expected success=false, got true")
	}
	if res.Message == "" {
		t.Fatalf("expected non-empty message, got empty")
	}
}

func TestGPUReset_Starlark_NonFatalErrorIncludesMessage(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	m := &Module{}
	var gotAdditionalServices []string
	m.gpuResetImpl = func(ctx workflow.Context, mm *Module, args *GPUResetArgs) (*GPUResetResult, error) {
		gotAdditionalServices = append([]string(nil), args.additionalServices...)
		return nil, &GPUResetError{
			Category: GPUResetFailureUnsafeActiveCompute,
			NodeID:   args.nodeID,
			ExitCode: 3,
			Details:  "simulated GPU reset failure",
		}
	}

	rt := buildRunbooksModuleRuntime(t, m)
	ses := loadMainScript(t, rt, `return runbooks.gpu_reset(cfg, "node-1", fail_on_error=False, additional_services=["provider-collector"])`)

	env.ExecuteWorkflow(func(ctx workflow.Context) (*OperationResult, error) {
		mainFn, err := ses.GetGlobal("main")
		if err != nil {
			return nil, err
		}
		fn, ok := mainFn.(*starlark.Function)
		if !ok {
			return nil, fmt.Errorf("main is not a function")
		}
		eh, err := scriptrt.ExecuteFn(ctx, rt, fn, nil)
		if err != nil {
			return nil, err
		}
		result, ok := eh.Value().(*OperationResult)
		if !ok {
			return nil, fmt.Errorf("unexpected return type: %T", eh.Value())
		}
		return result, nil
	})

	var result *OperationResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("unexpected error when fail_on_error = false: %v", err)
	}
	if result.Success {
		t.Fatal("expected success=false, got true")
	}
	if !strings.Contains(result.Message, "simulated GPU reset failure") {
		t.Fatalf("message = %q, want it to contain simulated GPU reset failure", result.Message)
	}
	if result.Category != string(GPUResetFailureUnsafeActiveCompute) {
		t.Fatalf("category = %q, want %q", result.Category, GPUResetFailureUnsafeActiveCompute)
	}
	if len(gotAdditionalServices) != 1 || gotAdditionalServices[0] != "provider-collector" {
		t.Fatalf("additional services = %v, want [provider-collector]", gotAdditionalServices)
	}
}
