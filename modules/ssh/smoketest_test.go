// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// TestConnectivitySmokeTest_InterpretResult covers every branch of the
// wire-shape decoder. Only the script's verdict may produce passed or failed;
// a result the binary cannot decode is a Remediation Orchestrator fault and
// must report error so it is never blamed on the config.
func TestConnectivitySmokeTest_InterpretResult(t *testing.T) {
	test := &connectivitySmokeTest{}

	t.Run("passed=true maps to SmokeTestPassed", func(t *testing.T) {
		raw, err := json.Marshal(connectivitySmokeReturn{Passed: true})
		if err != nil {
			t.Fatal(err)
		}
		got := test.InterpretResult(json.RawMessage(raw))
		if got.Status != modules.SmokeTestPassed {
			t.Errorf("Status = %q, want passed", got.Status)
		}
	})

	t.Run("passed=false maps to SmokeTestFailed", func(t *testing.T) {
		raw, err := json.Marshal(connectivitySmokeReturn{Passed: false})
		if err != nil {
			t.Fatal(err)
		}
		got := test.InterpretResult(json.RawMessage(raw))
		if got.Status != modules.SmokeTestFailed {
			t.Errorf("Status = %q, want failed", got.Status)
		}
	})

	t.Run("non-raw-message result is reported as an error", func(t *testing.T) {
		got := test.InterpretResult("not a json.RawMessage")
		if got.Status != modules.SmokeTestError {
			t.Errorf("Status = %q, want error", got.Status)
		}
		if !strings.Contains(got.Message, "unexpected workflow result type") {
			t.Errorf("Message = %q, want it to flag the type mismatch", got.Message)
		}
	})

	t.Run("malformed json is reported as an error", func(t *testing.T) {
		got := test.InterpretResult(json.RawMessage(`{bogus`))
		if got.Status != modules.SmokeTestError {
			t.Errorf("Status = %q, want error", got.Status)
		}
		if !strings.Contains(got.Message, "decode connectivity smoke result") {
			t.Errorf("Message = %q, want decode-failure phrasing", got.Message)
		}
	})
}

// TestConnectivitySmokeTest_RegistryShape verifies the registry registration
// and dispatch contract. Checks go through modules.GetSmokeTest rather than
// constructing connectivitySmokeTest{} directly so that a removed RegisterSmokeTest
// call in init() causes an immediate failure here before the runner tries to
// resolve the test by ID at runtime. The BuildArgs checks ensure the
// operator-supplied smoke_test_host is read from the tenant config into the
// hostname kwarg smoke() expects, and that a missing host is reported as an
// input error rather than dispatched.
func TestConnectivitySmokeTest_RegistryShape(t *testing.T) {
	st, ok := modules.GetSmokeTest("ssh.connectivity")
	if !ok {
		t.Fatal(`modules.GetSmokeTest("ssh.connectivity") returned false; init() may have stopped calling RegisterSmokeTest`)
	}

	script, ok := st.(modules.ScriptSmokeTest)
	if !ok {
		t.Fatalf("ssh.connectivity registered as %T, want modules.ScriptSmokeTest", st)
	}

	if st.ID() != "ssh.connectivity" {
		t.Errorf("ID = %q, want ssh.connectivity", st.ID())
	}
	if st.ModuleName() != "ssh" {
		t.Errorf("ModuleName = %q, want ssh", st.ModuleName())
	}
	if script.ScriptName() != "smoketest.star" {
		t.Errorf("ScriptName = %q, want smoketest.star", script.ScriptName())
	}
	if script.FunctionName() != "smoke" {
		t.Errorf("FunctionName = %q, want smoke", script.FunctionName())
	}

	const host = "login-01.example.com"
	args, err := script.BuildArgs(modules.SmokeTestContext{
		TenantConfigTOML: "[modules.ssh]\nuser = \"svc\"\nsmoke_test_host = \"" + host + "\"\n",
	}, nil)
	if err != nil {
		t.Fatalf("BuildArgs: %v", err)
	}
	if got := args["hostname"]; got != host {
		t.Errorf("BuildArgs hostname = %v, want %q", got, host)
	}

	_, err = script.BuildArgs(modules.SmokeTestContext{
		TenantConfigTOML: "[modules.ssh]\nuser = \"svc\"\n",
	}, nil)
	if !errors.Is(err, modules.ErrInputRequired) {
		t.Errorf("BuildArgs without smoke_test_host err = %v, want ErrInputRequired", err)
	}

	found := false
	for _, entry := range modules.ListRegisteredSmokeTestScripts() {
		if entry.ModuleName == "ssh" {
			found = true
			break
		}
	}
	if !found {
		t.Error(`modules.ListRegisteredSmokeTestScripts() has no entry for module "ssh"; init() may have stopped calling RegisterSmokeTestScripts`)
	}
}

// TestSmokeStarRegistersWorkflow loads the embedded smoketest.star through a
// scriptrt runtime and asserts the FunctionName the runner dispatches resolves
// via Session.GetWorkflow — the exact lookup core.ExecuteWorkflow performs. A
// script that defines smoke() but never calls register_workflow(smoke) would
// fail this, catching the failure here rather than at dispatch time after a
// pending row has been written.
//
// The runtime registers the workflows builtin (which supplies register_workflow)
// plus empty stand-ins for the modules the script references (ssh, command).
// scriptrt resolves top-level module names at load time even inside function
// bodies, so ssh and command must be defined names; their attributes are
// resolved only at call time, which this test never reaches.
func TestSmokeStarRegistersWorkflow(t *testing.T) {
	contents, err := smokeTestScripts.ReadFile(connectivitySmokeScriptName)
	if err != nil {
		t.Fatalf("read %s from embed.FS: %v", connectivitySmokeScriptName, err)
	}

	emptyModule := scriptrt.ModuleFunc("test stand-in", func() scriptrt.StarDict {
		return scriptrt.StarDict{}
	})
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("ssh", emptyModule),
		scriptrt.WithModule("command", emptyModule),
	))

	session, err := rt.LoadScript(&scriptrt.Script{Name: connectivitySmokeScriptName, Contents: string(contents)})
	if err != nil {
		t.Fatalf("load %s: %v", connectivitySmokeScriptName, err)
	}

	wf, err := session.GetWorkflow(connectivitySmokeFunctionName)
	if err != nil {
		t.Fatalf("GetWorkflow(%q): %v; smoke() must be registered via register_workflow or core.ExecuteWorkflow cannot resolve it", connectivitySmokeFunctionName, err)
	}

	// Mirror the runner's arg-building (core.ExecuteWorkflow -> NewArgsFromMap)
	// with the kwarg BuildArgs produces. scriptrt derives the workflow's
	// parameter schema from smoke()'s docstring Args block, so a missing or
	// renamed "hostname" declaration fails here instead of at dispatch with
	// "argument hostname not found".
	if _, err := scriptrt.NewArgsFromMap(rt, wf.MainFn, map[string]any{"hostname": "login-01.example.com"}); err != nil {
		t.Errorf("NewArgsFromMap with hostname kwarg: %v; smoke()'s docstring must declare the hostname argument BuildArgs supplies", err)
	}
}
