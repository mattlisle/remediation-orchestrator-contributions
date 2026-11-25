// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	maestrometrics "github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func newStarlarkBindingTestModule(t *testing.T) *Module {
	t.Helper()
	return newStarlarkBindingTestModuleWithConfig(t, &ModuleConfig{User: "test", AllowInsecureHostKey: true})
}

func newStarlarkBindingTestModuleWithConfig(t *testing.T, config *ModuleConfig) *Module {
	t.Helper()
	mockWorker := worker.NewMockWorker()
	nodeRegistry, err := noderegistry.NewModule(
		mockWorker,
		nil,
		maestrometrics.NewModule(mockWorker, noop.NewMeterProvider(), "test-datacenter", slogt.New(t)),
		nil,
		nil,
		&noderegistry.ModuleConfig{},
		"",
		nil,
		workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
	)
	if err != nil {
		t.Fatalf("noderegistry.NewModule() error = %v", err)
	}
	module, err := NewModule(
		config,
		mockWorker,
		nodeRegistry,
		featureflags.NewMockFeatureFlags(map[string]bool{
			FeatureFlagSSHUseTeleportDirect: true,
		}),
		"test-datacenter",
	)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	return module
}

func loadStarlarkBindingTestScript(t *testing.T, module *Module, contents string) (*scriptrt.Runtime, *scriptrt.Session) {
	t.Helper()
	modules := scriptrt.NewModules(scriptrt.WithModule("ssh", scriptrt.ModuleFunc(
		module.Doc(),
		func() scriptrt.StarDict {
			return module.ToStarDict()
		},
		module.StarTypes()...,
	)))
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: contents})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	return runtime, session
}

func registerStarlarkBindingNodeLookup(environment *testsuite.TestWorkflowEnvironment) {
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args struct{ DatacenterNodeID string }) (*struct {
			DatacenterNode *noderegistry.DatacenterNode
		}, error,
		) {
			if args.DatacenterNodeID != "node-serial" {
				return nil, fmt.Errorf("node ID = %q, want node-serial", args.DatacenterNodeID)
			}
			return &struct {
				DatacenterNode *noderegistry.DatacenterNode
			}{DatacenterNode: &noderegistry.DatacenterNode{
				DatacenterNodeID: "node-serial",
				Hostname:         "registry.example",
				IP:               netip.MustParseAddr("203.0.113.20"),
				Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
					"teleport": {SystemNodeID: "teleport-uuid"},
				},
			}}, nil
		},
		activity.RegisterOptions{Name: "noderegistry/get_node_by_id"},
	)
}

func registerStarlarkBindingLoopbackNodeLookup(environment *testsuite.TestWorkflowEnvironment) {
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args struct{ DatacenterNodeID string }) (*struct {
			DatacenterNode *noderegistry.DatacenterNode
		}, error,
		) {
			if args.DatacenterNodeID != "node-serial" {
				return nil, fmt.Errorf("node ID = %q, want node-serial", args.DatacenterNodeID)
			}
			return &struct {
				DatacenterNode *noderegistry.DatacenterNode
			}{DatacenterNode: &noderegistry.DatacenterNode{
				DatacenterNodeID: "node-serial",
				IP:               netip.MustParseAddr("127.0.0.1"),
				Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
					"teleport": {SystemNodeID: "teleport-uuid"},
				},
			}}, nil
		},
		activity.RegisterOptions{Name: "noderegistry/get_node_by_id"},
	)
}

func executeStarlarkBindingTestScript(environment *testsuite.TestWorkflowEnvironment, runtime *scriptrt.Runtime, session *scriptrt.Session) {
	environment.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return fmt.Errorf("main has type %T, want *starlark.Function", mainValue)
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, runtime, mainFn, nil)
		return executeErr
	})
}

func TestExecuteStarlarkBindingPreservesProvidedHostForNodeIdentity(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    ssh.execute(
        "198.51.100.10",
        "true",
        node_id = "node-serial",
    )
    return ssh.execute("legacy.example", "true")
`)

	var captured []executeActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerStarlarkBindingNodeLookup(environment)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args executeActivityArgs) (*executeActivityResult, error) {
			captured = append(captured, args)
			return &executeActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/execute"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ssh.execute() error = %v", err)
	}
	if len(captured) != 2 {
		t.Fatalf("ssh.execute() activity calls = %d, want node-aware then legacy", len(captured))
	}
	nodeAware := captured[0]
	if nodeAware.Host != "198.51.100.10" {
		t.Fatalf("ssh.execute() activity host = %q, want provided transport host", nodeAware.Host)
	}
	if nodeAware.TeleportNodeID != "teleport-uuid" {
		t.Fatalf("ssh.execute() cached Teleport node ID = %q, want registry identity", nodeAware.TeleportNodeID)
	}
	if nodeAware.ClientOptionsName != clientOptionsNameTeleportDirect {
		t.Fatalf("ssh.execute() client options = %q, want direct Teleport profile", nodeAware.ClientOptionsName)
	}
	legacy := captured[1]
	if legacy.Host != "legacy.example" || legacy.TeleportNodeID != "" {
		t.Fatalf("legacy ssh.execute() activity = %#v, want unchanged host-only dispatch", legacy)
	}
}

func TestExecuteStarlarkBindingResolvesTransportWhenHostIsNodeIdentity(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    return ssh.execute("node-serial", "true", node_id = "node-serial")
`)

	var captured []executeActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerStarlarkBindingNodeLookup(environment)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args executeActivityArgs) (*executeActivityResult, error) {
			captured = append(captured, args)
			return &executeActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/execute"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ssh.execute() error = %v", err)
	}
	if len(captured) != 1 || captured[0].Host != "203.0.113.20" {
		t.Fatalf("ssh.execute() activity = %#v, want registry transport for node identity", captured)
	}
}

// Break caught: silently treating an explicitly invalid budget or retry limit
// as though the caller had omitted the new controls.
func TestExecuteStarlarkBindingRejectsInvalidActivityPolicy(t *testing.T) {
	tests := []struct {
		name      string
		arguments string
		wantError string
	}{
		{name: "zero timeout", arguments: `activity_timeout = "0s"`, wantError: "activity_timeout must be positive"},
		{name: "negative attempts", arguments: `maximum_attempts = -1`, wantError: "maximum_attempts must not be negative"},
		{name: "attempt overflow", arguments: `maximum_attempts = 2147483648`, wantError: "maximum_attempts must not exceed 2147483647"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			module := newStarlarkBindingTestModule(t)
			runtime, session := loadStarlarkBindingTestScript(t, module, fmt.Sprintf(`
def main():
    return ssh.execute("legacy.example", "true", %s)
`, test.arguments))

			environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			environment.RegisterActivityWithOptions(
				func(context.Context, executeActivityArgs) (*executeActivityResult, error) {
					return &executeActivityResult{}, nil
				},
				activity.RegisterOptions{Name: "ssh/execute"},
			)
			executeStarlarkBindingTestScript(environment, runtime, session)
			if err := environment.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("ssh.execute() error = %v, want substring %q", err, test.wantError)
			}
		})
	}
}

// Break caught: exposing controls that look correct in the binding but either
// do not reach Temporal history or still allow a bounded call to retry.
func TestExecuteStarlarkBindingSchedulesActivityPoliciesInHistory(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    bounded = ssh.execute(
        "bounded.example",
        "true",
        activity_timeout = "31m",
        maximum_attempts = 1,
        maestro = {"use_result": True},
    )
    if not bounded.is_err():
        fail("bounded activity unexpectedly retried to success")
    legacy = ssh.execute("legacy.example", "true", maestro = {"use_result": True})
    if legacy.is_err():
        fail("default activity did not retry to success")
`)

	temporalServer := temporaltest.SetupInProcessTestTemporal(t)
	t.Cleanup(temporalServer.Shutdown)
	temporalWorker := worker.NewTemporalWorker(temporalServer.GetClient(), "ssh-execute-policy-test")
	var boundedAttempts atomic.Int32
	var defaultAttempts atomic.Int32
	temporalWorker.RegisterActivity(
		"ssh/execute",
		func(_ context.Context, args executeActivityArgs) (*executeActivityResult, error) {
			var attempts int32
			switch args.Host {
			case "bounded.example":
				attempts = boundedAttempts.Add(1)
			case "legacy.example":
				attempts = defaultAttempts.Add(1)
			default:
				return nil, fmt.Errorf("unexpected SSH host %q", args.Host)
			}
			if attempts == 1 {
				return nil, fmt.Errorf("retryable SSH failure for %s", args.Host)
			}
			return &executeActivityResult{}, nil
		},
	)
	temporalWorker.RegisterWorkflow("ssh-execute-policy-test", func(ctx workflow.Context) error {
		mainValue, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return fmt.Errorf("main has type %T, want *starlark.Function", mainValue)
		}
		_, err = scriptrt.ExecuteFn(ctx, runtime, mainFn, nil)
		return err
	})
	stop, err := temporalWorker.Start()
	if err != nil {
		t.Fatalf("start Temporal worker: %v", err)
	}
	t.Cleanup(stop)

	run, err := temporalServer.GetClient().ExecuteWorkflow(
		t.Context(),
		client.StartWorkflowOptions{ID: "ssh-execute-policy-test", TaskQueue: temporalWorker.TaskQueue()},
		"ssh-execute-policy-test",
	)
	if err != nil {
		t.Fatalf("execute workflow: %v", err)
	}
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if got := boundedAttempts.Load(); got != 1 {
		t.Fatalf("bounded ssh.execute() activity attempts = %d, want exactly one", got)
	}
	if got := defaultAttempts.Load(); got != 2 {
		t.Fatalf("default ssh.execute() activity attempts = %d, want one retry", got)
	}

	var scheduled []*historypb.ActivityTaskScheduledEventAttributes
	history := temporalServer.GetClient().GetWorkflowHistory(
		t.Context(),
		run.GetID(),
		run.GetRunID(),
		false,
		enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
	)
	for history.HasNext() {
		event, historyErr := history.Next()
		if historyErr != nil {
			t.Fatalf("read workflow history: %v", historyErr)
		}
		attributes := event.GetActivityTaskScheduledEventAttributes()
		if attributes != nil && attributes.GetActivityType().GetName() == "ssh/execute" {
			scheduled = append(scheduled, attributes)
		}
	}
	if len(scheduled) != 2 {
		t.Fatalf("scheduled ssh.execute activities = %d, want bounded and default", len(scheduled))
	}
	bounded := scheduled[0]
	if bounded.GetStartToCloseTimeout().AsDuration() != 31*time.Minute || bounded.GetScheduleToCloseTimeout().AsDuration() != 31*time.Minute {
		t.Fatalf("bounded scheduled timeouts = (%s, %s), want 31m for both", bounded.GetStartToCloseTimeout().AsDuration(), bounded.GetScheduleToCloseTimeout().AsDuration())
	}
	if policy := bounded.GetRetryPolicy(); policy == nil || policy.GetMaximumAttempts() != 1 {
		t.Fatalf("bounded scheduled retry policy = %#v, want MaximumAttempts=1", policy)
	}
	legacy := scheduled[1]
	if legacy.GetStartToCloseTimeout().AsDuration() != 60*time.Hour || legacy.GetScheduleToCloseTimeout().AsDuration() != 72*time.Hour {
		t.Fatalf("default scheduled timeouts = (%s, %s), want (60h, 72h)", legacy.GetStartToCloseTimeout().AsDuration(), legacy.GetScheduleToCloseTimeout().AsDuration())
	}
	policy := legacy.GetRetryPolicy()
	wantPolicy := temporalutil.DefaultRetryPolicy
	if policy == nil ||
		policy.GetInitialInterval().AsDuration() != wantPolicy.InitialInterval ||
		policy.GetBackoffCoefficient() != wantPolicy.BackoffCoefficient ||
		policy.GetMaximumInterval().AsDuration() != wantPolicy.MaximumInterval ||
		policy.GetMaximumAttempts() != wantPolicy.MaximumAttempts {
		t.Fatalf("default scheduled retry policy = %#v, want %#v", policy, wantPolicy)
	}
}

func TestBashStarlarkBindingPreservesProvidedHostForNodeIdentity(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    ssh.bash(
        "198.51.100.10",
        "true",
        timeout = "2h",
        node_id = "node-serial",
    )
    return ssh.bash(
        "legacy.example",
        "true",
        timeout = "2h",
        keep_descendants_alive = False,
    )
`)

	var captured []bashActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerStarlarkBindingNodeLookup(environment)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args bashActivityArgs) (*bashActivityResult, error) {
			captured = append(captured, args)
			return &bashActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/bash"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ssh.bash() error = %v", err)
	}
	if len(captured) != 2 {
		t.Fatalf("ssh.bash() activity calls = %d, want node-aware then legacy", len(captured))
	}
	nodeAware := captured[0]
	if nodeAware.ExecutionHandle == "" || captured[1].ExecutionHandle == "" || nodeAware.ExecutionHandle == captured[1].ExecutionHandle {
		t.Fatalf("ssh.bash() execution handles = (%q, %q), want unique non-empty handles", nodeAware.ExecutionHandle, captured[1].ExecutionHandle)
	}
	if nodeAware.Host != "198.51.100.10" {
		t.Fatalf("ssh.bash() activity host = %q, want provided transport host", nodeAware.Host)
	}
	if nodeAware.TeleportNodeID != "teleport-uuid" {
		t.Fatalf("ssh.bash() cached Teleport node ID = %q, want registry identity", nodeAware.TeleportNodeID)
	}
	if nodeAware.Timeout != 2*time.Hour {
		t.Fatalf("ssh.bash() timeout = %s, want 2h", nodeAware.Timeout)
	}
	legacy := captured[1]
	if legacy.Host != "legacy.example" || legacy.TeleportNodeID != "" || legacy.Timeout != 2*time.Hour {
		t.Fatalf("legacy ssh.bash() activity = %#v, want unchanged positional dispatch", legacy)
	}
}

func TestBashStarlarkBindingResolvesTransportWhenHostIsNodeIdentity(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    return ssh.bash("node-serial", "true", node_id = "node-serial")
`)

	var captured []bashActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerStarlarkBindingNodeLookup(environment)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args bashActivityArgs) (*bashActivityResult, error) {
			captured = append(captured, args)
			return &bashActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/bash"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ssh.bash() error = %v", err)
	}
	if len(captured) != 1 || captured[0].Host != "203.0.113.20" {
		t.Fatalf("ssh.bash() activity = %#v, want registry transport for node identity", captured)
	}
}

func TestBashStarlarkBindingDefaultCancellationVersionPreservesLegacyInput(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    return ssh.bash("legacy.example", "true")
`)

	var captured bashActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	environment.OnGetVersion(starlarkBashCancellationVersion, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args bashActivityArgs) (*bashActivityResult, error) {
			captured = args
			return &bashActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/bash"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ssh.bash() error = %v", err)
	}
	if captured.ExecutionHandle != "" {
		t.Fatalf("legacy ssh.bash() execution handle = %q, want omitted", captured.ExecutionHandle)
	}
}

func TestExecuteStarlarkBindingPreservesLogicalNodeForLoopbackTransport(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    return ssh.execute(
        "node-serial",
        "true",
        env = {"EXISTING": "value"},
        node_id = "node-serial",
    )
`)

	var captured []executeActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerStarlarkBindingLoopbackNodeLookup(environment)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args executeActivityArgs) (*executeActivityResult, error) {
			captured = append(captured, args)
			return &executeActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/execute"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ssh.execute() error = %v", err)
	}
	if len(captured) != 1 {
		t.Fatalf("ssh.execute() activity calls = %d, want 1", len(captured))
	}
	if captured[0].Host != "127.0.0.1" {
		t.Fatalf("ssh.execute() activity host = %q, want loopback transport", captured[0].Host)
	}
	if captured[0].Env["EXISTING"] != "value" || captured[0].Env["MAESTRO_TARGET_NODE"] != "node-serial" {
		t.Fatalf("ssh.execute() activity environment = %#v, want caller value and logical node", captured[0].Env)
	}
}

func TestBashStarlarkBindingPreservesLogicalNodeForLoopbackTransport(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    return ssh.bash(
        "node-serial",
        "true",
        env = {"EXISTING": "value"},
        node_id = "node-serial",
    )
`)

	var captured []bashActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerStarlarkBindingLoopbackNodeLookup(environment)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args bashActivityArgs) (*bashActivityResult, error) {
			captured = append(captured, args)
			return &bashActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/bash"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ssh.bash() error = %v", err)
	}
	if len(captured) != 1 {
		t.Fatalf("ssh.bash() activity calls = %d, want 1", len(captured))
	}
	if captured[0].Host != "127.0.0.1" {
		t.Fatalf("ssh.bash() activity host = %q, want loopback transport", captured[0].Host)
	}
	if captured[0].Env["EXISTING"] != "value" || captured[0].Env["MAESTRO_TARGET_NODE"] != "node-serial" {
		t.Fatalf("ssh.bash() activity environment = %#v, want caller value and logical node", captured[0].Env)
	}
}

func TestBashStarlarkBindingKeepsHostOnExplicitConnectionStrategy(t *testing.T) {
	tests := []struct {
		name        string
		configured  bool
		strategy    string
		wantHost    string
		wantTeleprt bool
	}{
		{name: "native overrides configured teleport", configured: true, strategy: "native", wantHost: "203.0.113.20"},
		{name: "teleport overrides configured native", configured: false, strategy: "teleport", wantHost: "registry.example", wantTeleprt: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			module := newStarlarkBindingTestModuleWithConfig(t, &ModuleConfig{
				User:                 "test",
				AllowInsecureHostKey: true,
				UseTeleport:          boolPointer(test.configured),
			})
			runtime, session := loadStarlarkBindingTestScript(t, module, fmt.Sprintf(`
def main():
    return ssh.bash("node-serial", "true", connection_strategy = %q, node_id = "node-serial")
`, test.strategy))

			var captured []bashActivityArgs
			environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			registerStarlarkBindingNodeLookup(environment)
			environment.RegisterActivityWithOptions(
				func(_ context.Context, args bashActivityArgs) (*bashActivityResult, error) {
					captured = append(captured, args)
					return &bashActivityResult{}, nil
				},
				activity.RegisterOptions{Name: "ssh/bash"},
			)
			executeStarlarkBindingTestScript(environment, runtime, session)
			if err := environment.GetWorkflowError(); err != nil {
				t.Fatalf("ssh.bash() error = %v", err)
			}
			if len(captured) != 1 {
				t.Fatalf("ssh.bash() activity calls = %d, want 1", len(captured))
			}
			if captured[0].Host != test.wantHost || captured[0].UseTeleport != test.wantTeleprt {
				t.Fatalf("ssh.bash() host = %q, use_teleport = %t, want host %q, use_teleport %t", captured[0].Host, captured[0].UseTeleport, test.wantHost, test.wantTeleprt)
			}
		})
	}
}

func TestWriteFileStarlarkBindingAppliesTeleportPolicy(t *testing.T) {
	tests := []struct {
		name       string
		configured *bool
		want       bool
	}{
		{name: "configured teleport", configured: boolPointer(true), want: true},
		{name: "configured native", configured: boolPointer(false), want: false},
		{name: "unset follows disabled feature flag", want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			module := newStarlarkBindingTestModuleWithConfig(t, &ModuleConfig{
				User:                 "test",
				AllowInsecureHostKey: true,
				UseTeleport:          test.configured,
			})
			runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    return ssh.write_file("host.example", "/tmp/out", None)
`)

			var captured []writeFileActivityArgs
			environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			environment.RegisterActivityWithOptions(
				func(_ context.Context, args writeFileActivityArgs) (*writeFileActivityResult, error) {
					captured = append(captured, args)
					return &writeFileActivityResult{}, nil
				},
				activity.RegisterOptions{Name: "ssh/write_file"},
			)
			executeStarlarkBindingTestScript(environment, runtime, session)
			if err := environment.GetWorkflowError(); err != nil {
				t.Fatalf("ssh.write_file() error = %v", err)
			}
			if len(captured) != 1 || captured[0].UseTeleport != test.want {
				t.Fatalf("ssh.write_file() activity = %#v, want use_teleport %t", captured, test.want)
			}
		})
	}
}

func TestStarlarkBindingsNameTargetForDialAddress(t *testing.T) {
	module := newStarlarkBindingTestModule(t)
	module.dialAddress = "127.0.0.1:2222"
	runtime, session := loadStarlarkBindingTestScript(t, module, `
def main():
    ssh.bash("node1", "true")
    ssh.bash("node-serial", "true", node_id = "node-serial")
    ssh.execute("node1", "true")
    ssh.bash("node1", "true", env = {"MAESTRO_TARGET_NODE": "node2"})
`)

	var captured []bashActivityArgs
	var executed []executeActivityArgs
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerStarlarkBindingNodeLookup(environment)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args bashActivityArgs) (*bashActivityResult, error) {
			captured = append(captured, args)
			return &bashActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/bash"},
	)
	environment.RegisterActivityWithOptions(
		func(_ context.Context, args executeActivityArgs) (*executeActivityResult, error) {
			executed = append(executed, args)
			return &executeActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/execute"},
	)
	executeStarlarkBindingTestScript(environment, runtime, session)
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("script error = %v", err)
	}
	if len(captured) != 3 {
		t.Fatalf("ssh.bash() activity calls = %d, want 3", len(captured))
	}
	if got := captured[0].Env["MAESTRO_TARGET_NODE"]; got != "node1" {
		t.Errorf("ssh.bash() without node_id MAESTRO_TARGET_NODE = %q, want the host", got)
	}
	if captured[1].Host != "203.0.113.20" || captured[1].Env["MAESTRO_TARGET_NODE"] != "node-serial" {
		t.Errorf("ssh.bash() with node_id host = %q, environment = %#v, want registry IP and logical node", captured[1].Host, captured[1].Env)
	}
	if len(executed) != 1 || executed[0].Env["MAESTRO_TARGET_NODE"] != "node1" {
		t.Errorf("ssh.execute() activity = %#v, want MAESTRO_TARGET_NODE naming the host", executed)
	}
	if got := captured[2].Env["MAESTRO_TARGET_NODE"]; got != "node2" {
		t.Errorf("ssh.bash() with the script's MAESTRO_TARGET_NODE = %q, want the script's node2", got)
	}
}
