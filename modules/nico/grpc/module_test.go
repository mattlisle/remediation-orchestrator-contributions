// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nicogrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	gen "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestNewModuleRegistersGeneratedUnaryMethods(t *testing.T) {
	worker := workertest.NewRecordingWorker()
	module, err := NewModule(worker, unusedClient, unusedDataHallRouter)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}

	if _, ok := worker.Activities["nico/grpc/version"]; !ok {
		t.Errorf("nico/grpc/version was not registered")
	}
	if _, ok := worker.Activities["nico/grpc/scout_stream"]; ok {
		t.Errorf("streaming RPC was registered as an activity")
	}

	functions := module.ToStarDict()
	for _, name := range []string{"retry_policy", "no_retry", "retry_until_timeout", "version", "admin_power_control", "admin_bmc_reset", "insert_machine_health_report", "remove_machine_health_report", "trigger_dpu_reprovisioning"} {
		if _, ok := functions[name]; !ok {
			t.Errorf("%s Starlark value was not exposed", name)
		}
	}

	runtime := newModuleRuntime(t, module)
	if _, err := scriptrt.GenerateModuleDocs(runtime, scriptrt.MarkdownDocGenerator()); err != nil {
		t.Fatalf("GenerateModuleDocs() error = %v", err)
	}
	for name, function := range functions.Functions() {
		if name != "" && name[0] >= 'A' && name[0] <= 'Z' {
			// Message constructors use their own protobuf field binder, not RPC options.
			continue
		}
		if name == "retry_policy" {
			continue
		}
		params, paramsErr := function.Params(runtime)
		if paramsErr != nil {
			t.Fatalf("%s Params() error = %v", name, paramsErr)
		}
		if len(params) < 2 {
			t.Fatalf("%s has %d Starlark parameters, expected at least two", name, len(params))
		}
		request := params[0]
		if request.Name != "request" || request.Optional || !strings.HasPrefix(request.Type, "nico.grpc.") {
			t.Errorf("%s request parameter = %+v, expected a required generated message", name, request)
		}
		returns, returnsErr := function.Returns(runtime)
		if returnsErr != nil || len(returns) != 1 || !strings.HasPrefix(returns[0].Type, "nico.grpc.") {
			t.Errorf("%s returns = %+v, %v; expected one generated message", name, returns, returnsErr)
		}
		dataHall := params[len(params)-2]
		if dataHall.Name != "data_hall" || !dataHall.Optional || dataHall.Default != "" {
			t.Errorf("%s data_hall parameter = %+v, expected optional data_hall=\"\"", name, dataHall)
		}
		retry := params[len(params)-1]
		if retry.Name != "retry" || !retry.Optional || retry.Default != starlark.None {
			t.Errorf("%s retry parameter = %+v, expected optional retry=None", name, retry)
		}
	}
}

func TestNewModuleUsesOptions(t *testing.T) {
	worker := workertest.NewRecordingWorker()
	module, err := NewModule(
		worker,
		unusedClient,
		unusedDataHallRouter,
		WithMethodSpecs(testMethodSpecs()),
		WithServiceMetadata(
			"test.Service",
			"test-revision",
			[]string{"test.Service.StreamOne", "test.Service.StreamTwo"},
		),
	)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}

	if actual, expected := len(worker.Activities), 1; actual != expected {
		t.Fatalf("registered activity count = %d, expected %d", actual, expected)
	}
	if _, ok := worker.Activities["nico/grpc/test_method"]; !ok {
		t.Errorf("nico/grpc/test_method was not registered")
	}

	functions := module.ToStarDict()
	if actual, expected := len(functions), 5; actual != expected {
		t.Errorf("Starlark value count = %d, expected %d", actual, expected)
	}
	if _, ok := functions["test_method"]; !ok {
		t.Errorf("test_method Starlark function was not exposed")
	}

	for _, expected := range []string{"test.Service", "test-revision", "2 streaming RPCs"} {
		if !strings.Contains(module.Doc(), expected) {
			t.Errorf("Doc() does not contain %q", expected)
		}
	}
}

func TestNewModuleRejectsInvalidRequestTimeout(t *testing.T) {
	worker := workertest.NewRecordingWorker()
	for _, timeout := range []time.Duration{0, -time.Second, 30 * time.Minute} {
		if _, err := NewModule(worker, unusedClient, unusedDataHallRouter, WithRequestTimeout(timeout)); err == nil {
			t.Errorf("NewModule() with timeout %s succeeded", timeout)
		}
	}
}

func TestNewModuleRejectsMissingDataHallRouter(t *testing.T) {
	if _, err := NewModule(workertest.NewRecordingWorker(), unusedClient, nil); err == nil {
		t.Fatal("NewModule() accepted a nil data-hall router")
	}
}

func TestRPCRejectsInvalidRequestsBeforeSchedulingActivity(t *testing.T) {
	module, err := NewModule(workertest.NewRecordingWorker(), unusedClient, unusedDataHallRouter)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newModuleRuntime(t, module)
	tests := []struct {
		name    string
		call    string
		wantErr string
	}{
		{"missing request", `nico.grpc.version()`, `missing required argument "request"`},
		{"dictionary request", `nico.grpc.version(request={})`, "expected type *nicogrpcgen.VersionRequest"},
		{"wrong message", `nico.grpc.version(request=nico.grpc.EchoRequest())`, "request must be forge.VersionRequest, got forge.EchoRequest"},
		{"invalid retry", `nico.grpc.version(request=nico.grpc.VersionRequest(), retry="retry")`, "retry must be None or a policy"},
		{"malformed secret", `nico.grpc.echo(request=nico.grpc.EchoRequest(message="{secret:UNCLOSED"))`, "malformed secret placeholder"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(slogt.New(t)))
			environment := suite.NewTestWorkflowEnvironment()
			activities := 0
			environment.SetOnActivityStartedListener(func(_ *activity.Info, _ context.Context, _ converter.EncodedValues) {
				activities++
			})
			environment.ExecuteWorkflow(func(ctx workflow.Context) error {
				repl := scriptrt.NewREPLSession(runtime, nil, scriptrt.WithTemporalThreadModifier(ctx))
				_, _, err := repl.Execute(test.call)
				return err
			})
			if err := environment.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Errorf("workflow error = %v; expected %q", err, test.wantErr)
			}
			if activities != 0 {
				t.Errorf("scheduled %d activities for an invalid request", activities)
			}
		})
	}
}

func TestModuleCompletionPages(t *testing.T) {
	module, err := NewModule(workertest.NewRecordingWorker(), unusedClient, unusedDataHallRouter)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newModuleRuntime(t, module)
	docs, err := scriptrt.GenerateModuleDocs(runtime, scriptrt.JSONDocGenerator())
	if err != nil {
		t.Fatalf("GenerateModuleDocs() error = %v", err)
	}
	// Use the same encoding as REPL query results, including JSON string escaping.
	const maximumBytes = 2_000_000
	payloadSize := func(raw string) int {
		t.Helper()
		payloads, payloadErr := converter.GetDefaultDataConverter().ToPayloads(raw)
		if payloadErr != nil {
			t.Fatalf("ToPayloads() error = %v", payloadErr)
		}
		return payloads.Size()
	}
	t.Logf("Unpaginated NICo completion payload: %d bytes", payloadSize(docs))
	var expected scriptrt.StarDocs
	if decodeErr := json.Unmarshal([]byte(docs), &expected); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	repl := scriptrt.NewREPLSession(runtime, nil)
	index, err := repl.GetCompletions()
	if err != nil {
		t.Fatalf("GetCompletions() error = %v", err)
	}
	if size := payloadSize(index); size > maximumBytes {
		t.Errorf("completion index is %d bytes, exceeds budget of %d", size, maximumBytes)
	}
	for _, want := range expected {
		if want.Name == "" {
			continue
		}
		var got scriptrt.StarModuleDoc
		cursor, pages := 0, 0
		for {
			raw, err := repl.GetModuleCompletions(want.Name, cursor)
			if err != nil {
				t.Fatalf("GetModuleCompletions(%q, %d) error = %v", want.Name, cursor, err)
			}
			size := payloadSize(raw)
			t.Logf("%s completion page %d: %d bytes", want.Name, pages+1, size)
			if size > maximumBytes {
				t.Errorf("%s page %d is %d bytes, exceeds budget of %d", want.Name, pages+1, size, maximumBytes)
			}
			var page scriptrt.StarModuleDocPage
			if err := json.Unmarshal([]byte(raw), &page); err != nil {
				t.Fatal(err)
			}
			if pages == 0 {
				got = page.StarModuleDoc
			} else {
				got.Constants = append(got.Constants, page.Constants...)
				got.Functions = append(got.Functions, page.Functions...)
				got.Types = append(got.Types, page.Types...)
			}
			pages++
			if page.NextCursor == nil {
				break
			}
			if *page.NextCursor <= cursor {
				t.Fatalf("%s cursor did not advance: %d -> %d", want.Name, cursor, *page.NextCursor)
			}
			cursor = *page.NextCursor
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s completion pages differ from the full documentation", want.Name)
		}
		if want.Name == "nico" && pages < 2 {
			t.Error("full NICo documentation did not exercise multiple completion pages")
		}
	}
}

func TestActivityResolvesClientWhenCalled(t *testing.T) {
	worker := workertest.NewRecordingWorker()
	var resolved string
	var resolutionCount int
	var resolutionError error
	_, err := NewModule(worker, func(dataHall string) (RPCClient, error) {
		resolutionCount++
		resolved = dataHall
		if resolutionError != nil {
			return nil, resolutionError
		}
		return fakeInvoker{invoke: func(_ context.Context, _ string, _ any, response any, _ ...grpc.CallOption) error {
			response.(*nicopb.BuildInfo).GitSha = "test-revision"
			return nil
		}}, nil
	}, func(_ workflow.Context, dataHall string) (string, error) { return dataHall, nil }, WithMethodSpecs([]gen.MethodSpec{versionMethodSpec()}))
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	activity, ok := worker.Activities["nico/grpc/version"].(func(context.Context, activityRequest) (*activityResponse, error))
	if !ok {
		t.Fatal("nico/grpc/version activity was not registered")
	}
	result, err := activity(context.Background(), activityRequest{DataHall: "test-hall", Request: map[string]any{}})
	if err != nil {
		t.Fatalf("activity() error = %v", err)
	}
	var response nicopb.BuildInfo
	if err := protojson.Unmarshal(result.Response, &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resolutionCount != 1 || resolved != "test-hall" || response.GitSha != "test-revision" {
		t.Errorf("resolution count = %d, data hall = %q, response = %v; want one resolution for test-hall and test-revision", resolutionCount, resolved, result.Response)
	}

	want := errors.New("client unavailable")
	resolutionError = want
	if _, err := activity(context.Background(), activityRequest{DataHall: "test-hall"}); !errors.Is(err, want) {
		t.Errorf("activity() error = %v, want %v", err, want)
	}
}

func TestTypedRequestResolvesSecretsOnlyInsideActivity(t *testing.T) {
	logger := slogt.New(t)
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(logger))
	environment := suite.NewTestWorkflowEnvironment()
	manager := secrets.NewManager(map[string]string{"TEST_CREDENTIAL": "test-secret-value"}, logger)
	environment.SetContextPropagators([]workflow.ContextPropagator{manager.NewContextPropagator()})
	worker := workertest.NewRecordingWorker()
	client := fakeInvoker{invoke: func(_ context.Context, method string, request, response any, _ ...grpc.CallOption) error {
		if method != "/forge.Forge/Echo" || request.(*nicopb.EchoRequest).Message != "test-secret-value" {
			return fmt.Errorf("activity did not resolve the Echo request's secret")
		}
		response.(*nicopb.EchoResponse).Message = "OK"
		return nil
	}}
	module, err := NewModule(worker, func(dataHall string) (RPCClient, error) {
		if dataHall != "test-hall" {
			return nil, fmt.Errorf("unexpected data hall %q", dataHall)
		}
		return client, nil
	}, func(_ workflow.Context, dataHall string) (string, error) { return dataHall, nil }, WithMethodSpecs([]gen.MethodSpec{gen.MethodSpecs()[slices.IndexFunc(gen.MethodSpecs(), func(spec gen.MethodSpec) bool { return spec.Name == "echo" })]}))
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	types := append([]scriptrt.StarType{scriptrt.MakeStarType(module.Doc(), module), common.StarlarkRetryPolicyType()}, module.StarTypes()...)
	runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule("nico", scriptrt.ModuleFunc(
		"Test NICo namespace.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"grpc": scriptrt.MakeStarValue(module.Doc(), module)}
		}, types...,
	))))
	environment.RegisterActivityWithOptions(worker.Activities["nico/grpc/echo"], activity.RegisterOptions{Name: "nico/grpc/echo"})
	activities := 0
	environment.SetOnActivityStartedListener(func(_ *activity.Info, _ context.Context, args converter.EncodedValues) {
		activities++
		var request activityRequest
		if err := args.Get(&request); err != nil {
			t.Errorf("decode scheduled request: %v", err)
			return
		}
		if request.Request["message"] != "{secret:TEST_CREDENTIAL}" {
			t.Errorf("scheduled request contains %v, expected an unresolved secret placeholder", request.Request)
		}
	})
	environment.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		repl := scriptrt.NewREPLSession(runtime, nil, scriptrt.WithTemporalThreadModifier(ctx))
		result, _, err := repl.Execute(`nico.grpc.echo(
    request=nico.grpc.EchoRequest(message="{secret:TEST_CREDENTIAL}"),
    data_hall="test-hall",
).message`)
		if err != nil {
			return "", err
		}
		message, _ := starlark.AsString(result)
		return message, nil
	})
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	var result string
	if err := environment.GetWorkflowResult(&result); err != nil || result != "OK" {
		t.Errorf("workflow result = %q, %v; expected OK", result, err)
	}
	if activities != 1 {
		t.Errorf("activity attempts = %d, expected one", activities)
	}
}

func testMethodSpecs() []gen.MethodSpec {
	return []gen.MethodSpec{{
		Name:          "test_method",
		FullMethod:    "/test.Service/TestMethod",
		InputType:     "google.protobuf.Empty",
		OutputType:    "google.protobuf.Empty",
		Documentation: "Test method.",
		NewRequest:    func() proto.Message { return &emptypb.Empty{} },
		NewResponse:   func() proto.Message { return &emptypb.Empty{} },
	}}
}

func unusedClient(string) (RPCClient, error) {
	return nil, nil
}

func unusedDataHallRouter(workflow.Context, string) (string, error) {
	return "", nil
}

func newModuleRuntime(t *testing.T, module *Module) *scriptrt.Runtime {
	t.Helper()
	types := append([]scriptrt.StarType{scriptrt.MakeStarTypeWithName(module.Doc(), module, "nico.grpc"), common.StarlarkRetryPolicyType()}, module.StarTypes()...)
	return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", scriptrt.ModuleFunc(
		"Module test namespace.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"grpc": scriptrt.MakeStarValue(module.Doc(), module)}
		}, types...,
	))))
}
