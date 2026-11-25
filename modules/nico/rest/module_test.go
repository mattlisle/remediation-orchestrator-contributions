// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nicorest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestRESTCatalogAndDocumentation(t *testing.T) {
	rt, worker := runtimeWithREST(t, nil)
	count := 0
	for name := range worker.Activities {
		if strings.HasPrefix(name, "nico/rest/") {
			count++
		}
	}
	if got := count; got != 263 {
		t.Fatalf("registered %d activities, want 263", got)
	}
	docs, err := scriptrt.GenerateModuleDocs(rt, scriptrt.MarkdownDocGenerator())
	if err != nil {
		t.Fatal(err)
	}
	text := fmt.Sprint(docs)
	for _, expected := range []string{"nico.rest.get_all_machine", "nico.rest.get_all_site", "nico.rest.Machine", "nico.rest.GetAllMachineRequest", "pageNumber", "pageSize", "orderBy", "page_number", "has_next", "machineCapabilities", "data_hall", "nico.rest.retry_policy", "nico.rest.no_retry", "nico.rest.retry_until_timeout"} {
		if !strings.Contains(text, expected) {
			t.Errorf("documentation missing %s", expected)
		}
	}
	for _, unexpected := range []string{"nico.rest.pagination", "nico.rest.GetAllMachineParams", "nico.grpc."} {
		if strings.Contains(text, unexpected) {
			t.Errorf("unexpected binding %s", unexpected)
		}
	}
}

func TestRESTRejectsInvalidArgumentsBeforeScheduling(t *testing.T) {
	rt, _ := runtimeWithREST(t, nil)
	for _, tc := range []struct{ script, want string }{
		{`nico.rest.get_all_machine(request=nico.rest.GetAllMachineRequest(), pagination={})`, `unknown kwarg "pagination"`},
		{`nico.rest.get_machine(request=nico.rest.GetAllMachineRequest())`, "request must be"},
		{`nico.rest.get_all_machine(request=nico.rest.GetAllMachineRequest(), retry=2)`, "retry must be None or a policy"},
		{`nico.rest.get_all_machine(request=nico.rest.GetAllMachineRequest(), retry=nico.rest.RetryPolicy(maxAttempts=2, initialInterval="1s", backoffCoefficient=2.0))`, "retry must be None or a policy"},
		{`nico.rest.get_machine(request=nico.rest.GetMachineRequest(machineId="{secret:UNCLOSED"))`, "malformed secret"},
	} {
		t.Run(tc.script, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			suite.SetLogger(temporallog.NewStructuredLogger(slogt.New(t)))
			env := suite.NewTestWorkflowEnvironment()
			attempts := 0
			env.SetOnActivityStartedListener(func(_ *activity.Info, _ context.Context, _ converter.EncodedValues) { attempts++ })
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, _, err := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx)).Execute(tc.script)
				return err
			})
			if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v, want %q", err, tc.want)
			}
			if attempts != 0 {
				t.Fatalf("scheduled %d activities", attempts)
			}
		})
	}
}

func TestRESTWorkflowBodySecretsAndNoAutomaticRetries(t *testing.T) {
	var attempts atomic.Int32
	client := testRESTClient{do: func(_ context.Context, method, path string, _ url.Values, body any) (*http.Response, error) {
		attempts.Add(1)
		if method != http.MethodPatch || path != "nico/machine/machine-1" {
			t.Errorf("wrong method or route: %s %s", method, path)
		}
		var fields map[string]any
		if err := json.Unmarshal(body.(json.RawMessage), &fields); err != nil {
			t.Error(err)
		}
		if fields["maintenanceMessage"] != "test-secret-value" {
			t.Error("activity did not resolve request secret")
		}
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader(`{"message":"temporarily unavailable"}`))}, nil
	}}
	rt, worker := runtimeWithREST(t, client)
	logger := slogt.New(t)
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(temporallog.NewStructuredLogger(logger))
	env := suite.NewTestWorkflowEnvironment()
	manager := secrets.NewManager(map[string]string{"TEST_CREDENTIAL": "test-secret-value"}, logger)
	env.SetContextPropagators([]workflow.ContextPropagator{manager.NewContextPropagator()})
	env.RegisterActivityWithOptions(worker.Activities["nico/rest/update_machine"], activity.RegisterOptions{Name: "nico/rest/update_machine"})
	env.SetOnActivityStartedListener(func(_ *activity.Info, _ context.Context, args converter.EncodedValues) {
		var request struct{ Request map[string]any }
		if err := args.Get(&request); err != nil {
			t.Error(err)
		}
		if request.Request["body"].(map[string]any)["maintenanceMessage"] != "{secret:TEST_CREDENTIAL}" {
			t.Error("resolved secret appeared in activity input")
		}
	})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, _, err := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx)).Execute(`nico.rest.update_machine(request=nico.rest.UpdateMachineRequest(machineId="machine-1", body=nico.rest.MachineUpdateRequest(maintenanceMessage="{secret:TEST_CREDENTIAL}")))`)
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("error=%v, want HTTP 503", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("HTTP attempts=%d, want one", attempts.Load())
	}
}

func TestRESTCompletionPages(t *testing.T) {
	runtime, _ := runtimeWithREST(t, nil)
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
		if want.Name == "nico" && payloadSize(docs) > maximumBytes && pages < 2 {
			t.Error("full REST documentation did not exercise multiple completion pages")
		}
	}
}

func TestConstructionDefersClientResolution(t *testing.T) {
	calls := 0
	resolveClient := func(string) (RESTClient, error) {
		calls++
		return nil, fmt.Errorf("connection unavailable")
	}
	routeDataHall := func(_ workflow.Context, dataHall string) (string, error) {
		calls++
		return dataHall, nil
	}
	_, err := NewModule(workertest.NewRecordingWorker(), resolveClient, routeDataHall)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("construction made %d routing or client-resolution calls", calls)
	}
	if _, err := NewModule(workertest.NewRecordingWorker(), nil, routeDataHall); err == nil {
		t.Fatal("nil client resolver accepted")
	}
	if _, err := NewModule(workertest.NewRecordingWorker(), resolveClient, nil); err == nil {
		t.Fatal("nil data-hall router accepted")
	}
}

func runtimeWithREST(t *testing.T, client RESTClient) (*scriptrt.Runtime, *workertest.RecordingWorker) {
	t.Helper()
	w := workertest.NewRecordingWorker()
	module, err := NewModule(w, func(string) (RESTClient, error) { return client, nil }, func(_ workflow.Context, hall string) (string, error) { return hall, nil })
	if err != nil {
		t.Fatal(err)
	}
	types := append([]scriptrt.StarType{scriptrt.MakeStarTypeWithName(module.Doc(), module, "nico.rest"), common.StarlarkRetryPolicyType()}, module.StarTypes()...)
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", scriptrt.ModuleFunc(
		"Module test namespace.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"rest": scriptrt.MakeStarValue(module.Doc(), module)}
		}, types...,
	))))
	return runtime, w
}
