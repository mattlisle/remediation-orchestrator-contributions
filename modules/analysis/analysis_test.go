// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package analysis

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func newTestLLMModule(t *testing.T, handler http.HandlerFunc) *llm.Module {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	w := worker.NewMockWorker()
	mod, err := llm.NewModule(llm.ModuleConfig{
		APIKey:       "test-key",
		BaseURL:      server.URL + "/v1/",
		DefaultModel: "test-model",
	}, "test-llm", w)
	if err != nil {
		t.Fatalf("failed to create llm module: %v", err)
	}
	return mod
}

func chatHandler(response string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"id":    "test",
			"model": "test-model",
			"choices": []map[string]interface{}{
				{"index": 0, "message": map[string]string{"role": "assistant", "content": response}, "finish_reason": "stop"},
			},
			"usage": map[string]int{"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
		})
	}
}

type recordedChatRequest struct {
	Model    string        `json:"model"`
	Messages []llm.Message `json:"messages"`
}

func recordingChatHandler(response string, requests chan<- recordedChatRequest) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request recordedChatRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid chat request", http.StatusBadRequest)
			return
		}
		requests <- request

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]interface{}{
			"id":    "test",
			"model": request.Model,
			"choices": []map[string]interface{}{
				{"index": 0, "message": map[string]string{"role": "assistant", "content": response}, "finish_reason": "stop"},
			},
			"usage": map[string]int{"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
		}); err != nil {
			return
		}
	}
}

func newTestLLMModuleWithConfig(t *testing.T, cfg llm.ModuleConfig, handler http.HandlerFunc) *llm.Module {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	cfg.APIKey = "test-key"
	cfg.BaseURL = server.URL + "/v1/"
	mod, err := llm.NewModule(cfg, "test-llm", worker.NewMockWorker())
	if err != nil {
		t.Fatalf("failed to create llm module: %v", err)
	}
	return mod
}

// executeActivity runs an activity function with a proper Temporal activity
// context, avoiding panics from heartbeat APIs called outside activities.
func executeActivity[A any, R any](t *testing.T, fn func(context.Context, A) (*R, error), args A) (*R, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivity(fn)
	val, err := env.ExecuteActivity(fn, args)
	if err != nil {
		return nil, err
	}
	var result R
	if err := val.Get(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

func TestModule_ExposesSurvivingFunctionSignatures(t *testing.T) {
	got := (&Module{}).ToStarDict()
	type argSignature struct {
		name         string
		typeName     string
		optional     bool
		defaultValue any
	}
	type functionSignature struct {
		params  []argSignature
		returns []argSignature
	}
	want := map[string]functionSignature{
		"analyze_logs": {
			params: []argSignature{
				{name: "recommendations", typeName: "string"},
				{name: "drain_reason", typeName: "string", optional: true, defaultValue: ""},
				{name: "known_issue_owner", typeName: "string", optional: true, defaultValue: ""},
			},
			returns: []argSignature{{name: "analysis", typeName: "string"}},
		},
		"summarize_node_workflow_history": {
			params: []argSignature{
				{name: "node_id", typeName: "string"},
				{name: "limit", typeName: "int", optional: true, defaultValue: 5},
				{name: "lookback_days", typeName: "int", optional: true, defaultValue: 14},
				{name: "include_current", typeName: "bool", optional: true, defaultValue: true},
				{name: "show_evidence", typeName: "bool", optional: true, defaultValue: false},
			},
			returns: []argSignature{{name: "summary", typeName: "dict[string:any]"}},
		},
		"query_workflow_causal_graph": {
			params: []argSignature{
				{name: "node_id", typeName: "string"},
				{name: "view", typeName: "string", optional: true, defaultValue: "index"},
				{name: "limit", typeName: "int", optional: true, defaultValue: 5},
				{name: "lookback_days", typeName: "int", optional: true, defaultValue: 14},
				{name: "include_current", typeName: "bool", optional: true, defaultValue: true},
			},
			returns: []argSignature{{name: "result", typeName: "dict[string:any]"}},
		},
		"query_node_breakfix_chronology": {
			params: []argSignature{
				{name: "node_id", typeName: "string"},
				{name: "limit", typeName: "int", optional: true, defaultValue: 5},
				{name: "lookback_days", typeName: "int", optional: true, defaultValue: 14},
			},
			returns: []argSignature{{name: "result", typeName: "dict[string:any]"}},
		},
	}

	if len(got) != len(want) {
		t.Fatalf("len(ToStarDict()) = %d, want %d", len(got), len(want))
	}
	toSignature := func(args []scriptrt.ArgType) []argSignature {
		result := make([]argSignature, 0, len(args))
		for _, arg := range args {
			result = append(result, argSignature{
				name:         arg.Name,
				typeName:     arg.Type,
				optional:     arg.Optional,
				defaultValue: arg.Default,
			})
		}
		return result
	}
	for name, wantSignature := range want {
		value, ok := got[name]
		if !ok {
			t.Errorf("ToStarDict() does not contain %q", name)
			continue
		}
		fn, ok := value.(scriptrt.StarFn)
		if !ok {
			t.Errorf("ToStarDict()[%q] has type %T, want scriptrt.StarFn", name, value)
			continue
		}
		params, err := fn.Params(nil)
		if err != nil {
			t.Errorf("%s Params() failed: %v", name, err)
			continue
		}
		returns, err := fn.Returns(nil)
		if err != nil {
			t.Errorf("%s Returns() failed: %v", name, err)
			continue
		}
		gotSignature := functionSignature{
			params:  toSignature(params),
			returns: toSignature(returns),
		}
		if !reflect.DeepEqual(gotSignature, wantSignature) {
			t.Errorf("%s signature = %#v, want %#v", name, gotSignature, wantSignature)
		}
	}
}

func TestNewModule_RegistersSurvivingActivities(t *testing.T) {
	w := workertest.NewRecordingWorker()
	if _, err := NewModule(ModuleConfig{}, nil, nil, nil, w); err != nil {
		t.Fatalf("NewModule() failed: %v", err)
	}
	want := []string{
		"analysis/analyze_logs",
		"analysis/summarize_node_workflow_history",
		"analysis/query_workflow_causal_graph",
		"analysis/query_node_breakfix_chronology",
	}

	if len(w.Activities) != len(want) {
		t.Fatalf("registered activities = %d, want %d", len(w.Activities), len(want))
	}
	for _, name := range want {
		if _, ok := w.Activities[name]; !ok {
			t.Errorf("NewModule() did not register %q", name)
		}
	}
}

func TestModule_AnalyzeLogsActivity(t *testing.T) {
	tests := []struct {
		name    string
		args    analyzeLogsArgs
		want    *analyzeLogsResult
		wantErr bool
	}{
		{
			name: "valid analysis request",
			args: analyzeLogsArgs{
				DrainReason:     "GPU XID error 79 detected",
				Recommendations: "Check GPU temperature and power supply",
			},
			want: &analyzeLogsResult{
				Analysis: "Mock analysis response",
			},
			wantErr: false,
		},
		{
			name: "valid analysis request with known issue owner",
			args: analyzeLogsArgs{
				DrainReason:     "GPU XID error 79 detected",
				Recommendations: "Check GPU temperature and power supply",
				KnownIssueOwner: "provider",
			},
			want: &analyzeLogsResult{
				Analysis: "Mock analysis response",
			},
			wantErr: false,
		},
		{
			name: "empty drain reason",
			args: analyzeLogsArgs{
				DrainReason:     "",
				Recommendations: "Some recommendations",
			},
			want: &analyzeLogsResult{
				Analysis: "Mock analysis response",
			},
			wantErr: false,
		},
		{
			name: "empty recommendations",
			args: analyzeLogsArgs{
				DrainReason:     "Some reason",
				Recommendations: "",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			llmModule := newTestLLMModule(t, chatHandler("Mock analysis response"))

			w := worker.NewMockWorker()
			rt := scriptrt.NewRuntime(slog.New(slog.NewTextHandler(os.Stdout, nil)))

			m, err := NewModule(
				ModuleConfig{}.WithDefaults(),
				llmModule,
				rt,
				slog.New(slog.NewTextHandler(os.Stdout, nil)),
				w,
			)
			if err != nil {
				t.Fatalf("NewModule() failed: %v", err)
			}

			result, err := executeActivity(t, m.analyzeLogsActivity, tt.args)
			if (err != nil) != tt.wantErr {
				t.Errorf("analyzeLogsActivity() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr {
				if result == nil {
					t.Error("analyzeLogsActivity() returned nil result when no error was expected")
					return
				}
				if result.Analysis != tt.want.Analysis {
					t.Errorf("analyzeLogsActivity() got = %v, want %v", result.Analysis, tt.want.Analysis)
				}
			}
		})
	}
}

func TestModuleConfig_WithDefaults(t *testing.T) {
	t.Run("unset model remains unset", func(t *testing.T) {
		cfg := (ModuleConfig{}).WithDefaults()

		if cfg.DefaultModel != "" {
			t.Errorf("DefaultModel = %q, want empty", cfg.DefaultModel)
		}
		if cfg.DefaultCapability != "standard" {
			t.Errorf("DefaultCapability = %q, want %q", cfg.DefaultCapability, "standard")
		}
		if cfg.LogsPromptTemplate == "" {
			t.Error("LogsPromptTemplate is empty, want default prompt")
		}
	})

	t.Run("explicit model is preserved", func(t *testing.T) {
		cfg := (ModuleConfig{DefaultModel: "preferred-model"}).WithDefaults()

		if cfg.DefaultModel != "preferred-model" {
			t.Errorf("DefaultModel = %q, want %q", cfg.DefaultModel, "preferred-model")
		}
	})
}

func TestModule_AnalyzeLogsActivity_OwnerPrompt(t *testing.T) {
	tests := []struct {
		name           string
		owner          string
		wantPrompt     []string
		dontWantPrompt []string
	}{
		{
			name:  "arbitrary non-empty owner",
			owner: "  hardware maintenance team  ",
			wantPrompt: []string{
				"This is a confirmed hardware maintenance team issue",
				"List specific, actionable steps for the hardware maintenance team",
			},
		},
		{
			name:  "empty owner",
			owner: "   ",
			wantPrompt: []string{
				"The responsible party is not specified",
				"List specific, actionable steps for the responsible party",
			},
			dontWantPrompt: []string{"operator"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requests := make(chan recordedChatRequest, 1)
			llmModule := newTestLLMModuleWithConfig(t, llm.ModuleConfig{
				DefaultModel: "test-model",
			}, recordingChatHandler("Mock analysis response", requests))
			mod, err := NewModule(ModuleConfig{}, llmModule, nil, nil, worker.NewMockWorker())
			if err != nil {
				t.Fatalf("NewModule() failed: %v", err)
			}

			_, err = executeActivity(t, mod.analyzeLogsActivity, analyzeLogsArgs{
				DrainReason:     "Sample drain reason",
				Recommendations: "Sample recommendation",
				KnownIssueOwner: tt.owner,
			})
			if err != nil {
				t.Fatalf("analyzeLogsActivity() failed: %v", err)
			}

			request := <-requests
			if len(request.Messages) != 1 {
				t.Fatalf("messages = %d, want 1", len(request.Messages))
			}
			prompt := request.Messages[0].Content
			for _, want := range tt.wantPrompt {
				if !strings.Contains(prompt, want) {
					t.Errorf("prompt does not contain %q: %q", want, prompt)
				}
			}
			for _, unwanted := range tt.dontWantPrompt {
				if strings.Contains(strings.ToLower(prompt), strings.ToLower(unwanted)) {
					t.Errorf("prompt contains %q: %q", unwanted, prompt)
				}
			}
		})
	}
}

func TestModule_AnalyzeLogsActivity_ModelResolution(t *testing.T) {
	tests := []struct {
		name          string
		analysisModel string
		wantModel     string
	}{
		{
			name:      "unset model uses capability ladder",
			wantModel: "ladder-primary",
		},
		{
			name:          "explicit model takes precedence",
			analysisModel: "preferred-model",
			wantModel:     "preferred-model",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requests := make(chan recordedChatRequest, 1)
			llmModule := newTestLLMModuleWithConfig(t, llm.ModuleConfig{
				DefaultCapability: "standard",
				Capabilities: map[string][]string{
					"standard": {"ladder-primary", "ladder-secondary"},
				},
			}, recordingChatHandler("Mock analysis response", requests))
			mod, err := NewModule(ModuleConfig{DefaultModel: tt.analysisModel}, llmModule, nil, nil, worker.NewMockWorker())
			if err != nil {
				t.Fatalf("NewModule() failed: %v", err)
			}

			_, err = executeActivity(t, mod.analyzeLogsActivity, analyzeLogsArgs{
				DrainReason:     "Sample drain reason",
				Recommendations: "Sample recommendation",
			})
			if err != nil {
				t.Fatalf("analyzeLogsActivity() failed: %v", err)
			}

			request := <-requests
			if request.Model != tt.wantModel {
				t.Errorf("request model = %q, want %q", request.Model, tt.wantModel)
			}
		})
	}
}
