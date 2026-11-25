// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestHandleScreenTestStartDispatchGrouping(t *testing.T) {
	logger := slogt.New(t)
	registrationModule := &Module{config: &ModuleConfig{}}
	runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(registrationModule.Doc(), func() scriptrt.StarDict {
			return registrationModule.ToStarDict()
		}, registrationModule.StarTypes()...)),
	))
	mainStore := mockstore.NewMockStore(mockstore.MockStoreData{})
	script, err := mainStore.AddNewScript(t.Context(), "dispatch.star", "def dispatch():\n    pass\n\nscreentest.validator(register_workflow(dispatch))\n", "test-user")
	if err != nil {
		t.Fatalf("add script: %v", err)
	}
	session, err := runtime.LoadScript(script)
	if err != nil {
		t.Fatalf("load script: %v", err)
	}
	if err := core.PersistEntrypoints(t.Context(), mainStore, session); err != nil {
		t.Fatalf("persist entrypoints: %v", err)
	}
	registry := newMockNodeRegistryProvider().AddNodeWithCategories("node-a", "node-id-a", nil)
	tests := []struct {
		name    string
		phases  []FixedPhaseConfig
		sieve   *SieveConfig
		wantErr string
	}{
		{
			name:    "individual grouping",
			phases:  []FixedPhaseConfig{{PhaseName: "Individual", PhaseType: "individual"}},
			wantErr: "requires exactly one fixed phase with single grouping",
		},
		{
			name: "multiple phases",
			phases: []FixedPhaseConfig{
				{PhaseName: "First", PhaseType: fixedPhaseTypeSingle},
				{PhaseName: "Second", PhaseType: fixedPhaseTypeSingle},
			},
			wantErr: "requires exactly one fixed phase with single grouping",
		},
		{
			name:    "sieve regrouping",
			phases:  []FixedPhaseConfig{{PhaseName: "Single", PhaseType: fixedPhaseTypeSingle}},
			sieve:   &SieveConfig{SieveEnabled: true},
			wantErr: "does not support sieve regrouping",
		},
		{name: "omitted phases default to single grouping"},
		{
			name:   "disabled sieve",
			phases: []FixedPhaseConfig{{PhaseName: "Single", PhaseType: fixedPhaseTypeSingle}},
			sieve:  &SieveConfig{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var starts []ScreenTestOptions
			temporalClient := &mockTemporalClient{
				Client: mocks.NewClient(t),
				ExecuteWorkflowFunc: func(_ context.Context, _ client.StartWorkflowOptions, workflowType any, args ...any) (client.WorkflowRun, error) {
					if workflowType != ScreenTestOrchestrationWorkflowName || len(args) != 1 {
						t.Fatalf("workflow start = (%v, %v), want orchestration with one options argument", workflowType, args)
					}
					starts = append(starts, args[0].(ScreenTestOptions))
					run := mocks.NewWorkflowRun(t)
					run.On("GetID").Return("screen-test-dispatch")
					run.On("GetRunID").Return("run-id")
					return run, nil
				},
			}
			module := &Module{
				logger:                 logger,
				config:                 &ModuleConfig{MaxParallelTests: 3},
				Runtime:                runtime,
				mainStore:              mainStore,
				nodeRegistryProvider:   registry,
				tenantWorkflowExecutor: singleTenantWorkflowExecutor(),
			}
			request := map[string]any{
				"script_name":     script.Name,
				"entrypoint_name": "dispatch",
				"node_selection":  NodeSelectionConfig{ExplicitNodes: []string{"node-a"}},
				"tags":            []string{"dispatch-test"},
				"launch_args":     map[string]any{sharedresultstore.DispatchContractLaunchArg: "test-contract"},
			}
			if tt.phases != nil {
				request["fixed_phase_configs"] = tt.phases
			}
			if tt.sieve != nil {
				request["sieve_config"] = tt.sieve
			}
			body, err := json.Marshal(request)
			if err != nil {
				t.Fatalf("marshal request: %v", err)
			}
			req := httptest.NewRequest(http.MethodPost, "/screen-test/start", bytes.NewReader(body)).WithContext(temporalutil.WithClient(t.Context(), temporalClient))
			rec := httptest.NewRecorder()
			module.handleScreenTestStart(rec, req)
			if tt.wantErr != "" {
				if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), tt.wantErr) {
					t.Errorf("response = (%d, %q), want 400 with %q", rec.Code, rec.Body.String(), tt.wantErr)
				}
				if len(starts) != 0 {
					t.Errorf("workflow starts = %d, want none for invalid dispatch grouping", len(starts))
				}
				return
			}
			if rec.Code != http.StatusOK || len(starts) != 1 {
				t.Fatalf("response = (%d, %q), starts = %d; want 200 and one start", rec.Code, rec.Body.String(), len(starts))
			}
			if phases := starts[0].FixedPhaseConfigs; len(phases) != 1 || phases[0].PhaseType != fixedPhaseTypeSingle {
				t.Errorf("started phases = %+v, want one single grouping phase", phases)
			}
		})
	}
}
