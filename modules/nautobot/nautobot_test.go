// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// mockErrorActivities implements nautobotActivities methods and always returns an error for testing failure cases.
type mockErrorActivities struct{}

func (m *mockErrorActivities) dcimGet(ctx context.Context, args dcimGetArgs) (*dcimGetResult, error) {
	return nil, errors.New("mock dcimGet error")
}

func (m *mockErrorActivities) dcimSearch(ctx context.Context, args dcimSearchArgs) (*dcimSearchResult, error) {
	return nil, errors.New("mock dcimSearch error")
}

func (m *mockErrorActivities) getNvlinkDomain(ctx context.Context, args GetNvlinkDomainArgs) (*GetNvlinkDomainResult, error) {
	return nil, errors.New("mock getNvlinkDomain error")
}

func (m *mockErrorActivities) processCallbacks(ctx context.Context, args processCallbacksArgs) (*processCallbacksResult, error) {
	return nil, errors.New("mock processCallbacks error")
}

func TestNautobot_NewModule(t *testing.T) {
	type testCase struct {
		desc    string
		cfg     *ModuleConfig
		wantErr string
	}

	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()

	cases := []testCase{
		{
			desc: "valid config",
			cfg: &ModuleConfig{
				URL:          server.URL,
				Token:        "testtoken0123456789012345678901234567890",
				HTTPTimeout:  "10s",
				PollInterval: "1m",
			},
		},
		{
			desc:    "nil config",
			cfg:     nil,
			wantErr: "config is required",
		},
		{
			desc: "invalid URL",
			cfg: &ModuleConfig{
				URL:          ":badurl",
				Token:        "testtoken0123456789012345678901234567890",
				HTTPTimeout:  "10s",
				PollInterval: "1m",
			},
			wantErr: "failed to parse nautobot URL",
		},
		{
			desc: "invalid http_timeout",
			cfg: &ModuleConfig{
				URL:          server.URL,
				Token:        "testtoken0123456789012345678901234567890",
				HTTPTimeout:  "notaduration",
				PollInterval: "1m",
			},
			wantErr: "invalid http_timeout",
		},
		{
			desc: "invalid poll_interval",
			cfg: &ModuleConfig{
				URL:          server.URL,
				Token:        "testtoken0123456789012345678901234567890",
				HTTPTimeout:  "10s",
				PollInterval: "notaduration",
			},
			wantErr: "invalid poll_interval",
		},
	}

	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			cfg := tc.cfg
			mockW := worker.NewMockWorker()
			mockS := mockstore.NewMockStore(mockstore.MockStoreData{})
			m, err := NewModule(cfg, mockW, mockS, nil,
				func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error) { return nil, nil },
				func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
					return nil, nil
				},
			)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("expected error containing '%s', got: %v", tc.wantErr, err)
				}
				return
			}
			if err != nil || m == nil {
				t.Errorf("expected valid module, got err: %v", err)
			}
		})
	}
}

func TestNautobot_BasicExports(t *testing.T) {
	m := &Module{}
	if m.Doc() == "" {
		t.Error("Doc should return non-empty string")
	}
	if types := m.StarTypes(); len(types) == 0 {
		t.Error("StarTypes should return types")
	}
	if dict := m.ToStarDict(); len(dict) == 0 {
		t.Error("ToStarDict should return functions")
	}
}

// runWorkflowTableTests runs a table of workflow tests with the standard Temporal test logic.
func runWorkflowTableTests(t *testing.T, tests []struct {
	name     string
	call     func(ctx workflow.Context) error
	register func(env *testsuite.TestWorkflowEnvironment)
},
) {
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts := &testsuite.WorkflowTestSuite{}
			env := ts.NewTestWorkflowEnvironment()
			if tt.register != nil {
				tt := tt // capture
				tt.register(env)
			}
			env.RegisterWorkflow(tt.call)
			env.ExecuteWorkflow(tt.call)
			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
		})
	}
}

func TestNautobot_Workflows_Passing(t *testing.T) {
	maestro := core.New(mockstore.NewMockStore(mockstore.MockStoreData{}), nil, worker.NewMockWorker(), temporaltest.SetupInProcessTestTemporal(t).GetClient(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	cfg := &ModuleConfig{
		URL:          "http://localhost",
		Token:        "testtoken0123456789012345678901234567890",
		HTTPTimeout:  "10s",
		PollInterval: "1m",
	}
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	cfg.URL = server.URL

	mod, err := NewModule(cfg, maestro.Worker, maestro.Store, nil, maestro.ExecuteWorkflow,
		maestro.ExecuteFn,
	)
	if err != nil {
		t.Fatalf("failed to create module: %v", err)
	}

	tests := []struct {
		name     string
		call     func(ctx workflow.Context) error
		register func(env *testsuite.TestWorkflowEnvironment)
	}{
		{
			name: "DcimGet",
			call: func(ctx workflow.Context) error {
				result, err := mod.DcimGet(ctx, "device-1")
				if err != nil {
					return err
				}
				if result.Name != "test-device-1" {
					return fmt.Errorf("expected device name 'test-device-1', got: %s", result.Name)
				}
				if result.a == nil {
					return fmt.Errorf("expected activities to be set")
				}
				return nil
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mod.activities.dcimGet, activity.RegisterOptions{Name: "nautobot/dcim_get"})
			},
		},
		{
			name: "DcimSearch",
			call: func(ctx workflow.Context) error {
				result, err := mod.DcimSearch(ctx, "test-search")
				if err != nil {
					return err
				}
				if len(result) != 1 {
					return fmt.Errorf("expected 1 device, got: %d", len(result))
				}
				if result[0].Name != "test-device-1" {
					return fmt.Errorf("expected device name 'test-device-1', got: %s", result[0].Name)
				}
				if result[0].a == nil {
					return fmt.Errorf("expected activities to be set")
				}
				return nil
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mod.activities.dcimSearch, activity.RegisterOptions{Name: "nautobot/dcim_search"})
			},
		},
		{
			name: "GetNvlinkDomain",
			call: func(ctx workflow.Context) error {
				domain, err := mod.GetNvlinkDomain(ctx, "domain-1")
				if err != nil {
					return err
				}
				if domain.a == nil {
					return fmt.Errorf("expected activities to be set")
				}
				if domain.Members[0].a == nil {
					return fmt.Errorf("expected activities to be set")
				}
				return nil
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mod.activities.getNvlinkDomain, activity.RegisterOptions{Name: "nautobot/get_nvlink_domain"})
			},
		},

		{
			name: "ProcessCallbacksWorkflow",
			call: func(ctx workflow.Context) error {
				return mod.processCallbacksWorkflow(ctx)
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mod.activities.processCallbacks, activity.RegisterOptions{Name: "nautobot/process_callbacks"})
			},
		},
	}

	runWorkflowTableTests(t, tests)
}

// The scope binding combines location and device configuration independently
// and records the result through SideEffect for deterministic replay.
func TestNautobot_GetDeviceScope(t *testing.T) {
	var legacy recordedDeviceScope
	if err := json.Unmarshal([]byte(`{"configured":true,"scope":{"vlans":["legacy-vlan"],"compute_models":["legacy-model"]}}`), &legacy); err != nil {
		t.Fatalf("decode legacy recorded scope: %v", err)
	}
	if !legacy.Configured || legacy.Scope == nil || !slices.Equal(legacy.Scope.Vlans, []string{"legacy-vlan"}) {
		t.Fatalf("legacy recorded scope decoded as %#v", legacy)
	}
	legacyLocations, err := legacy.Scope.Attrs()["locations"].ToStarValue(nil, "locations")
	if err != nil {
		t.Fatalf("convert legacy locations scope to Starlark: %v", err)
	}
	if locations, ok := legacyLocations.(*starlark.List); !ok || locations.Len() != 0 {
		t.Fatalf("legacy Starlark locations = %v, want an empty list", legacyLocations)
	}

	mockW := worker.NewMockWorker()
	mockS := mockstore.NewMockStore(mockstore.MockStoreData{})
	newModule := func(locations, vlans, computeModels []string) *Module {
		mock := NewNautobotMockServer(t)
		server := mock.Start()
		t.Cleanup(mock.Close)
		m, err := NewModule(
			&ModuleConfig{URL: server.URL, Token: testToken, Locations: locations, Vlans: vlans, ComputeModels: computeModels},
			mockW, mockS, nil,
			func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error) { return nil, nil },
			func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
				return nil, nil
			},
		)
		if err != nil {
			t.Fatalf("NewModule() error = %v", err)
		}
		return m
	}
	tests := []struct {
		name          string
		module        *Module
		locations     []string
		vlans         []string
		computeModels []string
		wantErr       bool
	}{
		{name: "VLAN only", module: newModule(nil, []string{"vlan-b", "vlan-a"}, nil), locations: []string{}, vlans: []string{"vlan-b", "vlan-a"}},
		{name: "one location only", module: newModule([]string{"  example-location  "}, nil, []string{"model-z", "model-a", "model-z"}), locations: []string{"example-location"}, vlans: []string{}, computeModels: []string{"model-a", "model-z"}},
		{name: "multiple locations only", module: newModule([]string{"location-b", "location-a"}, nil, nil), locations: []string{"location-b", "location-a"}, vlans: []string{}},
		{name: "padded VLANs are trimmed", module: newModule(nil, []string{" vlan-b ", "vlan-a"}, nil), locations: []string{}, vlans: []string{"vlan-b", "vlan-a"}},
		{name: "locations and VLANs", module: newModule([]string{"location-b", "location-a"}, []string{"vlan-a"}, nil), locations: []string{"location-b", "location-a"}, vlans: []string{"vlan-a"}},
		{name: "neither", module: newModule(nil, nil, nil), wantErr: true},
	}
	for _, tc := range tests {
		if _, ok := tc.module.ToStarDict()[getDeviceScopeStarFn]; !ok {
			t.Fatalf("ToStarDict()[%q] missing; the binding must exist on every deployment", getDeviceScopeStarFn)
		}
	}

	workflowTests := make([]struct {
		name     string
		call     func(ctx workflow.Context) error
		register func(env *testsuite.TestWorkflowEnvironment)
	}, 0, len(tests))
	for _, tc := range tests {
		tc := tc
		workflowTests = append(workflowTests, struct {
			name     string
			call     func(ctx workflow.Context) error
			register func(env *testsuite.TestWorkflowEnvironment)
		}{
			name: tc.name,
			call: func(ctx workflow.Context) error {
				scope, err := tc.module.GetDeviceScope(ctx)
				if tc.wantErr {
					if err == nil || !strings.Contains(err.Error(), "[modules.nautobot].locations") || !strings.Contains(err.Error(), "[modules.nautobot].vlans") {
						return fmt.Errorf("GetDeviceScope() error = %v, want it to name locations and VLAN config", err)
					}
					return nil
				}
				if err != nil {
					return err
				}
				if !slices.Equal(scope.Locations, tc.locations) {
					return fmt.Errorf("Locations = %#v, want %#v", scope.Locations, tc.locations)
				}
				if !slices.Equal(scope.Vlans, tc.vlans) {
					return fmt.Errorf("Vlans = %#v, want %#v", scope.Vlans, tc.vlans)
				}
				locationsValue, err := scope.Attrs()["locations"].ToStarValue(nil, "locations")
				if err != nil {
					return fmt.Errorf("convert locations scope to Starlark: %w", err)
				}
				locationsList, ok := locationsValue.(*starlark.List)
				if !ok || locationsList.Len() != len(tc.locations) {
					return fmt.Errorf("Starlark locations = %v, want list of %d entries", locationsValue, len(tc.locations))
				}
				for i, location := range tc.locations {
					if locationsList.Index(i) != starlark.String(location) {
						return fmt.Errorf("Starlark locations[%d] = %s, want %q", i, locationsList.Index(i), location)
					}
				}
				vlansValue, err := scope.Attrs()["vlans"].ToStarValue(nil, "vlans")
				if err != nil {
					return fmt.Errorf("convert VLAN scope to Starlark: %w", err)
				}
				vlansList, ok := vlansValue.(*starlark.List)
				if !ok || vlansList.Len() != len(tc.vlans) {
					return fmt.Errorf("Starlark vlans = %v, want list of %d entries", vlansValue, len(tc.vlans))
				}
				for i, vlan := range tc.vlans {
					if vlansList.Index(i) != starlark.String(vlan) {
						return fmt.Errorf("Starlark vlans[%d] = %s, want %q", i, vlansList.Index(i), vlan)
					}
				}
				wantModels := tc.computeModels
				if wantModels == nil {
					wantModels = slices.Sorted(slices.Values(defaultComputeModels))
				}
				if !slices.Equal(scope.ComputeModels, wantModels) {
					return fmt.Errorf("ComputeModels = %v, want %v", scope.ComputeModels, wantModels)
				}
				return nil
			},
		})
	}
	runWorkflowTableTests(t, workflowTests)
}

func TestNautobot_Workflows_Failing(t *testing.T) {
	mockW := worker.NewMockWorker()
	cfg := &ModuleConfig{
		URL:          "http://localhost",
		Token:        "testtoken0123456789012345678901234567890",
		HTTPTimeout:  "10s",
		PollInterval: "1m",
	}
	mock := &mockErrorActivities{}
	mod, err := NewModule(cfg, mockW, nil, nil,
		func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error) { return nil, nil },
		func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("failed to create module: %v", err)
	}

	tests := []struct {
		name     string
		call     func(ctx workflow.Context) error
		register func(env *testsuite.TestWorkflowEnvironment)
	}{
		{
			name: "DcimGet",
			call: func(ctx workflow.Context) error {
				_, err := mod.DcimGet(ctx, "device-1")
				if err == nil || !strings.Contains(err.Error(), "mock dcimGet error") {
					return fmt.Errorf("expected error containing 'mock dcimGet error', got: %v", err)
				}
				return nil
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mock.dcimGet, activity.RegisterOptions{Name: "nautobot/dcim_get"})
			},
		},
		{
			name: "DcimSearch",
			call: func(ctx workflow.Context) error {
				_, err := mod.DcimSearch(ctx, "test-search")
				if err == nil || !strings.Contains(err.Error(), "mock dcimSearch error") {
					return fmt.Errorf("expected error containing 'mock dcimSearch error', got: %v", err)
				}
				return nil
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mock.dcimSearch, activity.RegisterOptions{Name: "nautobot/dcim_search"})
			},
		},
		{
			name: "GetNvlinkDomain",
			call: func(ctx workflow.Context) error {
				_, err := mod.GetNvlinkDomain(ctx, "domain-1")
				if err == nil || !strings.Contains(err.Error(), "mock getNvlinkDomain error") {
					return fmt.Errorf("expected error containing 'mock getNvlinkDomain error', got: %v", err)
				}
				return nil
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mock.getNvlinkDomain, activity.RegisterOptions{Name: "nautobot/get_nvlink_domain"})
			},
		},

		{
			name: "ProcessCallbacks",
			call: func(ctx workflow.Context) error {
				err := mod.processCallbacksWorkflow(ctx)
				if err == nil || !strings.Contains(err.Error(), "mock processCallbacks error") {
					return fmt.Errorf("expected error containing 'mock processCallbacks error', got: %v", err)
				}
				return nil
			},
			register: func(env *testsuite.TestWorkflowEnvironment) {
				env.RegisterActivityWithOptions(mock.processCallbacks, activity.RegisterOptions{Name: "nautobot/process_callbacks"})
			},
		},
	}

	runWorkflowTableTests(t, tests)
}
