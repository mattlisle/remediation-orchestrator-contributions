// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package monitor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// contextKey is a custom type for context keys to avoid collisions
type contextKey string

const (
	nodeIDKey    contextKey = "nodeId"
	pathParamKey contextKey = "pathParams"
)

type recordingServeMux struct {
	patterns []string
}

func (m *recordingServeMux) Handle(pattern string, _ http.Handler) {
	m.patterns = append(m.patterns, pattern)
}

func (m *recordingServeMux) HandleFunc(pattern string, _ func(http.ResponseWriter, *http.Request)) {
	m.patterns = append(m.patterns, pattern)
}

func TestModuleConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		config  ModuleConfig
		wantErr bool
	}{
		{name: "empty configuration"},
		{
			name: "valid configured dashboards",
			config: ModuleConfig{DashboardLinks: []DashboardLinkConfig{
				{Title: "Static", URL: "https://dashboards.example.com/d/static?b=two%20words&a=1+2"},
				{Title: "Dynamic", URL: "http://localhost:3000/d/dynamic?datacenter={datacenter}"},
			}},
		},
		{
			name:    "blank title",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{URL: "https://dashboards.example.com/d/health"}}},
			wantErr: true,
		},
		{
			name:    "blank URL",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health"}}},
			wantErr: true,
		},
		{
			name:    "relative URL",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "/d/health"}}},
			wantErr: true,
		},
		{
			name:    "unsupported scheme",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "javascript:alert(1)"}}},
			wantErr: true,
		},
		{
			name:    "missing host",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https:///d/health"}}},
			wantErr: true,
		},
		{
			name:    "port without hostname",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://:443/d/health"}}},
			wantErr: true,
		},
		{
			name:    "user and port without hostname",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://user@:443/d/health"}}},
			wantErr: true,
		},
		{
			name:    "malformed URL",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://dashboards.example.com/%zz"}}},
			wantErr: true,
		},
		{
			name:    "token in path",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://dashboards.example.com/d/{datacenter}"}}},
			wantErr: true,
		},
		{
			name:    "token in query key",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://dashboards.example.com/d/health?{datacenter}=value"}}},
			wantErr: true,
		},
		{
			name:    "token in fragment",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://dashboards.example.com/d/health#filter={datacenter}"}}},
			wantErr: true,
		},
		{
			name:    "unsupported placeholder",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://dashboards.example.com/d/health?scope={region}"}}},
			wantErr: true,
		},
		{
			name:    "unmatched brace",
			config:  ModuleConfig{DashboardLinks: []DashboardLinkConfig{{Title: "Health", URL: "https://dashboards.example.com/d/health?scope=value}"}}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("ModuleConfig.Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestModuleConfig_TOMLCompatibility(t *testing.T) {
	tests := []struct {
		name           string
		toml           string
		wantDashboards int
	}{
		{name: "empty configuration"},
		{
			name: "old configuration",
			toml: `jira_issue_base_url = "https://jira.example.com/browse/"
jira_issue_projects = ["OPS"]`,
		},
		{
			name: "populated configuration",
			toml: `[[dashboard_links]]
title = "Health"
url = "https://dashboards.example.com/d/health?datacenter={datacenter}"`,
			wantDashboards: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var config ModuleConfig
			if _, err := toml.Decode(tt.toml, &config); err != nil {
				t.Fatalf("toml.Decode() error = %v", err)
			}
			if err := config.Validate(); err != nil {
				t.Fatalf("ModuleConfig.Validate() error = %v", err)
			}
			if len(config.DashboardLinks) != tt.wantDashboards {
				t.Errorf("len(DashboardLinks) = %d, want %d", len(config.DashboardLinks), tt.wantDashboards)
			}
		})
	}
}

func setupTestModule(t *testing.T) (*Module, *http.ServeMux) {
	t.Helper()
	ctx := t.Context()
	mux := http.NewServeMux()

	pool := dbtest.NewMaestroTestDB(t)
	logger := slogt.New(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("couldn't initialize test history module: %v", err)
	}

	mc := &ModuleConfig{}
	m, err := NewModule(mc, "test-datacenter", historyModule, nil, nil, "", "", logger)
	if err != nil {
		t.Fatalf("NewModule() failed: %v", err)
	}
	m.RegisterAuthorizedRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))

	// Setup test data
	baseTime := time.Now()
	err = historyModule.BatchInsert(ctx, []*history.NodeHistory{
		{
			Hostname:   "test-node",
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			EventType:  history.ENTERED_BREAKFIX,
			WorkflowID: "test-workflow",
			Tags:       map[string]string{"reason": "unable to create sensor cache file", "serial": "SN-TEST-001"},
		},
		{
			Hostname:   "test-node",
			CreatedAt:  baseTime.Add(1 * time.Hour),
			OccurredAt: baseTime.Add(1 * time.Hour),
			EventType:  history.DIAGNOSED,
			WorkflowID: "test-workflow",
			Tags:       map[string]string{"component": "nvswitch", "serial": "SN-TEST-001"},
		},
		{
			Hostname:   "test-node",
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			EventType:  history.ASSIGNED_TO_ENGINEER,
			WorkflowID: "test-workflow",
			Tags:       map[string]string{"reason": "failure to upload logs", "serial": "SN-TEST-001"},
		},
		{
			Hostname:   "other-node",
			CreatedAt:  baseTime.Add(3 * time.Hour),
			OccurredAt: baseTime.Add(3 * time.Hour),
			EventType:  history.ENTERED_BREAKFIX,
			WorkflowID: "test-workflow",
			Tags:       map[string]string{"reason": "unable to create sensor cache file"},
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	return m, mux
}

func TestNewModule(t *testing.T) {
	tests := []struct {
		name    string
		config  *ModuleConfig
		wantErr bool
	}{
		{
			name:    "valid config",
			config:  &ModuleConfig{},
			wantErr: false,
		},
		{
			name: "invalid dashboard config",
			config: &ModuleConfig{DashboardLinks: []DashboardLinkConfig{{
				Title: "Health",
				URL:   "file:///tmp/dashboard",
			}}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewModule(tt.config, "test-datacenter", nil, nil, nil, "", "", slogt.New(t))
			if (err != nil) != tt.wantErr {
				t.Errorf("NewModule() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestNewModule_TypedNilOptionalDependencies(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	logger := slogt.New(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("couldn't initialize test history module: %v", err)
	}

	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		Datacenter: "test",
		EnvColor:   "#76b900",
	})
	baseTime := time.Now()
	if insertErr := historyModule.BatchInsert(ctx, []*history.NodeHistory{
		{
			Hostname:   "typed-nil-node",
			ClusterID:  "cluster-1",
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			EventType:  history.ENTERED_BREAKFIX,
			WorkflowID: "typed-nil-workflow",
			Tags:       map[string]string{"reason": "typed_nil_optional_deps"},
		},
	}); insertErr != nil {
		t.Fatalf("failed to insert test data: %v", insertErr)
	}

	var slurmModule *slurm.Module
	var nodeRegistryModule *noderegistry.Module
	m, err := NewModule(&ModuleConfig{
		TeleportConsole: TeleportConsoleConfig{
			ProxyAddress:  "teleport.example.com:443",
			IdentifierKey: "teleport",
		},
	}, "test-datacenter", historyModule, slurmModule, nodeRegistryModule, "", "", logger)
	if err != nil {
		t.Fatalf("NewModule() failed: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/monitor/node?nodeId=typed-nil-node", nil)
	req = req.WithContext(ctx)
	rec := httptest.NewRecorder()
	m.monitorNode(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("monitorNode status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "typed_nil_optional_deps") {
		t.Fatalf("monitorNode body missing typed nil test data: %s", rec.Body.String())
	}
}

func TestModule_RegisterAuthorizedRoutes(t *testing.T) {
	m := &Module{}
	mux := &recordingServeMux{}

	m.RegisterAuthorizedRoutes(authz.NewAuthorizedMux(mux, authz.NewAllowAllAuthorizer()))

	want := []string{
		"GET /monitor",
		"GET /monitor/node",
		"GET /monitor/node/tab/{tabId}",
		"GET /monitor/node/tab/config",
	}
	if len(mux.patterns) != len(want) {
		t.Fatalf("registered route count = %d, want %d: %v", len(mux.patterns), len(want), mux.patterns)
	}
	for i := range want {
		if mux.patterns[i] != want[i] {
			t.Errorf("registered route[%d] = %q, want %q", i, mux.patterns[i], want[i])
		}
	}
}

func TestModule_Doc(t *testing.T) {
	m, _ := setupTestModule(t)

	const want = "Monitor provides an on-call interface for cluster and node health. It does not expose Starlark functions."
	if got := m.Doc(); got != want {
		t.Errorf("Module.Doc() = %q, want %q", got, want)
	}
}

func TestModule_ToStarDict(t *testing.T) {
	m, _ := setupTestModule(t)
	got := m.ToStarDict()
	if len(got) != 0 {
		t.Errorf("Module.ToStarDict() = %v, want empty dict", got)
	}
}

func TestModule_monitorOverview(t *testing.T) {
	m, _ := setupTestModule(t)

	tc := &tenant.TenantContext{
		Datacenter: "test",
		EnvColor:   "#76b900",
	}
	ctx := tenant.NewContext(t.Context(), tc)

	req := httptest.NewRequest(http.MethodGet, "/monitor", nil)
	req = req.WithContext(ctx)
	w := httptest.NewRecorder()

	m.monitorOverview(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("monitorOverview() status = %v, want %v", resp.StatusCode, http.StatusOK)
	}
}

func TestModule_monitorNode(t *testing.T) {
	m, _ := setupTestModule(t)

	tests := []struct {
		name       string
		node       *Node
		wantStatus int
		check      func(*testing.T, *http.Response)
	}{
		{
			name: "existing node",
			node: &Node{
				NodeID:        "test-node",
				Hostname:      "test-node",
				BreakfixState: history.ASSIGNED_TO_ENGINEER,
			},
			wantStatus: http.StatusOK,
		},
		{
			name: "different node",
			node: &Node{
				NodeID:        "other-node",
				Hostname:      "other-node",
				BreakfixState: history.ENTERED_BREAKFIX,
			},
			wantStatus: http.StatusOK,
		},
		{
			name: "invalid node",
			node: &Node{
				NodeID:   "invalid-node",
				Hostname: "invalid-node",
			},
			wantStatus: http.StatusOK, // load the empty page
			check: func(t *testing.T, resp *http.Response) {
				body, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Errorf("failed to read response body: %v", err)
				}
				if !strings.Contains(string(body), "No timeline available") {
					t.Errorf("expected empty timeline page, got %s", string(body))
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/monitor/node?nodeId="+tt.node.NodeID, nil)

			tc := &tenant.TenantContext{
				Datacenter: "test",
				EnvColor:   "#76b900",
			}
			ctx := tenant.NewContext(req.Context(), tc)
			ctx = context.WithValue(ctx, nodeIDKey, tt.node.NodeID)
			req = req.WithContext(ctx)

			w := httptest.NewRecorder()

			m.monitorNode(w, req)

			resp := w.Result()
			defer resp.Body.Close()

			if resp.StatusCode != tt.wantStatus {
				t.Errorf("monitorNode() status = %v, want %v", resp.StatusCode, tt.wantStatus)
			}
			if tt.check != nil {
				tt.check(t, resp)
			}
		})
	}
}

func TestModule_monitorNode_serial(t *testing.T) {
	m, _ := setupTestModule(t)
	tc := &tenant.TenantContext{
		Datacenter: "test",
		EnvColor:   "#76b900",
	}

	t.Run("serial resolves to node", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/monitor/node?serial=SN-TEST-001", nil)
		req = req.WithContext(tenant.NewContext(req.Context(), tc))
		w := httptest.NewRecorder()

		m.monitorNode(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("expected status %d, got %d: %s", http.StatusOK, w.Code, w.Body.String())
		}
	})

	t.Run("nonexistent serial returns 404", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/monitor/node?serial=NONEXISTENT", nil)
		req = req.WithContext(tenant.NewContext(req.Context(), tc))
		w := httptest.NewRecorder()

		m.monitorNode(w, req)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected status %d, got %d: %s", http.StatusNotFound, w.Code, w.Body.String())
		}
	})

	t.Run("no params returns 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/monitor/node", nil)
		req = req.WithContext(tenant.NewContext(req.Context(), tc))
		w := httptest.NewRecorder()

		m.monitorNode(w, req)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected status %d, got %d: %s", http.StatusBadRequest, w.Code, w.Body.String())
		}
	})
}

func TestBuildTeleportConsoleURL_NotConfigured(t *testing.T) {
	logger := slogt.New(t)
	node := &Node{Hostname: "test-node", ClusterID: "cluster-1"}
	req := httptest.NewRequest(http.MethodGet, "/", nil)

	tests := []struct {
		name string
		m    *Module
	}{
		{
			name: "noderegistry nil",
			m:    &Module{teleportClusterName: "proxy.example.com", teleportIdentifierKey: "teleport", logger: logger},
		},
		{
			name: "cluster name empty",
			m:    &Module{teleportClusterName: "", teleportIdentifierKey: "teleport", logger: logger},
		},
		{
			name: "identifier key empty",
			m:    &Module{teleportClusterName: "proxy.example.com", teleportIdentifierKey: "", logger: logger},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.m.buildTeleportConsoleURL(t.Context(), node, req); got != "" {
				t.Errorf("expected empty URL, got %q", got)
			}
		})
	}
}

func TestBuildTeleportConsoleURL_NoClusterID(t *testing.T) {
	logger := slogt.New(t)
	m := &Module{teleportClusterName: "proxy.example.com", teleportIdentifierKey: "teleport", logger: logger}
	node := &Node{Hostname: "test-node", ClusterID: ""}
	req := httptest.NewRequest(http.MethodGet, "/", nil)

	if got := m.buildTeleportConsoleURL(t.Context(), node, req); got != "" {
		t.Errorf("expected empty URL, got %q", got)
	}
}

func TestNewModule_TeleportProxyPortStripped(t *testing.T) {
	tests := []struct {
		proxyAddress        string
		wantTeleportCluster string
	}{
		{"teleport.example.com:443", "teleport.example.com"},
		{"teleport.example.com", "teleport.example.com"},
		{"", ""},
	}

	for _, tt := range tests {
		t.Run(tt.proxyAddress, func(t *testing.T) {
			mc := &ModuleConfig{TeleportConsole: TeleportConsoleConfig{ProxyAddress: tt.proxyAddress, IdentifierKey: "teleport"}}
			m, err := NewModule(mc, "dc", nil, nil, nil, "", "", slogt.New(t))
			if err != nil {
				t.Fatalf("NewModule() error = %v", err)
			}
			if m.teleportClusterName != tt.wantTeleportCluster {
				t.Errorf("teleportClusterName = %q, want %q", m.teleportClusterName, tt.wantTeleportCluster)
			}
		})
	}
}

type fakeNodeRegistry struct {
	node *noderegistry.DatacenterNode
	err  error
}

func (f *fakeNodeRegistry) GetNodeByHostnameCtx(_ context.Context, _, _ string) (*noderegistry.DatacenterNode, error) {
	return f.node, f.err
}

func TestBuildTeleportConsoleURL(t *testing.T) {
	logger := slogt.New(t)

	teleportID := &noderegistry.SystemNodeIdentifier{SystemNodeID: "a9ca9167-f329-4bfd-90a6-ea6ca7604b52"}
	nodeWithTeleport := &noderegistry.DatacenterNode{
		Hostname:  "pool0-00002",
		ClusterID: "10.65.63.69",
		Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
			"teleport": teleportID,
		},
	}
	nodeWithoutTeleport := &noderegistry.DatacenterNode{
		Hostname:    "pool0-00002",
		ClusterID:   "10.65.63.69",
		Identifiers: map[string]*noderegistry.SystemNodeIdentifier{},
	}

	authedReq := func() *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		ctx := token.ContextWithClaims(r.Context(), &token.Claims{Email: "operator@example.com"})
		return r.WithContext(ctx)
	}
	unauthReq := httptest.NewRequest(http.MethodGet, "/", nil)

	tests := []struct {
		name    string
		reg     nodeRegistryProvider
		node    *Node
		req     *http.Request
		wantURL string
	}{
		{
			name:    "unauthenticated user",
			reg:     &fakeNodeRegistry{node: nodeWithTeleport},
			node:    &Node{Hostname: "pool0-00002", ClusterID: "10.65.63.69"},
			req:     unauthReq,
			wantURL: "",
		},
		{
			name:    "registry returns error",
			reg:     &fakeNodeRegistry{err: errors.New("no rows in result set")},
			node:    &Node{Hostname: "pool0-00002", ClusterID: "10.65.63.69"},
			req:     authedReq(),
			wantURL: "",
		},
		{
			name:    "node has no teleport identifier",
			reg:     &fakeNodeRegistry{node: nodeWithoutTeleport},
			node:    &Node{Hostname: "pool0-00002", ClusterID: "10.65.63.69"},
			req:     authedReq(),
			wantURL: "",
		},
		{
			name: "URL correctly formed",
			reg:  &fakeNodeRegistry{node: nodeWithTeleport},
			node: &Node{Hostname: "pool0-00002", ClusterID: "10.65.63.69"},
			req:  authedReq(),
			wantURL: "https://teleport.example.com/web/cluster/teleport.example.com" +
				"/console/node/a9ca9167-f329-4bfd-90a6-ea6ca7604b52/operator",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &Module{
				teleportClusterName:   "teleport.example.com",
				teleportIdentifierKey: "teleport",
				noderegistry:          tt.reg,
				logger:                logger,
			}
			got := m.buildTeleportConsoleURL(t.Context(), tt.node, tt.req)
			if got != tt.wantURL {
				t.Errorf("buildTeleportConsoleURL() = %q, want %q", got, tt.wantURL)
			}
		})
	}
}

// mockPathValue is a helper type to mock path parameter values
type mockPathValue struct {
	params map[string]string
}

func (m *mockPathValue) PathValue(key string) string {
	return m.params[key]
}
