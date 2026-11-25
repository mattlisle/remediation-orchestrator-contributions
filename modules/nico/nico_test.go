// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ssaauth"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func validConfig() ModuleConfig {
	return ModuleConfig{
		Org:          "ncx",
		SSATokenURL:  "https://token.example.com/token",
		ClientID:     "id",
		ClientSecret: "secret",
		DataHalls: []DataHallConfig{{
			Cluster:     "dh1",
			RESTBaseURL: "http://localhost:18081",
		}},
	}
}

func TestValidate_OK(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("expected valid, got: %v", err)
	}
}

// A site is a NICo request parameter, not a connection identity: one site may
// be reachable over several routes, and only the cluster label must be unique.
func TestValidate_ClusterLabelsUniqueSitesShared(t *testing.T) {
	tests := []struct {
		name      string
		dataHalls []DataHallConfig
		wantErr   string
	}{
		{
			name: "same site over two routes",
			dataHalls: []DataHallConfig{
				{Cluster: "dh1", RESTBaseURL: "http://localhost:18081", SiteID: "site-1"},
				{Cluster: "dh1-agent", AgentRESTURL: "https://agent.example.com", AgentTLSServerName: "agent.example.com", SiteID: "site-1"},
			},
		},
		{
			name: "distinct site IDs",
			dataHalls: []DataHallConfig{
				{Cluster: "dh1", RESTBaseURL: "http://localhost:18081", SiteID: "site-1"},
				{Cluster: "dh2", RESTBaseURL: "http://localhost:18082", SiteID: "site-2"},
			},
		},
		{
			name: "unset site IDs",
			dataHalls: []DataHallConfig{
				{Cluster: "dh1", RESTBaseURL: "http://localhost:18081"},
				{Cluster: "dh2", RESTBaseURL: "http://localhost:18082"},
			},
		},
		{
			name: "duplicate cluster label",
			dataHalls: []DataHallConfig{
				{Cluster: "dh1", RESTBaseURL: "http://localhost:18081", SiteID: "site-1"},
				{Cluster: "dh1", RESTBaseURL: "http://localhost:18082", SiteID: "site-2"},
			},
			wantErr: `data_halls[1].cluster "dh1" duplicates data_halls[0]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.AgentClientCertPath = "/run/agent/client.crt"
			cfg.AgentClientKeyPath = "/run/agent/client.key"
			cfg.AgentRootCAPath = "/run/agent/ca.pem"
			cfg.DataHalls = tt.dataHalls
			err := cfg.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() error = nil, want %q", tt.wantErr)
			}
			if err.Error() != tt.wantErr {
				t.Fatalf("Validate() error = %q, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestValidate_MaestroVPCID(t *testing.T) {
	cfg := validConfig()
	cfg.DataHalls[0].MaestroVPCID = "not-a-uuid"
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "data_halls[0]: invalid maestro_vpc_id") {
		t.Fatalf("Validate() error = %v, want invalid maestro_vpc_id", err)
	}
}

func TestValidate_MissingOrg(t *testing.T) {
	cfg := validConfig()
	cfg.Org = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for missing org")
	}
}

func TestValidate_SecretSources(t *testing.T) {
	tests := []struct {
		name       string
		secret     string
		secretPath string
		wantErr    bool
	}{
		{name: "inline only", secret: "secret"},
		{name: "path only", secretPath: "/run/secrets/nico"},
		{name: "both", secret: "secret", secretPath: "/run/secrets/nico", wantErr: true},
		{name: "neither", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.ClientSecret = tt.secret
			cfg.ClientSecretPath = tt.secretPath
			if err := cfg.Validate(); (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

func TestValidate_NoDataHalls(t *testing.T) {
	cfg := validConfig()
	cfg.DataHalls = nil
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for empty data_halls")
	}
}

func TestValidate_BadTimeout(t *testing.T) {
	cfg := validConfig()
	cfg.RequestTimeout = "notaduration"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for invalid request_timeout")
	}
}

func TestValidate_AgentREST(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*ModuleConfig)
		wantErr   bool
	}{
		{
			name: "Agent only",
			configure: func(cfg *ModuleConfig) {
				cfg.Org = ""
				cfg.SSATokenURL = ""
				cfg.ClientID = ""
				cfg.ClientSecret = ""
				cfg.DataHalls[0].RESTBaseURL = ""
				cfg.DataHalls[0].AgentRESTURL = "https://agent.example.com"
				cfg.DataHalls[0].AgentTLSServerName = "agent.example.com"
				cfg.AgentClientCertPath = "/run/agent/client.crt"
				cfg.AgentClientKeyPath = "/run/agent/client.key"
				cfg.AgentRootCAPath = "/run/agent/ca.pem"
			},
		},
		{
			name: "missing Agent TLS settings",
			configure: func(cfg *ModuleConfig) {
				cfg.DataHalls[0].RESTBaseURL = ""
				cfg.DataHalls[0].AgentRESTURL = "https://agent.example.com"
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.configure(&cfg)
			if err := cfg.Validate(); (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

func TestValidate_AgentGRPC(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*ModuleConfig)
		wantErr   bool
	}{
		{
			name: "Agent gRPC with shared Agent TLS",
			configure: func(cfg *ModuleConfig) {
				cfg.DataHalls[0].AgentGRPCAddr = "agent.example.com:9443"
				cfg.DataHalls[0].AgentTLSServerName = "agent.example.com"
				cfg.AgentClientCertPath = "/run/agent/client.crt"
				cfg.AgentClientKeyPath = "/run/agent/client.key"
				cfg.AgentRootCAPath = "/run/agent/ca.pem"
			},
		},
		{
			name: "Agent gRPC missing Agent TLS",
			configure: func(cfg *ModuleConfig) {
				cfg.DataHalls[0].AgentGRPCAddr = "agent.example.com:9443"
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.configure(&cfg)
			if err := cfg.Validate(); (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

func TestResolveGRPCConfigPrefersAgent(t *testing.T) {
	cfg := validConfig()
	cfg.AdminGRPCAuthority = "nico.internal"
	cfg.AdminClientCertPath = "/run/nico/client.crt"
	cfg.AdminClientKeyPath = "/run/nico/client.key"
	cfg.AdminRootCAPath = "/run/nico/ca.pem"
	cfg.AgentClientCertPath = "/run/agent/client.crt"
	cfg.AgentClientKeyPath = "/run/agent/client.key"
	cfg.AgentRootCAPath = "/run/agent/ca.pem"
	dh := cfg.DataHalls[0]
	dh.AdminGRPCAddr = "nico.internal:443"
	dh.AgentGRPCAddr = "agent.internal:9443"
	dh.AgentTLSServerName = "agent.internal"

	resolved := cfg.resolveGRPCConfig(dh)
	if resolved.GRPCAddr != dh.AgentGRPCAddr {
		t.Fatalf("gRPC address = %q, want Agent %q", resolved.GRPCAddr, dh.AgentGRPCAddr)
	}
	if resolved.GRPCAuthority != dh.AgentTLSServerName {
		t.Fatalf("gRPC authority = %q, want Agent %q", resolved.GRPCAuthority, dh.AgentTLSServerName)
	}
	if resolved.ClientCertPath != cfg.AgentClientCertPath || resolved.ClientKeyPath != cfg.AgentClientKeyPath || resolved.RootCAPath != cfg.AgentRootCAPath {
		t.Fatalf("resolved Agent TLS = %#v", resolved)
	}
}

func TestNewActivities_AgentOnlyDoesNotRequireSSACredentials(t *testing.T) {
	cfg := validConfig()
	cfg.DataHalls[0].MaestroVPCID = "11111111-1111-4111-8111-111111111111"
	cfg.Org = ""
	cfg.SSATokenURL = ""
	cfg.ClientID = ""
	cfg.ClientSecret = ""
	cfg.DataHalls[0].RESTBaseURL = ""
	cfg.DataHalls[0].AgentRESTURL = "https://agent.example.com"
	cfg.DataHalls[0].AgentTLSServerName = "agent.example.com"
	cfg.AgentClientCertPath = "/run/agent/client.crt"
	cfg.AgentClientKeyPath = "/run/agent/client.key"
	cfg.AgentRootCAPath = "/run/agent/ca.pem"

	activities, err := newActivities(&cfg)
	if err != nil {
		t.Fatalf("newActivities() error = %v", err)
	}
	if activities.halls[0].client == nil || activities.halls[0].client.agent == nil {
		t.Fatal("newActivities() did not configure the Agent REST client")
	}
	if activities.halls[0].maestroVPCID != cfg.DataHalls[0].MaestroVPCID {
		t.Fatalf("maestro VPC ID = %q, want %q", activities.halls[0].maestroVPCID, cfg.DataHalls[0].MaestroVPCID)
	}
}

// list_machines is not an aggregate: it lists exactly the named data hall.
func TestListMachinesActivityListsOnlyTheNamedDataHall(t *testing.T) {
	directRequests := 0
	directClient := restClient(t, func(w http.ResponseWriter, _ *http.Request) {
		directRequests++
		writeJSON(t, w, []*Machine{{ID: "machine-direct"}})
	})
	agentRequests := 0
	agentClient := restClient(t, func(w http.ResponseWriter, _ *http.Request) {
		agentRequests++
		writeJSON(t, w, []*Machine{{ID: "machine-agent"}})
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "site-1", client: directClient},
		{cluster: "dh1-agent", siteID: "site-1", client: agentClient},
	}}

	result, err := executeTestActivity(t, activities.ListMachinesActivity, ListMachinesArgs{DataHall: "dh1-agent"})
	if err != nil {
		t.Fatalf("ListMachinesActivity() error = %v", err)
	}
	if !result.Success || result.Count != 1 || result.Cluster != "dh1-agent" || result.Machines[0].DataHall != "dh1-agent" {
		t.Fatalf("ListMachinesActivity() result = %#v", result)
	}
	if directRequests != 0 || agentRequests != 1 {
		t.Fatalf("requests direct = %d, agent = %d, want 0 and 1", directRequests, agentRequests)
	}

	_, err = executeTestActivity(t, activities.ListMachinesActivity, ListMachinesArgs{})
	assertNonRetryableNICoError(t, err, "data_hall is required; configured: dh1, dh1-agent")
	if directRequests != 0 || agentRequests != 1 {
		t.Fatalf("an unrouted list performed I/O: direct = %d, agent = %d", directRequests, agentRequests)
	}
}

func TestValidate_GRPCOnly(t *testing.T) {
	tests := []struct {
		name                string
		adminGRPCAddr       string
		adminGRPCAuthority  string
		adminClientCertPath string
		adminClientKeyPath  string
		adminRootCAPath     string
		wantErr             bool
	}{
		{
			name:                "all props",
			adminGRPCAddr:       "test.nvidia.com",
			adminGRPCAuthority:  "test.nvidia.com",
			adminClientCertPath: "/run/client.crt",
			adminClientKeyPath:  "/run/client",
			adminRootCAPath:     "/run/ca.pem",
		},
		{
			name:                "no props",
			adminGRPCAddr:       "",
			adminGRPCAuthority:  "",
			adminClientCertPath: "",
			adminClientKeyPath:  "",
			adminRootCAPath:     "",
			wantErr:             true,
		},
		{
			name:                "no certs",
			adminGRPCAddr:       "test.nvidia.com",
			adminGRPCAuthority:  "test.nvidia.com",
			adminClientCertPath: "",
			adminClientKeyPath:  "",
			adminRootCAPath:     "",
			wantErr:             true,
		},
		{
			name:                "no addr",
			adminGRPCAddr:       "",
			adminGRPCAuthority:  "test.nvidia.com",
			adminClientCertPath: "/run/client.crt",
			adminClientKeyPath:  "/run/client",
			adminRootCAPath:     "/run/ca.pem",
			wantErr:             true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.DataHalls[0].RESTBaseURL = ""
			cfg.DataHalls[0].AdminClientCertPath = tt.adminClientCertPath
			cfg.DataHalls[0].AdminClientKeyPath = tt.adminClientKeyPath
			cfg.DataHalls[0].AdminGRPCAddr = tt.adminGRPCAddr
			cfg.DataHalls[0].AdminGRPCAuthority = tt.adminGRPCAuthority
			cfg.DataHalls[0].AdminRootCAPath = tt.adminRootCAPath
			if err := cfg.Validate(); (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

func TestValidate_GRPCOnlyMultipleDataHalls(t *testing.T) {
	cfg := validConfig()
	cfg.DataHalls[0].RESTBaseURL = ""
	cfg.AdminGRPCAuthority = "nico.example.test"
	cfg.AdminClientCertPath = "/run/client.crt"
	cfg.AdminClientKeyPath = "/run/client.key"
	cfg.AdminRootCAPath = "/run/ca.pem"
	cfg.DataHalls = []DataHallConfig{
		{
			Cluster:       "dh1",
			AdminGRPCAddr: "dh1.example.test:443",
		},
		{
			Cluster:       "dh2",
			AdminGRPCAddr: "dh2.example.test:443",
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("multiple gRPC-only data halls should be valid: %v", err)
	}
}

func TestScope_Default(t *testing.T) {
	cfg := ModuleConfig{}
	if got := cfg.scope(); got != "carbide" {
		t.Fatalf("expected 'carbide', got %q", got)
	}
}

func TestScope_Override(t *testing.T) {
	cfg := ModuleConfig{Scope: "custom"}
	if got := cfg.scope(); got != "custom" {
		t.Fatalf("expected 'custom', got %q", got)
	}
}

func TestRequestTimeout_Default(t *testing.T) {
	cfg := ModuleConfig{}
	if got := cfg.requestTimeout(); got.Seconds() != 30 {
		t.Fatalf("expected 30s, got %v", got)
	}
}

func TestNewClientVerifiesTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	c := newClient(&resolvedRESTConfig{RequestTimeout: 5 * time.Second}, nil)
	resp, err := c.httpClient.Get(srv.URL)
	if err == nil {
		resp.Body.Close()
		t.Fatal("expected untrusted TLS certificate to be rejected")
	}
}

func TestValidPowerActionNames_Deterministic(t *testing.T) {
	a := ValidPowerActionNames()
	b := ValidPowerActionNames()
	if len(a) != len(b) {
		t.Fatal("length mismatch")
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("non-deterministic at index %d: %q vs %q", i, a[i], b[i])
		}
	}
	for i := 1; i < len(a); i++ {
		if a[i] < a[i-1] {
			t.Fatalf("not sorted: %q before %q", a[i-1], a[i])
		}
	}
}

func TestPowerBindingRequiresExplicitAttachedInstanceAcknowledgement(t *testing.T) {
	var capturedMu sync.Mutex
	var captured []AdminPowerArgs
	powerActivity := func(_ context.Context, args AdminPowerArgs) (*AdminPowerResult, error) {
		capturedMu.Lock()
		captured = append(captured, args)
		capturedMu.Unlock()
		return &AdminPowerResult{Success: true}, nil
	}
	module := &Module{
		activities: &activities{halls: []dataHallEntry{{cluster: "dh1"}}},
		powerActFn: temporalutil.NewExecuteActivityFunc(
			"nico",
			"power",
			powerActivity,
			temporalutil.DefaultFastTimeout,
		),
	}
	runtime := scriptrt.NewRuntimeWithModules(
		slogt.New(t),
		scriptrt.NewModules(scriptrt.WithModule("nico", module)),
	)
	powerFn := module.ToStarDict().Functions()["power"]
	params, err := powerFn.Params(runtime)
	if err != nil {
		t.Fatalf("power params: %v", err)
	}
	if len(params) != 4 || params[0].Name != "data_hall" || params[0].Optional {
		t.Fatalf("power params = %#v, want data_hall first and required then 3 more", params)
	}
	acknowledgeParam := params[3]
	defaultValue, ok := acknowledgeParam.Default.(bool)
	if acknowledgeParam.Name != "acknowledge_attached_instance" || !acknowledgeParam.Optional || !ok || defaultValue {
		t.Fatalf("acknowledge_attached_instance default = %#v, want false", acknowledgeParam.Default)
	}
	starValue, err := powerFn.ToStarValue(runtime, "power")
	if err != nil {
		t.Fatalf("creating power callable: %v", err)
	}
	callable, ok := starValue.(starlark.Callable)
	if !ok {
		t.Fatalf("power value type = %T, want callable", starValue)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(powerActivity, activity.RegisterOptions{Name: "nico/power"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		thread := &starlark.Thread{Name: "nico-power-policy-test"}
		scriptrt.WithTemporalThreadModifier(ctx)(thread)
		args := starlark.Tuple{starlark.String("dh1"), starlark.String("machine-1"), starlark.String("GracefulRestart")}
		if _, err := starlark.Call(thread, callable, args, nil); err != nil {
			return fmt.Errorf("calling power with defaults: %w", err)
		}
		if _, err := starlark.Call(thread, callable, args, []starlark.Tuple{
			{starlark.String("acknowledge_attached_instance"), starlark.True},
		}); err != nil {
			return fmt.Errorf("calling power with explicit acknowledgement: %w", err)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("power workflow returned error: %v", err)
	}

	capturedMu.Lock()
	defer capturedMu.Unlock()
	if len(captured) != 2 {
		t.Fatalf("captured %d power calls, want 2", len(captured))
	}
	if captured[0].AcknowledgeAttachedInstance {
		t.Fatal("default power call acknowledged an attached instance")
	}
	if !captured[1].AcknowledgeAttachedInstance {
		t.Fatal("explicit power call did not acknowledge an attached instance")
	}
}

func TestPowerActivityCarriesAttachedInstanceAcknowledgement(t *testing.T) {
	tests := []struct {
		name                        string
		acknowledgeAttachedInstance bool
	}{
		{name: "protect attached instance by default"},
		{name: "explicitly acknowledge attached instance", acknowledgeAttachedInstance: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requestReceived := false
			client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				requestReceived = true
				if r.Method != http.MethodPatch {
					t.Errorf("method = %s, want PATCH", r.Method)
				}
				if r.URL.Path != "/v2/org/test/nico/machine/machine-1/power" {
					t.Errorf("path = %s, want machine power endpoint", r.URL.Path)
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Fatalf("decode request: %v", err)
				}
				if body["action"] != "GracefulRestart" {
					t.Errorf("action = %#v, want GracefulRestart", body["action"])
				}
				acknowledge, ok := body["acknowledgeAttachedInstance"].(bool)
				if !ok {
					t.Fatalf("acknowledgeAttachedInstance = %#v, want a boolean", body["acknowledgeAttachedInstance"])
				}
				if acknowledge != tt.acknowledgeAttachedInstance {
					t.Errorf("acknowledgeAttachedInstance = %t, want %t", acknowledge, tt.acknowledgeAttachedInstance)
				}
				w.WriteHeader(http.StatusAccepted)
			})
			activities := &activities{halls: []dataHallEntry{{cluster: "dh1", client: client}}}

			result, err := executeTestActivity(t, activities.PowerActivity, AdminPowerArgs{
				MachineID:                   "machine-1",
				Action:                      "GracefulRestart",
				DataHall:                    "dh1",
				AcknowledgeAttachedInstance: tt.acknowledgeAttachedInstance,
			})
			if err != nil {
				t.Fatalf("PowerActivity() error = %v", err)
			}
			if !requestReceived {
				t.Fatal("PowerActivity() did not call the NICo power endpoint")
			}
			if !result.Success {
				t.Fatalf("PowerActivity() result = %#v, want success", result)
			}
		})
	}
}

// fakeClient returns a *client backed by a test HTTP server. The server
// returns a valid token for any POST and a machine JSON for GET requests
// whose last path segment matches one of the given machineIDs (404 otherwise).
func fakeClient(t *testing.T, machineIDs ...string) *client {
	t.Helper()
	known := map[string]bool{}
	for _, id := range machineIDs {
		known[id] = true
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"access_token":"t","expires_in":3600,"token_type":"Bearer"}`)
			return
		}
		segs := strings.Split(strings.TrimRight(r.URL.Path, "/"), "/")
		id := segs[len(segs)-1]
		if known[id] {
			fmt.Fprintf(w, `{"id":"%s"}`, id)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	return newClient(&resolvedRESTConfig{
		RESTBaseURL:    srv.URL,
		Org:            "test",
		RequestTimeout: 5 * time.Second,
	}, testTokenSource(t, srv.URL+"/token"))
}

// testTokenSource builds a token source pointed at a test server.
func testTokenSource(t *testing.T, tokenURL string) *ssaauth.TokenSource {
	t.Helper()
	ts, err := ssaauth.NewTokenSource(ssaauth.Config{
		TokenURL:     tokenURL,
		ClientID:     "id",
		ClientSecret: "secret",
		Scope:        "test",
	})
	if err != nil {
		t.Fatalf("NewTokenSource: %v", err)
	}
	return ts
}

// --- routeEntry routing tests ---

func twoHallActivities() *activities {
	return &activities{
		halls: []dataHallEntry{
			{cluster: "dh1"},
			{cluster: "dh2"},
		},
	}
}

func TestRouteEntry(t *testing.T) {
	a := twoHallActivities()
	tests := []struct {
		name        string
		dataHall    string
		wantCluster string
		wantErr     string
	}{
		{name: "explicit", dataHall: "dh2", wantCluster: "dh2"},
		{name: "empty", wantErr: "data_hall is required; configured: dh1, dh2"},
		{name: "unknown", dataHall: "dh99", wantErr: `unknown data hall "dh99" (configured: dh1, dh2)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry, err := a.routeEntry(tt.dataHall)
			if tt.wantErr != "" {
				assertNonRetryableNICoError(t, err, tt.wantErr)
				return
			}
			if err != nil {
				t.Fatalf("routeEntry(%q) error = %v", tt.dataHall, err)
			}
			if entry.cluster != tt.wantCluster {
				t.Fatalf("routeEntry(%q).cluster = %q, want %q", tt.dataHall, entry.cluster, tt.wantCluster)
			}
		})
	}
}

func TestRouteEntryUsesSoleEntryByDefault(t *testing.T) {
	a := &activities{halls: []dataHallEntry{{cluster: "only"}}}
	entry, err := a.routeEntry("")
	if err != nil || entry.cluster != "only" {
		t.Errorf("routeEntry(\"\") = %+v, %v; want only", entry, err)
	}
}

func TestResolveGRPCClientRejectsRESTOnlyHall(t *testing.T) {
	admin := &adminClient{}
	a := &activities{halls: []dataHallEntry{
		{cluster: "grpc-hall", admin: admin},
		{cluster: "rest-hall"},
	}}
	client, err := a.resolveGRPCClient("grpc-hall")
	if err != nil || client != admin {
		t.Fatalf("resolveGRPCClient(grpc-hall) = %v, %v; want admin client", client, err)
	}
	_, err = a.resolveGRPCClient("rest-hall")
	var applicationError *temporal.ApplicationError
	if !errors.As(err, &applicationError) || !applicationError.NonRetryable() || applicationError.Type() != "nico_admin_unavailable" {
		t.Fatalf("error = %v, want non-retryable nico_admin_unavailable", err)
	}
}

func assertNonRetryableNICoError(t *testing.T, err error, wantMessage string) {
	t.Helper()
	var applicationError *temporal.ApplicationError
	if !errors.As(err, &applicationError) {
		t.Fatalf("error = %T (%v), want ApplicationError", err, err)
	}
	if !applicationError.NonRetryable() || applicationError.Type() != nicoAPIErrorType || !strings.Contains(applicationError.Error(), wantMessage) {
		t.Fatalf("error = %#v, want non-retryable %s error containing %q", applicationError, nicoAPIErrorType, wantMessage)
	}
}

func TestHallNames(t *testing.T) {
	a := twoHallActivities()
	got := a.hallNames()
	if got != "dh1, dh2" {
		t.Fatalf("expected 'dh1, dh2', got %q", got)
	}
}

// restClient returns a *client backed by a test HTTP server with a token
// endpoint and a caller-provided NICo REST handler.
func restClient(t *testing.T, handler http.HandlerFunc) *client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			if r.Method != http.MethodPost {
				t.Errorf("token method = %s, want POST", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"access_token":"t","expires_in":3600,"token_type":"Bearer"}`)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer t" {
			t.Errorf("Authorization = %q, want Bearer t", got)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	return newClient(&resolvedRESTConfig{
		RESTBaseURL:    srv.URL,
		Org:            "test",
		RequestTimeout: 5 * time.Second,
	}, testTokenSource(t, srv.URL+"/token"))
}

func TestClientLookupMethods(t *testing.T) {
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/v2/org/test/nico/instance/inst-1":
			writeJSON(t, w, &Instance{
				ID:        "inst-1",
				SiteID:    "site-1",
				VPCID:     "tenant-vpc",
				MachineID: "machine-1",
				Interfaces: []InstanceInterface{{
					SubnetID:    "subnet-1",
					IPAddresses: []string{"10.0.0.5"},
				}},
			})
		case "/v2/org/test/nico/subnet/subnet-1":
			writeJSON(t, w, &Subnet{
				ID:         "subnet-1",
				SiteID:     "site-1",
				VPCID:      "tenant-vpc",
				IPv4Prefix: "10.0.0.0/24",
				Status:     "Ready",
			})
		case "/v2/org/test/nico/vpc/tenant-vpc":
			writeJSON(t, w, &VPC{
				ID:     "tenant-vpc",
				SiteID: "site-1",
				Status: "Ready",
				Labels: map[string]string{
					"role": "tenant",
				},
			})
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})

	instance, err := c.GetInstance(context.Background(), "inst-1")
	if err != nil {
		t.Fatalf("GetInstance returned error: %v", err)
	}
	if instance.VPCID != "tenant-vpc" {
		t.Fatalf("instance VPCID = %q, want tenant-vpc", instance.VPCID)
	}
	if len(instance.Interfaces) != 1 || instance.Interfaces[0].IPAddresses[0] != "10.0.0.5" {
		t.Fatalf("unexpected interfaces: %#v", instance.Interfaces)
	}

	subnet, err := c.GetSubnet(context.Background(), "subnet-1")
	if err != nil {
		t.Fatalf("GetSubnet returned error: %v", err)
	}
	if subnet.VPCID != "tenant-vpc" {
		t.Fatalf("subnet VPCID = %q, want tenant-vpc", subnet.VPCID)
	}

	vpc, err := c.GetVPC(context.Background(), "tenant-vpc")
	if err != nil {
		t.Fatalf("GetVPC returned error: %v", err)
	}
	if vpc.Labels["role"] != "tenant" {
		t.Fatalf("vpc labels = %#v, want role=tenant", vpc.Labels)
	}
}

func TestClientRepairInstanceMethods(t *testing.T) {
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v2/org/test/nico/instance":
			var request RepairInstanceCreateRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode create body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if request.Name != "maestro-repair-machine-1" ||
				request.TenantID != "tenant-1" ||
				request.VPCID != "vpc-1" ||
				request.MachineID != "machine-1" ||
				request.OperatingSystemID != "os-1" ||
				len(request.Interfaces) != 1 ||
				request.Interfaces[0].SubnetID != "subnet-1" ||
				request.Interfaces[0].VPCPrefixID != "" ||
				request.Labels["ticket"] != "repair-1" ||
				!request.AllowUnhealthyMachine {
				t.Errorf("create request = %#v", request)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			writeJSON(t, w, &Instance{ID: "instance-1", MachineID: "machine-1"})
		case r.Method == http.MethodPatch && r.URL.Path == "/v2/org/test/nico/machine/machine-1":
			var request MachineLabelsUpdateRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode update body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if request.Labels["repair_status"] != "Completed" {
				t.Errorf("update request = %#v", request)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			writeJSON(t, w, &Machine{ID: "machine-1"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v2/org/test/nico/instance/instance-1":
			var request RepairInstanceDeleteRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode delete body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if !request.IsRepairTenant {
				t.Errorf("delete request = %#v", request)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})

	instance, err := c.CreateRepairInstance(context.Background(), RepairInstanceCreateRequest{
		Name:                  "maestro-repair-machine-1",
		TenantID:              "tenant-1",
		VPCID:                 "vpc-1",
		MachineID:             "machine-1",
		OperatingSystemID:     "os-1",
		Interfaces:            []RepairInstanceInterface{{SubnetID: "subnet-1"}},
		Labels:                map[string]string{"ticket": "repair-1"},
		AllowUnhealthyMachine: true,
	})
	if err != nil {
		t.Fatalf("CreateRepairInstance returned error: %v", err)
	}
	if instance.ID != "instance-1" {
		t.Fatalf("instance ID = %q, want instance-1", instance.ID)
	}

	machine, err := c.UpdateMachineLabels(context.Background(), "machine-1", MachineLabelsUpdateRequest{
		Labels: map[string]string{"repair_status": "Completed"},
	})
	if err != nil {
		t.Fatalf("UpdateMachineLabels returned error: %v", err)
	}
	if machine.ID != "machine-1" {
		t.Fatalf("machine ID = %q, want machine-1", machine.ID)
	}

	if err := c.DeleteRepairInstance(context.Background(), "instance-1", RepairInstanceDeleteRequest{IsRepairTenant: true}); err != nil {
		t.Fatalf("DeleteRepairInstance returned error: %v", err)
	}
}

func TestCreateRepairInstanceActivityBuildsNICoRequest(t *testing.T) {
	tests := []struct {
		name              string
		operatingSystemID string
		ipxeScript        string
		subnetID          string
		vpcPrefixID       string
	}{
		{name: "subnet", operatingSystemID: "os-1", subnetID: "subnet-1"},
		{name: "VPC prefix", operatingSystemID: "os-1", vpcPrefixID: "prefix-1"},
		{name: "iPXE script", ipxeScript: "#!ipxe\nboot", vpcPrefixID: "prefix-1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/machine/machine-1" {
					writeJSON(t, w, &Machine{ID: "machine-1"})
					return
				}
				if r.Method != http.MethodPost || r.URL.Path != "/v2/org/test/nico/instance" {
					t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read create body: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				var request RepairInstanceCreateRequest
				if err := json.Unmarshal(body, &request); err != nil {
					t.Errorf("decode create body: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if tt.operatingSystemID == "" && strings.Contains(string(body), "operatingSystemId") {
					t.Errorf("create body %s sends operatingSystemId with an iPXE script", body)
				}
				if request.Name != "maestro-repair-machine-1" ||
					request.TenantID != "tenant-1" ||
					request.VPCID != "vpc-1" ||
					request.MachineID != "machine-1" ||
					request.OperatingSystemID != tt.operatingSystemID ||
					request.IPXEScript != tt.ipxeScript ||
					len(request.Interfaces) != 1 ||
					request.Interfaces[0].SubnetID != tt.subnetID ||
					request.Interfaces[0].VPCPrefixID != tt.vpcPrefixID ||
					!request.AllowUnhealthyMachine {
					t.Errorf("create request = %#v", request)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.WriteHeader(http.StatusCreated)
				writeJSON(t, w, &Instance{ID: "instance-1", MachineID: "machine-1", VPCID: "vpc-1"})
			})
			activities := &activities{halls: []dataHallEntry{{cluster: "dh1", client: client}}}

			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestActivityEnvironment()
			env.RegisterActivity(activities.CreateRepairInstanceActivity)
			encoded, err := env.ExecuteActivity(activities.CreateRepairInstanceActivity, CreateRepairInstanceArgs{
				MachineID:         "machine-1",
				TenantID:          "tenant-1",
				VPCID:             "vpc-1",
				OperatingSystemID: tt.operatingSystemID,
				IPXEScript:        tt.ipxeScript,
				SubnetID:          tt.subnetID,
				VPCPrefixID:       tt.vpcPrefixID,
				DataHall:          "dh1",
			})
			if err != nil {
				t.Fatalf("ExecuteActivity returned error: %v", err)
			}
			var result CreateRepairInstanceResult
			if err := encoded.Get(&result); err != nil {
				t.Fatalf("decode activity result: %v", err)
			}
			if !result.Success || result.Instance == nil || result.Instance.VPCID != "vpc-1" {
				t.Fatalf("unexpected result: %#v", result)
			}
		})
	}
}

func TestCreateRepairInstanceActivityReusesMatchingInstance(t *testing.T) {
	existing := matchingRepairInstanceFixture()
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/machine/machine-1" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		writeJSON(t, w, &Machine{ID: "machine-1", Instance: existing})
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", client: client}}}

	result := executeCreateRepairInstanceActivity(t, activities)
	if !result.Success || result.Instance == nil || result.Instance.ID != existing.ID {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestCreateRepairInstanceActivityReconcilesUncertainCreate(t *testing.T) {
	getCount := 0
	existing := matchingRepairInstanceFixture()
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/machine/machine-1":
			getCount++
			machine := &Machine{ID: "machine-1"}
			if getCount > 1 {
				machine.Instance = existing
			}
			writeJSON(t, w, machine)
		case r.Method == http.MethodPost && r.URL.Path == "/v2/org/test/nico/instance":
			w.WriteHeader(http.StatusConflict)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", client: client}}}

	result := executeCreateRepairInstanceActivity(t, activities)
	if !result.Success || result.Instance == nil || result.Instance.ID != existing.ID || getCount != 2 {
		t.Fatalf("unexpected result: %#v, GET count = %d", result, getCount)
	}
}

func executeCreateRepairInstanceActivity(t *testing.T, activities *activities) *CreateRepairInstanceResult {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.CreateRepairInstanceActivity)
	encoded, err := env.ExecuteActivity(activities.CreateRepairInstanceActivity, CreateRepairInstanceArgs{
		MachineID:         "machine-1",
		TenantID:          "tenant-1",
		VPCID:             "vpc-1",
		OperatingSystemID: "os-1",
		SubnetID:          "subnet-1",
		DataHall:          "dh1",
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result CreateRepairInstanceResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	return &result
}

func matchingRepairInstanceFixture() *Instance {
	return &Instance{
		ID:                "instance-1",
		Name:              "maestro-repair-machine-1",
		MachineID:         "machine-1",
		TenantID:          "tenant-1",
		VPCID:             "vpc-1",
		OperatingSystemID: "os-1",
		Interfaces:        []InstanceInterface{{SubnetID: "subnet-1"}},
	}
}

func TestValidateCreateRepairInstanceArgs(t *testing.T) {
	valid := CreateRepairInstanceArgs{
		MachineID:         "machine-1",
		TenantID:          "tenant-1",
		VPCID:             "vpc-1",
		OperatingSystemID: "os-1",
		SubnetID:          "subnet-1",
	}
	tests := []struct {
		name    string
		mutate  func(*CreateRepairInstanceArgs)
		wantErr string
	}{
		{name: "valid subnet"},
		{name: "valid VPC prefix", mutate: func(args *CreateRepairInstanceArgs) {
			args.SubnetID = ""
			args.VPCPrefixID = "prefix-1"
		}},
		{name: "missing machine", mutate: func(args *CreateRepairInstanceArgs) { args.MachineID = "" }, wantErr: "machine_id is required"},
		{name: "missing tenant", mutate: func(args *CreateRepairInstanceArgs) { args.TenantID = "" }, wantErr: "tenant_id is required"},
		{name: "missing VPC", mutate: func(args *CreateRepairInstanceArgs) { args.VPCID = "" }, wantErr: "vpc_id is required"},
		{name: "valid iPXE script", mutate: func(args *CreateRepairInstanceArgs) {
			args.OperatingSystemID = ""
			args.IPXEScript = "#!ipxe\nboot"
		}},
		{name: "missing boot source", mutate: func(args *CreateRepairInstanceArgs) { args.OperatingSystemID = "" }, wantErr: "exactly one of operating_system_id or ipxe_script is required"},
		{name: "both boot sources", mutate: func(args *CreateRepairInstanceArgs) { args.IPXEScript = "#!ipxe\nboot" }, wantErr: "exactly one of operating_system_id or ipxe_script is required"},
		{name: "missing network selector", mutate: func(args *CreateRepairInstanceArgs) { args.SubnetID = "" }, wantErr: "exactly one of subnet_id or vpc_prefix_id is required"},
		{name: "both network selectors", mutate: func(args *CreateRepairInstanceArgs) { args.VPCPrefixID = "prefix-1" }, wantErr: "exactly one of subnet_id or vpc_prefix_id is required"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := valid
			if tt.mutate != nil {
				tt.mutate(&args)
			}
			err := validateCreateRepairInstanceArgs(args)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("validateCreateRepairInstanceArgs returned error: %v", err)
				}
				return
			}
			if err == nil || err.Error() != tt.wantErr {
				t.Fatalf("validateCreateRepairInstanceArgs error = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestCreateRepairInstanceActivityRejectsInvalidArgsWithoutRetry(t *testing.T) {
	_, err := (&activities{}).CreateRepairInstanceActivity(context.Background(), CreateRepairInstanceArgs{})
	assertNonRetryableInvalidArgument(t, err, "machine_id is required")
}

func TestSetRepairOutcomeLabelsActivityPreservesExistingLabels(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/machine/machine-1":
			writeJSON(t, w, &Machine{ID: "machine-1", Labels: map[string]string{"inventory": "preserve", "repair_status": "Running"}})
		case r.Method == http.MethodPatch && r.URL.Path == "/v2/org/test/nico/machine/machine-1":
			var request MachineLabelsUpdateRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode labels body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if len(request.Labels) != 2 || request.Labels["inventory"] != "preserve" || request.Labels["repair_status"] != "Completed" {
				t.Errorf("labels request = %#v", request)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			writeJSON(t, w, &Machine{ID: "machine-1", Labels: request.Labels})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", client: client}}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.SetRepairOutcomeLabelsActivity)
	encoded, err := env.ExecuteActivity(activities.SetRepairOutcomeLabelsActivity, SetRepairOutcomeLabelsArgs{
		MachineID: "machine-1",
		Labels:    map[string]string{"repair_status": "Completed"},
		DataHall:  "dh1",
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result UpdateMachineResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.Machine == nil || result.Machine.Labels["inventory"] != "preserve" || result.Machine.Labels["repair_status"] != "Completed" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestSetRepairOutcomeLabelsActivityValidatesArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    SetRepairOutcomeLabelsArgs
		wantErr string
	}{
		{name: "missing machine", args: SetRepairOutcomeLabelsArgs{Labels: map[string]string{"repair_status": "Completed"}}, wantErr: "machine_id is required"},
		{name: "missing labels", args: SetRepairOutcomeLabelsArgs{MachineID: "machine-1"}, wantErr: "labels are required"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := (&activities{}).SetRepairOutcomeLabelsActivity(context.Background(), tt.args)
			assertNonRetryableInvalidArgument(t, err, tt.wantErr)
		})
	}
}

func TestReleaseRepairInstanceActivity(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/instance/instance-1":
			writeJSON(t, w, &Instance{ID: "instance-1"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v2/org/test/nico/instance/instance-1":
			var request RepairInstanceDeleteRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode delete body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if !request.IsRepairTenant {
				t.Error("IsRepairTenant = false, want true")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", client: client}}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.ReleaseRepairInstanceActivity)
	encoded, err := env.ExecuteActivity(activities.ReleaseRepairInstanceActivity, ReleaseRepairInstanceArgs{InstanceID: "instance-1", DataHall: "dh1"})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result ReleaseRepairInstanceResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.Cluster != "dh1" || result.InstanceID != "instance-1" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestReleaseRepairInstanceActivityRejectsMissingInstanceID(t *testing.T) {
	_, err := (&activities{}).ReleaseRepairInstanceActivity(context.Background(), ReleaseRepairInstanceArgs{})
	assertNonRetryableInvalidArgument(t, err, "instance_id is required")
}

func TestReleaseRepairInstanceActivityRejectsUnknownDataHall(t *testing.T) {
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1"}}}
	_, err := activities.ReleaseRepairInstanceActivity(context.Background(), ReleaseRepairInstanceArgs{
		InstanceID: "instance-1",
		DataHall:   "unknown",
	})
	assertNonRetryableNICoError(t, err, `unknown data hall "unknown"`)
}

func TestReleaseRepairInstanceActivityTreatsAbsentInstanceAsSuccess(t *testing.T) {
	tests := []struct {
		name           string
		presentOnRead  bool
		deleteExpected bool
	}{
		{name: "absent before delete"},
		{name: "removed concurrently", presentOnRead: true, deleteExpected: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deleteCalled := false
			client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/instance/instance-1":
					if tt.presentOnRead {
						writeJSON(t, w, &Instance{ID: "instance-1"})
						return
					}
					w.WriteHeader(http.StatusNotFound)
				case r.Method == http.MethodDelete && r.URL.Path == "/v2/org/test/nico/instance/instance-1":
					deleteCalled = true
					w.WriteHeader(http.StatusNotFound)
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			})
			activities := &activities{halls: []dataHallEntry{{cluster: "dh1", client: client}}}

			result, err := activities.ReleaseRepairInstanceActivity(context.Background(), ReleaseRepairInstanceArgs{InstanceID: "instance-1", DataHall: "dh1"})
			if err != nil || result == nil || !result.Success || result.InstanceID != "instance-1" {
				t.Fatalf("result = %#v, error = %v", result, err)
			}
			if deleteCalled != tt.deleteExpected {
				t.Fatalf("delete called = %v, want %v", deleteCalled, tt.deleteExpected)
			}
		})
	}
}

func assertNonRetryableInvalidArgument(t *testing.T, err error, wantMessage string) {
	t.Helper()
	var applicationError *temporal.ApplicationError
	if !errors.As(err, &applicationError) {
		t.Fatalf("error = %T, want ApplicationError", err)
	}
	if !applicationError.NonRetryable() || applicationError.Type() != invalidRepairArgumentErrorType || !strings.Contains(applicationError.Error(), wantMessage) {
		t.Fatalf("error = %#v, want non-retryable %s error %q", applicationError, invalidRepairArgumentErrorType, wantMessage)
	}
}

func TestClientLookupMethodRejectsEmptyResponse(t *testing.T) {
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/org/test/nico/vpc/vpc-1" {
			t.Errorf("path = %q, want /v2/org/test/nico/vpc/vpc-1", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	if _, err := c.GetVPC(context.Background(), "vpc-1"); err == nil {
		t.Fatal("GetVPC returned nil error for empty response body")
	}
}

func TestClientListVPCsBuildsFilters(t *testing.T) {
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/org/test/nico/vpc" {
			t.Errorf("path = %q, want /v2/org/test/nico/vpc", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		query := r.URL.Query()
		wantQueryValues(t, query, map[string]string{
			"siteId":     "site-1",
			"status":     "Ready",
			"query":      "break-fix",
			"pageSize":   "100",
			"pageNumber": "1",
		})
		if got := query["includeRelation"]; len(got) != 2 || got[0] != "Site" || got[1] != "Tenant" {
			t.Fatalf("includeRelation = %v, want [Site Tenant]", got)
		}
		writeJSON(t, w, []*VPC{{
			ID:     "repair-vpc",
			Name:   "break-fix",
			SiteID: "site-1",
			Status: "Ready",
		}})
	})

	vpcs, err := c.ListVPCs(context.Background(), VPCFilter{
		SiteID:           "site-1",
		Query:            "break-fix",
		Status:           "Ready",
		IncludeRelations: []string{"Site", "Tenant"},
	})
	if err != nil {
		t.Fatalf("ListVPCs returned error: %v", err)
	}
	if len(vpcs) != 1 || vpcs[0].ID != "repair-vpc" {
		t.Fatalf("unexpected VPCs: %#v", vpcs)
	}
}

func TestClientCreateVPC(t *testing.T) {
	request := VPCCreateRequest{
		ID:          "497f6eca-6276-4993-bfeb-53cbbbba6f08",
		Name:        "maestro-break-fix",
		SiteID:      "72771e6a-6f5e-4de4-a5b9-1266c4197811",
		Description: "Maestro break-fix VPC",
		Labels:      map[string]string{"managed-by": "maestro", "purpose": "break-fix"},
	}
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v2/org/test/nico/vpc" {
			t.Errorf("request = %s %s, want POST /v2/org/test/nico/vpc", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", got)
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		var got VPCCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if got.ID != request.ID || got.Name != request.Name || got.SiteID != request.SiteID ||
			got.Description != request.Description || got.Labels["managed-by"] != "maestro" || got.Labels["purpose"] != "break-fix" {
			t.Errorf("request body = %#v, want %#v", got, request)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, &VPC{
			ID:          request.ID,
			Name:        request.Name,
			Description: request.Description,
			SiteID:      request.SiteID,
			TenantID:    "34f5c98e-f430-457b-a812-92637d0c6fd0",
			Status:      "Pending",
			Labels:      request.Labels,
		})
	})

	created, err := c.CreateVPC(context.Background(), request)
	if err != nil {
		t.Fatalf("CreateVPC returned error: %v", err)
	}
	if created.ID != request.ID || created.SiteID != request.SiteID || created.Status != "Pending" {
		t.Fatalf("CreateVPC returned %#v", created)
	}
}

func TestClientCreateVPCValidatesRequest(t *testing.T) {
	valid := VPCCreateRequest{
		ID:     "497f6eca-6276-4993-bfeb-53cbbbba6f08",
		Name:   "maestro-break-fix",
		SiteID: "72771e6a-6f5e-4de4-a5b9-1266c4197811",
	}
	tests := []struct {
		name     string
		mutate   func(*VPCCreateRequest)
		wantText string
	}{
		{name: "short name", mutate: func(r *VPCCreateRequest) { r.Name = "x" }, wantText: "name"},
		{name: "invalid site ID", mutate: func(r *VPCCreateRequest) { r.SiteID = "site-1" }, wantText: "site_id"},
		{name: "invalid caller ID", mutate: func(r *VPCCreateRequest) { r.ID = "vpc-1" }, wantText: "id"},
		{name: "too many labels", mutate: func(r *VPCCreateRequest) {
			r.Labels = map[string]string{
				"1": "1", "2": "2", "3": "3", "4": "4", "5": "5", "6": "6",
				"7": "7", "8": "8", "9": "9", "10": "10", "11": "11",
			}
		}, wantText: "labels"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := valid
			tt.mutate(&request)
			c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
				t.Fatalf("unexpected API request: %s %s", r.Method, r.URL.Path)
			})
			_, err := c.CreateVPC(context.Background(), request)
			if err == nil || !strings.Contains(err.Error(), tt.wantText) {
				t.Fatalf("CreateVPC error = %v, want text %q", err, tt.wantText)
			}
		})
	}
}

func TestClientCreateVPCReturnsConflictError(t *testing.T) {
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		fmt.Fprint(w, `{"message":"VPC already exists"}`)
	})

	_, err := c.CreateVPC(context.Background(), VPCCreateRequest{
		ID:     "497f6eca-6276-4993-bfeb-53cbbbba6f08",
		Name:   "maestro-break-fix",
		SiteID: "72771e6a-6f5e-4de4-a5b9-1266c4197811",
	})
	var conflict *conflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("CreateVPC error = %v, want conflictError", err)
	}
}

func TestClientCreateVPCReturnsAPIError(t *testing.T) {
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"message":"workflow unavailable"}`)
	})

	_, err := c.CreateVPC(context.Background(), VPCCreateRequest{
		Name:   "maestro-break-fix",
		SiteID: "72771e6a-6f5e-4de4-a5b9-1266c4197811",
	})
	if err == nil || !strings.Contains(err.Error(), "status 500") {
		t.Fatalf("CreateVPC error = %v, want status 500", err)
	}
}

func TestClientVPCPeeringMethods(t *testing.T) {
	isMultiTenant := true
	c := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			var createRequest VPCPeeringCreateRequest
			if err := json.NewDecoder(r.Body).Decode(&createRequest); err != nil {
				t.Errorf("decode create body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if createRequest.VPC1ID != "repair-vpc" || createRequest.VPC2ID != "tenant-vpc" || createRequest.SiteID != "site-1" {
				t.Errorf("create request = %#v", createRequest)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			writeJSON(t, w, &VPCPeering{ID: "peering-1", VPC1ID: "repair-vpc", VPC2ID: "tenant-vpc", SiteID: "site-1", Status: "Ready", IsMultiTenant: true})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			query := r.URL.Query()
			wantQueryValues(t, query, map[string]string{
				"siteId":        "site-1",
				"isMultiTenant": "true",
				"pageSize":      "25",
				"pageNumber":    "3",
			})
			if got := query.Get("includeRelation"); got != "Vpc1" {
				t.Fatalf("includeRelation = %q, want Vpc1", got)
			}
			writeJSON(t, w, []*VPCPeering{{ID: "peering-1", Status: "Ready"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering/peering-1":
			writeJSON(t, w, &VPCPeering{ID: "peering-1", Status: "Ready"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v2/org/test/nico/vpc-peering/peering-1":
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})

	created, err := c.CreateVPCPeering(context.Background(), VPCPeeringCreateRequest{
		VPC1ID: "repair-vpc",
		VPC2ID: "tenant-vpc",
		SiteID: "site-1",
	})
	if err != nil {
		t.Fatalf("CreateVPCPeering returned error: %v", err)
	}
	if created.ID != "peering-1" || !created.IsMultiTenant {
		t.Fatalf("created peering = %#v", created)
	}

	peerings, err := c.ListVPCPeerings(context.Background(), VPCPeeringFilter{
		SiteID:           "site-1",
		IsMultiTenant:    &isMultiTenant,
		IncludeRelations: []string{"Vpc1"},
		PageNumber:       3,
		PageSize:         25,
	})
	if err != nil {
		t.Fatalf("ListVPCPeerings returned error: %v", err)
	}
	if len(peerings) != 1 || peerings[0].ID != "peering-1" {
		t.Fatalf("unexpected peerings: %#v", peerings)
	}

	peering, err := c.GetVPCPeering(context.Background(), "peering-1")
	if err != nil {
		t.Fatalf("GetVPCPeering returned error: %v", err)
	}
	if peering.Status != "Ready" {
		t.Fatalf("peering status = %q, want Ready", peering.Status)
	}

	if err := c.DeleteVPCPeering(context.Background(), "peering-1"); err != nil {
		t.Fatalf("DeleteVPCPeering returned error: %v", err)
	}
}

func writeJSON(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Fatalf("encode response: %v", err)
	}
}

func wantQueryValues(t *testing.T, query map[string][]string, want map[string]string) {
	t.Helper()
	for key, value := range want {
		if got := query[key]; len(got) != 1 || got[0] != value {
			t.Fatalf("%s = %v, want [%s]", key, got, value)
		}
	}
}

// --- Starlark Attrs coverage ---

func TestMachineAttrs_Keys(t *testing.T) {
	m := &Machine{ID: "abc", Hostname: "host1", Status: "Ready"}
	attrs := m.Attrs()
	required := []string{"id", "hostname", "status", "data_hall", "site_id", "alerts", "capabilities"}
	for _, k := range required {
		if _, ok := attrs[k]; !ok {
			t.Errorf("Machine.Attrs() missing key %q", k)
		}
	}
}

func TestGetMachineResultAttrs_Keys(t *testing.T) {
	r := &GetMachineResult{Success: true, Cluster: "dh1"}
	attrs := r.Attrs()
	required := []string{"success", "error", "cluster", "machine"}
	for _, k := range required {
		if _, ok := attrs[k]; !ok {
			t.Errorf("GetMachineResult.Attrs() missing key %q", k)
		}
	}
}

func TestListMachinesResultAttrs_Keys(t *testing.T) {
	r := &ListMachinesResult{Success: true, Count: 0}
	attrs := r.Attrs()
	required := []string{"success", "machines", "count"}
	for _, k := range required {
		if _, ok := attrs[k]; !ok {
			t.Errorf("ListMachinesResult.Attrs() missing key %q", k)
		}
	}
}

// --- health override mapping tests ---

func TestTemplateToSource_HostUpdate(t *testing.T) {
	src, err := templateToSource("host-update")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if src != "overrides.host-update" {
		t.Fatalf("expected 'overrides.host-update', got %q", src)
	}
}

func TestTemplateToSource_Unknown(t *testing.T) {
	_, err := templateToSource("bogus")
	if err == nil {
		t.Fatal("expected error for unknown template")
	}
}

func TestBuildHealthOverrideREST_HostUpdate(t *testing.T) {
	request, err := buildHealthOverrideREST("host-update")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if request.Source != "overrides.host-update" || request.Mode != "Merge" {
		t.Fatalf("expected host-update source in Merge mode, got %q/%q", request.Source, request.Mode)
	}
	if len(request.Alerts) != 1 || request.Alerts[0].ID != "HostUpdateInProgress" {
		t.Fatalf("expected one HostUpdateInProgress alert, got %#v", request.Alerts)
	}
	if !slices.Contains(request.Alerts[0].Classifications, "PreventAllocations") {
		t.Fatalf("expected PreventAllocations classification, got %v", request.Alerts[0].Classifications)
	}
}

func TestTemplateToSource_RequestRepair(t *testing.T) {
	src, err := templateToSource("request-repair")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if src != "repair-request" {
		t.Fatalf("expected 'repair-request', got %q", src)
	}
}

func TestBuildHealthOverrideREST_RequestRepair(t *testing.T) {
	request, err := buildHealthOverrideREST("request-repair")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if request.Source != "repair-request" || request.Mode != "Merge" {
		t.Fatalf("expected source 'repair-request' in Merge mode, got %q/%q", request.Source, request.Mode)
	}
	if len(request.Alerts) != 1 || request.Alerts[0].ID != "RequestRepair" {
		t.Fatalf("expected one RequestRepair alert, got %#v", request.Alerts)
	}
	if !slices.Contains(request.Alerts[0].Classifications, "PreventAllocations") {
		t.Fatalf("expected PreventAllocations classification, got %v", request.Alerts[0].Classifications)
	}
}

func TestBuildHealthOverrideREST_Unknown(t *testing.T) {
	_, err := buildHealthOverrideREST("bogus")
	if err == nil {
		t.Fatal("expected error for unknown template")
	}
}
