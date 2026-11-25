// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestNamespacesMatchConfiguredAPIs(t *testing.T) {
	withAdmin := func(cfg ModuleConfig) ModuleConfig {
		cfg.AdminGRPCAuthority = "nico.example.test"
		cfg.AdminClientCertPath = "/run/secrets/client.crt"
		cfg.AdminClientKeyPath = "/run/secrets/client.key"
		cfg.AdminRootCAPath = "/run/secrets/ca.crt"
		cfg.DataHalls[0].AdminGRPCAddr = "nico.example.test:443"
		return cfg
	}
	for _, test := range []struct {
		name       string
		config     ModuleConfig
		wantREST   bool
		wantGRPC   bool
		wantLegacy bool
	}{
		{name: "REST only", config: validConfig(), wantREST: true, wantLegacy: true},
		{name: "gRPC only", config: withAdmin(ModuleConfig{DataHalls: []DataHallConfig{{Cluster: "dh1"}}}), wantGRPC: true, wantLegacy: true},
		{name: "both", config: withAdmin(validConfig()), wantREST: true, wantGRPC: true, wantLegacy: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := workertest.NewRecordingWorker()
			module, err := NewModule(&test.config, w)
			if err != nil {
				t.Fatalf("NewModule() error = %v", err)
			}
			t.Cleanup(func() {
				if closeErr := module.Close(); closeErr != nil {
					t.Errorf("Close() error = %v", closeErr)
				}
			})
			dict := module.ToStarDict()
			_, hasREST := dict["rest"]
			_, hasGRPC := dict["grpc"]
			_, hasLegacy := dict["list_machines"]
			if hasREST != test.wantREST {
				t.Errorf("REST namespace = %t, want %t", hasREST, test.wantREST)
			}
			if hasGRPC != test.wantGRPC || hasLegacy != test.wantLegacy {
				t.Errorf("bindings: grpc = %t, legacy = %t; want %t, %t", hasGRPC, hasLegacy, test.wantGRPC, test.wantLegacy)
			}
			_, hasGRPCActivity := w.Activities["nico/grpc/version"]
			_, hasLegacyActivity := w.Activities["nico/list_machines"]
			if hasGRPCActivity != test.wantGRPC || hasLegacyActivity != test.wantLegacy {
				t.Errorf("activities: grpc = %t, legacy = %t; want %t, %t", hasGRPCActivity, hasLegacyActivity, test.wantGRPC, test.wantLegacy)
			}

			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", module)))
			encodedDocs, err := scriptrt.GenerateModuleDocs(rt, scriptrt.JSONDocGenerator())
			if err != nil {
				t.Fatalf("GenerateModuleDocs() error = %v", err)
			}
			var docs scriptrt.StarDocs
			if err := json.Unmarshal([]byte(encodedDocs), &docs); err != nil {
				t.Fatalf("decode module docs: %v", err)
			}
			var documentedGRPC, documentedGRPCConstant bool
			for _, doc := range docs {
				if doc.Name != "nico" {
					continue
				}
				for _, constant := range doc.Constants {
					if constant.Name == "grpc" && constant.Type == "nico.Module" {
						documentedGRPCConstant = true
					}
				}
				for _, typ := range doc.Types {
					if typ.Name != "nico.Module" {
						continue
					}
					for _, fn := range typ.Functions {
						if fn.Name == "find_machine_ids" {
							documentedGRPC = true
						}
					}
				}
			}
			if documentedGRPC != test.wantGRPC {
				t.Errorf("find_machine_ids documented under nico.Module = %t; want %t", documentedGRPC, test.wantGRPC)
			}
			if documentedGRPCConstant != test.wantGRPC {
				t.Errorf("nico.grpc documented as nico.Module = %t; want %t", documentedGRPCConstant, test.wantGRPC)
			}
		})
	}
}

func TestNewModuleDirectModeDoesNotRequireCallHomeDispatcher(t *testing.T) {
	cfg := validConfig()
	module, err := NewModule(&cfg, workertest.NewRecordingWorker())
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	t.Cleanup(func() {
		if closeErr := module.Close(); closeErr != nil {
			t.Errorf("Close() error = %v", closeErr)
		}
	})
}

func TestPowerREPLUsesRegisteredActivity(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
	}{
		{name: "success", status: http.StatusAccepted},
		{name: "forbidden", status: http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			w := workertest.NewRecordingWorker()
			mod, err := NewModule(&cfg, w)
			if err != nil {
				t.Fatalf("NewModule: %v", err)
			}
			t.Cleanup(func() {
				if err := mod.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
			var requests atomic.Int32
			mod.activities.halls[0].client = restClient(t, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != http.MethodPatch || r.URL.Path != "/v2/org/test/nico/machine/machine-1/power" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				var body MachinePowerControlRequest
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode power request: %v", err)
				}
				if body.Action != "On" || body.AcknowledgeAttachedInstance {
					t.Errorf("unexpected power request: %+v", body)
				}
				w.WriteHeader(tt.status)
				if tt.status == http.StatusForbidden {
					fmt.Fprint(w, `{"message":"request rejected"}`)
				}
			})

			power, ok := w.Activities["nico/power"]
			if !ok {
				t.Fatal("NewModule did not register nico/power")
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(power, activity.RegisterOptions{Name: "nico/power"})
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
				value, _, err := repl.Execute(`nico.power("dh1", "machine-1", "On").success`)
				if tt.status == http.StatusForbidden {
					if err == nil || !strings.Contains(err.Error(), "status 403") {
						return fmt.Errorf("power error = %v, want REST status 403", err)
					}
				} else if err != nil {
					return err
				} else if value.String() != "True" {
					return fmt.Errorf("power success = %s, want True", value)
				}
				value, _, err = repl.Execute("1 + 1")
				if err != nil {
					return fmt.Errorf("subsequent REPL expression: %w", err)
				}
				if value.String() != "2" {
					return fmt.Errorf("subsequent REPL expression = %s, want 2", value)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if got := requests.Load(); got != 1 {
				t.Errorf("REST requests = %d, want 1", got)
			}
		})
	}
}
