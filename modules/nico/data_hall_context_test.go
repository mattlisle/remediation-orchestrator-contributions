// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"fmt"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestDataHallContextsReturnsDetachedSnapshots(t *testing.T) {
	cfg := mixedDataHallConfig()
	mod := &Module{config: &cfg}
	halls := mod.DataHallContexts()
	halls[0].Name = "changed"
	halls[0].GRPCEnabled = false

	fresh := mod.DataHallContexts()
	if fresh[0].Name != "grpc-only" || !fresh[0].GRPCEnabled {
		t.Fatalf("mutating a snapshot changed subsequent discovery: %+v", fresh[0])
	}
}

func TestMixedDataHallAPIs(t *testing.T) {
	cfg := mixedDataHallConfig()
	mod, err := NewModule(&cfg, workertest.NewRecordingWorker())
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	t.Cleanup(func() { _ = mod.Close() })
	for i, want := range []struct{ rest, grpc bool }{{false, true}, {true, false}, {true, true}} {
		hall := mod.activities.halls[i]
		if (hall.client != nil) != want.rest || (hall.admin != nil) != want.grpc {
			t.Errorf("%s clients: REST=%t gRPC=%t, want REST=%t gRPC=%t", hall.cluster,
				hall.client != nil, hall.admin != nil, want.rest, want.grpc)
		}
	}
	for _, name := range []string{"rest", "grpc"} {
		if _, ok := mod.ToStarDict()[name]; !ok {
			t.Errorf("mixed deployment has no %s namespace", name)
		}
	}
	first, second := mod.activities.halls[1].client, mod.activities.halls[2].client
	if first.tokens == nil || first.tokens != second.tokens {
		t.Fatal("direct REST halls must share one token source")
	}
}

func TestValidateDataHallAPIs(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*ModuleConfig)
		want   string
	}{
		{
			name: "no API",
			mutate: func(cfg *ModuleConfig) {
				cfg.DataHalls[0].AdminGRPCAddr = ""
			},
			want: "data_halls[0]: at least one NICo REST or gRPC route is required",
		},
		{
			name: "gRPC endpoint without certificate",
			mutate: func(cfg *ModuleConfig) {
				cfg.AdminClientCertPath = ""
			},
			want: "admin_client_cert_path",
		},
		{
			name: "REST still requires credentials in mixed deployment",
			mutate: func(cfg *ModuleConfig) {
				cfg.ClientSecret = ""
			},
			want: "client_secret or client_secret_path is required",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := mixedDataHallConfig()
			test.mutate(&cfg)
			if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Validate = %v, want %q", err, test.want)
			}
		})
	}
}

func TestDataHallContextsWorkflowAndREPL(t *testing.T) {
	for _, mode := range []string{"workflow", "REPL"} {
		t.Run(mode, func(t *testing.T) {
			cfg := mixedDataHallConfig()
			mod, err := NewModule(&cfg, workertest.NewRecordingWorker())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = mod.Close() })
			const check = `
halls = nico.get_data_hall_contexts()
[h.name for h in halls] == ["grpc-only", "rest-only", "both"] or fail("names")
[h.rest_enabled for h in halls] == [False, True, True] or fail("REST")
[h.grpc_enabled for h in halls] == [True, False, True] or fail("gRPC")
[h.preferred_api for h in halls] == ["grpc", "rest", "rest"] or fail("preference")
halls[0].site_id == "site-a" or fail("site")
hasattr(halls[0], "client_secret") == False or fail("credentials exposed")
`
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			// No registered activities: context discovery must not contact NICo.
			if mode == "workflow" {
				if err := runDataHallContextScript(t, mod, env, check); err != nil {
					t.Fatal(err)
				}
				return
			}
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
				if _, _, err := repl.Execute(check); err != nil {
					return err
				}
				for _, field := range []string{"name", "site_id", "rest_enabled", "grpc_enabled", "preferred_api"} {
					if _, _, err := repl.Execute("halls[0]." + field + " = None"); err == nil {
						return fmt.Errorf("context field %s is mutable", field)
					}
				}
				if _, _, err := repl.Execute("halls.append(None)"); err != nil {
					return err
				}
				_, _, err := repl.Execute(check)
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAgentDataHallContexts(t *testing.T) {
	cfg := ModuleConfig{
		AgentClientCertPath: "/run/agent/client.crt",
		AgentClientKeyPath:  "/run/agent/client.key",
		AgentRootCAPath:     "/run/agent/ca.crt",
		DataHalls: []DataHallConfig{
			{Cluster: "rest-agent", AgentRESTURL: "https://agent.example.test", AgentTLSServerName: "agent.example.test"},
			{Cluster: "grpc-agent", AgentGRPCAddr: "agent.example.test:9443", AgentTLSServerName: "agent.example.test"},
			{Cluster: "call-home", AgentCallHome: true, SiteID: "site-c"},
		},
	}
	mod, err := NewModule(&cfg, workertest.NewRecordingWorker(), WithCallHomeBindingsOnly())
	if err != nil {
		t.Fatalf("Agent-only configuration without SSA credentials: %v", err)
	}
	t.Cleanup(func() { _ = mod.Close() })
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	if err := runDataHallContextScript(t, mod, env, `
halls = nico.get_data_hall_contexts()
[h.rest_enabled for h in halls] == [True, False, True] or fail("REST")
[h.grpc_enabled for h in halls] == [False, True, True] or fail("gRPC")
[h.preferred_api for h in halls] == ["rest", "grpc", "rest"] or fail("preference")
`); err != nil {
		t.Fatal(err)
	}
}

func TestDataHallContextsReplayAfterConfigurationChanges(t *testing.T) {
	const workflowName = "nico-context-replay"
	cfg := mixedDataHallConfig()
	mod, err := NewModule(&cfg, workertest.NewRecordingWorker())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mod.Close() })
	// The current worker no longer has any of the originally observed routes.
	mod.config = &ModuleConfig{}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
		_, _, err := repl.Execute(`
halls = nico.get_data_hall_contexts()
len(halls) == 1 or fail("lost original hall")
halls[0].name == "original" or fail("name changed")
halls[0].preferred_api == "rest" or fail("transport changed")
halls[0].grpc_enabled or fail("lost gRPC capability")
`)
		return err
	}, workflow.RegisterOptions{Name: workflowName})
	events := []*historypb.HistoryEvent{nicoReplayStart(workflowName)}
	events = append(events, nicoWorkflowTask(2, 3, 4)...)
	events = append(events, nicoSideEffectMarker(t, 4, []*DataHallContext{{Name: "original", RESTEnabled: true, GRPCEnabled: true}}),
		&historypb.HistoryEvent{
			EventId: 6, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: 4}},
		})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), &historypb.History{Events: events}); err != nil {
		t.Fatalf("replay after configuration changes: %v", err)
	}
}

func mixedDataHallConfig() ModuleConfig {
	cfg := validConfig()
	cfg.AdminGRPCAuthority = "nico.example.test"
	cfg.AdminClientCertPath = "/run/client.crt"
	cfg.AdminClientKeyPath = "/run/client.key"
	cfg.AdminRootCAPath = "/run/ca.crt"
	cfg.DataHalls = []DataHallConfig{
		{Cluster: "grpc-only", SiteID: "site-a", AdminGRPCAddr: "grpc.example.test:443"},
		{Cluster: "rest-only", RESTBaseURL: "https://rest.example.test"},
		{Cluster: "both", RESTBaseURL: "https://both.example.test", AdminGRPCAddr: "both.example.test:443"},
	}
	return cfg
}

func runDataHallContextScript(t *testing.T, mod *Module, env *testsuite.TestWorkflowEnvironment, source string) error {
	t.Helper()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	script := "def main():\n    " + strings.ReplaceAll(strings.TrimSpace(source), "\n", "\n    ") + "\n"
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		session, err := rt.LoadScript(&scriptrt.Script{Name: "contexts.star", Contents: script}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return err
		}
		main, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		_, err = session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	return env.GetWorkflowError()
}
