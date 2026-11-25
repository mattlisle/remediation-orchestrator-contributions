// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nexus"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const ordinaryProbeSchedule = "scheduleprobe/noop"

type scheduleProbeConfig struct{}

func (*scheduleProbeConfig) Validate() error { return nil }

type ordinaryScheduleProbe struct{ scriptrt.Module }

func (*ordinaryScheduleProbe) ScheduleSpecs(queue string) []client.ScheduleOptions {
	return []client.ScheduleOptions{{
		ID:     ordinaryProbeSchedule,
		Spec:   client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: time.Hour}}},
		Action: &client.ScheduleWorkflowAction{Workflow: ordinaryProbeSchedule, TaskQueue: queue},
	}}
}

func init() {
	// This provider deliberately does not opt into the default-tenant fallback.
	modules.RegisterConstruct("scheduleprobe", func(_ *scheduleProbeConfig, _ *modules.Loader, _ modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		w.RegisterWorkflow(ordinaryProbeSchedule, func(workflow.Context) error { return nil })
		return &ordinaryScheduleProbe{Module: scriptrt.ModuleFunc("scheduleprobe", func() scriptrt.StarDict {
			return scriptrt.StarDict{}
		})}, nil
	})
}

func syncTestModuleSchedules(t *testing.T, ctx context.Context, env *TestEnvironment, wantError string) {
	t.Helper()
	run, err := workflowexec.Global().Execute(ctx, env.TemporalService.GetClient(),
		workflowexec.GlobalStartRequest{Options: client.StartWorkflowOptions{TaskQueue: env.TemporalWorker.TaskQueue()}},
		"moduleloader/sync_module_schedules")
	if err != nil {
		t.Fatal(err)
	}
	var result moduleloader.SyncModuleSchedulesResults
	if err := run.Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if wantError == "" {
		if len(result.Errors) != 0 {
			t.Fatalf("schedule reconciliation errors: %v", result.Errors)
		}
	} else if len(result.Errors) != 1 || !strings.Contains(result.Errors[0], wantError) {
		t.Fatalf("schedule reconciliation errors=%v, want %q", result.Errors, wantError)
	}
}

func assertTestTenantSchedule(t *testing.T, ctx context.Context, env *TestEnvironment, tenantUUID, tenantID, logicalID string, exists bool) string {
	t.Helper()
	selected := tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)
	selected = tenantcontext.WithTenantIDInContext(selected, tenantID)
	id, err := env.TenantWorkflowExecutor.ResolveID(selected, workflowexec.LogicalID(logicalID))
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.TemporalService.GetClient().ScheduleClient().GetHandle(ctx, id).Describe(ctx)
	var missing *serviceerror.NotFound
	if exists && err != nil || !exists && !errors.As(err, &missing) {
		t.Fatalf("schedule %s exists=%t: %v", id, exists, err)
	}
	return id
}

func TestDefaultTenantDynamicNexusScheduleFallback(t *testing.T) {
	env := NewTestEnvironment(t, WithDynamicModuleLoading(), WithModuleConfig("scheduleprobe", ""))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	tc := env.TemporalService.GetClient()
	defaultUUID, defaultID := tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID
	named := env.CreateTestTenant("scheduled-probe")

	// No Nexus opt-in: default-tenant scheduling is unchanged. Named tenants
	// continue to honor ordinary ScheduleSpecs without the fallback.
	syncTestModuleSchedules(t, ctx, env, "")
	assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, nexuslifecycle.ScheduleID, false)
	assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, ordinaryProbeSchedule, false)
	assertTestTenantSchedule(t, ctx, env, named.String(), "scheduled-probe", ordinaryProbeSchedule, true)

	endpoint := serveNexus(t, env, "default-scheduled", func(w sdkworker.Worker) {
		if err := nexusdiscovery.RegisterService(w, "example", nexusrpc.NewSyncOperation("ping",
			func(context.Context, map[string]any, nexusrpc.StartOperationOptions) (map[string]any, error) {
				return map[string]any{"ok": true}, nil
			})); err != nil {
			t.Fatal(err)
		}
	})
	config := fmt.Sprintf("[modules.nexus]\nservices=[{endpoint=%q,name=\"example\"}]\n", endpoint)
	env.upsertTestTenantWithConfig(tenant.DefaultTenantUUID, defaultID, config)
	// Metadata-only module construction must never create Temporal schedules.
	if _, err := moduleloader.ConstructRuntimeFromTOML(env.logger, config, env.TenantWorkflowExecutor); err != nil {
		t.Fatal(err)
	}
	assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, nexuslifecycle.ScheduleID, false)
	syncTestModuleSchedules(t, ctx, env, "")
	id := assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, nexuslifecycle.ScheduleID, true)
	assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, ordinaryProbeSchedule, false)

	// Observe discovery directly: the harness helper would explicitly start
	// maintenance and mask a missing automatic schedule.
	if _, err := nexus.WaitForDiscovery(ctx, tc, nexusdiscovery.LookupRequest{Endpoint: endpoint, Service: "example"}); err != nil {
		t.Fatal(err)
	}
	// Repeated reconciliation preserves the same managed schedule.
	syncTestModuleSchedules(t, ctx, env, "")
	if got := assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, nexuslifecycle.ScheduleID, true); got != id {
		t.Fatalf("schedule changed: %s -> %s", id, got)
	}
	// Failed loading must preserve the managed schedule rather than treating
	// the incomplete desired set as an opt-out.
	env.upsertTestTenantWithConfig(tenant.DefaultTenantUUID, defaultID, "[modules.nexus]\nservices=123\n")
	syncTestModuleSchedules(t, ctx, env, "couldn't load dynamic modules")
	assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, nexuslifecycle.ScheduleID, true)
	// Removing Nexus removes the fallback schedule through ordinary cleanup.
	env.upsertTestTenantWithConfig(tenant.DefaultTenantUUID, defaultID, "")
	syncTestModuleSchedules(t, ctx, env, "")
	assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, nexuslifecycle.ScheduleID, false)
	assertTestTenantSchedule(t, ctx, env, defaultUUID, defaultID, ordinaryProbeSchedule, false)
	assertTestTenantSchedule(t, ctx, env, named.String(), "scheduled-probe", ordinaryProbeSchedule, true)
}

func TestDefaultTenantStaticSchedulesRemainUnchanged(t *testing.T) {
	env := NewTestEnvironment(t, WithModuleConfig("nexus", ""), WithModuleConfig("scheduleprobe", ""))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	syncTestModuleSchedules(t, ctx, env, "")
	for _, logicalID := range []string{nexuslifecycle.ScheduleID, ordinaryProbeSchedule} {
		assertTestTenantSchedule(t, ctx, env, tenant.DefaultTenantUUID.String(), tenant.DefaultTenantID, logicalID, true)
	}
}
