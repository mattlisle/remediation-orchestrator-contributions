// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package firebird

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	temporalactivity "go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestGetMaintenanceEntrypointFunctionPropagatesInvalidOptions(t *testing.T) {
	t.Parallel()
	entrypoint := scriptrt.NewTestEntrypoint(
		"repair",
		EntrypointTypeOnMaintenanceEvent,
		uuid.Nil,
		"test.star",
	)
	for _, key := range []string{"event_filter_fn", "exclude_event_fn"} {
		key := key
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			_, err := getMaintenanceEntrypointFunction(entrypoint, key)
			if err == nil {
				t.Fatal("getMaintenanceEntrypointFunction() error = nil, want an error")
			}
			for _, want := range []string{key, entrypoint.Name(), "couldn't find opt"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("getMaintenanceEntrypointFunction() error = %q, want it to contain %q", err, want)
				}
			}
		})
	}
}

func TestMaintenanceWorkflowIDIncludesScriptAndBMIdentity(t *testing.T) {
	t.Parallel()
	const (
		callbackName = "repair"
		bmID         = "bm.01KNCC5V32EP9N06MESYWWXB4R"
	)
	first := maintenanceWorkflowID("first.star", callbackName, bmID)
	second := maintenanceWorkflowID("second.star", callbackName, bmID)
	if first == second {
		t.Fatalf("workflow IDs collide across scripts: %q", first)
	}
	const want = "on_firebird_maintenance_event_first-repair-bm.01KNCC5V32EP9N06MESYWWXB4R"
	if first != want {
		t.Fatalf("maintenanceWorkflowID() = %q, want %q", first, want)
	}
}

func TestMaintenanceEventsByBMSelectsOneStableEventPerBM(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, time.September, 7, 10, 0, 0, 0, time.UTC)
	events := []*MaintenanceEvent{
		{ID: "maintenance.later", BMID: "bm.1", CreatedAt: base.Add(time.Minute)},
		{ID: "maintenance.other", BMID: "bm.2", CreatedAt: base},
		nil,
		{ID: "maintenance.first", BMID: "bm.1", CreatedAt: base},
		{ID: "maintenance.tie-break", BMID: "bm.2", CreatedAt: base},
	}

	grouped := maintenanceEventsByBM(events)
	got := make([]string, 0, len(grouped))
	for _, event := range grouped {
		got = append(got, event.ID)
	}
	want := []string{"maintenance.first", "maintenance.other"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("maintenanceEventsByBM() IDs = %v, want %v", got, want)
	}

	reversed := make([]*MaintenanceEvent, len(events))
	for index := range events {
		reversed[len(events)-1-index] = events[index]
	}
	reversedGrouped := maintenanceEventsByBM(reversed)
	selected := make(map[string]string, len(reversedGrouped))
	for _, event := range reversedGrouped {
		selected[event.BMID] = event.ID
	}
	if selected["bm.1"] != "maintenance.first" || selected["bm.2"] != "maintenance.other" {
		t.Fatalf("maintenanceEventsByBM() selection changed with input order: %v", selected)
	}
}

func TestMaintenancePollersPreserveCallbackPolicies(t *testing.T) {
	t.Parallel()
	const (
		listEventsActivity = "firebird-test/list-maintenance-events"
		listBMsActivity    = "firebird-test/list-tenant-bms"
	)
	base := time.Date(2026, time.September, 7, 10, 0, 0, 0, time.UTC)
	m := &module{config: ModuleConfig{HostnameTag: "hostname"}}
	m.listOpenMaintenanceEventsPageFn = temporalutil.NewExecuteActivityFunc[maintenanceEventsPageArgs, maintenanceEventsPageResult](
		"firebird-test", "list-maintenance-events", nil, temporalutil.DefaultFastTimeout,
	)
	m.getMaintenanceBMsFn = temporalutil.NewExecuteActivityFunc[maintenanceBMsArgs, listBMsResult](
		"firebird-test", "list-tenant-bms", nil, temporalutil.DefaultFastTimeout,
	)

	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
			m.Doc(),
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			m.StarTypes()...,
		)),
	)
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	m.rt = runtime
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def repair(event, bm):
    """Repair one BM.

    Args:
        event: firebird.MaintenanceEvent, The maintenance event.
        bm: firebird.BM, The affected BM.
    """
    return

repair_workflow = register_workflow(repair)
firebird.on_maintenance_event("repair", repair_workflow)
firebird.on_maintenance_event("repair_serialized", repair_workflow, serialize_by_bm=True, workflow_id_prefix="breakfix-workflow-", workflow_id_key="hostname")

def exclude_old(event, bm):
    """Exclude one maintenance event.

    Args:
        event: firebird.MaintenanceEvent, The maintenance event.
        bm: firebird.BM, The affected BM.
    """
    return event.id == "maintenance.old"

firebird.on_maintenance_event("repair_filtered", repair_workflow, exclude_event_fn=exclude_old, serialize_by_bm=True)
`})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}
	entrypoint, err := session.GetEntrypoint(EntrypointTypeOnMaintenanceEvent, "repair")
	if err != nil {
		t.Fatalf("GetEntrypoint() error = %v", err)
	}
	serializedEntrypoint, err := session.GetEntrypoint(EntrypointTypeOnMaintenanceEvent, "repair_serialized")
	if err != nil {
		t.Fatalf("GetEntrypoint() error = %v", err)
	}
	filteredEntrypoint, err := session.GetEntrypoint(EntrypointTypeOnMaintenanceEvent, "repair_filtered")
	if err != nil {
		t.Fatalf("GetEntrypoint() error = %v", err)
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args maintenanceEventsPageArgs) (*maintenanceEventsPageResult, error) {
			if args.PageToken == "" {
				return &maintenanceEventsPageResult{Events: []*MaintenanceEvent{
					{ID: "maintenance.new", BMID: "bm.1", Status: "ACTIVE", CreatedAt: base.Add(time.Minute)},
				}, NextPageToken: "next"}, nil
			}
			if args.PageToken != "next" {
				return nil, fmt.Errorf("unexpected page token %q", args.PageToken)
			}
			return &maintenanceEventsPageResult{Events: []*MaintenanceEvent{
				{ID: "maintenance.old", BMID: "bm.1", Status: "REQUESTED", CreatedAt: base},
				{ID: "maintenance.other", BMID: "bm.2", Status: "ACTIVE", CreatedAt: base},
			}}, nil
		},
		temporalactivity.RegisterOptions{Name: listEventsActivity},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args maintenanceBMsArgs) (*listBMsResult, error) {
			if !reflect.DeepEqual(args.BMIDs, []string{"bm.1", "bm.2"}) {
				return nil, fmt.Errorf("requested BM IDs = %v, want only affected BMs", args.BMIDs)
			}
			return &listBMsResult{BMs: []*BM{
				{ID: "bm.1", Tags: map[string]string{"hostname": "node-1"}},
				{ID: "bm.2", Tags: map[string]string{"hostname": "node-2"}},
			}}, nil
		},
		temporalactivity.RegisterOptions{Name: listBMsActivity},
	)

	requests := make(map[string]core.WorkflowExecutionRequest)
	policies := make(map[string]core.ExecuteWorkflowOptions)
	pollers := m.newMaintenanceEntrypointPollers(
		func(_ workflow.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
			if et != EntrypointTypeOnMaintenanceEvent {
				return nil, fmt.Errorf("queried entrypoint type %q, want existing maintenance registrations", et)
			}
			return []*scriptrt.Entrypoint{entrypoint, serializedEntrypoint, filteredEntrypoint}, nil
		},
		func(_ workflow.Context, req core.WorkflowExecutionRequest) (string, string, error) {
			if _, duplicate := requests[req.WorkflowID]; duplicate {
				return "", "", fmt.Errorf("callback dispatched twice: %s", req.WorkflowID)
			}
			requests[req.WorkflowID] = req
			var options core.ExecuteWorkflowOptions
			for _, apply := range req.Options {
				apply(&options)
			}
			policies[req.WorkflowID] = options
			return req.WorkflowID, "run", nil
		},
		"callbacks",
	)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		for _, poller := range pollers {
			if err := poller.Workflow()(ctx); err != nil {
				return err
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("maintenance pollers: %v", err)
	}
	if len(requests) != 7 {
		t.Fatalf("callbacks = %d, want three event callbacks and two per serialized entrypoint", len(requests))
	}
	for _, eventID := range []string{"maintenance.old", "maintenance.new", "maintenance.other"} {
		id := maintenanceWorkflowID("test.star", "repair", eventID)
		if _, ok := requests[id]; !ok || !policies[id].GlobalDedupe {
			t.Fatalf("event callback %q missing or not globally deduplicated", id)
		}
	}
	for _, bm := range []struct{ id, hostname, eventID string }{
		{"bm.1", "node-1", "maintenance.old"},
		{"bm.2", "node-2", "maintenance.other"},
	} {
		id := "breakfix-workflow-" + bm.hostname
		req, ok := requests[id]
		if !ok || policies[id].GlobalDedupe || policies[id].Hostname != bm.hostname {
			t.Fatalf("serialized callback %q missing or has wrong execution options: %+v", id, policies[id])
		}
		event := req.Args["event"].(*MaintenanceEvent)
		if event.ID != bm.eventID {
			t.Fatalf("serialized event = %q, want oldest eligible event %q", event.ID, bm.eventID)
		}
		filteredID := maintenanceWorkflowID("test.star", "repair_filtered", bm.id)
		filtered, ok := requests[filteredID]
		if !ok || policies[filteredID].GlobalDedupe {
			t.Fatalf("filtered serialized callback %q missing or globally deduplicated", filteredID)
		}
		filteredEvent := filtered.Args["event"].(*MaintenanceEvent)
		if filteredEvent.ID == "maintenance.old" {
			t.Fatal("serialized filter retained excluded maintenance.old event")
		}
	}
}

func TestMaintenancePollersSkipEmptyGroupsAndRejectInvalidOptions(t *testing.T) {
	t.Parallel()
	for _, invalid := range []bool{false, true} {
		t.Run(fmt.Sprintf("invalid=%t", invalid), func(t *testing.T) {
			var entries []*scriptrt.Entrypoint
			if invalid {
				entries = []*scriptrt.Entrypoint{scriptrt.NewTestEntrypoint("broken", EntrypointTypeOnMaintenanceEvent, uuid.Nil, "test.star")}
			}
			m := &module{}
			pollers := m.newMaintenanceEntrypointPollers(
				func(workflow.Context, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) { return entries, nil },
				func(workflow.Context, core.WorkflowExecutionRequest) (string, string, error) {
					return "", "", fmt.Errorf("unexpected dispatch")
				},
				"callbacks",
			)
			if len(pollers) != 2 || pollers[0].ScheduleSpec("callbacks").ID == pollers[1].ScheduleSpec("callbacks").ID {
				t.Fatal("expected two distinct maintenance poller schedules")
			}
			for _, poller := range pollers {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				env.ExecuteWorkflow(poller.Workflow())
				err := env.GetWorkflowError()
				if invalid {
					if err == nil || !strings.Contains(err.Error(), "serialize_by_bm") {
						t.Fatalf("invalid registration error = %v, want serialization option error", err)
					}
				} else if err != nil {
					t.Fatalf("empty group queried provider or failed: %v", err)
				}
			}
		})
	}
}

func TestSerializedMaintenanceWorkflowIdentityRejectsMissingHostname(t *testing.T) {
	t.Parallel()

	bm := &BM{ID: "bm.1", Tags: map[string]string{"hostname": "node-1"}}
	identity, err := serializedMaintenanceWorkflowIdentity(bm, "hostname", maintenanceWorkflowIDKeyHostname)
	if err != nil {
		t.Fatalf("serializedMaintenanceWorkflowIdentity() error = %v", err)
	}
	if identity != "node-1" {
		t.Fatalf("serializedMaintenanceWorkflowIdentity() = %q, want node-1", identity)
	}

	_, err = serializedMaintenanceWorkflowIdentity(bm, "canonical-hostname", maintenanceWorkflowIDKeyHostname)
	if err == nil || !strings.Contains(err.Error(), "has no hostname") {
		t.Fatalf("serializedMaintenanceWorkflowIdentity() error = %v, want missing hostname error", err)
	}
}

func TestOnMaintenanceEventRejectsAmbiguousSerializedWorkflowID(t *testing.T) {
	t.Parallel()

	m := &module{}
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
			m.Doc(),
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			m.StarTypes()...,
		)),
	)
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	_, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def repair(event, bm):
    """Repair one BM.

    Args:
        event: firebird.MaintenanceEvent, The maintenance event.
        bm: firebird.BM, The affected BM.
    """
    return

def custom_id(event, bm):
    return event.id

repair_workflow = register_workflow(repair, workflow_id=custom_id)
firebird.on_maintenance_event("repair", repair_workflow, serialize_by_bm=True)
`})
	if err == nil || !strings.Contains(err.Error(), "cannot combine serialize_by_bm with a workflow_id function") {
		t.Fatalf("LoadScript() error = %v, want ambiguous workflow ID rejection", err)
	}
}

func TestOnMaintenanceEventRejectsInvalidSerializedWorkflowIDKey(t *testing.T) {
	t.Parallel()

	m := &module{}
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
			m.Doc(),
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			m.StarTypes()...,
		)),
	)
	for _, test := range []struct {
		name     string
		options  string
		wantText string
	}{
		{
			name:     "key requires serialization",
			options:  `workflow_id_key="hostname"`,
			wantText: "requires serialize_by_bm when workflow_id_key is set",
		},
		{
			name:     "key must be supported",
			options:  `serialize_by_bm=True, workflow_id_key="event_id"`,
			wantText: `invalid workflow_id_key "event_id"`,
		},
	} {
		test := test
		t.Run(test.name, func(t *testing.T) {
			runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: fmt.Sprintf(`
def repair(event, bm):
    """Repair one BM.

    Args:
        event: firebird.MaintenanceEvent, The maintenance event.
        bm: firebird.BM, The affected BM.
    """
    return

repair_workflow = register_workflow(repair)
firebird.on_maintenance_event("repair", repair_workflow, %s)
`, test.options)})
			if err == nil || !strings.Contains(err.Error(), test.wantText) {
				t.Fatalf("LoadScript() error = %v, want it to contain %q", err, test.wantText)
			}
		})
	}
}

func TestOpenMaintenanceEventsRejectsRepeatedPageToken(t *testing.T) {
	t.Parallel()
	m := &module{listOpenMaintenanceEventsPageFn: temporalutil.NewExecuteActivityFunc[maintenanceEventsPageArgs, maintenanceEventsPageResult](
		"firebird-test", "list-open-page", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(context.Context, maintenanceEventsPageArgs) (*maintenanceEventsPageResult, error) {
		return &maintenanceEventsPageResult{NextPageToken: "repeated"}, nil
	}, temporalactivity.RegisterOptions{Name: "firebird-test/list-open-page"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := m.openMaintenanceEvents(ctx)
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "repeated page token") {
		t.Fatalf("workflow error = %v, want repeated page token", err)
	}
}

func TestWaitForMaintenanceEventIncludesRequested(t *testing.T) {
	t.Parallel()
	m := &module{listOpenMaintenanceEventsPageFn: temporalutil.NewExecuteActivityFunc[maintenanceEventsPageArgs, maintenanceEventsPageResult](
		"firebird-test", "list-open-page", nil, temporalutil.DefaultFastTimeout,
	)}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(context.Context, maintenanceEventsPageArgs) (*maintenanceEventsPageResult, error) {
		return &maintenanceEventsPageResult{Events: []*MaintenanceEvent{{ID: "maintenance.requested", BMID: "bm.1", Status: "REQUESTED"}}}, nil
	}, temporalactivity.RegisterOptions{Name: "firebird-test/list-open-page"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		result, err := m.waitForMaintenanceEventFilter(ctx, signalstore.SignalFilterArgs{Signals: []signalstore.Signal{
			{Metadata: map[string]any{"bm_id": "bm.1"}},
			{Metadata: map[string]any{"bm_id": "bm.2"}},
		}})
		if err != nil {
			return err
		}
		if len(result.Filtered) != 1 || len(result.Args) != 1 || result.Args[0].(*MaintenanceEvent).Status != "REQUESTED" {
			return fmt.Errorf("requested maintenance did not wake the matching waiter: %+v", result)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestOnMaintenanceEventOnlyRegistersOutsideWorkflow(t *testing.T) {
	t.Parallel()
	m := &module{}
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(m.Doc(), m.ToStarDict, m.StarTypes()...)),
	))
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def repair(event, bm):
    """Repair one BM.

    Args:
        event: firebird.MaintenanceEvent, The maintenance event.
        bm: firebird.BM, The affected BM.
    """
    return

repair_workflow = register_workflow(repair)
firebird.on_maintenance_event("repair", repair_workflow)

def register_during_workflow():
    firebird.on_maintenance_event("late", repair_workflow)
`})
	if err != nil {
		t.Fatal(err)
	}
	if _, entrypointErr := session.GetEntrypoint(EntrypointTypeOnMaintenanceEvent, "repair"); entrypointErr != nil {
		t.Fatalf("load-time registration failed: %v", entrypointErr)
	}
	fn, err := session.GetGlobal("register_during_workflow")
	if err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, executeErr := session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return executeErr
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "cannot call firebird.on_maintenance_event from a temporal workflow") {
		t.Fatalf("workflow-time registration error = %v", err)
	}
	if _, err := session.GetEntrypoint(EntrypointTypeOnMaintenanceEvent, "late"); err == nil {
		t.Fatal("workflow-time call registered an entrypoint before returning an error")
	}
}
