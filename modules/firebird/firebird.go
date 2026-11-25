// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package firebird

import (
	"context"
	"time"

	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	// EntrypointTypeOnMaintenanceEvent identifies Firebird maintenance callbacks.
	EntrypointTypeOnMaintenanceEvent scriptrt.EntrypointType = "on_firebird_maintenance_event"

	// KnowledgeGraphSyncWorkflowName is the registered Firebird graph-sync workflow.
	KnowledgeGraphSyncWorkflowName = "firebird/sync_knowledge_graph"
	// KnowledgeGraphSyncScheduleID is the stable Firebird graph-sync schedule ID.
	KnowledgeGraphSyncScheduleID = "firebird-sync-knowledge-graph"
)

var (
	readOnlyActivityRetry = temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		InitialInterval:    5 * time.Second,
		BackoffCoefficient: 2,
		MaximumInterval:    30 * time.Second,
		MaximumAttempts:    3,
	})
	singleAttemptActivity = temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1})
)

type module struct {
	rt     *scriptrt.Runtime
	config ModuleConfig
	kg     knowledge.Graph

	listBMsFn                       temporalutil.ExecuteActivityFunc[projectArgs, listBMsResult]
	listTenantBMsFn                 temporalutil.ExecuteActivityFunc[struct{}, listBMsResult]
	getBMFn                         temporalutil.ExecuteActivityFunc[getBMArgs, getBMResult]
	powerBMFn                       temporalutil.ExecuteActivityFunc[powerBMArgs, operationResult]
	getOperationFn                  temporalutil.ExecuteActivityFunc[operationArgs, operationResult]
	waitOperationFn                 temporalutil.ExecuteActivityFunc[waitOperationArgs, operationResult]
	listOpenMaintenanceEventsPageFn temporalutil.ExecuteActivityFunc[maintenanceEventsPageArgs, maintenanceEventsPageResult]
	getMaintenanceBMsFn             temporalutil.ExecuteActivityFunc[maintenanceBMsArgs, listBMsResult]
	listMaintenanceEventsFn         temporalutil.ExecuteActivityFunc[listMaintenanceEventsArgs, listMaintenanceEventsResult]
	getMaintenanceEventFn           temporalutil.ExecuteActivityFunc[maintenanceEventArgs, maintenanceEventResult]
	createMaintenanceEventFn        temporalutil.ExecuteActivityFunc[createMaintenanceEventArgs, maintenanceEventResult]
	ackMaintenanceEventFn           temporalutil.ExecuteActivityFunc[maintenanceEventArgs, maintenanceEventResult]
	ackMaintenanceEventsForBMFn     temporalutil.ExecuteActivityFunc[getBMArgs, maintenanceEventResult]
	syncKnowledgeGraphFactsFn       temporalutil.ExecuteActivityFunc[syncKnowledgeGraphFactsArgs, syncKnowledgeGraphFactsResult]

	maintenancePollerReg      *signalstore.PollerRegistration
	createMaintenanceSignalFn signalstore.CreatePollerSignalFunc
	removeMaintenanceSignalFn signalstore.RemovePollerSignalFunc
	entrypointPollers         []*entrypointpoller.Poller
}

// NewModule validates the Firebird configuration and registers its activities and workflows.
func NewModule(
	cfg *ModuleConfig,
	rt *scriptrt.Runtime,
	w worker.Worker,
	signalstoreModule *signalstore.Module,
	kg knowledge.Graph,
	registry *ClientRegistry,
	getEntrypoints entrypointpoller.GetEntrypointsFunc,
	executeWorkflow entrypointpoller.ExecuteWorkflowFunc,
) (*module, error) {
	resolved := cfg.WithDefaults()
	if err := resolved.Validate(); err != nil {
		return nil, err
	}
	if registry == nil {
		registry = NewClientRegistry()
	}
	a := newActivities(registry)
	m := &module{rt: rt, config: resolved, kg: kg}

	m.listBMsFn = temporalutil.RegisterActivity(w, ModuleName, "list_bms", func(ctx context.Context, args projectArgs) (*listBMsResult, error) {
		return a.listBMs(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, readOnlyActivityRetry)
	m.listTenantBMsFn = temporalutil.RegisterActivity(w, ModuleName, "list_tenant_bms", func(ctx context.Context, args struct{}) (*listBMsResult, error) {
		return a.listTenantBMs(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, readOnlyActivityRetry)
	m.getBMFn = temporalutil.RegisterActivity(w, ModuleName, "get_bm", func(ctx context.Context, args getBMArgs) (*getBMResult, error) {
		return a.getBM(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, readOnlyActivityRetry)
	m.powerBMFn = temporalutil.RegisterActivity(w, ModuleName, "power_bm", func(ctx context.Context, args powerBMArgs) (*operationResult, error) {
		return a.powerBM(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, singleAttemptActivity)
	m.getOperationFn = temporalutil.RegisterActivity(w, ModuleName, "get_operation", func(ctx context.Context, args operationArgs) (*operationResult, error) {
		return a.getOperation(ctx, resolved, args)
	}, temporalutil.DefaultFastTimeout, readOnlyActivityRetry)

	waitTimeout := operationWaitActivityTimeout(resolved)
	m.waitOperationFn = temporalutil.RegisterActivity(w, ModuleName, "wait_operation", func(ctx context.Context, args waitOperationArgs) (*operationResult, error) {
		return a.waitOperation(ctx, resolved, args)
	}, waitTimeout, readOnlyActivityRetry)

	m.listMaintenanceEventsFn = temporalutil.RegisterActivity(w, ModuleName, "list_maintenance_events", func(ctx context.Context, args listMaintenanceEventsArgs) (*listMaintenanceEventsResult, error) {
		return a.listMaintenanceEvents(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, readOnlyActivityRetry)
	m.listOpenMaintenanceEventsPageFn = temporalutil.RegisterActivity(w, ModuleName, "list_open_maintenance_events_page", func(ctx context.Context, args maintenanceEventsPageArgs) (*maintenanceEventsPageResult, error) {
		return a.listOpenMaintenanceEventsPage(ctx, resolved, args)
	}, temporalutil.DefaultFastTimeout, readOnlyActivityRetry)
	m.getMaintenanceBMsFn = temporalutil.RegisterActivity(w, ModuleName, "get_maintenance_bms", func(ctx context.Context, args maintenanceBMsArgs) (*listBMsResult, error) {
		return a.getMaintenanceBMs(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, readOnlyActivityRetry)
	m.getMaintenanceEventFn = temporalutil.RegisterActivity(w, ModuleName, "get_maintenance_event", func(ctx context.Context, args maintenanceEventArgs) (*maintenanceEventResult, error) {
		return a.getMaintenanceEvent(ctx, resolved, args)
	}, temporalutil.DefaultFastTimeout, readOnlyActivityRetry)
	m.createMaintenanceEventFn = temporalutil.RegisterActivity(w, ModuleName, "create_maintenance_event", func(ctx context.Context, args createMaintenanceEventArgs) (*maintenanceEventResult, error) {
		return a.createMaintenanceEvent(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, singleAttemptActivity)
	m.ackMaintenanceEventFn = temporalutil.RegisterActivity(w, ModuleName, "ack_maintenance_event", func(ctx context.Context, args maintenanceEventArgs) (*maintenanceEventResult, error) {
		return a.ackMaintenanceEvent(ctx, resolved, args)
	}, temporalutil.DefaultFastTimeout, singleAttemptActivity)
	m.ackMaintenanceEventsForBMFn = temporalutil.RegisterActivity(w, ModuleName, "ack_maintenance_events_for_bm", func(ctx context.Context, args getBMArgs) (*maintenanceEventResult, error) {
		return a.ackMaintenanceEventsForBM(ctx, resolved, args)
	}, temporalutil.DefaultSlowTimeout, singleAttemptActivity)

	m.maintenancePollerReg = signalstoreModule.RegisterPollerWorkflow(
		w,
		ModuleName,
		"wait_for_maintenance_event",
		m.waitForMaintenanceEventFilter,
		5*time.Minute,
		nil,
	)
	m.createMaintenanceSignalFn = m.maintenancePollerReg.CreateSignalFn
	m.removeMaintenanceSignalFn = m.maintenancePollerReg.RemoveSignalFn

	if getEntrypoints != nil && executeWorkflow != nil {
		m.entrypointPollers = m.newMaintenanceEntrypointPollers(getEntrypoints, executeWorkflow, w.TaskQueue())
		for _, poller := range m.entrypointPollers {
			w.RegisterWorkflow(poller.WorkflowName(), poller.Workflow())
		}
	}

	if kg != nil && resolved.EnableKnowledgeGraphSync {
		m.syncKnowledgeGraphFactsFn = temporalutil.RegisterActivity(w, ModuleName, "sync_knowledge_graph_facts", func(ctx context.Context, args syncKnowledgeGraphFactsArgs) (*syncKnowledgeGraphFactsResult, error) {
			return syncKnowledgeGraphFacts(ctx, a, resolved, kg, args)
		}, temporalutil.DefaultSlowTimeout, singleAttemptActivity)
		w.RegisterWorkflow(KnowledgeGraphSyncWorkflowName, m.syncKnowledgeGraphWorkflow)
	}
	return m, nil
}

func operationWaitActivityTimeout(config ModuleConfig) temporalutil.Timeout {
	activityTimeout := config.operationWaitTimeout() + time.Minute
	return temporalutil.Timeout{
		StartToClose:     activityTimeout,
		ScheduleToClose:  activityTimeout,
		HeartbeatTimeout: config.requestTimeout() + time.Minute,
	}
}

func (m *module) Doc() string {
	return "Provides Firebird bare-metal and maintenance-event integration."
}

func (m *module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A Firebird bare-metal server.", BM{}),
		scriptrt.MakeStarType("A Firebird asynchronous operation.", Operation{}),
		scriptrt.MakeStarType("A Firebird maintenance event.", MaintenanceEvent{}),
	}
}

func (m *module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"list_bms":                      listBMsStarFn(m),
		"list_tenant_bms":               listTenantBMsStarFn(m),
		"get_bm":                        getBMStarFn(m),
		"power_on_bm":                   powerBMStarFn(m, "power_on"),
		"power_off_bm":                  powerBMStarFn(m, "power_off"),
		"reboot_bm":                     powerBMStarFn(m, "reboot"),
		"get_operation":                 getOperationStarFn(m),
		"wait_operation":                waitOperationStarFn(m),
		"list_maintenance_events":       listMaintenanceEventsStarFn(m),
		"get_maintenance_event":         getMaintenanceEventStarFn(m),
		"create_maintenance_event":      createMaintenanceEventStarFn(m),
		"ack_maintenance_event":         ackMaintenanceEventStarFn(m),
		"ack_maintenance_events_for_bm": ackMaintenanceEventsForBMStarFn(m),
		"wait_for_maintenance_event":    waitForMaintenanceEventStarFn(m),
		"on_maintenance_event":          onMaintenanceEventStarFn(m),
	}
}

func (m *module) ScheduleSpecs(taskQueue string) []temporalclient.ScheduleOptions {
	specs := []temporalclient.ScheduleOptions{m.maintenancePollerReg.ScheduleOptions(taskQueue)}
	for _, poller := range m.entrypointPollers {
		specs = append(specs, poller.ScheduleSpec(taskQueue))
	}
	if m.kg != nil && m.config.EnableKnowledgeGraphSync {
		specs = append(specs, temporalclient.ScheduleOptions{
			ID: KnowledgeGraphSyncScheduleID,
			Spec: temporalclient.ScheduleSpec{
				Intervals: []temporalclient.ScheduleIntervalSpec{{Every: 5 * time.Minute}},
			},
			Action: &temporalclient.ScheduleWorkflowAction{
				ID:        KnowledgeGraphSyncScheduleID,
				Workflow:  KnowledgeGraphSyncWorkflowName,
				TaskQueue: taskQueue,
				RetryPolicy: &temporal.RetryPolicy{
					MaximumAttempts:    3,
					InitialInterval:    5 * time.Second,
					BackoffCoefficient: 2,
				},
			},
		})
	}
	return specs
}
