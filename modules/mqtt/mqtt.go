// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	signalstoremod "github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ensureConnectedScheduleID   = "schedule_mqtt_ensure_connected"
	ensureConnectedWorkflowName = "ensure_connected"
)

var _ core.ScheduleProvider = (*Module)(nil)

// Module exposes MQTT event sources to Starlark workflows.
type Module struct {
	runtime              *Runtime
	consumerHealthChecks metric.Int64Counter

	registerFn           temporalutil.ExecuteActivityFunc[registerArgs, registerResult]
	deregisterWorkflowFn temporalutil.ExecuteActivityFunc[deregisterWorkflowArgs, deregisterWorkflowResult]
	ensureConnectedFn    temporalutil.ExecuteActivityFunc[ensureConnectedArgs, ensureConnectedResult]
}

// NewModule creates the MQTT module without opening a broker connection.
func NewModule(cfg *ModuleConfig, w worker.Worker, ss *signalstoremod.Module, logger *slog.Logger, opts ...Option) (*Module, error) {
	if ss == nil {
		return nil, fmt.Errorf("mqtt module requires the signalstore module")
	}
	healthChecks, err := otel.GetMeterProvider().Meter("maestro-mqtt").Int64Counter(
		"maestro_mqtt_consumer_health_checks_total", metric.WithDescription("MQTT maintenance activity attempts by observed connection or refresh outcome"),
	)
	if err != nil {
		return nil, fmt.Errorf("create MQTT consumer health counter: %w", err)
	}
	m := &Module{
		consumerHealthChecks: healthChecks,
		runtime:              newRuntime(cfg, ss.Client, logger),
	}
	for _, opt := range opts {
		opt(m)
	}
	m.registerActivities(w)
	w.RegisterWorkflow(ensureConnectedWorkflowName, m.ensureConnectedWorkflow)
	return m, nil
}

func (m *Module) ensureConnectedWorkflow(ctx workflow.Context) error {
	_, err := m.ensureConnectedFn(ctx, ensureConnectedArgs{}).Get(ctx)
	return err
}

// CleanupWorkflow removes in-memory subscriptions for a completed workflow.
func (m *Module) CleanupWorkflow(ctx workflow.Context) error {
	if ctx == nil {
		return nil
	}
	info := workflow.GetInfo(ctx)
	_, err := m.deregisterWorkflowFn(ctx, deregisterWorkflowArgs{
		WorkflowID: info.WorkflowExecution.ID,
		RunID:      info.WorkflowExecution.RunID,
	}).Get(ctx)
	return err
}

// ScheduleSpecs keeps the lazy MQTT connection warm after module load.
func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	return []client.ScheduleOptions{{
		ID: ensureConnectedScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: 10 * time.Second}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        ensureConnectedScheduleID,
			Workflow:  ensureConnectedWorkflowName,
			TaskQueue: taskQueue,
		},
	}}
}

func (m *Module) Doc() string {
	return `Provides MQTT event sources for use with patterns.select().
Use mqtt.on_topic(topic) to create an event source that fires when a message
arrives on the given MQTT topic.
Use mqtt.on_machine_state(callback_name, workflow) to start a workflow for each
validated machine-state incident.`
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	dict := scriptrt.StarDict{
		"on_topic": scriptrt.MakeStarFn(
			"Create an event source that fires when an MQTT message arrives on the given topic. Use as a key in patterns.select().",
			[]scriptrt.Param{
				{Name: "topic", Doc: "The MQTT topic to subscribe to."},
			},
			[]scriptrt.Return{
				{Name: "event_source", Doc: "An event source for use with patterns.select()."},
			},
			func(_ workflow.Context, topic string) (*OnTopicEventSource, error) {
				return &OnTopicEventSource{
					topic:      topic,
					registerFn: m.registerFn,
				}, nil
			},
		),
	}
	dict["on_machine_state"] = m.onMachineStateStarFn()
	return dict
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("An event source that fires when an MQTT message arrives. Created by mqtt.on_topic().", &OnTopicEventSource{}),
	}
}
