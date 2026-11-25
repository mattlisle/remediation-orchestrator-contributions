// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const EntrypointTypeOnMachineState scriptrt.EntrypointType = "on_machine_state"

const machineStateTopicOptKey = "topic"

const onMachineStateDoc = `Register a workflow launched for each validated NICo machine-state failure incident.

Example:
    def repair_dpu(machine_id, machine_incident_key):
        """Repair a DPU for one NICo failure incident."""
        # Run the breakfix steps for machine_id.
        pass

    mqtt.on_machine_state(
        "dpu_breakfix",
        register_workflow(repair_dpu),
    )`

type machineStateEntrypointProvider interface {
	GetLatestEntrypoints(context.Context, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error)
}

type executeWorkflowFunc func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error)

type machineStateDispatchError struct {
	workflowID string
	err        error
}

func (e *machineStateDispatchError) Error() string {
	return fmt.Sprintf("start machine-state workflow %q: %v", e.workflowID, e.err)
}

func (e *machineStateDispatchError) Unwrap() error {
	return e.err
}

type machineStateSubscription struct {
	key             string
	topic           string
	entrypoint      *scriptrt.Entrypoint
	dispatchContext context.Context
}

// Option customizes the MQTT module.
type Option func(*Module)

// WithMachineStateWorkflowStarter enables machine-state events to start registered workflows.
func WithMachineStateWorkflowStarter(entrypoints machineStateEntrypointProvider, taskQueue string, executeWorkflow executeWorkflowFunc) Option {
	return func(m *Module) {
		m.runtime.machineStateEntrypoints = entrypoints
		m.runtime.taskQueue = taskQueue
		m.runtime.executeWorkflow = executeWorkflow
	}
}

func (m *Module) onMachineStateStarFn() scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		onMachineStateDoc,
		[]scriptrt.Param{
			{Name: "callback_name", Doc: "The name of the callback to register."},
			{Name: "workflow", Doc: "The workflow to launch for each failure incident."},
			{Name: "topic", Doc: "The MQTT topic filter to subscribe to.", Optional: true, Default: NICOMachineStateTopic},
		},
		[]scriptrt.Return{},
		// Entrypoint registration runs while loading the script, before a workflow.Context exists.
		// MakeStarFn requires the thread form for bindings that must run outside a workflow.
		func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, topic string) error {
			s, err := scriptrt.SessionFromThread(t)
			if err != nil {
				return err
			}
			if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
				return fmt.Errorf("cannot call mqtt.on_machine_state from a temporal workflow")
			}
			if wf.Spec.IDFn != nil {
				return fmt.Errorf("on_machine_state workflows cannot define workflow_id because the incident key provides durable deduplication")
			}
			topic = strings.TrimSpace(topic)
			if topic == "" {
				return fmt.Errorf("machine-state topic cannot be empty")
			}
			return core.RegisterEntrypoint(
				s,
				wf.Spec,
				callbackName,
				EntrypointTypeOnMachineState,
				nil,
				map[string]any{machineStateTopicOptKey: topic},
			)
		},
		scriptrt.AllowDuringValidation(),
	)
}

func (r *Runtime) refreshMachineStateEntrypoints(ctx context.Context, registry *topicRegistry) error {
	if r.machineStateEntrypoints == nil {
		return nil
	}
	entrypoints, err := r.machineStateEntrypoints.GetLatestEntrypoints(ctx, EntrypointTypeOnMachineState)
	if err != nil {
		return err
	}
	return registry.refreshMachineStateEntrypoints(ctx, entrypoints)
}

func (r *topicRegistry) configureMachineStateStarter(taskQueue string, executeWorkflow executeWorkflowFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.taskQueue = taskQueue
	r.executeWorkflow = executeWorkflow
}

func (r *topicRegistry) refreshMachineStateEntrypoints(ctx context.Context, entrypoints []*scriptrt.Entrypoint) error {
	wanted := make(map[string]machineStateSubscription, len(entrypoints))
	dispatchContext := context.WithoutCancel(ctx)
	var errs []error
	for _, entrypoint := range entrypoints {
		topic, err := machineStateEntrypointTopic(entrypoint)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		key := machineStateSubscriptionKey(entrypoint)
		wanted[key] = machineStateSubscription{
			key:             key,
			topic:           topic,
			entrypoint:      entrypoint,
			dispatchContext: dispatchContext,
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	for key, sub := range wanted {
		current, exists := r.machineStateSubs[key]
		if exists && current.topic == sub.topic {
			r.machineStateSubs[key] = sub
			continue
		}
		if exists {
			delete(r.machineStateSubs, key)
			if r.topicSubscriptionCountLocked(current.topic) == 0 {
				r.unsubscribeLocked(current.topic)
			}
		}
		if r.topicSubscriptionCountLocked(sub.topic) == 0 && r.client != nil {
			if err := r.subscribeLocked(sub.topic); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		r.machineStateSubs[key] = sub
	}

	for key, current := range r.machineStateSubs {
		if _, ok := wanted[key]; ok {
			continue
		}
		delete(r.machineStateSubs, key)
		if r.topicSubscriptionCountLocked(current.topic) == 0 {
			r.unsubscribeLocked(current.topic)
		}
	}

	return errors.Join(errs...)
}

func machineStateEntrypointTopic(entrypoint *scriptrt.Entrypoint) (string, error) {
	topic, err := scriptrt.GetOptionalEntrypointOpt[string](entrypoint, machineStateTopicOptKey)
	if err != nil {
		return "", fmt.Errorf("entrypoint %q machine-state topic: %w", entrypoint.Name(), err)
	}
	if topic == nil || strings.TrimSpace(*topic) == "" {
		return NICOMachineStateTopic, nil
	}
	return strings.TrimSpace(*topic), nil
}

func machineStateSubscriptionKey(entrypoint *scriptrt.Entrypoint) string {
	return fmt.Sprintf("%s:%s:%s", entrypoint.ScriptID(), entrypoint.Type(), entrypoint.Name())
}

func (r *topicRegistry) startMachineStateWorkflow(ctx context.Context, sub machineStateSubscription, topic string, payload []byte) error {
	if r.executeWorkflow == nil || r.taskQueue == "" {
		r.recordMachineStateDispatchAttempt(ctx, "unconfigured")
		r.logger.Warn("machine-state workflow starter is not configured", "topic", topic)
		return nil
	}
	event, err := ParseMachineStateEvent(payload)
	if err != nil {
		r.recordMachineStateDispatchAttempt(ctx, "invalid_payload")
		return fmt.Errorf("parse machine-state event: %w", err)
	}
	topicMachineID := machineIDFromTopic(topic)
	if topicMachineID == "" {
		r.recordMachineStateDispatchAttempt(ctx, "invalid_topic")
		return fmt.Errorf("machine-state topic %q does not identify a machine", topic)
	}
	if topicMachineID != event.HostMachineID {
		r.recordMachineStateDispatchAttempt(ctx, "topic_mismatch")
		return fmt.Errorf("machine-state topic identifies %q but payload identifies %q", topicMachineID, event.HostMachineID)
	}
	incidentKey, err := event.FailureIncidentKey()
	if err != nil {
		if event.ManagedHostState.State != MachineStateFailed {
			r.recordMachineStateDispatchAttempt(ctx, "non_failure")
			return nil
		}
		r.recordMachineStateDispatchAttempt(ctx, "missing_incident_key")
		r.logger.Warn("failed machine-state event has no incident key",
			"topic", topic,
			"host_machine_id", event.HostMachineID,
			"component_machine_id", event.ManagedHostState.ComponentMachineID,
			"error", err,
		)
		return nil
	}

	req := buildMachineStateWorkflowRequest(r.taskQueue, sub.entrypoint, topic, payload, event, incidentKey)
	_, err = r.executeWorkflow(ctx, req)
	if err == nil {
		r.recordMachineStateDispatchAttempt(ctx, "started")
		r.logger.Info("machine-state workflow dispatched",
			"topic", topic,
			"host_machine_id", event.HostMachineID,
			"component_machine_id", event.ManagedHostState.ComponentMachineID,
			"incident_key", incidentKey,
			"workflow_id", req.WorkflowID,
		)
		return nil
	}
	if errors.Is(err, core.ErrWorkflowAlreadyExists) {
		r.recordMachineStateDispatchAttempt(ctx, "duplicate")
		r.logger.Info("duplicate machine-state incident ignored",
			"topic", topic,
			"host_machine_id", event.HostMachineID,
			"component_machine_id", event.ManagedHostState.ComponentMachineID,
			"incident_key", incidentKey,
			"workflow_id", req.WorkflowID,
		)
		return nil
	}
	r.recordMachineStateDispatchAttempt(ctx, "dispatch_error")
	return &machineStateDispatchError{workflowID: req.WorkflowID, err: err}
}

func (r *topicRegistry) recordMachineStateDispatchAttempt(ctx context.Context, outcome string) {
	// Machine IDs and incident keys belong in audit logs, not metric labels.
	r.machineStateDispatchAttempts.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

func buildMachineStateWorkflowRequest(taskQueue string, entrypoint *scriptrt.Entrypoint, topic string, payload []byte, event MachineStateEvent, incidentKey string) core.WorkflowExecutionRequest {
	args := entrypoint.Args()
	addDeclaredMachineStateArg(entrypoint, args, "machine_id", event.ManagedHostState.ComponentMachineID)
	addDeclaredMachineStateArg(entrypoint, args, "host_machine_id", event.HostMachineID)
	addDeclaredMachineStateArg(entrypoint, args, "component_machine_id", event.ManagedHostState.ComponentMachineID)
	addDeclaredMachineStateArg(entrypoint, args, "machine_state", event.ManagedHostState.State)
	addDeclaredMachineStateArg(entrypoint, args, "machine_event_topic", topic)
	addDeclaredMachineStateArg(entrypoint, args, "machine_event_payload", string(payload))
	addDeclaredMachineStateArg(entrypoint, args, "machine_incident_key", incidentKey)

	return core.WorkflowExecutionRequest{
		BoundHistory: true,
		TaskQueue:    taskQueue,
		ScriptName:   entrypoint.ScriptName(),
		WorkflowName: entrypoint.WorkflowName(),
		WorkflowID:   machineStateWorkflowID(entrypoint.ScriptName(), entrypoint.Name(), incidentKey),
		Args:         args,
		Options: []core.ExecuteWorkflowOption{
			core.WithGlobalDedupe(),
			core.WithWorkflowIDReusePolicy(enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE),
			core.WithWorkflowIDConflictPolicy(enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL),
		},
	}
}

func addDeclaredMachineStateArg(entrypoint *scriptrt.Entrypoint, args map[string]any, name, value string) {
	if value == "" || entrypoint.ArgTypes() == nil {
		return
	}
	if _, err := entrypoint.ArgTypes().GetArgType(name); err != nil {
		return
	}
	args[name] = value
}

// MachineStateWorkflowID lets acceptance tooling locate the same deduplicated
// execution as the subscriber without creating a second dispatch path.
func MachineStateWorkflowID(scriptName, entrypointName, incidentKey string) string {
	return machineStateWorkflowID(scriptName, entrypointName, incidentKey)
}

func machineStateWorkflowID(scriptName, entrypointName, incidentKey string) string {
	// Length prefixes keep distinct script and callback pairs distinct even when their readable prefixes match.
	identity := fmt.Sprintf("%d:%s%d:%s%d:%s", len(scriptName), scriptName, len(entrypointName), entrypointName, len(incidentKey), incidentKey)
	digest := sha256.Sum256([]byte(identity))
	prefix := fmt.Sprintf("%s_%s_%s", EntrypointTypeOnMachineState, strings.TrimSuffix(scriptName, ".star"), entrypointName)
	return sanitizeWorkflowID(fmt.Sprintf("%s-%x", prefix, digest[:16]))
}

func machineIDFromTopic(topic string) string {
	parts := strings.Split(topic, "/")
	for i := 0; i < len(parts)-1; i++ {
		if parts[i] != "machine" {
			continue
		}
		machineID := strings.TrimSpace(parts[i+1])
		if machineID == "" || machineID == "+" || machineID == "#" {
			return ""
		}
		return machineID
	}
	return ""
}

func sanitizeWorkflowID(id string) string {
	var b strings.Builder
	b.Grow(len(id))
	lastWasDash := false
	for _, r := range id {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.' || r == ':' {
			b.WriteRune(r)
			lastWasDash = false
			continue
		}
		if !lastWasDash {
			b.WriteByte('-')
			lastWasDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}
