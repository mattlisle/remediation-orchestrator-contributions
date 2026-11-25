// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package firebird

import (
	"fmt"
	"sort"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	maintenanceWorkflowIDKeyBMID     = "bm_id"
	maintenanceWorkflowIDKeyHostname = "hostname"
)

func (m *module) waitForMaintenanceEventFilter(ctx workflow.Context, args signalstore.SignalFilterArgs) (*signalstore.SignalFilterResult, error) {
	events, err := m.openMaintenanceEvents(ctx)
	if err != nil {
		return nil, fmt.Errorf("list open Firebird maintenance events: %w", err)
	}
	eventsByBM := make(map[string]*MaintenanceEvent, len(events))
	for _, event := range maintenanceEventsByBM(events) {
		eventsByBM[event.BMID] = event
	}

	filtered := make([]signalstore.Signal, 0)
	payloads := make([]any, 0)
	for _, signal := range args.Signals {
		bmID, _ := signal.Metadata["bm_id"].(string)
		if event := eventsByBM[bmID]; event != nil {
			filtered = append(filtered, signal)
			payloads = append(payloads, event)
		}
	}
	return &signalstore.SignalFilterResult{Filtered: filtered, Args: payloads}, nil
}

func onMaintenanceEventStarFn(m *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Register a workflow callback for open Firebird maintenance events (ACTIVE or REQUESTED).",
		[]scriptrt.Param{
			{Name: "callback_name", Doc: "Unique callback name."},
			{Name: "workflow", Doc: "Workflow to launch."},
			{Name: "event_filter_fn", Doc: "Optional function called with event and bm.", Optional: true, Default: nil},
			{Name: "exclude_event_fn", Doc: "Optional function returning true to exclude event and bm.", Optional: true, Default: nil},
			{Name: "serialize_by_bm", Doc: "Run at most one callback per BM at a time and allow a later poll to reuse the serialized workflow ID.", Optional: true, Default: false},
			{Name: "workflow_id_prefix", Doc: "Optional prefix for the serialized workflow ID when serialize_by_bm is enabled.", Optional: true, Default: ""},
			{Name: "workflow_id_key", Doc: "Optional serialized workflow ID key: bm_id (default) or hostname.", Optional: true, Default: ""},
		},
		nil,
		func(thread *starlark.Thread, callbackName string, callback *workflows.Workflow, eventFilterFn, excludeEventFn *starlark.Function, serializeByBM bool, workflowIDPrefix, workflowIDKey string) error {
			session, err := scriptrt.SessionFromThread(thread)
			if err != nil {
				return err
			}
			if _, ok := scriptrt.TemporalWorkflowContextFromThread(thread); ok {
				return fmt.Errorf("cannot call firebird.on_maintenance_event from a temporal workflow")
			}
			if serializeByBM && callback.Spec.IDFn != nil {
				return fmt.Errorf("Firebird maintenance callback %q cannot combine serialize_by_bm with a workflow_id function; use workflow_id_prefix instead", callbackName)
			}
			if !serializeByBM && workflowIDPrefix != "" {
				return fmt.Errorf("Firebird maintenance callback %q requires serialize_by_bm when workflow_id_prefix is set", callbackName)
			}
			if !serializeByBM && workflowIDKey != "" {
				return fmt.Errorf("Firebird maintenance callback %q requires serialize_by_bm when workflow_id_key is set", callbackName)
			}
			if workflowIDKey == "" {
				workflowIDKey = maintenanceWorkflowIDKeyBMID
			}
			if workflowIDKey != maintenanceWorkflowIDKeyBMID && workflowIDKey != maintenanceWorkflowIDKeyHostname {
				return fmt.Errorf(
					"Firebird maintenance callback %q has invalid workflow_id_key %q; expected %q or %q",
					callbackName,
					workflowIDKey,
					maintenanceWorkflowIDKeyBMID,
					maintenanceWorkflowIDKeyHostname,
				)
			}
			return core.RegisterEntrypoint(
				session,
				callback.Spec,
				callbackName,
				EntrypointTypeOnMaintenanceEvent,
				nil,
				map[string]any{
					"event_filter_fn":    eventFilterFn,
					"exclude_event_fn":   excludeEventFn,
					"serialize_by_bm":    serializeByBM,
					"workflow_id_prefix": workflowIDPrefix,
					"workflow_id_key":    workflowIDKey,
				},
			)
		},
		scriptrt.AllowDuringValidation(),
	)
}

func (m *module) onMaintenanceEventEntrypointFilter(ctx workflow.Context, args core.EntrypointFilterArgs, serializeByBM bool) (*core.EntrypointFilterResult, error) {
	var entrypoints []*scriptrt.Entrypoint
	for _, entrypoint := range args.Entrypoints {
		serialized, err := getMaintenanceEntrypointBool(entrypoint, "serialize_by_bm")
		if err != nil {
			return nil, err
		}
		if serialized == serializeByBM {
			entrypoints = append(entrypoints, entrypoint)
		}
	}
	result := &core.EntrypointFilterResult{GlobalDedupe: !serializeByBM}
	if len(entrypoints) == 0 {
		return result, nil
	}
	hostnameTag, err := m.config.hostnameTagForWorkflow(ctx)
	if err != nil {
		return nil, err
	}
	events, err := m.openMaintenanceEvents(ctx)
	if err != nil {
		return nil, err
	}
	orderedEvents := maintenanceEventsInOrder(events)
	bmsByID := make(map[string]*BM)
	var bmIDs []string
	for _, event := range orderedEvents {
		if _, seen := bmsByID[event.BMID]; !seen {
			bmsByID[event.BMID] = nil
			bmIDs = append(bmIDs, event.BMID)
		}
	}
	for start := 0; start < len(bmIDs); start += pageSize {
		end := min(start+pageSize, len(bmIDs))
		result, err := m.getMaintenanceBMsFn(ctx, maintenanceBMsArgs{BMIDs: bmIDs[start:end]}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("get Firebird maintenance BMs: %w", err)
		}
		for _, bm := range result.BMs {
			bmsByID[bm.ID] = bm
		}
	}

	filtered := make([]*core.FilteredEntrypoint, 0)
	logger := workflow.GetLogger(ctx)
	for _, entrypoint := range entrypoints {
		eventFilter, err := getMaintenanceEntrypointFunction(entrypoint, "event_filter_fn")
		if err != nil {
			return nil, err
		}
		excludeEvent, err := getMaintenanceEntrypointFunction(entrypoint, "exclude_event_fn")
		if err != nil {
			return nil, err
		}
		workflowIDPrefix, err := getMaintenanceEntrypointString(entrypoint, "workflow_id_prefix")
		if err != nil {
			return nil, err
		}
		workflowIDKey, err := getMaintenanceEntrypointString(entrypoint, "workflow_id_key")
		if err != nil {
			return nil, err
		}

		selectedBMs := make(map[string]struct{}, len(orderedEvents))
		for _, event := range orderedEvents {
			if serializeByBM {
				if _, selected := selectedBMs[event.BMID]; selected {
					continue
				}
			}
			bm := bmsByID[event.BMID]
			if bm == nil {
				logger.Warn("maintenance event references an unknown Firebird BM", "event_id", event.ID, "bm_id", event.BMID)
				continue
			}
			filterArgs := map[string]any{"event": event, "bm": bm}
			if eventFilter != nil && *eventFilter != nil {
				handle, execErr := scriptrt.ExecuteFn(ctx, m.rt, *eventFilter, filterArgs)
				if execErr != nil {
					return nil, fmt.Errorf(
						"execute Firebird maintenance event filter for entrypoint %q: %w",
						entrypoint.Name(),
						execErr,
					)
				}
				if handle.Value() == false {
					continue
				}
			}
			if excludeEvent != nil && *excludeEvent != nil {
				handle, execErr := scriptrt.ExecuteFn(ctx, m.rt, *excludeEvent, filterArgs)
				if execErr != nil {
					return nil, fmt.Errorf(
						"execute Firebird maintenance exclusion filter for entrypoint %q: %w",
						entrypoint.Name(),
						execErr,
					)
				}
				if handle.Value() == true {
					continue
				}
			}

			workflowIdentity := event.ID
			if serializeByBM {
				selectedBMs[event.BMID] = struct{}{}
				workflowIdentity, err = serializedMaintenanceWorkflowIdentity(bm, hostnameTag, workflowIDKey)
				if err != nil {
					return nil, fmt.Errorf("resolve workflow ID for Firebird maintenance entrypoint %q: %w", entrypoint.Name(), err)
				}
			}
			workflowID := maintenanceWorkflowID(entrypoint.ScriptName(), entrypoint.Name(), workflowIdentity)
			if serializeByBM && workflowIDPrefix != "" {
				workflowID = workflowIDPrefix + workflowIdentity
			}
			workflowArgs := entrypoint.Args()
			workflowArgs["event"] = event
			workflowArgs["bm"] = bm
			filtered = append(filtered, &core.FilteredEntrypoint{
				Entrypoint: entrypoint,
				WorkflowID: workflowID,
				Hostname:   bmHostname(bm, hostnameTag),
				Args:       workflowArgs,
			})
		}
	}
	result.Filtered = filtered
	return result, nil
}

func serializedMaintenanceWorkflowIdentity(bm *BM, hostnameTag, key string) (string, error) {
	switch key {
	case maintenanceWorkflowIDKeyBMID:
		if bm.ID == "" {
			return "", fmt.Errorf("Firebird BM has no ID")
		}
		return bm.ID, nil
	case maintenanceWorkflowIDKeyHostname:
		hostname := bmHostname(bm, hostnameTag)
		if hostname == "" {
			return "", fmt.Errorf("Firebird BM %q has no hostname in configured tag %q", bm.ID, hostnameTag)
		}
		return hostname, nil
	default:
		return "", fmt.Errorf("invalid workflow ID key %q", key)
	}
}

func maintenanceEventsByBM(events []*MaintenanceEvent) []*MaintenanceEvent {
	seenBMs := make(map[string]struct{}, len(events))
	grouped := make([]*MaintenanceEvent, 0, len(events))
	for _, event := range maintenanceEventsInOrder(events) {
		if _, exists := seenBMs[event.BMID]; exists {
			continue
		}
		seenBMs[event.BMID] = struct{}{}
		grouped = append(grouped, event)
	}
	return grouped
}

func maintenanceEventsInOrder(events []*MaintenanceEvent) []*MaintenanceEvent {
	ordered := make([]*MaintenanceEvent, 0, len(events))
	for _, event := range events {
		if event != nil {
			ordered = append(ordered, event)
		}
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		if !ordered[i].CreatedAt.Equal(ordered[j].CreatedAt) {
			return ordered[i].CreatedAt.Before(ordered[j].CreatedAt)
		}
		return ordered[i].ID < ordered[j].ID
	})
	return ordered
}

func getMaintenanceEntrypointFunction(entrypoint *scriptrt.Entrypoint, key string) (**starlark.Function, error) {
	fn, err := scriptrt.GetEntrypointOpt[*starlark.Function](entrypoint, key)
	if err != nil {
		return nil, fmt.Errorf("read Firebird maintenance entrypoint option %q for entrypoint %q: %w", key, entrypoint.Name(), err)
	}
	return fn, nil
}

func getMaintenanceEntrypointBool(entrypoint *scriptrt.Entrypoint, key string) (bool, error) {
	value, err := scriptrt.GetEntrypointOpt[bool](entrypoint, key)
	if err != nil {
		return false, fmt.Errorf("read Firebird maintenance entrypoint option %q for entrypoint %q: %w", key, entrypoint.Name(), err)
	}
	return *value, nil
}

func getMaintenanceEntrypointString(entrypoint *scriptrt.Entrypoint, key string) (string, error) {
	value, err := scriptrt.GetEntrypointOpt[string](entrypoint, key)
	if err != nil {
		return "", fmt.Errorf("read Firebird maintenance entrypoint option %q for entrypoint %q: %w", key, entrypoint.Name(), err)
	}
	return *value, nil
}

func maintenanceWorkflowID(scriptName, callbackName, identity string) string {
	prefix := fmt.Sprintf(
		"%s_%s",
		EntrypointTypeOnMaintenanceEvent,
		strings.TrimSuffix(scriptName, ".star"),
	)
	return fmt.Sprintf("%s-%s-%s", prefix, callbackName, identity)
}

// Fetch pages separately so neither events nor unrelated BMs produce an
// unbounded activity result in the maintenance pollers.
func (m *module) openMaintenanceEvents(ctx workflow.Context) ([]*MaintenanceEvent, error) {
	var events []*MaintenanceEvent
	seen := make(map[string]struct{})
	for token := ""; ; {
		page, err := m.listOpenMaintenanceEventsPageFn(ctx, maintenanceEventsPageArgs{PageToken: token}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("list open Firebird maintenance events: %w", err)
		}
		events = append(events, page.Events...)
		next := page.NextPageToken
		if next == "" {
			return events, nil
		}
		if _, repeated := seen[next]; repeated {
			return nil, fmt.Errorf("list open Firebird maintenance events: repeated page token")
		}
		seen[next] = struct{}{}
		token = next
	}
}
