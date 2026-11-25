// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Register a handler for Nebius maintenance events.  Takes a callback name,
// a workflow handle, and an optional instance filter function.
func onMaintenanceEventStarFn(nm *module) scriptrt.StarFn {
	return scriptrt.MakeStarFn(
		"Register a handler for Nebius maintenance events, with an optional filter function.",
		[]scriptrt.Param{
			{Name: "callback_name", Doc: "The name of the callback function to handle maintenance events."},
			{Name: "workflow", Doc: "The workflow to launch when a maintenance event occurs."},
			{Name: "instance_filter_fn", Doc: "An optional function to filter instances for the maintenance event callback.", Optional: true, Default: nil},
			{Name: "exclude_instance_fn", Doc: "An optional function to exclude instances from the callback. Returns true to exclude.", Optional: true, Default: nil},
		},
		[]scriptrt.Return{},
		func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, instanceFilterFn *starlark.Function, excludeInstanceFn *starlark.Function) error {
			s, err := scriptrt.SessionFromThread(t)
			if err != nil {
				return err
			}
			// Prevent calling this from inside a Temporal workflow.  Only
			// allowed at the top level of a script.
			if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
				return fmt.Errorf("cannot call on_maintenance_event from a temporal workflow")
			}

			// The poller grabs the filter function by name using the
			// scriptrt.GetEntrypointOpt function.
			opts := map[string]any{
				"instance_filter_fn":  instanceFilterFn,
				"exclude_instance_fn": excludeInstanceFn,
			}

			// Register the entrypoint and return any errors.
			return core.RegisterEntrypoint(
				s,
				wf.Spec,
				callbackName,
				EntrypointTypeOnMaintenanceEvent,
				nil,
				opts,
			)
		},
		scriptrt.AllowDuringValidation(),
	)
}

// This is called a filter, but it actually produces the list of instances
// that should have the callback invoked for them.  It checks for the
// maintenance on the instance.  If it exists, it checks if the node is a
// breakfix candidate by calling the instance_filter_fn with the instance.  If
// the flag is set and the instance is a candidate, trigger the callback.
func (nm *module) onMaintenanceEventEntrypointFilter(wctx workflow.Context, args core.EntrypointFilterArgs) (*core.EntrypointFilterResult, error) {
	l := workflow.GetLogger(wctx)

	l.Info("Starting Nebius on_maintenance_event entrypoint filter")

	filtered := make([]*core.FilteredEntrypoint, 0)

	// Call the activity to list instances
	instances, err := nm.listInstancesFn(wctx, listInstancesArgs{}).Get(wctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list instances: %w", err)
	}

	l.Debug("Listed Nebius instances", "count", len(instances.Instances))

	// Each callback could be registered with a different filter function, so
	// we need to evaluate each entrypoint/instance separately.
	for _, e := range args.Entrypoints {
		instanceFilter, err := scriptrt.GetEntrypointOpt[*starlark.Function](e, "instance_filter_fn")
		if err != nil {
			l.Warn("Error getting instance filter function for entrypoint", "entrypoint", e.Name(), "error", err)
			continue
		}

		excludeInstanceFn, err := scriptrt.GetEntrypointOpt[*starlark.Function](e, "exclude_instance_fn")
		if err != nil {
			l.Warn("Error getting exclude instance function for entrypoint", "entrypoint", e.Name(), "error", err)
			continue
		}

		for _, instance := range instances.Instances {
			if instance.Status.MaintenanceEventId != "" {
				l.Debug("Instance has a maintenance event", "instance_id", instance.Metadata.GetId(), "event_id", instance.Status.MaintenanceEventId)
			}

			if instance.Status.MaintenanceEventId == "" {
				l.Debug("Skipping instance because it has no maintenance event", "instance_id", instance.Metadata.GetId())
				continue
			}

			// Try to call the instance filter if we have one.
			if instanceFilter != nil && *instanceFilter != nil {
				handle, err := scriptrt.ExecuteFn(wctx, nm.rt, *instanceFilter, map[string]any{"instance": instance})
				if err != nil {
					l.Warn("Error executing instance filter function %s: %+v", (*instanceFilter).Name, err)
					continue
				}

				if handle.Value() == false {
					l.Debug("Instance did not pass the filter function", "instance_id", instance.Metadata.GetId())
					continue
				}
			}

			// Try to call the exclude instance function if we have one.
			// If it returns true, skip this instance.
			if excludeInstanceFn != nil && *excludeInstanceFn != nil {
				handle, err := scriptrt.ExecuteFn(wctx, nm.rt, *excludeInstanceFn, map[string]any{"instance": instance})
				if err != nil {
					l.Warn("Error executing exclude instance function %s: %+v", (*excludeInstanceFn).Name(), err)
					continue
				}

				if handle.Value() == true {
					l.Debug("Instance excluded by exclude_instance_fn", "instance_id", instance.Metadata.GetId())
					continue
				}
			}

			l.Debug("Executing entrypoint for instance", "entrypoint", e.Name(), "instance_id", instance.Metadata.GetId())

			// Make a workflow ID
			wfId := fmt.Sprintf("nebius-maintenance-%s-%s", e.Name(), instance.Metadata.Name)

			// Make the arguments.  This takes the entrypoint's arguments and
			// adds the instance to them.  These are automatically mapped to
			// the function arguments based on the docstring.
			wfArgs := e.Args()
			wfArgs["instance"] = &instance

			l.Info("Creating workflow entrypoint",
				"entrypoint", e.Name(),
				"instance_id", instance.Metadata.GetId(),
				"workflow_id", wfId,
			)

			fep := &core.FilteredEntrypoint{
				Entrypoint: e,
				WorkflowID: wfId,
				Hostname:   instance.Metadata.Name,
				Args:       wfArgs,
			}

			filtered = append(filtered, fep)
		}
	}

	// Return the final list of entrypoints that should be executed.
	return &core.EntrypointFilterResult{
		Filtered:     filtered,
		GlobalDedupe: false,
	}, nil
}
