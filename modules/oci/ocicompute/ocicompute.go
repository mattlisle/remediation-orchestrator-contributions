// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocicompute

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	maestro "github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"github.com/oracle/oci-go-sdk/v65/core"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// ModuleConfig configures the OCI Compute module.
//
//moduleforms:title OCI Compute
//moduleforms:summary Resets and terminates OCI instances and starts workflows for their maintenance events
type ModuleConfig struct {
	oci.BaseModuleConfig

	// InstanceCompartmentOCIDs is a list of OCIDs of all compartments that contain instances.
	InstanceCompartmentOCIDs []string `toml:"instance_compartment_ocids" form:"required,label=Instance Compartment OCIDs"`

	// PollInterval is how often the module polls for host and maintenance
	// events and starts workflows for them, as a duration such as 5m.
	PollInterval string `toml:"poll_interval" form:"required,duration"`

	// ComputeAPIEndpointOverride sends compute calls to this URL instead of
	// the regional OCI endpoint. Tests set it.
	ComputeAPIEndpointOverride string `toml:"compute_api_endpoint_override" form:"-"`

	// ActivityInitialSleepDurationOverride overrides all activity initial sleep durations.
	// This is typically used with integration testing.
	ActivityInitialSleepDurationOverride string `toml:"activity_initial_sleep_duration_override" form:"-"`
}

// Dependencies lets onboarding reject an ocicompute table without
// signalstore, which holds the signals of the compute host poller.
func (ModuleConfig) Dependencies() []string {
	return []string{"signalstore"}
}

func (mc ModuleConfig) Validate() error {
	if err := mc.BaseModuleConfig.Validate(); err != nil {
		return err
	}

	if len(mc.InstanceCompartmentOCIDs) == 0 {
		return fmt.Errorf("instance_compartment_ocids must be specified")
	}

	if _, err := time.ParseDuration(mc.PollInterval); err != nil {
		return fmt.Errorf("failed to parse poll interval: %w", err)
	}

	if mc.ActivityInitialSleepDurationOverride != "" {
		if _, err := time.ParseDuration(mc.ActivityInitialSleepDurationOverride); err != nil {
			return fmt.Errorf("failed to parse activity initial sleep duration: %w", err)
		}
	}

	return nil
}

type Module struct {
	rt *scriptrt.Runtime

	tenancyOCID              string
	instanceCompartmentOCIDs []string

	poller *entrypointpoller.Poller

	hardResetInstanceFn                   temporalutil.ExecuteActivityFunc[hardResetInstanceArgs, hardResetInstanceResult]
	terminateInstanceFn                   temporalutil.ExecuteActivityFunc[terminateInstanceArgs, terminateInstanceResult]
	markClusterAsUnhealthyFn              temporalutil.ExecuteActivityFunc[markClusterAsUnhealthyArgs, markClusterAsUnhealthyResult]
	markInstanceAsUnhealthyFn             temporalutil.ExecuteActivityFunc[markInstanceAsUnhealthyArgs, markInstanceAsUnhealthyResult]
	waitForAvailableComputeHostFn         temporalutil.ExecuteActivityFunc[waitForAvailableComputeHostArgs, waitForAvailableComputeHostResult]
	waitForHealthyGpuMemoryFabricFn       temporalutil.ExecuteActivityFunc[waitForHealthyGpuMemoryFabricArgs, waitForHealthyGpuMemoryFabricResult]
	getComputeHostForInstanceFn           temporalutil.ExecuteActivityFunc[getComputeHostForInstanceArgs, getComputeHostForInstanceResult]
	listMaintenanceEventsFn               temporalutil.ExecuteActivityFunc[listMaintenanceEventsArgs, listMaintenanceEventsResult]
	getMaintenanceEventFn                 temporalutil.ExecuteActivityFunc[getMaintenanceEventArgs, getMaintenanceEventResult]
	startMaintenanceEventFn               temporalutil.ExecuteActivityFunc[startMaintenanceEventArgs, startMaintenanceEventResult]
	waitForMaintenanceEventStateFn        temporalutil.ExecuteActivityFunc[waitForMaintenanceEventStateArgs, waitForMaintenanceEventStateResult]
	waitForInstanceTerminatedFn           temporalutil.ExecuteActivityFunc[waitForInstanceTerminatedArgs, waitForInstanceTerminatedResult]
	getAvailableComputeHostsFn            temporalutil.ExecuteActivityFunc[getAvailableComputeHostsArgs, getAvailableComputeHostsResult]
	getInstanceFn                         temporalutil.ExecuteActivityFunc[getInstanceArgs, getInstanceResult]
	getGpuMemoryFabricFn                  temporalutil.ExecuteActivityFunc[getGpuMemoryFabricArgs, getGpuMemoryFabricResult]
	listComputeHostsFn                    temporalutil.ExecuteActivityFunc[listComputeHostsArgs, listComputeHostsResult]
	listGpuMemoryFabricsFn                temporalutil.ExecuteActivityFunc[listGpuMemoryFabricsArgs, listGpuMemoryFabricsResult]
	listFirmwareBundlesFn                 temporalutil.ExecuteActivityFunc[listFirmwareBundlesArgs, listFirmwareBundlesResult]
	getFirmwareBundleFn                   temporalutil.ExecuteActivityFunc[getFirmwareBundleArgs, getFirmwareBundleResult]
	updateDesiredFirmwareBundleOnFabricFn temporalutil.ExecuteActivityFunc[updateDesiredFirmwareBundleOnFabricArgs, updateDesiredFirmwareBundleOnFabricResult]

	computeHostPollerReg      *signalstore.PollerRegistration
	createComputeHostSignalFn signalstore.CreatePollerSignalFunc
	removeComputeHostSignalFn signalstore.RemovePollerSignalFunc

	waitForAvailableComputeHostRetryInitialSleepDuration   time.Duration
	waitForHealthyGpuMemoryFabricRetryInitialSleepDuration time.Duration
}

func NewModule(mc *ModuleConfig, w worker.Worker, rt *scriptrt.Runtime, sig *signalstore.Module, getEntrypoints entrypointpoller.GetEntrypointsFunc, executeWorkflow entrypointpoller.ExecuteWorkflowFunc, pollerModuleName string) (*Module, error) {
	activity := newActivity(newRuntimeComputeClient(mc.BaseModuleConfig, mc.ComputeAPIEndpointOverride))

	rm := temporalutil.RenameModule{
		LegacyName:    LegacyTemporalModuleName,
		CanonicalName: ModuleName,
		ChangeID:      activityModuleNameChangeID,
	}

	m := &Module{
		rt:                        rt,
		tenancyOCID:               mc.TenancyOCID,
		instanceCompartmentOCIDs:  mc.InstanceCompartmentOCIDs,
		hardResetInstanceFn:       temporalutil.RegisterRenamedActivity(w, rm, activityHardResetInstance, activity.hardResetInstance, temporalutil.DefaultFastTimeout),
		terminateInstanceFn:       temporalutil.RegisterRenamedActivity(w, rm, activityTerminateInstance, activity.terminateInstance, temporalutil.DefaultFastTimeout),
		markClusterAsUnhealthyFn:  temporalutil.RegisterRenamedActivity(w, rm, activityMarkClusterAsUnhealthy, activity.markClusterAsUnhealthy, temporalutil.DefaultFastTimeout),
		markInstanceAsUnhealthyFn: temporalutil.RegisterRenamedActivity(w, rm, activityMarkInstanceAsUnhealthy, activity.markInstanceAsUnhealthy, temporalutil.DefaultFastTimeout),
		waitForAvailableComputeHostFn: temporalutil.RegisterRenamedActivity(w, rm, activityWaitForAvailableComputeHost, activity.waitForAvailableComputeHost, temporalutil.Timeout{
			StartToClose:    waitForAvailableComputeHostRetryMaxDuration,
			ScheduleToClose: waitForAvailableComputeHostActivityMaxDuration,
		}, temporalutil.WithSlowPollingRetryPolicy()),
		waitForHealthyGpuMemoryFabricFn: temporalutil.RegisterRenamedActivity(w, rm, activityWaitForHealthyGpuMemoryFabric, activity.waitForHealthyGpuMemoryFabric, temporalutil.Timeout{
			StartToClose:    waitForHealthyGpuMemoryFabricRetryMaxDuration,
			ScheduleToClose: waitForHealthyGpuMemoryFabricActivityMaxDuration,
		}, temporalutil.WithSlowPollingRetryPolicy()),
		getAvailableComputeHostsFn: temporalutil.RegisterRenamedActivity(w, rm, "get_available_compute_hosts", activity.getAvailableComputeHosts, temporalutil.Timeout{
			StartToClose:    1 * time.Minute,
			ScheduleToClose: 5 * time.Minute,
		}),
		getComputeHostForInstanceFn: temporalutil.RegisterRenamedActivity(w, rm, activityGetComputeHostForInstance, activity.getComputeHostForInstance, temporalutil.DefaultFastTimeout),
		listMaintenanceEventsFn:     temporalutil.RegisterRenamedActivity(w, rm, activityListMaintenanceEvents, activity.listMaintenanceEvents, temporalutil.DefaultFastTimeout),
		getMaintenanceEventFn:       temporalutil.RegisterRenamedActivity(w, rm, activityGetMaintenanceEvent, activity.getMaintenanceEvent, temporalutil.DefaultFastTimeout),
		startMaintenanceEventFn:     temporalutil.RegisterRenamedActivity(w, rm, activityStartMaintenanceEvent, activity.startMaintenanceEvent, temporalutil.DefaultFastTimeout),
		waitForMaintenanceEventStateFn: temporalutil.RegisterRenamedActivity(w, rm, activityWaitForMaintenanceEventState, activity.waitForMaintenanceEventState, temporalutil.Timeout{
			StartToClose:    waitForMaintenanceEventStateRetryMaxDuration,
			ScheduleToClose: waitForMaintenanceEventStateActivityMaxDuration,
		}, temporalutil.WithSlowPollingRetryPolicy()),
		waitForInstanceTerminatedFn: temporalutil.RegisterRenamedActivity(w, rm, activityWaitForInstanceTerminated, activity.waitForInstanceTerminated, temporalutil.Timeout{
			StartToClose:    waitForInstanceTerminatedRetryMaxDuration,
			ScheduleToClose: waitForInstanceTerminatedActivityMaxDuration,
		}, temporalutil.WithSlowPollingRetryPolicy()),
		getInstanceFn:        temporalutil.RegisterRenamedActivity(w, rm, activityGetInstance, activity.getInstanceActivity, temporalutil.DefaultFastTimeout),
		getGpuMemoryFabricFn: temporalutil.RegisterRenamedActivity(w, rm, activityGetGpuMemoryFabric, activity.getGpuMemoryFabricActivity, temporalutil.DefaultFastTimeout),
		waitForAvailableComputeHostRetryInitialSleepDuration:   defaultRetryInitialSleepDuration,
		waitForHealthyGpuMemoryFabricRetryInitialSleepDuration: defaultRetryInitialSleepDuration,
		listComputeHostsFn:                    temporalutil.RegisterRenamedActivity(w, rm, "list_compute_hosts", activity.listComputeHostsActivity, temporalutil.DefaultFastTimeout),
		listGpuMemoryFabricsFn:                temporalutil.RegisterRenamedActivity(w, rm, activityListGpuMemoryFabrics, activity.listGpuMemoryFabricsActivity, temporalutil.DefaultFastTimeout),
		listFirmwareBundlesFn:                 temporalutil.RegisterRenamedActivity(w, rm, activityListFirmwareBundles, activity.listFirmwareBundlesActivity, temporalutil.DefaultFastTimeout),
		getFirmwareBundleFn:                   temporalutil.RegisterRenamedActivity(w, rm, activityGetFirmwareBundle, activity.getFirmwareBundleActivity, temporalutil.DefaultFastTimeout),
		updateDesiredFirmwareBundleOnFabricFn: temporalutil.RegisterRenamedActivity(w, rm, activityUpdateDesiredFirmwareBundleOnFabric, activity.updateDesiredFirmwareBundleOnFabric, temporalutil.DefaultFastTimeout),
	}

	if mc.ActivityInitialSleepDurationOverride != "" {
		var initialSleepDuration time.Duration
		initialSleepDuration, err := time.ParseDuration(mc.ActivityInitialSleepDurationOverride)
		if err != nil {
			return nil, fmt.Errorf("failed to parse activity initial sleep duration: %w", err)
		}
		m.waitForAvailableComputeHostRetryInitialSleepDuration = initialSleepDuration
		m.waitForHealthyGpuMemoryFabricRetryInitialSleepDuration = initialSleepDuration
	}

	pollInterval, err := time.ParseDuration(mc.PollInterval)
	if err != nil {
		return nil, fmt.Errorf("failed to parse poll interval: %w", err)
	}
	m.createComputeHostPoller(w, sig, pollInterval, pollerModuleName)

	if getEntrypoints != nil && executeWorkflow != nil {
		m.poller = entrypointpoller.New(
			pollerModuleName,
			scriptrt.EntrypointTypeOnOCIMaintenance,
			m.onMaintenanceEntrypointFilter,
			pollInterval,
			getEntrypoints,
			executeWorkflow,
			w.TaskQueue(),
		)
		w.RegisterWorkflow(m.poller.WorkflowName(), m.poller.Workflow())
	}

	return m, nil
}

func (m *Module) Doc() string {
	return "This module provides utilities for interacting with OCI core APIs."
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	specs := []client.ScheduleOptions{m.computeHostPollerReg.ScheduleOptions(taskQueue)}
	if m.poller != nil {
		specs = append(specs, m.poller.ScheduleSpec(taskQueue))
	}
	return specs
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("An instance maintenance event.", &MaintenanceEvent{}),
		scriptrt.MakeStarType("A OCI Compute Host object.", &OciComputeHost{}),
		scriptrt.MakeStarType("A OCI Instance object.", &OciInstance{}),
		scriptrt.MakeStarType("A OCI GPU Memory Fabric object.", &OciGpuMemoryFabric{}),
		scriptrt.MakeStarType("A OCI GPU Memory Fabric Summary object.", &OciGpuMemoryFabricSummary{}),
		scriptrt.MakeStarType("A OCI Firmware Bundle object.", &OciFirmwareBundle{}),
		scriptrt.MakeStarType("Result of update_desired_firmware_bundle_on_fabric (changed, message).", &updateDesiredFirmwareBundleOnFabricResult{}),
	}
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"hard_reset_instance": scriptrt.MakeStarFn(
			"Immediately power cycle an OCI compute instance using the OCI RESET action.",
			[]scriptrt.Param{
				{Name: "instance_ocid", Doc: "The OCID of the instance to hard reset."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, instanceOCID string) error {
				if instanceOCID == "" {
					return fmt.Errorf("instance_ocid is required")
				}

				if _, err := m.hardResetInstanceFn(ctx, hardResetInstanceArgs{InstanceOCID: instanceOCID}).Get(ctx); err != nil {
					return fmt.Errorf("failed to hard reset OCI instance: %w", err)
				}

				return nil
			},
		),
		"terminate_instance": scriptrt.MakeStarFn(
			"Permanently terminate (delete) an OCI compute instance. This is irreversible and should only be "+
				"used when handing an unrecoverable node back to Oracle for physical repair. Unlike "+
				"hard_reset_instance, this deletes the compute instance resource rather than power-cycling it. "+
				"The boot volume and any data volumes created at launch are deleted with it; volumes attached "+
				"after launch are only detached, so they outlive the instance. Blocks until the instance reaches "+
				"TERMINATED, for up to 24 hours. Terminating an instance that is already gone is an error, not a "+
				"no-op.",
			[]scriptrt.Param{
				{Name: "instance_ocid", Doc: "The OCID of the instance to terminate."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, instanceOCID string) error {
				if instanceOCID == "" {
					return fmt.Errorf("instance_ocid is required")
				}

				if _, err := m.terminateInstanceFn(ctx, terminateInstanceArgs{InstanceOCID: instanceOCID}).Get(ctx); err != nil {
					return fmt.Errorf("failed to terminate OCI instance: %w", err)
				}

				// OCI accepts the terminate before acting on it, so the caller only knows the node is
				// really gone once the instance settles.
				if _, err := m.waitForInstanceTerminatedFn(ctx, waitForInstanceTerminatedArgs{InstanceOCID: instanceOCID}).Get(ctx); err != nil {
					return fmt.Errorf("failed to wait for OCI instance to terminate: %w", err)
				}

				return nil
			},
		),
		"mark_cluster_as_unhealthy": scriptrt.MakeStarFn(
			"Mark a cluster as unhealthy. This notifies OCI that the cluster needs to be repaired.",
			[]scriptrt.Param{
				{Name: "compute_gpu_memory_cluster_ocid", Doc: "The OCID of the Compute GPU Memory Cluster to mark as unhealthy."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, computeGpuMemoryClusterOCID string) error {
				_, err := m.markClusterAsUnhealthyFn(ctx, markClusterAsUnhealthyArgs{ComputeGpuMemoryClusterOCID: computeGpuMemoryClusterOCID}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to mark cluster as unhealthy: %w", err)
				}

				return nil
			},
		),
		"mark_instance_as_unhealthy": scriptrt.MakeStarFn(
			"Mark an instance as unhealthy. This notifies OCI that the instance needs to be repaired.",
			[]scriptrt.Param{
				{Name: "instance_ocid", Doc: "The OCID of the instance to mark as unhealthy."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, instanceOCID string) error {
				_, err := m.markInstanceAsUnhealthyFn(ctx, markInstanceAsUnhealthyArgs{InstanceOCID: instanceOCID}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to mark instance as unhealthy: %w", err)
				}

				return nil
			},
		),
		"wait_for_available_compute_host": scriptrt.MakeStarFn(
			"(Deprecated) Wait for any healthy and unoccupied compute host to be available.",
			[]scriptrt.Param{
				{Name: "compartment_ocid", Doc: "The OCID of the compartment."},
				{Name: "compute_gpu_memory_fabric_ocid", Doc: "The OCID of the compute gpu memory fabric."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, compartmentOCID string, computeGpuMemoryFabricOCID string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				return m.waitForAvailableComputeHost(ctx, l, compartmentOCID, computeGpuMemoryFabricOCID)
			},
		),
		"wait_for_available_compute_host_v2": scriptrt.MakeStarFn(
			"Wait for any healthy and unoccupied compute host to be available.",
			[]scriptrt.Param{
				{Name: "compute_gpu_memory_fabric_ocid", Doc: "The OCID of the compute gpu memory fabric."},
				{Name: "compartment_ocid", Doc: "The OCID of the compartment.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, computeGpuMemoryFabricOCID, compartmentOCID string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				if compartmentOCID == "" {
					compartmentOCID = m.tenancyOCID
				}

				return m.waitForAvailableComputeHost(ctx, l, compartmentOCID, computeGpuMemoryFabricOCID)
			},
		),
		"wait_for_healthy_gpu_memory_fabric": scriptrt.MakeStarFn(
			"Wait for a healthy gpu memory fabric to be available.",
			[]scriptrt.Param{
				{Name: "compute_gpu_memory_fabric_ocid", Doc: "The OCID of the compute gpu memory fabric."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, computeGpuMemoryFabricOCID string) error {
				_, err := m.waitForHealthyGpuMemoryFabricFn(ctx, waitForHealthyGpuMemoryFabricArgs{
					ComputeGpuMemoryFabricOCID: computeGpuMemoryFabricOCID,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to wait for healthy compute gpu memory fabric: %w", err)
				}

				return nil
			},
		),
		"on_maintenance": scriptrt.MakeStarFn(
			"Trigger workflow when there is a scheduled maintenance event for an instance.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this on_maintenance entrypoint. This will be used in the workflow ID."},
				{Name: "workflow", Doc: "The workflow object."},
				{Name: "compartment_ocid", Doc: "The OCID of the compartment.", Optional: true, Default: ""},
				{Name: "category", Doc: "The category of the maintenance event.", Optional: true, Default: ""},
				{Name: "exclude_event_fn", Doc: "A function to determine when to exclude a maintenance event from being triggered for this workflow.", Optional: true, Default: nil},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, compartmentOCID string, category string, excludeEventFn *starlark.Function, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_maintenance in a temporal workflow")
				}

				if category != "" {
					if _, ok := core.GetMappingInstanceMaintenanceEventMaintenanceCategoryEnum(category); !ok {
						return fmt.Errorf("invalid category: %s", category)
					}
				}

				opts := map[string]any{
					"opts": onMaintenanceOpts{
						CompartmentOCID: compartmentOCID,
						Category:        category,
						ExcludeEventFn:  excludeEventFn,
					},
				}

				return maestro.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnOCIMaintenance, args, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"get_compute_host": scriptrt.MakeStarFn(
			"Get OCI Compute Host for a given OCI instance.",
			[]scriptrt.Param{
				{Name: "instance_id", Doc: "The ID of the OCI instance."},
				{Name: "compute_gpu_memory_fabric_id", Doc: "The ID of the OCI Compute GPU Memory Fabric associated with the instance."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The Compute Host."},
			},
			func(ctx workflow.Context, t *starlark.Thread, instanceID, computeGpuMemoryFabricID string) (*OciComputeHost, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				if computeGpuMemoryFabricID == "" {
					return nil, fmt.Errorf("computeGpuMemoryFabricID is required")
				}

				// If the bcm node was already terminated, then there wouldn't be an instance OCID
				// associated with the node. In that case, we won't be able to determine the compute
				// host used by that node.
				if instanceID == "" {
					return &OciComputeHost{
						InstanceOCID: instanceID,
					}, nil
				}

				return m.getComputeHostForInstance(ctx, l, instanceID, computeGpuMemoryFabricID)
			},
		),
		"instance_compartment_ocids": scriptrt.MakeStarFn(
			"List of managed compartment OCIDs",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "compartment_ocids", Doc: "The OCIDs of the compartments."},
			},
			func(ctx workflow.Context) ([]string, error) {
				return m.instanceCompartmentOCIDs, nil
			},
		),
		"get_instance_strict": scriptrt.MakeStarFn(
			"Get exact OCI instance details and propagate lookup errors. Errors never establish instance absence or termination.",
			[]scriptrt.Param{{Name: "instance_ocid", Doc: "The immutable instance OCID to retrieve."}},
			[]scriptrt.Return{{Name: "instance", Doc: "The OCI instance details, only after a successful read."}},
			func(ctx workflow.Context, instanceOCID string) (*OciInstance, error) {
				if instanceOCID == "" || strings.TrimSpace(instanceOCID) != instanceOCID {
					return nil, fmt.Errorf("instance_ocid is required and must not contain surrounding whitespace")
				}
				res, err := m.getInstanceFn(ctx, getInstanceArgs{InstanceOCID: instanceOCID}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("get OCI instance %q: %w", instanceOCID, err)
				}
				return validateStrictInstance(instanceOCID, res)
			},
		),
		"get_instance": scriptrt.MakeStarFn(
			"Get OCI instance details by instance OCID.",
			[]scriptrt.Param{
				{Name: "instance_ocid", Doc: "The OCID of the instance to retrieve."},
			},
			[]scriptrt.Return{
				{Name: "instance", Doc: "The OCI instance details."},
			},
			func(ctx workflow.Context, instanceOCID string) (*OciInstance, error) {
				l := workflow.GetLogger(ctx)
				if instanceOCID == "" {
					l.Warn("instance_ocid is empty, returning empty instance")
					return &OciInstance{}, nil
				}

				res, err := m.getInstanceFn(ctx, getInstanceArgs{InstanceOCID: instanceOCID}).Get(ctx)
				if err != nil {
					l.Warn("failed to get instance, returning empty instance", "error", err)
					return &OciInstance{}, nil
				}

				return res.Instance, nil
			},
		),
		"get_gpu_memory_fabric": scriptrt.MakeStarFn(
			"Get OCI GPU memory fabric details by fabric OCID.",
			[]scriptrt.Param{
				{Name: "compute_gpu_memory_fabric_ocid", Doc: "The OCID of the GPU memory fabric to retrieve."},
			},
			[]scriptrt.Return{
				{Name: "fabric", Doc: "The OCI GPU memory fabric details."},
			},
			func(ctx workflow.Context, computeGpuMemoryFabricOCID string) (*OciGpuMemoryFabric, error) {
				l := workflow.GetLogger(ctx)
				if computeGpuMemoryFabricOCID == "" {
					l.Warn("compute_gpu_memory_fabric_ocid is empty, returning empty fabric")
					return &OciGpuMemoryFabric{}, nil
				}

				res, err := m.getGpuMemoryFabricFn(ctx, getGpuMemoryFabricArgs{ComputeGpuMemoryFabricOCID: computeGpuMemoryFabricOCID}).Get(ctx)
				if err != nil {
					l.Warn("failed to get gpu memory fabric, returning empty fabric", "error", err)
					return &OciGpuMemoryFabric{}, nil
				}

				return res.GpuMemoryFabric, nil
			},
		),
		"list_compute_hosts": scriptrt.MakeStarFn(
			"List OCI Compute Hosts for a given fabric with optional filtering.",
			[]scriptrt.Param{
				{Name: "compute_gpu_memory_fabric_ocid", Doc: "The OCID of the compute gpu memory fabric."},
				{Name: "lifecycle_state", Doc: "The lifecycle state of the compute host.", Optional: true, Default: ""},
				{Name: "health", Doc: "The health of the compute host.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "compute_hosts", Doc: "The list of compute hosts."},
			},
			func(ctx workflow.Context, computeGpuMemoryFabricOCID, lifecycleState, health string) ([]*OciComputeHost, error) {
				return m.ListComputeHosts(ctx, computeGpuMemoryFabricOCID, lifecycleState, health)
			},
		),
		"list_gpu_memory_fabrics": scriptrt.MakeStarFn(
			"List all GPU Memory Fabrics across configured compartments.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "fabrics", Doc: "The list of GPU memory fabrics."},
			},
			func(ctx workflow.Context) ([]*OciGpuMemoryFabricSummary, error) {
				return m.ListGpuMemoryFabrics(ctx)
			},
		),
		"list_maintenance_events": scriptrt.MakeStarFn(
			"List OCI maintenance events with optional filtering.",
			[]scriptrt.Param{
				{Name: "lifecycle_state", Doc: "The lifecycle state of the maintenance event (e.g., 'SCHEDULED', 'STARTED'). If not provided, returns events in all states.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "maintenance_events", Doc: "The list of maintenance events."},
			},
			func(ctx workflow.Context, lifecycleState string) ([]*MaintenanceEvent, error) {
				// Convert lifecycle state string to enum if provided
				var lifecycleStateEnum core.InstanceMaintenanceEventLifecycleStateEnum
				if lifecycleState != "" {
					// Validate the lifecycle state
					if state, ok := core.GetMappingInstanceMaintenanceEventLifecycleStateEnum(lifecycleState); ok {
						lifecycleStateEnum = state
					} else {
						return nil, fmt.Errorf("invalid lifecycle_state: %s. Valid values are: SCHEDULED, STARTED, PROCESSING, SUCCEEDED, FAILED, CANCELED", lifecycleState)
					}
					return m.getMaintenanceEvents(ctx, lifecycleStateEnum)
				} else {
					// Default to SCHEDULED and STARTED together
					scheduled, err := m.getMaintenanceEvents(ctx, core.InstanceMaintenanceEventLifecycleStateScheduled)
					if err != nil {
						return nil, fmt.Errorf("failed to get scheduled maintenance events: %w", err)
					}
					started, err := m.getMaintenanceEvents(ctx, core.InstanceMaintenanceEventLifecycleStateStarted)
					if err != nil {
						return nil, fmt.Errorf("failed to get started maintenance events: %w", err)
					}
					return append(scheduled, started...), nil
				}
			},
		),
		"get_maintenance_event": scriptrt.MakeStarFn(
			"Get OCI maintenance event details by event OCID.",
			[]scriptrt.Param{
				{Name: "event_ocid", Doc: "The OCID of the maintenance event to retrieve."},
			},
			[]scriptrt.Return{
				{Name: "maintenance_event", Doc: "The OCI maintenance event details."},
			},
			func(ctx workflow.Context, eventOCID string) (*MaintenanceEvent, error) {
				event, err := m.getMaintenanceEvent(ctx, eventOCID)
				if err != nil {
					return nil, fmt.Errorf("failed to get maintenance event: %w", err)
				}
				return event, nil
			},
		),
		"wait_for_maintenance_event_state": scriptrt.MakeStarFn(
			"Wait for the maintenance event state to be set to a specific value from arguments.",
			[]scriptrt.Param{
				{Name: "event_ocid", Doc: "The OCID of the maintenance event to retrieve."},
				{Name: "event_states", Doc: "The maintenance event states to wait for (e.g., 'SCHEDULED', 'STARTED', 'PROCESSING', 'SUCCEEDED', 'FAILED', 'CANCELED')"},
			},
			[]scriptrt.Return{
				{Name: "maintenance_event", Doc: "The OCI maintenance event details."},
			},
			func(ctx workflow.Context, t *starlark.Thread, eventOCID string, eventStates []string) (*MaintenanceEvent, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				event, err := m.waitForMaintenanceEventState(ctx, l, eventOCID, eventStates)
				if err != nil {
					return nil, fmt.Errorf("failed to wait for maintenance event state: %w", err)
				}
				return event, nil
			},
		),
		"start_maintenance_event": scriptrt.MakeStarFn(
			"Start OCI maintenance event time window by event OCID.",
			[]scriptrt.Param{
				{Name: "event_ocid", Doc: "The OCID of the maintenance event to update."},
			},
			[]scriptrt.Return{
				{Name: "maintenance_event", Doc: "The updated OCI maintenance event details."},
			},
			func(ctx workflow.Context, eventOCID string) (*MaintenanceEvent, error) {
				return m.startMaintenanceEvent(ctx, eventOCID)
			},
		),
		"list_firmware_bundles": scriptrt.MakeStarFn(
			"List available firmware bundles for a given platform and compartment.",
			[]scriptrt.Param{
				{Name: "platform", Doc: "The platform name (e.g., 'GPU_GB200-NVL72_S.01')."},
				{Name: "compartment_ocid", Doc: "The OCID of the compartment."},
				{Name: "is_default_bundle", Doc: "If true, return only the default firmware bundle.", Optional: true, Default: false},
				{Name: "lifecycle_state", Doc: "Filter by lifecycle state.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "firmware_bundles", Doc: "The list of firmware bundles."},
			},
			func(ctx workflow.Context, platform, compartmentOCID string, isDefaultBundle bool, lifecycleState string) ([]*OciFirmwareBundle, error) {
				if platform == "" {
					return nil, fmt.Errorf("platform is required")
				}
				if compartmentOCID == "" {
					return nil, fmt.Errorf("compartment_ocid is required")
				}

				res, err := m.listFirmwareBundlesFn(ctx, listFirmwareBundlesArgs{
					Platform:        platform,
					CompartmentOCID: compartmentOCID,
					IsDefaultBundle: isDefaultBundle,
					LifecycleState:  lifecycleState,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to list firmware bundles: %w", err)
				}

				return res.FirmwareBundles, nil
			},
		),
		"get_firmware_bundle": scriptrt.MakeStarFn(
			"Get a firmware bundle by its OCID.",
			[]scriptrt.Param{
				{Name: "firmware_bundle_ocid", Doc: "The OCID of the firmware bundle to retrieve."},
			},
			[]scriptrt.Return{
				{Name: "firmware_bundle", Doc: "The firmware bundle details."},
			},
			func(ctx workflow.Context, firmwareBundleOCID string) (*OciFirmwareBundle, error) {
				if firmwareBundleOCID == "" {
					return nil, fmt.Errorf("firmware_bundle_ocid is required")
				}

				res, err := m.getFirmwareBundleFn(ctx, getFirmwareBundleArgs{
					FirmwareBundleOCID: firmwareBundleOCID,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get firmware bundle: %w", err)
				}

				return res.FirmwareBundle, nil
			},
		),
		"update_desired_firmware_bundle_on_fabric": scriptrt.MakeStarFn(
			"Update the desired firmware bundle (customerDesiredFirmwareBundleId) and fabric_recycle_level on a compute GPU memory fabric. Returns a result with changed=True if the fabric was changed, changed=False if the desired bundle was already set (409 no-op); use this to skip scale down/up when changed is False.",
			[]scriptrt.Param{
				{Name: "compute_gpu_memory_fabric_ocid", Doc: "The OCID of the compute GPU memory fabric to update."},
				{Name: "customer_desired_firmware_bundle_id", Doc: "The OCID of the firmware bundle to set as the desired bundle on the fabric."},
				{Name: "fabric_recycle_level", Doc: "Recycle level for the fabric: FULL_RECYCLE, SKIP_RECYCLE, or OPPORTUNISTIC_FULL_RECYCLE. Defaults to FULL_RECYCLE if omitted.", Optional: true, Default: "FULL_RECYCLE"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Object with changed (True if fabric was changed, False if already set) and message (human-readable outcome)."},
			},
			func(ctx workflow.Context, computeGpuMemoryFabricOCID, customerDesiredFirmwareBundleID, fabricRecycleLevel string) (*updateDesiredFirmwareBundleOnFabricResult, error) {
				if computeGpuMemoryFabricOCID == "" {
					return nil, fmt.Errorf("compute_gpu_memory_fabric_ocid is required")
				}
				if customerDesiredFirmwareBundleID == "" {
					return nil, fmt.Errorf("customer_desired_firmware_bundle_id is required")
				}

				res, err := m.updateDesiredFirmwareBundleOnFabricFn(ctx, updateDesiredFirmwareBundleOnFabricArgs{
					ComputeGpuMemoryFabricOCID:      computeGpuMemoryFabricOCID,
					CustomerDesiredFirmwareBundleID: customerDesiredFirmwareBundleID,
					FabricRecycleLevel:              fabricRecycleLevel,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to update desired firmware bundle on fabric: %w", err)
				}

				return res, nil
			},
		),
	}
}

func (m *Module) onMaintenanceEntrypointFilter(ctx workflow.Context, args maestro.EntrypointFilterArgs) (*maestro.EntrypointFilterResult, error) {
	l := workflow.GetLogger(ctx)

	scheduled, err := m.getMaintenanceEvents(ctx, core.InstanceMaintenanceEventLifecycleStateScheduled)
	if err != nil {
		return nil, fmt.Errorf("failed to get scheduled maintenance events: %w", err)
	}
	started, err := m.getMaintenanceEvents(ctx, core.InstanceMaintenanceEventLifecycleStateStarted)
	if err != nil {
		return nil, fmt.Errorf("failed to get started maintenance events: %w", err)
	}
	events := append(scheduled, started...)

	filtered := make([]*maestro.FilteredEntrypoint, 0)

	for _, e := range args.Entrypoints {
		opts, err := scriptrt.GetEntrypointOpt[onMaintenanceOpts](e, "opts")
		if err != nil {
			l.Error("failed to get entrypoint opts", "error", err)
			continue
		}

		for _, event := range events {
			if opts.CompartmentOCID != "" && event.CompartmentID != opts.CompartmentOCID {
				continue
			}
			if opts.Category != "" && event.MaintenanceCategory != opts.Category {
				continue
			}

			if opts.ExcludeEventFn != nil {
				var handle *scriptrt.ExecuteHandle
				handle, err = scriptrt.ExecuteFn(ctx, m.rt, opts.ExcludeEventFn, map[string]any{"maintenance_event": event})
				if err != nil {
					l.Error("failed to execute exclude event fn", "error", err, "event_id", event.ID)
					continue
				}
				if handle.Value() == true {
					continue
				}
			}

			wfID := GetOnMaintenanceWorkflowID(e.ScriptName(), e.Name(), event.ID)
			wfArgs := e.Args()
			wfArgs["maintenance_event"] = event

			filtered = append(filtered, &maestro.FilteredEntrypoint{
				Entrypoint: e,
				WorkflowID: wfID,
				Args:       wfArgs,
			})
		}
	}

	return &maestro.EntrypointFilterResult{
		Filtered:     filtered,
		GlobalDedupe: true,
	}, nil
}

func (m *Module) getMaintenanceEvents(ctx workflow.Context, lifecycleState core.InstanceMaintenanceEventLifecycleStateEnum) ([]*MaintenanceEvent, error) {
	maintenanceEvents := []*MaintenanceEvent{}

	for _, compartmentOCID := range m.instanceCompartmentOCIDs {
		nextPage := ""

		for {
			res, err := m.listMaintenanceEventsFn(ctx, listMaintenanceEventsArgs{
				CompartmentOCID: compartmentOCID,
				NextPage:        nextPage,
				LifecycleState:  lifecycleState,
			}).Get(ctx)
			if err != nil {
				return nil, fmt.Errorf("failed to list maintenance events for compartment %s: %w", compartmentOCID, err)
			}

			for _, event := range res.MaintenanceEvents {
				if event.CreatedBy == core.InstanceMaintenanceEventCreatedByCustomer {
					// initiated by us, skip
					continue
				}

				correlationToken := ""
				if event.CorrelationToken != nil {
					correlationToken = *event.CorrelationToken
				}

				displayName := ""
				if event.DisplayName != nil {
					displayName = *event.DisplayName
				}

				description := ""
				if event.Description != nil {
					description = *event.Description
				}

				event := &MaintenanceEvent{
					ID:                  *event.Id,
					InstanceID:          *event.InstanceId,
					CompartmentID:       *event.CompartmentId,
					MaintenanceCategory: string(event.MaintenanceCategory),
					MaintenanceReason:   string(event.MaintenanceReason),
					InstanceAction:      string(event.InstanceAction),
					TimeWindowStart:     event.TimeWindowStart.Time,
					CanReschedule:       *event.CanReschedule,
					Description:         description,
					LifecycleState:      string(event.LifecycleState),
					CreatedBy:           string(event.CreatedBy),
					DisplayName:         displayName,
					CorrelationToken:    correlationToken,
				}

				maintenanceEvents = append(maintenanceEvents, event)
			}

			nextPage = res.NextPage

			if nextPage == "" {
				break
			}
		}
	}

	return maintenanceEvents, nil
}

func (m *Module) getMaintenanceEvent(ctx workflow.Context, eventID string) (*MaintenanceEvent, error) {
	res, err := m.getMaintenanceEventFn(ctx, getMaintenanceEventArgs{MaintenanceEventID: eventID}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get maintenance event: %w", err)
	}

	correlationToken := ""
	if res.MaintenanceEvent.CorrelationToken != nil {
		correlationToken = *res.MaintenanceEvent.CorrelationToken
	}

	displayName := ""
	if res.MaintenanceEvent.DisplayName != nil {
		displayName = *res.MaintenanceEvent.DisplayName
	}

	description := ""
	if res.MaintenanceEvent.Description != nil {
		description = *res.MaintenanceEvent.Description
	}

	// Time fields aren't mandatory
	var timeCreated, timeStarted, timeFinished time.Time

	if res.MaintenanceEvent.TimeCreated != nil {
		timeCreated = res.MaintenanceEvent.TimeCreated.Time
	}
	if res.MaintenanceEvent.TimeStarted != nil {
		timeStarted = res.MaintenanceEvent.TimeStarted.Time
	}
	if res.MaintenanceEvent.TimeFinished != nil {
		timeFinished = res.MaintenanceEvent.TimeFinished.Time
	}

	// See if we can extract a reason
	reason := "unknown"
	if res.MaintenanceEvent.AdditionalDetails != nil {
		if value, ok := res.MaintenanceEvent.AdditionalDetails["faultDetails"]; ok {
			reason = value
		}
	}

	return &MaintenanceEvent{
		ID:                  *res.MaintenanceEvent.Id,
		InstanceID:          *res.MaintenanceEvent.InstanceId,
		CompartmentID:       *res.MaintenanceEvent.CompartmentId,
		MaintenanceCategory: string(res.MaintenanceEvent.MaintenanceCategory),
		MaintenanceReason:   string(res.MaintenanceEvent.MaintenanceReason),
		InstanceAction:      string(res.MaintenanceEvent.InstanceAction),
		TimeWindowStart:     res.MaintenanceEvent.TimeWindowStart.Time,
		CanReschedule:       *res.MaintenanceEvent.CanReschedule,
		Description:         description,
		LifecycleState:      string(res.MaintenanceEvent.LifecycleState),
		CreatedBy:           string(res.MaintenanceEvent.CreatedBy),
		DisplayName:         displayName,
		TimeCreated:         timeCreated,
		TimeStarted:         timeStarted,
		TimeFinished:        timeFinished,
		CorrelationToken:    correlationToken,
		Reason:              reason,
	}, nil
}

func (m *Module) waitForMaintenanceEventState(ctx workflow.Context, l *slog.Logger, eventID string, eventStates []string) (*MaintenanceEvent, error) {
	if eventID == "" {
		return nil, fmt.Errorf("event id is required")
	}

	if len(eventStates) == 0 {
		return nil, fmt.Errorf("event states are required")
	}

	// Convert the event states to enum
	eventStatesEnum := make([]core.InstanceMaintenanceEventLifecycleStateEnum, 0)
	for _, eventState := range eventStates {
		if state, ok := core.GetMappingInstanceMaintenanceEventLifecycleStateEnum(eventState); ok {
			eventStatesEnum = append(eventStatesEnum, state)
		} else {
			return nil, fmt.Errorf("invalid event state: %s. Valid values are: SCHEDULED, STARTED, PROCESSING, SUCCEEDED, FAILED, CANCELED", eventState)
		}
	}

	l = l.With("EventID", eventID, "EventStates", eventStates)

	res, err := m.waitForMaintenanceEventStateFn(ctx, waitForMaintenanceEventStateArgs{
		MaintenanceEventID:     eventID,
		MaintenanceEventStates: eventStatesEnum,
	}).Get(ctx)
	if err != nil {
		l.Error("failed to wait for maintenance event state", "error", err)
		return nil, fmt.Errorf("failed to wait for maintenance event state: %w", err)
	}

	correlationToken := ""
	if res.MaintenanceEvent.CorrelationToken != nil {
		correlationToken = *res.MaintenanceEvent.CorrelationToken
	}

	displayName := ""
	if res.MaintenanceEvent.DisplayName != nil {
		displayName = *res.MaintenanceEvent.DisplayName
	}

	description := ""
	if res.MaintenanceEvent.Description != nil {
		description = *res.MaintenanceEvent.Description
	}

	// Time fields aren't mandatory
	var timeCreated, timeStarted, timeFinished time.Time

	if res.MaintenanceEvent.TimeCreated != nil {
		timeCreated = res.MaintenanceEvent.TimeCreated.Time
	}
	if res.MaintenanceEvent.TimeStarted != nil {
		timeStarted = res.MaintenanceEvent.TimeStarted.Time
	}
	if res.MaintenanceEvent.TimeFinished != nil {
		timeFinished = res.MaintenanceEvent.TimeFinished.Time
	}

	// See if we can extract a reason
	reason := "unknown"
	if res.MaintenanceEvent.AdditionalDetails != nil {
		if value, ok := res.MaintenanceEvent.AdditionalDetails["faultDetails"]; ok {
			reason = value
		}
	}

	return &MaintenanceEvent{
		ID:                  *res.MaintenanceEvent.Id,
		InstanceID:          *res.MaintenanceEvent.InstanceId,
		CompartmentID:       *res.MaintenanceEvent.CompartmentId,
		MaintenanceCategory: string(res.MaintenanceEvent.MaintenanceCategory),
		MaintenanceReason:   string(res.MaintenanceEvent.MaintenanceReason),
		InstanceAction:      string(res.MaintenanceEvent.InstanceAction),
		TimeWindowStart:     res.MaintenanceEvent.TimeWindowStart.Time,
		CanReschedule:       *res.MaintenanceEvent.CanReschedule,
		Description:         description,
		LifecycleState:      string(res.MaintenanceEvent.LifecycleState),
		CreatedBy:           string(res.MaintenanceEvent.CreatedBy),
		DisplayName:         displayName,
		TimeCreated:         timeCreated,
		TimeStarted:         timeStarted,
		TimeFinished:        timeFinished,
		CorrelationToken:    correlationToken,
		Reason:              reason,
	}, nil
}

func (m *Module) startMaintenanceEvent(ctx workflow.Context, eventID string) (*MaintenanceEvent, error) {
	res, err := m.startMaintenanceEventFn(ctx, startMaintenanceEventArgs{
		MaintenanceEventID: eventID,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to update maintenance event: %w", err)
	}

	return &MaintenanceEvent{
		ID:                  *res.MaintenanceEvent.Id,
		InstanceID:          *res.MaintenanceEvent.InstanceId,
		CompartmentID:       *res.MaintenanceEvent.CompartmentId,
		TimeWindowStart:     res.MaintenanceEvent.TimeWindowStart.Time,
		LifecycleState:      string(res.MaintenanceEvent.LifecycleState),
		InstanceAction:      string(res.MaintenanceEvent.InstanceAction),
		MaintenanceCategory: string(res.MaintenanceEvent.MaintenanceCategory),
		MaintenanceReason:   string(res.MaintenanceEvent.MaintenanceReason),
	}, nil
}

type OciComputeHost struct {
	InstanceOCID               string
	ComputeHostOCID            string
	ComputeHostCompartmentOCID string
	LifecycleState             string
	Health                     string
}

func (h *OciComputeHost) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"instance_id":                 scriptrt.MakeStarValue("The instance ID.", h.InstanceOCID),
		"compute_host_id":             scriptrt.MakeStarValue("The compute host ID.", h.ComputeHostOCID),
		"compute_host_compartment_id": scriptrt.MakeStarValue("The compartment ID for the compute host.", h.ComputeHostCompartmentOCID),
		"lifecycle_state":             scriptrt.MakeStarValue("The lifecycle state of the compute host.", h.LifecycleState),
		"health":                      scriptrt.MakeStarValue("The health status of the compute host.", h.Health),
	}
}

func (m *Module) getComputeHostForInstance(ctx workflow.Context, l *slog.Logger, instanceID, gpuMemoryFabricID string) (*OciComputeHost, error) {
	l = l.With("InstanceID", instanceID, "GpuMemoryFabricID", gpuMemoryFabricID)

	computeHostOCID := ""

	l.Info("getting OCI compute host")
	c, err := m.getComputeHostForInstanceFn(ctx, getComputeHostForInstanceArgs{
		// Compute Hosts live in the root compartment, not the compartment where the
		// actual instance is located nor the compute gpu memory fabric is located.
		CompartmentOCID:            m.tenancyOCID,
		ComputeGpuMemoryFabricOCID: gpuMemoryFabricID,
		InstanceOCID:               instanceID,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get compute host for instance: %w", err)
	}

	computeHostOCID = c.ComputeHostOCID

	// The instance, gpu memory cluster, and gpu memory fabric are all located in the same compartment.
	// Only the compute host is located in the root compartment, which is tenancy OCID.

	r := OciComputeHost{
		InstanceOCID: instanceID,
	}
	if computeHostOCID != "" {
		r.ComputeHostOCID = computeHostOCID
		r.ComputeHostCompartmentOCID = m.tenancyOCID
	}

	return &r, nil
}

func (m *Module) waitForAvailableComputeHost(ctx workflow.Context, l *slog.Logger, compartmentOCID, computeGpuMemoryFabricOCID string) (err error) {
	if compartmentOCID == "" {
		return fmt.Errorf("compartment id is required")
	}

	if computeGpuMemoryFabricOCID == "" {
		return fmt.Errorf("compute gpu memory fabric id is required")
	}

	l = l.With("CompartmentOCID", compartmentOCID, "ComputeGpuMemoryFabricOCID", computeGpuMemoryFabricOCID)

	l.Info("subscribing to compute host signal")
	res, err := m.createComputeHostSignalFn(ctx, signalstore.CreatePollerSignalArgs{
		Metadata: map[string]any{
			compartmentOCIDSignalKey:            compartmentOCID,
			computeGpuMemoryFabricOCIDSignalKey: computeGpuMemoryFabricOCID,
		},
	}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to create compute host signal: %w", err)
	}

	cleanupOnExit := workflow.GetVersion(ctx, "ocicompute-cleanup-host-waiter-on-exit", workflow.DefaultVersion, 1) != workflow.DefaultVersion
	if cleanupOnExit {
		defer func() {
			cleanupCtx, _ := workflow.NewDisconnectedContext(ctx)
			if _, cleanupErr := m.removeComputeHostSignalFn(cleanupCtx, signalstore.RemoveSignalArgs{SignalName: res.SignalName}, temporalutil.WithActivityScheduleToCloseTimeout(time.Minute)).Get(cleanupCtx); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("failed to remove compute host signal: %w", cleanupErr))
			}
		}()
	}
	l.Info("waiting for compute host signal")
	ok, _ := workflow.GetSignalChannel(ctx, res.SignalName).ReceiveWithTimeout(ctx, waitForAvailableComputeHostActivityMaxDuration, nil)
	if cleanupOnExit && ctx.Err() != nil {
		return ctx.Err()
	}
	if !ok {
		return fmt.Errorf("wait for compute host timed out")
	}

	if cleanupOnExit {
		return nil
	}
	l.Info("unsubscribing from compute host signal")
	if _, err := m.removeComputeHostSignalFn(ctx, signalstore.RemoveSignalArgs{
		SignalName: res.SignalName,
	}).Get(ctx); err != nil {
		return fmt.Errorf("failed to remove compute host signal: %w", err)
	}

	return nil
}

// ListComputeHosts lists compute hosts for a given fabric with optional filtering
func (m *Module) ListComputeHosts(ctx workflow.Context, computeGpuMemoryFabricOCID, lifecycleState, health string) ([]*OciComputeHost, error) {
	res, err := m.listComputeHostsFn(ctx, listComputeHostsArgs{
		CompartmentOCID:            m.tenancyOCID,
		ComputeGpuMemoryFabricOCID: computeGpuMemoryFabricOCID,
		LifecycleState:             lifecycleState,
		Health:                     health,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list compute hosts: %w", err)
	}

	return res.ComputeHosts, nil
}

func (m *Module) TenancyOCID(ctx workflow.Context) (string, error) {
	var tenancyOCID string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return m.tenancyOCID
	})
	if err := encoded.Get(&tenancyOCID); err != nil {
		return "", fmt.Errorf("failed to get tenancy_ocid from SideEffect: %w", err)
	}
	return tenancyOCID, nil
}

// ListGpuMemoryFabrics lists GPU memory fabrics across all configured compartments
func (m *Module) ListGpuMemoryFabrics(ctx workflow.Context) ([]*OciGpuMemoryFabricSummary, error) {
	var fabrics []*OciGpuMemoryFabricSummary

	for _, compartmentOCID := range m.instanceCompartmentOCIDs {
		res, err := m.listGpuMemoryFabricsFn(ctx, listGpuMemoryFabricsArgs{
			CompartmentOCID: compartmentOCID,
		}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to list gpu memory fabrics for compartment %s: %w", compartmentOCID, err)
		}
		fabrics = append(fabrics, res.Fabrics...)
	}

	return fabrics, nil
}

// validateStrictInstance accepts only a complete read of the requested
// instance. Anything else is an error so callers never see a synthetic or
// terminated-looking instance.
func validateStrictInstance(instanceOCID string, res *getInstanceResult) (*OciInstance, error) {
	if res == nil || res.Instance == nil || res.Instance.Instance == nil || res.Instance.Instance.Id == nil || *res.Instance.Instance.Id != instanceOCID || res.Instance.Instance.LifecycleState == "" {
		return nil, fmt.Errorf("OCI returned incomplete or mismatched instance details for %q", instanceOCID)
	}
	return res.Instance, nil
}
