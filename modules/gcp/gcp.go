// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gcp

import (
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	computepb "cloud.google.com/go/compute/apiv1/computepb"
	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/cspdiscovereddomainsstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// ModuleConfig configures the GCP module.
//
//moduleforms:title GCP
//moduleforms:summary Reads Compute Engine instances and reservations and runs their maintenance
type ModuleConfig struct {
	// Project is the GCP project the tenant's instances run in.
	Project string `toml:"project" form:"required"`
	// Zone is the GCP zone the instances run in, such as us-central1-a.
	Zone string `toml:"zone" form:"required"`
	// Endpoint sends Compute Engine calls to this base URL instead of the
	// Google endpoint. Tests set it.
	Endpoint string `toml:"endpoint" form:"-"`
	// PollInterval is how often the module looks for instance maintenance to
	// start the on_gcp_maintenance entrypoints, as a duration such as 5m. The
	// default is 5m.
	PollInterval string `toml:"poll_interval" form:"duration"`
	// DomainPollInterval is how often the module looks for domain maintenance
	// to start the on_gcp_domain_maintenance entrypoints, as a duration such as
	// 15m. The default is 15m.
	DomainPollInterval string `toml:"domain_poll_interval" form:"duration"`
	// BCMModuleName names the configured bcm module, such as bcm_prod, whose
	// node cloud settings list_orphan_instances compares against. Leave it
	// blank to turn list_orphan_instances off.
	BCMModuleName string `toml:"bcm_module_name"`
	// ReservationProject is the GCP project that owns the reservations. A
	// script call that passes no reservation project uses it.
	ReservationProject string `toml:"reservation_project"`
	// ReservationProjectID is the ID of the GCP project that owns the
	// reservations, which matches instances to the reservation sub-blocks
	// they run on when sub-blocks with maintenance events are listed.
	ReservationProjectID string `toml:"reservation_project_id"`
	// EnableReservationSubBlockDiscoverySchedule enables the scheduled workflow that discovers
	// GCP reservation sub-blocks and persists them to the CSP discovered domains store.
	EnableReservationSubBlockDiscoverySchedule bool `toml:"enable_reservation_sub_block_discovery_schedule"`
	// ReservationSubBlockDiscoveryInterval is the interval between discovery runs (e.g. "15m", "1h").
	// Required when enable_reservation_sub_block_discovery_schedule is set.
	ReservationSubBlockDiscoveryInterval string `toml:"reservation_sub_block_discovery_interval" form:"duration"`
}

func (config ModuleConfig) Validate() error {
	if config.Project == "" {
		return errors.New("GCP project must be set")
	}

	if config.Zone == "" {
		return errors.New("GCP zone must be set")
	}

	if config.PollInterval != "" {
		if _, err := time.ParseDuration(config.PollInterval); err != nil {
			return fmt.Errorf("failed to parse poll interval: %w", err)
		}
	}

	if config.DomainPollInterval != "" {
		if _, err := time.ParseDuration(config.DomainPollInterval); err != nil {
			return fmt.Errorf("failed to parse domain poll interval: %w", err)
		}
	}

	if config.EnableReservationSubBlockDiscoverySchedule {
		if config.ReservationSubBlockDiscoveryInterval == "" {
			return errors.New("reservation_sub_block_discovery_interval must be set when enable_reservation_sub_block_discovery_schedule is set")
		}
		if d, err := time.ParseDuration(config.ReservationSubBlockDiscoveryInterval); err != nil {
			return fmt.Errorf("invalid reservation_sub_block_discovery_interval: %w", err)
		} else if d <= 0 {
			return errors.New("reservation_sub_block_discovery_interval must be > 0")
		}
	}

	return nil
}

func NewModule(config *ModuleConfig, temporalWorker worker.Worker, getEntrypoints entrypointpoller.GetEntrypointsFunc, executeWorkflow entrypointpoller.ExecuteWorkflowFunc, bcmModule *bcm.Module, cspStore cspdiscovereddomainsstore.CSPDiscoveredDomainsStore, kg knowledge.Graph) (*Module, error) {
	ga := &gcpActivities{
		clientProvider: newLazyGCPClientProvider(config),
		config:         config,
		bcmNodeFetcher: bcmModule,
	}

	var bcmInventoryProvider bcm.InventoryProvider
	if bcmModule != nil {
		bcmInventoryProvider = bcmModule
	}
	mod := &Module{config: config}

	mod.describeInstanceFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "describe_instance", ga.DescribeInstance, temporalutil.DefaultFastTimeout)
	mod.listInstancesFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "list_instances", ga.ListInstances, temporalutil.DefaultFastTimeout)
	mod.listInstancesPageFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "list_instances_page", ga.ListInstancesPage, temporalutil.DefaultFastTimeout)
	mod.resetInstanceFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "reset_instance", ga.ResetInstance, temporalutil.DefaultFastTimeout)
	mod.startInstanceFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "start_instance", ga.StartInstance, temporalutil.DefaultFastTimeout)
	mod.reportHostAsFaultyFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "report_host_as_faulty", ga.ReportHostAsFaulty, temporalutil.DefaultFastTimeout)
	mod.checkOperationDoneFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "check_operation_done", ga.CheckOperationDone, temporalutil.Timeout{
		StartToClose:    time.Minute,
		ScheduleToClose: time.Hour,
	}, temporalutil.WithSlowPollingRetryPolicy())
	mod.checkInstanceHasStatusFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "check_instance_has_status", ga.CheckInstanceHasStatus, temporalutil.DefaultFastTimeout)
	mod.checkRepairEventFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "check_repair_event", ga.CheckRepairEvent, temporalutil.DefaultFastTimeout)
	mod.checkInstanceRunningFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "check_instance_running", ga.CheckInstanceRunning, temporalutil.Timeout{
		StartToClose:    time.Minute,
		ScheduleToClose: 4 * 7 * 24 * time.Hour,
	}, temporalutil.WithSlowPollingRetryPolicy())
	mod.getInstancesWithMaintenanceEventsFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "get_instances_with_maintenance_events", ga.GetInstancesWithMaintenanceEvents, temporalutil.DefaultFastTimeout)
	// This activity traverses every reservation/block/sub-block serially and may
	// issue an instances.List per pending sub-block, so one attempt can take
	// several minutes at fleet scale. Parallelizing the traversal is a separate
	// follow-up; for now just give it enough room to finish in one attempt.
	mod.getSubblocksWithMaintenanceEventsFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "get_subblocks_with_maintenance_events", ga.GetSubblocksWithMaintenanceEvents, temporalutil.Timeout{
		StartToClose:    10 * time.Minute,
		ScheduleToClose: 30 * time.Minute,
	})
	mod.performMaintenanceFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "perform_maintenance", ga.PerformMaintenance, temporalutil.DefaultFastTimeout)
	mod.checkInstanceHasNoMaintenanceFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "check_instance_has_no_maintenance", ga.CheckInstanceHasNoMaintenance, temporalutil.Timeout{
		StartToClose:    time.Minute,
		ScheduleToClose: 4 * 7 * 24 * time.Hour,
	}, temporalutil.WithSlowPollingRetryPolicy())
	mod.checkDomainInfraHealthyFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "check_domain_infra_healthy", ga.CheckDomainInfraHealthy, temporalutil.Timeout{
		StartToClose:    time.Minute,
		ScheduleToClose: 4 * 7 * 24 * time.Hour,
	}, temporalutil.WithSlowPollingRetryPolicy())
	mod.performMaintenanceOnSubBlockFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "perform_maintenance_on_subblock", ga.PerformMaintenanceOnSubBlock, temporalutil.DefaultFastTimeout)
	mod.reportFaultySubBlockFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "report_faulty_subblock", ga.ReportFaultySubBlock, temporalutil.DefaultFastTimeout)
	mod.describeSubBlockFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "describe_subblock", ga.DescribeSubBlock, temporalutil.DefaultFastTimeout)
	mod.listReservationsFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "list_reservations", ga.ListReservations, temporalutil.DefaultFastTimeout)
	mod.listReservationBlocksFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "list_reservation_blocks", ga.ListReservationBlocks, temporalutil.DefaultFastTimeout)
	mod.listReservationSubBlocksFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "list_reservation_sub_blocks", ga.ListReservationSubBlocks, temporalutil.DefaultFastTimeout)
	if bcmModule != nil {
		mod.fetchBCMCloudSelfLinksFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "fetch_bcm_cloud_self_links", ga.FetchBCMCloudSelfLinks, temporalutil.DefaultFastTimeout)
	}

	pollInterval := 5 * time.Minute
	if config.PollInterval != "" {
		parsedPollInterval, err := time.ParseDuration(config.PollInterval)
		if err != nil {
			return nil, fmt.Errorf("failed to parse poll interval: %w", err)
		}
		pollInterval = parsedPollInterval
	}

	domainPollInterval := 15 * time.Minute
	if config.DomainPollInterval != "" {
		parsedDomainPollInterval, err := time.ParseDuration(config.DomainPollInterval)
		if err != nil {
			return nil, fmt.Errorf("failed to parse domain poll interval: %w", err)
		}
		domainPollInterval = parsedDomainPollInterval
	}

	if getEntrypoints != nil && executeWorkflow != nil {
		mod.poller = entrypointpoller.New(
			"gcp",
			scriptrt.EntrypointTypeOnGCPMaintenance,
			mod.onMaintenanceEntrypointFilter,
			pollInterval,
			getEntrypoints,
			executeWorkflow,
			temporalWorker.TaskQueue(),
		)
		temporalWorker.RegisterWorkflow(mod.poller.WorkflowName(), mod.poller.Workflow())

		mod.domainPoller = entrypointpoller.New(
			"gcp",
			scriptrt.EntrypointTypeOnGCPDomainMaintenance,
			mod.onDomainMaintenanceEntrypointFilter,
			domainPollInterval,
			getEntrypoints,
			executeWorkflow,
			temporalWorker.TaskQueue(),
		)
		temporalWorker.RegisterWorkflow(mod.domainPoller.WorkflowName(), mod.domainPoller.Workflow())
	}

	if config.EnableReservationSubBlockDiscoverySchedule {
		if cspStore == nil {
			return nil, fmt.Errorf("enable_reservation_sub_block_discovery_schedule requires a CSP store")
		}
		gcpCSPActivities := &gcpCSPDiscoveryActivities{
			store:                cspStore,
			kg:                   kg,
			bcmInventoryProvider: bcmInventoryProvider,
			listInstancesPage:    ga.ListInstancesPage,
		}
		mod.insertGcpCSPDomainSnapshotFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "insert_gcp_csp_domain_snapshot", gcpCSPActivities.insertGcpCSPDomainSnapshot, temporalutil.DefaultFastTimeout)
		mod.upsertGcpCSPDiscoveredDomainsFn = temporalutil.RegisterActivity(temporalWorker, "gcp", "upsert_gcp_csp_discovered_domains", gcpCSPActivities.upsertGcpCSPDiscoveredDomains, temporalutil.DefaultSlowTimeout)
		discoverInterval, err := time.ParseDuration(config.ReservationSubBlockDiscoveryInterval)
		if err != nil {
			return nil, fmt.Errorf("invalid reservation_sub_block_discovery_interval: %w", err)
		}
		mod.discoverGcpSubBlocksInterval = discoverInterval
		mod.discoverGcpSubBlocksScheduleEnabled = true
		temporalWorker.RegisterWorkflow(DiscoverGcpSubBlocksWorkflowName, mod.discoverGcpReservationSubBlocks)
	}

	return mod, nil
}

type Module struct {
	config                              *ModuleConfig
	poller                              *entrypointpoller.Poller
	domainPoller                        *entrypointpoller.Poller
	describeInstanceFn                  temporalutil.ExecuteActivityFunc[describeInstanceArgs, describeInstanceResult]
	listInstancesFn                     temporalutil.ExecuteActivityFunc[listInstancesArgs, listInstancesResult]
	listInstancesPageFn                 temporalutil.ExecuteActivityFunc[listInstancesPageArgs, listInstancesPageResult]
	resetInstanceFn                     temporalutil.ExecuteActivityFunc[resetInstanceArgs, resetInstanceResult]
	startInstanceFn                     temporalutil.ExecuteActivityFunc[startInstanceArgs, startInstanceResult]
	reportHostAsFaultyFn                temporalutil.ExecuteActivityFunc[reportHostAsFaultyArgs, reportHostAsFaultyResult]
	checkOperationDoneFn                temporalutil.ExecuteActivityFunc[checkOperationDoneArgs, checkOperationDoneResult]
	checkInstanceHasStatusFn            temporalutil.ExecuteActivityFunc[checkInstanceHasStatusArgs, checkInstanceHasStatusResult]
	checkRepairEventFn                  temporalutil.ExecuteActivityFunc[checkRepairEventArgs, checkRepairEventResult]
	checkInstanceRunningFn              temporalutil.ExecuteActivityFunc[checkInstanceRunningArgs, checkInstanceRunningResult]
	getInstancesWithMaintenanceEventsFn temporalutil.ExecuteActivityFunc[getInstancesWithMaintenanceEventsArgs, getInstancesWithMaintenanceEventsResult]
	performMaintenanceFn                temporalutil.ExecuteActivityFunc[performMaintenanceArgs, performMaintenanceResult]
	checkInstanceHasNoMaintenanceFn     temporalutil.ExecuteActivityFunc[checkInstanceHasNoMaintenanceArgs, checkInstanceHasNoMaintenanceResult]
	checkDomainInfraHealthyFn           temporalutil.ExecuteActivityFunc[checkDomainInfraHealthyArgs, checkDomainInfraHealthyResult]
	performMaintenanceOnSubBlockFn      temporalutil.ExecuteActivityFunc[performMaintenanceOnSubBlockArgs, performMaintenanceOnSubBlockResult]
	reportFaultySubBlockFn              temporalutil.ExecuteActivityFunc[reportFaultySubBlockArgs, reportFaultySubBlockResult]
	describeSubBlockFn                  temporalutil.ExecuteActivityFunc[describeSubBlockArgs, describeSubBlockResult]
	listReservationsFn                  temporalutil.ExecuteActivityFunc[listReservationsArgs, listReservationsResult]
	listReservationBlocksFn             temporalutil.ExecuteActivityFunc[listReservationBlocksArgs, listReservationBlocksResult]
	listReservationSubBlocksFn          temporalutil.ExecuteActivityFunc[listReservationSubBlocksArgs, listReservationSubBlocksResult]
	getSubblocksWithMaintenanceEventsFn temporalutil.ExecuteActivityFunc[getSubblocksWithMaintenanceEventsArgs, getSubblocksWithMaintenanceEventsResult]
	fetchBCMCloudSelfLinksFn            temporalutil.ExecuteActivityFunc[fetchBCMCloudSelfLinksArgs, fetchBCMCloudSelfLinksResult]

	discoverGcpSubBlocksScheduleEnabled bool
	discoverGcpSubBlocksInterval        time.Duration
	insertGcpCSPDomainSnapshotFn        temporalutil.ExecuteActivityFunc[insertGcpCSPDomainSnapshotArgs, struct{}]
	upsertGcpCSPDiscoveredDomainsFn     temporalutil.ExecuteActivityFunc[upsertGcpCSPDiscoveredDomainsArgs, struct{}]
}

func (sm *Module) getReservationProject(ctx workflow.Context) (string, error) {
	var reservationProject string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return sm.config.ReservationProject
	})
	if err := encoded.Get(&reservationProject); err != nil {
		return "", fmt.Errorf("failed to get reservation_project from SideEffect: %w", err)
	}
	return reservationProject, nil
}

func (sm *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	var specs []client.ScheduleOptions
	if sm.poller != nil {
		specs = append(specs, sm.poller.ScheduleSpec(taskQueue))
	}
	if sm.domainPoller != nil {
		specs = append(specs, sm.domainPoller.ScheduleSpec(taskQueue))
	}
	if sm.discoverGcpSubBlocksScheduleEnabled {
		specs = append(specs, client.ScheduleOptions{
			ID: DiscoverGcpSubBlocksScheduleID,
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: sm.discoverGcpSubBlocksInterval}},
			},
			Action: &client.ScheduleWorkflowAction{
				ID:       DiscoverGcpSubBlocksScheduleID,
				Workflow: DiscoverGcpSubBlocksWorkflowName,
				RetryPolicy: &temporal.RetryPolicy{
					MaximumAttempts:    3,
					InitialInterval:    5 * time.Second,
					BackoffCoefficient: 2,
				},
				TaskQueue: taskQueue,
			},
		})
	}
	return specs
}

func (sm *Module) Doc() string {
	return "This module provides utilities for interacting with GCP Compute Engine."
}

func (sm *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("This struct represents a GCP compute instance.", &Instance{}),
		scriptrt.MakeStarType("This struct represents a network interface of a GCP compute instance.", &NetworkInterface{}),
		scriptrt.MakeStarType("This struct represents a GCP maintenance event.", &MaintenanceEvent{}),
		scriptrt.MakeStarType("This struct represents a GCP reservation sub-block with capacity information.", &ReservationSubBlockInfo{}),
		scriptrt.MakeStarType("This struct pairs a reservation sub-block with its pending grouped maintenance event and a sample instance from the sub-block.", &SubblockMaintenanceEvent{}),
		scriptrt.MakeStarType("The result of reporting a GCE host as faulty.", &RepairFaultyHostResult{}),
	}
}

func (s *SubblockMaintenanceEvent) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"subblock":          scriptrt.MakeStarValue("The reservation sub-block info.", s.SubblockInfo),
		"maintenance_event": scriptrt.MakeStarValue("The upcoming grouped maintenance event.", s.MaintenanceEvent),
		"instance":          scriptrt.MakeStarValue("A sample instance running in the sub-block.", s.Instance),
	}
}

// RepairFaultyHostResult identifies the provider operation created for a
// repair attempt. Submitted is false when the instance was already repairing.
type RepairFaultyHostResult struct {
	OperationName string
	RequestID     string
	Submitted     bool
}

func (r *RepairFaultyHostResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"operation_name": scriptrt.MakeStarValue("The GCE operation name, or an empty string when no report was submitted.", r.OperationName),
		"request_id":     scriptrt.MakeStarValue("The stable UUID used for this submission attempt.", r.RequestID),
		"submitted":      scriptrt.MakeStarValue("Whether this call submitted a new report-host-as-faulty request.", r.Submitted),
	}
}

func parseFaultBehavior(behavior string) (computepb.InstancesReportHostAsFaultyRequestFaultReason_Behavior, error) {
	behaviorInt, ok := computepb.InstancesReportHostAsFaultyRequestFaultReason_Behavior_value[behavior]
	if ok && behaviorInt == int32(computepb.InstancesReportHostAsFaultyRequestFaultReason_UNDEFINED_BEHAVIOR) {
		ok = false
	}
	if !ok {
		return computepb.InstancesReportHostAsFaultyRequestFaultReason_UNDEFINED_BEHAVIOR, fmt.Errorf("unexpected behavior passed, got %s", behavior)
	}
	return computepb.InstancesReportHostAsFaultyRequestFaultReason_Behavior(behaviorInt), nil
}

func parseFaultReason(behavior, description string) (reportHostAsFaultyReason, error) {
	parsedBehavior, err := parseFaultBehavior(behavior)
	if err != nil {
		return reportHostAsFaultyReason{}, err
	}
	if strings.TrimSpace(description) == "" {
		return reportHostAsFaultyReason{}, fmt.Errorf("fault reason description is required")
	}

	return reportHostAsFaultyReason{
		Behavior:    parsedBehavior,
		Description: description,
	}, nil
}

func parseFaultReasons(reasons []map[string]string) ([]reportHostAsFaultyReason, error) {
	if len(reasons) == 0 {
		return nil, fmt.Errorf("at least one fault reason is required")
	}

	parsed := make([]reportHostAsFaultyReason, 0, len(reasons))
	for index, reason := range reasons {
		if len(reason) != 2 {
			return nil, fmt.Errorf("fault reason %d must contain exactly behavior and description", index)
		}
		behavior, hasBehavior := reason["behavior"]
		description, hasDescription := reason["description"]
		if !hasBehavior || !hasDescription {
			return nil, fmt.Errorf("fault reason %d must contain behavior and description", index)
		}
		parsedReason, err := parseFaultReason(behavior, description)
		if err != nil {
			return nil, fmt.Errorf("invalid fault reason %d: %w", index, err)
		}
		parsed = append(parsed, parsedReason)
	}
	return parsed, nil
}

func parseStarFaultReasons(reasons []any) ([]reportHostAsFaultyReason, error) {
	typedReasons := make([]map[string]string, len(reasons))
	for index, rawReason := range reasons {
		reason, ok := rawReason.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("fault reason %d must be a dictionary", index)
		}
		if len(reason) != 2 {
			return nil, fmt.Errorf("fault reason %d must contain exactly behavior and description", index)
		}
		rawBehavior, hasBehavior := reason["behavior"]
		rawDescription, hasDescription := reason["description"]
		if !hasBehavior || !hasDescription {
			return nil, fmt.Errorf("fault reason %d must contain behavior and description", index)
		}
		behavior, behaviorOK := rawBehavior.(string)
		description, descriptionOK := rawDescription.(string)
		if !behaviorOK || !descriptionOK {
			return nil, fmt.Errorf("fault reason %d behavior and description must be strings", index)
		}
		typedReasons[index] = map[string]string{"behavior": behavior, "description": description}
	}
	return parseFaultReasons(typedReasons)
}

func newRepairRequestID(ctx workflow.Context) (string, error) {
	encoded := workflow.SideEffect(ctx, func(workflow.Context) any {
		return uuid.NewString()
	})
	var requestID string
	if err := encoded.Get(&requestID); err != nil {
		return "", fmt.Errorf("failed to create repair request ID: %w", err)
	}
	return requestID, nil
}

func (sm *Module) repairFaultyHost(
	ctx workflow.Context,
	l *slog.Logger,
	instanceName string,
	faultReasons []reportHostAsFaultyReason,
	zone string,
	useRepairEvent bool,
	singleReasonFields bool,
) (*RepairFaultyHostResult, error) {
	if len(faultReasons) == 0 {
		return nil, fmt.Errorf("at least one fault reason is required")
	}

	describeResult, err := sm.describeInstanceFn(ctx, describeInstanceArgs{
		InstanceName: instanceName,
		Zone:         zone,
	}).Get(ctx)
	if err != nil {
		l.Error("activity failed", slog.String("error", err.Error()))
		return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
	}

	instance := describeResult.Instance
	if instance.GetStatus() != computepb.Instance_REPAIRING.String() && instance.GetStatus() != computepb.Instance_RUNNING.String() {
		return nil, fmt.Errorf("instance must be in the repairing or running state, got %s", instance.GetStatus())
	}

	result := &RepairFaultyHostResult{}
	var reportedAt time.Time
	reported := false
	if instance.GetStatus() == computepb.Instance_RUNNING.String() {
		l.Info("instance is running, reporting host as faulty")
		reported = true

		rateLimitRetryVersion := workflow.GetVersion(ctx, "gcp_repair_faulty_host_rate_limit_retry", workflow.DefaultVersion, 1)
		requestIDVersion := workflow.GetVersion(ctx, "gcp_repair_faulty_host_request_id", workflow.DefaultVersion, 1)
		maxAttempts := 1
		if rateLimitRetryVersion != workflow.DefaultVersion {
			maxAttempts = 8
		}
		for attempt := 0; attempt < maxAttempts; attempt++ {
			requestID := ""
			if requestIDVersion != workflow.DefaultVersion {
				requestID, err = newRepairRequestID(ctx)
				if err != nil {
					return nil, err
				}
			}

			reportArgs := reportHostAsFaultyArgs{
				InstanceName: instanceName,
				Zone:         zone,
				RequestID:    requestID,
			}
			// Scalar reason fields keep activity arguments deterministic when
			// replaying histories created by repair_faulty_host.
			if singleReasonFields {
				reportArgs.Behavior = faultReasons[0].Behavior
				reportArgs.Description = faultReasons[0].Description
			} else {
				reportArgs.FaultReasons = faultReasons
			}

			reportedAt = workflow.Now(ctx)
			reportResult, reportErr := sm.reportHostAsFaultyFn(ctx, reportArgs).Get(ctx)
			if reportErr != nil {
				l.Error("activity failed", slog.String("error", reportErr.Error()))
				return nil, fmt.Errorf("failed to wait for activity to finish: %w", reportErr)
			}
			result.OperationName = reportResult.OperationName
			result.RequestID = requestID
			result.Submitted = true

			_, checkErr := sm.checkOperationDoneFn(ctx, checkOperationDoneArgs{
				OperationName: reportResult.OperationName,
				Zone:          zone,
			}).Get(ctx)
			if checkErr == nil {
				break
			}

			var appErr *temporal.ApplicationError
			if rateLimitRetryVersion != workflow.DefaultVersion && errors.As(checkErr, &appErr) && appErr.Type() == "OPERATION_RATE_EXCEEDED" {
				if attempt == maxAttempts-1 {
					return nil, fmt.Errorf("repair operation rate exceeded after %d attempts: %w", maxAttempts, checkErr)
				}
				cooldown := time.Duration(1<<min(attempt, 3)) * 15 * time.Minute
				l.Warn("repair operation rate exceeded, cooling down before retry",
					slog.Duration("cooldown", cooldown),
					slog.Int("attempt", attempt+1),
					slog.Int("max_attempts", maxAttempts))
				if sleepErr := workflow.Sleep(ctx, cooldown); sleepErr != nil {
					return nil, sleepErr
				}
				continue
			}
			l.Error("activity failed", slog.String("error", checkErr.Error()))
			return nil, fmt.Errorf("failed to wait for activity to finish: %w", checkErr)
		}
	} else {
		l.Info("instance is not running, skipping report host as faulty")
	}

	repairEventVersion := workflow.GetVersion(ctx, "gcp_repair_faulty_host_use_repair_event", workflow.DefaultVersion, 1)
	if repairEventVersion != workflow.DefaultVersion && useRepairEvent && reported {
		l.Info("waiting for a repair event", slog.Time("since", reportedAt))
		_, err = sm.checkRepairEventFn(ctx, checkRepairEventArgs{
			InstanceName: instanceName,
			Zone:         zone,
			Since:        reportedAt,
		}).Get(ctx)
		if err != nil {
			l.Error("activity failed", slog.String("error", err.Error()))
			return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
		}
	} else {
		l.Info("waiting for instance to be in the repairing state")
		_, err = sm.checkInstanceHasStatusFn(ctx, checkInstanceHasStatusArgs{
			InstanceName: instanceName,
			Zone:         zone,
			Status:       computepb.Instance_REPAIRING,
		}).Get(ctx)
		if err != nil {
			l.Error("activity failed", slog.String("error", err.Error()))
			return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
		}
	}

	_, err = sm.checkInstanceRunningFn(ctx, checkInstanceRunningArgs{
		InstanceName: instanceName,
		Zone:         zone,
	}).Get(ctx)
	if err != nil {
		l.Error("activity failed", slog.String("error", err.Error()))
		return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
	}

	return result, nil
}

func (sm *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"list_reservation_subblocks": scriptrt.MakeStarFn(
			"List all reservation sub-blocks across all reservations and blocks.",
			[]scriptrt.Param{
				{Name: "project", Doc: "The GCP project that owns the reservations. Defaults to the configured project.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "subblock_details", Doc: "List of sub-block details across all reservations."},
			},
			func(ctx workflow.Context, t *starlark.Thread, project string) ([]*ReservationSubBlockInfo, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				details, err := sm.listAllReservationSubBlocks(ctx, project)
				if err != nil {
					return nil, err
				}
				l.Info("activity completed successfully", slog.Int("count", len(details)))
				return details, nil
			},
		),
		"describe_instance": scriptrt.MakeStarFn(
			"Describe a GCE instance.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to describe."},
				{Name: "zone", Doc: "The zone of the instance.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "instance", Doc: "The instance info object."},
			},
			func(ctx workflow.Context, t *starlark.Thread, instanceName string, zone string) (*Instance, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				l.Info("describing instance", slog.String("instance_name", instanceName), slog.String("zone", zone))

				l.Info("waiting for activity to complete")
				result, err := sm.describeInstanceFn(ctx, describeInstanceArgs{
					InstanceName: instanceName,
					Zone:         zone,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				return ConvertComputePBInstanceToInstance(result.Instance), nil
			},
		),
		"get_instances": scriptrt.MakeStarFn(
			"Get all GCE instances in a project.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "instances", Doc: "The instances in the project."},
			},
			func(ctx workflow.Context, t *starlark.Thread) (map[string]map[string]interface{}, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				l.Info("getting instances using pagination")
				instances := make(map[string]map[string]interface{})
				// Regex pattern to match "-v#-"
				versionPattern := regexp.MustCompile(`-v\d+-`)

				pageToken := ""
				for {
					resp, err := sm.listInstancesPageFn(ctx, listInstancesPageArgs{
						InstanceFilter: "",
						PageToken:      pageToken,
					}).Get(ctx)
					if err != nil {
						l.Error("activity failed", slog.String("error", err.Error()))
						return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
					}

					// Process instances from this page
					for _, instance := range resp.Instances {
						hostname := ""
						// NOTE: this depends on the naming scheme of instances, thus must be updated if the naming scheme changes
						if match := versionPattern.FindStringIndex(instance.Name); match != nil {
							// Take everything after the "-v#-" pattern
							hostname = instance.Name[match[1]:]
						}

						instances[instance.Name] = map[string]interface{}{
							"datacenter_node_id": strconv.FormatUint(instance.ID, 10), // Convert uint64 to string for noderegistry compatibility
							"hostname":           hostname,
							"ip":                 "",
						}
					}

					if resp.NextPageToken == "" {
						break
					}
					pageToken = resp.NextPageToken
				}

				l.Info("activity completed successfully", "total_instances", len(instances))
				return instances, nil
			},
		),
		"get_instance_maintenance_event": scriptrt.MakeStarFn(
			"Get the maintenance event for a GCE instance. If the instance has an upcoming or ongoing maintenance event, this function will return the maintenance event. If the instance does not have a maintenance event, this function will return nil.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to get the maintenance event for."},
			},
			[]scriptrt.Return{
				{Name: "maintenance_event", Doc: "The maintenance event for the instance."},
			},
			func(ctx workflow.Context, t *starlark.Thread, instanceName string) (*MaintenanceEvent, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				l.Info("getting maintenance event for instance", slog.String("instance_name", instanceName))

				result, err := sm.describeInstanceFn(ctx, describeInstanceArgs{
					InstanceName: instanceName,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				if result.Instance.ResourceStatus == nil || result.Instance.ResourceStatus.UpcomingMaintenance == nil {
					return nil, nil
				}

				return convertComputePBInstanceToMaintenanceEvent(result.Instance.ResourceStatus.UpcomingMaintenance), nil
			},
		),
		// TODO: remove reservation_project/zone from list_reservation_subblocks, get_subblock_maintenance_event, describe_subblock, check_domain_infra_healthy, perform_maintenance_on_domain and update the breakfix.star call site
		"get_subblock_maintenance_event": scriptrt.MakeStarFn(
			"Get the grouped maintenance event for a reservation sub-block. If the sub-block has an upcoming or ongoing grouped maintenance event, this function will return the maintenance event. If the sub-block does not have one, this function will return nil.",
			[]scriptrt.Param{
				{Name: "reservation", Doc: "The reservation name."},
				{Name: "subblock", Doc: "The sub-block name (for example, from instance.resource_status.physical_host_topology.subblock)."},
				{Name: "block", Doc: "The reservation block name (for example, from instance.resource_status.physical_host_topology.block)."},
				{Name: "reservation_project", Doc: "The project that owns the reservation. If omitted and reservation is a full URL, it is inferred from the URL.", Optional: true, Default: ""},
				{Name: "zone", Doc: "The zone of the reservation.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "maintenance_event", Doc: "The grouped maintenance event for the reservation sub-block."},
			},
			func(ctx workflow.Context, t *starlark.Thread, reservation string, subBlock string, block string, reservationProject string, zone string) (*MaintenanceEvent, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				l.Info("getting maintenance event for reservation sub-block",
					slog.String("reservation", reservation),
					slog.String("block", block),
					slog.String("subblock", subBlock),
					slog.String("reservation_project", reservationProject),
					slog.String("zone", zone))

				result, err := sm.describeSubBlockFn(ctx, describeSubBlockArgs{
					Reservation:        reservation,
					Block:              block,
					SubBlock:           subBlock,
					ReservationProject: reservationProject,
					Zone:               zone,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return nil, fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				if result.SubBlock == nil || result.SubBlock.GetReservationSubBlockMaintenance() == nil || result.SubBlock.GetReservationSubBlockMaintenance().GetUpcomingGroupMaintenance() == nil {
					return nil, nil
				}

				return convertComputePBInstanceToMaintenanceEvent(result.SubBlock.GetReservationSubBlockMaintenance().GetUpcomingGroupMaintenance()), nil
			},
		),
		"reset_instance": scriptrt.MakeStarFn(
			"Reset a GCE instance.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to reset."},
				{Name: "zone", Doc: "The zone of the instance.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, instanceName string, zone string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("resetting instance", slog.String("instance_name", instanceName), slog.String("zone", zone))

				l.Info("waiting for activity to complete")
				result, err := sm.resetInstanceFn(ctx, resetInstanceArgs{
					InstanceName: instanceName,
					Zone:         zone,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				_, err = sm.checkOperationDoneFn(ctx, checkOperationDoneArgs{
					OperationName: result.OperationName,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				return nil
			},
		),
		"start_instance": scriptrt.MakeStarFn(
			"Start a stopped GCE instance and wait for the start operation to finish. The instance must already be in a stopped state (STOPPED, TERMINATED, or SUSPENDED); calling this on a RUNNING instance is a no-op from GCP's perspective. Pair with wait_until_instance_running to confirm the instance reaches the running state after start.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to start."},
				{Name: "zone", Doc: "The zone of the instance.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, instanceName string, zone string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("starting instance", slog.String("instance_name", instanceName), slog.String("zone", zone))

				result, err := sm.startInstanceFn(ctx, startInstanceArgs{
					InstanceName: instanceName,
					Zone:         zone,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}

				_, err = sm.checkOperationDoneFn(ctx, checkOperationDoneArgs{
					OperationName: result.OperationName,
					Zone:          zone,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				return nil
			},
		),
		"FAULTY_BEHAVIOR_PERFORMANCE":             scriptrt.MakeStarValue("Possible value for 'behavior' in 'repair_faulty_host'. Corresponds to value 'PERFOMANCE'", "PERFORMANCE"),
		"FAULTY_BEHAVIOR_SILENT_DATA_CORRUPTION":  scriptrt.MakeStarValue("Possible value for 'behavior' in 'repair_faulty_host'. Corresponds to value 'SILENT_DATA_CORRUPTION'", "SILENT_DATA_CORRUPTION"),
		"FAULTY_BEHAVIOR_UNRECOVERABLE_GPU_ERROR": scriptrt.MakeStarValue("Possible value for 'behavior' in 'repair_faulty_host'. Corresponds to value 'UNRECOVERABLE_GPU_ERROR'", "UNRECOVERABLE_GPU_ERROR"),
		"FAULTY_BEHAVIOR_BEHAVIOR_UNSPECIFIED":    scriptrt.MakeStarValue("Possible value for 'behavior' in 'repair_faulty_host'. Corresponds to value 'BEHAVIOR_UNSPECIFIED'", "BEHAVIOR_UNSPECIFIED"),
		"repair_faulty_host": scriptrt.MakeStarFn(
			"Report a host as faulty, then wait for it to be running again. If the instance is already repairing, this function will skip the report host as faulty step and just wait for it to be running again.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to report as faulty."},
				{Name: "behavior", Doc: "The faulty behavior that the node is exhibiting. Possible values: 'PERFORMANCE', 'SILENT_DATA_CORRUPTION', 'UNRECOVERABLE_GPU_ERROR', 'BEHAVIOR_UNSPECIFIED'"},
				{Name: "description", Doc: "A description of the faulty behavior that the node is exhibiting."},
				{Name: "zone", Doc: "The zone of the instance.", Optional: true, Default: ""},
				{Name: "use_repair_event", Doc: "When true, confirm the repair by looking for a repair event in the Cloud Logging audit log instead of polling for the transient REPAIRING status. Avoids a race where the instance passes through REPAIRING faster than the status poll can observe.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, instanceName, behavior, description, zone string, useRepairEvent bool) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("reporting host as faulty",
					slog.String("instance_name", instanceName),
					slog.String("behavior", behavior),
					slog.String("description", description),
					slog.String("zone", zone))

				parsedBehavior, err := parseFaultBehavior(behavior)
				if err != nil {
					return err
				}
				_, err = sm.repairFaultyHost(ctx, l, instanceName, []reportHostAsFaultyReason{{
					Behavior:    parsedBehavior,
					Description: description,
				}}, zone, useRepairEvent, true)
				return err
			},
		),
		"repair_faulty_host_with_reasons": scriptrt.MakeStarFn(
			"Report a host as faulty with one or more fault reasons, wait for repair to finish, and return the stable request ID and provider operation name. Each reason must be a dict containing behavior and description. "+
				"Example: gcp.repair_faulty_host_with_reasons('instance-1', [{'behavior': gcp.FAULTY_BEHAVIOR_UNRECOVERABLE_GPU_ERROR, 'description': 'log_path:gs://bucket/object'}], zone = 'us-central1-a').",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to report as faulty."},
				{Name: "fault_reasons", Doc: "A nonempty list of dicts with behavior and description keys."},
				{Name: "zone", Doc: "The zone of the instance.", Optional: true, Default: ""},
				{Name: "use_repair_event", Doc: "When true, confirm repair through a Cloud Logging repair event instead of polling for the transient REPAIRING status.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The submitted operation name and stable request ID."},
			},
			func(ctx workflow.Context, t *starlark.Thread, instanceName string, reasons []any, zone string, useRepairEvent bool) (*RepairFaultyHostResult, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				faultReasons, err := parseStarFaultReasons(reasons)
				if err != nil {
					return nil, err
				}
				l.Info("reporting host as faulty with multiple reasons",
					slog.String("instance_name", instanceName),
					slog.Int("fault_reason_count", len(faultReasons)),
					slog.String("zone", zone))

				return sm.repairFaultyHost(ctx, l, instanceName, faultReasons, zone, useRepairEvent, false)
			},
		),
		"wait_until_instance_running": scriptrt.MakeStarFn(
			"Wait until a GCE instance is running.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to wait for."},
				{Name: "zone", Doc: "The zone of the instance.", Optional: true, Default: ""},
				{Name: "fail_on_missing", Doc: "Whether to fail if the instance is not found.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, instanceName, zone string, failOnMissing bool) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("waiting until instance is running", slog.String("instance_name", instanceName), slog.String("zone", zone))

				_, err = sm.checkInstanceRunningFn(ctx, checkInstanceRunningArgs{
					InstanceName:  instanceName,
					Zone:          zone,
					FailOnMissing: failOnMissing,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}

				return nil
			},
		),
		"perform_maintenance_on_instance": scriptrt.MakeStarFn(
			"Perform maintenance on a GCE instance. This function will trigger the maintenance and wait for the maintenance to be complete.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to perform maintenance on."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, instanceName string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("performing maintenance on instance", slog.String("instance_name", instanceName))

				_, err = sm.performMaintenanceFn(ctx, performMaintenanceArgs{
					InstanceName: instanceName,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				// Maintenance can remain pending throughout the provider's multi-hour
				// window, so the polling activity allows time for that window to close.
				_, err = sm.checkInstanceHasNoMaintenanceFn(ctx, checkInstanceHasNoMaintenanceArgs{
					InstanceName: instanceName,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				return nil
			},
		),
		"check_instance_has_no_maintenance": scriptrt.MakeStarFn(
			"Check if a GCE instance has no pending or ongoing maintenance.",
			[]scriptrt.Param{
				{Name: "instance_name", Doc: "The name of the instance to check."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, instanceName string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("checking if instance has no maintenance", slog.String("instance_name", instanceName))

				// Maintenance can remain pending throughout the provider's multi-hour
				// window, so the polling activity allows time for that window to close.
				_, err = sm.checkInstanceHasNoMaintenanceFn(ctx, checkInstanceHasNoMaintenanceArgs{
					InstanceName: instanceName,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				return nil
			},
		),
		"check_domain_infra_healthy": scriptrt.MakeStarFn(
			"Check if a reservation sub-block/domain has completed infra-level repair.",
			[]scriptrt.Param{
				{Name: "reservation", Doc: "The reservation name."},
				{Name: "subblock", Doc: "The sub-block name (for example, from instance.resource_status.physical_host_topology.subblock)."},
				{Name: "block", Doc: "The reservation block name (for example, from instance.resource_status.physical_host_topology.block)."},
				{Name: "reservation_project", Doc: "The project that owns the reservation.", Optional: true, Default: ""},
				{Name: "zone", Doc: "The zone of the reservation.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, reservation string, subBlock string, block string, reservationProject string, zone string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("checking if reservation sub-block infra is healthy",
					slog.String("reservation", reservation),
					slog.String("block", block),
					slog.String("subblock", subBlock),
					slog.String("reservation_project", reservationProject),
					slog.String("zone", zone))

				_, err = sm.checkDomainInfraHealthyFn(ctx, checkDomainInfraHealthyArgs{
					Reservation:        reservation,
					Block:              block,
					SubBlock:           subBlock,
					ReservationProject: reservationProject,
					Zone:               zone,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to wait for activity to finish: %w", err)
				}
				l.Info("activity completed successfully")

				return nil
			},
		),

		"on_maintenance_event": scriptrt.MakeStarFn(
			"Register a callback workflow to be launched when a VM maintenance event occurs.",
			[]scriptrt.Param{
				{Name: "callback_name", Doc: "The name of the callback to register."},
				{Name: "workflow", Doc: "The workflow to launch when a maintenance event occurs."},
				{Name: "instance_filter", Doc: "Filter string passed to GCP ListInstances call to filter which instances to monitor."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, instanceFilter string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_maintenance_event from a temporal workflow")
				}

				opts := map[string]any{
					"instance_filter": instanceFilter,
				}
				return core.RegisterEntrypoint(s, wf.Spec, callbackName, scriptrt.EntrypointTypeOnGCPMaintenance, nil, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_domain_maintenance_event": scriptrt.MakeStarFn(
			"Register a callback workflow to be launched when a reservation sub-block/domain has a pending grouped maintenance event. "+
				"The callback receives (domain, maintenance_event, instance) where domain is a ReservationSubBlockInfo, "+
				"maintenance_event is a MaintenanceEvent, and instance is an Instance from the subblock.",
			[]scriptrt.Param{
				{Name: "callback_name", Doc: "The name of the callback to register."},
				{Name: "workflow", Doc: "The workflow to launch when a sub-block maintenance event occurs."},
				{Name: "domain_filter", Doc: "Filter string passed to the GCP ListReservationSubBlocks API.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, domainFilter string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_domain_maintenance_event from a temporal workflow")
				}

				opts := map[string]any{
					"domain_filter": domainFilter,
				}
				return core.RegisterEntrypoint(s, wf.Spec, callbackName, scriptrt.EntrypointTypeOnGCPDomainMaintenance, nil, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"describe_subblock": scriptrt.MakeStarFn(
			"Describe a reservation sub-block to retrieve capacity and health info (count, in_use_count, healthy_host_count).",
			[]scriptrt.Param{
				{Name: "reservation", Doc: "The reservation name."},
				{Name: "subblock", Doc: "The sub-block name (for example, from instance.resource_status.physical_host_topology.subblock)."},
				{Name: "block", Doc: "The reservation block name (for example, from instance.resource_status.physical_host_topology.block)."},
				{Name: "reservation_project", Doc: "The project that owns the reservation. If omitted and reservation is a full URL, it is inferred from the URL.", Optional: true, Default: ""},
				{Name: "zone", Doc: "The zone of the reservation.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "sub_block_info", Doc: "The reservation sub-block information including capacity."},
			},
			func(ctx workflow.Context, t *starlark.Thread, reservation string, subBlock string, block string, reservationProject string, zone string) (*ReservationSubBlockInfo, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				l.Info("describing reservation sub-block",
					slog.String("reservation", reservation),
					slog.String("block", block),
					slog.String("subblock", subBlock),
					slog.String("reservation_project", reservationProject),
					slog.String("zone", zone))

				result, err := sm.describeSubBlockFn(ctx, describeSubBlockArgs{
					Reservation:        reservation,
					Block:              block,
					SubBlock:           subBlock,
					ReservationProject: reservationProject,
					Zone:               zone,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return nil, fmt.Errorf("failed to describe reservation sub-block: %w", err)
				}
				l.Info("activity completed successfully")

				return ConvertReservationSubBlockToInfo(result.SubBlock, reservation, block), nil
			},
		),
		"perform_maintenance_on_domain": scriptrt.MakeStarFn(
			"Trigger maintenance on a reservation sub-block/domain. This function returns after the maintenance request is accepted; call check_domain_infra_healthy if the caller needs to wait for infra-level repair.",
			[]scriptrt.Param{
				{Name: "reservation", Doc: "The reservation name."},
				{Name: "subblock", Doc: "The sub-block name (for example, from instance.subblock)."},
				{Name: "block", Doc: "The reservation block name (for example, from instance.block)."},
				{Name: "reservation_project", Doc: "The project that owns the reservation.", Optional: true, Default: ""},
				{Name: "zone", Doc: "The zone of the reservation.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, reservation string, subBlock string, block string, reservationProject string, zone string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				l.Info("performing maintenance on reservation sub-block",
					slog.String("reservation", reservation),
					slog.String("block", block),
					slog.String("subblock", subBlock),
					slog.String("reservation_project", reservationProject),
					slog.String("zone", zone))

				_, err = sm.performMaintenanceOnSubBlockFn(ctx, performMaintenanceOnSubBlockArgs{
					Reservation:        reservation,
					Block:              block,
					SubBlock:           subBlock,
					ReservationProject: reservationProject,
					Zone:               zone,
				}).Get(ctx)
				if err != nil {
					l.Error("activity failed", slog.String("error", err.Error()))
					return fmt.Errorf("failed to perform maintenance on reservation sub-block: %w", err)
				}
				l.Info("activity completed successfully")
				return nil
			},
		),
		"SUBBLOCK_FAILURE_COMPONENT_NVLINK_SWITCH": scriptrt.MakeStarValue(
			"Failure component for an NVLink switch fault reported by report_faulty_subblock.",
			computepb.ReservationSubBlocksReportFaultyRequest_NVLINK_SWITCH.String(),
		),
		"SUBBLOCK_FAULT_BEHAVIOR_SWITCH_FAILURE": scriptrt.MakeStarValue(
			"Fault behavior for a switch failure reported by report_faulty_subblock.",
			computepb.ReservationSubBlocksReportFaultyRequestFaultReason_SWITCH_FAILURE.String(),
		),
		"report_faulty_subblock": scriptrt.MakeStarFn(
			"Report a reservation sub-block as faulty with an immediate disruption schedule and wait for the report operation to finish. An already-running report for the same sub-block is treated as success.",
			[]scriptrt.Param{
				{Name: "reservation", Doc: "The reservation name."},
				{Name: "subblock", Doc: "The reservation sub-block name."},
				{Name: "block", Doc: "The reservation block name."},
				{Name: "failure_component", Doc: "The component that experienced the fault."},
				{Name: "behavior", Doc: "The observed fault behavior."},
				{Name: "description", Doc: "Details about the observed fault."},
				{Name: "reservation_project", Doc: "The project that owns the reservation.", Optional: true, Default: ""},
				{Name: "zone", Doc: "The zone of the reservation.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, reservation, subBlock, block, failureComponent, behavior, description, reservationProject, zone string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				failureComponentValue, ok := computepb.ReservationSubBlocksReportFaultyRequest_FailureComponent_value[failureComponent]
				if !ok || failureComponentValue == int32(computepb.ReservationSubBlocksReportFaultyRequest_UNDEFINED_FAILURE_COMPONENT) || failureComponentValue == int32(computepb.ReservationSubBlocksReportFaultyRequest_FAILURE_COMPONENT_UNSPECIFIED) {
					return fmt.Errorf("unsupported sub-block failure component %q", failureComponent)
				}
				behaviorValue, ok := computepb.ReservationSubBlocksReportFaultyRequestFaultReason_Behavior_value[behavior]
				if !ok || behaviorValue == int32(computepb.ReservationSubBlocksReportFaultyRequestFaultReason_UNDEFINED_BEHAVIOR) || behaviorValue == int32(computepb.ReservationSubBlocksReportFaultyRequestFaultReason_FAULT_BEHAVIOR_UNSPECIFIED) {
					return fmt.Errorf("unsupported sub-block fault behavior %q", behavior)
				}
				if strings.TrimSpace(description) == "" {
					return fmt.Errorf("sub-block fault description cannot be empty")
				}

				l.Info("reporting reservation sub-block as faulty",
					slog.String("reservation", reservation),
					slog.String("block", block),
					slog.String("subblock", subBlock),
					slog.String("failure_component", failureComponent),
					slog.String("behavior", behavior),
					slog.String("reservation_project", reservationProject),
					slog.String("zone", zone))

				result, err := sm.reportFaultySubBlockFn(ctx, reportFaultySubBlockArgs{
					Reservation:        reservation,
					Block:              block,
					SubBlock:           subBlock,
					ReservationProject: reservationProject,
					Zone:               zone,
					FailureComponent:   failureComponent,
					Behavior:           behavior,
					Description:        description,
					RequestID:          workflow.GetInfo(ctx).WorkflowExecution.RunID,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to report reservation sub-block as faulty: %w", err)
				}
				if result.AlreadyInProgress {
					l.Info("fault report is already in progress for reservation sub-block")
					return nil
				}

				_, err = sm.checkOperationDoneFn(ctx, checkOperationDoneArgs{
					OperationName: result.OperationName,
					Project:       result.Project,
					Zone:          result.Zone,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed waiting for reservation sub-block fault report: %w", err)
				}
				return nil
			},
		),
		"list_orphan_instances": scriptrt.MakeStarFn(
			"List GCE instances whose GCP self-link is not tracked in BCM. Requires bcm_module_name to be configured.",
			[]scriptrt.Param{
				{Name: "instance_filter", Doc: "Filter string passed to the GCP ListInstances API. Supports AIP-160 exact equality (e.g. 'name = exact-name') and GoogleRE2 regex mode (e.g. 'name eq \"example-cluster-v1-host.*\"' for prefix, 'name eq \".*host01\"' for suffix). The regex must match the entire field value. If omitted, all instances are considered.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "orphans", Doc: "GCE instances not found in BCM node cloud settings."},
			},
			func(ctx workflow.Context, instanceFilter string) ([]*Instance, error) {
				if sm.fetchBCMCloudSelfLinksFn == nil {
					return nil, fmt.Errorf("list_orphan_instances requires bcm_module_name to be set in the gcp module config")
				}

				// Fetch the set of cloud self-links known to BCM. The large BCM node payload
				// (~1MB+) stays inside the activity; only the small self-link set is returned.
				bcmResult, err := sm.fetchBCMCloudSelfLinksFn(ctx, fetchBCMCloudSelfLinksArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to fetch BCM cloud self-links: %w", err)
				}

				// Page through GCP instances, filtering each page against BCM. Each page is
				// its own activity for independent retry/timeout resilience.
				const gcpAPIPrefix = "https://www.googleapis.com/compute/v1/" // oss-allow: private-surface public Google Compute API URL
				var orphans []*Instance
				pageToken := ""
				for {
					resp, err := sm.listInstancesPageFn(ctx, listInstancesPageArgs{
						InstanceFilter: instanceFilter,
						PageToken:      pageToken,
					}).Get(ctx)
					if err != nil {
						return nil, fmt.Errorf("failed to list GCP instances: %w", err)
					}
					for _, instance := range resp.Instances {
						zoneRelPath := strings.TrimPrefix(instance.Zone, gcpAPIPrefix)
						selfLink := fmt.Sprintf("%s/instances/%d", zoneRelPath, instance.ID)
						if _, known := bcmResult.SelfLinks[selfLink]; !known {
							orphans = append(orphans, instance)
						}
					}
					if resp.NextPageToken == "" {
						break
					}
					pageToken = resp.NextPageToken
				}

				return orphans, nil
			},
		),
	}
}

// listAllReservationSubBlocks traverses all reservations → blocks → sub-blocks and returns
// a flat slice of ReservationSubBlockInfo. An empty project string uses the configured
// reservation project (resolved inside each activity call).
func (sm *Module) listAllReservationSubBlocks(ctx workflow.Context, project string) ([]*ReservationSubBlockInfo, error) {
	reservationsResult, err := sm.listReservationsFn(ctx, listReservationsArgs{ReservationProject: project}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing reservations: %w", err)
	}

	var details []*ReservationSubBlockInfo
	for _, reservation := range reservationsResult.Reservations {
		reservationName := reservation.GetName()

		blocksResult, err := sm.listReservationBlocksFn(ctx, listReservationBlocksArgs{
			ReservationProject: project,
			Reservation:        reservationName,
		}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("listing blocks for reservation %s: %w", reservationName, err)
		}

		for _, block := range blocksResult.ReservationBlocks {
			blockName := block.GetName()

			subBlocksResult, err := sm.listReservationSubBlocksFn(ctx, listReservationSubBlocksArgs{
				ReservationProject: project,
				Reservation:        reservationName,
				Block:              blockName,
			}).Get(ctx)
			if err != nil {
				return nil, fmt.Errorf("listing sub-blocks for reservation %s block %s: %w", reservationName, blockName, err)
			}

			for _, sb := range subBlocksResult.ReservationSubBlocks {
				details = append(details, ConvertReservationSubBlockToInfo(sb, reservationName, blockName))
			}
		}
	}
	return details, nil
}

func (sm *Module) onMaintenanceEntrypointFilter(ctx workflow.Context, args core.EntrypointFilterArgs) (*core.EntrypointFilterResult, error) {
	l := workflow.GetLogger(ctx)

	filtered := make([]*core.FilteredEntrypoint, 0)

	for _, e := range args.Entrypoints {
		instanceFilter, err := scriptrt.GetEntrypointOpt[string](e, "instance_filter")
		if err != nil {
			l.Error("failed to get instance_filter from entrypoint opts", "error", err)
			continue
		}

		// Get instances with maintenance events using the specified filter
		pageToken := ""
		for {
			result, err := sm.getInstancesWithMaintenanceEventsFn(ctx, getInstancesWithMaintenanceEventsArgs{
				InstanceFilter: *instanceFilter,
				PageToken:      pageToken,
			}).Get(ctx)
			if err != nil {
				l.Error("failed to get instances with maintenance events", "error", err, "instance_filter", instanceFilter)
				break
			}

			// Create filtered entrypoints for each instance with maintenance events
			for _, instance := range result.Instances {
				if instance.Name == nil {
					continue
				}

				gcpInstance := ConvertComputePBInstanceToInstance(instance)
				maintenanceEvent := convertComputePBInstanceToMaintenanceEvent(instance.ResourceStatus.UpcomingMaintenance)

				wfID := fmt.Sprintf("gcp-maintenance-%s-%s", e.Name(), *instance.Name)
				wfArgs := e.Args()
				wfArgs["instance"] = gcpInstance
				wfArgs["maintenance_event"] = maintenanceEvent

				filtered = append(filtered, &core.FilteredEntrypoint{
					Entrypoint: e,
					WorkflowID: wfID,
					Hostname:   *instance.Name,
					Args:       wfArgs,
				})
			}
			if result.NextPageToken == "" {
				break
			}
			pageToken = result.NextPageToken
		}
	}

	return &core.EntrypointFilterResult{
		Filtered: filtered,
	}, nil
}

func (sm *Module) onDomainMaintenanceEntrypointFilter(ctx workflow.Context, args core.EntrypointFilterArgs) (*core.EntrypointFilterResult, error) {
	l := workflow.GetLogger(ctx)

	filtered := make([]*core.FilteredEntrypoint, 0)

	for _, e := range args.Entrypoints {
		domainFilter, err := scriptrt.GetEntrypointOpt[string](e, "domain_filter")
		if err != nil {
			l.Error("failed to get domain_filter from entrypoint opts", "error", err)
			continue
		}

		filter := ""
		if domainFilter != nil {
			filter = *domainFilter
		}

		result, err := sm.getSubblocksWithMaintenanceEventsFn(ctx, getSubblocksWithMaintenanceEventsArgs{
			Filter: filter,
		}).Get(ctx)
		if err != nil {
			l.Error("failed to get subblocks with maintenance events", "error", err)
			continue
		}

		for _, sme := range result.SubblockMaintenanceEvents {
			wfID := fmt.Sprintf("gcp-domain-maintenance-%s-%s",
				e.Name(), sme.SubblockInfo.Name)
			wfArgs := e.Args()
			wfArgs["domain"] = sme.SubblockInfo
			wfArgs["maintenance_event"] = sme.MaintenanceEvent
			wfArgs["instance"] = sme.Instance

			filtered = append(filtered, &core.FilteredEntrypoint{
				Entrypoint: e,
				WorkflowID: wfID,
				Args:       wfArgs,
			})
		}
	}

	return &core.EntrypointFilterResult{
		Filtered:     filtered,
		GlobalDedupe: true,
	}, nil
}

func ConvertComputePBInstanceToInstance(instance *computepb.Instance) *Instance {
	networkInterfaces := make([]NetworkInterface, 0)
	for _, ni := range instance.GetNetworkInterfaces() {
		networkInterfaces = append(networkInterfaces, NetworkInterface{
			Network:    ni.GetNetwork(),
			Subnetwork: ni.GetSubnetwork(),
			NetworkIP:  ni.GetNetworkIP(),
		})
	}
	reservationAffinity := ""
	if values := instance.GetReservationAffinity().GetValues(); len(values) > 0 {
		reservationAffinity = values[0]
	}
	// TODO: fall back to physical host topology if reservation affinity doesn't have block and subblock
	reservationProject, reservation, block, subblock := parseReservationAffinity(reservationAffinity)

	return &Instance{
		ID:                  instance.GetId(),
		Name:                instance.GetName(),
		Description:         instance.GetDescription(),
		Status:              instance.GetStatus(),
		MachineType:         instance.GetMachineType(),
		Zone:                instance.GetZone(),
		CreationTimestamp:   instance.GetCreationTimestamp(),
		NetworkInterfaces:   networkInterfaces,
		CPUPlatform:         instance.GetCpuPlatform(),
		LastStartTimestamp:  instance.GetLastStartTimestamp(),
		PhysicalHost:        instance.GetResourceStatus().GetPhysicalHost(),
		ReservationAffinity: reservationAffinity,
		ReservationProject:  reservationProject,
		Reservation:         reservation,
		Block:               block,
		Subblock:            subblock,
	}
}

func parseReservationAffinity(resourceAffinity string) (reservationProject, reservation, block, subblock string) {
	const prefix = "projects/"
	resourceAffinity = strings.TrimSpace(resourceAffinity)
	parts := strings.Split(resourceAffinity, "/")

	// Expected format:
	// projects/{reservation_project}/reservations/{reservation}/reservationBlocks/{block}/reservationSubBlocks/{subblock}
	if len(parts) != 8 || parts[0] != "projects" || parts[2] != "reservations" || parts[4] != "reservationBlocks" || parts[6] != "reservationSubBlocks" {
		return "", "", "", ""
	}

	if !strings.HasPrefix(resourceAffinity, prefix) {
		return "", "", "", ""
	}

	return parts[1], parts[3], parts[5], parts[7]
}

func convertComputePBInstanceToMaintenanceEvent(upcomingMaintenance *computepb.UpcomingMaintenance) *MaintenanceEvent {
	event := &MaintenanceEvent{
		Type:               upcomingMaintenance.GetType(),
		CanReschedule:      upcomingMaintenance.GetCanReschedule(),
		MaintenanceStatus:  upcomingMaintenance.GetMaintenanceStatus(),
		MaintenanceReasons: append([]string(nil), upcomingMaintenance.GetMaintenanceReasons()...),
	}

	t, _ := time.Parse(time.RFC3339, upcomingMaintenance.GetLatestWindowStartTime())
	event.LatestWindowStartTime = t

	t, _ = time.Parse(time.RFC3339, upcomingMaintenance.GetWindowEndTime())
	event.WindowEndTime = t

	t, _ = time.Parse(time.RFC3339, upcomingMaintenance.GetWindowStartTime())
	event.WindowStartTime = t

	return event
}

// Instance exposes documented Compute Engine instance data and public resource-name components.
// Public documentation: https://cloud.google.com/compute/docs/reference/rest/v1/instances // oss-allow: private-surface public Google Cloud documentation
type Instance struct {
	ID                  uint64             `json:"id"`                   // oss-allow: private-surface documented public Google Cloud field
	Name                string             `json:"name"`                 // oss-allow: private-surface documented public Google Cloud field
	Description         string             `json:"description"`          // oss-allow: private-surface documented public Google Cloud field
	Status              string             `json:"status"`               // oss-allow: private-surface documented public Google Cloud field
	MachineType         string             `json:"machine_type"`         // oss-allow: private-surface documented public Google Cloud field
	Zone                string             `json:"zone"`                 // oss-allow: private-surface documented public Google Cloud field
	CreationTimestamp   string             `json:"creation_timestamp"`   // oss-allow: private-surface documented public Google Cloud field
	NetworkInterfaces   []NetworkInterface `json:"network_interfaces"`   // oss-allow: private-surface documented public Google Cloud field
	CPUPlatform         string             `json:"cpu_platform"`         // oss-allow: private-surface documented public Google Cloud field
	LastStartTimestamp  string             `json:"last_start_timestamp"` // oss-allow: private-surface documented public Google Cloud field
	PhysicalHost        string             `json:"physical_host"`        // oss-allow: private-surface documented public Google Cloud field
	ReservationAffinity string             `json:"reservation_affinity"` // oss-allow: private-surface documented public Google Cloud field
	ReservationProject  string             `json:"reservation_project"`  // oss-allow: private-surface documented public Google Cloud resource name
	Reservation         string             `json:"reservation"`          // oss-allow: private-surface documented public Google Cloud resource name
	Block               string             `json:"block"`                // oss-allow: private-surface documented public Google Cloud resource name
	Subblock            string             `json:"subblock"`             // oss-allow: private-surface documented public Google Cloud resource name
}

func (i *Instance) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"id":                   scriptrt.MakeStarValue("The ID of the instance.", i.ID),
		"name":                 scriptrt.MakeStarValue("The name of the instance.", i.Name),
		"description":          scriptrt.MakeStarValue("The description of the instance.", i.Description),
		"status":               scriptrt.MakeStarValue("The status of the instance.", i.Status),
		"machine_type":         scriptrt.MakeStarValue("The machine type of the instance.", i.MachineType),
		"zone":                 scriptrt.MakeStarValue("The zone of the instance.", i.Zone),
		"creation_timestamp":   scriptrt.MakeStarValue("The creation timestamp of the instance.", i.CreationTimestamp),
		"network_interfaces":   scriptrt.MakeStarValue("The network interfaces of the instance.", i.NetworkInterfaces),
		"cpu_platform":         scriptrt.MakeStarValue("The CPU platform of the instance.", i.CPUPlatform),
		"last_start_timestamp": scriptrt.MakeStarValue("The last start timestamp of the instance.", i.LastStartTimestamp),
		"physical_host":        scriptrt.MakeStarValue("The physical host of the instance.", i.PhysicalHost),
		"reservation_affinity": scriptrt.MakeStarValue("The reservations that this instance can consume from.", i.ReservationAffinity),
		"reservation_project":  scriptrt.MakeStarValue("The project number that owns the reservation.", i.ReservationProject),
		"reservation":          scriptrt.MakeStarValue("The reservation name.", i.Reservation),
		"block":                scriptrt.MakeStarValue("The reservation block name.", i.Block),
		"subblock":             scriptrt.MakeStarValue("The reservation sub-block name.", i.Subblock),
	}
}

// NetworkInterface exposes documented Compute Engine network interface data.
// Public documentation: https://cloud.google.com/compute/docs/reference/rest/v1/instances // oss-allow: private-surface public Google Cloud documentation
type NetworkInterface struct {
	Network    string `json:"network"`    // oss-allow: private-surface documented public Google Cloud field
	Subnetwork string `json:"subnetwork"` // oss-allow: private-surface documented public Google Cloud field
	NetworkIP  string `json:"network_ip"` // oss-allow: private-surface documented public Google Cloud field
}

func (n NetworkInterface) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"network":    scriptrt.MakeStarValue("The network of the network interface.", n.Network),
		"subnetwork": scriptrt.MakeStarValue("The subnetwork of the network interface.", n.Subnetwork),
		"network_ip": scriptrt.MakeStarValue("The network IP of the network interface.", n.NetworkIP),
	}
}

// MaintenanceEvent exposes documented Compute Engine upcoming-maintenance data.
// Public documentation: https://cloud.google.com/compute/docs/reference/rest/v1/instances // oss-allow: private-surface public Google Cloud documentation
type MaintenanceEvent struct {
	Type                  string    `json:"type"`                               // oss-allow: private-surface documented public Google Cloud field
	CanReschedule         bool      `json:"can_reschedule"`                     // oss-allow: private-surface documented public Google Cloud field
	MaintenanceStatus     string    `json:"maintenance_status"`                 // oss-allow: private-surface documented public Google Cloud field
	MaintenanceReasons    []string  `json:"maintenance_reasons"`                // oss-allow: private-surface documented public Google Cloud field
	LatestWindowStartTime time.Time `json:"latest_window_start_time,omitempty"` // oss-allow: private-surface documented public Google Cloud field
	WindowEndTime         time.Time `json:"window_end_time,omitempty"`          // oss-allow: private-surface documented public Google Cloud field
	WindowStartTime       time.Time `json:"window_start_time,omitempty"`        // oss-allow: private-surface documented public Google Cloud field
}

func (m *MaintenanceEvent) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"type":                     scriptrt.MakeStarValue("The type of maintenance event (SCHEDULED or UNSCHEDULED).", m.Type),
		"can_reschedule":           scriptrt.MakeStarValue("Whether the maintenance event can be rescheduled.", m.CanReschedule),
		"maintenance_status":       scriptrt.MakeStarValue("The status of the maintenance (PENDING or ONGOING).", m.MaintenanceStatus),
		"maintenance_reasons":      scriptrt.MakeStarValue("The reasons for the maintenance event.", m.MaintenanceReasons),
		"latest_window_start_time": scriptrt.MakeStarValue("The latest time for the planned maintenance window to start (RFC3339 format).", m.LatestWindowStartTime.Format(time.RFC3339)),
		"window_end_time":          scriptrt.MakeStarValue("The time by which the maintenance disruption will be completed (RFC3339 format).", m.WindowEndTime.Format(time.RFC3339)),
		"window_start_time":        scriptrt.MakeStarValue("The current start time of the maintenance window (RFC3339 format).", m.WindowStartTime.Format(time.RFC3339)),
	}
}

// ReservationSubBlockInfo exposes documented reservation sub-block data. Reservation and Block
// identify public resource-name components; Available is HealthyHostCount - InUseCount.
// Public documentation: https://cloud.google.com/compute/docs/reference/rest/v1/reservationSubBlocks // oss-allow: private-surface public Google Cloud documentation
type ReservationSubBlockInfo struct {
	Reservation    string `json:"reservation"`       // oss-allow: private-surface documented public Google Cloud resource name
	Block          string `json:"block"`             // oss-allow: private-surface documented public Google Cloud resource name
	Name           string `json:"name"`              // oss-allow: private-surface documented public Google Cloud field
	Count          int32  `json:"count"`             // Total capacity in this sub-block // oss-allow: private-surface documented public Google Cloud field
	InUseCount     int32  `json:"in_use_count"`      // Number of instances currently in use // oss-allow: private-surface documented public Google Cloud field
	InUseHostCount int32  `json:"in_use_host_count"` // Number of hosts currently in use // oss-allow: private-surface documented public Google Cloud field
	Available      int32  `json:"available"`         // healthy_host_count - in_use_count // oss-allow: private-surface derived from documented public Google Cloud fields

	// health_info.*
	DegradedHostCount  int32  `json:"degraded_host_count"`  // oss-allow: private-surface documented public Google Cloud field
	DegradedInfraCount int32  `json:"degraded_infra_count"` // oss-allow: private-surface documented public Google Cloud field
	HealthStatus       string `json:"health_status"`        // oss-allow: private-surface documented public Google Cloud field
	HealthyHostCount   int32  `json:"healthy_host_count"`   // oss-allow: private-surface documented public Google Cloud field
	HealthyInfraCount  int32  `json:"healthy_infra_count"`  // oss-allow: private-surface documented public Google Cloud field

	// reservation_sub_block_maintenance.*
	InstanceMaintenanceOngoingCount      int32  `json:"instance_maintenance_ongoing_count"`       // oss-allow: private-surface documented public Google Cloud field
	InstanceMaintenancePendingCount      int32  `json:"instance_maintenance_pending_count"`       // oss-allow: private-surface documented public Google Cloud field
	MaintenanceOngoingCount              int32  `json:"maintenance_ongoing_count"`                // oss-allow: private-surface documented public Google Cloud field
	MaintenancePendingCount              int32  `json:"maintenance_pending_count"`                // oss-allow: private-surface documented public Google Cloud field
	SchedulingType                       string `json:"scheduling_type"`                          // oss-allow: private-surface documented public Google Cloud field
	SubblockInfraMaintenanceOngoingCount int32  `json:"subblock_infra_maintenance_ongoing_count"` // oss-allow: private-surface documented public Google Cloud field
	SubblockInfraMaintenancePendingCount int32  `json:"subblock_infra_maintenance_pending_count"` // oss-allow: private-surface documented public Google Cloud field
}

func (r *ReservationSubBlockInfo) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"reservation":  scriptrt.MakeStarValue("The reservation name.", r.Reservation),
		"block":        scriptrt.MakeStarValue("The block name.", r.Block),
		"name":         scriptrt.MakeStarValue("The name/ID of the sub-block.", r.Name),
		"count":        scriptrt.MakeStarValue("The total capacity count in this sub-block.", r.Count),
		"in_use_count": scriptrt.MakeStarValue("The number of instances currently using this sub-block.", r.InUseCount),
		"in_use_host_count": scriptrt.MakeStarValue(
			"The number of hosts currently in use in this sub-block.",
			r.InUseHostCount,
		),
		"available":            scriptrt.MakeStarValue("Available capacity (healthy_host_count - in_use_count).", r.Available),
		"degraded_host_count":  scriptrt.MakeStarValue("The number of degraded hosts in the sub-block.", r.DegradedHostCount),
		"degraded_infra_count": scriptrt.MakeStarValue("The number of degraded infrastructure domains in the sub-block.", r.DegradedInfraCount),
		"health_status":        scriptrt.MakeStarValue("The health status of the reservation sub-block.", r.HealthStatus),
		"healthy_host_count":   scriptrt.MakeStarValue("The number of healthy hosts in the sub-block.", r.HealthyHostCount),
		"healthy_infra_count":  scriptrt.MakeStarValue("The number of healthy infrastructure domains in the sub-block.", r.HealthyInfraCount),
		"instance_maintenance_ongoing_count": scriptrt.MakeStarValue(
			"The number of instances with ongoing maintenance in this sub-block.",
			r.InstanceMaintenanceOngoingCount,
		),
		"instance_maintenance_pending_count": scriptrt.MakeStarValue(
			"The number of instances with pending maintenance in this sub-block.",
			r.InstanceMaintenancePendingCount,
		),
		"maintenance_ongoing_count": scriptrt.MakeStarValue(
			"The number of hosts in this sub-block with ongoing maintenance.",
			r.MaintenanceOngoingCount,
		),
		"maintenance_pending_count": scriptrt.MakeStarValue(
			"The number of hosts in this sub-block with pending maintenance.",
			r.MaintenancePendingCount,
		),
		"scheduling_type": scriptrt.MakeStarValue("The reservation maintenance scheduling type for this sub-block.", r.SchedulingType),
		"subblock_infra_maintenance_ongoing_count": scriptrt.MakeStarValue(
			"The number of sub-block infrastructure components with ongoing maintenance.",
			r.SubblockInfraMaintenanceOngoingCount,
		),
		"subblock_infra_maintenance_pending_count": scriptrt.MakeStarValue(
			"The number of sub-block infrastructure components with pending maintenance.",
			r.SubblockInfraMaintenancePendingCount,
		),
	}
}

// TODO: cleanup the unused properties later
func ConvertReservationSubBlockToInfo(subBlock *computepb.ReservationSubBlock, reservation, block string) *ReservationSubBlockInfo {
	count := subBlock.GetCount()
	inUseCount := subBlock.GetInUseCount()
	healthInfo := subBlock.GetHealthInfo()
	maintenanceInfo := subBlock.GetReservationSubBlockMaintenance()
	healthHostCount := healthInfo.GetHealthyHostCount()

	return &ReservationSubBlockInfo{
		Reservation:                          reservation,
		Block:                                block,
		Name:                                 subBlock.GetName(),
		Count:                                count,
		InUseCount:                           inUseCount,
		InUseHostCount:                       subBlock.GetInUseHostCount(),
		Available:                            healthHostCount - inUseCount,
		DegradedHostCount:                    healthInfo.GetDegradedHostCount(),
		DegradedInfraCount:                   healthInfo.GetDegradedInfraCount(),
		HealthStatus:                         healthInfo.GetHealthStatus(),
		HealthyHostCount:                     healthHostCount,
		HealthyInfraCount:                    healthInfo.GetHealthyInfraCount(),
		InstanceMaintenanceOngoingCount:      maintenanceInfo.GetInstanceMaintenanceOngoingCount(),
		InstanceMaintenancePendingCount:      maintenanceInfo.GetInstanceMaintenancePendingCount(),
		MaintenanceOngoingCount:              maintenanceInfo.GetMaintenanceOngoingCount(),
		MaintenancePendingCount:              maintenanceInfo.GetMaintenancePendingCount(),
		SchedulingType:                       maintenanceInfo.GetSchedulingType(),
		SubblockInfraMaintenanceOngoingCount: maintenanceInfo.GetSubblockInfraMaintenanceOngoingCount(),
		SubblockInfraMaintenancePendingCount: maintenanceInfo.GetSubblockInfraMaintenancePendingCount(),
	}
}
