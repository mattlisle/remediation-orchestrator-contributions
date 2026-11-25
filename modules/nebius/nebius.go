// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"context"
	"fmt"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	commonv1 "github.com/nebius/gosdk/proto/nebius/common/v1"
	v1 "github.com/nebius/gosdk/proto/nebius/compute/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	ResetInstanceWorkflowName                                = "nebius/reset_instance"
	EntrypointTypeOnMaintenanceEvent scriptrt.EntrypointType = "on_maintenance_event"
)

type ModuleConfig struct {
	PrivateKey       string
	PublicKeyId      string
	ServiceAccountId string
	Domain           string
	TenantID         string

	// Insecure remains decodable for compatibility, but Validate rejects true.
	Insecure bool

	// EndpointOverride remains decodable for compatibility, but Validate rejects
	// non-empty values.
	EndpointOverride string

	// HostnameLabel is the instance label used to populate the "hostname" knowledge
	// graph property, which links Nebius facts to facts from other systems (e.g. SLURM).
	// The default preserves a BCM-oriented deployment convention; other deployments
	// should override it with their own hostname label.
	HostnameLabel string

	// KnowledgeGraphLabels is the set of instance labels to emit as properties on each
	// knowledge graph fact. Only labels with non-empty values are emitted. The defaults
	// preserve a BCM-oriented deployment convention and can be overridden for other
	// environments.
	KnowledgeGraphLabels []string

	// EnableKnowledgeGraphSync enables the periodic Temporal schedule that syncs
	// Nebius instance state to the knowledge graph. Defaults to false (sync disabled).
	EnableKnowledgeGraphSync bool

	clientOptions []sdkOption
}

func (ModuleConfig) Dependencies() []string {
	return []string{"signalstore"}
}

func (mc ModuleConfig) Validate() error {
	if mc.PrivateKey == "" {
		return fmt.Errorf("`PrivateKey` is required")
	}
	if mc.PublicKeyId == "" {
		return fmt.Errorf("`PublicKeyId` is required")
	}
	if mc.ServiceAccountId == "" {
		return fmt.Errorf("`ServiceAccountId` is required")
	}
	if mc.Domain == "" {
		return fmt.Errorf("`Domain` is required")
	}
	if mc.TenantID == "" {
		return fmt.Errorf("`TenantID` is required")
	}
	if mc.Insecure {
		return fmt.Errorf("`Insecure` must be false; plaintext transport is unavailable through module configuration")
	}
	if mc.EndpointOverride != "" {
		return fmt.Errorf("`EndpointOverride` must be empty; endpoint redirection is unavailable through module configuration")
	}

	return nil
}

// ConfigDescriptor returns the nebius onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Nebius Module",
		Description: "Nebius cloud compute integration for instance lifecycle management and maintenance events.",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{{
						ID:          "nebius-private-key",
						JSONPath:    "PrivateKey",
						Label:       "Private Key",
						Type:        "text",
						Placeholder: "e.g. {env:NEBIUS_PRIVATE_KEY}",
						HelpText:    "PEM-encoded RSA private key. Replace newlines with \\n when using an environment variable.",
						Required:    true,
					}}},
					{Fields: []modules.FormField{{
						ID:          "nebius-public-key-id",
						JSONPath:    "PublicKeyId",
						Label:       "Public Key ID",
						Type:        "text",
						Placeholder: "e.g. publickey-##################",
						Required:    true,
					}}},
					{Fields: []modules.FormField{{
						ID:          "nebius-service-account-id",
						JSONPath:    "ServiceAccountId",
						Label:       "Service Account ID",
						Type:        "text",
						Placeholder: "e.g. serviceaccount-##################",
						Required:    true,
					}}},
					{Fields: []modules.FormField{{
						ID:          "nebius-tenant-id",
						JSONPath:    "TenantID",
						Label:       "Tenant ID",
						Type:        "text",
						Placeholder: "e.g. project-######################",
						HelpText:    "Nebius project ID.",
						Required:    true,
					}}},
					{Fields: []modules.FormField{{
						ID:          "nebius-domain",
						JSONPath:    "Domain",
						Label:       "Domain",
						Type:        "text",
						Placeholder: "Nebius API target, (hostname:port)",
						Required:    true,
					}}},
					{Fields: []modules.FormField{{
						ID:       "nebius-enable-knowledge-graph-sync",
						JSONPath: "EnableKnowledgeGraphSync",
						Label:    "Enable Knowledge Graph Sync",
						Type:     "checkbox",
						HelpText: "Periodically sync Nebius instance state into the knowledge graph.",
					}}},
				},
			},
		},
	}
}

type module struct {
	store  store.Store
	rt     *scriptrt.Runtime
	config *ModuleConfig

	kg knowledge.Graph

	// poller for on_maintenance_event entrypoints
	poller *entrypointpoller.Poller

	// These are handles to activities that can be called from workflows.
	listInstancesFn             temporalutil.ExecuteActivityFunc[listInstancesArgs, listInstancesResult]
	getInstanceByNameFn         temporalutil.ExecuteActivityFunc[getInstanceByNameArgs, getInstanceByNameResult]
	getInstanceByIdFn           temporalutil.ExecuteActivityFunc[getInstanceByIdArgs, getInstanceByIdResult]
	stopInstanceFn              temporalutil.ExecuteActivityFunc[stopInstanceArgs, stopInstanceResult]
	startInstanceFn             temporalutil.ExecuteActivityFunc[startInstanceArgs, startInstanceResult]
	setInstanceUnhealthyFn      temporalutil.ExecuteActivityFunc[setInstanceUnhealthyArgs, setInstanceUnhealthyResult]
	insertKnowledgeGraphFactsFn temporalutil.ExecuteActivityFunc[insertKnowledgeGraphFactsArgs, insertKnowledgeGraphFactsResult]
	// waitForMaintEvtFn           temporalutil.ExecuteActivityFunc[waitForMaintEvtArgs, waitForMaintEvtResult]

	// These are test functions that can probably be removed later.
	// resetInstanceFn              temporalutil.ExecuteActivityFunc[resetInstanceArgs, resetInstanceResult]
	// onMaintenanceEventFn         temporalutil.ExecuteActivityFunc[triggerOnMaintenanceEventArgs, triggerOnMaintenanceEventResult]
	maintenanceEventPollerReg *signalstore.PollerRegistration
	sigstoreCreatePollerFn    signalstore.CreatePollerSignalFunc
	sigstoreRemovePollerFn    signalstore.RemovePollerSignalFunc
}

type activities struct{}

func NewModule(mc *ModuleConfig, store store.Store, rt *scriptrt.Runtime, w worker.Worker, sigstoreMod *signalstore.Module, kg knowledge.Graph, getEntrypoints entrypointpoller.GetEntrypointsFunc, executeWorkflow entrypointpoller.ExecuteWorkflowFunc, opts ...ModuleOption) (*module, error) {
	activityConfig := *mc
	for _, opt := range opts {
		if err := opt(&activityConfig); err != nil {
			return nil, err
		}
	}

	nm := &module{
		store:  store,
		rt:     rt,
		config: &activityConfig,
		kg:     kg,
	}

	a := activities{}

	pollerReg := sigstoreMod.RegisterPollerWorkflow(
		w,
		"nebius",
		"wait_for_maintenance_event",
		nm.waitForMaintenanceEventFilter,
		5*time.Minute,
		nil,
	)
	nm.maintenanceEventPollerReg = pollerReg
	nm.sigstoreCreatePollerFn = pollerReg.CreateSignalFn
	nm.sigstoreRemovePollerFn = pollerReg.RemoveSignalFn

	nm.listInstancesFn = temporalutil.RegisterActivity(
		w,
		"nebius",
		"list_instances",
		func(ctx context.Context, args listInstancesArgs) (*listInstancesResult, error) {
			return a.listInstances(ctx, activityConfig, args)
		},
		temporalutil.DefaultFastTimeout,
	)

	nm.getInstanceByNameFn = temporalutil.RegisterActivity(
		w,
		"nebius",
		"get_instance_by_name",
		func(ctx context.Context, args getInstanceByNameArgs) (*getInstanceByNameResult, error) {
			return a.getInstanceByName(ctx, activityConfig, args)
		},
		temporalutil.DefaultFastTimeout,
	)

	nm.getInstanceByIdFn = temporalutil.RegisterActivity(
		w,
		"nebius",
		"get_instance_by_id",
		func(ctx context.Context, args getInstanceByIdArgs) (*getInstanceByIdResult, error) {
			return a.getInstanceById(ctx, activityConfig, args)
		},
		temporalutil.DefaultFastTimeout,
	)

	nm.stopInstanceFn = temporalutil.RegisterActivity(
		w,
		"nebius",
		"stop_instance",
		func(ctx context.Context, args stopInstanceArgs) (*stopInstanceResult, error) {
			return a.stopInstance(ctx, activityConfig, args)
		},
		temporalutil.DefaultSlowTimeout,
	)

	nm.startInstanceFn = temporalutil.RegisterActivity(
		w,
		"nebius",
		"start_instance",
		func(ctx context.Context, args startInstanceArgs) (*startInstanceResult, error) {
			return a.startInstance(ctx, activityConfig, args)
		},
		temporalutil.DefaultSlowTimeout,
	)

	nm.setInstanceUnhealthyFn = temporalutil.RegisterActivity(
		w,
		"nebius",
		"set_instance_unhealthy",
		func(ctx context.Context, args setInstanceUnhealthyArgs) (*setInstanceUnhealthyResult, error) {
			return a.setInstanceUnhealthy(ctx, activityConfig, args)
		},
		temporalutil.DefaultSlowTimeout,
	)

	if kg != nil && mc.EnableKnowledgeGraphSync {
		nm.insertKnowledgeGraphFactsFn = temporalutil.RegisterActivity(
			w,
			"nebius",
			"insert_knowledge_graph_facts",
			func(ctx context.Context, args insertKnowledgeGraphFactsArgs) (*insertKnowledgeGraphFactsResult, error) {
				return a.insertKnowledgeGraphFacts(ctx, kg, args)
			},
			temporalutil.DefaultFastTimeout,
		)

		// Schedule created by moduleloader via ScheduleSpecs.
		w.RegisterWorkflow(KnowledgeGraphSyncWorkflowName, nm.syncKnowledgeGraphWorkflow)
	}

	// Create a poller that calls the functions registered with
	// on_maintenance_event.  It will call the filter function specified on the
	// registration, and if it passes it will call the callback.
	if getEntrypoints != nil && executeWorkflow != nil {
		nm.poller = entrypointpoller.New(
			"nebius",
			EntrypointTypeOnMaintenanceEvent,
			nm.onMaintenanceEventEntrypointFilter,
			5*time.Minute,
			getEntrypoints,
			executeWorkflow,
			w.TaskQueue(),
		)
		w.RegisterWorkflow(nm.poller.WorkflowName(), nm.poller.Workflow())
	}

	return nm, nil
}

func (nm *module) Doc() string {
	return "This module provides Nebius cloud integration."
}

func (nm *module) StarTypes() []scriptrt.StarType {
	instance := MnInstance{
		Instance: &v1.Instance{
			Metadata: &commonv1.ResourceMetadata{
				CreatedAt: timestamppb.Now(),
			},
		},
	}

	return []scriptrt.StarType{
		// scriptrt.MakeStarType("A Nebius compute instance.", MnInstance{}),
		scriptrt.MakeStarType("A Nebius compute instance.", instance),
	}
}

func (nm *module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"list_instances":             listInstancesStarFn(nm),
		"stop_instance":              stopInstanceStarFn(nm),
		"start_instance":             startInstanceStarFn(nm),
		"get_instance_by_name":       getInstanceByNameStarFn(nm),
		"get_instance_by_id":         getInstanceByIdStarFn(nm),
		"on_maintenance_event":       onMaintenanceEventStarFn(nm),
		"reset_instance":             resetInstanceStarFn(nm),
		"wait_for_maintenance_event": waitForMaintEvtStarFn(nm),
		"set_instance_unhealthy":     setInstanceUnhealthyStarFn(nm),
	}
}
