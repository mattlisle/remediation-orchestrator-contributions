// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	coreV1 "k8s.io/api/core/v1"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	ModuleName = "kubernetes"

	SyncNodesAndTriggerWorkflowsName   = "kubernetes/sync_nodes_and_trigger"
	SyncAllNodesAndTriggerWorkflowName = "kubernetes/sync_all_nodes_and_trigger"
	SyncNodesScheduleID                = "kubernetes/sync_nodes"

	defaultCRStatusPollingInterval = "30s"
	maxExecTimeout                 = 24 * time.Hour
)

type Module struct {
	config       *ModuleConfig
	acts         *Activities
	syncInterval time.Duration

	bulkAddTaintFn               temporalutil.ExecuteActivityFunc[bulkAddTaintArgs, bulkAddTaintResult]
	bulkRemoveTaintFn            temporalutil.ExecuteActivityFunc[bulkRemoveTaintArgs, bulkRemoveTaintResult]
	removeTaintFn                temporalutil.ExecuteActivityFunc[removeTaintArgs, removeTaintResult]
	uncordonFn                   temporalutil.ExecuteActivityFunc[uncordonArgs, uncordonResult]
	markCRCompleteFn             temporalutil.ExecuteActivityFunc[markCRCompleteArgs, markCRCompleteResult]
	updateCRStatusFn             temporalutil.ExecuteActivityFunc[updateCRStatusArgs, updateCRStatusResult]
	getCRStatusFn                temporalutil.ExecuteActivityFunc[getCRStatusArgs, getCRStatusResult]
	getCRFn                      temporalutil.ExecuteActivityFunc[getCRArgs, getCRResult]
	preparePodLogsFn             temporalutil.ExecuteActivityFunc[readPodLogsArgs, scriptrt.File]
	setCRStatusConditionFn       temporalutil.ExecuteActivityFunc[setCRStatusConditionArgs, setCRStatusConditionResult]
	updateCRMetadataFn           temporalutil.ExecuteActivityFunc[updateCRMetadataArgs, updateCRMetadataResult]
	createMaintenanceRequestFn   temporalutil.ExecuteActivityFunc[createMaintenanceRequestArgs, createMaintenanceRequestResult]
	createMaintenanceRequestsFn  temporalutil.ExecuteActivityFunc[createMaintenanceRequestsArgs, createMaintenanceRequestsResult]
	deleteMaintenanceRequestFn   temporalutil.ExecuteActivityFunc[deleteMaintenanceRequestArgs, deleteMaintenanceRequestResult]
	executeOnNodeFn              temporalutil.ExecuteActivityFunc[executeOnNodeArgs, executeOnNodeResult]
	createPodFn                  temporalutil.ExecuteActivityFunc[createPodArgs, createPodResult]
	execInPodFn                  temporalutil.ExecuteActivityFunc[execInPodArgs, execInPodResult]
	deletePodFn                  temporalutil.ExecuteActivityFunc[deletePodArgs, deletePodResult]
	listNodePodsFn               temporalutil.ExecuteActivityFunc[listNodePodsArgs, listNodePodsResult]
	listPodsFn                   temporalutil.ExecuteActivityFunc[listPodsArgs, listPodsResult]
	getSessionPodFn              temporalutil.ExecuteActivityFunc[getSessionPodArgs, getSessionPodResult]
	listNodesFn                  temporalutil.ExecuteActivityFunc[listNodesArgs, listNodesResult]
	listNodeDetailsFn            temporalutil.ExecuteActivityFunc[listNodeDetailsArgs, listNodeDetailsResult]
	getNodeFn                    temporalutil.ExecuteActivityFunc[getNodeArgs, getNodeResult]
	setNodeStatusConditionFn     temporalutil.ExecuteActivityFunc[setNodeStatusConditionArgs, setNodeStatusConditionResult]
	removeNodeStatusConditionFn  temporalutil.ExecuteActivityFunc[removeNodeStatusConditionArgs, removeNodeStatusConditionResult]
	setNodeLabelFn               temporalutil.ExecuteActivityFunc[setNodeLabelArgs, setNodeLabelResult]
	bulkSetNodeLabelsFn          temporalutil.ExecuteActivityFunc[bulkSetNodeLabelsArgs, bulkSetNodeLabelsResult]
	removeNodeLabelFn            temporalutil.ExecuteActivityFunc[removeNodeLabelArgs, removeNodeLabelResult]
	bulkRemoveNodeLabelsFn       temporalutil.ExecuteActivityFunc[bulkRemoveNodeLabelsArgs, bulkRemoveNodeLabelsResult]
	listCRsFn                    temporalutil.ExecuteActivityFunc[listCRsArgs, listCRsResult]
	createIdleBlockerPodFn       temporalutil.ExecuteActivityFunc[createIdleBlockerPodArgs, createIdleBlockerPodResult]
	deleteIdleBlockerPodFn       temporalutil.ExecuteActivityFunc[deleteIdleBlockerPodArgs, deleteIdleBlockerPodResult]
	listIdleBlockerPodsFn        temporalutil.ExecuteActivityFunc[listIdleBlockerPodsArgs, listIdleBlockerPodsResult]
	reconcileIdleBlockerIntentFn temporalutil.ExecuteActivityFunc[reconcileIdleBlockerIntentArgs, reconcileIdleBlockerIntentResult]
	checkConnectivityFn          temporalutil.ExecuteActivityFunc[checkConnectivityArgs, checkConnectivityResult]

	syncNodesToDBFn                temporalutil.ExecuteActivityFunc[syncNodesToDBArgs, syncNodesToDBResult]
	getClustersFromConfigFn        temporalutil.ExecuteActivityFunc[getClustersFromConfigArgs, getClustersFromConfigResult]
	triggerOnTaintFn               temporalutil.ExecuteActivityFunc[triggerOnTaintArgs, triggerOnTaintResult]
	triggerOnCordonFn              temporalutil.ExecuteActivityFunc[triggerOnCordonArgs, triggerOnCordonResult]
	triggerOnCRCreatedFn           temporalutil.ExecuteActivityFunc[triggerOnCRCreatedArgs, triggerOnCRCreatedResult]
	triggerOnExternalRemediationFn temporalutil.ExecuteActivityFunc[triggerOnExternalRemediationArgs, triggerOnExternalRemediationResult]

	crPollerReg            *signalstore.PollerRegistration
	createCRSignalFn       signalstore.CreatePollerSignalFunc
	removeCRSignalFn       signalstore.RemovePollerSignalFunc
	tenantWorkflowExecutor *workflowexec.TenantExecutor
}

// NewModule returns a new kubernetes module. This module is a WIP.
// We may or may not use what is here right now.
func NewModule(mc *ModuleConfig, w worker.Worker, s store.Store, executeWorkflow func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error), p *pgxpool.Pool, ssModule *signalstore.Module, tenantWorkflowExecutor *workflowexec.TenantExecutor) (*Module, error) {
	if tenantWorkflowExecutor == nil {
		return nil, fmt.Errorf("tenant workflow executor is required")
	}
	acts := &Activities{
		kubeConfigPath:       mc.KubeConfigPath,
		domainLabelKey:       mc.DomainLabelKey,
		allowedClusterNames:  newAllowedClusterNames(mc.ClusterNames),
		store:                s,
		executeWorkflow:      executeWorkflow,
		p:                    p,
		idleBlockerEnabled:   mc.IdleBlockerEnabled,
		idleBlockerNamespace: mc.IdleBlockerNamespaceOrDefault(),
	}

	km := &Module{
		config:                 mc,
		acts:                   acts,
		tenantWorkflowExecutor: tenantWorkflowExecutor,
	}

	// Bulk node mutations are fail-forward with per-node results, so the
	// batch runs in one Temporal attempt: the caller's next tick retries
	// failed nodes instead of Temporal re-running the whole batch.
	bulkNodeMutationTimeout := temporalutil.Timeout{
		StartToClose:     15 * time.Minute,
		ScheduleToClose:  15 * time.Minute,
		HeartbeatTimeout: 2 * time.Minute,
	}
	bulkNodeMutationRetryPolicy := temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		MaximumAttempts: 1,
	})
	km.bulkAddTaintFn = temporalutil.RegisterActivity(w, ModuleName, "bulk_add_taint", acts.bulkAddTaint, bulkNodeMutationTimeout, bulkNodeMutationRetryPolicy)
	km.bulkRemoveTaintFn = temporalutil.RegisterActivity(w, ModuleName, "bulk_remove_taint", acts.bulkRemoveTaint, bulkNodeMutationTimeout, bulkNodeMutationRetryPolicy)
	km.bulkSetNodeLabelsFn = temporalutil.RegisterActivity(w, ModuleName, "bulk_set_node_labels", acts.bulkSetNodeLabels, bulkNodeMutationTimeout, bulkNodeMutationRetryPolicy)
	km.removeTaintFn = temporalutil.RegisterActivity(w, ModuleName, "remove_taint", acts.removeTaint, temporalutil.DefaultFastTimeout)
	km.uncordonFn = temporalutil.RegisterActivity(w, ModuleName, "uncordon", acts.uncordon, temporalutil.DefaultFastTimeout)
	km.markCRCompleteFn = temporalutil.RegisterActivity(w, ModuleName, "mark_cr_complete", acts.markCRComplete, temporalutil.DefaultFastTimeout)
	km.updateCRStatusFn = temporalutil.RegisterActivity(w, ModuleName, "update_cr_status", acts.updateCRStatus, temporalutil.DefaultFastTimeout)
	km.getCRStatusFn = temporalutil.RegisterActivity(w, ModuleName, "get_cr_status", acts.getCRStatus, temporalutil.DefaultFastTimeout)
	km.getCRFn = temporalutil.RegisterActivity(w, ModuleName, "get_cr", acts.getCR, temporalutil.DefaultFastTimeout)
	km.preparePodLogsFn = temporalutil.RegisterActivity(w, ModuleName, "prepare_pod_logs", acts.preparePodLogs, temporalutil.DefaultFastTimeout)
	km.setCRStatusConditionFn = temporalutil.RegisterActivity(w, ModuleName, "set_cr_status_condition", acts.setCRStatusCondition, temporalutil.DefaultFastTimeout)
	km.updateCRMetadataFn = temporalutil.RegisterActivity(w, ModuleName, "update_cr_metadata", acts.updateCRMetadata, temporalutil.DefaultFastTimeout)
	km.createMaintenanceRequestFn = temporalutil.RegisterActivity(w, ModuleName, "create_maintenance_request", acts.createMaintenanceRequest, temporalutil.DefaultFastTimeout)
	km.createMaintenanceRequestsFn = temporalutil.RegisterActivity(w, ModuleName, "create_maintenance_requests", acts.createMaintenanceRequests, bulkNodeMutationTimeout, bulkNodeMutationRetryPolicy)
	km.deleteMaintenanceRequestFn = temporalutil.RegisterActivity(w, ModuleName, "delete_maintenance_request", acts.deleteMaintenanceRequest, temporalutil.DefaultFastTimeout)

	// Long-running pod execution activity with heartbeat support.
	// - StartToClose: Max duration for a single activity attempt (will retry if exceeded while pod is running)
	// - ScheduleToClose: Total time allowed including retries
	// - HeartbeatTimeout: Expect heartbeats to detect worker failures
	runPodTimeout := temporalutil.Timeout{
		StartToClose:     10 * time.Minute,
		ScheduleToClose:  24 * time.Hour,
		HeartbeatTimeout: 2 * time.Minute,
	}
	runPodRetryPolicy := temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		NonRetryableErrorTypes: []string{
			nonRetryableErrorTypeUserTimeout,
		},
	})
	km.executeOnNodeFn = temporalutil.RegisterActivity(w, ModuleName, "execute_on_node", acts.executeOnNode, runPodTimeout, runPodRetryPolicy)

	// Session pod activities: create a long-running pod, exec commands in it, then clean up.
	createPodTimeout := temporalutil.Timeout{
		StartToClose:    10 * time.Minute,
		ScheduleToClose: 30 * time.Minute,
	}
	km.createPodFn = temporalutil.RegisterActivity(w, ModuleName, "create_pod", acts.createPod, createPodTimeout)

	// Exec can run long commands (e.g. field diags ~1h, DCGM ~30m). StartToClose must
	// accommodate the longest single command; ScheduleToClose covers retries.
	execInPodTimeout := temporalutil.Timeout{
		StartToClose:     maxExecTimeout,
		ScheduleToClose:  maxExecTimeout * 3,
		HeartbeatTimeout: 2 * time.Minute,
	}
	execInPodRetryPolicy := temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		NonRetryableErrorTypes: []string{
			nonRetryableErrorTypeUserTimeout,
		},
	})
	km.execInPodFn = temporalutil.RegisterActivity(w, ModuleName, "exec_in_pod", acts.execInPod, execInPodTimeout, execInPodRetryPolicy)
	km.deletePodFn = temporalutil.RegisterActivity(w, ModuleName, "delete_pod", acts.deletePod, temporalutil.DefaultFastTimeout)
	km.listNodePodsFn = temporalutil.RegisterActivity(w, ModuleName, "list_node_pods", acts.listNodePods, temporalutil.DefaultFastTimeout)
	km.listPodsFn = temporalutil.RegisterActivity(w, ModuleName, "list_pods", acts.listPods, temporalutil.DefaultFastTimeout)
	km.getSessionPodFn = temporalutil.RegisterActivity(w, ModuleName, "get_session_pod", acts.getSessionPod, temporalutil.DefaultFastTimeout)

	km.listNodesFn = temporalutil.RegisterActivity(w, ModuleName, "list_nodes", acts.listNodes, temporalutil.DefaultFastTimeout)
	km.listNodeDetailsFn = temporalutil.RegisterActivity(w, ModuleName, "list_node_details", acts.listNodeDetails, temporalutil.DefaultFastTimeout)
	km.getNodeFn = temporalutil.RegisterActivity(w, ModuleName, "get_node", acts.getNode, temporalutil.DefaultFastTimeout)
	km.setNodeStatusConditionFn = temporalutil.RegisterActivity(w, ModuleName, "set_node_status_condition", acts.setNodeStatusCondition, temporalutil.DefaultFastTimeout)
	km.removeNodeStatusConditionFn = temporalutil.RegisterActivity(w, ModuleName, "remove_node_status_condition", acts.removeNodeStatusCondition, temporalutil.DefaultFastTimeout)
	km.setNodeLabelFn = temporalutil.RegisterActivity(w, ModuleName, "set_node_label", acts.setNodeLabel, temporalutil.DefaultFastTimeout)
	km.removeNodeLabelFn = temporalutil.RegisterActivity(w, ModuleName, "remove_node_label", acts.removeNodeLabel, temporalutil.DefaultFastTimeout)
	km.bulkRemoveNodeLabelsFn = temporalutil.RegisterActivity(w, ModuleName, "bulk_remove_node_labels", acts.bulkRemoveNodeLabels, bulkNodeMutationTimeout, bulkNodeMutationRetryPolicy)
	km.listCRsFn = temporalutil.RegisterActivity(w, ModuleName, "list_crs", acts.listCRs, temporalutil.DefaultFastTimeout)
	km.createIdleBlockerPodFn = temporalutil.RegisterActivity(w, ModuleName, "create_idle_blocker_pod", acts.createIdleBlockerPod, createPodTimeout)
	km.deleteIdleBlockerPodFn = temporalutil.RegisterActivity(w, ModuleName, "delete_idle_blocker_pod", acts.deleteIdleBlockerPod, temporalutil.DefaultFastTimeout)
	km.listIdleBlockerPodsFn = temporalutil.RegisterActivity(w, ModuleName, "list_idle_blocker_pods", acts.listIdleBlockerPods, temporalutil.DefaultFastTimeout)
	km.reconcileIdleBlockerIntentFn = temporalutil.RegisterActivity(w, ModuleName, "reconcile_idle_blocker_intent", acts.reconcileIdleBlockerIntent, createPodTimeout)
	km.checkConnectivityFn = temporalutil.RegisterActivity(w, ModuleName, "check_connectivity", acts.checkConnectivity, temporalutil.DefaultFastTimeout)

	km.syncNodesToDBFn = temporalutil.RegisterActivity(w, ModuleName, "sync_nodes_to_db", acts.syncNodesToDB, temporalutil.DefaultFastTimeout)
	km.getClustersFromConfigFn = temporalutil.RegisterActivity(w, ModuleName, "get_clusters_from_config", acts.getClustersFromConfig, temporalutil.DefaultFastTimeout)
	km.triggerOnTaintFn = temporalutil.RegisterActivity(w, ModuleName, "trigger_on_taint_workflows", acts.triggerOnTaintWorkflows, temporalutil.DefaultFastTimeout)
	km.triggerOnCordonFn = temporalutil.RegisterActivity(w, ModuleName, "trigger_on_cordon_workflows", acts.triggerOnCordonWorkflows, temporalutil.DefaultFastTimeout)
	km.triggerOnCRCreatedFn = temporalutil.RegisterActivity(w, ModuleName, "trigger_on_cr_created_workflows", acts.triggerOnCRCreatedWorkflows, temporalutil.DefaultFastTimeout)
	km.triggerOnExternalRemediationFn = temporalutil.RegisterActivity(w, ModuleName, "trigger_on_external_remediation_workflows", acts.triggerOnExternalRemediationWorkflows, temporalutil.DefaultFastTimeout)

	// Schedule created by moduleloader via ScheduleSpecs.
	w.RegisterWorkflow(SyncNodesAndTriggerWorkflowsName, km.syncNodesAndTrigger)
	w.RegisterWorkflow(SyncAllNodesAndTriggerWorkflowName, km.syncAllNodesAndTrigger)

	syncInterval, err := time.ParseDuration(mc.SyncNodesInterval)
	if err != nil {
		return nil, fmt.Errorf("couldn't parse poll nodes interval: %w", err)
	}
	km.syncInterval = syncInterval

	if ssModule != nil {
		crPollingIntervalStr := mc.CRStatusPollingInterval
		if crPollingIntervalStr == "" {
			crPollingIntervalStr = defaultCRStatusPollingInterval
		}
		crPollingInterval, _ := time.ParseDuration(crPollingIntervalStr)
		reg := ssModule.RegisterPollerWorkflow(
			w, ModuleName, "cr_status_change",
			km.crStatusChangeFilter(), crPollingInterval, nil,
		)
		km.crPollerReg = reg
		km.createCRSignalFn = reg.CreateSignalFn
		km.removeCRSignalFn = reg.RemoveSignalFn
	}

	return km, nil
}

func (m *Module) crStatusChangeFilter() signalstore.SignalFilterFunc {
	return func(ctx workflow.Context, args signalstore.SignalFilterArgs) (*signalstore.SignalFilterResult, error) {
		var result signalstore.SignalFilterResult
		for _, signal := range args.Signals {
			clusterName, _ := signal.Metadata["cluster"].(string)
			crName, _ := signal.Metadata["cr_name"].(string)
			field, _ := signal.Metadata["field"].(string)
			value, _ := signal.Metadata["value"].(string)
			if clusterName == "" || crName == "" || field == "" || value == "" {
				continue
			}

			gvrGroup, _ := signal.Metadata["gvr_group"].(string)
			gvrVersion, _ := signal.Metadata["gvr_version"].(string)
			gvrResource, _ := signal.Metadata["gvr_resource"].(string)
			gvr := &GVR{GroupVersionResource: schema.GroupVersionResource{Group: gvrGroup, Version: gvrVersion, Resource: gvrResource}}

			v := workflow.GetVersion(ctx, "kubernetes-cr-status-filter-use-get-cr", workflow.DefaultVersion, 1)
			if v == workflow.DefaultVersion {
				readResult, err := m.getCRStatusFn(ctx, getCRStatusArgs{
					ClusterName: clusterName,
					CRName:      crName,
					GVR:         gvr,
					Field:       field,
				}).Get(ctx)
				if err != nil {
					continue
				}
				if readResult.Found && readResult.Value == value {
					result.Filtered = append(result.Filtered, signal)
				}
			} else {
				crResult, err := m.getCRFn(ctx, getCRArgs{
					ClusterName: clusterName,
					CRName:      crName,
					GVR:         gvr,
				}).Get(ctx)
				if err != nil {
					continue
				}
				status, _ := crResult.Object["status"].(map[string]interface{})
				if status != nil {
					if fieldVal, _ := status[field].(string); fieldVal == value {
						result.Filtered = append(result.Filtered, signal)
					}
				}
			}
		}
		return &result, nil
	}
}

func (m *Module) Doc() string {
	return "This module provides functionality for interacting with Kubernetes clusters."
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A Kubernetes GroupVersionResource for specifying CR types", &GVR{}),
		scriptrt.MakeStarType("Result of running a command in a Kubernetes pod", &RunPodResult{}),
		scriptrt.MakeStarType("A node in a Kubernetes cluster", &NodeInfo{}),
		scriptrt.MakeStarType("List of nodes returned by list_nodes", &NodeList{}),
		scriptrt.MakeStarType("Per-node failures returned by bulk node mutation calls", &BulkNodeMutationResult{}),
		scriptrt.MakeStarType("Details about a node, including its labels", &NodeDetail{}),
		scriptrt.MakeStarType("List of nodes returned by list_node_details", &NodeDetailList{}),
		scriptrt.MakeStarType("A taint on a Kubernetes node", &Taint{}),
		scriptrt.MakeStarType("A Kubernetes status condition", &Condition{}),
		scriptrt.MakeStarType("A custom resource with status details", &CRInfo{}),
		scriptrt.MakeStarType("List of custom resources returned by list_crs", &CRList{}),
		scriptrt.MakeStarType("Handle to a session pod created by create_pod", &PodHandle{}),
		scriptrt.MakeStarType("Result of executing a command in a pod via exec_in_pod", &ExecResult{}),
		scriptrt.MakeStarType("Details about a Remediation Orchestrator session pod", &SessionPodDetail{}),
		scriptrt.MakeStarType("List of session pods returned by list_session_pods", &SessionPodList{}),
		scriptrt.MakeStarType("Details about any pod, including its labels", &PodDetail{}),
		scriptrt.MakeStarType("List of pods returned by list_pods", &PodList{}),
	}
}

// BulkRemoveNodeLabels removes the given label keys from every named node,
// fail-forward with per-node failures and no rollback. The cluster is the
// tenant's single configured cluster. Backs the bulk_remove_node_labels builtin
// and is exported for the touchless kubernetes platform, whose release path
// clears role labels in bulk.
func (m *Module) BulkRemoveNodeLabels(ctx workflow.Context, nodes, keys []string) (*BulkNodeMutationResult, error) {
	cluster, err := m.tenantClusterName(ctx)
	if err != nil {
		return nil, err
	}
	result, err := m.bulkRemoveNodeLabelsFn(ctx, bulkRemoveNodeLabelsArgs{
		ClusterName: cluster,
		Nodes:       nodes,
		Keys:        keys,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return &BulkNodeMutationResult{Failures: result.Failures}, nil
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	members := scriptrt.StarDict{
		"check_connectivity": scriptrt.MakeStarFn(
			"Verify Kubernetes server discovery and bounded node and pod list access for one configured context.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "result", Doc: "Dictionary containing cluster_name, server_version, node_count, and pod_count."},
			},
			func(ctx workflow.Context) (map[string]any, error) {
				clusterNames, err := m.config.GetClusterNames(ctx)
				if err != nil {
					return nil, err
				}

				clusterName, err := singleConnectivityClusterName(clusterNames)
				if err != nil {
					return nil, err
				}
				result, err := m.checkConnectivityFn(ctx, checkConnectivityArgs{ClusterName: clusterName}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return map[string]any{
					"cluster_name":   result.ClusterName,
					"server_version": result.ServerVersion,
					"node_count":     result.NodeCount,
					"pod_count":      result.PodCount,
				}, nil
			},
		),
		"bulk_add_taint": scriptrt.MakeStarFn(
			"Add one taint to many nodes: any existing taint with the same key is replaced regardless of effect, and other taints are never touched. Fail-forward: per-node failures come back in the result while successes stand, with no rollback. The cluster is the tenant's single configured cluster, never a parameter. Example: result = kubernetes.bulk_add_taint([\"node-1\", \"node-2\"], \"screening.example.com/role\"); failed = result.failures. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "Node names to taint (max 1000 per call)."},
				{Name: "key", Doc: "The key of the taint to add."},
				{Name: "value", Doc: "The value of the taint.", Optional: true, Default: ""},
				{Name: "effect", Doc: "The taint effect: NoSchedule, PreferNoSchedule, or NoExecute.", Optional: true, Default: "NoSchedule"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "BulkNodeMutationResult with per-node failure reasons; nodes absent from it succeeded."},
			},
			m.BulkAddTaint,
		),
		"bulk_remove_taint": scriptrt.MakeStarFn(
			"Remove the taint with the given key from many nodes, leaving taints under other keys untouched; a node without the taint is a success. Fail-forward: per-node failures come back in the result while successes stand, with no rollback. The cluster is the tenant's single configured cluster, never a parameter. Example: result = kubernetes.bulk_remove_taint([\"node-1\", \"node-2\"], \"screening.example.com/role\"); failed = result.failures.",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "Node names to remove the taint from (max 1000 per call)."},
				{Name: "key", Doc: "The key of the taint to remove."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "BulkNodeMutationResult with per-node failure reasons; nodes absent from it succeeded."},
			},
			m.BulkRemoveTaint,
		),
		"remove_taint": scriptrt.MakeStarFn(
			"Removes a taint from a node. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
				{Name: "key", Doc: "The key of the taint to remove."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, cluster, nodeName string, key string) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("cannot call remove_taint from outside temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}

				if _, err := m.removeTaintFn(ctx, removeTaintArgs{
					ClusterName: cluster,
					NodeName:    nodeName,
					TaintKey:    key,
				}).Get(ctx); err != nil {
					return err
				}

				return nil
			},
		),
		"uncordon": scriptrt.MakeStarFn(
			"Uncordon a node. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, cluster, nodeName string) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("cannot call uncordon from outside temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}

				if _, err := m.uncordonFn(ctx, uncordonArgs{
					ClusterName: cluster,
					NodeName:    nodeName,
				}).Get(ctx); err != nil {
					return err
				}

				return nil
			},
		),
		"mark_cr_complete": scriptrt.MakeStarFn(
			"Mark a CR as complete by setting completionTime on it. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "cr_name", Doc: "The name of the CR to mark complete."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR (created via k8s.gvr())."},
				{Name: "expected_uid", Doc: "The original CR UID captured when selecting the request. When supplied, mutations reject a different UID; omission retains legacy name-based behavior.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, cluster, crName string, gvr *GVR, expectedUID string) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("cannot call mark_cr_complete from outside temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}

				if _, err := m.markCRCompleteFn(ctx, markCRCompleteArgs{
					ExpectedUID: expectedUID,
					ClusterName: cluster,
					CRName:      crName,
					GVR:         gvr,
				}).Get(ctx); err != nil {
					return err
				}

				return nil
			},
		),
		"update_cr_status": scriptrt.MakeStarFn(
			"Update a field in a CR's status subresource. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "cr_name", Doc: "The name of the CR to update."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR (created via k8s.gvr())."},
				{Name: "field", Doc: "The status field name to update (e.g. 'phase', 'trackingId')."},
				{Name: "value", Doc: "The string value to set."},
				{Name: "expected_uid", Doc: "The original CR UID captured when selecting the request. When supplied, mutations reject a different UID; omission retains legacy name-based behavior.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, cluster, crName string, gvr *GVR, field, value string, expectedUID string) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("cannot call update_cr_status from outside temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}

				if _, err := m.updateCRStatusFn(ctx, updateCRStatusArgs{
					ExpectedUID: expectedUID,
					ClusterName: cluster,
					CRName:      crName,
					GVR:         gvr,
					Field:       field,
					Value:       value,
				}).Get(ctx); err != nil {
					return err
				}

				return nil
			},
		),
		"get_cr": scriptrt.MakeStarFn(
			"Fetch a CR and return it as a dict. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "cr_name", Doc: "The name of the CR to read."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR (created via k8s.gvr())."},
				{Name: "namespace", Doc: "The CR namespace. Empty for cluster-scoped CRs.", Optional: true, Default: ""},
				{Name: "expected_uid", Doc: "The request UID from the callback. If supplied, a different UID fails the read.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "cr", Doc: "The CR as a dict (e.g. cr['spec']['action'], cr['status']['phase'])."},
			},
			func(ctx workflow.Context, cluster, crName string, gvr *GVR, namespace, expectedUID string) (map[string]any, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				result, err := m.getCRFn(ctx, getCRArgs{
					ClusterName: cluster,
					CRName:      crName,
					GVR:         gvr,
					Namespace:   namespace,
					ExpectedUID: expectedUID,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return result.Object, nil
			},
		),
		"set_cr_condition": scriptrt.MakeStarFn(
			"Set Kubernetes status conditions and optional status fields in one update. Upserts conditions by type. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "cr_name", Doc: "The name of the CR to update."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR (created via k8s.gvr())."},
				{Name: "type", Doc: "The condition type (e.g. 'ActionComplete')."},
				{Name: "status", Doc: "The condition status: 'True', 'False', or 'Unknown'."},
				{Name: "reason", Doc: "Machine-readable reason (e.g. 'ActionFinished')."},
				{Name: "message", Doc: "Human-readable message describing the condition."},
				{Name: "expected_uid", Doc: "The original CR UID captured when selecting the request. Required for namespaced CRs. Cluster-scoped CRs retain legacy name-based behavior when omitted.", Optional: true, Default: ""},
				{Name: "namespace", Doc: "The CR namespace. Empty for cluster-scoped CRs.", Optional: true, Default: ""},
				{Name: "additional_conditions", Doc: "Additional conditions to upsert in the same update. Each dict supplies type, status, reason, and message. Each condition type must be distinct.", Optional: true, Default: []map[string]any{}},
				{Name: "status_fields", Doc: "Top-level status fields and their JSON values. Use the condition arguments for status.conditions.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, crName string, gvr *GVR, condType, status, reason, message, expectedUID, namespace string, additionalConditions []map[string]any, statusFields map[string]any) error {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}
				var encodedFields json.RawMessage
				if len(statusFields) > 0 {
					data, err := json.Marshal(statusFields)
					if err != nil {
						return fmt.Errorf("invalid status_fields: %w", err)
					}
					encodedFields = data
				}
				if _, err := m.setCRStatusConditionFn(ctx, setCRStatusConditionArgs{
					ClusterName: cluster,
					CRName:      crName,
					GVR:         gvr,
					Namespace:   namespace,
					ExpectedUID: expectedUID,
					Condition: metaV1.Condition{
						Type:    condType,
						Status:  metaV1.ConditionStatus(status),
						Reason:  reason,
						Message: message,
					},
					AdditionalConditions: additionalConditions,
					StatusFields:         encodedFields,
				}).Get(ctx); err != nil {
					return err
				}

				return nil
			},
		),
		"wait_for_cr_change": scriptrt.MakeStarFn(
			"Wait for a CR status field to reach a specific value. Blocks until the condition is met. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "cr_name", Doc: "The name of the CR to watch."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR (created via k8s.gvr())."},
				{Name: "field", Doc: "The status field to watch (e.g. 'phase')."},
				{Name: "value", Doc: "The value to wait for (e.g. 'READY')."},
				{Name: "timeout", Doc: "Timeout as a duration string (e.g. '168h' for 7 days). Defaults to 7 days.", Optional: true, Default: "168h"},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, cluster, crName string, gvr *GVR, field, value, timeoutStr string) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("cannot call wait_for_cr_change from outside temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}

				if m.createCRSignalFn == nil {
					return fmt.Errorf("wait_for_cr_change requires the signalstore module to be enabled")
				}

				timeout, err := time.ParseDuration(timeoutStr)
				if err != nil {
					return fmt.Errorf("invalid timeout %q: %w", timeoutStr, err)
				}

				result, err := m.createCRSignalFn(ctx, signalstore.CreatePollerSignalArgs{
					Metadata: map[string]any{
						"cluster":      cluster,
						"cr_name":      crName,
						"gvr_group":    gvr.Group,
						"gvr_version":  gvr.Version,
						"gvr_resource": gvr.Resource,
						"field":        field,
						"value":        value,
					},
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to create CR change signal: %w", err)
				}

				signalName := result.SignalName
				defer func() {
					_, _ = m.removeCRSignalFn(ctx, signalstore.RemoveSignalArgs{SignalName: signalName}).Get(ctx)
				}()

				ok, _ = workflow.GetSignalChannel(ctx, signalName).ReceiveWithTimeout(ctx, timeout, nil)
				if !ok {
					return fmt.Errorf("timeout waiting for CR %q field %q to reach %q", crName, field, value)
				}
				return nil
			},
		),
		"update_cr_metadata": scriptrt.MakeStarFn(
			"Update metadata on a CR (finalizers, labels, annotations). Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "cr_name", Doc: "The name of the CR."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR (created via k8s.gvr())."},
				{Name: "add_finalizers", Doc: "List of finalizers to add.", Optional: true, Default: []string{}},
				{Name: "remove_finalizers", Doc: "List of finalizers to remove.", Optional: true, Default: []string{}},
				{Name: "labels", Doc: "Labels to add or update.", Optional: true, Default: map[string]string{}},
				{Name: "annotations", Doc: "Annotations to add or update.", Optional: true, Default: map[string]string{}},
				{Name: "expected_uid", Doc: "The original CR UID captured when selecting the request. When supplied, mutations reject a different UID; omission retains legacy name-based behavior.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, crName string, gvr *GVR, addFinalizers, removeFinalizers []string, labels, annotations map[string]string, expectedUID string) error {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}
				if _, err := m.updateCRMetadataFn(ctx, updateCRMetadataArgs{
					ExpectedUID:      expectedUID,
					ClusterName:      cluster,
					CRName:           crName,
					GVR:              gvr,
					AddFinalizers:    addFinalizers,
					RemoveFinalizers: removeFinalizers,
					Labels:           labels,
					Annotations:      annotations,
				}).Get(ctx); err != nil {
					return err
				}

				return nil
			},
		),
		"on_taint": scriptrt.MakeStarFn(
			"Trigger a workflow when a node has a taint. Cannot be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this on_taint entrypoint. This will be used in the workflow ID."},
				{Name: "workflow", Doc: "The workflow object."},
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "taint_key", Doc: "The key of the taint to trigger on.", Optional: true, Default: ""},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, cluster, taintKey string, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_taint in a temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowed(cluster); validationErr != nil {
					return validationErr
				}

				opts := map[string]any{
					"opts": onTaintOpts{
						ClusterName: cluster,
						TaintKey:    taintKey,
					},
				}

				return core.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnTaintNode, args, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_cordon": scriptrt.MakeStarFn(
			"Trigger a workflow when a node is cordoned. Cannot be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this on_cordon entrypoint. This will be used in the workflow ID."},
				{Name: "workflow", Doc: "The workflow object."},
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, cluster string, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_cordon in a temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowed(cluster); validationErr != nil {
					return validationErr
				}

				opts := map[string]any{
					"opts": onCordonOpts{
						ClusterName: cluster,
					},
				}

				return core.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnCordonNode, args, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_cr_created": scriptrt.MakeStarFn(
			"Trigger one workflow per CR. Receives cr_name, node_name, cluster_name, gvr_group, gvr_version, and gvr_resource. Document cr_namespace and cr_uid in the callback Args or Kwargs to receive request identity. Document node_names (list[string]) to handle requests with multiple nodes; node_name is empty for those requests. Cannot be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this on_cr_created entrypoint. This will be used in the workflow ID."},
				{Name: "workflow", Doc: "The workflow object. Callbacks that declare cr_uid receive the original request UID and can pass it as expected_uid to CR mutation APIs."},
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR to watch (created via k8s.gvr())."},
				{Name: "args", Doc: "Additional arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, cluster string, gvr *GVR, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_cr_created in a temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowed(cluster); validationErr != nil {
					return validationErr
				}
				if gvr == nil {
					return fmt.Errorf("gvr is required")
				}

				opts := map[string]any{
					"opts": onCRCreatedOpts{
						ClusterName: cluster,
						GVR:         gvr,
					},
				}

				return core.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnCRCreated, args, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_external_remediation": scriptrt.MakeStarFn(
			"Trigger a workflow when an NVSentinel ExternalRemediationRequest is ready for external remediation. Cannot be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this on_external_remediation entrypoint. This will be used in the workflow ID."},
				{Name: "workflow", Doc: "The workflow object. Callbacks that declare cr_uid receive the original request UID and can pass it as expected_uid to CR mutation APIs."},
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "gvr", Doc: "The GroupVersionResource of the ExternalRemediationRequest CR (created via kubernetes.gvr() or kubernetes.external_remediation_gvr)."},
				{Name: "args", Doc: "Additional arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, cluster string, gvr *GVR, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_external_remediation in a temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowed(cluster); validationErr != nil {
					return validationErr
				}
				if gvr == nil {
					return fmt.Errorf("gvr is required")
				}

				opts := map[string]any{
					"opts": onExternalRemediationOpts{
						ClusterName: cluster,
						GVR:         gvr,
					},
				}

				return core.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnExternalRemediation, args, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_external_remediation_all_configured_clusters": scriptrt.MakeStarFn(
			"Trigger a workflow for ExternalRemediationRequests from every cluster configured for the Kubernetes module. Cannot be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this entrypoint. This will be used in the workflow ID."},
				{Name: "workflow", Doc: "The workflow object. Callbacks that declare cr_uid receive the original request UID and can pass it as expected_uid to CR mutation APIs."},
				{Name: "gvr", Doc: "The GroupVersionResource of the ExternalRemediationRequest CR (created via kubernetes.gvr() or kubernetes.external_remediation_gvr)."},
				{Name: "args", Doc: "Additional arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, gvr *GVR, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_external_remediation_all_configured_clusters in a temporal workflow")
				}
				if gvr == nil {
					return fmt.Errorf("gvr is required")
				}

				opts := map[string]any{
					"opts": onExternalRemediationOpts{
						AllConfiguredClusters: true,
						GVR:                   gvr,
					},
				}

				return core.RegisterEntrypoint(s, wf.Spec, name, scriptrt.EntrypointTypeOnExternalRemediation, args, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"create_maintenance_request": scriptrt.MakeStarFn(
			"Create an NVSentinel MaintenanceRequest to take a node offline for externally initiated maintenance. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "name", Doc: "The name of the MaintenanceRequest CR."},
				{Name: "health_event", Doc: "The NVSentinel HealthEvent payload describing the maintenance and requested action."},
				{Name: "start_time", Doc: "The maintenance window start time in RFC3339 format."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, name string, healthEvent map[string]any, startTime string) error {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}
				if _, err := m.createMaintenanceRequestFn(ctx, createMaintenanceRequestArgs{
					ClusterName: cluster,
					Name:        name,
					HealthEvent: healthEvent,
					StartTime:   startTime,
				}).Get(ctx); err != nil {
					return err
				}
				return nil
			},
		),
		"delete_maintenance_request": scriptrt.MakeStarFn(
			"Delete the inspected version of an NVSentinel MaintenanceRequest to end externally initiated maintenance. The UID and resource version must match. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "name", Doc: "The name of the MaintenanceRequest CR."},
				{Name: "expected_uid", Doc: "The original request UID. Deletion requires this value.", Optional: true, Default: ""},
				{Name: "expected_resource_version", Doc: "The metadata.resourceVersion from the inspected request. Deletion requires this value.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, name, expectedUID, expectedResourceVersion string) error {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}
				if _, err := m.deleteMaintenanceRequestFn(ctx, deleteMaintenanceRequestArgs{
					ClusterName:             cluster,
					Name:                    name,
					ExpectedUID:             expectedUID,
					ExpectedResourceVersion: expectedResourceVersion,
				}).Get(ctx); err != nil {
					return err
				}
				return nil
			},
		),
		"maintenance_request_gvr": scriptrt.MakeStarValue(
			"The default GroupVersionResource for NVSentinel MaintenanceRequest CRs.",
			DefaultMaintenanceRequestGVR(),
		),
		"external_remediation_gvr": scriptrt.MakeStarValue(
			"The default GroupVersionResource for NVSentinel ExternalRemediationRequest CRs.",
			DefaultExternalRemediationGVR(),
		),
		"gvr": scriptrt.MakeStarFn(
			"Create a GroupVersionResource for specifying a Kubernetes CR type.",
			[]scriptrt.Param{
				{Name: "group", Doc: "The API group (e.g., 'workflow.example.com')."},
				{Name: "version", Doc: "The API version (e.g., 'v1alpha1')."},
				{Name: "resource", Doc: "The resource name in plural form (e.g., 'nodeactions')."},
			},
			[]scriptrt.Return{
				{Name: "gvr", Doc: "The GVR instance."},
			},
			func(t *starlark.Thread, group, version, resource string) (*GVR, error) {
				return &GVR{
					GroupVersionResource: schema.GroupVersionResource{
						Group:    group,
						Version:  version,
						Resource: resource,
					},
				}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"run_pod": scriptrt.MakeStarFn(
			"Run a command in an ephemeral pod on a specific node. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "namespace", Doc: "The namespace for the pod."},
				{Name: "node", Doc: "The name of the node to run on."},
				{Name: "command", Doc: "The command to execute."},
				{Name: "timeout", Doc: "Timeout for the command execution as a duration string (e.g. '5m', '1h'). Defaults to 5m.", Optional: true, Default: "5m"},
				{Name: "image", Doc: "The container image to use. Defaults to busybox:latest.", Optional: true, Default: "busybox:latest"},
				{Name: "args", Doc: "Literal arguments to append to the command; shell syntax belongs in command.", Optional: true, Default: []string{}},
				{Name: "env", Doc: "Environment variables as a dict.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "RunPodResult with exit_code, logs, and termination_message."},
			},
			func(t *starlark.Thread, cluster, namespace, node, command, timeoutStr, image string, args []string, env map[string]string) (*RunPodResult, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("cannot call run_pod from outside temporal workflow")
				}
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}

				timeout, err := time.ParseDuration(timeoutStr)
				if err != nil {
					return nil, fmt.Errorf("invalid timeout duration %q: %w", timeoutStr, err)
				}

				result, err := m.executeOnNodeFn(ctx, executeOnNodeArgs{
					ClusterName: cluster,
					Namespace:   namespace,
					NodeName:    node,
					Image:       image,
					Command:     command,
					Args:        args,
					Timeout:     timeout,
					Environment: env,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to run pod on node %s: %w", node, err)
				}

				return &RunPodResult{
					ExitCode:           result.ExitCode,
					Logs:               result.Logs,
					TerminationMessage: result.TerminationMessage,
				}, nil
			},
		),
		"list_nodes": scriptrt.MakeStarFn(
			"List all nodes in a cluster, including provider IDs, boot IDs, and NodeConditions. For a lean cluster-wide read with label values, taint details, readiness, and GPU counts, use list_node_details instead. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
			},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "List of NodeInfo objects with name, cluster, provider ID, boot ID, taints, unschedulable status, and conditions."},
			},
			func(ctx workflow.Context, cluster string) (*NodeList, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				result, err := m.listNodesFn(ctx, listNodesArgs{
					ClusterName: cluster,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return &NodeList{Nodes: result.Nodes}, nil
			},
		),
		"list_node_details": scriptrt.MakeStarFn(
			"List the tenant's nodes with the requested label values, plus taints, cordon state, readiness, and GPU counts. Unlike list_nodes, which returns identity fields and full NodeConditions for an explicit cluster, this returns a lean NodeDetail sized for cluster-wide reads, and the cluster is the tenant's single configured cluster, never a parameter. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "label_keys", Doc: "Projection only: label keys whose values to return (e.g. [\"screening.example.com/role\"]). Never changes which nodes return. Keys absent on a node are omitted; labels nobody asked for are never returned, keeping the payload small.", Optional: true, Default: []string{}},
				{Name: "label_selector", Doc: "A Kubernetes label selector, filtered on the API server. Empty returns all nodes. Composes with taint_key; its keys need not appear in label_keys.", Optional: true, Default: ""},
				{Name: "taint_key", Doc: "Only return nodes carrying a taint with this key, filtered in the activity because the API server cannot select on taints. Composes with label_selector.", Optional: true, Default: ""},
				{Name: "page_size", Doc: "Nodes per API page. Must be positive. Defaults to 500; values above 2000 are capped at 2000.", Optional: true, Default: defaultNodeListPageSize},
			},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "NodeDetailList with the resolved cluster and a list of NodeDetail objects."},
			},
			func(ctx workflow.Context, labelKeys []string, labelSelector, taintKey string, pageSize int64) (*NodeDetailList, error) {
				return m.ListNodeDetails(ctx, labelKeys, labelSelector, taintKey, pageSize)
			},
		),
		"get_node": scriptrt.MakeStarFn(
			"Get a single node by name, including its provider ID, boot ID, and NodeConditions. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "NodeInfo with name, cluster, provider ID, boot ID, taints, unschedulable status, and conditions."},
			},
			func(ctx workflow.Context, cluster, node string) (*NodeInfo, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				result, err := m.getNodeFn(ctx, getNodeArgs{
					ClusterName: cluster,
					NodeName:    node,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return nodeInfoFromNode(result.Node), nil
			},
		),
		"set_node_status_condition": scriptrt.MakeStarFn(
			"Add or update a Kubernetes Node status condition. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
				{Name: "condition_type", Doc: "The Node condition type."},
				{Name: "status", Doc: "The condition status: True, False, or Unknown."},
				{Name: "reason", Doc: "The machine-readable reason for the condition.", Optional: true, Default: ""},
				{Name: "message", Doc: "The human-readable condition message.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, node, conditionType, status, reason, message string) error {
				conditionStatus := coreV1.ConditionStatus(status)
				switch conditionStatus {
				case coreV1.ConditionTrue, coreV1.ConditionFalse, coreV1.ConditionUnknown:
				default:
					return fmt.Errorf("invalid condition status %q: must be True, False, or Unknown", status)
				}

				_, err := m.setNodeStatusConditionFn(ctx, setNodeStatusConditionArgs{
					ClusterName:   cluster,
					NodeName:      node,
					ConditionType: coreV1.NodeConditionType(conditionType),
					Status:        conditionStatus,
					Reason:        reason,
					Message:       message,
				}).Get(ctx)
				return err
			},
		),
		"remove_node_status_condition": scriptrt.MakeStarFn(
			"Remove a Kubernetes Node status condition by type. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
				{Name: "condition_type", Doc: "The Node condition type to remove."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, node, conditionType string) error {
				_, err := m.removeNodeStatusConditionFn(ctx, removeNodeStatusConditionArgs{
					ClusterName:   cluster,
					NodeName:      node,
					ConditionType: coreV1.NodeConditionType(conditionType),
				}).Get(ctx)
				return err
			},
		),
		"set_node_label": scriptrt.MakeStarFn(
			"Add or update a label on a Kubernetes Node. Pass both expected_uid and expected_value to require the same node UID and prior label value in the update. On a retry, the expected node UID and desired label value count as success. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
				{Name: "key", Doc: "The label key."},
				{Name: "value", Doc: "The label value."},
				{Name: "expected_uid", Doc: "The expected Kubernetes Node UID. Requires expected_value.", Optional: true, Default: ""},
				{Name: "expected_value", Doc: "The expected value of the existing label. An empty string matches an existing empty value. Requires expected_uid.", Optional: true, Default: starlark.None},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, node, key, value, expectedUID string, expectedValue starlark.Value) error {
				var priorValue *string
				if expectedValue != starlark.None {
					prior, ok := starlark.AsString(expectedValue)
					if !ok {
						return fmt.Errorf("expected_value must be a string")
					}
					priorValue = &prior
				}
				_, err := m.setNodeLabelFn(ctx, setNodeLabelArgs{
					ClusterName:   cluster,
					NodeName:      node,
					Key:           key,
					Value:         value,
					ExpectedUID:   expectedUID,
					ExpectedValue: priorValue,
				}).Get(ctx)
				return err
			},
		),
		"bulk_set_node_labels": scriptrt.MakeStarFn(
			"Set labels on the given nodes in one call: each requested key is written, other labels are never touched. The batch is not atomic and fails forward: per-node failures come back in the result while successes stand, with no rollback, and a node already carrying the requested values counts as success. The cluster is the tenant's single configured cluster, never a parameter. Example: result = kubernetes.bulk_set_node_labels([\"node-1\"], {\"screening.example.com/role\": \"screening\"}); failed = result.failures.",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "Names of the nodes to label. At most 1000 per call."},
				{Name: "labels", Doc: "Labels set on every node (e.g. {\"screening.example.com/role\": \"screening\"})."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "BulkNodeMutationResult with per-node failure reasons; nodes absent from it succeeded."},
			},
			func(ctx workflow.Context, nodes []string, nodeLabels map[string]string) (*BulkNodeMutationResult, error) {
				return m.BulkSetNodeLabels(ctx, []BulkSetNodeLabelsEntry{{Nodes: nodes, Labels: nodeLabels}})
			},
		),
		"remove_node_label": scriptrt.MakeStarFn(
			"Remove a label from a Kubernetes Node. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
				{Name: "key", Doc: "The label key to remove."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, node, key string) error {
				_, err := m.removeNodeLabelFn(ctx, removeNodeLabelArgs{
					ClusterName: cluster,
					NodeName:    node,
					Key:         key,
				}).Get(ctx)
				return err
			},
		),
		"bulk_remove_node_labels": scriptrt.MakeStarFn(
			"Remove label keys from many nodes: a node carrying none of the keys counts as success, and other labels are never touched. Fail-forward: per-node failures come back in the result while successes stand, with no rollback. The cluster is the tenant's single configured cluster, never a parameter. Example: result = kubernetes.bulk_remove_node_labels([\"node-1\", \"node-2\"], [\"screening.example.com/role\"]); failed = result.failures. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "Node names to remove the labels from (max 1000 per call)."},
				{Name: "keys", Doc: "The label keys removed from every node (max 256 per call)."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "BulkNodeMutationResult with per-node failure reasons; nodes absent from it succeeded."},
			},
			m.BulkRemoveNodeLabels,
		),
		"list_crs": scriptrt.MakeStarFn(
			"List all custom resources of a given type in a cluster. Can only be called from within a Temporal workflow.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "gvr", Doc: "The GroupVersionResource of the CR type (created via k8s.gvr())."},
			},
			[]scriptrt.Return{
				{Name: "crs", Doc: "List of CRDetail objects with name, node, status fields, and completion time."},
			},
			func(ctx workflow.Context, cluster string, gvr *GVR) (*CRList, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				result, err := m.listCRsFn(ctx, listCRsArgs{
					ClusterName: cluster,
					GVR:         gvr,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return &CRList{CRs: result.CRs}, nil
			},
		),
		"create_pod": scriptrt.MakeStarFn(
			"Create a long-running pod on a specific node for running commands via exec_in_pod. The pod is automatically deleted after the TTL expires. Call delete_pod when done to clean up early.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this pod session. Used in the pod name for identification. Must be unique within a workflow run."},
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "namespace", Doc: "The namespace for the pod."},
				{Name: "node", Doc: "The name of the node to schedule on."},
				{Name: "image", Doc: "The container image to use.", Optional: true, Default: "busybox:latest"},
				{Name: "env", Doc: "Environment variables as a dict.", Optional: true, Default: map[string]string{}},
				{Name: "ttl", Doc: "Time-to-live for the pod as a duration string (e.g. '4h', '168h'). Pod exits after this duration. Defaults to 168h (7 days).", Optional: true, Default: "168h"},
				{Name: "gpu_count", Doc: "Number of nvidia.com/gpu to request on the container. Required for nvidia-smi or CUDA access. Defaults to 0 (no GPU).", Optional: true, Default: int64(0)},
			},
			[]scriptrt.Return{
				{Name: "pod", Doc: "PodHandle with pod_name for use with exec_in_pod and delete_pod."},
			},
			func(ctx workflow.Context, name, cluster, namespace, node, image string, env map[string]string, ttlStr string, gpuCount int64) (*PodHandle, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				ttl, err := time.ParseDuration(ttlStr)
				if err != nil {
					return nil, fmt.Errorf("invalid ttl duration %q: %w", ttlStr, err)
				}

				result, err := m.createPodFn(ctx, createPodArgs{
					ClusterName: cluster,
					Namespace:   namespace,
					NodeName:    node,
					Name:        name,
					Image:       image,
					Environment: env,
					TTL:         ttl,
					GPUCount:    gpuCount,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to create pod on node %s: %w", node, err)
				}

				return &PodHandle{
					PodName:   result.PodName,
					Cluster:   cluster,
					Namespace: namespace,
				}, nil
			},
		),
		"pod_handle": scriptrt.MakeStarFn(
			"Create a PodHandle for an existing pod. Use this to exec or delete pods not created by create_pod.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "namespace", Doc: "The namespace of the pod."},
				{Name: "pod_name", Doc: "The name of the pod."},
			},
			[]scriptrt.Return{
				{Name: "pod", Doc: "PodHandle for use with exec, delete_pod, and describe_pod."},
			},
			func(ctx workflow.Context, cluster, namespace, podName string) (*PodHandle, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				return &PodHandle{
					PodName:   podName,
					Cluster:   cluster,
					Namespace: namespace,
				}, nil
			},
		),
		"tenant_pod_handle": scriptrt.MakeStarFn(
			"Create a PodHandle for an existing pod. The cluster is the tenant's single configured cluster, never a parameter. Use pod_handle to name a cluster explicitly. Example: pod = kubernetes.tenant_pod_handle(\"veracity\", \"veracity-home-0\"); result = kubernetes.exec_in_pod(pod, \"nvidia-smi\").",
			[]scriptrt.Param{
				{Name: "namespace", Doc: "The namespace of the pod."},
				{Name: "pod_name", Doc: "The name of the pod."},
			},
			[]scriptrt.Return{
				{Name: "pod", Doc: "PodHandle for use with exec, delete_pod, and describe_pod."},
			},
			m.TenantPodHandle,
		),
		"exec_in_pod": scriptrt.MakeStarFn(
			"Execute a command in a running pod. Returns stdout, stderr, and exit code. Nothing is written in the pod: the kill finds the command through a tag in its environment (a command that scrubs its environment escapes it), and needs grep in the container image, plus tr when keep_descendants_alive is set.",
			[]scriptrt.Param{
				{Name: "pod", Doc: "The PodHandle from create_pod or pod_handle."},
				{Name: "command", Doc: "The command to execute."},
				{Name: "args", Doc: "Literal arguments to append to the command; shell syntax belongs in command.", Optional: true, Default: []string{}},
				{Name: "timeout", Doc: "Timeout for the command as a duration string (e.g. '5m', '1h'). Max 24h. Defaults to 5m. Counts from the first attempt's schedule across retries; expiry kills the command in the pod.", Optional: true, Default: "5m"},
				{Name: "env", Doc: "Environment variables as a dict. Values may use {secret:NAME} placeholders. Names must be shell identifiers.", Optional: true, Default: map[string]string{}},
				{Name: "container", Doc: "Container to exec into. Defaults to 'executor', the create_pod container name.", Optional: true, Default: defaultExecutorContainerName},
				{Name: "maximum_attempts", Doc: "Maximum Temporal activity attempts. Zero keeps the module default of retrying until the timeout; one disables retries. Each retry kills what the previous attempt left running, then re-runs the whole command.", Optional: true, Default: 0},
				{Name: "keep_descendants_alive", Doc: "On every kill this call issues (timeout, retry sweep, failure cleanup), signal only the command itself and leave processes it spawned running, including runs it detached into their own sessions. By default a kill takes the command's whole process group when the image has setsid, otherwise only the tagged processes.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "ExecResult with exit_code, stdout, stderr, stdout_truncated, and stderr_truncated."},
			},
			func(ctx workflow.Context, pod *PodHandle, command string, args []string, timeoutStr string, env map[string]string, container string, maximumAttempts int, keepDescendantsAlive bool) (*ExecResult, error) {
				timeout, err := time.ParseDuration(timeoutStr)
				if err != nil {
					return nil, fmt.Errorf("invalid timeout duration %q: %w", timeoutStr, err)
				}
				if timeout > maxExecTimeout {
					return nil, fmt.Errorf("timeout %v exceeds maximum allowed duration of %v", timeout, maxExecTimeout)
				}
				if container == "" {
					return nil, fmt.Errorf("container must be a non-empty container name")
				}
				if maximumAttempts < 0 {
					return nil, errors.New("maximum_attempts must not be negative")
				}
				if maximumAttempts > math.MaxInt32 {
					return nil, fmt.Errorf("maximum_attempts must not exceed %d", math.MaxInt32)
				}
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, pod.Cluster); validationErr != nil {
					return nil, validationErr
				}

				if secretNames := secrets.NamesFromEnvironment(env); len(secretNames) > 0 {
					ctx = secrets.Provide(ctx, secretNames)
				}

				var opts []temporalutil.ActivityOption
				if maximumAttempts > 0 {
					opts = append(opts, temporalutil.WithActivityMaximumAttempts(int32(maximumAttempts)))
				}

				result, err := m.execInPodFn(ctx, execInPodArgs{
					ClusterName:          pod.Cluster,
					Namespace:            pod.Namespace,
					PodName:              pod.PodName,
					Command:              command,
					Args:                 args,
					Env:                  env,
					Container:            container,
					Timeout:              timeout,
					KeepDescendantsAlive: keepDescendantsAlive,
				}, opts...).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to exec in pod %s: %w", pod.PodName, err)
				}

				return &ExecResult{
					ExitCode:        result.ExitCode,
					Stdout:          result.Stdout,
					Stderr:          result.Stderr,
					StdoutTruncated: result.StdoutTruncated,
					StderrTruncated: result.StderrTruncated,
				}, nil
			},
		),
		"delete_pod": scriptrt.MakeStarFn(
			"Delete a pod. Waits for full deletion by default. Safe to call if the pod has already been deleted.",
			[]scriptrt.Param{
				{Name: "pod", Doc: "The PodHandle from create_pod or pod_handle."},
				{Name: "wait", Doc: "Wait for the pod to be fully deleted before returning. Defaults to True.", Optional: true, Default: true},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, pod *PodHandle, wait bool) error {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, pod.Cluster); validationErr != nil {
					return validationErr
				}
				_, err := m.deletePodFn(ctx, deletePodArgs{
					ClusterName:     pod.Cluster,
					Namespace:       pod.Namespace,
					PodName:         pod.PodName,
					WaitForDeletion: wait,
				}).Get(ctx)
				return err
			},
		),
		"list_node_pods": scriptrt.MakeStarFn(
			"List all Remediation Orchestrator session pods on a specific node.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "namespace", Doc: "The namespace to list pods in."},
				{Name: "node", Doc: "The name of the node."},
			},
			[]scriptrt.Return{
				{Name: "pods", Doc: "SessionPodList with a list of SessionPodDetail objects."},
			},
			func(ctx workflow.Context, cluster, namespace, node string) (*SessionPodList, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				result, err := m.listNodePodsFn(ctx, listNodePodsArgs{
					ClusterName: cluster,
					Namespace:   namespace,
					NodeName:    node,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				details := make([]*SessionPodDetail, 0, len(result.Pods))
				for _, p := range result.Pods {
					details = append(details, sessionPodDetailFromPod(&p))
				}
				return &SessionPodList{Pods: details}, nil
			},
		),
		"list_pods": scriptrt.MakeStarFn(
			"List pods in a namespace, optionally filtered by a label selector and a node. The cluster is the tenant's single configured cluster, never a parameter. Labels are not unique in Kubernetes, so callers select the pod they want from the result (e.g. via pod_handle).",
			[]scriptrt.Param{
				{Name: "namespace", Doc: "The namespace to list pods in."},
				{Name: "label_selector", Doc: "A Kubernetes label selector (e.g. \"app=veracity,role=management\").", Optional: true, Default: ""},
				{Name: "node", Doc: "Only list pods scheduled on this node.", Optional: true, Default: ""},
				{Name: "limit", Doc: "Maximum number of pods to return. Must be positive. Defaults to 500.", Optional: true, Default: defaultListPodsLimit},
			},
			[]scriptrt.Return{
				{Name: "pods", Doc: "PodList with a list of PodDetail objects."},
			},
			func(ctx workflow.Context, namespace, labelSelector, node string, limit int) (*PodList, error) {
				cluster, err := m.tenantClusterName(ctx)
				if err != nil {
					return nil, err
				}
				result, err := m.listPodsFn(ctx, listPodsArgs{
					ClusterName:   cluster,
					Namespace:     namespace,
					LabelSelector: labelSelector,
					NodeName:      node,
					Limit:         limit,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return &PodList{Pods: result.Pods}, nil
			},
		),
		"describe_pod": scriptrt.MakeStarFn(
			"Get details about a pod.",
			[]scriptrt.Param{
				{Name: "pod", Doc: "The PodHandle from create_pod or pod_handle."},
			},
			[]scriptrt.Return{
				{Name: "details", Doc: "SessionPodDetail with name, node, phase, image, and other metadata."},
			},
			func(ctx workflow.Context, pod *PodHandle) (*SessionPodDetail, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, pod.Cluster); validationErr != nil {
					return nil, validationErr
				}
				result, err := m.getSessionPodFn(ctx, getSessionPodArgs{
					ClusterName: pod.Cluster,
					Namespace:   pod.Namespace,
					PodName:     pod.PodName,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return sessionPodDetailFromPod(&result.Pod), nil
			},
		),
		"create_idle_blocker_pod": scriptrt.MakeStarFn(
			"Create a minimal pod pinned to a node that prevents the node from appearing idle. The pod persists until deleted. Idempotent: returns the existing pod if one is already present on the node. Intent is keyed to the node's Kubernetes UID.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node to schedule on."},
				{Name: "namespace", Doc: "The namespace for the pod. Defaults to the tenant idle_blocker_namespace setting (\"default\" when unset).", Optional: true, Default: ""},
				{Name: "image", Doc: "The container image to use.", Optional: true, Default: defaultIdleBlockerImage},
			},
			[]scriptrt.Return{
				{Name: "pod", Doc: "PodHandle for use with delete_pod or delete_idle_blocker_pod."},
			},
			func(ctx workflow.Context, cluster, node, namespace, image string) (*PodHandle, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				if namespace == "" {
					ns, err := m.config.GetIdleBlockerNamespace(ctx)
					if err != nil {
						return nil, err
					}
					namespace = ns
				}
				result, err := m.createIdleBlockerPodFn(ctx, createIdleBlockerPodArgs{
					ClusterName: cluster,
					Namespace:   namespace,
					NodeName:    node,
					Image:       image,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to create idle-blocker pod on node %s: %w", node, err)
				}

				return &PodHandle{
					PodName:   result.PodName,
					Cluster:   cluster,
					Namespace: namespace,
				}, nil
			},
		),
		"delete_idle_blocker_pod": scriptrt.MakeStarFn(
			"Delete the idle-blocker pod on a node and mark the intent released for the current node's Kubernetes UID. Sync does not recreate the pod for that UID. Safe to call if the pod has already been deleted.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node the idle-blocker pod is pinned to."},
				{Name: "namespace", Doc: "The namespace of the pod. Defaults to the stored intent namespace or tenant idle_blocker_namespace setting.", Optional: true, Default: ""},
				{Name: "wait", Doc: "Wait for the pod to be fully deleted before returning. Defaults to True.", Optional: true, Default: true},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, cluster, node, namespace string, wait bool) error {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return validationErr
				}
				_, err := m.deleteIdleBlockerPodFn(ctx, deleteIdleBlockerPodArgs{
					ClusterName:     cluster,
					Namespace:       namespace,
					NodeName:        node,
					WaitForDeletion: wait,
				}).Get(ctx)
				return err
			},
		),
		"list_idle_blocker_pods": scriptrt.MakeStarFn(
			"List idle-blocker pods on a specific node.",
			[]scriptrt.Param{
				{Name: "cluster", Doc: "The name of the cluster."},
				{Name: "node", Doc: "The name of the node."},
				{Name: "namespace", Doc: "The namespace to list pods in. Defaults to the stored intent namespace or tenant idle_blocker_namespace setting.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "pods", Doc: "SessionPodList with idle-blocker pod details."},
			},
			func(ctx workflow.Context, cluster, node, namespace string) (*SessionPodList, error) {
				if validationErr := m.config.validateClusterAllowedInWorkflow(ctx, cluster); validationErr != nil {
					return nil, validationErr
				}
				result, err := m.listIdleBlockerPodsFn(ctx, listIdleBlockerPodsArgs{
					ClusterName: cluster,
					Namespace:   namespace,
					NodeName:    node,
				}).Get(ctx)
				if err != nil {
					return nil, err
				}
				details := make([]*SessionPodDetail, 0, len(result.Pods))
				for i := range result.Pods {
					details = append(details, sessionPodDetailFromPod(&result.Pods[i]))
				}
				return &SessionPodList{Pods: details}, nil
			},
		),
	}
	m.addDiagnosticReadFunctions(members)
	return members
}

// RunPodResult is the Starlark-exposed result type for kubernetes.run_pod().
type RunPodResult struct {
	ExitCode           int
	Logs               string
	TerminationMessage string
}

func (r *RunPodResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"exit_code":           scriptrt.MakeStarValue("Exit code of the command", r.ExitCode),
		"logs":                scriptrt.MakeStarValue("Pod logs (stdout and stderr combined)", r.Logs),
		"termination_message": scriptrt.MakeStarValue("Container termination error message", r.TerminationMessage),
	}
}

// NodeInfo is the Starlark-exposed type for individual node details.
type NodeInfo struct {
	UID           string
	Name          string
	Cluster       string
	ProviderID    string
	BootID        string
	InternalIP    string
	Unschedulable bool
	Taints        []*Taint
	Conditions    []*Condition
}

func (n *NodeInfo) Attrs() scriptrt.StarDict {
	taintKeys := make([]string, 0, len(n.Taints))
	for _, t := range n.Taints {
		taintKeys = append(taintKeys, t.Key)
	}
	return scriptrt.StarDict{
		"uid":           scriptrt.MakeStarValue("The Kubernetes UID of the node.", n.UID),
		"name":          scriptrt.MakeStarValue("The name of the node.", n.Name),
		"cluster":       scriptrt.MakeStarValue("The cluster the node belongs to.", n.Cluster),
		"provider_id":   scriptrt.MakeStarValue("The cloud provider ID reported by Kubernetes.", n.ProviderID),
		"boot_id":       scriptrt.MakeStarValue("The boot ID reported by the node.", n.BootID),
		"internal_ip":   scriptrt.MakeStarValue("The node's internal IP address, if known.", n.InternalIP),
		"unschedulable": scriptrt.MakeStarValue("Whether the node is cordoned.", n.Unschedulable),
		"taints":        scriptrt.MakeStarValue("Taint keys on the node.", taintKeys),
		"conditions":    scriptrt.MakeStarValue("Kubernetes NodeConditions on the node.", n.Conditions),
	}
}

// NodeList is the Starlark-exposed result type for kubernetes.list_nodes().
type NodeList struct {
	Nodes []*Node
}

func (nl *NodeList) Attrs() scriptrt.StarDict {
	infos := make([]*NodeInfo, 0, len(nl.Nodes))
	for _, n := range nl.Nodes {
		infos = append(infos, nodeInfoFromNode(n))
	}
	return scriptrt.StarDict{
		"nodes": scriptrt.MakeStarValue("List of nodes in the cluster.", infos),
	}
}

// NodeDetail is the Starlark-exposed type for nodes read live from the
// cluster with the label values the caller asked for; the registry sync
// mirrors only the configured domain_label_key. Taints and cordon state come
// back unfiltered so callers can tell their own markers from someone else's,
// and the Ready condition feeds launchability.
type NodeDetail struct {
	Name          string            `json:"name"`
	Labels        map[string]string `json:"labels"`
	Taints        []*Taint          `json:"taints"`
	Unschedulable bool              `json:"unschedulable"`
	Ready         string            `json:"ready"`
	ReadyReason   string            `json:"ready_reason"`
	// GPUCapacity guards role moves: a node without GPUs must never enter a
	// testing role. GPUAllocatable feeds launchability: below capacity means
	// the device plugin marked a GPU unhealthy.
	GPUCapacity    int64 `json:"gpu_capacity"`
	GPUAllocatable int64 `json:"gpu_allocatable"`
}

func (n *NodeDetail) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":            scriptrt.MakeStarValue("The name of the node.", n.Name),
		"labels":          scriptrt.MakeStarValue("The requested label keys present on the node.", n.Labels),
		"taints":          scriptrt.MakeStarValue("Taints on the node, each with key, value, and effect.", n.Taints),
		"unschedulable":   scriptrt.MakeStarValue("Whether the node is cordoned.", n.Unschedulable),
		"ready":           scriptrt.MakeStarValue("The node's Ready condition status: True, False, or Unknown; empty when the node reports none.", n.Ready),
		"ready_reason":    scriptrt.MakeStarValue("Machine-readable reason on the Ready condition.", n.ReadyReason),
		"gpu_capacity":    scriptrt.MakeStarValue("GPUs in status.capacity (nvidia.com/gpu), 0 when absent.", n.GPUCapacity),
		"gpu_allocatable": scriptrt.MakeStarValue("GPUs in status.allocatable (nvidia.com/gpu), 0 when absent.", n.GPUAllocatable),
	}
}

func (t *Taint) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"key":    scriptrt.MakeStarValue("The taint key.", t.Key),
		"value":  scriptrt.MakeStarValue("The taint value.", t.Value),
		"effect": scriptrt.MakeStarValue("The taint effect: NoSchedule, PreferNoSchedule, or NoExecute.", t.Effect),
	}
}

// NodeDetailList carries the resolved cluster name alongside the nodes
// because list_node_details resolves the cluster implicitly, so without
// it a caller could not tell which cluster answered.
type NodeDetailList struct {
	Cluster string
	Nodes   []*NodeDetail
}

func (l *NodeDetailList) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"cluster": scriptrt.MakeStarValue("The cluster the nodes were read from.", l.Cluster),
		"nodes":   scriptrt.MakeStarValue("List of node details.", l.Nodes),
	}
}

// gpuResourceName is fixed rather than a caller argument because the NVIDIA
// device plugin always advertises GPUs under this one name.
const gpuResourceName = coreV1.ResourceName("nvidia.com/gpu")

func nodeDetailFromK8sNode(node *coreV1.Node, labelKeys []string) *NodeDetail {
	nodeLabels := make(map[string]string, len(labelKeys))
	for _, key := range labelKeys {
		if value, ok := node.Labels[key]; ok {
			nodeLabels[key] = value
		}
	}
	taints := make([]*Taint, 0, len(node.Spec.Taints))
	for _, taint := range node.Spec.Taints {
		t := &Taint{
			Key:    taint.Key,
			Value:  taint.Value,
			Effect: string(taint.Effect),
		}
		if taint.TimeAdded != nil {
			t.TimeAdded = taint.TimeAdded.Time
		}
		taints = append(taints, t)
	}
	ready, readyReason := "", ""
	for _, condition := range node.Status.Conditions {
		if condition.Type == coreV1.NodeReady {
			ready = string(condition.Status)
			readyReason = condition.Reason
			break
		}
	}
	gpuCapacity := node.Status.Capacity[gpuResourceName]
	gpuAllocatable := node.Status.Allocatable[gpuResourceName]
	return &NodeDetail{
		Name:           node.Name,
		Labels:         nodeLabels,
		Taints:         taints,
		Unschedulable:  node.Spec.Unschedulable,
		Ready:          ready,
		ReadyReason:    readyReason,
		GPUCapacity:    gpuCapacity.Value(),
		GPUAllocatable: gpuAllocatable.Value(),
	}
}

// ListNodeDetails reads the tenant's nodes live with the requested label
// values for module-to-module callers; the touchless kubernetes platform
// reads placement labels through this. Its per-tick read passes no filters:
// it needs every node to spot unlabeled nodes, drift, and foreign cordons or
// taints. The cluster is the tenant's single configured cluster, never a
// parameter. pageSize must be positive and the activity caps it at the max.
func (m *Module) ListNodeDetails(ctx workflow.Context, labelKeys []string, labelSelector, taintKey string, pageSize int64) (*NodeDetailList, error) {
	cluster, err := m.tenantClusterName(ctx)
	if err != nil {
		return nil, err
	}
	result, err := m.listNodeDetailsFn(ctx, listNodeDetailsArgs{
		ClusterName:   cluster,
		LabelKeys:     labelKeys,
		LabelSelector: labelSelector,
		TaintKey:      taintKey,
		PageSize:      pageSize,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return &NodeDetailList{Cluster: cluster, Nodes: result.Nodes}, nil
}

func nodeInfoFromNode(n *Node) *NodeInfo {
	conditions := make([]*Condition, 0, len(n.Conditions))
	for i := range n.Conditions {
		nc := n.Conditions[i]
		conditions = append(conditions, &Condition{Condition: metaV1.Condition{
			Type:               string(nc.Type),
			Status:             metaV1.ConditionStatus(nc.Status),
			Reason:             nc.Reason,
			Message:            nc.Message,
			LastTransitionTime: nc.LastTransitionTime,
		}})
	}
	internalIP := ""
	if n.InternalIP.IsValid() {
		internalIP = n.InternalIP.String()
	}
	return &NodeInfo{
		UID:           n.UID,
		Name:          n.Name,
		Cluster:       n.Cluster,
		ProviderID:    n.ProviderID,
		BootID:        n.BootID,
		InternalIP:    internalIP,
		Unschedulable: n.Unschedulable,
		Taints:        n.Taints,
		Conditions:    conditions,
	}
}

// Condition wraps metaV1.Condition to expose it as a Starlark type.
type Condition struct {
	metaV1.Condition
}

func (c *Condition) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"type":                 scriptrt.MakeStarValue("The condition type.", c.Type),
		"status":               scriptrt.MakeStarValue("The condition status: True, False, or Unknown.", string(c.Status)),
		"reason":               scriptrt.MakeStarValue("Machine-readable reason.", c.Reason),
		"message":              scriptrt.MakeStarValue("Human-readable message.", c.Message),
		"last_transition_time": scriptrt.MakeStarValue("When the condition last transitioned.", c.LastTransitionTime.Format(time.RFC3339)),
	}
}

// CRInfo is the Starlark-exposed type for individual CR details.
type CRInfo struct {
	Name           string
	NodeName       string
	Conditions     []*Condition
	CompletionTime string
	CreatedAt      string
}

func (c *CRInfo) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":            scriptrt.MakeStarValue("The name of the CR.", c.Name),
		"node_name":       scriptrt.MakeStarValue("The node associated with this CR.", c.NodeName),
		"conditions":      scriptrt.MakeStarValue("Kubernetes status conditions on the CR.", c.Conditions),
		"completion_time": scriptrt.MakeStarValue("When the CR was marked complete, or empty string.", c.CompletionTime),
		"created_at":      scriptrt.MakeStarValue("When the CR was created (RFC3339).", c.CreatedAt),
	}
}

// CRList is the Starlark-exposed result type for kubernetes.list_crs().
type CRList struct {
	CRs []*CRDetail
}

func (cl *CRList) Attrs() scriptrt.StarDict {
	infos := make([]*CRInfo, 0, len(cl.CRs))
	for _, cr := range cl.CRs {
		conditions := make([]*Condition, 0, len(cr.Conditions))
		for i := range cr.Conditions {
			conditions = append(conditions, &Condition{Condition: cr.Conditions[i]})
		}
		infos = append(infos, &CRInfo{
			Name:           cr.Name,
			NodeName:       cr.NodeName,
			Conditions:     conditions,
			CompletionTime: cr.CompletionTime,
			CreatedAt:      cr.CreatedAt,
		})
	}
	return scriptrt.StarDict{
		"crs": scriptrt.MakeStarValue("List of custom resources.", infos),
	}
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	specs := []client.ScheduleOptions{{
		ID: SyncNodesScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: m.syncInterval}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        SyncNodesScheduleID,
			Workflow:  SyncAllNodesAndTriggerWorkflowName,
			TaskQueue: taskQueue,
		},
	}}
	if m.crPollerReg != nil {
		specs = append(specs, m.crPollerReg.ScheduleOptions(taskQueue))
	}
	return specs
}

// PodHandle is the Starlark-exposed type for referencing a session pod.
type PodHandle struct {
	PodName   string
	Cluster   string
	Namespace string
}

func (p *PodHandle) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"pod_name":  scriptrt.MakeStarValue("The name of the pod.", p.PodName),
		"cluster":   scriptrt.MakeStarValue("The cluster the pod is running in.", p.Cluster),
		"namespace": scriptrt.MakeStarValue("The namespace of the pod.", p.Namespace),
	}
}

// ExecResult is the Starlark-exposed result type for kubernetes.exec_in_pod().
type ExecResult struct {
	ExitCode        int
	Stdout          string
	Stderr          string
	StdoutTruncated bool
	StderrTruncated bool
}

func (r *ExecResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"exit_code":        scriptrt.MakeStarValue("Exit code of the command.", r.ExitCode),
		"stdout":           scriptrt.MakeStarValue("Standard output of the command.", r.Stdout),
		"stderr":           scriptrt.MakeStarValue("Standard error of the command.", r.Stderr),
		"stdout_truncated": scriptrt.MakeStarValue("Stdout was cut at the output cap; the tail is lost.", r.StdoutTruncated),
		"stderr_truncated": scriptrt.MakeStarValue("Stderr was cut at the output cap; the tail is lost.", r.StderrTruncated),
	}
}

// SessionPodDetail is the Starlark-exposed type for session pod details.
type SessionPodDetail struct {
	Name              string
	Namespace         string
	NodeName          string
	Phase             string
	Session           string
	WorkflowID        string
	RunID             string
	Image             string
	CreatedAt         time.Time
	Conditions        map[string]string
	DeletionTimestamp *time.Time
}

func (s *SessionPodDetail) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":               scriptrt.MakeStarValue("Pod name.", s.Name),
		"namespace":          scriptrt.MakeStarValue("Pod namespace.", s.Namespace),
		"node_name":          scriptrt.MakeStarValue("Node the pod is running on.", s.NodeName),
		"phase":              scriptrt.MakeStarValue("Pod phase (Pending, Running, Succeeded, Failed).", s.Phase),
		"session":            scriptrt.MakeStarValue("Session name passed to create_pod.", s.Session),
		"workflow_id":        scriptrt.MakeStarValue("Temporal workflow ID that created this pod.", s.WorkflowID),
		"run_id":             scriptrt.MakeStarValue("Temporal workflow run ID.", s.RunID),
		"image":              scriptrt.MakeStarValue("Container image.", s.Image),
		"created_at":         scriptrt.MakeStarValue("Pod creation timestamp.", s.CreatedAt),
		"conditions":         scriptrt.MakeStarValue("Pod condition statuses by type, e.g. {\"Ready\": \"True\"}. A Running pod with a failing readiness probe has Ready \"False\".", s.Conditions),
		"deletion_timestamp": scriptrt.MakeStarValue("Deletion time when the pod is terminating, None otherwise. A terminating pod keeps phase Running until its containers stop.", s.DeletionTimestamp),
	}
}

// SessionPodList is the Starlark-exposed result type for kubernetes.list_session_pods().
type SessionPodList struct {
	Pods []*SessionPodDetail
}

func (l *SessionPodList) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"pods": scriptrt.MakeStarValue("List of session pod details.", l.Pods),
	}
}

// defaultListPodsLimit is the list_pods limit when the caller gives none.
const defaultListPodsLimit = 500

// PodDetail is the Starlark-exposed type for any pod, not just pods this
// module created. Unlike SessionPodDetail it carries the pod's labels, which
// callers selecting by label need to pick one pod from several matches.
type PodDetail struct {
	Name              string
	Namespace         string
	NodeName          string
	Phase             string
	Image             string
	Labels            map[string]string
	CreatedAt         time.Time
	Conditions        map[string]string
	DeletionTimestamp *time.Time
}

func (p *PodDetail) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":               scriptrt.MakeStarValue("Pod name.", p.Name),
		"namespace":          scriptrt.MakeStarValue("Pod namespace.", p.Namespace),
		"node_name":          scriptrt.MakeStarValue("Node the pod is running on.", p.NodeName),
		"phase":              scriptrt.MakeStarValue("Pod phase (Pending, Running, Succeeded, Failed).", p.Phase),
		"image":              scriptrt.MakeStarValue("Container image.", p.Image),
		"labels":             scriptrt.MakeStarValue("The pod's labels.", p.Labels),
		"created_at":         scriptrt.MakeStarValue("Pod creation timestamp.", p.CreatedAt),
		"conditions":         scriptrt.MakeStarValue("Pod condition statuses by type, e.g. {\"Ready\": \"True\"}. A Running pod with a failing readiness probe has Ready \"False\".", p.Conditions),
		"deletion_timestamp": scriptrt.MakeStarValue("Deletion time when the pod is terminating, None otherwise. A terminating pod keeps phase Running until its containers stop.", p.DeletionTimestamp),
	}
}

// PodList is the Starlark-exposed result type for kubernetes.list_pods().
type PodList struct {
	Pods []*PodDetail
}

func (l *PodList) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"pods": scriptrt.MakeStarValue("List of pod details.", l.Pods),
	}
}

// podDeletionTimestamp returns the pod's deletion time, nil when the pod is
// not terminating, as a plain time for the Starlark layer (None when nil).
func podDeletionTimestamp(p *coreV1.Pod) *time.Time {
	if p.DeletionTimestamp == nil {
		return nil
	}
	deletion := p.DeletionTimestamp.Time
	return &deletion
}

// podConditions projects the pod's conditions to type -> status ("True",
// "False", "Unknown"), so callers read any condition without new fields.
func podConditions(p *coreV1.Pod) map[string]string {
	conditions := make(map[string]string, len(p.Status.Conditions))
	for _, condition := range p.Status.Conditions {
		conditions[string(condition.Type)] = string(condition.Status)
	}
	return conditions
}

func podDetailFromPod(p *coreV1.Pod) *PodDetail {
	image := ""
	if len(p.Spec.Containers) > 0 {
		image = p.Spec.Containers[0].Image
	}
	return &PodDetail{
		Name:              p.Name,
		Namespace:         p.Namespace,
		NodeName:          p.Spec.NodeName,
		Phase:             string(p.Status.Phase),
		Image:             image,
		Labels:            p.Labels,
		CreatedAt:         p.CreationTimestamp.Time,
		Conditions:        podConditions(p),
		DeletionTimestamp: podDeletionTimestamp(p),
	}
}

func sessionPodDetailFromPod(p *coreV1.Pod) *SessionPodDetail {
	image := ""
	if len(p.Spec.Containers) > 0 {
		image = p.Spec.Containers[0].Image
	}
	return &SessionPodDetail{
		Name:              p.Name,
		Namespace:         p.Namespace,
		NodeName:          p.Spec.NodeName,
		Phase:             string(p.Status.Phase),
		Session:           p.Labels["maestro.nvidia.com/session"],
		WorkflowID:        p.Annotations["maestro.nvidia.com/workflow-id"],
		RunID:             p.Annotations["maestro.nvidia.com/run-id"],
		Image:             image,
		CreatedAt:         p.CreationTimestamp.Time,
		Conditions:        podConditions(p),
		DeletionTimestamp: podDeletionTimestamp(p),
	}
}

// TenantPodHandle builds a handle for an existing pod on the tenant's single
// configured cluster. No allowlist check: the name comes from the same config
// the allowlist reads. Exported for the future touchless KubernetesAPI slice;
// the tenant_pod_handle builtin binds it.
func (m *Module) TenantPodHandle(ctx workflow.Context, namespace, podName string) (*PodHandle, error) {
	cluster, err := m.tenantClusterName(ctx)
	if err != nil {
		return nil, err
	}
	return &PodHandle{
		PodName:   podName,
		Cluster:   cluster,
		Namespace: namespace,
	}, nil
}

// tenantClusterName resolves the tenant's single cluster without a caller
// parameter: the one cluster_names entry when set, otherwise the one context
// in the kubeconfig. Anything else is a config shape this builtin refuses,
// since a multi-cluster tenant should be split into one tenant per cluster.
func (m *Module) tenantClusterName(ctx workflow.Context) (string, error) {
	clusterNames, err := m.config.GetClusterNames(ctx)
	if err != nil {
		return "", err
	}
	if len(clusterNames) == 0 {
		result, err := m.getClustersFromConfigFn(ctx, getClustersFromConfigArgs{}).Get(ctx)
		if err != nil {
			return "", err
		}
		clusterNames = result.Clusters
	}
	if len(clusterNames) != 1 {
		return "", fmt.Errorf("the tenant must have exactly one kubernetes cluster; got %d", len(clusterNames))
	}
	return clusterNames[0], nil
}

// BulkNodeMutationResult is the Starlark-exposed result for bulk node
// mutation calls.
type BulkNodeMutationResult struct {
	Failures map[string]string
}

func (r *BulkNodeMutationResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"failures": scriptrt.MakeStarValue("Per-node failure reasons keyed by node name; nodes absent from the map succeeded.", r.Failures),
	}
}

// BulkAddTaint applies one taint to many nodes, fail-forward with per-node
// failures and no rollback. The cluster is the tenant's single configured
// cluster. Backs the bulk_add_taint builtin and is exported for the
// touchless kubernetes platform.
func (m *Module) BulkAddTaint(ctx workflow.Context, nodes []string, key, value, effect string) (*BulkNodeMutationResult, error) {
	cluster, err := m.tenantClusterName(ctx)
	if err != nil {
		return nil, err
	}
	result, err := m.bulkAddTaintFn(ctx, bulkAddTaintArgs{
		ClusterName: cluster,
		Nodes:       nodes,
		Key:         key,
		Value:       value,
		Effect:      effect,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return &BulkNodeMutationResult{Failures: result.Failures}, nil
}

// BulkRemoveTaint removes the taint with the given key from many nodes,
// fail-forward with per-node failures and no rollback. The cluster is the
// tenant's single configured cluster. Backs the bulk_remove_taint builtin
// and is exported for the touchless kubernetes platform.
func (m *Module) BulkRemoveTaint(ctx workflow.Context, nodes []string, key string) (*BulkNodeMutationResult, error) {
	cluster, err := m.tenantClusterName(ctx)
	if err != nil {
		return nil, err
	}
	result, err := m.bulkRemoveTaintFn(ctx, bulkRemoveTaintArgs{
		ClusterName: cluster,
		Nodes:       nodes,
		Key:         key,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return &BulkNodeMutationResult{Failures: result.Failures}, nil
}

// BulkSetNodeLabels writes each entry's labels on each of its nodes. The batch is
// not atomic and can partially succeed: failures come back per node with no
// rollback, and a node already carrying the requested values is a success.
// The cluster is the tenant's single configured cluster. Backs the
// bulk_set_node_labels builtin and is exported for the touchless kubernetes
// platform.
func (m *Module) BulkSetNodeLabels(ctx workflow.Context, entries []BulkSetNodeLabelsEntry) (*BulkNodeMutationResult, error) {
	cluster, err := m.tenantClusterName(ctx)
	if err != nil {
		return nil, err
	}
	result, err := m.bulkSetNodeLabelsFn(ctx, bulkSetNodeLabelsArgs{
		ClusterName: cluster,
		Entries:     entries,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return &BulkNodeMutationResult{Failures: result.Failures}, nil
}

// GetActivities returns the module's Activities for use as a TopologyProvider.
func (m *Module) GetActivities() *Activities {
	return m.acts
}

// KubeConfigPath returns the path to the kubeconfig file configured for this module.
func (m *Module) KubeConfigPath() string {
	if m == nil || m.config == nil {
		return ""
	}
	return m.config.KubeConfigPath
}
