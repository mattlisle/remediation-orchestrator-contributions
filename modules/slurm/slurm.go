// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nodeprobe"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ratelimiter"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	topo "github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	slurmRateLimiterIdentifier              = "slurm"
	slurmRecordSeenFromSyncVersion          = "slurm_RecordSeenNodesFromSyncActivity"
	slurmCallbackCandidatePageSize          = 512
	slurmCallbackCandidatePaginationVersion = "slurm_callback_candidate_pagination"
	slurmCallbackActivityBatchingVersion    = "slurm_callback_activity_batching"
	slurmStaleAfterUpdateVersion            = "slurm_stale_after_update"

	reservationBatchNodeReadPageSize = 500

	// NodeReadPageSize is the page size bulk node reads paginate by
	NodeReadPageSize = 4096
)

var slurmReservationNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// waitForRateLimitPermission is used by the command executor for the Slurm module. Before
// running any command that executes a Slurm program, this function is called, which ensures
// that slurm commands are globally rate-limited.
func (sm *Module) waitForRateLimitPermission(ctx workflow.Context) {
	v := workflow.GetVersion(ctx, "slurm-disable-rate-limiter", workflow.DefaultVersion, 0)
	if v != workflow.DefaultVersion {
		var disableRateLimiter bool
		if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
			return sm.disableRateLimiter
		}).Get(&disableRateLimiter); err != nil {
			// just skip rate limiting if we can't read the module config for some reason
			return
		}
		if disableRateLimiter {
			return
		}
	}

	ratelimiter.WaitForPermission(ctx, ratelimiter.WaitForPermissionOptions{
		Identifier: slurmRateLimiterIdentifier,
		WorkflowID: ratelimiter.GetWorkflowName(slurmRateLimiterIdentifier),
	})
}

type reserveNodeCallbackSpecOpts struct {
	ReservationPattern string
	WorkflowIDFn       *starlark.Function
	ErrorHandlerFn     *starlark.Function
	ExcludeNodeFn      *starlark.Function
}

type drainNodeCallbackSpecOpts struct {
	DrainCooldownDuration time.Duration
	DryRun                bool
	// If provided, this function is called to check if a node should be excluded from the callback.
	// If it returns true, the callback is not triggered for the node.
	// The function is called with a dict of node information as argument.
	ExcludeNodeFn         *starlark.Function
	BreakfixExcludeNodeFn *starlark.Function
}

type Module struct {
	history           *history.Module
	metrics           *metrics.Module
	command           command.CommandExecutor
	noderegistry      noderegistry.NodeRegistry
	mu                sync.Mutex
	breakfixBatchSize int
	sa                *slurmActivities
	ssh               *ssh.Module // SSH module used by SLURM sync.
	clusterID         string
	syncEnabled       bool
	syncInterval      time.Duration
	useSudo           bool

	// Controls reservation filtering for GetAvailableNode.
	filterAvailableNodesByReservation    bool
	allowedReservationsForAvailableNodes []string
	breakfixPolicies                     BreakfixPoliciesConfig
	// ScontrolNodeTag specifies a node tag to filter for nodes that have scontrol available.
	// When set, GetScontrolNode will use nodes with this tag when looking for nodes capable
	// of executing slurm commands. If empty, no tag filtering is applied and any non-stale noderegistry node may be used.
	scontrolNodeTag string

	// excludeFromSyncNodeIDRegex specifies a regex to filter for nodeIDs that should be excluded when populating the slurm table.
	excludeFromSyncNodeIDRegex string

	// skipRealSync skips real SSH sync and operates purely off DB state.
	// For use in legacy integration tests only.
	skipRealSync bool

	disableRateLimiter    bool
	slurmUpdatesPerSecond float64

	// Activity functions
	syncClusterDirectFn    temporalutil.ExecuteActivityFunc[syncClusterDirectArgs, struct{}]
	readNodeStatesDirectFn temporalutil.ExecuteActivityFunc[readNodeStatesDirectArgs, readNodeStatesDirectResult]
	// resolveScontrolHostFn seams out ssh.ResolveHostAddress (feature flags + registry) so unit
	// tests can stub host resolution.
	resolveScontrolHostFn               func(ctx workflow.Context, node *noderegistry.DatacenterNode) (string, error)
	getNodeByKeyFn                      temporalutil.ExecuteActivityFunc[getNodeByKeyArgs, getNodeByKeyResult]
	getDrainedNodesFn                   temporalutil.ExecuteActivityFunc[getDrainedNodesArgs, getDrainedNodesResult]
	getActiveReservationsFn             temporalutil.ExecuteActivityFunc[getActiveReservationsArgs, getActiveReservationsResult]
	getNodesWithPaginationFn            temporalutil.ExecuteActivityFunc[getNodesWithPaginationArgs, getNodesWithPaginationResult]
	getNodeSummariesFn                  temporalutil.ExecuteActivityFunc[getNodesWithPaginationArgs, getNodeSummariesResult]
	recordSeenNodesFromSyncFn           temporalutil.ExecuteActivityFunc[recordSeenNodesFromSyncArgs, recordSeenNodesFromSyncResult]
	markNodeAsStaleFn                   temporalutil.ExecuteActivityFunc[markNodeAsStaleArgs, markNodeAsStaleResult]
	markNodesAsStaleFn                  temporalutil.ExecuteActivityFunc[markNodesAsStaleArgs, markNodesAsStaleResult]
	triggerOnDrainNodeCallbacksFn       temporalutil.ExecuteActivityFunc[triggerOnDrainNodeCallbacksArgs, triggerOnDrainNodeCallbacksResult]
	triggerOnDrainNodeCallbackBatchFn   temporalutil.ExecuteActivityFunc[triggerOnDrainNodeCallbackBatchArgs, triggerNodeCallbackBatchResult]
	getReservedNodesFn                  temporalutil.ExecuteActivityFunc[getReservedNodesArgs, getReservedNodesResult]
	triggerOnReserveNodeCallbacksFn     temporalutil.ExecuteActivityFunc[triggerOnReserveNodeCallbacksArgs, triggerOnReserveNodeCallbacksResult]
	triggerOnReserveNodeCallbackBatchFn temporalutil.ExecuteActivityFunc[triggerOnReserveNodeCallbackBatchArgs, triggerNodeCallbackBatchResult]
	checkNodeHasReachedStateFn          temporalutil.ExecuteActivityFunc[checkNodeHasReachedStateArgs, checkNodeHasReachedStateResult]
	checkNodeHasActiveReservationsFn    temporalutil.ExecuteActivityFunc[checkNodeHasActiveReservationsArgs, checkNodeHasActiveReservationsResult]
	getAllReservationsFn                temporalutil.ExecuteActivityFunc[getAllReservationsArgs, getAllReservationsResult]
	getNodeReservationConflictsFn       temporalutil.ExecuteActivityFunc[getNodeReservationConflictsArgs, getNodeReservationConflictsResult]
	getLastUpdateTimeFn                 temporalutil.ExecuteActivityFunc[getLastUpdateTimeArgs, getLastUpdateTimeResult]
	pollUntilLastUpdateAfterFn          temporalutil.ExecuteActivityFunc[checkIfLastUpdateAfterArgs, checkIfLastUpdateAfterResult]
	writeTopologyToDbFn                 temporalutil.ExecuteActivityFunc[Topology, struct{}]
	getTopologyFn                       temporalutil.ExecuteActivityFunc[getTopologyArgs, getTopologyResult]

	// Optional features
	topologyEnabled bool   // If true, the module will sync the slurm topology of the cluster.
	topologyName    string // A bare `scontrol show topology` prints nothing when the cluster defines several topologies.

	// rackNamingConfig is used by the monitor module for rack-level grouping when present.
	rackNamingConfig RackNamingConfig
	topologySource   string // "" means TopologySourceSlurm
	// rackNameRegex caches the compiled NodeIDPattern for GetDomainName, which
	// is called per hostname on hot paths; nil when rack naming is not
	// configured. The config is immutable after construction, so compiling
	// once is safe.
	rackNameOnce  sync.Once
	rackNameRegex *regexp.Regexp
}

type Node struct {
	ClusterID            string    `json:"cluster_id"`
	NodeID               string    `json:"node_id"`
	ScontrolState        []string  `json:"scontrol_state"`
	ActiveReservations   []string  `json:"active_reservations"`   // List of currently active reservation names
	InactiveReservations []string  `json:"inactive_reservations"` // List of inactive reservation names
	Partitions           []string  `json:"partitions"`            // List of partition names
	Stale                bool      `json:"stale"`
	Reason               string    `json:"reason"`
	ReasonSetByUser      string    `json:"reason_set_by_user"`
	ReasonChangedAt      time.Time `json:"reason_changed_at"`
	UpdatedAt            time.Time `json:"updated_at"`
	LastBusyAt           time.Time `json:"last_busy_at"`
}

// NodeSummary is the slice of a node row a population read needs, so a read
// of many nodes stays small in workflow history
type NodeSummary struct {
	NodeID               string   `json:"node_id"`
	ScontrolState        []string `json:"scontrol_state"`
	ActiveReservations   []string `json:"active_reservations"`
	InactiveReservations []string `json:"inactive_reservations"`
	Reason               string   `json:"reason"`
}

// AsNode widens the summary for callers written against Node; every field the
// summary does not carry stays zero
func (s *NodeSummary) AsNode() *Node {
	return &Node{
		NodeID:               s.NodeID,
		ScontrolState:        s.ScontrolState,
		ActiveReservations:   s.ActiveReservations,
		InactiveReservations: s.InactiveReservations,
		Reason:               s.Reason,
	}
}

type BulkSetSlurmStateSummary struct {
	Total     int `json:"total"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
}

func (s *BulkSetSlurmStateSummary) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"total":     scriptrt.MakeStarValue("Total nodes requested.", s.Total),
		"succeeded": scriptrt.MakeStarValue("Nodes that satisfy the requested state after readback.", s.Succeeded),
		"failed":    scriptrt.MakeStarValue("Nodes that do not satisfy the requested state after readback.", s.Failed),
	}
}

type BulkSetSlurmStateNodeResult struct {
	NodeID         string `json:"node_id"`
	RequestedState string `json:"requested_state"`
	PreviousState  string `json:"previous_state"`
	CurrentState   string `json:"current_state"`
	Success        bool   `json:"success"`
	Reason         string `json:"reason"`
}

func (r *BulkSetSlurmStateNodeResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"node_id":         scriptrt.MakeStarValue("Slurm node ID.", r.NodeID),
		"requested_state": scriptrt.MakeStarValue("Requested Slurm state.", r.RequestedState),
		"previous_state":  scriptrt.MakeStarValue("State before the bulk update.", r.PreviousState),
		"current_state":   scriptrt.MakeStarValue("State after the bulk update readback.", r.CurrentState),
		"success":         scriptrt.MakeStarValue("Whether this node satisfies the requested state after readback.", r.Success),
		"reason":          scriptrt.MakeStarValue("Current Slurm reason after readback.", r.Reason),
	}
}

// BulkSetSlurmStateResult carries no scontrol stderr: it is unattributable to a node, can be
// large, and the failure log line already records it next to the failed node list. Per-node
// rows carry before/after states, which are the caller-facing truth.
type BulkSetSlurmStateResult struct {
	Status        string                         `json:"status"`
	Summary       *BulkSetSlurmStateSummary      `json:"summary"`
	Results       []*BulkSetSlurmStateNodeResult `json:"results"`
	WorkflowRunID string                         `json:"workflow_run_id"`
	Timestamp     time.Time                      `json:"timestamp"`
}

func (r *BulkSetSlurmStateResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status":          scriptrt.MakeStarValue("Overall status: success, partial_success, or failed.", r.Status),
		"summary":         scriptrt.MakeStarValue("Summary counts.", r.Summary),
		"results":         scriptrt.MakeStarValue("Per-node update results.", r.Results),
		"workflow_run_id": scriptrt.MakeStarValue("Run ID of the workflow that issued this bulk state update; shared by every call in that run.", r.WorkflowRunID),
		"timestamp":       scriptrt.MakeStarValue("Workflow timestamp for this bulk state request.", r.Timestamp),
	}
}

func (n *Node) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"cluster_id":            scriptrt.MakeStarValue("The cluster ID of the node.", n.ClusterID),
		"node_id":               scriptrt.MakeStarValue("The node ID of the node.", n.NodeID),
		"scontrol_state":        scriptrt.MakeStarValue("The scontrol state of the node.", n.ScontrolState),
		"active_reservations":   scriptrt.MakeStarValue("The active reservations of the node.", n.ActiveReservations),
		"inactive_reservations": scriptrt.MakeStarValue("The inactive reservations of the node.", n.InactiveReservations),
		"partitions":            scriptrt.MakeStarValue("The partitions of the node.", n.Partitions),
		"stale":                 scriptrt.MakeStarValue("Whether the node is stale.", n.Stale),
		"reason":                scriptrt.MakeStarValue("The node drain reason.", n.Reason),
		"reason_set_by_user":    scriptrt.MakeStarValue("The username who set the node drain reason.", n.ReasonSetByUser),
		"reason_changed_at":     scriptrt.MakeStarValue("The last time the node drain reason was changed.", n.ReasonChangedAt),
		"updated_at":            scriptrt.MakeStarValue("The last time the node was updated.", n.UpdatedAt),
		"last_busy_at":          scriptrt.MakeStarValue("The last time the node was busy running a job.", n.LastBusyAt),
	}
}

func (n *Node) allReservations() []string {
	if len(n.InactiveReservations) == 0 {
		return n.ActiveReservations
	}
	reservations := append([]string{}, n.ActiveReservations...)
	for _, reservation := range n.InactiveReservations {
		if slices.Contains(reservations, reservation) {
			continue
		}
		reservations = append(reservations, reservation)
	}
	return reservations
}

const (
	// Temporal Schedules
	SyncSlurmDBScheduleID   = "schedule_sync_nodes_table_from_slurm"
	SyncSlurmDBWorkflowName = "sync_nodes_table_from_slurm"
)

const (
	MetricSlurmStarlarkFunctionCallsTotal  = "slurm_starlark_function_calls_total"
	MetricSlurmStarlarkFunctionCallsFailed = "slurm_starlark_function_calls_failed"
	MetricSlurmScontrolRetriesTotal        = "slurm_scontrol_retries_total"
)

func meterFunctionResult(ctx workflow.Context, functionName string, err error) error {
	fnMetrics := workflow.GetMetricsHandler(ctx).WithTags(map[string]string{"function": functionName})
	fnMetrics.Counter(MetricSlurmStarlarkFunctionCallsTotal).Inc(1)
	if err != nil {
		workflow.GetLogger(ctx).Error("slurm starlark function call failed", "function", functionName, "err", err)
		fnMetrics.Counter(MetricSlurmStarlarkFunctionCallsFailed).Inc(1)
	}
	return err
}

func meterScontrolRetry(ctx workflow.Context, errorClass string) {
	// Track how often we hit in-workflow retry/backoff for transient scontrol failures.
	workflow.GetMetricsHandler(ctx).
		WithTags(map[string]string{
			"errorClass": errorClass,
		}).
		Counter(MetricSlurmScontrolRetriesTotal).
		Inc(1)
}

func NewModule(slurmCfg *ModuleConfig, w worker.Worker, s store.Store,
	executeWorkflow func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error),
	executeFn func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error),
	p *pgxpool.Pool,
	history *history.Module,
	metrics *metrics.Module, command *command.Module, noderegistry *noderegistry.Module,
	knowledgeGraph knowledge.Graph,
	sshMod *ssh.Module,
) (*Module, error) {
	// Check for required modules
	var missingModules []string
	if history == nil {
		missingModules = append(missingModules, "history")
	}
	if metrics == nil {
		missingModules = append(missingModules, "metrics")
	}
	if command == nil {
		missingModules = append(missingModules, "command")
	}
	if noderegistry == nil {
		missingModules = append(missingModules, "noderegistry")
	}
	if sshMod == nil {
		missingModules = append(missingModules, "ssh")
	}
	if len(missingModules) > 0 {
		return nil, fmt.Errorf("required modules cannot be nil: %s", strings.Join(missingModules, ", "))
	}

	// error is already handled in ModuleConfig.Validate()
	syncInterval, _ := time.ParseDuration(slurmCfg.SyncInterval)

	sa := &slurmActivities{
		store:            s,
		executeWorkflow:  executeWorkflow,
		executeFn:        executeFn,
		pool:             p,
		metrics:          metrics,
		breakfixPolicies: slurmCfg.BreakfixPolicies,
	}
	syncWriter := &slurmSyncWriter{
		pool:                            p,
		metrics:                         metrics,
		kg:                              knowledgeGraph,
		multipleReservationMetricConfig: slurmCfg.MultipleReservationMetric,
	}
	sm := &Module{
		history:                              history,
		metrics:                              metrics,
		command:                              command,
		noderegistry:                         noderegistry,
		ssh:                                  sshMod,
		breakfixBatchSize:                    slurmCfg.BreakfixBatchSize,
		sa:                                   sa,
		clusterID:                            slurmCfg.ResolveClusterID(),
		syncEnabled:                          slurmCfg.SyncEnabled,
		syncInterval:                         syncInterval,
		useSudo:                              slurmCfg.UseSudoEnabled(),
		disableRateLimiter:                   slurmCfg.DisableRateLimiter,
		filterAvailableNodesByReservation:    slurmCfg.FilterAvailableNodesByReservation,
		allowedReservationsForAvailableNodes: slurmCfg.AllowedReservationsForAvailableNodes,
		breakfixPolicies:                     slurmCfg.BreakfixPolicies,
		scontrolNodeTag:                      slurmCfg.ScontrolNodeTag,
		topologyEnabled:                      slurmCfg.TopologyEnabled,
		topologyName:                         slurmCfg.TopologyName,
		excludeFromSyncNodeIDRegex:           slurmCfg.ExcludeFromSyncNodeIDRegex,
		skipRealSync:                         slurmCfg.SkipRealSync,
		rackNamingConfig:                     slurmCfg.RackNamingPattern,
		topologySource:                       slurmCfg.TopologySource,
		slurmUpdatesPerSecond:                slurmCfg.SlurmUpdatesPerSecond,
	}

	defineMetrics(metrics)

	ssa := &slurmSyncActivities{
		sshMod: sshMod,
		writer: syncWriter,
	}
	sm.syncClusterDirectFn = temporalutil.RegisterActivity(w, "slurm", "sync_cluster_direct", ssa.syncClusterDirectActivity, temporalutil.Timeout{
		StartToClose:    5 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})
	sm.readNodeStatesDirectFn = temporalutil.RegisterActivity(w, "slurm", "read_node_states_direct", ssa.readNodeStatesDirectActivity, temporalutil.Timeout{
		StartToClose:    2 * time.Minute,
		ScheduleToClose: 10 * time.Minute,
	})
	sm.resolveScontrolHostFn = sm.resolveScontrolHost

	sm.getNodeByKeyFn = temporalutil.RegisterActivity(w, "slurm", "get_node_by_key", sa.getNodeByKey, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.getDrainedNodesFn = temporalutil.RegisterActivity(w, "slurm", "get_drained_nodes", sa.getDrainedNodes, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.getActiveReservationsFn = temporalutil.RegisterActivity(w, "slurm", "get_active_reservations", sa.getActiveReservations, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.getNodesWithPaginationFn = temporalutil.RegisterActivity(w, "slurm", "get_nodes_with_pagination", sa.getNodesWithPagination, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.getNodeSummariesFn = temporalutil.RegisterActivity(w, "slurm", "get_node_summaries_with_pagination", sa.getNodeSummariesWithPagination, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.recordSeenNodesFromSyncFn = temporalutil.RegisterActivity(w, "slurm", "record_seen_nodes_from_sync", sm.recordSeenNodesFromSync, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.markNodeAsStaleFn = temporalutil.RegisterActivity(w, "slurm", "mark_node_as_stale", sa.markNodeAsStale, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.markNodesAsStaleFn = temporalutil.RegisterActivity(w, "slurm", "mark_nodes_as_stale", sa.markNodesAsStale, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.triggerOnDrainNodeCallbacksFn = temporalutil.RegisterActivity(w, "slurm", "trigger_on_drain_node_callbacks", sa.triggerOnDrainNodeCallbacks, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 30 * time.Minute,
	})
	sm.triggerOnDrainNodeCallbackBatchFn = temporalutil.RegisterActivity(w, "slurm", "trigger_on_drain_node_callback_batch", sa.triggerOnDrainNodeCallbackBatch, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 30 * time.Minute,
	})
	sm.getReservedNodesFn = temporalutil.RegisterActivity(w, "slurm", "get_reserved_nodes", sa.getReservedNodes, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 15 * time.Minute,
	})
	sm.triggerOnReserveNodeCallbacksFn = temporalutil.RegisterActivity(w, "slurm", "trigger_on_reserve_node_callbacks", sa.triggerOnReserveNodeCallbacks, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 30 * time.Minute,
	})
	sm.triggerOnReserveNodeCallbackBatchFn = temporalutil.RegisterActivity(w, "slurm", "trigger_on_reserve_node_callback_batch", sa.triggerOnReserveNodeCallbackBatch, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 30 * time.Minute,
	})
	sm.getAllReservationsFn = temporalutil.RegisterActivity(w, "slurm", "get_all_reservations", sa.getAllReservations, temporalutil.DefaultFastTimeout)
	sm.getNodeReservationConflictsFn = temporalutil.RegisterActivity(w, "slurm", "get_node_reservation_conflicts", sa.getNodeReservationConflicts, temporalutil.DefaultFastTimeout)

	// ScheduleToCloseTimeout is set to 30 days for checkNodeHasReachedStateFn because it may take a while for a node to reach a desired state, especially when it involves human intervention.
	sm.checkNodeHasReachedStateFn = temporalutil.RegisterActivity(w, "slurm", "check_node_has_reached_state", sa.checkNodeHasReachedState, temporalutil.Timeout{
		StartToClose:    5 * time.Minute,
		ScheduleToClose: 30 * 24 * time.Hour,
	}, pollingRetryPolicy(slurmCfg.PollingIntervalOverride))
	// ScheduleToCloseTimeout is set to 30 days for checkNodeHasActiveReservationsFn because it may take a while for a node to reach a desired state, especially when it involves human intervention.
	sm.checkNodeHasActiveReservationsFn = temporalutil.RegisterActivity(w, "slurm", "check_node_has_active_reservations", sa.checkNodeHasActiveReservations, temporalutil.Timeout{
		StartToClose:    5 * time.Minute,
		ScheduleToClose: 30 * 24 * time.Hour,
	}, pollingRetryPolicy(slurmCfg.PollingIntervalOverride))

	sm.getLastUpdateTimeFn = temporalutil.RegisterActivity(w, "slurm", "get_last_update_time", sa.getLastUpdateTime, temporalutil.DefaultFastTimeout)

	// ScheduleToCloseTimeout is set to 30 days for pollUntilLastUpdateAfterFn because it could take a while for the slurm db to update if there is an operational incident keeping it from doing so.
	sm.pollUntilLastUpdateAfterFn = temporalutil.RegisterActivity(w, "slurm", "poll_until_last_update_after", sa.checkIfLastUpdateAfter, temporalutil.Timeout{
		StartToClose:    5 * time.Minute,
		ScheduleToClose: 30 * 24 * time.Hour,
	}, pollingRetryPolicy(slurmCfg.PollingIntervalOverride))

	sm.writeTopologyToDbFn = temporalutil.RegisterActivity(w, "slurm", "write_topology_to_db", sm.writeTopologyToDB, temporalutil.DefaultFastTimeout)
	sm.getTopologyFn = temporalutil.RegisterActivity(w, "slurm", "get_topology", sm.getTopology, temporalutil.DefaultFastTimeout)

	w.RegisterWorkflow(SyncSlurmDBWorkflowName, sm.syncNodesTableFromSlurm)

	return sm, nil
}

// pollingRetryPolicy returns the retry policy of the activities that poll
// until Slurm reaches a state. An override replaces the quick polling backoff
// with a fixed interval.
func pollingRetryPolicy(pollingIntervalOverride string) temporalutil.ActivityOption {
	if pollingIntervalOverride == "" {
		return temporalutil.WithQuickPollingRetryPolicy()
	}
	// error is already handled in ModuleConfig.Validate()
	interval, _ := time.ParseDuration(pollingIntervalOverride)
	return temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		InitialInterval:    interval,
		BackoffCoefficient: 1,
		MaximumInterval:    interval,
	})
}

func (sm *Module) PersistentWorkflowSpecs() []temporalutil.PersistentWorkflowSpec {
	if sm.disableRateLimiter {
		return nil
	}
	return []temporalutil.PersistentWorkflowSpec{
		ratelimiter.PersistentWorkflowSpec(slurmRateLimiterIdentifier, sm.slurmUpdatesPerSecond),
	}
}

func (sm *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	newSlurmEndpoints(sm.sa, sm.history).registerAuthorizedRoutes(mux)
	newSlurmUI(sm.sa).registerAuthorizedRoutes(mux)
}

func (sm *Module) TopologyEnabled() bool {
	if sm == nil {
		return false
	}
	return sm.topologyEnabled
}

// GetClusterID returns the singular cluster ID configured for the module.
// (In config validation, we now ensure there is only one clusterID allowed)
func (sm *Module) GetClusterID() string {
	if sm == nil {
		return ""
	}
	return sm.clusterID
}

func (sm *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	if !sm.syncEnabled {
		return nil
	}
	return []client.ScheduleOptions{{
		ID: SyncSlurmDBScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: sm.syncInterval}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:       SyncSlurmDBScheduleID,
			Workflow: SyncSlurmDBWorkflowName,
			RetryPolicy: &temporal.RetryPolicy{
				MaximumAttempts:    3,
				InitialInterval:    5 * time.Second,
				BackoffCoefficient: 2,
			},
			TaskQueue: taskQueue,
		},
	}}
}

func (sm *Module) Doc() string {
	return "This module provides functionality for interacting with slurm."
}

// RegisterUI implements the tenant.UIRegistrar interface.
func (sm *Module) RegisterUI() *tenant.ModuleUI {
	return &tenant.ModuleUI{
		ModuleName: "slurm",
		NavItems: []tenant.NavItem{
			{ID: "slurm", Label: "Slurm", Icon: "server", Order: 40, Children: []tenant.NavItem{
				{ID: "slurm-nodes", Label: "Nodes", Path: "/slurm/nodes", Order: 10},
				{ID: "slurm-racks", Label: "Racks", Path: "/slurm/racks", Order: 20},
			}},
		},
		NavFilter: func(tenantCtx *tenant.TenantContext, items []tenant.NavItem) []tenant.NavItem {
			if tenantCtx.SlurmRacksConfigured {
				return items
			}
			for i := range items {
				items[i].Children = slices.DeleteFunc(items[i].Children, func(n tenant.NavItem) bool {
					return n.ID == "slurm-racks"
				})
			}
			return items
		},
	}
}

// GetSyncInterval returns the configured SLURM sync interval
func (sm *Module) GetSyncInterval() time.Duration {
	return sm.syncInterval
}

// GetRackNamingConfig returns the rack naming pattern used for /slurm/racks and by other modules for rack-level grouping when configured.
// Validate() is false when rack naming is not configured.
func (sm *Module) GetRackNamingConfig() RackNamingConfig {
	return sm.rackNamingConfig
}

var errRackNamingPatternNoMatch = errors.New("rack naming pattern does not match hostname")

func (sm *Module) getTopologyName(hostname, name string, matchGroup int) (string, error) {
	// Validate compiles the pattern, so an invalid pattern reports as
	// not-configured here, exactly as it did when this ran per call.
	sm.rackNameOnce.Do(func() {
		if sm.rackNamingConfig.Validate() {
			sm.rackNameRegex = regexp.MustCompile(sm.rackNamingConfig.NodeIDPattern)
		}
	})
	if sm.rackNameRegex == nil {
		return "", fmt.Errorf("%w; set [modules.slurm.rack_naming_pattern] in config", topo.ErrRackNamingNotConfigured)
	}

	matches := sm.rackNameRegex.FindStringSubmatch(hostname)
	if matches == nil {
		return "", fmt.Errorf("%w %q: pattern %q", errRackNamingPatternNoMatch, hostname, sm.rackNamingConfig.NodeIDPattern)
	}

	if matchGroup >= len(matches) {
		return "", fmt.Errorf("%s name match group %d out of range (pattern produced %d groups)", name, matchGroup, len(matches)-1)
	}

	return matches[matchGroup], nil
}

// GetRackName extracts the rack from a hostname via the configured rack naming pattern.
func (sm *Module) GetRackName(hostname string) (string, error) {
	return sm.getTopologyName(hostname, "rack", sm.rackNamingConfig.RackNameMatchGroup)
}

// MatchesRackNaming reports whether hostname is covered by the configured
// rack naming pattern, and whether any pattern is configured at all —
// callers deciding membership need the two facts, not an error to dissect
func (sm *Module) MatchesRackNaming(hostname string) (matches bool, configured bool) {
	sm.rackNameOnce.Do(func() {
		if sm.rackNamingConfig.Validate() {
			sm.rackNameRegex = regexp.MustCompile(sm.rackNamingConfig.NodeIDPattern)
		}
	})
	if sm.rackNameRegex == nil {
		return false, false
	}
	return sm.rackNameRegex.MatchString(hostname), true
}

// getDomainForHostname extracts the domain from a hostname via the configured rack
// naming pattern. Flat topology configurations omit DomainNameMatchGroup and
// continue to use the rack name as the domain name.
func (sm *Module) getDomainForHostname(hostname string) (string, error) {
	matchGroup := sm.rackNamingConfig.DomainNameMatchGroup
	if matchGroup == 0 {
		matchGroup = sm.rackNamingConfig.RackNameMatchGroup
	}
	name, err := sm.getTopologyName(hostname, "domain", matchGroup)
	if errors.Is(err, errRackNamingPatternNoMatch) {
		// The shared sentinel is attached here, not in getTopologyName, so
		// rack-name lookups do not inherit the domain-miss contract.
		return "", fmt.Errorf("%w: %w", topo.ErrNoDomainForHostname, err)
	}
	return name, err
}

// GetDomainName satisfies screentest.TopologyProvider. The context is unused
// and must stay unused: touchless calls this from workflow code, so any I/O
// here would be non-deterministic.
func (sm *Module) GetDomainName(_ context.Context, hostname string) (string, error) {
	return sm.getDomainForHostname(hostname)
}

func (sm *Module) getTopologyNodeLocation(hostname string) (topo.NodeLocation, error) {
	domainName, err := sm.getDomainForHostname(hostname)
	if err != nil {
		return topo.NodeLocation{}, err
	}
	rackName, err := sm.GetRackName(hostname)
	if err != nil {
		return topo.NodeLocation{}, err
	}
	return topo.NodeLocation{
		NodeName:   hostname,
		DomainName: domainName,
		RackName:   rackName,
	}, nil
}

// GetLastUpdateTime returns the most recent update timestamp from the slurm_nodes table
func (sm *Module) GetLastUpdateTime(ctx context.Context) (time.Time, error) {
	result, err := sm.sa.getLastUpdateTime(ctx, getLastUpdateTimeArgs{})
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to get last update time: %w", err)
	}
	return result.LastUpdateTime, nil
}

func (sm *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A slurm node object.", &Node{}),
		scriptrt.MakeStarType("Summary counts for a bulk Slurm state update.", &BulkSetSlurmStateSummary{}),
		scriptrt.MakeStarType("Per-node result for a bulk Slurm state update.", &BulkSetSlurmStateNodeResult{}),
		scriptrt.MakeStarType("Bulk Slurm state update result.", &BulkSetSlurmStateResult{}),
		scriptrt.MakeStarType("A parsed drain reason object containing tags and cleaned reason.", &ParsedDrainReason{}),
		scriptrt.MakeStarType("Breakfix policy snapshot.", &BreakfixPoliciesConfig{}),
	}
}

func (sm *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"get_cluster_id": scriptrt.MakeStarFn(
			"Get the cluster ID from the Slurm module configuration",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "cluster_id", Doc: "The configured cluster ID."},
			},
			func(ctx workflow.Context) (string, error) {
				return sm.GetClusterID(), nil
			},
		),
		"get_domain_name": scriptrt.MakeStarFn(
			"Get the domain name for a given hostname using the configured rack naming pattern.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "The hostname to extract the domain name from."},
			},
			[]scriptrt.Return{
				{Name: "name", Doc: "The domain name (e.g., 'nvl72D008')."},
			},
			func(t *starlark.Thread, hostname string) (string, error) {
				return sm.getDomainForHostname(hostname)
			},
		),
		"get_rack_name": scriptrt.MakeStarFn(
			"Get the rack name for a given hostname using the configured rack naming pattern.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "The hostname to extract the rack name from."},
			},
			[]scriptrt.Return{
				{Name: "name", Doc: "The rack name."},
			},
			func(ctx workflow.Context, hostname string) (string, error) {
				return sm.GetRackName(hostname)
			},
		),
		"get_node_by_key": scriptrt.MakeStarFn(
			"Get a node by its node ID.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the node.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "The node object."},
			},
			func(ctx workflow.Context, nodeID string, waitForSync bool) (*Node, error) {
				node, err := sm.GetNodeByKey(ctx, nodeID, waitForSync)
				return node, meterFunctionResult(ctx, "get_node_by_key", err)
			},
		),
		"get_nodes": scriptrt.MakeStarFn(
			"Get an iterator over node objects.",
			[]scriptrt.Param{
				{Name: "node_id_filter", Doc: "Filter by node ID. Supports SLURM node list syntax.", Optional: true, Default: ""},
				{Name: "state_filter", Doc: "Filter by node state.", Optional: true, Default: ""},
				{Name: "reason_filter", Doc: "Filter by node reason.", Optional: true, Default: ""},
				{Name: "partition_filter", Doc: "Filter by partition.", Optional: true, Default: ""},
				{Name: "reservation_filter", Doc: "Filter by reservation.", Optional: true, Default: ""},
				{Name: "exact_node_ids_filter", Doc: "Filter by exact list of node IDs.", Optional: true, Default: []string{}},
				{Name: "exact_states_filter", Doc: "Filter by exact list of node states.", Optional: true, Default: []string{}},
				{Name: "exact_reasons_filter", Doc: "Filter by exact list of node reasons.", Optional: true, Default: []string{}},
				{Name: "exact_partitions_filter", Doc: "Filter by exact list of partitions.", Optional: true, Default: []string{}},
				{Name: "exact_reservations_filter", Doc: "Filter by exact list of reservations.", Optional: true, Default: []string{}},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting nodes.", Optional: true, Default: true},
				{Name: "updated_after_filter", Doc: "Only return nodes updated at or after this time.", Optional: true, Default: time.Time{}},
				{Name: "updated_before_filter", Doc: "Only return nodes updated before this time.", Optional: true, Default: time.Time{}},
				{Name: "last_busy_after_filter", Doc: "Only return nodes last busy at or after this time.", Optional: true, Default: time.Time{}},
				{Name: "last_busy_before_filter", Doc: "Only return nodes last busy before this time.", Optional: true, Default: time.Time{}},
				{Name: "reason_changed_after_filter", Doc: "Only return nodes whose reason changed at or after this time.", Optional: true, Default: time.Time{}},
				{Name: "reason_changed_before_filter", Doc: "Only return nodes whose reason changed before this time.", Optional: true, Default: time.Time{}},
			},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "Iterator over node objects."},
			},
			func(ctx workflow.Context, t *starlark.Thread, nodeIDFilter, stateFilter, reasonFilter, partitionFilter, reservationFilter string, exactNodeIDsFilter, exactStatesFilter, exactReasonsFilter, exactPartitionsFilter, exactReservationsFilter []string, waitForSync bool, updatedAfterFilter, updatedBeforeFilter, lastBusyAfterFilter, lastBusyBeforeFilter, reasonChangedAfterFilter, reasonChangedBeforeFilter time.Time) (*scriptrt.ListIterator[*Node], error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				if waitForSync && workflow.GetVersion(ctx, "slurm_ForceSyncBeforeGettingNodes", workflow.DefaultVersion, 2) == 2 {
					err = sm.WaitForSlurmUpdates(ctx, 1)
					if err != nil {
						return nil, meterFunctionResult(ctx, "get_nodes", fmt.Errorf("failed to wait for slurm updates: %w", err))
					}
				}

				nodeListFilter, err := slurmutil.NewNodeListFilter(nodeIDFilter)
				if err != nil {
					return nil, fmt.Errorf("invalid node ID filter: %w", err)
				}

				var seq iter.Seq[*Node] = func(yield func(*Node) bool) {
					const pageSize = NodeReadPageSize
					var fetched int // Track total yielded since we don't accumulate in a slice

					for page := 1; ; page++ {
						res, err := sm.getNodesWithPaginationFn(ctx, getNodesWithPaginationArgs{
							PaginationArgs: PaginationArgs{
								Page:     page,
								PageSize: pageSize,
							},
							NodeFilters: NodeFilters{
								NodeIDFilter:              nodeListFilter,
								PartialStateFilter:        stateFilter,
								PartialReasonFilter:       reasonFilter,
								PartialPartitionFilter:    partitionFilter,
								PartialReservationFilter:  reservationFilter,
								ExactNodeIDsFilter:        exactNodeIDsFilter,
								ExactStatesFilter:         exactStatesFilter,
								ExactReasonsFilter:        exactReasonsFilter,
								ExactPartitionsFilter:     exactPartitionsFilter,
								ExactReservationsFilter:   exactReservationsFilter,
								UpdatedAfterFilter:        updatedAfterFilter,
								UpdatedBeforeFilter:       updatedBeforeFilter,
								LastBusyAfterFilter:       lastBusyAfterFilter,
								LastBusyBeforeFilter:      lastBusyBeforeFilter,
								ReasonChangedAfterFilter:  reasonChangedAfterFilter,
								ReasonChangedBeforeFilter: reasonChangedBeforeFilter,
							},
						}).Get(ctx)
						if err != nil {
							l.Error("failed to get paginated nodes", "page", page, "page_size", pageSize, "error", err)
							panic(fmt.Errorf("failed to get paginated nodes for page %d with page size %d: %w", page, pageSize, err))
						}
						for _, node := range res.Nodes.Nodes {
							if !yield(node) {
								return
							}
						}
						fetched += len(res.Nodes.Nodes)
						// Break if we've fetched all nodes, or if no more results are returned
						if fetched >= res.Nodes.Total || len(res.Nodes.Nodes) == 0 {
							break
						}
					}
				}

				return scriptrt.NewListIterator(seq), meterFunctionResult(ctx, "get_nodes", nil)
			},
		),
		"get_drained_nodes": scriptrt.MakeStarFn(
			"Get drained node objects.",
			[]scriptrt.Param{
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting drained nodes.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "List of drained node objects."},
			},
			func(ctx workflow.Context, waitForSync bool) ([]*Node, error) {
				nodes, err := sm.GetDrainedNodes(ctx, waitForSync)
				if err != nil {
					return nil, meterFunctionResult(ctx, "get_drained_nodes", err)
				}

				return nodes, meterFunctionResult(ctx, "get_drained_nodes", nil)
			},
		),
		"add_node_to_reservation": scriptrt.MakeStarFn(
			"Add a node to a reservation.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "reservation_name", Doc: "The name of the reservation to move the node to."},
				{Name: "v2", Doc: "Whether to use the new v2 reservation change method.", Optional: true, Default: false},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID, reservationName string, v2 bool, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "add_node_to_reservation", sm.AddNodeToReservation(ctx, nodeID, reservationName, waitForSync))
			},
		),
		"remove_all_and_add_new_reservation": scriptrt.MakeStarFn(
			"Remove a node from all current reservations, and add it to the specified reservation.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "reservation_name", Doc: "The name of the reservation to move the node to."},
				{Name: "v2", Doc: "Whether to use the new v2 reservation change method.", Optional: true, Default: false},
				{
					Name: "safe_reservations_to_remove",
					Doc: "Optional list of reservations that are safe to remove the node from. " +
						"If empty, all reservations, that the node is attached to, are considered safe.",
					Optional: true, Default: []string{},
				},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: true},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID, reservationName string, v2 bool, safeReservationsToRemove []string, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "remove_all_and_add_new_reservation", sm.RemoveAllAndAddNewReservation(ctx, nodeID, reservationName, safeReservationsToRemove, waitForSync))
			},
		),
		"remove_all_and_add_new_reservation_batch": scriptrt.MakeStarFn(
			"Remove current reservations from multiple nodes and add them to a reservation in batched Slurm updates.",
			[]scriptrt.Param{
				{Name: "node_ids", Doc: "List of node IDs to move. Empty list is a no-op."},
				{Name: "reservation_name", Doc: "The name of the reservation to move the nodes to."},
				{
					Name: "safe_reservations_to_remove",
					Doc: "Optional list of reservations that are safe to remove from the nodes. " +
						"If empty, all reservations attached to the nodes are considered safe.",
					Optional: true, Default: []string{},
				},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before reading current node reservations.", Optional: true, Default: true},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeIDs []string, reservationName string, safeReservationsToRemove []string, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "remove_all_and_add_new_reservation_batch", sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs, reservationName, safeReservationsToRemove, waitForSync))
			},
		),
		"remove_all_reservations": scriptrt.MakeStarFn(
			"Remove all reservations from a node.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "v2", Doc: "Whether to use the new v2 reservation change method.", Optional: true, Default: false},
				{
					Name: "safe_reservations_to_remove",
					Doc: "Optional list of reservations that are safe to remove the node from. " +
						"If empty, all reservations, that the node is attached to, are considered safe.",
					Optional: true, Default: []string{},
				},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: true},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID string, v2 bool, safeReservationsToRemove []string, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "remove_all_reservations", sm.RemoveNodeFromAllReservations(ctx, nodeID, safeReservationsToRemove, waitForSync))
			},
		),
		"on_drain_node": scriptrt.MakeStarFn(
			"Register a callback workflow to be launched when a node is drained.",
			[]scriptrt.Param{
				{Name: "callback_name", Doc: "The name of the callback to register."},
				{Name: "workflow", Doc: "The workflow to launch when a node is drained."},
				{Name: "drain_cooldown_duration", Doc: "The duration to wait before draining the node."},
				{Name: "dry_run", Doc: "Whether to run the workflow in dry-run mode.", Optional: true, Default: true},
				{Name: "exclude_node_fn", Doc: "A function to exclude a node from the callback.", Optional: true, Default: nil},
				{Name: "breakfix_exclude_node_fn", Doc: "A function that receives the node and configured breakfix policies and returns whether to exclude the node.", Optional: true, Default: nil},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, drainCooldownDurationStr string, dryRun bool, excludeNodeFn *starlark.Function, breakfixExcludeNodeFn *starlark.Function) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_drain_node from a temporal workflow")
				}
				if excludeNodeFn != nil && breakfixExcludeNodeFn != nil {
					return fmt.Errorf("exclude_node_fn and breakfix_exclude_node_fn cannot both be provided")
				}

				drainCooldownDuration, err := time.ParseDuration(drainCooldownDurationStr)
				if err != nil {
					return fmt.Errorf("failed to parse drain cooldown duration: %w", err)
				}

				opts := map[string]any{
					"opts": drainNodeCallbackSpecOpts{
						DrainCooldownDuration: drainCooldownDuration,
						DryRun:                dryRun,
						ExcludeNodeFn:         excludeNodeFn,
						BreakfixExcludeNodeFn: breakfixExcludeNodeFn,
					},
				}
				return core.RegisterEntrypoint(s, wf.Spec, callbackName, scriptrt.EntrypointTypeOnDrainNode, nil, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"on_reserve_node": scriptrt.MakeStarFn(
			"Register a callback workflow to be launched when a node enters a named reservation.",
			[]scriptrt.Param{
				{Name: "callback_name", Doc: "The name of the callback to register."},
				{Name: "workflow", Doc: "The workflow to launch when a node enters the reservation."},
				{Name: "reservation_pattern", Doc: "A regex pattern (or exact name) to match reservation names that trigger the callback."},
				{Name: "workflow_id_fn", Doc: "Optional function to compute the workflow ID. Called with (node, reservation_name) and must return a string.", Optional: true, Default: nil},
				{Name: "error_handler_fn", Doc: "Optional function called with the error string when a workflow execution fails.", Optional: true, Default: nil},
				{Name: "exclude_node_fn", Doc: "A function to exclude a node from the callback.", Optional: true, Default: nil},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, reservationPattern string, workflowIDFn *starlark.Function, errorHandlerFn *starlark.Function, excludeNodeFn *starlark.Function) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_reserve_node from a temporal workflow")
				}
				if _, err := regexp.Compile(reservationPattern); err != nil {
					return fmt.Errorf("invalid reservation_pattern: %w", err)
				}
				opts := map[string]any{
					"opts": reserveNodeCallbackSpecOpts{
						ReservationPattern: reservationPattern,
						WorkflowIDFn:       workflowIDFn,
						ErrorHandlerFn:     errorHandlerFn,
						ExcludeNodeFn:      excludeNodeFn,
					},
				}
				return core.RegisterEntrypoint(s, wf.Spec, callbackName, scriptrt.EntrypointTypeOnReserveNode, nil, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"set_slurm_state": scriptrt.MakeStarFn(
			"Set the state of a node.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "state", Doc: "The state to set the node to."},
				{Name: "v2", Doc: "Whether to use the new v2 reservation change method.", Optional: true, Default: false},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID, state string, v2 bool, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "set_slurm_state", sm.SetSlurmState(ctx, nodeID, state, waitForSync))
			},
		),
		"drain_node": scriptrt.MakeStarFn(
			"Drain a node.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "reason", Doc: "The reason to drain the node."},
				{Name: "v2", Doc: "Whether to use the new v2 reservation change method.", Optional: true, Default: false},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID, reason string, v2 bool, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "drain_node", sm.DrainNode(ctx, nodeID, reason, waitForSync))
			},
		),
		"bulk_drain": scriptrt.MakeStarFn(
			"Drain a batch of nodes in a single scontrol call. The node list is compressed to Slurm's hostlist range syntax before being passed to scontrol "+
				"(e.g. ['nvl72D001-T01', ..., 'nvl72D001-T72'] becomes 'nvl72D001-T[01-72]'). "+
				"Atomic at the slurmctld layer. "+
				"When wait_for_sync is true, the call blocks until every node has reached the DRAIN or DOWN state. "+
				"Example: slurm.bulk_drain(domains.get_nodes(hostname), reason).",
			[]scriptrt.Param{
				{Name: "node_ids", Doc: "List of node IDs to drain. Empty list is a no-op."},
				{Name: "reason", Doc: "The reason to drain the nodes."},
				{Name: "wait_for_sync", Doc: "If true, block until every node has reached the DRAIN or DOWN state.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeIDs []string, reason string, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "bulk_drain", sm.BulkDrain(ctx, nodeIDs, reason, waitForSync))
			},
		),
		"bulk_set_slurm_state": scriptrt.MakeStarFn(
			"Set the same Slurm state on a batch of nodes in a single scontrol call. The node list is compressed to Slurm's hostlist range syntax before being passed to scontrol "+
				"(e.g. ['nvl72D001-T01', ..., 'nvl72D001-T72'] becomes 'nvl72D001-T[01-72]'). "+
				"scontrol applies the list element by element, so a rejected node does not stop the others and nothing is rolled back; "+
				"a failure means one or more nodes were rejected, not that the whole cohort was left unchanged. "+
				"Example: slurm.bulk_set_slurm_state(node_ids, \"RESUME\").",
			[]scriptrt.Param{
				{Name: "node_ids", Doc: "List of node IDs to update. Empty list is a no-op."},
				{Name: "state", Doc: "The state to set the nodes to."},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: false},
			},
			[]scriptrt.Return{{Name: "result", Doc: "Bulk state update result with .status, .summary, .results, .workflow_run_id, and .timestamp."}},
			func(ctx workflow.Context, nodeIDs []string, state string, waitForSync bool) (*BulkSetSlurmStateResult, error) {
				sm.waitForRateLimitPermission(ctx)
				result, err := sm.BulkSetSlurmState(ctx, nodeIDs, state, waitForSync)
				return result, meterFunctionResult(ctx, "bulk_set_slurm_state", err)
			},
		),
		"wait_for_node_state": scriptrt.MakeStarFn(
			"Wait for a node to reach a desired state.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "desired_states", Doc: "List of desired states of the node."},
				{Name: "undesired_states", Doc: "List of undesired states of the node."},
				{Name: "timeout", Doc: "Optional Go duration string (e.g., '30s', '1m', '1h').", Optional: true, Default: ""},
				{Name: "retry_timeout_fn", Doc: "Optional function to call on timeout. It may accept the node ID and must return bool.", Optional: true, Default: nil},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, nodeID string, desiredStates []string, undesiredStates []string, timeout string, retryTimeoutFn *starlark.Function) error {
				return meterFunctionResult(ctx, "wait_for_node_state", sm.waitForNodeState(ctx, nodeID, desiredStates, undesiredStates, timeout, retryTimeoutFn, t))
			},
		),
		"wait_for_node_has_active_reservations": scriptrt.MakeStarFn(
			"Wait for a node to have at least one of the desired reservations and none of the undesired reservations.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "desired_reservations", Doc: "List of desired reservations of the node."},
				{Name: "undesired_reservations", Doc: "List of undesired reservations of the node."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID string, desiredReservations []string, undesiredReservations []string) error {
				return meterFunctionResult(ctx, "wait_for_node_has_active_reservations", sm.WaitForNodeHasActiveReservations(ctx, nodeID, desiredReservations, undesiredReservations))
			},
		),
		"add_tag_to_drain_reason": scriptrt.MakeStarFn(
			"Add a tag to the drain reason of a node.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "tag", Doc: "The tag to add to the drain reason."},
				{Name: "message", Doc: "The message to add to the drain reason."},
				{Name: "v2", Doc: "Whether to use the new v2 reservation change method.", Optional: true, Default: false},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID, tag, message string, v2 bool, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "add_tag_to_drain_reason", sm.AddTagToDrainReason(ctx, nodeID, tag, message, waitForSync))
			},
		),
		"get_available_node": scriptrt.MakeStarFn(
			"Get a random available node (ALLOCATED or IDLE) from the deployment's configured Slurm cluster.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the available node.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "The available node."},
			},
			func(ctx workflow.Context, waitForSync bool) (*Node, error) {
				node, err := sm.getAvailableSlurmNode(ctx, waitForSync)
				return node, meterFunctionResult(ctx, "get_available_node", err)
			},
		),
		"get_available_datacenter_node": scriptrt.MakeStarFn(
			"Get a random available datacenter node from the deployment's configured Slurm cluster.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the available datacenter node.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "The available datacenter node."},
			},
			func(ctx workflow.Context, waitForSync bool) (*noderegistry.DatacenterNode, error) {
				node, err := sm.GetAvailableDatacenterNode(ctx, waitForSync)
				return node, meterFunctionResult(ctx, "get_available_datacenter_node", err)
			},
		),
		"get_scontrol_node": scriptrt.MakeStarFn(
			"Get a datacenter node that has scontrol available for executing slurm commands.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the scontrol node.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "The scontrol-capable datacenter node."},
			},
			func(ctx workflow.Context, waitForSync bool) (*noderegistry.DatacenterNode, error) {
				node, err := sm.GetScontrolNode(ctx, waitForSync)
				return node, meterFunctionResult(ctx, "get_scontrol_node", err)
			},
		),
		"remove_node_from_reservation": scriptrt.MakeStarFn(
			"Remove a node from a reservation.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "node_id", Doc: "The node ID of the node."},
				{Name: "reservation_name", Doc: "The name of the reservation to remove the node from."},
				{Name: "wait_for_sync", Doc: "Whether to wait for slurm updates before getting the datacenter node.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, nodeID, reservationName string, waitForSync bool) error {
				sm.waitForRateLimitPermission(ctx)
				return meterFunctionResult(ctx, "remove_node_from_reservation", sm.RemoveNodeFromReservation(ctx, nodeID, reservationName, waitForSync))
			},
		),
		"wait_for_slurm_update": scriptrt.MakeStarFn(
			"Wait for a specified number of Slurm database updates.",
			[]scriptrt.Param{
				{Name: "num_updates", Doc: "The number of Slurm database updates to wait for."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, numUpdates int) error {
				return meterFunctionResult(ctx, "wait_for_slurm_update", sm.WaitForSlurmUpdates(ctx, numUpdates))
			},
		),
		"parse_drain_reason": scriptrt.MakeStarFn(
			"Parse a drain reason string and extract all tags in the format [TAG]. Returns a structured object with tags and cleaned reason.",
			[]scriptrt.Param{
				{Name: "reason", Doc: "The drain reason string to parse."},
			},
			[]scriptrt.Return{
				{Name: "parsed_reason", Doc: "A ParsedDrainReason object containing tags and cleaned reason."},
			},
			func(thread *starlark.Thread, reason string) (*ParsedDrainReason, error) {
				parsed := ParseDrainReason(reason)
				if workflowCtx, inWorkflow := scriptrt.TemporalWorkflowContextFromThread(thread); inWorkflow {
					return parsed, meterFunctionResult(workflowCtx, "parse_drain_reason", nil)
				}
				return parsed, nil
			},
		),
		"check_availability": scriptrt.MakeStarFn(
			"Check if Slurm is available by running scontrol ping on a management node. This call respects the Slurm rate limiter and includes retry logic for transient errors.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Deprecated; ignored. The deployment cluster ID is resolved internally.", Deprecated: true},
				{Name: "max_retries", Doc: "Maximum number of retry attempts for transient errors. Default is 3.", Optional: true, Default: 3},
				{Name: "base_retry_delay", Doc: "Base delay between retries as a duration string (e.g., '10s', '1m'). Default is '10s'. See https://pkg.go.dev/time#ParseDuration for full specification.", Optional: true, Default: "10s"},
				{Name: "max_retry_delay", Doc: "Maximum delay between retries as a duration string (e.g., '1m', '5m'). Default is '1m'. See https://pkg.go.dev/time#ParseDuration for full specification.", Optional: true, Default: "1m"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The command execution result with exit_code, stdout, and stderr fields."},
			},
			func(ctx workflow.Context, maxRetries int, baseRetryDelayStr string, maxRetryDelayStr string) (*command.ExecuteCommandResult, error) {
				// Get the scontrol node
				scontrolNode, err := sm.GetScontrolNode(ctx, false /* waitForSync */)
				if err != nil {
					return nil, fmt.Errorf("failed to get scontrol node: %w", err)
				}

				// Wait for rate limiter permission right before executing
				sm.waitForRateLimitPermission(ctx)

				// Parse retry delay durations
				baseRetryDelay, err := time.ParseDuration(baseRetryDelayStr)
				if err != nil {
					return nil, fmt.Errorf("invalid base_retry_delay format: %w", err)
				}
				maxRetryDelay, err := time.ParseDuration(maxRetryDelayStr)
				if err != nil {
					return nil, fmt.Errorf("invalid max_retry_delay format: %w", err)
				}

				// Validate retry parameters
				if maxRetries < 1 {
					return nil, fmt.Errorf("max_retries must be at least 1")
				}
				if baseRetryDelay <= 0 {
					return nil, fmt.Errorf("base_retry_delay must be positive")
				}
				if maxRetryDelay <= 0 {
					return nil, fmt.Errorf("max_retry_delay must be positive")
				}
				if baseRetryDelay > maxRetryDelay {
					return nil, fmt.Errorf("base_retry_delay cannot be greater than max_retry_delay")
				}

				// Configure retry behavior
				config := scontrolRetryConfig{
					maxRetries:     maxRetries,
					baseRetryDelay: baseRetryDelay,
					maxRetryDelay:  maxRetryDelay,
				}

				// Use callScontrol which has built-in retry logic for transient errors
				result, err := sm.callScontrol(ctx, scontrolNode, config, "ping")
				if err != nil {
					return nil, err
				}

				return result, meterFunctionResult(ctx, "check_availability", nil)
			},
		),
		"get_breakfix_policies": scriptrt.MakeStarFn(
			"Get an immutable snapshot of the breakfix policies.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "policies", Doc: "The configured breakfix policy snapshot."},
			},
			func(ctx workflow.Context) (*BreakfixPoliciesConfig, error) {
				var policies BreakfixPoliciesConfig
				encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
					return BreakfixPoliciesConfig{
						BreakfixReservation:       sm.breakfixPolicies.BreakfixReservation,
						AllowedIngestReservations: append([]string(nil), sm.breakfixPolicies.AllowedIngestReservations...),
					}
				})
				if err := encoded.Get(&policies); err != nil {
					return nil, fmt.Errorf("get breakfix policies from workflow side effect: %w", err)
				}
				return &policies, nil
			},
		),
	}
}

// syncNodesTableFromSlurm is a workflow that syncs the nodes table from SLURM.
// Immediately after syncing the nodes table, it polls the drained nodes and triggers registered `on_drain_node` callbacks.
func (sm *Module) syncNodesTableFromSlurm(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: 10 * time.Minute})
	logger := workflow.GetLogger(ctx)

	// Capture the newly seen nodes, give 1 min for potential clock skew
	cutoff := workflow.Now(ctx).Add(-time.Minute)

	if !sm.skipRealSync {
		if err := sm.syncNodesDirect(ctx); err != nil {
			return fmt.Errorf("failed to sync nodes table from slurm: %w", err)
		}
	}

	if workflow.GetVersion(ctx, slurmRecordSeenFromSyncVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		sm.recordSeenNodesFromSyncLegacy(ctx, cutoff)
	} else {
		result, err := sm.recordSeenNodesFromSyncFn(ctx, recordSeenNodesFromSyncArgs{Cutoff: cutoff}).Get(ctx)
		if err != nil {
			logger.Error("failed to record recently synced slurm nodes", "err", err)
		} else {
			logger.Info("recorded recently synced slurm nodes",
				"recently_seen_nodes", result.RecentlySeenNodes,
				"seen", result.CountSeen,
				"unseen", result.CountUnseen)
		}
	}

	// use a side effect to read module config
	// so a resumed workflow can use its original config
	topologyEnabledResult := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return sm.topologyEnabled
	})
	var topologyEnabled bool
	if err := topologyEnabledResult.Get(&topologyEnabled); err != nil {
		return fmt.Errorf("failed to unwrap topologyEnabled from side effect: %w", err)
	}

	if topologyEnabled {
		err := sm.syncTopology(ctx)
		if err != nil {
			sm.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
				CounterName:    MetricSlurmSyncTopologyErrorCount,
				IncrementValue: 1,
			})
			workflow.GetLogger(ctx).Error("failed to sync topology", "err", err)
		}
	}

	return sm.pollNodesAndTriggerCallbacks(ctx)
}

func (sm *Module) recordSeenNodesFromSync(ctx context.Context, args recordSeenNodesFromSyncArgs) (*recordSeenNodesFromSyncResult, error) {
	logger := activity.GetLogger(ctx)
	result := &recordSeenNodesFromSyncResult{}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	rows, err := sm.sa.pool.Query(ctx, `
		SELECT cluster_id, node_id
		FROM slurm_nodes
		WHERE tenant_uuid = @tenant_uuid AND updated_at > @cutoff
		ORDER BY node_id
	`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"cutoff":      args.Cutoff,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query recently synced slurm nodes: %w", err)
	}
	defer rows.Close()

	newlySeenNodes := map[string][]string{}
	for rows.Next() {
		var clusterID string
		var nodeID string
		if scanErr := rows.Scan(&clusterID, &nodeID); scanErr != nil {
			return nil, fmt.Errorf("failed to scan recently synced slurm node: %w", scanErr)
		}
		newlySeenNodes[clusterID] = append(newlySeenNodes[clusterID], nodeID)
	}
	if readErr := rows.Err(); readErr != nil {
		return nil, fmt.Errorf("failed to read recently synced slurm nodes: %w", readErr)
	}

	if len(newlySeenNodes) == 0 {
		return result, nil
	}

	activityInfo := activity.GetInfo(ctx)
	clusterIDs := make([]string, 0, len(newlySeenNodes))
	for clusterID := range newlySeenNodes {
		clusterIDs = append(clusterIDs, clusterID)
	}
	sort.Strings(clusterIDs)

	for _, clusterID := range clusterIDs {
		nodeIDs := newlySeenNodes[clusterID]
		sort.Strings(nodeIDs)
		result.RecentlySeenNodes += len(nodeIDs)
		logger.Info("slurm discovered nodes", "cluster", clusterID, "count", len(nodeIDs))

		countSeen, countUnseen, err := sm.history.RecordSeenNodes(ctx, activityInfo.WorkflowExecution.ID, activityInfo.WorkflowExecution.RunID, clusterID, nodeIDs)
		if err != nil {
			return nil, fmt.Errorf("failed to record seen nodes for cluster %s: %w", clusterID, err)
		}
		result.CountSeen += countSeen
		result.CountUnseen += countUnseen
		logger.Info("recorded SEEN and UNSEEN events in node history",
			"cluster", clusterID,
			"seen", countSeen,
			"unseen", countUnseen)

		if _, metricErr := sm.metrics.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
			CounterName:    MetricSlurmSyncTotal,
			IncrementValue: 1,
			AttributeValues: map[string]string{
				"cluster_id": clusterID,
			},
		}); metricErr != nil {
			logger.Error("failed to increment slurm sync metric", "err", metricErr, "cluster", clusterID)
		}
	}

	return result, nil
}

func (sm *Module) recordSeenNodesFromSyncLegacy(ctx workflow.Context, cutoff time.Time) {
	logger := workflow.GetLogger(ctx)
	newlySeenNodes := map[string][]string{}

	const pageSize = 4096
	total := pageSize
	var err error
	for cursor := 0; cursor < total; cursor += pageSize {
		var nodes *PaginatedNodes
		page := cursor/pageSize + 1 // Page is 1-based
		nodes, err = sm.GetNodes(ctx, PaginationArgs{
			Page:     page,
			PageSize: pageSize,
		}, NodeFilters{}, false)
		if err != nil {
			logger.Error("failed to get nodes from slurm table",
				"err", err,
				"cursor", cursor,
				"page", page)
			break // Don't error out
		}
		total = nodes.Total
		for _, node := range nodes.Nodes {
			if node.UpdatedAt.After(cutoff) {
				newlySeenNodes[node.ClusterID] = append(newlySeenNodes[node.ClusterID], node.NodeID)
			}
		}
	}

	for _, clusterID := range workflow.DeterministicKeys(newlySeenNodes) {
		nodeIDs := newlySeenNodes[clusterID]
		logger.Info("slurm discovered nodes", "cluster", clusterID, "count", len(nodeIDs))
		var countSeen int
		var countUnseen int
		countSeen, countUnseen, err = sm.history.RecordSeenNodesWF(ctx, clusterID, nodeIDs)
		if err != nil {
			logger.Error("failed to record seen nodes", "err", err, "cluster", clusterID)
			// Don't error out
		} else {
			logger.Info("recorded SEEN and UNSEEN events in node history",
				"cluster", clusterID,
				"seen", countSeen,
				"unseen", countUnseen)
		}
		sm.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
			CounterName:    MetricSlurmSyncTotal,
			IncrementValue: 1,
			AttributeValues: map[string]string{
				"cluster_id": clusterID,
			},
		})
	}
}

// pollNodesAndTriggerCallbacks is part of the `syncNodesTableFromSlurm` workflow.
// It fires registered `on_drain_node` callbacks for drained nodes and `on_reserve_node`
// callbacks for nodes currently in a reservation.
//
// If a node is both drained and reserved, both callbacks fire -- drain first. If concurrent
// execution is undesirable, the script author should supply a workflow_id_fn that returns
// the same ID for both callbacks on the same node, causing Temporal to reject the duplicate.
func (sm *Module) pollNodesAndTriggerCallbacks(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	pageSize := 0
	if workflow.GetVersion(ctx, slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		pageSize = slurmCallbackCandidatePageSize
	}
	batchCallbackActivities := workflow.GetVersion(ctx, slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, 1) != workflow.DefaultVersion

	drainedNodesArgs := getDrainedNodesArgs{PageSize: pageSize}
	drainFailureCount := 0
	for {
		drainResult, err := sm.getDrainedNodesFn(ctx, drainedNodesArgs).Get(ctx)
		if err != nil {
			return fmt.Errorf("failed to get drained nodes: %w", err)
		}
		triggerOne := func(ctx workflow.Context, node *Node) error {
			_, triggerErr := sm.triggerOnDrainNodeCallbacksFn(ctx, triggerOnDrainNodeCallbacksArgs{Node: node}).Get(ctx)
			return triggerErr
		}
		if batchCallbackActivities {
			drainFailureCount += triggerCallbackBatches(
				ctx,
				sm.breakfixBatchSize,
				drainResult.Nodes,
				func(ctx workflow.Context, nodes []*Node) (*triggerNodeCallbackBatchResult, error) {
					return sm.triggerOnDrainNodeCallbackBatchFn(ctx, triggerOnDrainNodeCallbackBatchArgs{Nodes: nodes}).Get(ctx)
				},
				triggerOne,
			)
		} else {
			drainFailureCount += triggerInBatches(ctx, sm.breakfixBatchSize, drainResult.Nodes, triggerOne)
		}
		if pageSize == 0 || len(drainResult.Nodes) < pageSize {
			break
		}
		drainedNodesArgs.AfterNodeID = drainResult.Nodes[len(drainResult.Nodes)-1].NodeID
	}
	if drainFailureCount > 0 {
		return fmt.Errorf("failed to trigger on_drain_node callbacks for %d nodes", drainFailureCount)
	}
	logger.Info("successfully polled drained nodes and triggered callbacks")
	sm.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
		CounterName:    MetricSlurmTriggerOnDrainNodeCallbacksTotal,
		IncrementValue: 1,
	})

	reservedNodesArgs := getReservedNodesArgs{PageSize: pageSize}
	if pageSize > 0 {
		reservationAsOf := workflow.Now(ctx)
		reservedNodesArgs.AsOf = &reservationAsOf
	}
	reserveFailureCount := 0
	for {
		reserveResult, err := sm.getReservedNodesFn(ctx, reservedNodesArgs).Get(ctx)
		if err != nil {
			return fmt.Errorf("failed to get reserved nodes: %w", err)
		}
		triggerOne := func(ctx workflow.Context, nodeReservation *NodeReservation) error {
			_, triggerErr := sm.triggerOnReserveNodeCallbacksFn(ctx, triggerOnReserveNodeCallbacksArgs{NodeReservation: nodeReservation}).Get(ctx)
			return triggerErr
		}
		if batchCallbackActivities {
			reserveFailureCount += triggerCallbackBatches(
				ctx,
				sm.breakfixBatchSize,
				reserveResult.NodeReservations,
				func(ctx workflow.Context, nodeReservations []*NodeReservation) (*triggerNodeCallbackBatchResult, error) {
					return sm.triggerOnReserveNodeCallbackBatchFn(ctx, triggerOnReserveNodeCallbackBatchArgs{NodeReservations: nodeReservations}).Get(ctx)
				},
				triggerOne,
			)
		} else {
			reserveFailureCount += triggerInBatches(ctx, sm.breakfixBatchSize, reserveResult.NodeReservations, triggerOne)
		}
		if pageSize == 0 || len(reserveResult.NodeReservations) < pageSize {
			break
		}
		lastNodeReservation := reserveResult.NodeReservations[len(reserveResult.NodeReservations)-1]
		reservedNodesArgs.AfterNodeID = lastNodeReservation.Node.NodeID
		reservedNodesArgs.AfterReservationName = lastNodeReservation.ReservationName
	}
	if reserveFailureCount > 0 {
		return fmt.Errorf("failed to trigger on_reserve_node callbacks for %d node-reservation candidates", reserveFailureCount)
	}
	logger.Info("successfully polled reserved nodes and triggered callbacks")
	sm.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
		CounterName:    MetricSlurmTriggerOnReserveNodeCallbacksTotal,
		IncrementValue: 1,
	})
	return nil
}

func triggerCallbackBatches[T any](
	ctx workflow.Context,
	batchSize int,
	items []T,
	triggerBatch func(workflow.Context, []T) (*triggerNodeCallbackBatchResult, error),
	triggerOne func(workflow.Context, T) error,
) int {
	failureCount := 0
	for i := 0; i < len(items); i += batchSize {
		end := min(i+batchSize, len(items))
		batch := items[i:end]
		result, err := triggerBatch(ctx, batch)
		if err != nil {
			failureCount += len(batch)
			continue
		}

		failureCount += result.FailureCount
		retryItems := make([]T, 0, len(result.RetryIndexes))
		for _, retryIndex := range result.RetryIndexes {
			if retryIndex < 0 || retryIndex >= len(batch) {
				failureCount++
				continue
			}
			retryItems = append(retryItems, batch[retryIndex])
		}
		failureCount += triggerInBatches(ctx, batchSize, retryItems, triggerOne)
	}
	return failureCount
}

// triggerInBatches fans out calls to fn across items in batches of batchSize,
// running each batch concurrently via workflow goroutines. Errors are counted instead of
// retained so failure state remains bounded across candidate pages.
func triggerInBatches[T any](ctx workflow.Context, batchSize int, items []T, fn func(workflow.Context, T) error) int {
	failureCount := 0
	for i := 0; i < len(items); i += batchSize {
		end := i + batchSize
		if end > len(items) {
			end = len(items)
		}
		ch := workflow.NewBufferedChannel(ctx, end-i)
		for _, item := range items[i:end] {
			item := item
			workflow.Go(ctx, func(ctx workflow.Context) {
				ch.Send(ctx, fn(ctx, item))
			})
		}
		for j := 0; j < end-i; j++ {
			var err error
			ch.Receive(ctx, &err)
			if err != nil {
				failureCount++
			}
		}
	}
	return failureCount
}

func (sm *Module) AddTagToDrainReason(ctx workflow.Context, nodeID, tag, message string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)

	// Mark node as stale before executing runbook, to ensure node is ignored by workflows while
	// it is in an indeterminate state due to pending drain.
	_, err := sm.markNodeAsStaleFn(ctx, markNodeAsStaleArgs{ClusterID: sm.GetClusterID(), NodeID: nodeID}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to mark node with ID %s as stale: %w", nodeID, err)
	}

	availableNode, err := sm.GetScontrolNode(ctx, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}

	// TODO: replace the direct reason-fetching code with using the db, but blocking the thread until the next slurm db sync

	// Fetch the current drain reason in order to prepend the new tag and message to it.
	res, err := sm.callScontrol(ctx, availableNode, scontrolRetryConfig{}, "show", "node", nodeID, "--json", "--future")
	if err != nil {
		return fmt.Errorf("error executing command to get current drain reason: %w", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("failed to get current drain reason: %s", res.Stderr)
	}

	type NodeInfo struct {
		Nodes []struct {
			Reason string `json:"reason"`
		} `json:"nodes"`
	}

	var nodeInfo NodeInfo
	err = json.Unmarshal([]byte(res.Stdout), &nodeInfo)
	if err != nil {
		return fmt.Errorf("failed to unmarshal node info: %w", err)
	}
	if len(nodeInfo.Nodes) == 0 {
		return fmt.Errorf("no node info found")
	}

	currentDrainReason := nodeInfo.Nodes[0].Reason

	// Construct the new reason with proper formatting
	// Note: We don't escape individual parts here since they'll be escaped together
	newReason := fmt.Sprintf("[%s] %s; %s", tag, message, currentDrainReason)

	res, err = sm.scontrolUpdate(ctx, availableNode, []string{nodeID}, "nodename="+nodeID, "reason="+newReason)
	if err != nil {
		return fmt.Errorf("error executing command to add tag to drain reason: %w", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("failed to add tag to drain reason: %s", res.Stderr)
	}

	logger.Info("successfully added tag to drain reason", "cluster", sm.GetClusterID(), "node", nodeID, "tag", tag, "message", message)
	return nil
}

// escapeForShellDoubleQuotes escapes a string to be safely used within double quotes in a shell command.
// This function handles all special characters that have meaning within double-quoted strings in bash/sh.
func escapeForShellDoubleQuotes(s string) string {
	// Per Bash manual, within double quotes these characters retain special meaning:
	// - $ (parameter expansion)
	// - ` (command substitution)
	// - " (ends the quote)
	// - \ (escape character when followed by $, `, ", \, or newline)
	// - ! (history expansion - only in interactive shells, not applicable here)
	//
	// Note: We do NOT escape literal newlines, tabs, or carriage returns as they
	// have no special shell meaning and should be preserved as-is in the reason string.
	replacer := strings.NewReplacer(
		`\`, `\\`, // Backslash must be escaped first to avoid double-escaping
		`"`, `\"`, // Escape double quotes (prevents ending the quote)
		`$`, `\$`, // Escape dollar sign (prevents variable expansion)
		"`", "\\`", // Escape backticks (prevents command substitution)
	)
	return replacer.Replace(s)
}

// WaitForNodeState waits for the given node to have at least one of the desired states and none of the undesired states.
func (sm *Module) WaitForNodeState(ctx workflow.Context, nodeID string, desiredStates []string, undesiredStates []string) error {
	_, err := sm.checkNodeHasReachedStateFn(ctx, checkNodeHasReachedStateArgs{
		ClusterID:       sm.GetClusterID(),
		NodeID:          nodeID,
		DesiredStates:   desiredStates,
		UndesiredStates: undesiredStates,
	}).Get(ctx)
	return err
}

func (sm *Module) waitForNodeState(ctx workflow.Context, nodeID string, desiredStates []string, undesiredStates []string, timeout string, retryTimeoutFn *starlark.Function, thread *starlark.Thread) error {
	if timeout == "" {
		return sm.WaitForNodeState(ctx, nodeID, desiredStates, undesiredStates)
	}

	duration, err := time.ParseDuration(timeout)
	if err != nil {
		return fmt.Errorf("invalid timeout duration %q: %w", timeout, err)
	}
	if duration <= 0 {
		return fmt.Errorf("timeout duration must be positive, got %q", timeout)
	}
	if retryTimeoutFn != nil && retryTimeoutFn.NumParams() > 1 {
		return fmt.Errorf("retry function must accept 0 or 1 arguments (the node ID), got %d", retryTimeoutFn.NumParams())
	}

	// One activity keeps Temporal's polling retries for the whole wait. Continuing
	// after a timeout waits on that same activity, so a retry does not schedule
	// another one or restart the polling backoff.
	activityCtx, cancelActivity := workflow.WithCancel(ctx)
	defer cancelActivity()
	future := sm.checkNodeHasReachedStateFn(activityCtx, checkNodeHasReachedStateArgs{
		ClusterID:       sm.GetClusterID(),
		NodeID:          nodeID,
		DesiredStates:   desiredStates,
		UndesiredStates: undesiredStates,
	})

	for {
		completed, awaitErr := workflow.AwaitWithTimeout(ctx, duration, future.IsReady)
		if awaitErr != nil {
			return awaitErr
		}
		if completed {
			_, err := future.Get(activityCtx)
			return err
		}

		timeoutErr := fmt.Errorf("timeout waiting for node %q to reach a desired state", nodeID)
		if retryTimeoutFn == nil {
			return timeoutErr
		}

		var args starlark.Tuple
		if retryTimeoutFn.NumParams() == 1 {
			args = starlark.Tuple{starlark.String(nodeID)}
		}
		result, err := starlark.Call(thread, retryTimeoutFn, args, nil)
		if err != nil {
			return fmt.Errorf("retry function failed: %w", err)
		}
		retry, ok := result.(starlark.Bool)
		if !ok {
			return fmt.Errorf("retry function must return bool, got %T", result)
		}
		if !bool(retry) {
			return timeoutErr
		}
	}
}

// WaitForNodeHasActiveReservations waits for the given node to have at least one of the desired reservations and none of the undesired reservations.
func (sm *Module) WaitForNodeHasActiveReservations(ctx workflow.Context, nodeID string, desiredReservations []string, undesiredReservations []string) error {
	_, err := sm.checkNodeHasActiveReservationsFn(ctx, checkNodeHasActiveReservationsArgs{
		ClusterID:             sm.GetClusterID(),
		NodeID:                nodeID,
		DesiredReservations:   desiredReservations,
		UndesiredReservations: undesiredReservations,
	}).Get(ctx)
	return err
}

// SetSlurmState uses the noderegistry to get the datacenter node & command module to execute the slurm operation.
// This will eventually replace `SetSlurmState`. It also includes a check to see if the node is already resumed when setting the state to RESUME, in which case it will return no error.
func (sm *Module) SetSlurmState(ctx workflow.Context, nodeID, state string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)
	// Mark node as stale before executing runbook, to ensure node is ignored by workflows while
	// it is in an indeterminate state due to pending state change.
	if _, err := sm.markNodeAsStaleFn(ctx, markNodeAsStaleArgs{ClusterID: sm.GetClusterID(), NodeID: nodeID}).Get(ctx); err != nil {
		return fmt.Errorf("failed to mark node with ID %s as stale: %w", nodeID, err)
	}

	availableNode, err := sm.GetScontrolNode(ctx, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}

	res, err := sm.scontrolUpdate(ctx, availableNode, []string{nodeID}, "state="+state, "nodename="+nodeID)
	if err != nil {
		logger.Error("failed to execute command to set slurm state", "cluster", sm.GetClusterID(), "node", nodeID, "state", state)
		return fmt.Errorf("error executing command to set slurm state: %w", err)
	}

	if res.ExitCode != 0 {
		// If a node is not in a RESUMABLE state (such as if it has already been resumed), Slurm typically returns an "invalid node state" error (wording/case may vary)
		// Detection is now case-insensitive to tolerate upstream wording/capitalisation changes.
		if strings.EqualFold(state, "RESUME") && strings.Contains(strings.ToLower(res.Stderr), "invalid node state specified") {
			err = sm.handleResumeStateError(ctx, nodeID)
			if err == nil {
				return nil
			}
		}
		logger.Error("failed to set slurm state",
			"cluster", sm.GetClusterID(),
			"node", nodeID,
			"state", state,
			"stdout", res.Stdout,
			"stderr", res.Stderr,
		)
		return fmt.Errorf("failed to set slurm state: %s", res.Stderr)
	}
	logger.Info("succesfully set slurm state", "cluster", sm.GetClusterID(), "node", nodeID, "state", state)
	return nil
}

// handleResumeStateError handles the case where setting a node's state to RESUME fails with "Invalid node state specified".
// This can happen if the node is already resumed. In this case, we check if the node is in a resumed state.
// Returns nil if the node is already resumed, otherwise returns an error.
func (sm *Module) handleResumeStateError(ctx workflow.Context, nodeID string) error {
	logger := workflow.GetLogger(ctx)

	// Wait for two update cycles to ensure enough time has passed for the node to have been resumed.
	numUpdates := 2
	if workflow.GetVersion(ctx, "slurm_WaitForUpdatesCount", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		// Only wait once, because in this version of the module we already wait once in `GetNodeByKey`.
		numUpdates = 1
	}
	err := sm.WaitForSlurmUpdates(ctx, numUpdates)
	if err != nil {
		logger.Error("failed to set slurm state, and failed to wait for slurm db updates when getting node to check if node is already resumed",
			"cluster", sm.GetClusterID(),
			"node", nodeID,
			"state", "RESUME",
			"error", err,
		)
		return fmt.Errorf("failed to set slurm state, and failed to wait for slurm db updates when getting node to check if node is already resumed: %w", err)
	}
	node, err := sm.GetNodeByKey(ctx, nodeID, true)
	if err != nil {
		logger.Error("failed to set slurm state, and failed to get node to check if node is already resumed",
			"cluster", sm.GetClusterID(),
			"node", nodeID,
			"state", "RESUME",
			"error", err,
		)
		return fmt.Errorf("failed to set slurm state, and failed to get node to check if node is already resumed: %w", err)
	}
	nodeIsAlreadyResumed := checkNodeStates(node, []string{"IDLE", "ALLOCATED"}, []string{"DOWN", "DRAIN", "FAIL"})
	if nodeIsAlreadyResumed {
		return nil
	}
	return fmt.Errorf("node is not in a resumed state")
}

// outOfServiceStates are the Slurm states that mean a node is not in service, so a RESUME has not
// meaningfully landed for it: the states RESUME exists to clear (DOWN, DRAIN, FAIL; DRAIN and
// FAIL also appear as flags), plus states where the node cannot run work at all (UNKNOWN: slurmd
// unreachable; FUTURE: not yet part of the cluster).
var outOfServiceStates = []string{"DOWN", "DRAIN", "FAIL", "UNKNOWN", "FUTURE"}

// ScontrolStatesMatchRequestedState treats RESUME as successful when no out-of-service state remains.
func ScontrolStatesMatchRequestedState(states []string, requestedState string) bool {
	if len(states) == 0 {
		return false
	}

	requestedState = strings.ToUpper(requestedState)
	if requestedState == "RESUME" {
		return !slices.ContainsFunc(states, func(state string) bool {
			return slices.Contains(outOfServiceStates, strings.ToUpper(state))
		})
	}
	return slices.ContainsFunc(states, func(state string) bool {
		return strings.EqualFold(state, requestedState)
	})
}

// FormatScontrolStates keeps bulk state readback stable for logs and Starlark results.
func FormatScontrolStates(states []string) string {
	if len(states) == 0 {
		return "MISSING"
	}
	return strings.Join(states, "+")
}

func finalizeBulkSetSlurmStateResult(result *BulkSetSlurmStateResult) {
	result.Status = "success"
	result.Summary.Succeeded = 0
	result.Summary.Failed = 0
	for _, nodeResult := range result.Results {
		if nodeResult.Success {
			result.Summary.Succeeded++
		} else {
			result.Summary.Failed++
		}
	}
	if result.Summary.Failed == 0 {
		return
	}
	if result.Summary.Succeeded > 0 {
		result.Status = "partial_success"
	} else {
		result.Status = "failed"
	}
}

func (sm *Module) resolveScontrolHost(ctx workflow.Context, node *noderegistry.DatacenterNode) (string, error) {
	return sm.ssh.ResolveHostAddress(ctx, node.DatacenterNodeID, node.Hostname, node.IP)
}

// readNodeStates reads states and reasons for a node list straight from Slurm rather than the
// synced table (read-your-own-write: a table read needs a sync wait and can still race one).
// The activity parses `scontrol show node --json` on the host and returns only the distillate,
// so workflow history never carries the raw multi-KB-per-node output.
func (sm *Module) readNodeStates(ctx workflow.Context, availableNode *noderegistry.DatacenterNode, nodeIDs []string) (map[string][]string, map[string]string, error) {
	nodeList := slurmutil.ConvertToNodeListSyntax(nodeIDs)
	host, err := sm.resolveScontrolHostFn(ctx, availableNode)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to resolve scontrol host address: %w", err)
	}
	res, err := sm.readNodeStatesDirectFn(ctx, readNodeStatesDirectArgs{
		Host:      host,
		ClusterID: sm.GetClusterID(),
		NodeList:  nodeList,
	}).Get(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read node states for %s: %w", nodeList, err)
	}
	states := make(map[string][]string, len(nodeIDs))
	reasons := make(map[string]string, len(nodeIDs))
	// walk nodeIDs rather than the result map: this runs in workflow code, so order must be stable
	for _, nodeID := range nodeIDs {
		node, ok := res.Nodes[nodeID]
		if !ok {
			continue
		}
		states[nodeID] = node.States
		reasons[nodeID] = node.Reason
	}
	return states, reasons, nil
}

func (sm *Module) WaitForSlurmUpdates(ctx workflow.Context, numUpdates int) error {
	logger := workflow.GetLogger(ctx)
	for i := 0; i < numUpdates; i++ {
		// Get current last update time
		result, err := sm.getLastUpdateTimeFn(ctx, getLastUpdateTimeArgs{}).Get(ctx)
		if err != nil {
			return fmt.Errorf("failed to get last update time: %w", err)
		}
		lastUpdateTime := result.LastUpdateTime

		// Fail if lastUpdateTime is in the future to avoid waiting forever
		if lastUpdateTime.After(workflow.Now(ctx)) {
			return fmt.Errorf("last update time %v is in the future. This should never happen, there is likely an operational incident keeping the slurm db from updating properly.", lastUpdateTime)
		}

		// Wait for a new update after this time
		_, err = sm.pollUntilLastUpdateAfterFn(ctx, checkIfLastUpdateAfterArgs{
			MinimumTime: result.minimumTime(),
		}).Get(ctx)
		if err != nil {
			return fmt.Errorf("failed waiting for slurm update: %w", err)
		}

		logger.Debug("detected slurm update", "update_number", i+1, "total_updates", numUpdates)
	}

	return nil
}

// DrainNode uses the noderegistry to get the available node & command module to execute the slurm operation.
func (sm *Module) DrainNode(ctx workflow.Context, nodeID, reason string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)

	// Mark node as stale before executing runbook, to ensure node is ignored by workflows while
	// it is in an indeterminate state due to pending drain.
	_, err := sm.markNodeAsStaleFn(ctx, markNodeAsStaleArgs{ClusterID: sm.GetClusterID(), NodeID: nodeID}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to mark node with ID %s as stale: %w", nodeID, err)
	}

	availableNode, err := sm.GetScontrolNode(ctx, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}

	res, err := sm.scontrolUpdate(ctx, availableNode, []string{nodeID}, "state=DRAIN", "nodename="+nodeID, "reason="+reason)
	if err != nil {
		logger.Error("failed to execute command to drain node", "cluster", sm.GetClusterID(), "node", nodeID, "reason", reason)
		return fmt.Errorf("error executing command to drain node: %w", err)
	}
	if res.ExitCode != 0 {
		logger.Error(
			"failed to drain node",
			"cluster", sm.GetClusterID(),
			"node", nodeID,
			"reason", reason,
			"exit_code", res.ExitCode,
			"stdout", res.Stdout,
			"stderr", res.Stderr,
		)
		return fmt.Errorf("failed to drain node: %s", res.Stderr)
	}
	if waitForSync && workflow.GetVersion(ctx, "slurm_DrainNodeSynchronous", workflow.DefaultVersion, 1) == 1 {
		if err := sm.WaitForNodeState(ctx, nodeID, []string{"DOWN", "DRAIN"}, []string{"ALLOCATED", "MIXED", "UNKNOWN"}); err != nil {
			return fmt.Errorf("failed to wait for node to reach DRAIN state: %s", err)
		}
	}
	logger.Info("succesfully drained node", "cluster", sm.GetClusterID(), "node", nodeID, "reason", reason)
	return nil
}

// BulkDrain drains nodeIDs in a single scontrol call, compressing the list
// to Slurm's hostlist range syntax (e.g. "nvl72D001-T[01-72]") before
// passing it in. If waitForSync is true, polls each node until it reaches
// the DRAIN state.
func (sm *Module) BulkDrain(ctx workflow.Context, nodeIDs []string, reason string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)
	if len(nodeIDs) == 0 {
		return nil
	}

	_, err := sm.markNodesAsStaleFn(ctx, markNodesAsStaleArgs{ClusterID: sm.GetClusterID(), NodeIDs: nodeIDs}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to mark %d nodes in cluster %s as stale: %w", len(nodeIDs), sm.GetClusterID(), err)
	}

	availableNode, err := sm.GetScontrolNode(ctx, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}

	nodeList := slurmutil.ConvertToNodeListSyntax(nodeIDs)
	res, err := sm.scontrolUpdate(ctx, availableNode, nodeIDs, "state=DRAIN", "nodename="+nodeList, "reason="+reason)
	if err != nil {
		logger.Error("failed to execute command to drain nodes", "cluster", sm.GetClusterID(), "node_count", len(nodeIDs), "reason", reason)
		return fmt.Errorf("error executing command to drain nodes: %w", err)
	}
	if res.ExitCode != 0 {
		logger.Error(
			"failed to drain nodes",
			"cluster", sm.GetClusterID(),
			"node_count", len(nodeIDs),
			"reason", reason,
			"exit_code", res.ExitCode,
			"stdout", res.Stdout,
			"stderr", res.Stderr,
		)
		return fmt.Errorf("failed to drain nodes: %s", res.Stderr)
	}
	if waitForSync {
		futures := make([]temporalutil.Future[checkNodeHasReachedStateResult], len(nodeIDs))
		for i, nodeID := range nodeIDs {
			futures[i] = sm.checkNodeHasReachedStateFn(ctx, checkNodeHasReachedStateArgs{
				ClusterID:       sm.GetClusterID(),
				NodeID:          nodeID,
				DesiredStates:   []string{"DOWN", "DRAIN"},
				UndesiredStates: []string{"ALLOCATED", "MIXED", "UNKNOWN"},
			})
		}
		for i, f := range futures {
			if _, err := f.Get(ctx); err != nil {
				return fmt.Errorf("failed to wait for node %s to reach DRAIN state: %w", nodeIDs[i], err)
			}
		}
	}
	logger.Info("successfully drained nodes", "cluster", sm.GetClusterID(), "node_count", len(nodeIDs), "reason", reason)
	return nil
}

// BulkSetSlurmState sets one Slurm state across a node list in a single scontrol call.
//
// scontrol expands the node list and applies the update element by element, so the result can be
// partial: a rejected node does not stop the others and nothing is rolled back. The exit code is
// non-zero if any node was rejected and the output does not say which, so the result compares
// state before and after the bulk update to report per-node success.
func (sm *Module) BulkSetSlurmState(ctx workflow.Context, nodeIDs []string, state string, waitForSync bool) (*BulkSetSlurmStateResult, error) {
	logger := workflow.GetLogger(ctx)
	result := &BulkSetSlurmStateResult{
		Status:        "success",
		Summary:       &BulkSetSlurmStateSummary{Total: len(nodeIDs)},
		Results:       []*BulkSetSlurmStateNodeResult{},
		WorkflowRunID: workflow.GetInfo(ctx).WorkflowExecution.RunID,
		Timestamp:     workflow.Now(ctx),
	}
	if len(nodeIDs) == 0 {
		return result, nil
	}

	availableNode, err := sm.GetScontrolNode(ctx, waitForSync)
	if err != nil {
		return nil, fmt.Errorf("failed to get scontrol node: %w", err)
	}

	nodeList := slurmutil.ConvertToNodeListSyntax(nodeIDs)

	beforeStates, _, err := sm.readNodeStates(ctx, availableNode, nodeIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to read slurm node states before setting state %s: %w", state, err)
	}

	// marked adjacent to the update — reads don't mutate and anything that waits between the
	// mark and the update gives a sync time to clear the flag before it protects anything
	if _, staleErr := sm.markNodesAsStaleFn(ctx, markNodesAsStaleArgs{ClusterID: sm.GetClusterID(), NodeIDs: nodeIDs}).Get(ctx); staleErr != nil {
		return nil, fmt.Errorf("failed to mark %d nodes in cluster %s as stale: %w", len(nodeIDs), sm.GetClusterID(), staleErr)
	}

	res, err := sm.scontrolUpdate(ctx, availableNode, nodeIDs, "state="+state, "nodename="+nodeList)
	if err != nil {
		logger.Error("failed to execute command to set slurm state", "cluster", sm.GetClusterID(), "node_count", len(nodeIDs), "state", state)
		return nil, fmt.Errorf("error executing command to set slurm state: %w", err)
	}

	afterStates, afterReasons, readAfterErr := sm.readNodeStates(ctx, availableNode, nodeIDs)
	if readAfterErr != nil {
		if res.ExitCode != 0 {
			return nil, fmt.Errorf("failed to set slurm state %s on one or more nodes (node_count=%d, nodes=%q): %s; additionally failed to read node states after update: %w",
				state, len(nodeIDs), nodeList, res.Stderr, readAfterErr)
		}
		return nil, fmt.Errorf("set slurm state %s returned success, but failed to read node states after update for %s: %w", state, nodeList, readAfterErr)
	}

	for _, nodeID := range nodeIDs {
		afterState := afterStates[nodeID]
		nodeResult := &BulkSetSlurmStateNodeResult{
			NodeID:         nodeID,
			RequestedState: state,
			PreviousState:  FormatScontrolStates(beforeStates[nodeID]),
			CurrentState:   FormatScontrolStates(afterState),
			Success:        ScontrolStatesMatchRequestedState(afterState, state),
			Reason:         afterReasons[nodeID],
		}
		result.Results = append(result.Results, nodeResult)
	}

	finalizeBulkSetSlurmStateResult(result)
	failedNodeIDs := []string{}
	failedNodeStateDetails := []string{}
	for _, nodeResult := range result.Results {
		if nodeResult.Success {
			continue
		}
		failedNodeIDs = append(failedNodeIDs, nodeResult.NodeID)
		if len(failedNodeStateDetails) < 10 {
			failedNodeStateDetails = append(failedNodeStateDetails, fmt.Sprintf("%s:%s->%s", nodeResult.NodeID, nodeResult.PreviousState, nodeResult.CurrentState))
		}
	}
	if len(failedNodeIDs) > len(failedNodeStateDetails) {
		failedNodeStateDetails = append(failedNodeStateDetails, fmt.Sprintf("... %d more", len(failedNodeIDs)-len(failedNodeStateDetails)))
	}
	failedNodeStates := strings.Join(failedNodeStateDetails, ",")

	if res.ExitCode != 0 {
		if result.Summary.Failed == 0 {
			logger.Info(
				"slurm state command returned non-zero, but every node satisfies requested state after readback",
				"cluster", sm.GetClusterID(),
				"node_count", len(nodeIDs),
				"state", state,
				"stdout", res.Stdout,
				"stderr", res.Stderr,
			)
			return result, nil
		}
		logger.Error(
			"failed to set slurm state",
			"cluster", sm.GetClusterID(),
			"node_count", len(nodeIDs),
			"state", state,
			"succeeded_node_count", result.Summary.Succeeded,
			"failed_node_count", result.Summary.Failed,
			"failed_nodes", slurmutil.ConvertToNodeListSyntax(failedNodeIDs),
			"failed_node_states", failedNodeStates,
			"stdout", res.Stdout,
			"stderr", res.Stderr,
		)
		return result, nil
	}

	if len(failedNodeIDs) > 0 {
		logger.Error(
			"slurm state command returned success, but readback did not match requested state",
			"cluster", sm.GetClusterID(),
			"node_count", len(nodeIDs),
			"state", state,
			"succeeded_node_count", result.Summary.Succeeded,
			"failed_node_count", result.Summary.Failed,
			"failed_nodes", slurmutil.ConvertToNodeListSyntax(failedNodeIDs),
			"failed_node_states", failedNodeStates,
			"stdout", res.Stdout,
			"stderr", res.Stderr,
		)
		return result, nil
	}

	logger.Info("successfully set slurm state", "cluster", sm.GetClusterID(), "node_count", len(nodeIDs), "state", state)
	return result, nil
}

func (sm *Module) waitForSyncBeforeNodeRead(ctx workflow.Context, waitForSync bool) error {
	if waitForSync && workflow.GetVersion(ctx, "slurm_ForceSyncBeforeGettingNodes", workflow.DefaultVersion, 2) == 2 {
		if err := sm.WaitForSlurmUpdates(ctx, 1); err != nil {
			return fmt.Errorf("failed to wait for slurm updates: %w", err)
		}
	}
	return nil
}

func (sm *Module) GetNodes(ctx workflow.Context, paginationArgs PaginationArgs, nodeFilters NodeFilters, waitForSync bool) (*PaginatedNodes, error) {
	if err := sm.waitForSyncBeforeNodeRead(ctx, waitForSync); err != nil {
		return nil, err
	}

	result, err := sm.getNodesWithPaginationFn(ctx, getNodesWithPaginationArgs{
		PaginationArgs: paginationArgs,
		NodeFilters:    nodeFilters,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get nodes from table: %w", err)
	}
	return result.Nodes, nil
}

func (sm *Module) getNodesByExactNodeIDs(ctx workflow.Context, nodeIDs []string, waitForSync bool) ([]*Node, error) {
	if len(nodeIDs) == 0 {
		return nil, nil
	}

	nodes := []*Node{}
	for page := 1; ; page++ {
		result, err := sm.GetNodes(
			ctx,
			PaginationArgs{Page: page, PageSize: reservationBatchNodeReadPageSize},
			NodeFilters{ExactNodeIDsFilter: nodeIDs},
			// a single sync before the first page is enough to take a fresh
			// reservation snapshot; waiting per page would only add latency
			waitForSync && page == 1,
		)
		if err != nil {
			return nil, err
		}
		if result == nil {
			return nil, fmt.Errorf("slurm node query returned nil result")
		}

		nodes = append(nodes, result.Nodes...)
		if len(result.Nodes) == 0 || len(nodes) >= result.Total {
			break
		}
	}
	return nodes, nil
}

func (sm *Module) GetNodesCtx(ctx context.Context, paginationArgs PaginationArgs, nodeFilters NodeFilters) (*PaginatedNodes, error) {
	result, err := sm.sa.getNodesWithPagination(ctx, getNodesWithPaginationArgs{
		PaginationArgs: paginationArgs,
		NodeFilters:    nodeFilters,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get nodes from table: %w", err)
	}
	return result.Nodes, nil
}

func (sm *Module) GetDrainedNodes(ctx workflow.Context, waitForSync bool) ([]*Node, error) {
	if waitForSync && workflow.GetVersion(ctx, "slurm_ForceSyncBeforeGettingDrainedNodes", workflow.DefaultVersion, 2) == 2 {
		err := sm.WaitForSlurmUpdates(ctx, 1)
		if err != nil {
			return nil, fmt.Errorf("failed to wait for slurm updates: %w", err)
		}
	}

	result, err := sm.getDrainedNodesFn(ctx, getDrainedNodesArgs{}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get nodes from table: %w", err)
	}
	return result.Nodes, nil
}

func (sm *Module) GetDrainedNodesCtx(ctx context.Context) ([]*Node, error) {
	result, err := sm.sa.getDrainedNodes(ctx, getDrainedNodesArgs{})
	if err != nil {
		return nil, fmt.Errorf("failed to get nodes from table: %w", err)
	}
	return result.Nodes, nil
}

func (sm *Module) GetNodeByKey(ctx workflow.Context, nodeID string, waitForSync bool) (*Node, error) {
	if waitForSync && workflow.GetVersion(ctx, "slurm_ForceSyncBeforeGettingNodeByKey", workflow.DefaultVersion, 2) == 2 {
		err := sm.WaitForSlurmUpdates(ctx, 1)
		if err != nil {
			return nil, fmt.Errorf("failed to wait for slurm updates: %w", err)
		}
	}

	result, err := sm.getNodeByKeyFn(ctx, getNodeByKeyArgs{ClusterID: sm.GetClusterID(), NodeID: nodeID}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get node from table: %w", err)
	}
	return result.Node, nil
}

// ErrNodeNotFound is returned by GetNodeByKeyCtx when the node does not exist in the slurm DB.
var ErrNodeNotFound = errors.New("node not found in slurm")

func (sm *Module) GetNodeByKeyCtx(ctx context.Context, nodeID string) (*Node, error) {
	result, err := sm.sa.getNodeByKey(ctx, getNodeByKeyArgs{ClusterID: sm.GetClusterID(), NodeID: nodeID})
	if err != nil {
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) && appErr.Type() == "NodeNotFound" {
			return nil, ErrNodeNotFound
		}
		return nil, fmt.Errorf("failed to get node from table: %w", err)
	}
	return result.Node, nil
}

// GetNodeReservationConflicts returns active or future reservations on the node whose time windows overlap the target reservation.
func (sm *Module) GetNodeReservationConflicts(ctx workflow.Context, nodeID, reservationName string) ([]string, error) {
	result, err := sm.getNodeReservationConflictsFn(ctx, getNodeReservationConflictsArgs{
		NodeID:          nodeID,
		ReservationName: reservationName,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get reservation conflicts: %w", err)
	}
	return result.Reservations, nil
}

// GetAllNodes returns every node matching the filters, reading through the
// pagination internally so callers do not re-implement page arithmetic
func (sm *Module) GetAllNodes(ctx workflow.Context, nodeFilters NodeFilters, waitForSync bool) ([]*Node, error) {
	return sm.GetAllNodesPaged(ctx, nodeFilters, waitForSync, NodeReadPageSize)
}

// GetAllNodesPaged is GetAllNodes with the caller's page size, for readers
// whose payload limit needs smaller pages than the shared default
func (sm *Module) GetAllNodesPaged(ctx workflow.Context, nodeFilters NodeFilters, waitForSync bool, pageSize int) ([]*Node, error) {
	return readAllPages(func(page int) ([]*Node, int, error) {
		// sync once, before the first page; later pages read the same table
		result, err := sm.GetNodes(ctx, PaginationArgs{Page: page, PageSize: pageSize}, nodeFilters, waitForSync && page == 1)
		if err != nil {
			return nil, 0, err
		}
		return result.Nodes, result.Total, nil
	})
}

// GetAllNodeSummariesPaged is GetAllNodesPaged returning only the NodeSummary
// fields, for population reads whose history size matters
func (sm *Module) GetAllNodeSummariesPaged(ctx workflow.Context, nodeFilters NodeFilters, waitForSync bool, pageSize int) ([]*NodeSummary, error) {
	return readAllPages(func(page int) ([]*NodeSummary, int, error) {
		if err := sm.waitForSyncBeforeNodeRead(ctx, waitForSync && page == 1); err != nil {
			return nil, 0, err
		}
		result, err := sm.getNodeSummariesFn(ctx, getNodesWithPaginationArgs{
			PaginationArgs: PaginationArgs{Page: page, PageSize: pageSize},
			NodeFilters:    nodeFilters,
		}).Get(ctx)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to get node summaries from table: %w", err)
		}
		return result.Nodes, result.Total, nil
	})
}

// readAllPages accumulates pages from 1 until the reported total is reached
// or a page comes back empty
func readAllPages[T any](readPage func(page int) (rows []T, total int, err error)) ([]T, error) {
	var all []T
	for page := 1; ; page++ {
		rows, total, err := readPage(page)
		if err != nil {
			return nil, err
		}
		all = append(all, rows...)
		if len(all) >= total || len(rows) == 0 {
			return all, nil
		}
	}
}

// GetActiveReservations returns a list of all active SLURM reservations with full details
func (sm *Module) GetActiveReservations(ctx workflow.Context) ([]*Reservation, error) {
	result, err := sm.getActiveReservationsFn(ctx, getActiveReservationsArgs{}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get active reservations: %w", err)
	}
	return result.Reservations, nil
}

// GetActiveReservationsCtx returns a list of all active SLURM reservations with full details
func (sm *Module) GetActiveReservationsCtx(ctx context.Context) ([]*Reservation, error) {
	result, err := sm.sa.getActiveReservations(ctx, getActiveReservationsArgs{})
	if err != nil {
		return nil, err
	}
	return result.Reservations, nil
}

func (sm *Module) AddNodeToReservation(ctx workflow.Context, nodeID, reservation string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)
	// Mark node as stale before executing runbook, to ensure node is ignored by workflows while
	// it is in an indeterminate state due to pending reservation changes.
	_, err := sm.markNodeAsStaleFn(ctx, markNodeAsStaleArgs{
		ClusterID: sm.GetClusterID(),
		NodeID:    nodeID,
	}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to mark node with ID %s in cluster %s as stale: %w", nodeID, sm.GetClusterID(), err)
	}

	// Get a datacenter node that is available to be used.
	availableNode, err := sm.GetScontrolNode(ctx, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}

	res, err := sm.scontrolUpdate(ctx, availableNode, []string{nodeID}, "reservation="+reservation, "nodes+="+nodeID)
	if err != nil {
		return fmt.Errorf("failed to execute command to add node to reservation: %w", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("failed to add node to reservation: %s", res.Stderr)
	}
	logger.Info("succesfully added node to reservation", "cluster", sm.GetClusterID(), "node", nodeID, "reservation", reservation)
	return nil
}

// RemoveAllAndAddNewReservation removes all reservations and adds the specified one.
func (sm *Module) RemoveAllAndAddNewReservation(ctx workflow.Context, nodeID, newReservation string, safeReservations []string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)

	err := sm.RemoveNodeFromAllReservations(ctx, nodeID, safeReservations, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to remove node from all reservations: %w", err)
	}

	// Add the node to the given reservation, after removing it from all other reservations
	err = sm.AddNodeToReservation(ctx, nodeID, newReservation, false)
	if err != nil {
		return fmt.Errorf("failed to add node to reservation: %w", err)
	}

	logger.Info("succesfully moved node to reservation", "cluster", sm.GetClusterID(), "node", nodeID, "reservation", newReservation)
	return nil
}

// RemoveAllAndAddNewReservationBatch is the batched equivalent of
// RemoveAllAndAddNewReservation. It groups old-reservation removals so each
// reservation is updated once, then attaches the full cohort to newReservation.
// If safeReservations is empty, every existing reservation on each node is
// treated as removable. Otherwise, only reservations listed in safeReservations
// are removed before adding newReservation.
// Slurm does not provide a transaction across multiple reservation updates, so
// if a later command fails after earlier removals succeeded this function tries
// to restore the previously removed reservation groups and still returns an
// error to the caller.
func (sm *Module) RemoveAllAndAddNewReservationBatch(ctx workflow.Context, nodeIDs []string, newReservation string, safeReservations []string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)
	if len(nodeIDs) == 0 {
		return nil
	}
	if err := validateSlurmReservationName(newReservation); err != nil {
		return err
	}
	availableNode, removedGroups, err := sm.removeReservationsBatch(ctx, nodeIDs, safeReservations, waitForSync)
	if err != nil {
		return err
	}

	// a target add failure can leave the cohort detached from reservations that
	// were removed above, restore those old memberships before returning the
	// target add error, an add that landed keeps the move even when its command
	// reports an error
	if added, err := sm.addNodesToReservationBatch(ctx, availableNode, nodeIDs, newReservation); err != nil {
		if added {
			return err
		}
		return sm.restoreRemovedReservationGroups(ctx, availableNode, removedGroups, err)
	}

	logger.Info("successfully moved nodes to reservation", "cluster", sm.GetClusterID(), "node_count", len(nodeIDs), "reservation", newReservation)
	return nil
}

// RemoveNodesFromAllReservationsBatch is the strip without the add: a later
// failure restores, best effort, the removals that landed. An empty
// safeReservations treats every reservation as removable
func (sm *Module) RemoveNodesFromAllReservationsBatch(ctx workflow.Context, nodeIDs []string, safeReservations []string, waitForSync bool) error {
	if len(nodeIDs) == 0 {
		return nil
	}
	_, _, err := sm.removeReservationsBatch(ctx, nodeIDs, safeReservations, waitForSync)
	return err
}

// removeReservationsBatch removes the removable reservations of every node,
// returning the groups it removed so a caller can restore them. A failure has
// already restored what it could
func (sm *Module) removeReservationsBatch(ctx workflow.Context, nodeIDs []string, safeReservations []string, waitForSync bool) (*noderegistry.DatacenterNode, []reservationNodeIDs, error) {
	for _, reservation := range safeReservations {
		if err := validateSlurmReservationName(reservation); err != nil {
			return nil, nil, err
		}
	}

	_, err := sm.markNodesAsStaleFn(ctx, markNodesAsStaleArgs{ClusterID: sm.GetClusterID(), NodeIDs: nodeIDs}).Get(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to mark %d nodes in cluster %s as stale: %w", len(nodeIDs), sm.GetClusterID(), err)
	}

	nodes, err := sm.getNodesByExactNodeIDs(ctx, nodeIDs, waitForSync)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get nodes from table before reservation update: %w", err)
	}
	for _, nodeID := range nodeIDs {
		if !slices.ContainsFunc(nodes, func(node *Node) bool {
			return node.NodeID == nodeID
		}) {
			return nil, nil, fmt.Errorf("failed to get node %s from table before reservation update", nodeID)
		}
	}

	availableNode, err := sm.GetScontrolNode(ctx, false)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get scontrol node: %w", err)
	}

	reservationGroups := reservationNodeIDsToRemove(nodes, safeReservations)
	for _, group := range reservationGroups {
		if validationErr := validateSlurmReservationName(group.reservation); validationErr != nil {
			return nil, nil, validationErr
		}
	}
	// a single scontrol update is all-or-nothing, so a failed command does not
	// need rollback for its own node list, rollback is only for earlier commands
	// that already succeeded, for example, if old-res-a removal succeeds and old-res-b
	// removal fails, old-res-b likely did not change, but old-res-a must be restored
	// before returning the failure
	removedGroups, err := sm.removeNodesFromReservationsBatch(ctx, availableNode, reservationGroups)
	if err != nil {
		return nil, nil, sm.restoreRemovedReservationGroups(ctx, availableNode, removedGroups, err)
	}
	return availableNode, removedGroups, nil
}

func (sm *Module) removeNodesFromReservationsBatch(ctx workflow.Context, availableNode *noderegistry.DatacenterNode, reservationGroups []reservationNodeIDs) ([]reservationNodeIDs, error) {
	logger := workflow.GetLogger(ctx)
	removedGroups := make([]reservationNodeIDs, 0, len(reservationGroups))
	for _, group := range reservationGroups {
		nodeList := slurmutil.ConvertToNodeListSyntax(group.nodeIDs)
		res, err := sm.scontrolUpdate(ctx, availableNode, group.nodeIDs, "reservation="+group.reservation, "nodes-="+nodeList)
		if err != nil {
			// Marking the nodes stale can fail after the removal landed, and rollback must still restore it.
			if res != nil && res.ExitCode == 0 {
				removedGroups = append(removedGroups, group)
			}
			return removedGroups, fmt.Errorf("failed to execute command to remove nodes from reservation %q (node_count=%d, nodes=%q): %w", group.reservation, len(group.nodeIDs), nodeList, err)
		}
		if strings.Contains(res.Stderr, "reservation is invalid") {
			logger.Warn("reservation not found, returning gracefully",
				"cluster", sm.GetClusterID(),
				"node_count", len(group.nodeIDs),
				"reservation", group.reservation,
				"error", res.Stderr,
			)
			continue
		}
		if res.ExitCode != 0 {
			return removedGroups, fmt.Errorf("failed to remove nodes from reservation %q (node_count=%d, nodes=%q): %s", group.reservation, len(group.nodeIDs), nodeList, res.Stderr)
		}
		removedGroups = append(removedGroups, group)
	}
	return removedGroups, nil
}

// addNodesToReservationBatch reports whether the add landed in Slurm, which it can do even when
// marking the nodes stale afterwards fails.
func (sm *Module) addNodesToReservationBatch(ctx workflow.Context, availableNode *noderegistry.DatacenterNode, nodeIDs []string, reservation string) (bool, error) {
	nodeList := slurmutil.ConvertToNodeListSyntax(nodeIDs)
	res, err := sm.scontrolUpdate(ctx, availableNode, nodeIDs, "reservation="+reservation, "nodes+="+nodeList)
	added := res != nil && res.ExitCode == 0
	if err != nil {
		return added, fmt.Errorf("failed to execute command to add nodes to reservation %q (node_count=%d, nodes=%q): %w", reservation, len(nodeIDs), nodeList, err)
	}
	if !added {
		return false, fmt.Errorf("failed to add nodes to reservation %q (node_count=%d, nodes=%q): %s", reservation, len(nodeIDs), nodeList, res.Stderr)
	}
	return true, nil
}

func (sm *Module) restoreRemovedReservationGroups(ctx workflow.Context, availableNode *noderegistry.DatacenterNode, removedGroups []reservationNodeIDs, moveErr error) error {
	if len(removedGroups) == 0 {
		return moveErr
	}
	// Restoration is a compensating action for already-applied Slurm updates,
	// not a successful move. Always return the original move error so callers
	// know the requested reservation transition did not complete.
	if restoreErr := sm.addNodesToReservationGroupsBatch(ctx, availableNode, removedGroups); restoreErr != nil {
		return errors.Join(moveErr, fmt.Errorf("failed to restore previously removed reservations: %w", restoreErr))
	}
	return moveErr
}

func (sm *Module) addNodesToReservationGroupsBatch(ctx workflow.Context, availableNode *noderegistry.DatacenterNode, reservationGroups []reservationNodeIDs) error {
	logger := workflow.GetLogger(ctx)
	restoreErrs := []error{}
	// Restore in reverse command order to best approximate unwinding the
	// previously accepted reservation updates.
	for i := len(reservationGroups) - 1; i >= 0; i-- {
		group := reservationGroups[i]
		nodeList := slurmutil.ConvertToNodeListSyntax(group.nodeIDs)
		res, err := sm.scontrolUpdate(ctx, availableNode, group.nodeIDs, "reservation="+group.reservation, "nodes+="+nodeList)
		if err != nil {
			restoreErrs = append(restoreErrs, fmt.Errorf("failed to execute command to restore nodes to reservation %q (node_count=%d, nodes=%q): %w", group.reservation, len(group.nodeIDs), nodeList, err))
			continue
		}
		if res.ExitCode != 0 {
			restoreErrs = append(restoreErrs, fmt.Errorf("failed to restore nodes to reservation %q (node_count=%d, nodes=%q): %s", group.reservation, len(group.nodeIDs), nodeList, res.Stderr))
			continue
		}
		logger.Warn("restored nodes to reservation after failed batch move",
			"node_count", len(group.nodeIDs),
			"reservation", group.reservation,
		)
	}
	return errors.Join(restoreErrs...)
}

type reservationNodeIDs struct {
	reservation string
	nodeIDs     []string
}

func validateSlurmReservationName(reservation string) error {
	if !slurmReservationNamePattern.MatchString(reservation) {
		return fmt.Errorf("invalid reservation name %q: must match [A-Za-z0-9._-]+", reservation)
	}
	return nil
}

// reservationNodeIDsToRemove preserves RemoveNodeFromAllReservations safe-list
// semantics while turning node-by-node removals into one scontrol update per
// reservation. The sorting keeps workflow command scheduling deterministic.
func reservationNodeIDsToRemove(nodes []*Node, safeReservations []string) []reservationNodeIDs {
	safe := append([]string(nil), safeReservations...)
	sort.Strings(safe)

	sortedNodes := append([]*Node(nil), nodes...)
	sort.Slice(sortedNodes, func(i, j int) bool {
		return sortedNodes[i].NodeID < sortedNodes[j].NodeID
	})

	groups := []reservationNodeIDs{}
	for _, node := range sortedNodes {
		reservations := node.allReservations()
		sort.Strings(reservations)
		for _, reservation := range reservations {
			if len(safe) > 0 && !slices.Contains(safe, reservation) {
				continue
			}
			found := false
			for i := range groups {
				if groups[i].reservation == reservation {
					groups[i].nodeIDs = append(groups[i].nodeIDs, node.NodeID)
					found = true
					break
				}
			}
			if !found {
				groups = append(groups, reservationNodeIDs{
					reservation: reservation,
					nodeIDs:     []string{node.NodeID},
				})
			}
		}
	}

	sort.Slice(groups, func(i, j int) bool {
		return groups[i].reservation < groups[j].reservation
	})
	for i := range groups {
		sort.Strings(groups[i].nodeIDs)
	}
	return groups
}

// ReservationStrip is one reservation's removable members, kept per reservation so a failed update can be undone on that reservation alone
type ReservationStrip struct {
	Reservation string
	NodeIDs     []string
}

// ReservationStrips builds from node rows the caller already holds, so a caller that just read them needs no second read
func ReservationStrips(nodes []*Node, safeReservations []string) []ReservationStrip {
	groups := reservationNodeIDsToRemove(nodes, safeReservations)
	strips := make([]ReservationStrip, len(groups))
	for i, group := range groups {
		strips[i] = ReservationStrip{Reservation: group.reservation, NodeIDs: group.nodeIDs}
	}
	return strips
}

func (sm *Module) RemoveNodeFromAllReservations(ctx workflow.Context, nodeID string, safeReservationsToRemove []string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)

	if workflow.GetVersion(ctx, "slurm_WaitForUpdatesBeforeRemovingReservations", workflow.DefaultVersion, 2) == workflow.DefaultVersion {
		err := sm.WaitForSlurmUpdates(ctx, 1)
		if err != nil {
			return fmt.Errorf("failed to wait for slurm updates: %w", err)
		}
	}

	node, err := sm.GetNodeByKey(ctx, nodeID, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to get node: %w", err)
	}

	reservationsToRemove := node.allReservations()
	if len(safeReservationsToRemove) > 0 {
		// We only remove reservations that are in both lists, if safeReservationsToRemove is provided.
		filtered := []string{}
		for _, res := range reservationsToRemove {
			for _, safe := range safeReservationsToRemove {
				if res == safe {
					filtered = append(filtered, res)
					break
				}
			}
		}
		reservationsToRemove = filtered
	}

	// The node is not marked as stale here because the RemoveNodeFromReservation function already does that.
	for _, reservation := range reservationsToRemove {
		err = sm.RemoveNodeFromReservation(ctx, nodeID, reservation, false)
		if err != nil {
			return fmt.Errorf("failed to remove node from reservation: %w", err)
		}
	}

	logger.Info("succesfully removed node from all reservations", "cluster", sm.GetClusterID(), "node", nodeID)
	return nil
}

func (sm *Module) RemoveNodeFromReservation(ctx workflow.Context, nodeID, reservation string, waitForSync bool) error {
	logger := workflow.GetLogger(ctx)
	// Mark node as stale before executing runbook, to ensure node is ignored by workflows while
	// it is in an indeterminate state due to pending reservation changes.
	_, err := sm.markNodeAsStaleFn(ctx, markNodeAsStaleArgs{
		ClusterID: sm.GetClusterID(),
		NodeID:    nodeID,
	}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to mark node with ID %s in cluster %s as stale: %w", nodeID, sm.GetClusterID(), err)
	}

	availableNode, err := sm.GetScontrolNode(ctx, waitForSync)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}

	res, err := sm.scontrolUpdate(ctx, availableNode, []string{nodeID}, "reservation="+reservation, "nodes-="+nodeID)
	if err != nil {
		return fmt.Errorf("failed to execute command to remove node from reservation: %w", err)
	}
	if strings.Contains(res.Stderr, "reservation is invalid") {
		logger.Warn("reservation not found, returning gracefully",
			"cluster", sm.GetClusterID(),
			"node", nodeID,
			"reservation", reservation,
			"error", res.Stderr,
		)
		return nil
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("failed to remove node from reservation: %s", res.Stderr)
	}
	logger.Info("succesfully removed node from reservation", "cluster", sm.GetClusterID(), "node", nodeID, "reservation", reservation)
	return nil
}

type DrainEvent struct {
	NodeID    string
	StartTime time.Time
	// If the end time is 0, it means the drain is still ongoing.
	EndTime time.Time
	Reason  string
	User    string
}

// NodeTimeZone reads the time zone of the given node. sacctmgr renders event timestamps in the
// time zone of the host running the Slurm CLI, so Start=/End= filters have to be expressed in it
// too. Resolving it costs an SSH round trip and it does not change during a run, so callers that
// query many nodes against the same CLI host resolve it once and pass it to GetRecentDrainEventsVia.
func (sm *Module) NodeTimeZone(ctx workflow.Context, node *noderegistry.DatacenterNode) (*time.Location, error) {
	logger := workflow.GetLogger(ctx)
	res, err := sm.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  node.DatacenterNodeID,
		Command: "timedatectl",
		Args:    []string{"show", "--property=Timezone"},
	})
	if err != nil {
		logger.Error("failed to get time zone", "error", err, "node_id", node.DatacenterNodeID)
		return nil, fmt.Errorf("failed to get time zone on %s: %w", node.DatacenterNodeID, err)
	}
	if res.ExitCode != 0 {
		logger.Error("failed to get time zone", "exit_code", res.ExitCode, "stderr", res.Stderr, "node_id", node.DatacenterNodeID)
		return nil, fmt.Errorf("failed to get time zone on %s: exit code %d: %s", node.DatacenterNodeID, res.ExitCode, res.Stderr)
	}
	// timedatectl prints "Timezone=<zone>". Splitting and indexing [1] panics when it prints
	// anything else, which is a worse failure than the error every other path here returns.
	_, zoneName, found := strings.Cut(strings.TrimSpace(res.Stdout), "=")
	if !found {
		logger.Error("failed to parse time zone", "stdout", res.Stdout, "node_id", node.DatacenterNodeID)
		return nil, fmt.Errorf("failed to parse time zone from %q on %s: no separator", res.Stdout, node.DatacenterNodeID)
	}
	timeZone, err := time.LoadLocation(zoneName)
	if err != nil {
		logger.Error("failed to load time zone", "error", err, "stdout", res.Stdout, "node_id", node.DatacenterNodeID)
		return nil, fmt.Errorf("failed to load time zone from %q on %s: %w", res.Stdout, node.DatacenterNodeID, err)
	}
	return timeZone, nil
}

// GetRecentDrainEvents uses `sacctmgr show Event` to return a list of recent drain events for a given node.
// The events are sorted by start time in descending order. Will find all drain events for the last 3 days.
// If limit is less than or equal to 0, it will default to the 20 most recent events.
//
// If end is not provided, it will default to the current time.
// If start is not provided, it will only return a drain event if it has not ended yet.
// See sacctmgr show Event for more details: https://slurm.schedmd.com/sacctmgr.html#SECTION_SPECIFICATIONS-FOR-EVENTS
func (sm *Module) GetRecentDrainEvents(ctx workflow.Context, nodeID string, start time.Time, end time.Time, limit int) ([]*DrainEvent, error) {
	availableNode, err := sm.GetScontrolNode(ctx, false)
	if err != nil {
		return nil, fmt.Errorf("failed to get scontrol node: %w", err)
	}
	timeZone, err := sm.NodeTimeZone(ctx, availableNode)
	if err != nil {
		return nil, err
	}

	return sm.GetRecentDrainEventsVia(ctx, availableNode, timeZone, nodeID, start, end, limit)
}

// GetRecentDrainEventsVia is GetRecentDrainEvents against an already-resolved CLI host and time
// zone. The sacctmgr query and its arguments are identical; only the two setup round trips are
// skipped. Resolve availableNode once per run with GetScontrolNode and timeZone with NodeTimeZone,
// then reuse both across nodes.
func (sm *Module) GetRecentDrainEventsVia(ctx workflow.Context, availableNode *noderegistry.DatacenterNode, timeZone *time.Location, nodeID string, start time.Time, end time.Time, limit int) ([]*DrainEvent, error) {
	if availableNode == nil || timeZone == nil {
		return nil, fmt.Errorf("drain event lookup for %s requires a resolved scontrol node and time zone", nodeID)
	}
	timeFormat := "2006-01-02T15:04:05"

	format := "Cluster,NodeName,TimeStart,TimeEnd,State,Reason,User"
	args := []string{"--parsable2", "--noheader", "format=" + format, command.ShellQuote("Node=" + nodeID), "State=DRAIN"}
	if !start.IsZero() {
		args = append(args, "Start="+start.In(timeZone).Format(timeFormat))
	}
	if !end.IsZero() {
		args = append(args, "End="+end.In(timeZone).Format(timeFormat))
	}

	if limit <= 0 {
		limit = 20 // Default to the 20 most recent events
	}

	res, err := sm.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  availableNode.DatacenterNodeID,
		Command: "sacctmgr show Event where",
		Args:    args,
	})
	if err != nil || res.ExitCode != 0 {
		return nil, fmt.Errorf("failed to execute command to get recent drain events: %w", err)
	}

	// Parse the output into a list of DrainEvent objects
	// Example output:
	// Cluster|NodeName|TimeStart|TimeEnd|State|Reason|User <-- header line omitted with --noheader argument
	// example-cluster-v1|nvl72D008-T03|2025-11-14T12:52:43|2025-11-14T13:01:22|DRAIN|[HC] SEND_TO_PROVIDER (S6r9ZLlz) hw_drv_gpu_nvlink_active: found 'inActive': 1 times not 0 times; hw_drv_gpu_nvlink_error_counters: expected 18 lanes but found 0 for a GPU; hw_drv_gpu_nvlink_bandwidth_count_speed: expected bandwidth of|slurm(450)
	reader := csv.NewReader(strings.NewReader(res.Stdout))
	reader.Comma = '|'
	records, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("failed to read sacctmgr show Event output: %w", err)
	}

	events := []*DrainEvent{}
	for _, record := range records {
		startTime, err := time.ParseInLocation(timeFormat, record[2], timeZone)
		if err != nil {
			return nil, fmt.Errorf("failed to parse start time: %w", err)
		}

		endTime := time.Time{}
		if record[3] != "Unknown" {
			endTime, err = time.ParseInLocation(timeFormat, record[3], timeZone)
			if err != nil {
				return nil, fmt.Errorf("failed to parse end time: %w", err)
			}
		}
		events = append(events, &DrainEvent{
			NodeID:    nodeID,
			StartTime: startTime,
			EndTime:   endTime,
			Reason:    record[5],
			User:      record[6],
		})
	}

	// Sort the events by start time in descending order
	sort.Slice(events, func(i, j int) bool {
		return events[i].StartTime.After(events[j].StartTime)
	})

	// Return the first limit events
	return events[:min(limit, len(events))], nil
}

// getAvailableSlurmNode returns an arbitrary node that is in ALLOCATED or IDLE state.
// NOTE[ichiles]: right now we try to pick CPU nodes a decent amount, but the retries in callers fix it
func (sm *Module) getAvailableSlurmNode(ctx workflow.Context, waitForSync bool) (*Node, error) {
	// the old code will crash any workflow that calls this > ~80 times
	// it is OK to leave for now for PDX and DFW replay purposes, those workflows are
	// unlikely to call this (only via slurm v2 functions) that many times
	if workflow.GetVersion(ctx, "slurm_GetAvailableNode", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return sm.getAvailableNodeLegacyDoNotUse(ctx)
	}

	if waitForSync && workflow.GetVersion(ctx, "slurm_ForceSyncBeforeGettingNode", workflow.DefaultVersion, 2) == 2 {
		err := sm.WaitForSlurmUpdates(ctx, 1)
		if err != nil {
			return nil, fmt.Errorf("failed to wait for slurm updates: %w", err)
		}
	}

	var allowedReservations []string
	if sm.filterAvailableNodesByReservation {
		allowedReservations = []string{}
		if sm.allowedReservationsForAvailableNodes != nil {
			allowedReservations = sm.allowedReservationsForAvailableNodes
		}
	}

	nodeFilters := NodeFilters{
		ExcludeStaleNodes:     true,
		ExactStatesFilter:     []string{"ALLOCATED", "IDLE"},
		ExactClusterIDsFilter: []string{sm.GetClusterID()},
		AllowedReservations:   allowedReservations,
		RandomOrder:           true,
	}

	nodeResult, err := sm.getNodesWithPaginationFn(ctx, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{
			Page:     1,
			PageSize: 1,
		},
		NodeFilters: nodeFilters,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}

	if len(nodeResult.Nodes.Nodes) == 0 {
		return nil, errors.New("no available node found")
	}

	return nodeResult.Nodes.Nodes[0], nil
}

func (sm *Module) getAvailableNodeLegacyDoNotUse(ctx workflow.Context) (*Node, error) {
	page := 1
	pageSize := 4096
	total := pageSize

	nodeFilters := NodeFilters{
		ExcludeStaleNodes:     true,
		ExactStatesFilter:     []string{"ALLOCATED", "IDLE"},
		ExactClusterIDsFilter: []string{sm.GetClusterID()},
	}

	availableNodes := []*Node{}

	for cursor := 0; cursor < total; cursor += pageSize {
		page = cursor/pageSize + 1 // Page is 1-based
		nodes, err := sm.GetNodes(ctx, PaginationArgs{
			Page:     page,
			PageSize: pageSize,
		}, nodeFilters, true)
		if err != nil {
			return nil, fmt.Errorf("failed to get nodes from slurm table (cursor: %d, page: %d): %w", cursor, page, err)
		}
		total = nodes.Total
		availableNodes = append(availableNodes, nodes.Nodes...)
	}

	if len(availableNodes) == 0 {
		return nil, fmt.Errorf("no available nodes found")
	}

	encodedRandom := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return rand.Intn(len(availableNodes))
	})

	var random int
	err := encodedRandom.Get(&random)
	if err != nil {
		return nil, fmt.Errorf("failed to get random number from side effect: %w", err)
	}

	return availableNodes[random], nil
}

// GetAvailableDatacenterNode returns a datacenter (i.e. noderegistry) node that is available to be used.
// TODO: This functions currently implements a rudamentary retry mechanism to attempt to get a working command host
// for executing slurm commands. This was implemented as a stopgap to address an ongoing operational issue. A more robust
// implementation is currently in progress: the scheduler API migration
func (sm *Module) GetAvailableDatacenterNode(ctx workflow.Context, waitForSync bool) (*noderegistry.DatacenterNode, error) {
	maxAttempts := 10
	wfVersion := workflow.GetVersion(ctx, "get_available_datacenter_node", workflow.DefaultVersion, 2)
	for attempts := 0; attempts < maxAttempts; attempts++ {
		// NOTE(@mvernikovskiy): these sleeps aren't actually needed. The purpose of having multiple attempts is to try again if failing to retrieve
		// a working node from the noderegistry. Sleeping, in most cases, does literally nothing since the noderegistry will not update
		// in the time of the sleep. They make this function run unnecisariily wrong and make it harder to test.
		// We are keeping this only for replay compatibility reasons.
		// Only reachable if we encountered an error. If we encounter an error, We'll retry up to `maxAttempts` times, with a 1 minute delay between attempts.
		if attempts > 0 && wfVersion == workflow.DefaultVersion {
			err := workflow.Sleep(ctx, 1*time.Minute)
			if err != nil {
				return nil, fmt.Errorf("failed to sleep after failing to get datacenter node: %w", err)
			}
		}
		// Only wait for sync on the first attempt. Otherwise, this command can take up to 10 * syncinterval amount of time to run,
		// but it doesnt benefit from that amount of syncing.
		availableNode, err := sm.getAvailableSlurmNode(ctx, waitForSync && (attempts == 0))
		if err != nil {
			return nil, fmt.Errorf("failed to get available node: %w", err)
		}

		datacenterNode, err := sm.noderegistry.GetNodeBySystemNodeID(ctx, availableNode.ClusterID, "slurm", availableNode.NodeID)
		if err != nil {
			continue
		}

		if wfVersion != workflow.DefaultVersion {
			// Check if we can call the node, and if scontrol exists on this node
			res, err := sm.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
				NodeID:  datacenterNode.DatacenterNodeID,
				Command: "which",
				Args:    []string{"scontrol"},
			})
			if err != nil || res.ExitCode != 0 {
				continue
			}
		}

		if wfVersion > 1 {
			// Record success metric
			sm.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
				CounterName:    MetricSlurmGetAvailableDatacenterNodeSuccessTotal,
				IncrementValue: 1,
				AttributeValues: map[string]string{
					"cluster_id": sm.GetClusterID(),
				},
			})

			// Record attempts histogram
			sm.metrics.RecordFloatHistogramFromWorkflow(ctx, metrics.RecordFloatHistogramArgs{
				HistogramName: MetricSlurmGetAvailableDatacenterNodeAttempts,
				Value:         float64(attempts + 1), // +1 because attempts is 0-indexed
				AttributeValues: map[string]string{
					"cluster_id": sm.GetClusterID(),
				},
			})
		}

		return datacenterNode, nil
	}

	if wfVersion > 1 {
		// Record failure metric
		sm.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
			CounterName:    MetricSlurmGetAvailableDatacenterNodeFailureTotal,
			IncrementValue: 1,
			AttributeValues: map[string]string{
				"cluster_id": sm.GetClusterID(),
			},
		})

		// Record attempts histogram for failure case
		sm.metrics.RecordFloatHistogramFromWorkflow(ctx, metrics.RecordFloatHistogramArgs{
			HistogramName: MetricSlurmGetAvailableDatacenterNodeAttempts,
			Value:         float64(maxAttempts),
			AttributeValues: map[string]string{
				"cluster_id": sm.GetClusterID(),
			},
		})
	}

	return nil, fmt.Errorf("failed to get datacenter node after %d attempts", maxAttempts)
}

func (sm *Module) scontrolHostFilters() noderegistry.ListNodesWithFiltersArgs {
	return noderegistry.ListNodesWithFiltersArgs{
		ClusterIDs: []string{sm.GetClusterID()},
		SyncStatus: noderegistry.SyncStatusCurrent, // only use current nodes for scontrol logic
		Page:       1,                              // 1-based pagination
		PageSize:   10,                             // Equivalent to the old MaxNodes: 10
		Randomize:  true,                           // Use random ordering for node selection
		Tags:       []string{sm.scontrolNodeTag},
	}
}

// GetScontrolNode returns a datacenter node that has scontrol available and can be used to execute slurm commands.
// It first tries to find nodes with the scontrol tag, tests them for scontrol availability, and falls back to
// GetAvailableDatacenterNode if no suitable node is found.
func (sm *Module) GetScontrolNode(ctx workflow.Context, waitForSync bool) (*noderegistry.DatacenterNode, error) {
	wfVersion := workflow.GetVersion(ctx, "slurm_GetScontrolNode_useTargetedLogic", workflow.DefaultVersion, 2)

	// Legacy versions used feature-flag branching that has been removed.
	// Existing runs on older versions must be restarted.
	if wfVersion != 2 {
		return nil, fmt.Errorf("incompatible workflow version: legacy scontrol-node feature-flag path has been removed, workflow must be restarted")
	}

	args := sm.scontrolHostFilters()

	// Get nodes from noderegistry
	result, err := sm.noderegistry.ListNodesWithFilters(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("failed to get nodes from noderegistry: %w", err)
	}

	nodes := result.Nodes

	// If we have candidate nodes, try to find a healthy one
	if len(nodes) > 0 {
		findHealthyArgs := nodeprobe.FindHealthyNodeArgs{
			Nodes: nodes,
			CommandArgs: command.ExecuteCommandArgs{
				Command: "which",
				Args:    []string{"scontrol"},
			},
		}

		healthyResult, err := nodeprobe.FindHealthyNode(ctx, sm.command, findHealthyArgs)
		if err == nil {
			return healthyResult.Node, nil
		}
		// If FindHealthyNode failed, continue to fallback
	}

	// Fallback to GetAvailableDatacenterNode
	return sm.GetAvailableDatacenterNode(ctx, waitForSync)
}

// callScontrol executes an scontrol command on a datacenter node with retries for common errors.
// It returns the command result and error if any. The caller is responsible for checking ExitCode and handling
// command-specific error conditions.
// If any config field is a zero value (e.g. maxRetries == 0), default value will be used.
type scontrolRetryConfig struct {
	maxRetries     int
	baseRetryDelay time.Duration
	maxRetryDelay  time.Duration
}

func (sm *Module) callScontrol(
	ctx workflow.Context, availableNode *noderegistry.DatacenterNode, config scontrolRetryConfig, args ...string,
) (*command.ExecuteCommandResult, error) {
	version := workflow.GetVersion(ctx, "slurm_call_scontrol_retry_policy", workflow.DefaultVersion, 1)

	// Get defaults
	maxRetries := 5
	baseRetryDelay := 10 * time.Second
	maxRetryDelay := time.Minute

	if version == workflow.DefaultVersion {
		maxRetries = 10
		baseRetryDelay = maxRetryDelay
	}

	// Merge partial config with defaults - each parameter is optional
	if config.maxRetries == 0 {
		config.maxRetries = maxRetries
	}
	if config.baseRetryDelay == 0 {
		config.baseRetryDelay = baseRetryDelay
	}
	if config.maxRetryDelay == 0 {
		config.maxRetryDelay = maxRetryDelay
	}

	commandName, commandArgs, err := sm.scontrolCommand(ctx, args...)
	if err != nil {
		return nil, err
	}

	var lastErr error
	for attempt := range config.maxRetries {
		// Sleep before next retry
		if attempt > 0 {
			delay := config.baseRetryDelay * time.Duration(math.Pow(2, float64(attempt-1)))
			if delay > config.maxRetryDelay {
				delay = config.maxRetryDelay
			}
			if err := workflow.Sleep(ctx, delay); err != nil {
				return nil, fmt.Errorf("failed to sleep after failing running the scontrol command '%s %s': %w", commandName, strings.Join(commandArgs, " "), err)
			}
		}

		res, err := sm.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:  availableNode.DatacenterNodeID,
			Command: commandName,
			Args:    commandArgs,
		})

		errorClass, retryable := classifyRetryableScontrolError(res, version)

		// returns results if we succeded, or the error is not retryable
		if !retryable {
			return res, err
		}

		meterScontrolRetry(ctx, errorClass)

		lastErr = err
	}

	return nil, fmt.Errorf("exceeded %d retries, last error: %w", config.maxRetries, lastErr)
}

// scontrolUpdate runs scontrol update and marks nodeIDs stale again once it returns. The mark
// taken before the update is not enough: a sync can read Slurm between that mark and the update,
// and its write would clear the mark while still holding the old Slurm state. The write may have
// landed even when the command errors, so the mark follows every outcome.
func (sm *Module) scontrolUpdate(
	ctx workflow.Context, availableNode *noderegistry.DatacenterNode, nodeIDs []string, args ...string,
) (*command.ExecuteCommandResult, error) {
	res, err := sm.callScontrol(ctx, availableNode, scontrolRetryConfig{}, append([]string{"update"}, args...)...)
	if workflow.GetVersion(ctx, slurmStaleAfterUpdateVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return res, err
	}
	if _, staleErr := sm.markNodesAsStaleFn(ctx, markNodesAsStaleArgs{ClusterID: sm.GetClusterID(), NodeIDs: nodeIDs}).Get(ctx); staleErr != nil {
		return res, errors.Join(err, fmt.Errorf("failed to mark %d nodes as stale after scontrol update: %w", len(nodeIDs), staleErr))
	}
	return res, err
}

var plainScontrolArgument = regexp.MustCompile(`^[a-zA-Z0-9_@%+=:,./-]+$`)

// ErrScontrolNotStarted marks a RunScontrolUpdates failure before any command was sent, so
// the caller knows no node was touched
var ErrScontrolNotStarted = errors.New("scontrol updates not started")

// ScontrolInvocation is the scontrol command prefix a script run by RunScontrolUpdates uses
func (sm *Module) ScontrolInvocation(ctx workflow.Context) (string, error) {
	name, args, err := sm.scontrolCommand(ctx)
	if err != nil {
		return "", err
	}
	return strings.Join(append([]string{name}, args...), " "), nil
}

// RunScontrolUpdates runs a script of scontrol updates to nodeIDs on the first tagged
// scontrol host over one connection; hosts come in random order, so a caller retrying
// after a dead host draws another. A non-zero exit is a result, since the script reports
// what landed; nodeIDs are marked stale before and after because updates may land anyway
func (sm *Module) RunScontrolUpdates(
	ctx workflow.Context, nodeIDs []string, script string, timeout time.Duration,
) (*command.ExecuteCommandResult, error) {
	markStale := func() error {
		_, err := sm.markNodesAsStaleFn(ctx, markNodesAsStaleArgs{ClusterID: sm.GetClusterID(), NodeIDs: nodeIDs}).Get(ctx)
		return err
	}
	if err := markStale(); err != nil {
		return nil, fmt.Errorf("%w: failed to mark %d nodes in cluster %s as stale: %w", ErrScontrolNotStarted, len(nodeIDs), sm.GetClusterID(), err)
	}
	res, err := sm.runOnScontrolHost(ctx, script, timeout)
	if staleErr := markStale(); staleErr != nil {
		err = errors.Join(err, fmt.Errorf("failed to mark %d nodes as stale after scontrol script: %w", len(nodeIDs), staleErr))
	}
	return res, err
}

// runOnScontrolHost sends the script to the first registered scontrol host
func (sm *Module) runOnScontrolHost(ctx workflow.Context, script string, timeout time.Duration) (*command.ExecuteCommandResult, error) {
	candidates, err := sm.noderegistry.ListNodesWithFilters(ctx, sm.scontrolHostFilters())
	if err != nil {
		return nil, fmt.Errorf("%w: failed to get nodes from noderegistry: %w", ErrScontrolNotStarted, err)
	}
	if len(candidates.Nodes) == 0 {
		return nil, fmt.Errorf("%w: no scontrol host is registered for cluster %s with tag %q", ErrScontrolNotStarted, sm.GetClusterID(), sm.scontrolNodeTag)
	}
	return sm.command.ExecuteCommand(ctx, command.ExecuteCommandArgs{
		NodeID:  candidates.Nodes[0].DatacenterNodeID,
		Command: script,
		Timeout: timeout,
	})
}

func (sm *Module) scontrolCommand(ctx workflow.Context, args ...string) (string, []string, error) {
	args = slices.Clone(args)
	for i, arg := range args {
		if reason, ok := strings.CutPrefix(arg, "reason="); ok {
			// Command capture and simulation expect the reason key outside the quotes.
			args[i] = fmt.Sprintf("reason=\"%s\"", escapeForShellDoubleQuotes(reason))
		} else if !plainScontrolArgument.MatchString(arg) {
			args[i] = command.ShellQuote(arg)
		}
	}

	version := workflow.GetVersion(ctx, "slurm_call_scontrol_use_sudo", workflow.DefaultVersion, 1)
	if version == workflow.DefaultVersion {
		return "sudo", append([]string{"$(which scontrol)"}, args...), nil
	}

	var useSudo bool
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return sm.useSudo
	}).Get(&useSudo); err != nil {
		return "", nil, fmt.Errorf("failed to get use_sudo from SideEffect: %w", err)
	}
	if useSudo {
		return "sudo", append([]string{"$(which scontrol)"}, args...), nil
	}

	return "$(which scontrol)", append([]string(nil), args...), nil
}

func classifyRetryableScontrolError(res *command.ExecuteCommandResult, version workflow.Version) (string, bool) {
	if res == nil || res.ExitCode == 0 {
		return "none", false
	}

	stderr := strings.ToLower(res.Stderr)
	if strings.Contains(stderr, "zero bytes were transmitted") {
		return "zero_bytes", true
	}

	// Legacy workflows only retried zero-bytes.
	if version == workflow.DefaultVersion {
		return "other", false
	}

	switch {
	case strings.Contains(stderr, "socket timed out on send/recv operation"):
		return "socket_timeout", true
	case strings.Contains(stderr, "slurm backup controller in standby mode"):
		return "backup_standby", true
	case strings.Contains(stderr, "connection reset by peer"):
		return "conn_reset", true
	default:
		return "other", false
	}
}
