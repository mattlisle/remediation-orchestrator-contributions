// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package domains

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	topo "github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	defaultPerformTimeout = 10 * time.Minute
	performRetryBaseDelay = 5 * time.Second
	performRetryMaxDelay  = 2 * time.Minute
)

// PerformResult is the Starlark-exposed result type for domains.perform().
type PerformResult struct {
	Succeeded []string
	Failed    []string
}

func (r *PerformResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"succeeded": scriptrt.MakeStarValue("Hostnames where the function succeeded.", r.Succeeded),
		"failed":    scriptrt.MakeStarValue("Hostnames where the function failed.", r.Failed),
	}
}

type TopologyProvider interface {
	GetHostnamesInDomain(ctx context.Context, clusterID, hostname string) ([]string, error)
	GetTopologyHierarchyCtx(ctx context.Context) (*topo.Hierarchy, error)
}

// JoinCoordinatorFunc joins a workflow coordinator, blocking until all expected members have acked and proceed is signaled.
type JoinCoordinatorFunc func(ctx workflow.Context, coordinatorWorkflowID string, expectedAcks int, memberKey, coordinatorScriptName, coordinatorFunctionName string, ackTimeout, proceedTimeout time.Duration) (*core.CoordinatorProceedSignal, error)

// DomainResult is the Starlark-exposed result type for domains.get().
type DomainResult struct {
	Name     string
	State    string
	Metadata map[string]any
}

// RackResult keeps Rack membership together so workflows do not need to read
// topology repeatedly while building launch cohorts.
type RackResult struct {
	DomainName string
	Name       string
	Hostnames  []string
}

func (r *RackResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"domain_name": scriptrt.MakeStarValue("Parent domain name.", r.DomainName),
		"name":        scriptrt.MakeStarValue("Rack name.", r.Name),
		"hostnames":   scriptrt.MakeStarValue("Hostnames contained in the rack.", r.Hostnames),
	}
}

func (r *DomainResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":     scriptrt.MakeStarValue("Domain name.", r.Name),
		"state":    scriptrt.MakeStarValue("Current domain state (e.g., 'healthy', 'draining').", r.State),
		"metadata": scriptrt.MakeStarValue("Metadata for the domain (e.g., {'reason': 'NVSwitch failure', 'ticket': 'ABC-123'}).", r.Metadata),
	}
}

// JoinCoordinatorResult is the Starlark-exposed result for join_domain_coordinator.
type JoinCoordinatorResult struct {
	AckedCount int
	TimedOut   bool
}

func (r *JoinCoordinatorResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"acked_count": scriptrt.MakeStarValue("Number of members that ACKed before proceed.", r.AckedCount),
		"timed_out":   scriptrt.MakeStarValue("True if the coordinator or member timed out.", r.TimedOut),
	}
}

type Module struct {
	topology        TopologyProvider
	clusterID       func() string
	joinCoordinator JoinCoordinatorFunc
	pool            *pgxpool.Pool

	getNodesInDomainFn        temporalutil.ExecuteActivityFunc[getNodesArgs, getNodesResult]
	getRacksInDomainFn        temporalutil.ExecuteActivityFunc[getRacksArgs, getRacksResult]
	cancelWorkflowsForNodesFn temporalutil.ExecuteActivityFunc[cancelWorkflowsArgs, cancelWorkflowsResult]
	getDomainFn               temporalutil.ExecuteActivityFunc[getDomainArgs, getDomainResult]
	setDomainFn               temporalutil.ExecuteActivityFunc[setDomainArgs, setDomainResult]
	listDomainsFn             temporalutil.ExecuteActivityFunc[listDomainsArgs, listDomainsResult]
}

func NewModule(
	topology TopologyProvider,
	clusterIDFn func() string,
	w worker.Worker,
	joinCoordinator JoinCoordinatorFunc,
	pool *pgxpool.Pool,
) (*Module, error) {
	if topology == nil {
		return nil, nil
	}

	a := &activities{topology: topology, pool: pool}
	m := &Module{
		topology:        topology,
		clusterID:       clusterIDFn,
		joinCoordinator: joinCoordinator,
		pool:            pool,
	}

	m.getNodesInDomainFn = temporalutil.RegisterActivity(
		w, "domains", "get_nodes",
		a.getNodesInDomain,
		temporalutil.Timeout{
			StartToClose:    30 * time.Second,
			ScheduleToClose: 5 * time.Minute,
		},
	)

	m.getRacksInDomainFn = temporalutil.RegisterActivity(
		w, "domains", "get_racks",
		a.getRacksInDomain,
		temporalutil.Timeout{
			StartToClose:    30 * time.Second,
			ScheduleToClose: 5 * time.Minute,
		},
	)

	m.cancelWorkflowsForNodesFn = temporalutil.RegisterActivity(
		w, "domains", "cancel_workflows",
		a.cancelWorkflowsForNodes,
		temporalutil.Timeout{
			StartToClose:     20 * time.Minute,
			HeartbeatTimeout: 30 * time.Second,
		},
	)

	m.getDomainFn = temporalutil.RegisterActivity(
		w, "domains", "get_domain",
		a.getDomain,
		temporalutil.Timeout{
			StartToClose:    15 * time.Second,
			ScheduleToClose: 2 * time.Minute,
		},
	)

	m.setDomainFn = temporalutil.RegisterActivity(
		w, "domains", "set_domain",
		a.setDomain,
		temporalutil.Timeout{
			StartToClose:    15 * time.Second,
			ScheduleToClose: 2 * time.Minute,
		},
	)

	m.listDomainsFn = temporalutil.RegisterActivity(
		w, "domains", "list_domains",
		a.listDomains,
		temporalutil.Timeout{
			StartToClose:    15 * time.Second,
			ScheduleToClose: 2 * time.Minute,
		},
	)

	return m, nil
}

func (m *Module) Doc() string {
	return "Domain-level operations for managing groups of nodes that share infrastructure (e.g., NVSwitch domains)."
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("Result of performing an operation across a domain", &PerformResult{}),
		scriptrt.MakeStarType("Result of joining a domain coordinator", &JoinCoordinatorResult{}),
		scriptrt.MakeStarType("Persisted domain row (state + metadata)", &DomainResult{}),
		scriptrt.MakeStarType("Rack topology scope and its node membership", &RackResult{}),
	}
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"get_racks": scriptrt.MakeStarFn(
			"Get the racks and their node membership within a domain from one topology snapshot.",
			[]scriptrt.Param{
				{Name: "domain_name", Doc: "Domain whose direct Rack children should be returned."},
			},
			[]scriptrt.Return{
				{Name: "racks", Doc: "RackResult values sorted by Rack name."},
			},
			func(ctx workflow.Context, domainName string) ([]*RackResult, error) {
				result, err := m.getRacksInDomainFn(ctx, getRacksArgs{DomainName: domainName}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get racks in domain %q: %w", domainName, err)
				}
				return result.Racks, nil
			},
		),
		"get_nodes": scriptrt.MakeStarFn(
			"Get all node hostnames in the same domain as the given hostname.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "Any hostname in the target domain."},
			},
			[]scriptrt.Return{
				{Name: "hostnames", Doc: "List of all hostnames in the domain."},
			},
			func(ctx workflow.Context, hostname string) ([]string, error) {
				clusterID, err := m.resolveClusterID(ctx)
				if err != nil {
					return nil, err
				}
				result, err := m.getNodesInDomainFn(ctx, getNodesArgs{
					ClusterID: clusterID,
					Hostname:  hostname,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get nodes in domain for %s: %w", hostname, err)
				}
				return result.Hostnames, nil
			},
		),

		"perform": scriptrt.MakeStarFn(
			"Apply a function to each node in a domain. "+
				"Retries failed nodes with exponential backoff until all succeed or the timeout is reached. "+
				"Returns a PerformResult with succeeded/failed lists on success. "+
				"Raises an error if the timeout is reached with nodes still failing. "+
				"Example: domains.perform(node.node_id, lambda node_id: slurm.drain_node(node_id, reason), timeout='10m')",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "Any hostname in the target domain. Used to look up which domain to operate on."},
				{Name: "fn", Doc: "Function to apply to each node in the domain. Called once per node with the node's hostname."},
				{Name: "exclude_triggering", Doc: "If true, skip the triggering hostname.", Optional: true, Default: true},
				{Name: "timeout", Doc: "Max time to retry failed nodes (e.g., '10m', '30m'). Defaults to '10m'.", Optional: true, Default: "10m"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "PerformResult with succeeded and failed hostname lists."},
			},
			func(t *starlark.Thread, hostname string, fn starlark.Callable, excludeTriggering bool, timeoutStr string) (*PerformResult, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("cannot call perform from outside temporal workflow")
				}
				timeout, err := time.ParseDuration(timeoutStr)
				if err != nil {
					return nil, fmt.Errorf("invalid timeout %q: %w", timeoutStr, err)
				}
				clusterID, err := m.resolveClusterID(ctx)
				if err != nil {
					return nil, err
				}
				return m.performOnDomain(ctx, t, clusterID, hostname, fn, excludeTriggering, timeout)
			},
		),

		"cancel_workflows": scriptrt.MakeStarFn(
			"Cancel running workflows for nodes in a domain. "+
				"Matches workflows whose ID contains the hostname as a '-'-delimited segment "+
				"(e.g., on_taint, on_cordon, on_drain workflows). "+
				"Optionally filter by script_name to cancel only workflows from a specific script. "+
				"Blocks until each workflow's cancel handler completes.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "Any hostname in the target domain."},
				{Name: "script_name", Doc: "Only cancel workflows from this script (e.g., 'breakfix.star'). If empty, cancels all matching workflows.", Optional: true, Default: ""},
				{Name: "exclude_triggering", Doc: "If true, skip cancelling the workflow for the triggering hostname.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "cancelled_count", Doc: "Number of workflows cancelled."},
			},
			func(ctx workflow.Context, hostname, scriptName string, excludeTriggering bool) (int, error) {
				clusterID, err := m.resolveClusterID(ctx)
				if err != nil {
					return 0, err
				}
				return m.cancelDomainWorkflows(ctx, clusterID, hostname, scriptName, excludeTriggering)
			},
		),

		"get": scriptrt.MakeStarFn(
			"Read a domain row (state + metadata) from the domains table. "+
				"Returns a DomainResult with name, state, and metadata. "+
				"Errors if the row does not exist.",
			[]scriptrt.Param{
				{Name: "name", Doc: "Domain name (e.g., 'nvl72D008')."},
			},
			[]scriptrt.Return{
				{Name: "domain", Doc: "DomainResult with name, state, and metadata."},
			},
			func(ctx workflow.Context, name string) (*DomainResult, error) {
				clusterID, err := m.resolveClusterID(ctx)
				if err != nil {
					return nil, err
				}
				r, err := m.getDomainFn(ctx, getDomainArgs{
					ClusterID: clusterID,
					Name:      name,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get domain %s: %w", name, err)
				}
				return &DomainResult{Name: name, State: r.State, Metadata: r.Metadata}, nil
			},
		),

		"list": scriptrt.MakeStarFn(
			"List all domain names persisted in the domains table for a cluster.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "names", Doc: "Domain names, sorted ascending."},
			},
			func(ctx workflow.Context) ([]string, error) {
				clusterID, err := m.resolveClusterID(ctx)
				if err != nil {
					return nil, err
				}
				r, err := m.listDomainsFn(ctx, listDomainsArgs{ClusterID: clusterID}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to list domains for cluster %s: %w", clusterID, err)
				}
				return r.Names, nil
			},
		),

		"set": scriptrt.MakeStarFn(
			"Upsert a domain's state and/or metadata. "+
				"An empty state leaves the existing state unchanged; an empty metadata dict leaves existing metadata unchanged. "+
				"Example: domains.set('nvl72D008', state='draining', metadata={'reason': 'NVSwitch failure'})",
			[]scriptrt.Param{
				{Name: "name", Doc: "Domain name (e.g., 'nvl72D008')."},
				{Name: "state", Doc: "New state. Valid values: " + strings.Join(slices.Sorted(maps.Keys(validDomainStates)), ", ") + ". Empty string leaves it unchanged.", Optional: true, Default: ""},
				{Name: "metadata", Doc: "Metadata dict. Empty dict leaves existing metadata unchanged.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "ok", Doc: "True on success."},
			},
			func(ctx workflow.Context, name, state string, metadata map[string]any) (bool, error) {
				clusterID, err := m.resolveClusterID(ctx)
				if err != nil {
					return false, err
				}
				if _, err = m.setDomainFn(ctx, setDomainArgs{
					ClusterID: clusterID,
					Name:      name,
					State:     state,
					Metadata:  metadata,
				}).Get(ctx); err != nil {
					return false, fmt.Errorf("failed to set domain %s: %w", name, err)
				}
				return true, nil
			},
		),

		"join_domain_coordinator": scriptrt.MakeStarFn(
			"Join the workflow coordinator for a domain at fixed id domain-coordinator-{domain_key}: the first member starts that "+
				"coordinator if needed, every member sends an ACK, then each blocks until the coordinator signals proceed.",
			[]scriptrt.Param{
				{Name: "domain_key", Doc: "Domain identifier; same for all members. Workflow id is domain-coordinator-{domain_key}."},
				{Name: "expected_acks", Doc: "Members that must ACK (e.g. len(domains.get_nodes(h)))."},
				{Name: "member_key", Doc: "Dedupe key, usually hostname. Empty uses this workflow run id.", Optional: true, Default: ""},
				{Name: "coordinator_script_name", Doc: "Script that defines the coordinator-side Starlark function (e.g. breakfix.star). Empty disables coordinator Starlark.", Optional: true, Default: ""},
				{Name: "coordinator_function_name", Doc: "Top-level function run on the coordinator; Args doc must use the Remediation Orchestrator argument format ``name: dict[string:any], ...`` (not ``name (type):``). Empty disables.", Optional: true, Default: ""},
				{Name: "ack_timeout", Doc: "Max time the coordinator waits for ACKs (e.g. '2h'). Defaults to '' (wait forever). On timeout it proceeds with whoever acked.", Optional: true, Default: ""},
				{Name: "proceed_timeout", Doc: "Max time this member waits for the coordinator's proceed signal (e.g. '4h'). Defaults to '' (wait forever). On timeout this member proceeds without it.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "JoinCoordinatorResult with acked_count and timed_out."},
			},
			m.joinDomainCoordinator,
		),
	}
}

func (m *Module) joinDomainCoordinator(ctx workflow.Context, domainKey string, expectedAcks int, memberKey, coordinatorScriptName, coordinatorFunctionName, ackTimeoutStr, proceedTimeoutStr string) (*JoinCoordinatorResult, error) {
	if m.joinCoordinator == nil {
		return nil, fmt.Errorf("join_domain_coordinator is unavailable")
	}
	if memberKey == "" {
		memberKey = workflow.GetInfo(ctx).WorkflowExecution.ID
	}
	ackTimeout, err := parseOptionalDuration(ackTimeoutStr)
	if err != nil {
		return nil, fmt.Errorf("invalid ack_timeout %q: %w", ackTimeoutStr, err)
	}
	proceedTimeout, err := parseOptionalDuration(proceedTimeoutStr)
	if err != nil {
		return nil, fmt.Errorf("invalid proceed_timeout %q: %w", proceedTimeoutStr, err)
	}
	sig, err := m.joinCoordinator(ctx, fmt.Sprintf("domain-coordinator-%s", domainKey), expectedAcks, memberKey, coordinatorScriptName, coordinatorFunctionName, ackTimeout, proceedTimeout)
	if err != nil {
		return nil, err
	}
	return &JoinCoordinatorResult{AckedCount: sig.AckedCount, TimedOut: sig.TimedOut}, nil
}

func parseOptionalDuration(s string) (time.Duration, error) {
	if s == "" {
		return 0, nil
	}
	return time.ParseDuration(s)
}

func (m *Module) resolveClusterID(ctx workflow.Context) (string, error) {
	if m.clusterID == nil {
		return "", fmt.Errorf("cluster_id is required: the configured topology provider does not support auto-resolving a cluster ID")
	}
	var clusterID string
	_ = workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return m.clusterID()
	}).Get(&clusterID)
	return clusterID, nil
}

func (m *Module) performOnDomain(ctx workflow.Context, t *starlark.Thread, clusterID, hostname string, fn starlark.Callable, excludeTriggering bool, timeout time.Duration) (*PerformResult, error) {
	logger := workflow.GetLogger(ctx)

	result, err := m.getNodesInDomainFn(ctx, getNodesArgs{
		ClusterID: clusterID,
		Hostname:  hostname,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get nodes in domain for %s: %w", hostname, err)
	}

	var targets []string
	for _, nodeID := range result.Hostnames {
		if excludeTriggering && nodeID == hostname {
			continue
		}
		targets = append(targets, nodeID)
	}
	total := len(targets)

	logger.Info("Performing operation on domain",
		"triggering_hostname", hostname,
		"total", total,
		"fn", fn.Name(),
		"exclude_triggering", excludeTriggering,
		"timeout", timeout,
	)

	deadline := workflow.Now(ctx).Add(timeout)
	var succeeded []string
	failed := attemptOnNodes(t, fn, targets)
	for _, nodeID := range targets {
		if !containsStr(failed, nodeID) {
			succeeded = append(succeeded, nodeID)
		}
	}

	delay := performRetryBaseDelay
	for len(failed) > 0 && workflow.Now(ctx).Before(deadline) {
		logger.Info("Retrying failed domain nodes",
			"failed_count", len(failed),
			"failed_nodes", strings.Join(failed, ", "),
			"delay", delay,
		)

		if err := workflow.Sleep(ctx, delay); err != nil {
			return nil, fmt.Errorf("interrupted while waiting to retry: %w", err)
		}

		stillFailed := attemptOnNodes(t, fn, failed)
		for _, nodeID := range failed {
			if !containsStr(stillFailed, nodeID) {
				succeeded = append(succeeded, nodeID)
			}
		}
		failed = stillFailed

		delay = delay * 2
		if delay > performRetryMaxDelay {
			delay = performRetryMaxDelay
		}
	}

	logger.Info("Domain operation complete",
		"triggering_hostname", hostname,
		"total", total,
		"succeeded", len(succeeded),
		"failed", len(failed),
	)

	return &PerformResult{Succeeded: succeeded, Failed: failed}, nil
}

func attemptOnNodes(t *starlark.Thread, fn starlark.Callable, nodes []string) []string {
	var failed []string
	for _, nodeID := range nodes {
		args := starlark.Tuple{starlark.String(nodeID)}
		if _, err := starlark.Call(t, fn, args, nil); err != nil {
			failed = append(failed, nodeID)
		}
	}
	return failed
}

func containsStr(slice []string, s string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}

func (m *Module) cancelDomainWorkflows(ctx workflow.Context, clusterID, hostname, scriptName string, excludeTriggering bool) (int, error) {
	logger := workflow.GetLogger(ctx)

	result, err := m.getNodesInDomainFn(ctx, getNodesArgs{
		ClusterID: clusterID,
		Hostname:  hostname,
	}).Get(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get nodes in domain for %s: %w", hostname, err)
	}

	excludeHostname := ""
	if excludeTriggering {
		excludeHostname = hostname
	}

	logger.Info("Cancelling domain workflows",
		"triggering_hostname", hostname,
		"domain_size", len(result.Hostnames),
		"script_name", scriptName,
		"exclude_triggering", excludeTriggering,
	)

	cancelResult, err := m.cancelWorkflowsForNodesFn(ctx, cancelWorkflowsArgs{
		ClusterID:         clusterID,
		Hostnames:         result.Hostnames,
		ScriptName:        scriptName,
		ExcludeTriggering: excludeHostname,
	}).Get(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to cancel workflows for domain: %w", err)
	}

	logger.Info("Cancelled domain workflows", "cancelled_count", cancelResult.CancelledCount)
	return cancelResult.CancelledCount, nil
}

type activities struct {
	topology TopologyProvider
	pool     *pgxpool.Pool
}

type (
	getNodesArgs struct {
		ClusterID string
		Hostname  string
	}
	getNodesResult struct {
		Hostnames []string
	}
	getRacksArgs struct {
		DomainName string
	}
	getRacksResult struct {
		Racks []*RackResult
	}
)

func (a *activities) getRacksInDomain(ctx context.Context, args getRacksArgs) (*getRacksResult, error) {
	if args.DomainName == "" {
		return nil, temporal.NewNonRetryableApplicationError(
			"domain name is required",
			"InvalidArgument",
			nil,
		)
	}
	if a.topology == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"topology provider is unavailable",
			"MissingDependency",
			nil,
		)
	}

	hierarchy, err := a.topology.GetTopologyHierarchyCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get topology hierarchy: %w", err)
	}
	if hierarchy == nil || hierarchy.Root() == nil {
		return nil, fmt.Errorf("topology provider returned no hierarchy")
	}

	domain := hierarchy.Root().Child(topo.ScopeTypeDomain, args.DomainName)
	if domain == nil {
		return nil, fmt.Errorf("domain %q is not present in the topology hierarchy", args.DomainName)
	}

	rackScopes := domain.ChildrenOfType(topo.ScopeTypeRack)
	racks := make([]*RackResult, 0, len(rackScopes))
	for _, rack := range rackScopes {
		racks = append(racks, &RackResult{
			DomainName: args.DomainName,
			Name:       rack.Name,
			Hostnames:  rack.DescendantNodeNames(),
		})
	}
	return &getRacksResult{Racks: racks}, nil
}

func (a *activities) getNodesInDomain(ctx context.Context, args getNodesArgs) (*getNodesResult, error) {
	hostnames, err := a.topology.GetHostnamesInDomain(ctx, args.ClusterID, args.Hostname)
	if err != nil {
		if strings.Contains(err.Error(), "did not match any topology block") {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("hostname %s not in topology for cluster %s", args.Hostname, args.ClusterID),
				"HostnameNotInTopology", err)
		}
		return nil, fmt.Errorf("failed to get hostnames in domain for %s: %w", args.Hostname, err)
	}
	return &getNodesResult{Hostnames: hostnames}, nil
}

type (
	cancelWorkflowsArgs struct {
		ClusterID         string
		Hostnames         []string
		ScriptName        string
		ExcludeTriggering string
	}
	cancelWorkflowsResult struct {
		CancelledCount int
	}
)

func (a *activities) cancelWorkflowsForNodes(ctx context.Context, args cancelWorkflowsArgs) (*cancelWorkflowsResult, error) {
	tc := activity.GetClient(ctx)
	logger := activity.GetLogger(ctx)
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	hostnamesToCancel := make(map[string]bool, len(args.Hostnames))
	for _, hostname := range args.Hostnames {
		if hostname != args.ExcludeTriggering {
			hostnamesToCancel[hostname] = true
		}
	}

	if len(hostnamesToCancel) == 0 {
		return &cancelWorkflowsResult{CancelledCount: 0}, nil
	}

	query := cancelWorkflowsVisibilityQuery(args.ScriptName, tenantUUID)

	type workflowRef struct {
		workflowID string
		runID      string
	}
	var toCancel []workflowRef
	var nextPageToken []byte

	for {
		resp, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			PageSize:      1000,
			NextPageToken: nextPageToken,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to list running workflows: %w", err)
		}

		for _, exec := range resp.Executions {
			if !shouldCancelDomainWorkflow(exec, tenantUUID, hostnamesToCancel) {
				continue
			}
			execution := exec.GetExecution()
			toCancel = append(toCancel, workflowRef{
				workflowID: execution.GetWorkflowId(),
				runID:      execution.GetRunId(),
			})
		}

		if len(resp.NextPageToken) == 0 {
			break
		}
		nextPageToken = resp.NextPageToken
	}

	cancelled := 0
	for _, wf := range toCancel {
		if err := tc.CancelWorkflow(ctx, wf.workflowID, wf.runID); err != nil {
			logger.Warn("Failed to cancel workflow", "workflow_id", wf.workflowID, "error", err)
			continue
		}
		cancelled++
	}

	// Wait for cancelled workflows to fully terminate (on_cancel handlers must complete)
	for _, wf := range toCancel {
		waitForWorkflowTermination(ctx, tc, wf.workflowID, wf.runID)
	}

	return &cancelWorkflowsResult{CancelledCount: cancelled}, nil
}

func cancelWorkflowsVisibilityQuery(scriptName string, tenantUUID uuid.UUID) string {
	query := fmt.Sprintf(
		`WorkflowType = '%s' AND ExecutionStatus = %d`,
		core.ScriptWorkflowName,
		enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	)
	if scriptName != "" {
		query += fmt.Sprintf(` AND %s STARTS_WITH '%s'`, core.SearchAttributeScriptWorkflowName, temporalutil.EscapeVisibilityValue(scriptName))
	}
	if tenantClause := core.WorkflowTenantVisibilityQueryClause(tenantUUID); tenantClause != "" {
		query += " AND " + tenantClause
	}
	return query
}

func shouldCancelDomainWorkflow(exec *workflowpb.WorkflowExecutionInfo, tenantUUID uuid.UUID, hostnamesToCancel map[string]bool) bool {
	if !core.WorkflowExecutionMatchesTenant(exec, tenantUUID) {
		return false
	}
	wfID := exec.GetExecution().GetWorkflowId()
	for hostname := range hostnamesToCancel {
		if strings.Contains(wfID, "-"+hostname+"-") || strings.HasSuffix(wfID, "-"+hostname) {
			return true
		}
	}
	return false
}

func waitForWorkflowTermination(ctx context.Context, tc client.Client, workflowID, runID string) {
	const (
		maxWait      = 2 * time.Minute
		pollInterval = 3 * time.Second
	)
	logger := activity.GetLogger(ctx)

	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		desc, err := tc.DescribeWorkflowExecution(ctx, workflowID, runID)
		if err != nil {
			logger.Warn("Failed to describe workflow while waiting for termination", "workflow_id", workflowID, "error", err)
			return
		}
		if desc.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return
		}

		activity.RecordHeartbeat(ctx, fmt.Sprintf("waiting for %s to terminate", workflowID))

		select {
		case <-ctx.Done():
			return
		case <-time.After(pollInterval):
		}
	}
	logger.Warn("Timed out waiting for workflow to terminate", "workflow_id", workflowID)
}

type (
	getDomainArgs struct {
		ClusterID string
		Name      string
	}
	getDomainResult struct {
		State    string
		Metadata map[string]any
	}
	setDomainArgs struct {
		ClusterID string
		Name      string
		State     string
		Metadata  map[string]any
	}
	setDomainResult struct{}
	listDomainsArgs struct {
		ClusterID string
	}
	listDomainsResult struct {
		Names []string
	}
)

func (a *activities) getDomain(ctx context.Context, args getDomainArgs) (*getDomainResult, error) {
	if a.pool == nil {
		return nil, fmt.Errorf("domains DB pool not configured")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	var (
		state string
		raw   []byte
	)
	err := a.pool.QueryRow(ctx,
		`SELECT COALESCE(state, ''), metadata
		 FROM domains
		 WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND name = @name`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_id":  args.ClusterID,
			"name":        args.Name,
		},
	).Scan(&state, &raw)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("domain %q not found in cluster %q", args.Name, args.ClusterID)
		}
		return nil, fmt.Errorf("failed to query domain %q: %w", args.Name, err)
	}
	md := map[string]any{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &md); err != nil {
			return nil, fmt.Errorf("failed to decode metadata for domain %q: %w", args.Name, err)
		}
	}
	return &getDomainResult{State: state, Metadata: md}, nil
}

func (a *activities) listDomains(ctx context.Context, args listDomainsArgs) (*listDomainsResult, error) {
	if a.pool == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"domains DB pool not configured",
			"DomainsPoolNotConfigured",
			nil,
		)
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	rows, err := a.pool.Query(ctx,
		`SELECT name
		 FROM domains
		 WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id
		 ORDER BY name`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_id":  args.ClusterID,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list domains for cluster %q: %w", args.ClusterID, err)
	}
	defer rows.Close()

	names, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var n string
		if scanErr := row.Scan(&n); scanErr != nil {
			return "", scanErr
		}
		return n, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to collect domain names for cluster %q: %w", args.ClusterID, err)
	}
	if names == nil {
		names = []string{}
	}
	return &listDomainsResult{Names: names}, nil
}

// validDomainStates is the canonical allowlist of operator-asserted lifecycle states.
var validDomainStates = map[string]bool{
	"healthy":       true,
	"degraded":      true,
	"draining":      true,
	"with_provider": true,
}

func (a *activities) setDomain(ctx context.Context, args setDomainArgs) (*setDomainResult, error) {
	if a.pool == nil {
		return nil, fmt.Errorf("domains DB pool not configured")
	}
	if args.State != "" && !validDomainStates[args.State] {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("invalid domain state %q for %q; valid states: %s",
				args.State, args.Name, strings.Join(slices.Sorted(maps.Keys(validDomainStates)), ", ")),
			"InvalidDomainState",
			nil,
		)
	}
	if args.Metadata == nil {
		args.Metadata = map[string]any{}
	}
	md, err := json.Marshal(args.Metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to encode metadata: %w", err)
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	_, err = a.pool.Exec(ctx, `
		INSERT INTO domains (tenant_uuid, cluster_id, name, state, metadata, updated_at)
		VALUES (@tenant_uuid, @cluster_id, @name, NULLIF(@state, ''), @metadata::jsonb, now())
		ON CONFLICT (tenant_uuid, cluster_id, name) DO UPDATE
		SET state      = COALESCE(NULLIF(@state, ''), domains.state),
		    metadata   = COALESCE(NULLIF(@metadata::jsonb, '{}'::jsonb), domains.metadata),
		    updated_at = now()`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_id":  args.ClusterID,
			"name":        args.Name,
			"state":       args.State,
			"metadata":    md,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to upsert domain %q: %w", args.Name, err)
	}
	return &setDomainResult{}, nil
}
