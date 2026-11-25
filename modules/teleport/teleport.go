// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package teleport

import (
	"context"
	"fmt"

	"github.com/gravitational/teleport/api/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const getNodesDurationMetric = "maestro_teleport_get_nodes_duration_seconds"

// Module is the Teleport module.
type Module struct {
	config  *ModuleConfig
	metrics *metrics.Module
	kg      knowledge.Graph

	getNodesFn                  temporalutil.ExecuteActivityFunc[getNodesArgs, getNodesResult]
	insertKnowledgeGraphFactsFn temporalutil.ExecuteActivityFunc[insertKnowledgeGraphFactsArgs, insertKnowledgeGraphFactsResult]
}

// NewModule creates a new Teleport module.
func NewModule(config *ModuleConfig, w worker.Worker, metricsModule *metrics.Module, kg knowledge.Graph) (*Module, error) {
	a := &activities{
		config: *config,
	}

	if err := metricsModule.DefineFloatHistogram(
		getNodesDurationMetric,
		"Duration of Teleport GetNodes API call in seconds",
		[]float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300},
	); err != nil {
		return nil, fmt.Errorf("failed to define get_nodes duration metric: %w", err)
	}

	m := &Module{
		config:  config,
		metrics: metricsModule,
		kg:      kg,
	}

	m.getNodesFn = temporalutil.RegisterActivity(w, "teleport", "get_nodes", a.getNodes, temporalutil.DefaultFastTimeout)

	if kg != nil && config.EnableKnowledgeGraphSync {
		m.insertKnowledgeGraphFactsFn = temporalutil.RegisterActivity(
			w,
			"teleport",
			"insert_knowledge_graph_facts",
			func(ctx context.Context, args insertKnowledgeGraphFactsArgs) (*insertKnowledgeGraphFactsResult, error) {
				return a.insertKnowledgeGraphFacts(ctx, kg, args)
			},
			temporalutil.DefaultFastTimeout,
		)

		// Schedule created by moduleloader via ScheduleSpecs.
		w.RegisterWorkflow(KnowledgeGraphSyncWorkflowName, m.syncKnowledgeGraphWorkflow)
	}

	return m, nil
}

// Doc returns the documentation for the module.
func (m *Module) Doc() string {
	return "This module lists the nodes registered in a Teleport cluster.\n\n" +
		"When knowledge graph sync is enabled, each sync treats the discovered nodes as the " +
		"complete set of Teleport facts for the tenant. Nodes that are no longer discovered, " +
		"including every node when discovery returns none, are closed and remain queryable " +
		"as history. Facts from other systems and other tenants are not changed. " +
		"The sync runs every 5 minutes."
}

// StarTypes returns the Starlark types exposed by this module.
func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A Teleport node.", &Node{}),
	}
}

// ToStarDict returns the Starlark dictionary for this module.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"get_nodes": scriptrt.MakeStarFn(
			"Get the Teleport nodes that match an optional search keyword and labels. Returns a list of teleport.Node objects.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "Case-insensitive search keyword, not an exact hostname filter. Teleport returns every node whose name, hostname, address, public address, label key or value, or command label contains it; compare node.hostname for an exact match.", Optional: true, Default: ""},
				{Name: "labels", Doc: "Label filters as a dict (e.g., {'cluster': 'cluster01'}). Merged with module-configured labels, which win on conflicting keys.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "A list of teleport.Node objects."},
			},
			m.GetNodes,
		),
	}
}

// GetAuthClient is a wrapper around the ModuleConfig.GetAuthClient method.
// This is useful for calling the GetAuthClient method from other modules that need to use the Teleport auth client.
// Close() the client when you are done with it.
func (m *Module) GetAuthClient(ctx context.Context) (*client.Client, error) {
	return m.config.GetAuthClient(ctx)
}

// Node represents a Teleport node.
type Node struct {
	// Name is the Teleport resource name (e.g., "c5ca0423-eacf-4cc4-ac35-a1039024f299").
	Name string `json:"name"`
	// Hostname is the server hostname from resource details.
	Hostname string `json:"hostname"`
	// FriendlyName is the friendly name from resource details.
	FriendlyName string `json:"friendly_name"`
	// Labels contains all labels on the node.
	Labels map[string]string `json:"labels"`
}

// Attrs returns the Starlark attributes for a Node.
func (n *Node) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":          scriptrt.MakeStarValue("The Teleport resource name.", n.Name),
		"hostname":      scriptrt.MakeStarValue("The server hostname.", n.Hostname),
		"friendly_name": scriptrt.MakeStarValue("The friendly name of the server.", n.FriendlyName),
		"labels":        scriptrt.MakeStarValue("All labels on the node.", n.Labels),
	}
}

// GetNodes gets all Teleport nodes matching the hostname and label filters.
// Module-configured labels are merged into the query by the activity.
func (m *Module) GetNodes(ctx workflow.Context, hostname string, labels map[string]string) ([]*Node, error) {
	if labels == nil {
		labels = make(map[string]string)
	}

	start := workflow.Now(ctx)

	// Paginate through all results at the workflow layer
	allNodes := make([]*Node, 0)
	var startKey string
	for {
		result, err := m.getNodesFn(ctx, getNodesArgs{
			Hostname: hostname,
			Labels:   labels,
			StartKey: startKey,
		}).Get(ctx)
		if err != nil {
			m.recordGetNodesDuration(ctx, workflow.Now(ctx).Sub(start).Seconds(), false)
			return nil, fmt.Errorf("failed to get teleport nodes: %w", err)
		}

		allNodes = append(allNodes, result.Nodes...)

		// Check if there are more pages
		if result.NextKey == "" {
			break
		}
		startKey = result.NextKey
	}

	m.recordGetNodesDuration(ctx, workflow.Now(ctx).Sub(start).Seconds(), true)
	return allNodes, nil
}

func (m *Module) recordGetNodesDuration(ctx workflow.Context, durationSeconds float64, success bool) {
	m.metrics.RecordFloatHistogramFromWorkflow(ctx, metrics.RecordFloatHistogramArgs{
		HistogramName: getNodesDurationMetric,
		Value:         durationSeconds,
		AttributeValues: map[string]string{
			"success":       fmt.Sprintf("%t", success),
			"proxy_address": m.config.ProxyAddress,
		},
	})
}
