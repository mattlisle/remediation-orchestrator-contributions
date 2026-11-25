// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package syncnoderegistry

import (
	"fmt"
	"regexp"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nautobot"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry/scriptnoderegistrypopulator"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Metric name constants
const (
	MetricNodesSyncedTotal   = "maestro_syncnoderegistry_nodes_synced_total"
	MetricSyncSuccessesTotal = "maestro_syncnoderegistry_sync_successes_total"
	MetricSyncAttemptsTotal  = "maestro_syncnoderegistry_sync_attempts_total"
)

type Module struct {
	metrics                     *metrics.Module
	cfg                         *ModuleConfig
	noderegistry                *noderegistry.Module
	collector                   NodeInventoryCollector
	populatorName               string
	scriptModule                *scriptnoderegistrypopulator.Module
	k8sModule                   *kubernetes.Module
	nautobotModule              *nautobot.Module
	compiledHostnameTagMappings map[string]*regexp.Regexp
}

// defineMetrics sets up the metrics for the syncnoderegistry module
func (m *Module) defineMetrics() error {
	if err := m.metrics.DefineIntGauge(MetricNodesSyncedTotal, "Total number of nodes synced"); err != nil {
		return fmt.Errorf("failed to define nodes_synced_total metric: %w", err)
	}

	if err := m.metrics.DefineIntCounter(MetricSyncSuccessesTotal, "Total number of successful sync operations"); err != nil {
		return fmt.Errorf("failed to define sync_successes_total metric: %w", err)
	}

	if err := m.metrics.DefineIntCounter(MetricSyncAttemptsTotal, "Total number of sync attempts"); err != nil {
		return fmt.Errorf("failed to define sync_attempts_total metric: %w", err)
	}

	return nil
}

func (m *Module) Doc() string {
	return "This module provides functionality for populating the node registry with data from various sources."
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"DEBUG_diff_populators": scriptrt.MakeStarFn(
			"Debugs the difference between the populators",
			[]scriptrt.Param{
				{Name: "base_populator", Doc: "The base populator"},
				{Name: "new_populator", Doc: "The new populator"},
				{Name: "strict", Doc: "Whether to fail on errors", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The difference between the nodes returned by the populators"},
			},
			func(ctx workflow.Context, basePopulatorName string, newPopulatorName string, strict bool) (*CollectionDiff[string], error) {
				result, err := m.debugDiffPopulators(ctx, &diffPopulatorsArgs{
					BasePopulator: basePopulatorName,
					NewPopulator:  newPopulatorName,
					Strict:        strict,
				})
				if err != nil {
					return nil, fmt.Errorf("failed to debug diff populators: %w", err)
				}
				return result.Diff, nil
			},
		),
	}
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("[DEBUG] CollectionDiff object.", &CollectionDiff[string]{}),
		scriptrt.MakeStarType("[DEBUG] ValueDiff[any] object.", &ValueDiff[string]{}),
	}
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	syncInterval, _ := time.ParseDuration(m.cfg.SyncInterval)
	return []client.ScheduleOptions{{
		ID: noderegistry.PopulateNodeRegistryScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: syncInterval}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        noderegistry.PopulateNodeRegistryScheduleID,
			Workflow:  noderegistry.PopulateNodeRegistryWorkflowType,
			TaskQueue: taskQueue,
		},
	}}
}

func (m *Module) populateNodeRegistry(ctx workflow.Context) error {
	populatorMethod := m.populatorName
	v := workflow.GetVersion(ctx, "populator_method", workflow.DefaultVersion, 2)
	switch v {
	case workflow.DefaultVersion:
		populatorMethod = m.cfg.Populator
	case 1:
		encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
			return m.cfg.Populator
		})
		if err := encoded.Get(&populatorMethod); err != nil {
			return fmt.Errorf("failed to get populator method from SideEffect: %w", err)
		}
	case 2:
		encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
			return m.populatorName
		})
		if err := encoded.Get(&populatorMethod); err != nil {
			return fmt.Errorf("failed to get populator method from SideEffect: %w", err)
		}
	}

	_, err := m.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
		CounterName:     MetricSyncAttemptsTotal,
		IncrementValue:  1,
		AttributeValues: map[string]string{"populator": populatorMethod},
	})
	if err != nil {
		workflow.GetLogger(ctx).Error("Failed to record sync attempt metric", "error", err)
	}

	nodes, err := m.collector.CollectNodes(ctx)
	if err != nil {
		return fmt.Errorf("failed to collect node inventory: %w", err)
	}

	hardcodedNodes, getHardcodedErr := m.cfg.GetHardcodedNodes(ctx)
	if getHardcodedErr != nil {
		return fmt.Errorf("failed to get hardcoded nodes: %w", getHardcodedErr)
	}

	if err := m.applyHostnameTagMappings(ctx, nodes); err != nil {
		return fmt.Errorf("failed to apply tag mappings: %w", err)
	}

	nodes = mergeHardcodedNodes(nodes, hardcodedNodes)

	if err := m.noderegistry.SetNodeIdentifiers(ctx, noderegistry.SetNodeIdentifiersModuleArgs{
		Nodes:      nodes,
		SyncSource: noderegistry.SyncSourceNodeRegistry,
	}); err != nil {
		return fmt.Errorf("failed to set node identifiers: %w", err)
	}

	if err := m.recordSyncMetrics(ctx, nodes, populatorMethod); err != nil {
		workflow.GetLogger(ctx).Error("Failed to record sync metrics", "error", err)
	}

	return nil
}

func (m *Module) recordSyncMetrics(ctx workflow.Context, nodes []*noderegistry.DatacenterNode, populator string) error {
	_, err := m.metrics.IncrementIntCounterFromWorkflow(ctx, metrics.IncrementIntCounterArgs{
		CounterName:     MetricSyncSuccessesTotal,
		IncrementValue:  1,
		AttributeValues: map[string]string{"populator": populator},
	})
	if err != nil {
		return fmt.Errorf("failed to record sync success metric: %w", err)
	}

	tagCounts := make(map[string]int64)
	totalNodes := int64(len(nodes))

	for _, node := range nodes {
		for _, tag := range node.Tags {
			tagCounts[tag]++
		}
	}

	_, err = m.metrics.SetIntGaugeFromWorkflow(ctx, metrics.SetIntGaugeArgs{
		GaugeName:       MetricNodesSyncedTotal,
		GaugeValue:      totalNodes,
		AttributeValues: map[string]string{"populator": populator},
	})
	if err != nil {
		return fmt.Errorf("failed to record total nodes synced metric: %w", err)
	}

	for _, tag := range workflow.DeterministicKeys(tagCounts) {
		count := tagCounts[tag]
		_, err = m.metrics.SetIntGaugeFromWorkflow(ctx, metrics.SetIntGaugeArgs{
			GaugeName:  MetricNodesSyncedTotal,
			GaugeValue: count,
			AttributeValues: map[string]string{
				"populator": populator,
				"tag":       tag,
			},
		})
		if err != nil {
			return fmt.Errorf("failed to record nodes synced by tag metric for tag %s: %w", tag, err)
		}
	}

	return nil
}

// mergeHardcodedNodes merges hardcoded nodes with existing nodes, avoiding duplicates based on DatacenterNodeID
func mergeHardcodedNodes(nodes []*noderegistry.DatacenterNode, hardcodedNodes []*noderegistry.DatacenterNode) []*noderegistry.DatacenterNode {
	existingNodeIDs := make(map[string]bool)
	for _, node := range nodes {
		existingNodeIDs[node.DatacenterNodeID] = true
	}

	for _, hardcodedNode := range hardcodedNodes {
		if !existingNodeIDs[hardcodedNode.DatacenterNodeID] {
			nodes = append(nodes, hardcodedNode)
		}
	}

	return nodes
}

// applyHostnameTagMappings applies configured hostname tag patterns to nodes based on hostname regex matches
func (m *Module) applyHostnameTagMappings(ctx workflow.Context, nodes []*noderegistry.DatacenterNode) error {
	if len(m.compiledHostnameTagMappings) == 0 {
		return nil
	}

	for _, node := range nodes {
		if node.Tags == nil {
			node.Tags = []string{}
		}

		for _, tagName := range workflow.DeterministicKeys(m.compiledHostnameTagMappings) {
			regex := m.compiledHostnameTagMappings[tagName]
			if regex.MatchString(node.Hostname) {
				tagExists := false
				for _, existingTag := range node.Tags {
					if existingTag == tagName {
						tagExists = true
						break
					}
				}
				if !tagExists {
					node.Tags = append(node.Tags, tagName)
				}
			}
		}
	}

	return nil
}

func computeNodesDiff(baseNodes []*noderegistry.DatacenterNode, newNodes []*noderegistry.DatacenterNode, strict bool) (*CollectionDiff[string], error) {
	diffIdentifiersFunc := func(baseIdentifier *noderegistry.SystemNodeIdentifier, newIdentifier *noderegistry.SystemNodeIdentifier) (diffType, error) {
		return diffValues(baseIdentifier.SystemNodeID, newIdentifier.SystemNodeID), nil
	}

	diffNodeFunc := func(baseNode *noderegistry.DatacenterNode, newNode *noderegistry.DatacenterNode) (diffType, error) {
		identifiersDiff, err := diffMapsWithFunc(baseNode.Identifiers, newNode.Identifiers, diffIdentifiersFunc, strict)
		if err != nil {
			return nil, fmt.Errorf("failed to diff identifiers: %w", err)
		}
		tagsDiff, err := diffUnorderedSlices(baseNode.Tags, newNode.Tags, strict)
		if err != nil {
			return nil, fmt.Errorf("failed to diff tags: %w", err)
		}
		categoriesDiff, err := diffUnorderedSlices(baseNode.Categories, newNode.Categories, strict)
		if err != nil {
			return nil, fmt.Errorf("failed to diff categories: %w", err)
		}
		return diffStructs(map[string]diffType{
			"cluster_id":  diffValues(baseNode.ClusterID, newNode.ClusterID),
			"hostname":    diffValues(baseNode.Hostname, newNode.Hostname),
			"ip":          diffValues(baseNode.IP.String(), newNode.IP.String()),
			"identifiers": identifiersDiff,
			"tags":        tagsDiff,
			"categories":  categoriesDiff,
		})
	}

	nodeKeyFunc := func(node *noderegistry.DatacenterNode) string {
		return node.DatacenterNodeID
	}

	diff, err := diffUnorderedSlicesWithFunc(baseNodes, newNodes, nodeKeyFunc, diffNodeFunc, strict)
	if err != nil {
		return nil, fmt.Errorf("failed to diff nodes: %w", err)
	}

	if diff != nil {
		return diff, nil
	}
	return nil, nil
}

type (
	diffPopulatorsArgs struct {
		BasePopulator string
		NewPopulator  string
		Strict        bool
	}

	diffPopulatorsResult struct {
		Diff *CollectionDiff[string]
	}
)

func (m *Module) debugDiffPopulators(ctx workflow.Context, args *diffPopulatorsArgs) (*diffPopulatorsResult, error) {
	baseCollector, err := collectorByName(args.BasePopulator, m.scriptModule, m.k8sModule, m.nautobotModule)
	if err != nil {
		return nil, fmt.Errorf("base populator: %w", err)
	}
	newCollector, err := collectorByName(args.NewPopulator, m.scriptModule, m.k8sModule, m.nautobotModule)
	if err != nil {
		return nil, fmt.Errorf("new populator: %w", err)
	}

	baseNodes, err := baseCollector.CollectNodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get base nodes: %w", err)
	}
	newNodes, err := newCollector.CollectNodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get new nodes: %w", err)
	}

	nodesDiff, err := computeNodesDiff(baseNodes, newNodes, args.Strict)
	if err != nil {
		return nil, fmt.Errorf("failed to compute nodes diff: %w", err)
	}
	return &diffPopulatorsResult{
		Diff: nodesDiff,
	}, nil
}
