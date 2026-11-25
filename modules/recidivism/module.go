// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package recidivism

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// Module handles recidivism detection and analysis.
type Module struct {
	logger             *slog.Logger
	activities         activityFuncs
	historyModule      *history.Module
	noderegistryModule noderegistry.NodeRegistry
	topologyProvider   TopologyProvider // Optional: provides domain membership info (nil = use prefix fallback)
	metrics            *metrics
	cfg                *ModuleConfig
}

// NewModule creates a new recidivism module.
// topologyProvider is optional - if nil, domain-level recidivism falls back to hostname prefix matching.
func NewModule(mc *ModuleConfig, historyModule *history.Module, noderegistryModule noderegistry.NodeRegistry, topologyProvider TopologyProvider, datacenter string, temporalWorker worker.Worker, logger *slog.Logger) (*Module, error) {
	mc.InitDefaults()
	err := mc.Validate()
	if err != nil {
		return nil, fmt.Errorf("invalid config in recidivism module: %w", err)
	}

	mod := &Module{
		logger:             logger,
		historyModule:      historyModule,
		noderegistryModule: noderegistryModule,
		topologyProvider:   topologyProvider,
		metrics:            NewMetrics(datacenter),
		cfg:                mc,
	}
	mod.registerActivities(temporalWorker)

	if err := mod.metrics.DefineMetrics(); err != nil {
		return nil, fmt.Errorf("failed to define metrics in recidivism module: %w", err)
	}

	return mod, nil
}

type RecidivistStatus struct {
	ClusterID               string
	IsRecidivist            bool
	RecidivistIDField       string
	RecidivistID            string
	TimeWindowDuration      time.Duration
	RepeatCountThreshold    int
	FailureTimes            []time.Time // deprecated. use FailureHistory instead.
	FailureHistory          []RecidivistFailureDetail
	SameClassCountThreshold int
	RepeatClass             string
}

func (r *RecidivistStatus) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"cluster_id":                 scriptrt.MakeStarValue("The cluster ID.", r.ClusterID),
		"is_recidivist":              scriptrt.MakeStarValue("Whether the node is a recidivist.", r.IsRecidivist),
		"recidivist_id_field":        scriptrt.MakeStarValue("The field used to identify the recidivist.", r.RecidivistIDField),
		"recidivist_id":              scriptrt.MakeStarValue("The ID for the recidivist.", r.RecidivistID),
		"time_window_duration":       scriptrt.MakeStarValue("The time window lookback in duration.", r.TimeWindowDuration),
		"repeat_count_threshold":     scriptrt.MakeStarValue("The threshold of total failures in the time window to be considered a recidivist.", r.RepeatCountThreshold),
		"failure_times":              scriptrt.MakeStarValue("[Deprecated] The timestamps of the node's failures in the time window.", r.FailureTimes),
		"failure_history":            scriptrt.MakeStarValue("The history of the node's failures in the time window, including the triage class and the timestamp.", r.FailureHistory),
		"same_class_count_threshold": scriptrt.MakeStarValue("The threshold of same class failures in the time window to be considered a recidivist.", r.SameClassCountThreshold),
		"repeat_class":               scriptrt.MakeStarValue("The triage class of the node that has repeated failures in the time window.", r.RepeatClass),
	}
}

type RecidivistFailureDetail struct {
	Timestamp   string `json:"timestamp"`
	TriageClass string `json:"triage_class,omitempty"`
	DrainReason string `json:"drain_reason,omitempty"`
	Hostname    string `json:"hostname,omitempty"` // Used for domain-level recidivism
}

func (r RecidivistFailureDetail) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"timestamp":    scriptrt.MakeStarValue("The timestamp of the failure.", r.Timestamp),
		"triage_class": scriptrt.MakeStarValue("The triage class of the failure.", r.TriageClass),
		"drain_reason": scriptrt.MakeStarValue("The drain reason of the failure.", r.DrainReason),
		"hostname":     scriptrt.MakeStarValue("The hostname of the node that failed (for domain-level recidivism).", r.Hostname),
	}
}

type DomainRecidivistStatus struct {
	ClusterID            string                    `json:"cluster_id"`
	DomainID             string                    `json:"domain_id"`
	IsRecidivist         bool                      `json:"is_recidivist"`
	TotalFailures        int                       `json:"total_failures"`
	FailuresByNode       map[string]int            `json:"failures_by_node"`
	FailuresByClass      map[string]int            `json:"failures_by_class"`
	FilterClass          string                    `json:"filter_class"`
	Threshold            int                       `json:"threshold"`
	UniqueNodesThreshold int                       `json:"unique_nodes_threshold"`
	TimeWindow           time.Duration             `json:"time_window"`
	FailureHistory       []RecidivistFailureDetail `json:"failure_history"`
	FirstFailureAt       time.Time                 `json:"first_failure_at"`
	LastFailureAt        time.Time                 `json:"last_failure_at"`
	TopFailingNode       string                    `json:"top_failing_node"`
}

func (d *DomainRecidivistStatus) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"cluster_id":             scriptrt.MakeStarValue("The cluster ID.", d.ClusterID),
		"domain_id":              scriptrt.MakeStarValue("The domain ID (e.g., 'nvl72001' for rack nvl72001-T01 through nvl72001-T18).", d.DomainID),
		"is_recidivist":          scriptrt.MakeStarValue("Whether the domain is a recidivist.", d.IsRecidivist),
		"total_failures":         scriptrt.MakeStarValue("Total number of failures across all nodes in the domain.", d.TotalFailures),
		"failures_by_node":       scriptrt.MakeStarValue("Map of hostname to failure count. Use .keys() to get list of affected nodes.", d.FailuresByNode),
		"failures_by_class":      scriptrt.MakeStarValue("Map of triage class to failure count (e.g., {'xid145': 8, 'route_unhealthy': 3}).", d.FailuresByClass),
		"filter_class":           scriptrt.MakeStarValue("The triage class filter used (if specified). Note: This is a FILTER, unlike node-level 'triage_class'.", d.FilterClass),
		"threshold":              scriptrt.MakeStarValue("The threshold used for recidivism detection.", d.Threshold),
		"unique_nodes_threshold": scriptrt.MakeStarValue("The minimum unique nodes threshold (0 = disabled).", d.UniqueNodesThreshold),
		"time_window":            scriptrt.MakeStarValue("The time window used for recidivism detection (e.g., 72h, 168h).", d.TimeWindow),
		"failure_history":        scriptrt.MakeStarValue("The history of failures in the domain.", d.FailureHistory),
		"first_failure_at":       scriptrt.MakeStarValue("Timestamp of the first failure in the time window.", d.FirstFailureAt),
		"last_failure_at":        scriptrt.MakeStarValue("Timestamp of the most recent failure in the time window.", d.LastFailureAt),
		"top_failing_node":       scriptrt.MakeStarValue("The hostname with the most failures in the domain.", d.TopFailingNode),
	}
}

// Doc describes the module.
func (m *Module) Doc() string {
	return "The recidivism module detects and tracks repeat breakfix failures using configurable stable identifiers."
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("This struct represents the recidivist status.", &RecidivistStatus{}),
		scriptrt.MakeStarType("Recidivist's failure details.", &RecidivistFailureDetail{}),
		scriptrt.MakeStarType("This struct represents the domain-level recidivist status.", &DomainRecidivistStatus{}),
	}
}

// ToStarDict returns the Starlark dictionary for this module.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"is_recidivist": scriptrt.MakeStarFn(
			"Returns True if the node is a recidivist (repeat breakfix failures in the configured window).",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "The node hostname."},
				{Name: "stable_id_field", Doc: "Optional stable ID field to use instead of hostname.", Optional: true, Default: ""},
				{Name: "cluster_id", Doc: "Optional cluster ID. This is only used for testing purposes.", Optional: true, Default: ""},
				{Name: "triage_class", Doc: "Optional triage class. If provided, the recidivism check will consider if this triage class meets the threshold.", Optional: true, Default: ""},
				{Name: "time_window", Doc: "Optional time window. If provided, the recidivism check will consider the time window.", Optional: true, Default: ""},
				{Name: "repeat_failures", Doc: "Optional repeat failures. If provided, the recidivism check will be true if the node enters breakfix 'repeat_failures' times in the time window.", Optional: true, Default: -1},
				{Name: "same_class_failures", Doc: "Optional same class failure threshold. If provided, the recidivism check will be true if the node enters breakfix 'same_class_failures' times fo the same class in the time window.", Optional: true, Default: -1},
				{Name: "stable_id", Doc: "Optional explicit stable ID value. Requires stable_id_field and takes precedence over node registry and history resolution.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "recidivist_status", Doc: "The recidivist status."},
			},
			func(t *starlark.Thread, hostname, stableIDField, clusterID, triageClass, timeWindow string, repeatFailures, sameClassFailures int, stableID string) (*RecidivistStatus, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				logger := s.Logger()
				if hostname == "" {
					return nil, fmt.Errorf("hostname is required")
				}
				if clusterID == "" {
					clusterID = scriptrt.ClusterID(t)
				}

				if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					mc, err := m.cfg.GetModuleConfig(ctx)
					if err != nil {
						return nil, fmt.Errorf("failed to get module config: %w", err)
					}

					// Use provided stable ID field or fall back to module default
					if stableIDField == "" {
						stableIDField = mc.StableIDField
					}

					// Explicit stable IDs may not exist in Node Registry, so resolve the datacenter node ID only when the caller omitted the value.
					datacenterNodeID := ""
					if stableIDField != "" && stableID == "" {
						node, nodeErr := m.noderegistryModule.GetNodeByHostname(ctx, clusterID, hostname)
						if nodeErr != nil {
							logger.Warn("failed to get datacenter node ID", "hostname", hostname, "error", nodeErr)
						}
						if node != nil {
							datacenterNodeID = node.DatacenterNodeID
						}
					}

					if timeWindow == "" {
						timeWindow = mc.TimeWindow
					}

					// Get time window duration and convert to hours for backward compatibility
					timeWindowDuration, timeErr := time.ParseDuration(timeWindow)
					if timeErr != nil {
						return nil, fmt.Errorf("failed to parse time window %s: %w", timeWindow, timeErr)
					}

					if repeatFailures < 0 {
						repeatFailures = mc.RepeatFailures
					}

					if sameClassFailures < 0 {
						sameClassFailures = mc.SameClassFailureThreshold
					}

					return m.activities.isRecidivist(ctx, isRecidivistInputArgs{
						ClusterID:               clusterID,
						Hostname:                hostname,
						DatacenterNodeID:        datacenterNodeID,
						StableIDField:           stableIDField,
						StableID:                stableID,
						WindowDuration:          timeWindowDuration,
						RepeatCount:             repeatFailures,
						ExcludedClasses:         mc.ExcludedClasses,
						SameClassCountThreshold: sameClassFailures,
						CurrentTriageClass:      triageClass,
						Now:                     workflow.Now(ctx),
					}).Get(ctx)
				} else {
					return nil, fmt.Errorf("is_recidivist must be called from a Temporal workflow")
				}
			},
		),
		"is_domain_recidivist": scriptrt.MakeStarFn(
			"Returns domain recidivist status. Aggregates failures across all nodes in the same domain. Uses Slurm topology if available, otherwise falls back to hostname prefix matching.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "A hostname in the domain (e.g., 'nvl72001-T01'). The domain is identified via topology or prefix matching."},
				{Name: "threshold", Doc: "Number of failures across the domain to trigger recidivism (required)."},
				{Name: "unique_nodes", Doc: "Optional minimum unique nodes that must have failed. Helps distinguish 1 bad node vs domain-wide issue. 0 = disabled.", Optional: true, Default: 0},
				{Name: "filter_class", Doc: "Optional triage class filter. Only failures of this class are counted. Note: This is a FILTER on history, unlike node-level 'triage_class' which represents 'the current failure'.", Optional: true, Default: ""},
				{Name: "time_window", Doc: "Optional time window (e.g., '72h'). Defaults to module's time_window config.", Optional: true, Default: ""},
				{Name: "cluster_id", Doc: "Optional cluster ID. This is only used for testing purposes.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "domain_recidivist_status", Doc: "The domain recidivist status including affected nodes and failure counts."},
			},
			func(t *starlark.Thread, hostname string, threshold, uniqueNodes int, filterClass, timeWindow, clusterID string) (*DomainRecidivistStatus, error) {
				if hostname == "" {
					return nil, fmt.Errorf("hostname is required")
				}
				if clusterID == "" {
					clusterID = scriptrt.ClusterID(t)
				}

				if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					mc, err := m.cfg.GetModuleConfig(ctx)
					if err != nil {
						return nil, fmt.Errorf("failed to get module config: %w", err)
					}

					if timeWindow == "" {
						timeWindow = mc.TimeWindow
					}

					timeWindowDuration, timeErr := time.ParseDuration(timeWindow)
					if timeErr != nil {
						return nil, fmt.Errorf("failed to parse time window %s: %w", timeWindow, timeErr)
					}

					if threshold <= 0 {
						return nil, fmt.Errorf("threshold must be a positive integer, got %d", threshold)
					}

					return m.activities.isDomainRecidivist(ctx, isDomainRecidivistInputArgs{
						ClusterID:            clusterID,
						Hostname:             hostname,
						FilterClass:          filterClass,
						Threshold:            threshold,
						UniqueNodesThreshold: uniqueNodes,
						WindowDuration:       timeWindowDuration,
						ExcludedClasses:      mc.ExcludedClasses,
						Now:                  workflow.Now(ctx),
					}).Get(ctx)
				} else {
					return nil, fmt.Errorf("is_domain_recidivist must be called from a Temporal workflow")
				}
			},
		),
	}
}

// GetRecidivists returns a map of recidivists that are already exceeding the threshold of repeat failures or same class failures.
func (m *Module) GetRecidivists(ctx context.Context, now time.Time) (map[string]RecidivistStatus, error) {
	recidivists := make(map[string]RecidivistStatus, 0) // key is hostname, value is the recidivist status

	// parse the time window duration
	timeWindowDuration, timeErr := time.ParseDuration(m.cfg.TimeWindow)
	if timeErr != nil {
		return nil, fmt.Errorf("failed to parse time window %s: %w", m.cfg.TimeWindow, timeErr)
	}

	// Build query conditions
	queryConditions := history.QueryConditions{
		EventTypes: []string{history.ENTERED_BREAKFIX},
		FromTime:   now.Add(-timeWindowDuration),
		ToTime:     now,
	}

	_, records, err := m.historyModule.Query(ctx, queryConditions)
	if err != nil {
		return nil, fmt.Errorf("failed to query node history: %w", err)
	}

	// build a map of history records by full unique identifier (clusterID+hostname or stableID)
	// cluster like OCI can have multiple hosts with the same hostname, so we need to use the stableID to distinguish them
	historyMap := make(map[string][]*history.NodeHistory, 0)
	const separator = ":"
	for _, record := range records {
		// use stable id field as unique identifier
		uniqueID := record.Hostname
		if m.cfg.StableIDField != "" {
			uniqueID = record.Tags[m.cfg.StableIDField]
		}

		key := record.ClusterID + separator + uniqueID
		historyMap[key] = append(historyMap[key], record)
	}

	// excluded classes map
	excludedClassesMap := make(map[string]bool)
	for _, class := range m.cfg.ExcludedClasses {
		excludedClassesMap[class] = true
	}

	// calculate the recidivist status for each host
	for key, records := range historyMap {
		if len(records) == 0 {
			continue
		}

		clusterID, recidivistID, _ := strings.Cut(key, separator)
		hostname := records[0].Hostname

		failureHistory := make([]RecidivistFailureDetail, 0, len(records))
		sameClassFailures := make(map[string]int)
		for _, record := range records {
			// don't consider the failure if it's in an excluded triage class
			triageClass := record.Tags["triage_class"]
			if excludedClassesMap[triageClass] {
				continue
			}

			if triageClass != "" {
				sameClassFailures[triageClass]++
				failureHistory = append(failureHistory, RecidivistFailureDetail{
					Timestamp:   record.OccurredAt.In(time.UTC).Format(time.RFC3339),
					TriageClass: triageClass,
					DrainReason: record.Tags["reason"],
				})
			} else {
				failureHistory = append(failureHistory, RecidivistFailureDetail{
					Timestamp:   record.OccurredAt.In(time.UTC).Format(time.RFC3339),
					DrainReason: record.Tags["reason"],
				})
			}
		}

		triageClass := ""
		isRecidivist := false
		if m.cfg.RepeatFailures > 0 && len(failureHistory) >= m.cfg.RepeatFailures {
			isRecidivist = true
			m.logger.Info("recidivous host detected", "cluster_id", clusterID, "hostname", hostname, "recidivistID", recidivistID, "failure_count", len(failureHistory), "repeat_count_threshold", m.cfg.RepeatFailures)
		}

		if m.cfg.SameClassFailureThreshold > 0 {
			for class, count := range sameClassFailures {
				if count >= m.cfg.SameClassFailureThreshold {
					isRecidivist = true
					triageClass = class
					m.logger.Info("recidivous host detected", "cluster_id", clusterID, "hostname", hostname, "recidivistID", recidivistID, "triage_class", class, "same_class_failure_count", count, "same_class_failure_threshold", m.cfg.SameClassFailureThreshold)
					break
				}
			}
		}

		if isRecidivist {
			recidivistStatus := RecidivistStatus{
				IsRecidivist:            isRecidivist,
				RecidivistIDField:       m.cfg.StableIDField,
				RecidivistID:            recidivistID,
				ClusterID:               clusterID,
				TimeWindowDuration:      timeWindowDuration,
				RepeatCountThreshold:    m.cfg.RepeatFailures,
				FailureHistory:          failureHistory,
				SameClassCountThreshold: m.cfg.SameClassFailureThreshold,
				RepeatClass:             triageClass,
			}
			recidivists[hostname] = recidivistStatus
		}
	}

	return recidivists, nil
}
