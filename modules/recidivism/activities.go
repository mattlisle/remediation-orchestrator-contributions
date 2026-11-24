// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package recidivism

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/pgxutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// extractDomainID extracts the domain ID from a hostname by taking the prefix before the first hyphen.
// For example: "nvl72001-T01" -> "nvl72001"
// This is used as a fallback when topology is not available.
func extractDomainID(hostname string) string {
	if idx := strings.Index(hostname, "-"); idx != -1 {
		return hostname[:idx]
	}
	return hostname
}

type activityFuncs struct {
	isRecidivist       temporalutil.ExecuteActivityFunc[isRecidivistInputArgs, RecidivistStatus]
	isDomainRecidivist temporalutil.ExecuteActivityFunc[isDomainRecidivistInputArgs, DomainRecidivistStatus]
}

func (m *Module) registerActivities(temporalWorker worker.Worker) {
	m.activities.isRecidivist = temporalutil.RegisterActivity(temporalWorker, "recidivism", "is_recidivist", m.activityIsRecidivist, temporalutil.DefaultFastTimeout)
	m.activities.isDomainRecidivist = temporalutil.RegisterActivity(temporalWorker, "recidivism", "is_domain_recidivist", m.activityIsDomainRecidivist, temporalutil.DefaultFastTimeout)
}

// CheckRecidivistInput is the input for a synchronous recidivism check (e.g. from MCP).
// Zero values use module config defaults where applicable.
type CheckRecidivistInput struct {
	ClusterID               string
	Hostname                string    // When identifier is hostname; can be empty when querying by serial (use DatacenterNodeID + StableIDField).
	StableIDField           string    // e.g. "serial_number"; empty = use hostname.
	StableID                string    // Explicit stable identifier value; requires StableIDField and takes precedence over registry/history resolution.
	DatacenterNodeID        string    // When identifier is serial, set this and StableIDField.
	TimeWindow              string    // e.g. "72h"; empty = use module config.
	RepeatCount             int       // Total failure threshold; 0 = use module config.
	SameClassCountThreshold int       // Same-class threshold; < 0 = use module config.
	ExcludedClasses         []string  // Optional; nil = use module config.
	Now                     time.Time // End of the time window; zero = now.
}

// CheckRecidivistSync runs the recidivism check synchronously (no Temporal workflow).
// Uses module config for defaults when input fields are zero. Call from MCP or other HTTP handlers.
// A detected recidivist is counted in the module's detection metric.
func (m *Module) CheckRecidivistSync(ctx context.Context, input CheckRecidivistInput) (*RecidivistStatus, error) {
	args, err := m.syncArgs(input)
	if err != nil {
		return nil, err
	}
	return m.activityIsRecidivist(ctx, args)
}

// RecidivistSummary judges input as CheckRecidivistSync does without counting
// a detection, for read-only summaries such as MCP node history.
func (m *Module) RecidivistSummary(ctx context.Context, input CheckRecidivistInput) (*RecidivistStatus, error) {
	args, err := m.syncArgs(input)
	if err != nil {
		return nil, err
	}
	return m.evaluateRecidivist(ctx, args, true)
}

// syncArgs fills module config defaults into a synchronous check's input.
func (m *Module) syncArgs(input CheckRecidivistInput) (isRecidivistInputArgs, error) {
	timeWindow := input.TimeWindow
	if timeWindow == "" {
		timeWindow = m.cfg.TimeWindow
	}
	windowDuration, err := time.ParseDuration(timeWindow)
	if err != nil {
		return isRecidivistInputArgs{}, fmt.Errorf("invalid time_window %q: %w", timeWindow, err)
	}
	repeatCount := input.RepeatCount
	if repeatCount <= 0 {
		repeatCount = m.cfg.RepeatFailures
	}
	sameClass := input.SameClassCountThreshold
	if sameClass < 0 {
		sameClass = m.cfg.SameClassFailureThreshold
	}
	excluded := input.ExcludedClasses
	if excluded == nil {
		excluded = m.cfg.ExcludedClasses
	}
	stableIDField := input.StableIDField
	if stableIDField == "" {
		stableIDField = m.cfg.StableIDField
	}
	now := input.Now
	if now.IsZero() {
		now = time.Now()
	}
	return isRecidivistInputArgs{
		ClusterID:               input.ClusterID,
		Hostname:                input.Hostname,
		DatacenterNodeID:        input.DatacenterNodeID,
		StableIDField:           stableIDField,
		StableID:                input.StableID,
		WindowDuration:          windowDuration,
		RepeatCount:             repeatCount,
		SameClassCountThreshold: sameClass,
		ExcludedClasses:         excluded,
		Now:                     now,
	}, nil
}

type isRecidivistInputArgs struct {
	ClusterID        string
	DatacenterNodeID string
	Hostname         string
	WindowDuration   time.Duration
	RepeatCount      int
	Now              time.Time
	// optional fields
	StableIDField           string
	StableID                string
	CurrentTriageClass      string
	ExcludedClasses         []string
	SameClassCountThreshold int
}

type isDomainRecidivistInputArgs struct {
	ClusterID      string
	Hostname       string        // A hostname in the domain (used to find all nodes via topology or prefix)
	Threshold      int           // Number of failures to trigger recidivism
	WindowDuration time.Duration // Time window to look back (defaults to module config)
	Now            time.Time
	// optional fields
	FilterClass          string   // Filter by specific triage class (NOT a "current failure" like node API's CurrentTriageClass)
	ExcludedClasses      []string // Classes to exclude from counting (from module config)
	UniqueNodesThreshold int      // Minimum unique nodes that must have failed (0 = disabled)
}

// activityIsRecidivist checks if a node is a recidivist using stable ID
// resolution and counts a detected recidivist in the detection metric.
func (m *Module) activityIsRecidivist(ctx context.Context, input isRecidivistInputArgs) (*RecidivistStatus, error) {
	status, err := m.evaluateRecidivist(ctx, input, false)
	if err != nil {
		return nil, err
	}
	if status.IsRecidivist {
		m.metrics.RecordRecidivistHost(ctx, input.ClusterID, status.RepeatClass)
	}
	return status, nil
}

// evaluateRecidivist judges whether a node is a recidivist using stable ID
// resolution. It records nothing. A summary matches the stable ID literally,
// resolves it as of input.Now and fails when that lookup fails; otherwise the
// stable ID is an ILIKE pattern and a failed lookup falls back to hostname.
func (m *Module) evaluateRecidivist(ctx context.Context, input isRecidivistInputArgs, summary bool) (*RecidivistStatus, error) {
	if input.StableID != "" && input.StableIDField == "" {
		return nil, fmt.Errorf("stable ID field is required when stable ID is provided")
	}

	fromTime := input.Now.Add(-input.WindowDuration)

	// Build query conditions
	queryConditions := history.QueryConditions{
		EventTypes: []string{history.ENTERED_BREAKFIX},
		ClusterID:  input.ClusterID,
		FromTime:   fromTime,
		ToTime:     input.Now,
	}

	// Get the current node's identifier based on the stable ID field.
	recidivistIDField, recidivistID, err := m.resolveRecidivistID(ctx, input, summary)
	if err != nil {
		return nil, err
	}

	// Use tags if stable ID field is provided and resolved
	switch {
	case recidivistIDField == "hostname":
		// Fall back to hostname filtering
		queryConditions.Hostname = input.Hostname
	case summary:
		queryConditions.ExactTags = map[string]string{recidivistIDField: recidivistID}
	default:
		queryConditions.Tags = map[string]string{recidivistIDField: recidivistID}
	}

	m.logger.Info("querying node history for recidivism check", "query_conditions", queryConditions)
	_, records, err := m.historyModule.Query(ctx, queryConditions)
	if err != nil {
		return nil, fmt.Errorf("failed to query node history: %w", err)
	}

	// Build a map for excluded classes for quick lookup
	excludedClassesMap := make(map[string]bool)
	for _, class := range input.ExcludedClasses {
		excludedClassesMap[class] = true
	}

	failureHistory := make([]RecidivistFailureDetail, 0, len(records))
	sameClassFailures := make(map[string]int)
	for _, record := range records {
		triageClass := record.Tags["triage_class"]
		drainReason := record.Tags["reason"]
		if excludedClassesMap[triageClass] {
			continue
		}

		if triageClass != "" {
			sameClassFailures[triageClass]++
			failureHistory = append(failureHistory, RecidivistFailureDetail{
				Timestamp:   record.OccurredAt.In(time.UTC).Format(time.RFC3339),
				TriageClass: triageClass,
				DrainReason: drainReason,
			})
		} else {
			failureHistory = append(failureHistory, RecidivistFailureDetail{
				Timestamp:   record.OccurredAt.In(time.UTC).Format(time.RFC3339),
				DrainReason: drainReason,
			})
		}
	}

	isRecidivist := false
	triageClass := ""
	// check if the host is a recidivist based on the repeat count threshold
	if input.RepeatCount > 0 && len(failureHistory) >= input.RepeatCount {
		isRecidivist = true
		m.logger.Info("a recidivous host is detected", "cluster_id", input.ClusterID, "hostname", input.Hostname, "failure_count", len(failureHistory), "repeat_count_threshold", input.RepeatCount)
	}

	// check if the host is a recidivist based on the same class count threshold
	if input.SameClassCountThreshold > 0 {
		if input.CurrentTriageClass != "" {
			// check if the current triage class meets the threshold
			if sameClassFailures[input.CurrentTriageClass] >= input.SameClassCountThreshold {
				isRecidivist = true
				triageClass = input.CurrentTriageClass
				m.logger.Info("a recidivous host is detected", "cluster_id", input.ClusterID, "hostname", input.Hostname, "current_triage_class", input.CurrentTriageClass, "triage_class", triageClass, "same_class_failure_count", sameClassFailures[input.CurrentTriageClass], "same_class_failure_threshold", input.SameClassCountThreshold)
			}
		} else {
			// find the first class that meets the threshold
			for class, count := range sameClassFailures {
				if count >= input.SameClassCountThreshold {
					isRecidivist = true
					triageClass = class
					m.logger.Info("a recidivous host is detected", "cluster_id", input.ClusterID, "hostname", input.Hostname, "triage_class", class, "same_class_failure_count", count, "same_class_failure_threshold", input.SameClassCountThreshold)
					break
				}
			}
		}
	}

	return &RecidivistStatus{
		ClusterID:               input.ClusterID,
		IsRecidivist:            isRecidivist,
		RecidivistIDField:       recidivistIDField,
		RecidivistID:            recidivistID,
		TimeWindowDuration:      input.WindowDuration,
		RepeatCountThreshold:    input.RepeatCount,
		FailureHistory:          failureHistory,
		SameClassCountThreshold: input.SameClassCountThreshold,
		RepeatClass:             triageClass,
	}, nil
}

// resolveRecidivistID returns the field and value that identify input's node.
// For a summary, the stable ID is read as of input.Now and a failed lookup is
// returned; a host whose latest record lacks the field still uses hostname.
func (m *Module) resolveRecidivistID(ctx context.Context, input isRecidivistInputArgs, summary bool) (string, string, error) {
	if input.StableID != "" {
		return input.StableIDField, input.StableID, nil
	}

	// If no stable ID field is specified, use hostname as the identifier
	if input.StableIDField == "" {
		return "hostname", input.Hostname, nil
	}

	// If datacenter node ID is available, use it as the stable identifier
	if input.DatacenterNodeID != "" {
		m.logger.Info("using datacenter node ID as stable ID for recidivism check",
			"hostname", input.Hostname,
			"stable_id_field", input.StableIDField,
			"stable_id", input.DatacenterNodeID,
		)
		return input.StableIDField, input.DatacenterNodeID, nil
	}

	// Try to resolve stable ID from history events
	var before time.Time
	if summary {
		before = input.Now
	}
	stableID, err := m.resolveStableID(ctx, input.ClusterID, input.Hostname, input.StableIDField, before)
	if err != nil && summary {
		return "", "", err
	}
	if err == nil && stableID != "" {
		m.logger.Info("using stable ID from history events for recidivism check",
			"hostname", input.Hostname,
			"stable_id_field", input.StableIDField,
			"stable_id", stableID,
		)
		return input.StableIDField, stableID, nil
	}

	// Fall back to hostname if no stable ID can be resolved
	m.logger.Error("failed to resolve stable ID, falling back to hostname",
		"hostname", input.Hostname,
		"stable_id_field", input.StableIDField,
		"error", err,
	)
	return "hostname", input.Hostname, nil
}

// resolveStableID attempts to resolve a stable ID for a given hostname from
// its latest record before the cutoff, or its latest record when before is
// zero.
func (m *Module) resolveStableID(ctx context.Context, clusterID, hostname, stableIDField string, before time.Time) (string, error) {
	// Query for the most recent record for this hostname to get its stable ID
	_, records, err := m.historyModule.Query(ctx, history.QueryConditions{
		ClusterID: clusterID,
		Hostname:  hostname,
		ToTime:    before,
		Limit:     1,
		SortBy:    "occurred_at",
		SortOrder: "DESC",
	})
	if err != nil {
		return "", fmt.Errorf("failed to query for stable ID: %w", err)
	}

	if len(records) == 0 {
		return "", nil
	}

	// Extract stable ID from tags
	if stableID, ok := records[0].Tags[stableIDField]; ok {
		return stableID, nil
	}

	return "", nil
}

// activityIsDomainRecidivist checks if a domain (group of nodes) is a recidivist.
// It aggregates failures across all nodes in the same topology domain/block.
// If topology is available (slurm module), uses exact hostnames from topology.
// Otherwise falls back to hostname prefix matching.
func (m *Module) activityIsDomainRecidivist(ctx context.Context, input isDomainRecidivistInputArgs) (*DomainRecidivistStatus, error) {
	fromTime := input.Now.Add(-input.WindowDuration)

	// Build query conditions - use topology if available, fallback to hostname prefix
	queryConditions := history.QueryConditions{
		EventTypes: []string{history.ENTERED_BREAKFIX},
		ClusterID:  input.ClusterID,
		FromTime:   fromTime,
		ToTime:     input.Now,
		SortBy:     "occurred_at",
		SortOrder:  "asc",
	}

	// Extract domain ID once - used for return value and fallback queries
	domainID := extractDomainID(input.Hostname)

	// Try to get exact hostnames from topology (slurm)
	usingTopology := false
	if m.topologyProvider != nil {
		hostnames, err := m.topologyProvider.GetHostnamesInDomain(ctx, input.Hostname)
		if err != nil {
			m.logger.Warn("failed to get hostnames from topology, falling back to prefix matching",
				"hostname", input.Hostname,
				"cluster_id", input.ClusterID,
				"error", err,
			)
			queryConditions.HostnameFilter = pgxutil.MatchPrefix(domainID)
		} else {
			usingTopology = true
			queryConditions.HostnameFilter = pgxutil.MatchAnyExact(hostnames...)
			m.logger.Info("using topology for domain recidivism check",
				"hostname", input.Hostname,
				"domain_hostnames_count", len(hostnames),
			)
		}
	} else {
		queryConditions.HostnameFilter = pgxutil.MatchPrefix(domainID)
	}

	m.logger.Info("querying node history for domain recidivism check",
		"hostname", input.Hostname,
		"cluster_id", input.ClusterID,
		"filter_class", input.FilterClass,
		"threshold", input.Threshold,
		"time_window", input.WindowDuration,
		"using_topology", usingTopology,
	)

	_, records, err := m.historyModule.Query(ctx, queryConditions)
	if err != nil {
		return nil, fmt.Errorf("failed to query node history for domain (hostname=%s): %w", input.Hostname, err)
	}

	// Build a map for excluded classes for quick lookup
	excludedClassesMap := make(map[string]bool)
	for _, class := range input.ExcludedClasses {
		excludedClassesMap[class] = true
	}

	// Aggregate failures by node, by class, and build failure history
	// Records are sorted by occurred_at ASC, so first valid record = firstFailure, last valid = lastFailure
	failuresByNode := make(map[string]int)
	failuresByClass := make(map[string]int)
	failureHistory := make([]RecidivistFailureDetail, 0, len(records))
	totalFailures := 0
	var firstFailure, lastFailure time.Time

	for _, record := range records {
		triageClass := record.Tags["triage_class"]

		// Skip excluded classes
		if excludedClassesMap[triageClass] {
			continue
		}

		// If a specific triage class is requested, only count those
		if input.FilterClass != "" && triageClass != input.FilterClass {
			continue
		}

		failuresByNode[record.Hostname]++
		if triageClass != "" {
			failuresByClass[triageClass]++
		}
		totalFailures++

		// Track first and last failure timestamps (records are sorted ASC by occurred_at)
		if firstFailure.IsZero() {
			firstFailure = record.OccurredAt // First valid record after filtering
		}
		lastFailure = record.OccurredAt // Keep updating; last one is the latest

		failureHistory = append(failureHistory, RecidivistFailureDetail{
			Timestamp:   record.OccurredAt.In(time.UTC).Format(time.RFC3339),
			TriageClass: triageClass,
			DrainReason: record.Tags["reason"],
			Hostname:    record.Hostname,
		})
	}

	// Find top failing node
	var topFailingNode string
	var topCount int
	for hostname, count := range failuresByNode {
		if count > topCount {
			topFailingNode = hostname
			topCount = count
		}
	}

	// Check if domain is recidivist based on both thresholds
	uniqueNodes := len(failuresByNode)
	meetsFailureThreshold := totalFailures >= input.Threshold
	meetsUniqueNodesThreshold := input.UniqueNodesThreshold <= 0 || uniqueNodes >= input.UniqueNodesThreshold
	isRecidivist := meetsFailureThreshold && meetsUniqueNodesThreshold

	if isRecidivist {
		m.logger.Info("a recidivous domain is detected",
			"cluster_id", input.ClusterID,
			"hostname", input.Hostname,
			"filter_class", input.FilterClass,
			"total_failures", totalFailures,
			"threshold", input.Threshold,
			"unique_nodes", uniqueNodes,
			"unique_nodes_threshold", input.UniqueNodesThreshold,
		)
		// TODO: Add RecordRecidivistDomain metric when needed
	}

	return &DomainRecidivistStatus{
		ClusterID:            input.ClusterID,
		DomainID:             domainID,
		IsRecidivist:         isRecidivist,
		TotalFailures:        totalFailures,
		FailuresByNode:       failuresByNode,
		FailuresByClass:      failuresByClass,
		FilterClass:          input.FilterClass,
		Threshold:            input.Threshold,
		UniqueNodesThreshold: input.UniqueNodesThreshold,
		TimeWindow:           input.WindowDuration,
		FailureHistory:       failureHistory,
		FirstFailureAt:       firstFailure,
		LastFailureAt:        lastFailure,
		TopFailingNode:       topFailingNode,
	}, nil
}
