// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/recidivism"
)

// errEmptyNodeHistoryIdentifier rejects a blank identifier before any history read.
var errEmptyNodeHistoryIdentifier = errors.New("identifier is required")

// nodeHistoryAdapter is the interface for the node history adapter (e.g. history module). Unexported like recidivismBackend.
// When set on the MCP server, node_history and node_history_batch use it; otherwise they return ErrNodeHistoryBackendNotConfigured.
type nodeHistoryAdapter interface {
	GetNodeHistory(ctx context.Context, params *NodeHistoryParams) (NodeHistoryResult, error)
}

// historyQueryProvider abstracts history query/last-event for the adapter (implemented by *history.Module and mocks in tests).
type historyQueryProvider interface {
	Query(ctx context.Context, filter history.QueryConditions) (int, []*history.NodeHistory, error)
	LastEvent(ctx context.Context, clusterID, hostname string, excludeEventTypes []string, includeEventTypes []string, tags map[string]string) (*history.NodeHistory, error)
}

// recidivismSummarizer judges recurrence for a history summary without
// counting a detection (implemented by *recidivism.Module and mocks in tests).
type recidivismSummarizer interface {
	RecidivistSummary(ctx context.Context, input recidivism.CheckRecidivistInput) (*recidivism.RecidivistStatus, error)
}

// nodeHistoryAdapterImpl implements nodeHistoryAdapter using the history module and optional recidivism module.
type nodeHistoryAdapterImpl struct {
	historyMod    historyQueryProvider
	recidivismMod recidivismSummarizer
}

// NewNodeHistoryAdapter returns a nodeHistoryAdapter that uses the given history module.
// If recidivismMod is non-nil, summary.is_recidivist is computed via recidivism; otherwise it is false.
func NewNodeHistoryAdapter(historyMod *history.Module, recidivismMod *recidivism.Module) nodeHistoryAdapter {
	if historyMod == nil {
		return nil
	}
	var backend recidivismSummarizer
	if recidivismMod != nil {
		backend = recidivismMod
	}
	return &nodeHistoryAdapterImpl{historyMod: historyMod, recidivismMod: backend}
}

// GetNodeHistory implements nodeHistoryAdapter by querying the history module and building NodeHistoryResult.
func (a *nodeHistoryAdapterImpl) GetNodeHistory(ctx context.Context, params *NodeHistoryParams) (NodeHistoryResult, error) {
	if strings.TrimSpace(params.Identifier) == "" {
		return NodeHistoryResult{}, errEmptyNodeHistoryIdentifier
	}
	lookback := defaultLookbackDays
	if params.LookbackDays != nil && *params.LookbackDays > 0 {
		lookback = *params.LookbackDays
	}
	// Default false: omit tickets, diagnostics, failure_details unless client explicitly sets include_* to true.
	includeTickets := params.IncludeTickets != nil && *params.IncludeTickets
	includeDiagnostics := params.IncludeDiagnostics != nil && *params.IncludeDiagnostics
	includeFailureDetails := params.IncludeFailureDetails != nil && *params.IncludeFailureDetails

	// When cluster_id is omitted, leave empty so the history module does not filter by cluster (search all clusters).
	clusterID := params.ClusterID
	idType := params.IdentifierType
	if idType == "" || idType == IdentifierTypeAuto {
		idType = IdentifierTypeHostname
	}

	// Time window: as_of_time or now, then lookback
	endTime := time.Now().UTC()
	if params.AsOfTime != "" {
		if t, err := time.Parse(time.RFC3339, params.AsOfTime); err == nil {
			endTime = t.UTC()
		}
	}
	// PostgreSQL stores microseconds. Round an exclusive upper bound up
	// so a row just before a fractional cutoff stays inside the window.
	if rem := endTime.Nanosecond() % int(time.Microsecond); rem != 0 {
		endTime = endTime.Add(time.Microsecond - time.Duration(rem))
	}
	if endTime.IsZero() {
		return NodeHistoryResult{}, errors.New("as_of_time cannot be the zero timestamp")
	}
	startTime := endTime.AddDate(0, 0, -lookback)

	// Resolve hostname (and optional serial) from identifier
	hostName := params.Identifier
	serialNumber := ""
	if idType == IdentifierTypeSerial {
		resolvedHost, err := a.resolveHostnameBySerial(ctx, params.Identifier, clusterID, endTime)
		if err != nil {
			return NodeHistoryResult{}, fmt.Errorf("resolve serial to hostname: %w", err)
		}
		if resolvedHost == "" {
			if clusterID != "" {
				return NodeHistoryResult{}, fmt.Errorf("no history found for serial %q in cluster %q", params.Identifier, clusterID)
			}
			return NodeHistoryResult{}, fmt.Errorf("no history found for serial %q", params.Identifier)
		}
		hostName = resolvedHost
		serialNumber = params.Identifier
	}

	// TODO:  Add pagination support for large results.
	filter := history.QueryConditions{
		Hostname:  hostName,
		ClusterID: clusterID,
		FromTime:  startTime,
		ToTime:    endTime,
		SortBy:    "occurred_at",
		SortOrder: "ASC",
		Limit:     1000,
		Offset:    0,
	}
	_, records, err := a.historyMod.Query(ctx, filter)
	if err != nil {
		return NodeHistoryResult{}, fmt.Errorf("query node history: %w", err)
	}

	// Current state from last event (any type) in the window
	currentState := "UNKNOWN"
	lastEvent, err := a.historyMod.LastEvent(ctx, clusterID, hostName, []string{}, []string{}, nil)
	if err == nil && lastEvent != nil {
		currentState = lastEvent.EventType
		switch currentState {
		case history.EXITED_BREAKFIX:
			currentState = "HEALTHY"
		case history.ENTERED_BREAKFIX:
			currentState = "IN_BREAKFIX"
		}
	}

	// Build events list (human-readable strings)
	events := make([]string, 0, len(records))
	for _, r := range records {
		triageClass := r.Tags["triage_class"]
		if triageClass == "" {
			triageClass = r.Tags["reason"]
		}
		line := r.OccurredAt.Format("2006-01-02 15:04") + " - " + r.EventType
		if triageClass != "" {
			line += ": " + triageClass
		}
		events = append(events, line)
	}

	// Summary: total breakfix entries (ENTERED_BREAKFIX count), total failures same, time in breakfix, recidivist
	enteredCount := 0
	var timeInBreakfixHours float64
	var lastEntered *history.NodeHistory
	for _, r := range records {
		if r.EventType == history.ENTERED_BREAKFIX {
			enteredCount++
			lastEntered = r
		} else if r.EventType == history.EXITED_BREAKFIX && lastEntered != nil {
			timeInBreakfixHours += r.OccurredAt.Sub(lastEntered.OccurredAt).Hours()
			lastEntered = nil
		}
	}
	if lastEntered != nil {
		timeInBreakfixHours += endTime.Sub(lastEntered.OccurredAt).Hours()
	}

	// Recurrence over the history window, ending at as_of_time when given,
	// under the tenant's configured thresholds; a failed check fails the
	// summary rather than reading false.
	isRecidivist := false
	if a.recidivismMod != nil && clusterID != "" {
		input := recidivism.CheckRecidivistInput{
			ClusterID:               clusterID,
			Hostname:                hostName,
			TimeWindow:              endTime.Sub(startTime).String(),
			SameClassCountThreshold: -1,
			Now:                     endTime,
		}
		if serialNumber != "" {
			input.StableIDField = "serial_number"
			input.DatacenterNodeID = serialNumber
		}
		status, err := a.recidivismMod.RecidivistSummary(ctx, input)
		if err != nil {
			return NodeHistoryResult{}, fmt.Errorf("recidivism summary: %w", err)
		}
		isRecidivist = status.IsRecidivist
	}

	// Recent tickets from records with ticket tag
	recentTickets := []NodeHistoryRecentTicket{}
	if includeTickets {
		seen := make(map[string]bool)
		for i := len(records) - 1; i >= 0; i-- {
			r := records[i]
			tid := r.Tags["ticket"]
			if tid != "" && !seen[tid] {
				seen[tid] = true
				status := r.Tags["status"]
				if status == "" {
					status = "UNKNOWN"
				}
				recentTickets = append(recentTickets, NodeHistoryRecentTicket{ID: tid, Status: status})
			}
		}
		// reverse so chronological (oldest first)
		for i, j := 0, len(recentTickets)-1; i < j; i, j = i+1, j-1 {
			recentTickets[i], recentTickets[j] = recentTickets[j], recentTickets[i]
		}
	}

	// Diagnostics: DIAGNOSED events
	// TODO:  Double-check DIAGNOSED tags against how DIAGNOSED is produced.
	diagnostics := []NodeHistoryDiagnosticEntry{}
	if includeDiagnostics {
		for _, r := range records {
			if r.EventType == history.DIAGNOSED {
				diagnostics = append(diagnostics, NodeHistoryDiagnosticEntry{
					Timestamp: r.OccurredAt.UTC().Format(time.RFC3339),
					Type:      r.Tags["component"],
					Result:    r.Tags["reason"],
				})
			}
		}
	}

	// Failure details: ENTERED_BREAKFIX (and optionally other) as raw records
	failureDetails := []NodeHistoryFailureDetail{}
	if includeFailureDetails {
		for _, r := range records {
			if r.EventType == history.ENTERED_BREAKFIX {
				failureDetails = append(failureDetails, NodeHistoryFailureDetail{
					ID:          r.ID,
					OccurredAt:  r.OccurredAt.UTC().Format(time.RFC3339),
					EventType:   r.EventType,
					Hostname:    r.Hostname,
					ClusterID:   r.ClusterID,
					WorkflowID:  r.WorkflowID,
					RunID:       r.RunID,
					BreakfixID:  r.BreakfixID,
					TriageClass: r.Tags["triage_class"],
					Reason:      r.Tags["reason"],
					Tags:        r.Tags,
				})
			}
		}
	}

	// When identifier was hostname, try to fill serial from first record's tags
	if serialNumber == "" && len(records) > 0 {
		serialNumber = records[0].Tags["serial_number"]
	}

	// History window: first_seen and last_seen from actual events (empty if no events)
	var firstSeen, lastSeen string
	if len(records) > 0 {
		firstSeen = records[0].OccurredAt.UTC().Format(time.RFC3339)
		lastSeen = records[len(records)-1].OccurredAt.UTC().Format(time.RFC3339)
	}

	// Hostname history: single entry for this node (history doesn't track hostname changes per serial)
	hostnameHistory := []NodeHistoryHostnameEntry{
		{
			Hostname:  hostName,
			FirstSeen: firstSeen,
			LastSeen:  lastSeen,
		},
	}

	return NodeHistoryResult{
		HostName:     hostName,
		SerialNumber: serialNumber,
		ClusterID:    clusterID,
		CurrentState: currentState,
		HistoryWindow: NodeHistoryHistoryWindow{
			FirstSeen:    firstSeen,
			LastSeen:     lastSeen,
			LookbackDays: lookback,
		},
		Events: events,
		Summary: NodeHistorySummary{
			TotalBreakfixEntries: enteredCount,
			TimeInBreakfixHours:  timeInBreakfixHours,
			IsRecidivist:         isRecidivist,
		},
		RecentTickets:   recentTickets,
		Diagnostics:     diagnostics,
		FailureDetails:  failureDetails,
		HostnameHistory: hostnameHistory,
	}, nil
}

// resolveHostnameBySerial finds the hostname of the latest record before the
// cutoff whose serial_number tag equals serial exactly, in the cluster when given.
func (a *nodeHistoryAdapterImpl) resolveHostnameBySerial(ctx context.Context, serial, clusterID string, before time.Time) (string, error) {
	filter := history.QueryConditions{
		ExactTags: map[string]string{"serial_number": serial},
		ToTime:    before,
		Limit:     1,
		SortBy:    "occurred_at",
		SortOrder: "DESC",
	}
	if clusterID != "" {
		filter.ClusterID = clusterID
	}
	_, records, err := a.historyMod.Query(ctx, filter)
	if err != nil {
		return "", err
	}
	if len(records) == 0 {
		return "", nil
	}
	return records[0].Hostname, nil
}
