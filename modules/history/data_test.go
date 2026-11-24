// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestHistory_CRUD(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	// BatchInsert
	runID := uuid.New().String()
	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			Hostname:   "xpu-h100-0000",
			RunID:      runID,
			WorkflowID: "wf-0000",
			ClusterID:  "cw-xxx-cs-001",
			EventType:  ENTERED_BREAKFIX,
			Tags: map[string]string{
				"reason": "drained",
			},
		},
		{
			Hostname:   "xpu-h100-0000",
			RunID:      runID,
			WorkflowID: "wf-0000",
			ClusterID:  "cw-xxx-cs-001",
			EventType:  DIAGNOSED,
			Tags: map[string]string{
				"component": "GPU",
			},
		},
	})
	if err != nil {
		t.Fatalf("failed inserting: %v", err)
	}

	// QueryBreakfix
	_, events, err := mod.QueryBreakfix(ctx, QueryConditions{
		Hostname:   "xpu-h100-0000",
		EventTypes: []string{ENTERED_BREAKFIX},
		SortBy:     "id",
		SortOrder:  "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying breakfix: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 record, got %v", len(events))
	}

	// Query
	_, events, err = mod.Query(ctx, QueryConditions{
		Hostname:  "xpu-h100-0000",
		SortBy:    "id",
		SortOrder: "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 record, got %v", len(events))
	}
	if events[0].Hostname != "xpu-h100-0000" || events[0].EventType != ENTERED_BREAKFIX ||
		len(events[0].Tags) != 1 || events[0].Tags["reason"] != "drained" ||
		events[0].BreakfixID == 0 || events[0].ID == 0 {
		t.Fatalf("unexpected event data: %v", events[0])
	}
	if events[1].Hostname != "xpu-h100-0000" || events[1].EventType != DIAGNOSED ||
		len(events[1].Tags) != 1 || events[1].Tags["component"] != "GPU" ||
		events[1].BreakfixID == 0 || events[1].ID == 0 {
		t.Fatalf("unexpected event data: %v", events[1])
	}

	// SetTagValues
	err = mod.SetTagValues(ctx, events[1].ID, map[string]string{
		"component": "fan",
		"details":   "running hot",
	})
	if err != nil {
		t.Fatalf("failed setting tag values: %v", err)
	}

	// SetBreakfixID
	err = mod.SetBreakfixID(ctx, events[0].ID, 1234)
	if err != nil {
		t.Fatalf("failed setting tag values: %v", err)
	}
	err = mod.SetBreakfixID(ctx, events[1].ID, 1234)
	if err != nil {
		t.Fatalf("failed setting tag values: %v", err)
	}

	// SetOccurredAt
	hourAgo := time.Now().Add(-time.Hour).Round(time.Second)
	err = mod.SetOccurredAt(ctx, events[0].ID, hourAgo)
	if err != nil {
		t.Fatalf("failed setting tag values: %v", err)
	}

	_, events, err = mod.Query(ctx, QueryConditions{
		Hostname:  "xpu-h100-0000",
		SortBy:    "id",
		SortOrder: "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying: %v", err)
	}
	if events[0].OccurredAt != hourAgo || events[0].BreakfixID != 1234 {
		t.Fatalf("unexpected event data: %v", events[0])
	}
	if len(events[1].Tags) != 2 || events[1].Tags["component"] != "fan" || events[1].Tags["details"] != "running hot" ||
		events[1].BreakfixID != 1234 {
		t.Fatalf("unexpected event data: %v", events[1])
	}

	// Insert
	err = mod.Insert(ctx, &NodeHistory{
		Hostname:   "xpu-h100-0000",
		RunID:      runID,
		WorkflowID: "wf-0000",
		ClusterID:  "cw-xxx-cs-001",
		EventType:  ASSIGNED_TO_PROVIDER,
		Tags: map[string]string{
			"reason":   "Replace fan",
			"ticket":   "CSP-12345",
			"status":   "OPEN",
			"resolved": "false",
		},
	})
	if err != nil {
		t.Fatalf("failed inserting: %v", err)
	}

	// CloseBreakfix
	time.Sleep(time.Second) // Must be done after last event
	err = mod.CloseBreakfix(ctx, 1234, time.Now())
	if err != nil {
		t.Fatalf("failed closing breakfix: %v", err)
	}
	_, events, err = mod.QueryBreakfix(ctx, QueryConditions{
		Hostname:   "xpu-h100-0000",
		EventTypes: []string{ASSIGNED_TO_PROVIDER},
		SortBy:     "id",
		SortOrder:  "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying: %v", err)
	}
	if len(events) != 5 {
		t.Fatalf("expected 5 record, got %v", len(events))
	}
	if events[2].EventType != ASSIGNED_TO_PROVIDER || events[2].Tags["resolved"] != "false" {
		t.Fatalf("unexpected event data: %v", events[2])
	}
	if events[3].EventType != ASSIGNED_TO_PROVIDER || events[3].Tags["resolved"] != "true" {
		t.Fatalf("unexpected event data: %v", events[3])
	}
	if events[4].EventType != EXITED_BREAKFIX {
		t.Fatalf("unexpected event data: %v", events[4])
	}

	// Delete
	err = mod.Delete(ctx, events[1].ID)
	if err != nil {
		t.Fatalf("failed deleting: %v", err)
	}
	_, events, err = mod.Query(ctx, QueryConditions{
		Hostname:  "xpu-h100-0000",
		SortBy:    "id",
		SortOrder: "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying: %v", err)
	}
	if len(events) != 4 {
		t.Fatalf("expected 4 record, got %v", len(events))
	}

	// DeleteBreakfix
	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			Hostname:   "xpu-h100-1111", // <- different hostname
			RunID:      runID,
			WorkflowID: "wf-1111",
			ClusterID:  "cw-xxx-cs-001",
			EventType:  ENTERED_BREAKFIX,
			Tags: map[string]string{
				"reason": "not responding",
			},
		},
	})
	if err != nil {
		t.Fatalf("failed inserting: %v", err)
	}
	err = mod.DeleteBreakfix(ctx, 1234)
	if err != nil {
		t.Fatalf("failed inserting: %v", err)
	}
	if err != nil {
		t.Fatalf("failed deleting breakfix: %v", err)
	}
	_, events, err = mod.Query(ctx, QueryConditions{
		Hostname:  "xpu-h100-0000",
		SortBy:    "id",
		SortOrder: "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("expected 0 record, got %v", len(events))
	}
	_, events, err = mod.Query(ctx, QueryConditions{
		Hostname:  "xpu-h100-1111",
		SortBy:    "id",
		SortOrder: "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 record, got %v", len(events))
	}
	if events[0].EventType != ENTERED_BREAKFIX || events[0].Hostname != "xpu-h100-1111" || events[0].BreakfixID == 1234 || events[0].BreakfixID == 0 {
		t.Fatalf("unexpected event data: %v", events[0])
	}
}

func TestHistory_BrokenNodesPageUsesLatestNonzeroBreakfix(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	baseTime := time.Date(2026, 7, 21, 12, 0, 0, 0, time.UTC)
	err = mod.SeedBatchInsert(ctx, []*NodeHistory{
		{Hostname: "node-a", EventType: ENTERED_BREAKFIX, BreakfixID: 10, OccurredAt: baseTime},
		{Hostname: "node-a", EventType: ASSIGNED_TO_ENGINEER, BreakfixID: 10, OccurredAt: baseTime.Add(time.Minute)},
		{Hostname: "node-a", EventType: ENTERED_BREAKFIX, BreakfixID: 20, OccurredAt: baseTime.Add(2 * time.Minute)},
		{Hostname: "node-a", EventType: ASSIGNED_TO_OPERATOR, BreakfixID: 20, OccurredAt: baseTime.Add(3 * time.Minute)},
		{Hostname: "node-b", EventType: ENTERED_BREAKFIX, BreakfixID: 30, OccurredAt: baseTime},
		{Hostname: "node-b", EventType: EXITED_BREAKFIX, BreakfixID: 30, OccurredAt: baseTime.Add(time.Minute)},
		{Hostname: "node-c", EventType: ENTERED_BREAKFIX, BreakfixID: 40, OccurredAt: baseTime},
		{Hostname: "node-c", EventType: ASSIGNED_TO_ENGINEER, BreakfixID: 40, OccurredAt: baseTime.Add(time.Minute)},
		{Hostname: "node-without-breakfix", EventType: SEEN, OccurredAt: baseTime},
	})
	if err != nil {
		t.Fatalf("failed to seed history: %v", err)
	}

	totalCount, rows, err := mod.BrokenNodesPage(ctx, BrokenNodesQuery{Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("BrokenNodesPage() failed: %v", err)
	}
	wantBreakfixes := map[string]int{
		"node-a": 20,
		"node-c": 40,
	}
	if totalCount != len(wantBreakfixes) || len(rows) != len(wantBreakfixes) {
		t.Fatalf("BrokenNodesPage() total=%d rows=%+v, want %v", totalCount, rows, wantBreakfixes)
	}
	for _, row := range rows {
		wantBreakfixID, ok := wantBreakfixes[row.Hostname]
		if !ok || wantBreakfixID != row.BreakfixID {
			t.Fatalf("BrokenNodesPage() returned unexpected row %+v, want %v", row, wantBreakfixes)
		}
	}
}

func tenantScopedContext(parent context.Context, tenantUUID uuid.UUID) context.Context {
	return tenant.NewContext(parent, &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
	})
}

func TestHistory_DistinctEventTypes(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	ctxA := tenantScopedContext(t.Context(), uuid.New())
	ctxB := tenantScopedContext(t.Context(), uuid.New())
	err = mod.BatchInsert(ctxA, []*NodeHistory{
		{Hostname: "node-a", EventType: SEEN},
		{Hostname: "node-b", EventType: SEEN},
		{Hostname: "node-a", EventType: UNSEEN},
	})
	if err != nil {
		t.Fatalf("seed tenant A: %v", err)
	}
	err = mod.BatchInsert(ctxB, []*NodeHistory{
		{Hostname: "node-a", EventType: GPURTM_FAILURE_PREDICTED},
	})
	if err != nil {
		t.Fatalf("seed tenant B: %v", err)
	}

	eventTypes, err := mod.DistinctEventTypes(ctxA)
	if err != nil {
		t.Fatalf("DistinctEventTypes() failed: %v", err)
	}
	want := map[string]bool{
		SEEN:   true,
		UNSEEN: true,
	}
	if len(eventTypes) != len(want) {
		t.Fatalf("DistinctEventTypes() = %v, want %v", eventTypes, want)
	}
	for _, eventType := range eventTypes {
		if !want[eventType] {
			t.Fatalf("DistinctEventTypes() = %v, want %v", eventTypes, want)
		}
	}
}

func TestHistory_DistinctTagKeysUsesRecentTenantScopedEvents(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := tenantScopedContext(t.Context(), tenantA)
	ctxB := tenantScopedContext(t.Context(), tenantB)
	now := time.Now().UTC()

	err = mod.BatchInsert(ctxA, []*NodeHistory{
		{
			Hostname:   "tag-key-node-a",
			ClusterID:  "cluster-a",
			EventType:  DIAGNOSED,
			OccurredAt: now.Add(-time.Hour),
			Tags: map[string]string{
				"recent": "true",
				"shared": "true",
			},
		},
		{
			Hostname:   "tag-key-node-a-old",
			ClusterID:  "cluster-a",
			EventType:  DIAGNOSED,
			OccurredAt: now.Add(-31 * 24 * time.Hour),
			Tags: map[string]string{
				"old_only": "true",
			},
		},
		{
			Hostname:   "tag-key-node-a-empty",
			ClusterID:  "cluster-a",
			EventType:  DIAGNOSED,
			OccurredAt: now.Add(-time.Hour),
			Tags:       map[string]string{},
		},
	})
	if err != nil {
		t.Fatalf("seed tenant A: %v", err)
	}
	err = mod.BatchInsert(ctxB, []*NodeHistory{
		{
			Hostname:   "tag-key-node-b",
			ClusterID:  "cluster-a",
			EventType:  DIAGNOSED,
			OccurredAt: now.Add(-time.Hour),
			Tags: map[string]string{
				"tenant_b_only": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("seed tenant B: %v", err)
	}

	keys, err := mod.DistinctTagKeys(ctxA)
	if err != nil {
		t.Fatalf("distinct tag keys: %v", err)
	}

	want := map[string]bool{
		"recent": true,
		"shared": true,
	}
	if len(keys) != len(want) {
		t.Fatalf("DistinctTagKeys() = %v, want only recent tenant A keys", keys)
	}
	for _, key := range keys {
		if !want[key] {
			t.Fatalf("DistinctTagKeys() = %v, want only recent tenant A keys", keys)
		}
	}
}

func TestHistory_QueryResolvesTenantScope(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxDefault := t.Context()
	ctxA := tenantScopedContext(ctxDefault, tenantA)
	ctxB := tenantScopedContext(ctxDefault, tenantB)
	baseTime := time.Date(2024, 4, 1, 12, 0, 0, 0, time.UTC)
	hostname := "tenant-query-node"
	clusterID := "cluster-1"

	err = mod.BatchInsert(ctxDefault, []*NodeHistory{
		{Hostname: hostname, ClusterID: clusterID, EventType: DIAGNOSED, OccurredAt: baseTime, Tags: map[string]string{"tenant": "default"}},
	})
	if err != nil {
		t.Fatalf("seed default tenant: %v", err)
	}
	err = mod.BatchInsert(ctxA, []*NodeHistory{
		{Hostname: hostname, ClusterID: clusterID, EventType: DIAGNOSED, OccurredAt: baseTime.Add(time.Minute), Tags: map[string]string{"tenant": "a"}},
	})
	if err != nil {
		t.Fatalf("seed tenant A: %v", err)
	}
	err = mod.BatchInsert(ctxB, []*NodeHistory{
		{Hostname: hostname, ClusterID: clusterID, EventType: DIAGNOSED, OccurredAt: baseTime.Add(2 * time.Minute), Tags: map[string]string{"tenant": "b"}},
	})
	if err != nil {
		t.Fatalf("seed tenant B: %v", err)
	}

	_, recordsA, err := mod.Query(ctxA, QueryConditions{
		Hostname:  hostname,
		ClusterID: clusterID,
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("tenant A query failed: %v", err)
	}
	if len(recordsA) != 1 || recordsA[0].Tags["tenant"] != "a" {
		t.Fatalf("tenant A query = %+v, want only tenant A row", recordsA)
	}

	_, backgroundRecords, err := mod.Query(context.Background(), QueryConditions{
		Hostname:  hostname,
		ClusterID: clusterID,
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("background query failed: %v", err)
	}
	if len(backgroundRecords) != 1 || backgroundRecords[0].Tags["tenant"] != "default" {
		t.Fatalf("background query = %+v, want default-tenant row", backgroundRecords)
	}

	_, recordsB, err := mod.Query(ctxB, QueryConditions{
		Hostname:  hostname,
		ClusterID: clusterID,
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("tenant B query failed: %v", err)
	}
	if len(recordsB) != 1 || recordsB[0].Tags["tenant"] != "b" {
		t.Fatalf("tenant B query = %+v, want only tenant B row", recordsB)
	}
}

// ExactTags matches a value literally and case-sensitively, so _, %, a
// backslash and letter case select only the identical value, while Tags keeps
// its case-insensitive ILIKE patterns.
func TestHistory_QueryExactTags(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}
	baseTime := time.Date(2024, 4, 1, 12, 0, 0, 0, time.UTC)
	serials := map[string]string{
		"host-a": "SN_1%",
		"host-b": "SNX1-tail",
		"host-c": "sn_1%",
		"host-d": `A\B`,
		"host-e": "AB",
	}
	var records []*NodeHistory
	for host, serial := range serials {
		records = append(records, &NodeHistory{Hostname: host, ClusterID: "cluster-1", EventType: DIAGNOSED, OccurredAt: baseTime, Tags: map[string]string{"serial_number": serial}})
	}
	if err := mod.BatchInsert(ctx, records); err != nil {
		t.Fatalf("seed: %v", err)
	}
	hosts := func(filter QueryConditions) string {
		t.Helper()
		filter.SortBy, filter.SortOrder = "hostname", "asc"
		_, got, err := mod.Query(ctx, filter)
		if err != nil {
			t.Fatalf("Query(%+v): %v", filter, err)
		}
		names := make([]string, len(got))
		for i, r := range got {
			names[i] = r.Hostname
		}
		return fmt.Sprint(names)
	}
	for _, tc := range []struct {
		filter QueryConditions
		want   string
	}{
		{QueryConditions{ExactTags: map[string]string{"serial_number": "SN_1%"}}, "[host-a]"},
		{QueryConditions{ExactTags: map[string]string{"serial_number": "sn_1%"}}, "[host-c]"},
		{QueryConditions{ExactTags: map[string]string{"serial_number": `A\B`}}, "[host-d]"},
		{QueryConditions{ExactTags: map[string]string{"serial_number": "SN"}}, "[]"},
		{QueryConditions{Tags: map[string]string{"serial_number": "SN_1%"}}, "[host-a host-b host-c]"},
		{QueryConditions{Tags: map[string]string{"serial_number": `A\B`}}, "[host-e]"},
	} {
		if got := hosts(tc.filter); got != tc.want {
			t.Errorf("tags %v exact %v = %s, want %s", tc.filter.Tags, tc.filter.ExactTags, got, tc.want)
		}
	}
	if _, _, err := mod.Query(ctx, QueryConditions{ExactTags: map[string]string{"bad-key": "x"}}); err == nil {
		t.Error("Query with an invalid ExactTags key succeeded, want an error")
	}
}

func TestHistory_BrokenNodesResolvesTenantScope(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	tenantA := uuid.New()
	tenantB := uuid.New()
	ctxA := tenantScopedContext(t.Context(), tenantA)
	ctxB := tenantScopedContext(t.Context(), tenantB)
	baseTime := time.Date(2024, 4, 2, 12, 0, 0, 0, time.UTC)
	hostname := "broken-node"
	clusterID := "cluster-1"

	err = mod.BatchInsert(ctxA, []*NodeHistory{
		{Hostname: hostname, ClusterID: clusterID, EventType: ENTERED_BREAKFIX, OccurredAt: baseTime, Tags: map[string]string{"reason": "tenant-a", "tenant": "a"}},
		{Hostname: hostname, ClusterID: clusterID, EventType: ASSIGNED_TO_ENGINEER, OccurredAt: baseTime.Add(time.Minute), Tags: map[string]string{"ticket": "A-1", "status": "OPEN", "tenant": "a"}},
	})
	if err != nil {
		t.Fatalf("seed tenant A broken node: %v", err)
	}
	err = mod.BatchInsert(ctxB, []*NodeHistory{
		{Hostname: hostname, ClusterID: clusterID, EventType: ENTERED_BREAKFIX, OccurredAt: baseTime, Tags: map[string]string{"reason": "tenant-b", "tenant": "b"}},
		{Hostname: hostname, ClusterID: clusterID, EventType: ASSIGNED_TO_ENGINEER, OccurredAt: baseTime.Add(time.Minute), Tags: map[string]string{"ticket": "B-1", "status": "OPEN", "tenant": "b"}},
	})
	if err != nil {
		t.Fatalf("seed tenant B broken node: %v", err)
	}

	breakfixIDForTenant := func(ctx context.Context, tenantName string) int {
		t.Helper()

		_, records, queryErr := mod.Query(ctx, QueryConditions{
			Hostname:   hostname,
			ClusterID:  clusterID,
			EventTypes: []string{ASSIGNED_TO_ENGINEER},
			Limit:      10,
		})
		if queryErr != nil {
			t.Fatalf("query tenant %s assigned event: %v", tenantName, queryErr)
		}
		if len(records) != 1 {
			t.Fatalf("tenant %s assigned events = %+v, want exactly one", tenantName, records)
		}
		if records[0].Tags["tenant"] != tenantName {
			t.Fatalf("tenant %s assigned event leaked tags: %+v", tenantName, records[0].Tags)
		}
		return records[0].BreakfixID
	}
	breakfixA := breakfixIDForTenant(ctxA, "a")
	breakfixB := breakfixIDForTenant(ctxB, "b")
	if breakfixA == breakfixB {
		t.Fatalf("tenant A and tenant B unexpectedly shared breakfix ID %d", breakfixA)
	}

	brokenA, err := mod.BrokenNodes(ctxA)
	if err != nil {
		t.Fatalf("tenant A BrokenNodes failed: %v", err)
	}
	if len(brokenA) != 1 || brokenA[breakfixA] == nil {
		t.Fatalf("tenant A BrokenNodes returned %+v, want only breakfix %d", brokenA, breakfixA)
	}

	totalCount, rows, err := mod.BrokenNodesPage(ctxA, BrokenNodesQuery{
		Page:     1,
		PageSize: 10,
	})
	if err != nil {
		t.Fatalf("tenant A BrokenNodesPage failed: %v", err)
	}
	if totalCount != 1 || len(rows) != 1 || rows[0].BreakfixID != breakfixA || rows[0].Tags["tenant"] != "a" {
		t.Fatalf("tenant A BrokenNodesPage total=%d rows=%+v, want only breakfix %d", totalCount, rows, breakfixA)
	}

	summaries, groupedRows, err := mod.BrokenNodesGroupedPage(ctxA, BrokenNodesQuery{
		Page:     1,
		PageSize: 10,
		GroupBy:  "event_type",
	})
	if err != nil {
		t.Fatalf("tenant A BrokenNodesGroupedPage failed: %v", err)
	}
	if len(summaries) != 1 || summaries[0].Value != ASSIGNED_TO_ENGINEER || summaries[0].TotalRows != 1 {
		t.Fatalf("tenant A BrokenNodesGroupedPage summaries=%+v, want one %s group", summaries, ASSIGNED_TO_ENGINEER)
	}
	if len(groupedRows) != 1 || groupedRows[0].BreakfixID != breakfixA || groupedRows[0].Tags["tenant"] != "a" {
		t.Fatalf("tenant A BrokenNodesGroupedPage rows=%+v, want only breakfix %d", groupedRows, breakfixA)
	}

	eventsByBreakfixID, err := mod.EventsByBreakfixIDs(ctxA, []int{breakfixA, breakfixB})
	if err != nil {
		t.Fatalf("tenant A EventsByBreakfixIDs failed: %v", err)
	}
	if len(eventsByBreakfixID) != 1 {
		t.Fatalf("tenant A EventsByBreakfixIDs returned %+v, want one breakfix", eventsByBreakfixID)
	}
	if _, leaked := eventsByBreakfixID[breakfixB]; leaked {
		t.Fatalf("tenant A EventsByBreakfixIDs leaked tenant B breakfix %d: %+v", breakfixB, eventsByBreakfixID[breakfixB])
	}
	eventsA := eventsByBreakfixID[breakfixA]
	if len(eventsA) != 2 {
		t.Fatalf("tenant A EventsByBreakfixIDs returned %d events, want 2", len(eventsA))
	}
	for _, event := range eventsA {
		if event.Tags["tenant"] != "a" {
			t.Fatalf("tenant A EventsByBreakfixIDs leaked event: %+v", event)
		}
	}
}

func TestHistory_MutationsRespectTenantScope(t *testing.T) {
	type seededHistory struct {
		mod         *Module
		ctxA        context.Context
		ctxB        context.Context
		baseTime    time.Time
		hostname    string
		clusterID   string
		breakfixID  int
		enteredID   int
		diagnosedID int
	}

	setup := func(t *testing.T) seededHistory {
		t.Helper()

		mod, err := NewModuleForTest(t)
		if err != nil {
			t.Fatalf("couldn't instantiate module: %v", err)
		}

		tenantA := uuid.New()
		tenantB := uuid.New()
		ctxA := tenantScopedContext(t.Context(), tenantA)
		ctxB := tenantScopedContext(t.Context(), tenantB)
		baseTime := time.Date(2024, 4, 3, 12, 0, 0, 0, time.UTC)
		hostname := "tenant-mutation-node"
		clusterID := "cluster-1"

		err = mod.BatchInsert(ctxA, []*NodeHistory{
			{Hostname: hostname, ClusterID: clusterID, EventType: ENTERED_BREAKFIX, OccurredAt: baseTime, Tags: map[string]string{"reason": "entry"}},
			{Hostname: hostname, ClusterID: clusterID, EventType: DIAGNOSED, OccurredAt: baseTime.Add(time.Minute), Tags: map[string]string{"component": "gpu"}},
		})
		if err != nil {
			t.Fatalf("seed tenant A history: %v", err)
		}

		_, records, err := mod.Query(ctxA, QueryConditions{
			Hostname:  hostname,
			ClusterID: clusterID,
			SortBy:    "occurred_at",
			SortOrder: "ASC",
			Limit:     10,
		})
		if err != nil {
			t.Fatalf("query tenant A records: %v", err)
		}
		if len(records) != 2 {
			t.Fatalf("expected 2 tenant A records, got %d", len(records))
		}

		return seededHistory{
			mod:         mod,
			ctxA:        ctxA,
			ctxB:        ctxB,
			baseTime:    baseTime,
			hostname:    hostname,
			clusterID:   clusterID,
			breakfixID:  records[0].BreakfixID,
			enteredID:   records[0].ID,
			diagnosedID: records[1].ID,
		}
	}

	fetchByID := func(t *testing.T, h seededHistory, id int) (*NodeHistory, bool) {
		t.Helper()

		_, records, err := h.mod.Query(h.ctxA, QueryConditions{
			ID:    id,
			Limit: 10,
		})
		if err != nil {
			t.Fatalf("query record %d: %v", id, err)
		}
		if len(records) == 0 {
			return nil, false
		}
		if len(records) != 1 {
			t.Fatalf("query record %d returned %d rows", id, len(records))
		}
		return records[0], true
	}

	assertUnchanged := func(t *testing.T, h seededHistory) {
		t.Helper()

		_, records, err := h.mod.Query(h.ctxA, QueryConditions{
			Hostname:  h.hostname,
			ClusterID: h.clusterID,
			SortBy:    "occurred_at",
			SortOrder: "ASC",
			Limit:     10,
		})
		if err != nil {
			t.Fatalf("query unchanged tenant A history: %v", err)
		}
		if len(records) != 2 {
			t.Fatalf("wrong-tenant mutation changed row count: %+v", records)
		}
		diagnosed, ok := fetchByID(t, h, h.diagnosedID)
		if !ok {
			t.Fatal("wrong-tenant mutation deleted diagnosed row")
		}
		if diagnosed.Tags["leak"] != "" {
			t.Fatalf("wrong-tenant mutation changed tags: %+v", diagnosed.Tags)
		}
		if !diagnosed.OccurredAt.Equal(h.baseTime.Add(time.Minute)) {
			t.Fatalf("wrong-tenant mutation changed occurred_at to %v", diagnosed.OccurredAt)
		}
		if diagnosed.BreakfixID != h.breakfixID {
			t.Fatalf("wrong-tenant mutation changed breakfix_id to %d", diagnosed.BreakfixID)
		}
		if diagnosed.ClusterID != h.clusterID {
			t.Fatalf("wrong-tenant mutation changed cluster_id to %q", diagnosed.ClusterID)
		}
	}

	tests := []struct {
		name           string
		wrongTenant    func(seededHistory) error
		matchingTenant func(seededHistory) error
		assertApplied  func(*testing.T, seededHistory)
	}{
		{
			name: "Delete",
			wrongTenant: func(h seededHistory) error {
				return h.mod.Delete(h.ctxB, h.diagnosedID)
			},
			matchingTenant: func(h seededHistory) error {
				return h.mod.Delete(h.ctxA, h.diagnosedID)
			},
			assertApplied: func(t *testing.T, h seededHistory) {
				if _, ok := fetchByID(t, h, h.diagnosedID); ok {
					t.Fatal("matching-tenant Delete left diagnosed row")
				}
				if _, ok := fetchByID(t, h, h.enteredID); !ok {
					t.Fatal("matching-tenant Delete removed unrelated entered row")
				}
			},
		},
		{
			name: "DeleteBreakfix",
			wrongTenant: func(h seededHistory) error {
				return h.mod.DeleteBreakfix(h.ctxB, h.breakfixID)
			},
			matchingTenant: func(h seededHistory) error {
				return h.mod.DeleteBreakfix(h.ctxA, h.breakfixID)
			},
			assertApplied: func(t *testing.T, h seededHistory) {
				_, records, err := h.mod.Query(h.ctxA, QueryConditions{
					Hostname:  h.hostname,
					ClusterID: h.clusterID,
					Limit:     10,
				})
				if err != nil {
					t.Fatalf("query after matching-tenant DeleteBreakfix: %v", err)
				}
				if len(records) != 0 {
					t.Fatalf("matching-tenant DeleteBreakfix left records: %+v", records)
				}
			},
		},
		{
			name: "SetTagValues",
			wrongTenant: func(h seededHistory) error {
				return h.mod.SetTagValues(h.ctxB, h.diagnosedID, map[string]string{"leak": "no"})
			},
			matchingTenant: func(h seededHistory) error {
				return h.mod.SetTagValues(h.ctxA, h.diagnosedID, map[string]string{"updated": "yes"})
			},
			assertApplied: func(t *testing.T, h seededHistory) {
				diagnosed, ok := fetchByID(t, h, h.diagnosedID)
				if !ok {
					t.Fatal("matching-tenant SetTagValues deleted diagnosed row")
				}
				if diagnosed.Tags["updated"] != "yes" {
					t.Fatalf("matching-tenant SetTagValues did not update tags: %+v", diagnosed.Tags)
				}
			},
		},
		{
			name: "SetOccurredAt",
			wrongTenant: func(h seededHistory) error {
				return h.mod.SetOccurredAt(h.ctxB, h.diagnosedID, h.baseTime.Add(2*time.Hour))
			},
			matchingTenant: func(h seededHistory) error {
				return h.mod.SetOccurredAt(h.ctxA, h.diagnosedID, h.baseTime.Add(2*time.Hour))
			},
			assertApplied: func(t *testing.T, h seededHistory) {
				diagnosed, ok := fetchByID(t, h, h.diagnosedID)
				if !ok {
					t.Fatal("matching-tenant SetOccurredAt deleted diagnosed row")
				}
				if !diagnosed.OccurredAt.Equal(h.baseTime.Add(2 * time.Hour)) {
					t.Fatalf("matching-tenant SetOccurredAt set %v", diagnosed.OccurredAt)
				}
			},
		},
		{
			name: "SetBreakfixID",
			wrongTenant: func(h seededHistory) error {
				return h.mod.SetBreakfixID(h.ctxB, h.diagnosedID, h.breakfixID+100)
			},
			matchingTenant: func(h seededHistory) error {
				return h.mod.SetBreakfixID(h.ctxA, h.diagnosedID, h.breakfixID+100)
			},
			assertApplied: func(t *testing.T, h seededHistory) {
				diagnosed, ok := fetchByID(t, h, h.diagnosedID)
				if !ok {
					t.Fatal("matching-tenant SetBreakfixID deleted diagnosed row")
				}
				if diagnosed.BreakfixID != h.breakfixID+100 {
					t.Fatalf("matching-tenant SetBreakfixID set %d", diagnosed.BreakfixID)
				}
			},
		},
		{
			name: "SetClusterID",
			wrongTenant: func(h seededHistory) error {
				return h.mod.SetClusterID(h.ctxB, h.diagnosedID, "tenant-b-cluster")
			},
			matchingTenant: func(h seededHistory) error {
				return h.mod.SetClusterID(h.ctxA, h.diagnosedID, "tenant-a-cluster")
			},
			assertApplied: func(t *testing.T, h seededHistory) {
				diagnosed, ok := fetchByID(t, h, h.diagnosedID)
				if !ok {
					t.Fatal("matching-tenant SetClusterID deleted diagnosed row")
				}
				if diagnosed.ClusterID != "tenant-a-cluster" {
					t.Fatalf("matching-tenant SetClusterID set %q", diagnosed.ClusterID)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := setup(t)
			if err := tc.wrongTenant(h); err != nil {
				t.Fatalf("wrong-tenant %s returned error: %v", tc.name, err)
			}
			assertUnchanged(t, h)

			if err := tc.matchingTenant(h); err != nil {
				t.Fatalf("matching-tenant %s returned error: %v", tc.name, err)
			}
			tc.assertApplied(t, h)
		})
	}
}

func TestHistory_BrokenNodeCountOverTime(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	t.Run("broken_count", func(t *testing.T) {
		// Create test data with known timeline
		baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)

		// Node 1: Enters breakfix at baseTime, exits at baseTime+2h
		// Node 2: Enters breakfix at baseTime+1h, no exit
		// Node 3: Enters breakfix at baseTime+3h, exits at baseTime+4h
		err := mod.BatchInsert(ctx, []*NodeHistory{
			// Node 1 timeline
			{
				OccurredAt: baseTime,
				Hostname:   "node-001",
				ClusterID:  "cluster-001",
				WorkflowID: "wf-001",
				EventType:  ENTERED_BREAKFIX,
			},
			{
				OccurredAt: baseTime.Add(2 * time.Hour),
				Hostname:   "node-001",
				ClusterID:  "cluster-001",
				WorkflowID: "wf-001",
				EventType:  EXITED_BREAKFIX,
			},
			// Node 2 timeline
			{
				OccurredAt: baseTime.Add(1 * time.Hour),
				Hostname:   "node-002",
				ClusterID:  "cluster-001",
				WorkflowID: "wf-002",
				EventType:  ENTERED_BREAKFIX,
			},
			// Node 3 timeline
			{
				OccurredAt: baseTime.Add(3 * time.Hour),
				Hostname:   "node-003",
				ClusterID:  "cluster-001",
				WorkflowID: "wf-003",
				EventType:  ENTERED_BREAKFIX,
			},
			{
				OccurredAt: baseTime.Add(4 * time.Hour),
				Hostname:   "node-003",
				ClusterID:  "cluster-001",
				WorkflowID: "wf-003",
				EventType:  EXITED_BREAKFIX,
			},
		})
		if err != nil {
			t.Fatalf("failed to insert test data: %v", err)
		}

		// Test the function with 1-hour buckets over 5 hours
		start := baseTime
		end := baseTime.Add(5 * time.Hour)
		bucketSize := 1 * time.Hour

		counts, err := mod.BrokenNodeCountOverTime(ctx, start, end, bucketSize)
		if err != nil {
			t.Fatalf("BrokenNodeCountOverTime failed: %v", err)
		}

		// Expected counts at each hour:
		// Hour 0: Node 1 in breakfix = 1 node
		// Hour 1: Node 1 + Node 2 in breakfix = 2 nodes
		// Hour 2: Node 2 in breakfix (Node 1 exited) = 1 node
		// Hour 3: Node 2 + Node 3 in breakfix = 2 nodes
		// Hour 4: Node 2 in breakfix (Node 3 exited) = 1 node
		expected := []int{1, 2, 1, 2, 1}

		if len(counts) != len(expected) {
			t.Fatalf("Expected %d counts, got %d", len(expected), len(counts))
		}

		for i, expectedCount := range expected {
			if counts[i] != expectedCount {
				t.Errorf("Hour %d: expected %d nodes in breakfix, got %d", i, expectedCount, counts[i])
			}
		}
	})

	t.Run("with_timestamps", func(t *testing.T) {
		_, err := mod.pool.Exec(ctx, "DELETE FROM node_history")
		if err != nil {
			t.Fatalf("failed to clean up: %v", err)
		}

		baseTime := time.Date(2023, 2, 1, 12, 0, 0, 0, time.UTC)
		err = mod.BatchInsert(ctx, []*NodeHistory{
			{
				OccurredAt: baseTime,
				Hostname:   "node-004",
				ClusterID:  "cluster-002",
				WorkflowID: "wf-004",
				EventType:  ENTERED_BREAKFIX,
			},
		})
		if err != nil {
			t.Fatalf("failed to insert test data: %v", err)
		}

		start := baseTime
		end := baseTime.Add(3 * time.Hour)
		bucketSize := 1 * time.Hour

		timestamps, counts, err := mod.BrokenNodeCountOverTimeWithTimestamps(ctx, start, end, bucketSize)
		if err != nil {
			t.Fatalf("BrokenNodeCountOverTimeWithTimestamps failed: %v", err)
		}

		if len(timestamps) != len(counts) {
			t.Fatalf("Timestamps and counts should have same length")
		}

		if len(counts) != 3 {
			t.Fatalf("Expected 3 buckets, got %d", len(counts))
		}

		// All buckets should have 1 node (never exited)
		for i, count := range counts {
			if count != 1 {
				t.Errorf("Bucket %d: expected 1 node, got %d", i, count)
			}
		}

		// Check timestamps are correct
		expectedTimes := []time.Time{
			baseTime,
			baseTime.Add(1 * time.Hour),
			baseTime.Add(2 * time.Hour),
		}
		for i, expectedTime := range expectedTimes {
			if !timestamps[i].Equal(expectedTime) {
				t.Errorf("Timestamp %d: expected %v, got %v", i, expectedTime, timestamps[i])
			}
		}
	})
}

func TestHistory_OverTimeQueries_EdgeCases(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("BrokenNodeCount", func(t *testing.T) {
		// Test empty data
		counts, err := mod.BrokenNodeCountOverTime(ctx, baseTime, baseTime.Add(2*time.Hour), time.Hour)
		if err != nil {
			t.Fatalf("Failed with empty data: %v", err)
		}
		if len(counts) != 2 || counts[0] != 0 || counts[1] != 0 {
			t.Fatalf("Expected [0, 0] for empty data, got %v", counts)
		}

		// Test invalid time range
		_, err = mod.BrokenNodeCountOverTime(ctx, baseTime.Add(time.Hour), baseTime, time.Hour)
		if err == nil {
			t.Fatal("Expected error for invalid time range")
		}

		// Test invalid bucket size
		_, err = mod.BrokenNodeCountOverTime(ctx, baseTime, baseTime.Add(time.Hour), 0)
		if err == nil {
			t.Fatal("Expected error for zero bucket size")
		}

		// Test same start and end time
		counts, err = mod.BrokenNodeCountOverTime(ctx, baseTime, baseTime, time.Hour)
		if err != nil {
			t.Fatalf("Failed with same start/end time: %v", err)
		}
		if len(counts) != 0 {
			t.Fatalf("Expected empty result for same start/end time, got %v", counts)
		}
	})

	t.Run("EventCountByType", func(t *testing.T) {
		// Test empty data
		timestamps, series, err := mod.EventCountOverTimeByType(ctx, baseTime, baseTime.Add(2*time.Hour), time.Hour, []string{ENTERED_BREAKFIX})
		if err != nil {
			t.Fatalf("Failed with empty data: %v", err)
		}
		if len(timestamps) != 2 {
			t.Fatalf("Expected 2 timestamps, got %d", len(timestamps))
		}
		if series[ENTERED_BREAKFIX][0] != 0 || series[ENTERED_BREAKFIX][1] != 0 {
			t.Fatalf("Expected [0, 0] for empty data, got %v", series[ENTERED_BREAKFIX])
		}

		// Test invalid time range
		_, _, err = mod.EventCountOverTimeByType(ctx, baseTime.Add(time.Hour), baseTime, time.Hour, []string{ENTERED_BREAKFIX})
		if err == nil {
			t.Fatal("Expected error for invalid time range")
		}

		// Test invalid bucket size
		_, _, err = mod.EventCountOverTimeByType(ctx, baseTime, baseTime.Add(time.Hour), 0, []string{ENTERED_BREAKFIX})
		if err == nil {
			t.Fatal("Expected error for zero bucket size")
		}

		// Test empty event types
		_, _, err = mod.EventCountOverTimeByType(ctx, baseTime, baseTime.Add(time.Hour), time.Hour, []string{})
		if err == nil {
			t.Fatal("Expected error for empty event types")
		}

		// Test same start and end time
		timestamps, _, err = mod.EventCountOverTimeByType(ctx, baseTime, baseTime, time.Hour, []string{ENTERED_BREAKFIX})
		if err != nil {
			t.Fatalf("Failed with same start/end time: %v", err)
		}
		if len(timestamps) != 0 {
			t.Fatalf("Expected empty result for same start/end time, got %d timestamps", len(timestamps))
		}
	})
}

func TestHistory_EventCountOverTimeByType(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)

	// Insert test events of different types at different times
	err = mod.BatchInsert(ctx, []*NodeHistory{
		{OccurredAt: baseTime, Hostname: "node-001", ClusterID: "cluster-001", EventType: ENTERED_BREAKFIX},
		{OccurredAt: baseTime.Add(10 * time.Minute), Hostname: "node-001", ClusterID: "cluster-001", EventType: DIAGNOSED},
		{OccurredAt: baseTime.Add(30 * time.Minute), Hostname: "node-002", ClusterID: "cluster-001", EventType: ENTERED_BREAKFIX},
		{OccurredAt: baseTime.Add(1 * time.Hour), Hostname: "node-001", ClusterID: "cluster-001", EventType: EXITED_BREAKFIX},
		{OccurredAt: baseTime.Add(90 * time.Minute), Hostname: "node-002", ClusterID: "cluster-001", EventType: DIAGNOSED},
		{OccurredAt: baseTime.Add(2 * time.Hour), Hostname: "node-002", ClusterID: "cluster-001", EventType: EXITED_BREAKFIX},
	})
	if err != nil {
		t.Fatalf("BatchInsert failed: %v", err)
	}

	// Test with multiple event types
	timestamps, series, err := mod.EventCountOverTimeByType(ctx, baseTime, baseTime.Add(3*time.Hour), time.Hour, []string{ENTERED_BREAKFIX, EXITED_BREAKFIX, DIAGNOSED})
	if err != nil {
		t.Fatalf("EventCountOverTimeByType failed: %v", err)
	}

	// Should have 3 buckets
	if len(timestamps) != 3 {
		t.Fatalf("Expected 3 timestamps, got %d", len(timestamps))
	}

	// Check that all requested event types are present
	for _, et := range []string{ENTERED_BREAKFIX, EXITED_BREAKFIX, DIAGNOSED} {
		if _, ok := series[et]; !ok {
			t.Errorf("Missing event type %s in series", et)
		}
		if len(series[et]) != 3 {
			t.Errorf("Event type %s: expected 3 buckets, got %d", et, len(series[et]))
		}
	}

	// Bucket 0 (12:00-13:00): 2 ENTERED_BREAKFIX, 1 DIAGNOSED, 0 EXITED_BREAKFIX
	if series[ENTERED_BREAKFIX][0] != 2 {
		t.Errorf("Bucket 0 ENTERED_BREAKFIX: expected 2, got %d", series[ENTERED_BREAKFIX][0])
	}
	if series[DIAGNOSED][0] != 1 {
		t.Errorf("Bucket 0 DIAGNOSED: expected 1, got %d", series[DIAGNOSED][0])
	}
	if series[EXITED_BREAKFIX][0] != 0 {
		t.Errorf("Bucket 0 EXITED_BREAKFIX: expected 0, got %d", series[EXITED_BREAKFIX][0])
	}

	// Bucket 1 (13:00-14:00): 0 ENTERED_BREAKFIX, 1 DIAGNOSED, 1 EXITED_BREAKFIX
	if series[ENTERED_BREAKFIX][1] != 0 {
		t.Errorf("Bucket 1 ENTERED_BREAKFIX: expected 0, got %d", series[ENTERED_BREAKFIX][1])
	}
	if series[DIAGNOSED][1] != 1 {
		t.Errorf("Bucket 1 DIAGNOSED: expected 1, got %d", series[DIAGNOSED][1])
	}
	if series[EXITED_BREAKFIX][1] != 1 {
		t.Errorf("Bucket 1 EXITED_BREAKFIX: expected 1, got %d", series[EXITED_BREAKFIX][1])
	}

	// Bucket 2 (14:00-15:00): 0 ENTERED_BREAKFIX, 0 DIAGNOSED, 1 EXITED_BREAKFIX
	if series[ENTERED_BREAKFIX][2] != 0 {
		t.Errorf("Bucket 2 ENTERED_BREAKFIX: expected 0, got %d", series[ENTERED_BREAKFIX][2])
	}
	if series[DIAGNOSED][2] != 0 {
		t.Errorf("Bucket 2 DIAGNOSED: expected 0, got %d", series[DIAGNOSED][2])
	}
	if series[EXITED_BREAKFIX][2] != 1 {
		t.Errorf("Bucket 2 EXITED_BREAKFIX: expected 1, got %d", series[EXITED_BREAKFIX][2])
	}
}

func TestIsBroken(t *testing.T) {
	ctx := t.Context()

	testCases := []struct {
		name          string
		initialData   []*NodeHistory
		hostname      string
		clusterID     string
		expectBroken  bool
		expectAnError bool
	}{
		{
			name: "should return true for a node in an active breakfix",
			initialData: []*NodeHistory{
				{Hostname: "broken-node-1", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX},
			},
			hostname:      "broken-node-1",
			clusterID:     "cluster-a",
			expectBroken:  true,
			expectAnError: false,
		},
		{
			name: "should return false for a node that has exited breakfix",
			initialData: []*NodeHistory{
				{Hostname: "fixed-node-1", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX},
				{Hostname: "fixed-node-1", ClusterID: "cluster-a", EventType: EXITED_BREAKFIX},
			},
			hostname:      "fixed-node-1",
			clusterID:     "cluster-a",
			expectBroken:  false,
			expectAnError: false,
		},
		{
			name: "should return true for a node that re-entered breakfix",
			initialData: []*NodeHistory{
				{Hostname: "re-broken-node", ClusterID: "cluster-b", EventType: ENTERED_BREAKFIX, OccurredAt: time.Now().Add(-2 * time.Hour)},
				{Hostname: "re-broken-node", ClusterID: "cluster-b", EventType: EXITED_BREAKFIX, OccurredAt: time.Now().Add(-1 * time.Hour)},
				{Hostname: "re-broken-node", ClusterID: "cluster-b", EventType: ENTERED_BREAKFIX, OccurredAt: time.Now()},
			},
			hostname:      "re-broken-node",
			clusterID:     "cluster-b",
			expectBroken:  true,
			expectAnError: false,
		},
		{
			name: "should correctly handle nodes with same name in different clusters",
			initialData: []*NodeHistory{
				{Hostname: "shared-name-node", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX}, // Is broken
				{Hostname: "shared-name-node", ClusterID: "cluster-b", EventType: ENTERED_BREAKFIX}, // Exited
				{Hostname: "shared-name-node", ClusterID: "cluster-b", EventType: EXITED_BREAKFIX},
			},
			hostname:      "shared-name-node",
			clusterID:     "cluster-a",
			expectBroken:  true,
			expectAnError: false,
		},
		{
			name: "should return false for node in other cluster that has exited",
			initialData: []*NodeHistory{
				{Hostname: "shared-name-node", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX},
				{Hostname: "shared-name-node", ClusterID: "cluster-b", EventType: ENTERED_BREAKFIX},
				{Hostname: "shared-name-node", ClusterID: "cluster-b", EventType: EXITED_BREAKFIX},
			},
			hostname:      "shared-name-node",
			clusterID:     "cluster-b",
			expectBroken:  false,
			expectAnError: false,
		},
		{
			name:          "should return false for a node with no breakfix history",
			initialData:   []*NodeHistory{{Hostname: "clean-node", EventType: SEEN, ClusterID: "cluster-a"}},
			hostname:      "clean-node",
			clusterID:     "cluster-a",
			expectBroken:  false,
			expectAnError: false,
		},
		{
			name:          "should return false for a node with no history at all",
			initialData:   nil,
			hostname:      "unknown-node",
			clusterID:     "cluster-a",
			expectBroken:  false,
			expectAnError: false,
		},
		{
			name:          "should return an error for an empty hostname",
			initialData:   nil,
			hostname:      "",
			clusterID:     "any-cluster",
			expectBroken:  false,
			expectAnError: true,
		},
		{
			name:          "should return an error for an empty clusterID",
			initialData:   nil,
			hostname:      "any-node",
			clusterID:     "",
			expectBroken:  false,
			expectAnError: true,
		},
	}

	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := mod.pool.Exec(ctx, "DELETE FROM node_history")
			if err != nil {
				t.Fatalf("failed to clean up: %v", err)
			}

			if len(tc.initialData) > 0 {
				err = mod.BatchInsert(ctx, tc.initialData)
				if err != nil {
					t.Fatalf("failed to insert test data: %v", err)
				}
			}

			isBroken, err := mod.IsBroken(ctx, tc.clusterID, tc.hostname)

			if tc.expectAnError {
				if err == nil {
					t.Errorf("Expected an error but got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("IsBroken() returned an unexpected error: %v", err)
			}

			if isBroken != tc.expectBroken {
				t.Errorf("For host '%s' in cluster '%s', expected broken status to be %v, but got %v", tc.hostname, tc.clusterID, tc.expectBroken, isBroken)
			}
		})
	}
}

func TestLastEvent(t *testing.T) {
	ctx := t.Context()

	testCases := []struct {
		name              string
		initialData       []*NodeHistory
		hostname          string
		clusterID         string
		excludeEventTypes []string
		includeEventTypes []string
		tags              map[string]string
		expectedEvent     string
		expectedHistory   *NodeHistory
		expectNil         bool
		expectAnError     bool
	}{
		{
			name: "should return the last event matching all tag filters",
			initialData: []*NodeHistory{
				{Hostname: "node-tags", ClusterID: "cluster-tags", EventType: ASSIGNED_TO_PROVIDER, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC), Tags: map[string]string{"resolved": "false", "reason": "Non-terminating repair"}},
				{Hostname: "node-tags", ClusterID: "cluster-tags", EventType: ASSIGNED_TO_PROVIDER, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC), Tags: map[string]string{"resolved": "true", "reason": "Repair completed"}},
			},
			hostname:          "node-tags",
			clusterID:         "cluster-tags",
			includeEventTypes: []string{ASSIGNED_TO_PROVIDER},
			tags:              map[string]string{"resolved": "false", "reason": "%repair%"},
			expectedEvent:     ASSIGNED_TO_PROVIDER,
			expectedHistory:   &NodeHistory{Hostname: "node-tags", ClusterID: "cluster-tags", EventType: ASSIGNED_TO_PROVIDER, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should return nil when no event matches the tag filters",
			initialData: []*NodeHistory{
				{Hostname: "node-no-tags", ClusterID: "cluster-tags", EventType: ASSIGNED_TO_PROVIDER, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC), Tags: map[string]string{"resolved": "true"}},
			},
			hostname:          "node-no-tags",
			clusterID:         "cluster-tags",
			includeEventTypes: []string{ASSIGNED_TO_PROVIDER},
			tags:              map[string]string{"resolved": "false"},
			expectNil:         true,
			expectAnError:     false,
		},
		{
			name: "should return the last event type for a node with multiple events",
			initialData: []*NodeHistory{
				{Hostname: "node-001", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
				{Hostname: "node-001", ClusterID: "cluster-a", EventType: VALIDATION, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC)},
				{Hostname: "node-001", ClusterID: "cluster-a", EventType: ASSIGNED_TO_ENGINEER, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-001",
			clusterID:         "cluster-a",
			excludeEventTypes: nil,
			expectedEvent:     ASSIGNED_TO_ENGINEER,
			expectedHistory:   &NodeHistory{Hostname: "node-001", ClusterID: "cluster-a", EventType: ASSIGNED_TO_ENGINEER, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should return the last event type when events are not in chronological order",
			initialData: []*NodeHistory{
				{Hostname: "node-002", ClusterID: "cluster-b", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
				{Hostname: "node-002", ClusterID: "cluster-b", EventType: VALIDATION, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC)},
				{Hostname: "node-002", ClusterID: "cluster-b", EventType: EXITED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-002",
			clusterID:         "cluster-b",
			excludeEventTypes: nil,
			expectedEvent:     ENTERED_BREAKFIX,
			expectedHistory:   &NodeHistory{Hostname: "node-002", ClusterID: "cluster-b", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should return the last event type for a node with only one event",
			initialData: []*NodeHistory{
				{Hostname: "node-003", ClusterID: "cluster-c", EventType: SEEN, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-003",
			clusterID:         "cluster-c",
			excludeEventTypes: nil,
			expectedEvent:     SEEN,
			expectedHistory:   &NodeHistory{Hostname: "node-003", ClusterID: "cluster-c", EventType: SEEN, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should correctly handle nodes with same name in different clusters",
			initialData: []*NodeHistory{
				{Hostname: "shared-name-node", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
				{Hostname: "shared-name-node", ClusterID: "cluster-b", EventType: EXITED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			},
			hostname:          "shared-name-node",
			clusterID:         "cluster-a",
			excludeEventTypes: nil,
			expectedEvent:     ENTERED_BREAKFIX,
			expectedHistory:   &NodeHistory{Hostname: "shared-name-node", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should return the last event for node in other cluster",
			initialData: []*NodeHistory{
				{Hostname: "shared-name-node", ClusterID: "cluster-a", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
				{Hostname: "shared-name-node", ClusterID: "cluster-b", EventType: EXITED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			},
			hostname:          "shared-name-node",
			clusterID:         "cluster-b",
			excludeEventTypes: nil,
			expectedEvent:     EXITED_BREAKFIX,
			expectedHistory:   &NodeHistory{Hostname: "shared-name-node", ClusterID: "cluster-b", EventType: EXITED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name:              "should return nil for a node with no history at all",
			initialData:       nil,
			hostname:          "unknown-node",
			clusterID:         "cluster-a",
			excludeEventTypes: nil,
			expectedEvent:     "",
			expectedHistory:   nil,
			expectNil:         true,
			expectAnError:     false,
		},
		{
			name:              "should return an error for an empty hostname",
			initialData:       nil,
			hostname:          "",
			clusterID:         "any-cluster",
			excludeEventTypes: nil,
			expectedEvent:     "",
			expectedHistory:   nil,
			expectNil:         false,
			expectAnError:     true,
		},
		{
			name:              "should return an error for an empty clusterID",
			initialData:       nil,
			hostname:          "any-node",
			clusterID:         "",
			excludeEventTypes: nil,
			expectedEvent:     "",
			expectedHistory:   nil,
			expectNil:         false,
			expectAnError:     true,
		},
		{
			name: "should return the last event type for various event types",
			initialData: []*NodeHistory{
				{Hostname: "node-004", ClusterID: "cluster-d", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 9, 0, 0, 0, time.UTC)},
				{Hostname: "node-004", ClusterID: "cluster-d", EventType: VALIDATION, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
				{Hostname: "node-004", ClusterID: "cluster-d", EventType: VALIDATION, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC)},
				{Hostname: "node-004", ClusterID: "cluster-d", EventType: ASSIGNED_TO_PROVIDER, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-004",
			clusterID:         "cluster-d",
			excludeEventTypes: nil,
			expectedEvent:     ASSIGNED_TO_PROVIDER,
			expectedHistory:   &NodeHistory{Hostname: "node-004", ClusterID: "cluster-d", EventType: ASSIGNED_TO_PROVIDER, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should handle events with same occurred_at time by using id for ordering",
			initialData: []*NodeHistory{
				{Hostname: "node-005", ClusterID: "cluster-e", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
				{Hostname: "node-005", ClusterID: "cluster-e", EventType: VALIDATION, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-005",
			clusterID:         "cluster-e",
			excludeEventTypes: nil,
			expectedEvent:     VALIDATION, // Should be the one with higher ID (inserted later)
			expectedHistory:   &NodeHistory{Hostname: "node-005", ClusterID: "cluster-e", EventType: VALIDATION, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should exclude SEEN and UNSEEN events when filtering",
			initialData: []*NodeHistory{
				{Hostname: "node-006", ClusterID: "cluster-f", EventType: SEEN, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
				{Hostname: "node-006", ClusterID: "cluster-f", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC)},
				{Hostname: "node-006", ClusterID: "cluster-f", EventType: UNSEEN, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-006",
			clusterID:         "cluster-f",
			excludeEventTypes: []string{SEEN, UNSEEN},
			expectedEvent:     ENTERED_BREAKFIX, // Should skip SEEN and return ENTERED_BREAKFIX
			expectedHistory:   &NodeHistory{Hostname: "node-006", ClusterID: "cluster-f", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should return nil when all events are excluded",
			initialData: []*NodeHistory{
				{Hostname: "node-007", ClusterID: "cluster-g", EventType: SEEN, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
				{Hostname: "node-007", ClusterID: "cluster-g", EventType: UNSEEN, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-007",
			clusterID:         "cluster-g",
			excludeEventTypes: []string{SEEN, UNSEEN},
			expectedEvent:     "", // Should return nil when all events are excluded
			expectedHistory:   nil,
			expectNil:         true,
			expectAnError:     false,
		},
		{
			name: "should return only EXITED_BREAKFIX when include_event_types filter is set",
			initialData: []*NodeHistory{
				{Hostname: "node-008", ClusterID: "cluster-h", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 9, 0, 0, 0, time.UTC)},
				{Hostname: "node-008", ClusterID: "cluster-h", EventType: EXITED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
				{Hostname: "node-008", ClusterID: "cluster-h", EventType: SEEN, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-008",
			clusterID:         "cluster-h",
			includeEventTypes: []string{EXITED_BREAKFIX},
			expectedEvent:     EXITED_BREAKFIX, // more-recent SEEN is ignored; EXITED_BREAKFIX is returned
			expectedHistory:   &NodeHistory{Hostname: "node-008", ClusterID: "cluster-h", EventType: EXITED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
			expectNil:         false,
			expectAnError:     false,
		},
		{
			name: "should return nil when no events match include_event_types filter",
			initialData: []*NodeHistory{
				{Hostname: "node-009", ClusterID: "cluster-i", EventType: SEEN, OccurredAt: time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)},
				{Hostname: "node-009", ClusterID: "cluster-i", EventType: ENTERED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 11, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-009",
			clusterID:         "cluster-i",
			includeEventTypes: []string{EXITED_BREAKFIX},
			expectedEvent:     "",
			expectedHistory:   nil,
			expectNil:         true,
			expectAnError:     false,
		},
		{
			name: "should return an error when the same event type appears in both include and exclude lists",
			initialData: []*NodeHistory{
				{Hostname: "node-010", ClusterID: "cluster-j", EventType: EXITED_BREAKFIX, OccurredAt: time.Date(2023, 1, 1, 10, 0, 0, 0, time.UTC)},
			},
			hostname:          "node-010",
			clusterID:         "cluster-j",
			includeEventTypes: []string{EXITED_BREAKFIX, ENTERED_BREAKFIX},
			excludeEventTypes: []string{SEEN, EXITED_BREAKFIX},
			expectedEvent:     "",
			expectedHistory:   nil,
			expectNil:         false,
			expectAnError:     true,
		},
	}

	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := mod.pool.Exec(ctx, "DELETE FROM node_history")
			if err != nil {
				t.Fatalf("failed to clean up: %v", err)
			}

			if len(tc.initialData) > 0 {
				err = mod.BatchInsert(ctx, tc.initialData)
				if err != nil {
					t.Fatalf("failed to insert test data: %v", err)
				}
			}

			lastEvent, err := mod.LastEvent(ctx, tc.clusterID, tc.hostname, tc.excludeEventTypes, tc.includeEventTypes, tc.tags)

			if tc.expectAnError {
				if err == nil {
					t.Errorf("Expected an error but got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("LastEvent() returned an unexpected error: %v", err)
			}

			if tc.expectNil {
				if lastEvent != nil {
					t.Errorf("For host '%s' in cluster '%s', expected nil result, but got event type '%s'", tc.hostname, tc.clusterID, lastEvent.EventType)
				}
			} else {
				if lastEvent == nil {
					t.Errorf("For host '%s' in cluster '%s', expected event type '%s', but got nil", tc.hostname, tc.clusterID, tc.expectedEvent)
				} else {
					// Check that the returned event matches the expected event type
					if lastEvent.EventType != tc.expectedEvent {
						t.Errorf("For host '%s' in cluster '%s', expected last event to be '%s', but got '%s'", tc.hostname, tc.clusterID, tc.expectedEvent, lastEvent.EventType)
					}

					// Check that the returned event has the correct hostname and clusterID
					if lastEvent.Hostname != tc.hostname {
						t.Errorf("For host '%s' in cluster '%s', expected hostname '%s', but got '%s'", tc.hostname, tc.clusterID, tc.hostname, lastEvent.Hostname)
					}

					if lastEvent.ClusterID != tc.clusterID {
						t.Errorf("For host '%s' in cluster '%s', expected clusterID '%s', but got '%s'", tc.hostname, tc.clusterID, tc.clusterID, lastEvent.ClusterID)
					}

					// Check that the returned event has a valid ID (should be set by the database)
					if lastEvent.ID == 0 {
						t.Errorf("For host '%s' in cluster '%s', expected non-zero ID, but got %d", tc.hostname, tc.clusterID, lastEvent.ID)
					}

					// Check that the returned event has a valid OccurredAt time
					if lastEvent.OccurredAt.IsZero() {
						t.Errorf("For host '%s' in cluster '%s', expected non-zero OccurredAt time, but got zero time", tc.hostname, tc.clusterID)
					}
				}
			}
		})
	}
}

func TestHistory_ScreenTestNodesForHosts(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	runID := uuid.New().String()

	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			OccurredAt: baseTime,
			Hostname:   "node-001",
			ClusterID:  "cluster-001",
			WorkflowID: "wf-001",
			RunID:      runID,
			EventType:  SCREENTEST,
			Tags: map[string]string{
				"status": "passed",
			},
		},
		{
			OccurredAt: baseTime.Add(1 * time.Hour),
			Hostname:   "node-001",
			ClusterID:  "cluster-001",
			WorkflowID: "wf-001",
			RunID:      runID,
			EventType:  SCREENTEST,
			Tags: map[string]string{
				"status": "running",
			},
		},
		{
			OccurredAt: baseTime.Add(30 * time.Minute),
			Hostname:   "node-002",
			ClusterID:  "cluster-001",
			WorkflowID: "wf-002",
			RunID:      runID,
			EventType:  SCREENTEST,
			Tags: map[string]string{
				"status": "failed",
			},
		},
		{
			OccurredAt: baseTime,
			Hostname:   "node-003",
			ClusterID:  "cluster-001",
			WorkflowID: "wf-003",
			RunID:      runID,
			EventType:  ENTERED_BREAKFIX,
			Tags: map[string]string{
				"reason": "maintenance",
			},
		},
		{
			OccurredAt: baseTime,
			Hostname:   "node-004",
			ClusterID:  "cluster-001",
			WorkflowID: "wf-004",
			RunID:      runID,
			EventType:  SCREENTEST,
			Tags: map[string]string{
				"status": "passed",
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	requestedHosts := []string{"node-001", "node-002", "node-003"}
	screentestHistory, err := mod.ScreenTestNodesForHosts(ctx, "cluster-001", requestedHosts)
	if err != nil {
		t.Fatalf("ScreenTestNodesForHosts failed: %v", err)
	}

	if len(screentestHistory) != 2 {
		t.Fatalf("Expected 2 nodes with SCREENTEST events, got %d", len(screentestHistory))
	}

	// Create a map for easier lookups in tests
	historyMap := make(map[string]*NodeHistory)
	for _, record := range screentestHistory {
		historyMap[record.Hostname] = record
	}

	if node1 := historyMap["node-001"]; node1 == nil {
		t.Fatal("Expected node-001 in results")
	} else {
		if node1.Tags["status"] != "running" {
			t.Errorf("Expected node-001 latest status to be 'running', got '%s'", node1.Tags["status"])
		}
		if !node1.OccurredAt.Equal(baseTime.Add(1 * time.Hour)) {
			t.Errorf("Expected node-001 occurred_at to be %v, got %v", baseTime.Add(1*time.Hour), node1.OccurredAt)
		}
	}

	if node2 := historyMap["node-002"]; node2 == nil {
		t.Fatal("Expected node-002 in results")
	} else {
		if node2.Tags["status"] != "failed" {
			t.Errorf("Expected node-002 status to be 'failed', got '%s'", node2.Tags["status"])
		}
	}

	if _, exists := historyMap["node-003"]; exists {
		t.Error("node-003 should not be in results as it has no SCREENTEST events")
	}

	if _, exists := historyMap["node-004"]; exists {
		t.Error("node-004 should not be in results as it was not requested")
	}

	emptyHistory, err := mod.ScreenTestNodesForHosts(ctx, "cluster-001", []string{})
	if err != nil {
		t.Fatalf("ScreenTestNodesForHosts with empty list failed: %v", err)
	}
	if len(emptyHistory) != 0 {
		t.Errorf("Expected empty result for empty hosts list, got %d entries", len(emptyHistory))
	}

	noHistory, err := mod.ScreenTestNodesForHosts(ctx, "cluster-001", []string{"nonexistent-host"})
	if err != nil {
		t.Fatalf("ScreenTestNodesForHosts with nonexistent host failed: %v", err)
	}
	if len(noHistory) != 0 {
		t.Errorf("Expected empty result for nonexistent host, got %d entries", len(noHistory))
	}
}

func TestHistory_BreakfixIDSequence(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	// Insert a few breakfix events to establish a baseline
	runID := uuid.New().String()
	for i := 0; i < 3; i++ {
		err = mod.BatchInsert(ctx, []*NodeHistory{
			{
				Hostname:   fmt.Sprintf("test-node-%d", i),
				RunID:      runID,
				WorkflowID: fmt.Sprintf("wf-%d", i),
				ClusterID:  "test-cluster",
				EventType:  ENTERED_BREAKFIX,
				Tags: map[string]string{
					"reason": "test",
				},
			},
		})
		if err != nil {
			t.Fatalf("failed inserting baseline breakfix: %v", err)
		}
	}

	// Get all breakfix IDs to verify they're unique and increasing
	_, events, err := mod.Query(ctx, QueryConditions{
		EventTypes: []string{ENTERED_BREAKFIX},
		SortBy:     "breakfix_id",
		SortOrder:  "ASC",
	})
	if err != nil {
		t.Fatalf("failed querying: %v", err)
	}

	if len(events) < 3 {
		t.Fatalf("expected at least 3 events, got %v", len(events))
	}

	// Verify all breakfix IDs are unique and non-zero
	seenIDs := make(map[int]bool)
	for _, event := range events {
		if event.BreakfixID == 0 {
			t.Fatalf("got breakfix_id = 0, sequence should generate non-zero IDs")
		}
		if seenIDs[event.BreakfixID] {
			t.Fatalf("duplicate breakfix_id %d found, sequence should generate unique IDs", event.BreakfixID)
		}
		seenIDs[event.BreakfixID] = true
	}

	// Verify IDs are increasing (sequence behavior)
	for i := 1; i < len(events); i++ {
		if events[i].BreakfixID <= events[i-1].BreakfixID {
			t.Fatalf("breakfix_ids not increasing: %d -> %d, sequence should generate increasing IDs",
				events[i-1].BreakfixID, events[i].BreakfixID)
		}
	}
}

func TestHistory_InferredBreakfixIgnoresEmptyClusterEntry(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("NewModuleForTest: %v", err)
	}

	baseTime := time.Date(2024, 2, 1, 9, 0, 0, 0, time.UTC)
	hostname := "gpu-h100-empty-cluster"
	clusterID := "cluster-b"

	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			OccurredAt: baseTime.Add(1 * time.Hour),
			Hostname:   hostname,
			EventType:  ENTERED_BREAKFIX,
			Tags:       map[string]string{"reason": "legacy-empty-cluster"},
		},
		{
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   hostname,
			ClusterID:  "cluster-a",
			EventType:  ENTERED_BREAKFIX,
			Tags:       map[string]string{"reason": "different-cluster"},
		},
	})
	if err != nil {
		t.Fatalf("BatchInsert: %v", err)
	}

	err = mod.Insert(ctx, &NodeHistory{
		OccurredAt: baseTime.Add(3 * time.Hour),
		Hostname:   hostname,
		ClusterID:  clusterID,
		EventType:  DIAGNOSED,
		Tags:       map[string]string{"reason": "ignore empty cluster entry"},
	})
	if err != nil {
		t.Fatalf("Insert diagnosed event: %v", err)
	}

	_, enteredEvents, err := mod.Query(ctx, QueryConditions{
		Hostname:   hostname,
		EventTypes: []string{ENTERED_BREAKFIX},
		SortBy:     "occurred_at",
		SortOrder:  "ASC",
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("Query entered breakfixes: %v", err)
	}

	var emptyClusterBreakfixID int
	var otherClusterBreakfixID int
	for _, event := range enteredEvents {
		switch event.ClusterID {
		case "":
			emptyClusterBreakfixID = event.BreakfixID
		case "cluster-a":
			otherClusterBreakfixID = event.BreakfixID
		}
	}
	if emptyClusterBreakfixID == 0 || otherClusterBreakfixID == 0 {
		t.Fatalf("expected both empty-cluster and other-cluster breakfix entries, got %+v", enteredEvents)
	}

	_, diagnosedEvents, err := mod.Query(ctx, QueryConditions{
		Hostname:   hostname,
		EventTypes: []string{DIAGNOSED},
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("Query diagnosed events: %v", err)
	}
	if len(diagnosedEvents) != 1 {
		t.Fatalf("expected 1 DIAGNOSED event, got %d", len(diagnosedEvents))
	}
	if diagnosedEvents[0].BreakfixID == emptyClusterBreakfixID || diagnosedEvents[0].BreakfixID == otherClusterBreakfixID {
		t.Fatalf("diagnosed event inherited breakfix %d from a non-matching cluster", diagnosedEvents[0].BreakfixID)
	}
}

func TestHistory_InferredBreakfixUsesOccurredAt(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("NewModuleForTest: %v", err)
	}

	baseTime := time.Date(2024, 2, 1, 9, 0, 0, 0, time.UTC)
	hostname := "gpu-h100-backdated-history"
	clusterID := "cluster-a"

	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			OccurredAt: baseTime.Add(-1 * time.Hour),
			Hostname:   hostname,
			ClusterID:  clusterID,
			EventType:  ENTERED_BREAKFIX,
			Tags:       map[string]string{"reason": "previous"},
		},
		{
			OccurredAt: baseTime.Add(1 * time.Hour),
			Hostname:   hostname,
			ClusterID:  clusterID,
			EventType:  ENTERED_BREAKFIX,
			Tags:       map[string]string{"reason": "future"},
		},
	})
	if err != nil {
		t.Fatalf("BatchInsert: %v", err)
	}

	err = mod.Insert(ctx, &NodeHistory{
		CreatedAt:  baseTime.Add(2 * time.Hour),
		OccurredAt: baseTime,
		Hostname:   hostname,
		ClusterID:  clusterID,
		EventType:  DIAGNOSED,
		Tags:       map[string]string{"reason": "backdated"},
	})
	if err != nil {
		t.Fatalf("Insert diagnosed event: %v", err)
	}

	_, enteredEvents, err := mod.Query(ctx, QueryConditions{
		Hostname:   hostname,
		EventTypes: []string{ENTERED_BREAKFIX},
		SortBy:     "occurred_at",
		SortOrder:  "ASC",
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("Query entered breakfixes: %v", err)
	}
	if len(enteredEvents) != 2 {
		t.Fatalf("expected 2 ENTERED_BREAKFIX events, got %d", len(enteredEvents))
	}

	_, diagnosedEvents, err := mod.Query(ctx, QueryConditions{
		Hostname:   hostname,
		EventTypes: []string{DIAGNOSED},
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("Query diagnosed events: %v", err)
	}
	if len(diagnosedEvents) != 1 {
		t.Fatalf("expected 1 DIAGNOSED event, got %d", len(diagnosedEvents))
	}
	if diagnosedEvents[0].BreakfixID != enteredEvents[0].BreakfixID {
		t.Fatalf("diagnosed event inherited breakfix %d, want previous breakfix %d (future breakfix was %d)", diagnosedEvents[0].BreakfixID, enteredEvents[0].BreakfixID, enteredEvents[1].BreakfixID)
	}
}

func TestHistory_QuarantineEvent(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("NewModuleForTest: %v", err)
	}

	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	runID := uuid.New().String()

	// Insert ENTERED_BREAKFIX followed by QUARANTINE
	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			OccurredAt: baseTime,
			Hostname:   "gpu-h100-0042",
			ClusterID:  "example-dc-cs-001",
			WorkflowID: "wf-quarantine-test",
			RunID:      runID,
			EventType:  ENTERED_BREAKFIX,
			Tags:       map[string]string{"reason": "[HC] gpu_temp_history"},
		},
		{
			OccurredAt: baseTime.Add(1 * time.Hour),
			Hostname:   "gpu-h100-0042",
			ClusterID:  "example-dc-cs-001",
			WorkflowID: "wf-quarantine-test",
			RunID:      runID,
			EventType:  QUARANTINE,
			Tags: map[string]string{
				"reason": "Bulk GPU replacement scheduled",
				"ticket": "OPS-5678",
			},
		},
	})
	if err != nil {
		t.Fatalf("BatchInsert: %v", err)
	}

	// Query and verify QUARANTINE event
	_, events, err := mod.Query(ctx, QueryConditions{
		Hostname:   "gpu-h100-0042",
		EventTypes: []string{QUARANTINE},
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 QUARANTINE event, got %d", len(events))
	}

	got := events[0]
	if got.EventType != QUARANTINE {
		t.Errorf("EventType = %s, want %s", got.EventType, QUARANTINE)
	}
	if got.Tags["reason"] != "Bulk GPU replacement scheduled" {
		t.Errorf("Tags[reason] = %q, want %q", got.Tags["reason"], "Bulk GPU replacement scheduled")
	}
	if got.BreakfixID == 0 {
		t.Error("BreakfixID = 0, want non-zero (QUARANTINE inherits from breakfix)")
	}

	// Verify QUARANTINE inherits breakfix_id from ENTERED_BREAKFIX
	_, allEvents, err := mod.Query(ctx, QueryConditions{Hostname: "gpu-h100-0042", SortBy: "occurred_at", SortOrder: "ASC"})
	if err != nil {
		t.Fatalf("Query all: %v", err)
	}
	if allEvents[0].BreakfixID != allEvents[1].BreakfixID {
		t.Errorf("breakfix_id mismatch: ENTERED_BREAKFIX=%d, QUARANTINE=%d",
			allEvents[0].BreakfixID, allEvents[1].BreakfixID)
	}
}

func TestHistory_ActiveWorkflowsForNodesReturnsLatestRunForOpenBreakfix(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("NewModuleForTest: %v", err)
	}

	baseTime := time.Date(2026, 3, 24, 12, 0, 0, 0, time.UTC)
	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			OccurredAt: baseTime,
			Hostname:   "node-001",
			ClusterID:  "cluster-a",
			WorkflowID: "workflow-001",
			RunID:      "run-001",
			EventType:  ENTERED_BREAKFIX,
		},
		{
			OccurredAt: baseTime.Add(1 * time.Hour),
			Hostname:   "node-001",
			ClusterID:  "cluster-a",
			WorkflowID: "workflow-001",
			RunID:      "run-002",
			EventType:  DIAGNOSED,
		},
		{
			OccurredAt: baseTime,
			Hostname:   "node-002",
			ClusterID:  "cluster-a",
			WorkflowID: "workflow-002",
			RunID:      "run-010",
			EventType:  ENTERED_BREAKFIX,
		},
		{
			OccurredAt: baseTime.Add(30 * time.Minute),
			Hostname:   "node-002",
			ClusterID:  "cluster-a",
			WorkflowID: "workflow-002",
			RunID:      "run-010",
			EventType:  EXITED_BREAKFIX,
		},
	})
	if err != nil {
		t.Fatalf("BatchInsert: %v", err)
	}

	mappings, err := mod.ActiveWorkflowsForNodes(ctx, []NodeIdentifier{
		{Hostname: "node-001", ClusterID: "cluster-a"},
		{Hostname: "node-002", ClusterID: "cluster-a"},
		{Hostname: "node-003", ClusterID: "cluster-a"},
	})
	if err != nil {
		t.Fatalf("ActiveWorkflowsForNodes: %v", err)
	}
	if len(mappings) != 1 {
		t.Fatalf("expected 1 active workflow mapping, got %d", len(mappings))
	}

	got := mappings[0]
	if got.Hostname != "node-001" {
		t.Fatalf("Hostname = %q, want %q", got.Hostname, "node-001")
	}
	if got.ClusterID != "cluster-a" {
		t.Fatalf("ClusterID = %q, want %q", got.ClusterID, "cluster-a")
	}
	if got.WorkflowID != "workflow-001" {
		t.Fatalf("WorkflowID = %q, want %q", got.WorkflowID, "workflow-001")
	}
	if got.RunID != "run-002" {
		t.Fatalf("RunID = %q, want %q", got.RunID, "run-002")
	}
}

func TestHistory_ActiveWorkflowsForNodesUsesTenantScope(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("NewModuleForTest: %v", err)
	}

	if insertErr := mod.Insert(ctx, &NodeHistory{
		Hostname:   "node-001",
		ClusterID:  "cluster-a",
		WorkflowID: "workflow-default",
		RunID:      "run-default",
		EventType:  ENTERED_BREAKFIX,
	}); insertErr != nil {
		t.Fatalf("Insert default tenant: %v", insertErr)
	}

	otherTenantUUID := uuid.New()
	otherCtx := tenant.NewContext(ctx, &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{otherTenantUUID},
	})
	if insertErr := mod.Insert(otherCtx, &NodeHistory{
		Hostname:   "node-001",
		ClusterID:  "cluster-a",
		WorkflowID: "workflow-other",
		RunID:      "run-other",
		EventType:  ENTERED_BREAKFIX,
	}); insertErr != nil {
		t.Fatalf("Insert other tenant: %v", insertErr)
	}

	defaultMappings, err := mod.ActiveWorkflowsForNodes(ctx, []NodeIdentifier{{Hostname: "node-001", ClusterID: "cluster-a"}})
	if err != nil {
		t.Fatalf("ActiveWorkflowsForNodes default tenant: %v", err)
	}
	if len(defaultMappings) != 1 {
		t.Fatalf("default tenant mappings count = %d, want 1: %+v", len(defaultMappings), defaultMappings)
	}
	if defaultMappings[0].WorkflowID != "workflow-default" {
		t.Fatalf("default tenant WorkflowID = %q, want %q", defaultMappings[0].WorkflowID, "workflow-default")
	}

	otherMappings, err := mod.ActiveWorkflowsForNodes(otherCtx, []NodeIdentifier{{Hostname: "node-001", ClusterID: "cluster-a"}})
	if err != nil {
		t.Fatalf("ActiveWorkflowsForNodes other tenant: %v", err)
	}
	if len(otherMappings) != 1 {
		t.Fatalf("other tenant mappings count = %d, want 1: %+v", len(otherMappings), otherMappings)
	}
	if otherMappings[0].WorkflowID != "workflow-other" {
		t.Fatalf("other tenant WorkflowID = %q, want %q", otherMappings[0].WorkflowID, "workflow-other")
	}
}

func TestHistory_ActiveWorkflowsForNodesIgnoresOrphanedBreakfixIDs(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("NewModuleForTest: %v", err)
	}

	baseTime := time.Date(2026, 3, 24, 12, 0, 0, 0, time.UTC)
	err = mod.BatchInsert(ctx, []*NodeHistory{
		{
			OccurredAt: baseTime,
			Hostname:   "node-001",
			ClusterID:  "cluster-a",
			WorkflowID: "workflow-screen",
			RunID:      "run-screen",
			EventType:  SCREENTEST,
		},
	})
	if err != nil {
		t.Fatalf("BatchInsert: %v", err)
	}

	mappings, err := mod.ActiveWorkflowsForNodes(ctx, []NodeIdentifier{
		{Hostname: "node-001", ClusterID: "cluster-a"},
	})
	if err != nil {
		t.Fatalf("ActiveWorkflowsForNodes: %v", err)
	}
	if len(mappings) != 0 {
		t.Fatalf("expected orphaned SCREENTEST history to be ignored, got %+v", mappings)
	}
}

func TestNodeHistory_IsAssignmentEvent(t *testing.T) {
	want := map[string]bool{
		ASSIGNED_TO_ENGINEER:     true,
		ASSIGNED_TO_OPERATOR:     true,
		ASSIGNED_TO_PROVIDER:     true,
		QUARANTINE:               false,
		ENTERED_BREAKFIX:         false,
		EXITED_BREAKFIX:          false,
		DIAGNOSED:                false,
		VALIDATION:               false,
		REPAIR:                   false,
		AUTOMATED_REMEDIATION:    false,
		SCREENTEST:               false,
		SEEN:                     false,
		UNSEEN:                   false,
		GPURTM_FAILURE_PREDICTED: false,
	}
	for eventType, wantResult := range want {
		got := (&NodeHistory{EventType: eventType}).IsAssignmentEvent()
		if got != wantResult {
			t.Errorf("IsAssignmentEvent(%s) = %v, want %v", eventType, got, wantResult)
		}
	}
}
