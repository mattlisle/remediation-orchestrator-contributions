// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package recidivism

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"github.com/neilotoole/slogt"
)

func createTestRecidivismModule(t *testing.T, logger *slog.Logger, datacenterNodes []*noderegistry.DatacenterNode) *Module {
	t.Helper()
	pool := dbtest.NewMaestroTestDB(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	config := &ModuleConfig{
		TimeWindow:     "48h",
		RepeatFailures: 3,
	}

	// Create a minimal recidivism module for testing the activity function
	mod := &Module{
		historyModule:      historyModule,
		noderegistryModule: &noderegistry.MockNodeRegistry{Nodes: datacenterNodes},
		cfg:                config,
		logger:             logger,
	}

	return mod
}

type staticTopologyProvider struct {
	hostnames []string
}

func (p *staticTopologyProvider) GetHostnamesInDomain(context.Context, string) ([]string, error) {
	return p.hostnames, nil
}

func TestActivityIsRecidivistRejectsStableIDWithoutField(t *testing.T) {
	mod := &Module{}
	_, err := mod.activityIsRecidivist(t.Context(), isRecidivistInputArgs{StableID: "gpu-set-hash"})
	if err == nil {
		t.Fatal("activityIsRecidivist() error = nil, want stable ID field error")
	}
}

func TestActivityIsDomainRecidivistAggregatesAcrossRackBlocks(t *testing.T) {
	ctx := t.Context()
	mod := createTestRecidivismModule(t, slogt.New(t), nil)
	mod.topologyProvider = &staticTopologyProvider{hostnames: []string{
		"fabric001-R01-T01",
		"fabric001-R02-T01",
	}}

	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	if err := mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "fabric001-R01-T01",
			WorkflowID: "workflow-rack-01",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(time.Hour),
			OccurredAt: baseTime.Add(time.Hour),
			Hostname:   "fabric001-R02-T01",
			WorkflowID: "workflow-rack-02",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
		},
		// This hostname shares the fallback prefix but is not in the topology
		// domain returned for the requested node.
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "fabric001-R03-T01",
			WorkflowID: "workflow-other-domain",
			BreakfixID: 3,
			EventType:  history.ENTERED_BREAKFIX,
		},
	}); err != nil {
		t.Fatalf("failed to insert domain history: %v", err)
	}

	got, err := mod.activityIsDomainRecidivist(ctx, isDomainRecidivistInputArgs{
		Hostname:             "fabric001-R01-T01",
		Threshold:            2,
		UniqueNodesThreshold: 2,
		WindowDuration:       48 * time.Hour,
		Now:                  baseTime.Add(3 * time.Hour),
	})
	if err != nil {
		t.Fatalf("activityIsDomainRecidivist() error = %v", err)
	}
	if !got.IsRecidivist || got.TotalFailures != 2 {
		t.Fatalf("status = %+v, want a recidivist with two failures", got)
	}
	for _, hostname := range []string{"fabric001-R01-T01", "fabric001-R02-T01"} {
		if got.FailuresByNode[hostname] != 1 {
			t.Errorf("FailuresByNode[%q] = %d, want 1", hostname, got.FailuresByNode[hostname])
		}
	}
	if _, ok := got.FailuresByNode["fabric001-R03-T01"]; ok {
		t.Error("topology-excluded rack was included by fallback prefix")
	}
}

func TestModule_IsRecidivismActivity(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	datacenterNodes := []*noderegistry.DatacenterNode{
		{
			DatacenterNodeID: "recidivist-node-serial",
			ClusterID:        "test-cluster",
			Hostname:         "recidivist-node",
			Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
				"slurm": {
					SystemName:   "slurm",
					SystemNodeID: "recidivist-node",
				},
			},
		},
		{
			DatacenterNodeID: "normal-node-serial",
			ClusterID:        "test-cluster",
			Hostname:         "normal-node",
			Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
				"slurm": {
					SystemName:   "slurm",
					SystemNodeID: "normal-node",
				},
			},
		},
		{
			DatacenterNodeID: "old-node-serial",
			ClusterID:        "test-cluster",
			Hostname:         "old-node",
			Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
				"slurm": {
					SystemName:   "slurm",
					SystemNodeID: "old-node",
				},
			},
		},
	}

	mod := createTestRecidivismModule(t, logger, datacenterNodes)

	// Insert test data for a recidivist node
	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	err := mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		// Node with 3 breakfix events in the time window (should be recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(1 * time.Hour),
			OccurredAt: baseTime.Add(1 * time.Hour),
			Hostname:   "recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-002",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-003",
			BreakfixID: 3,
			EventType:  history.ENTERED_BREAKFIX,
		},
		// Node with only 2 breakfix events (should not be recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "normal-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-004",
			BreakfixID: 4,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(1 * time.Hour),
			OccurredAt: baseTime.Add(1 * time.Hour),
			Hostname:   "normal-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-005",
			BreakfixID: 5,
			EventType:  history.ENTERED_BREAKFIX,
		},
		// Node with old breakfix events outside the time window (should not be recidivist)
		{
			CreatedAt:  baseTime.Add(-72 * time.Hour), // 3 days ago, outside 48-hour window
			OccurredAt: baseTime.Add(-72 * time.Hour),
			Hostname:   "old-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-006",
			BreakfixID: 6,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(-71 * time.Hour),
			OccurredAt: baseTime.Add(-71 * time.Hour),
			Hostname:   "old-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-007",
			BreakfixID: 7,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(-70 * time.Hour),
			OccurredAt: baseTime.Add(-70 * time.Hour),
			Hostname:   "old-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-008",
			BreakfixID: 8,
			EventType:  history.ENTERED_BREAKFIX,
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	tests := []struct {
		name           string
		hostname       string
		clusterID      string
		windowDuration time.Duration
		repeatCount    int
		now            time.Time
		want           bool
	}{
		{
			name:           "recidivist node with 3 failures in window",
			hostname:       "recidivist-node",
			clusterID:      "test-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    3,
			now:            baseTime.Add(3 * time.Hour),
			want:           true,
		},
		{
			name:           "normal node with only 2 failures",
			hostname:       "normal-node",
			clusterID:      "test-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    3,
			now:            baseTime.Add(3 * time.Hour),
			want:           false,
		},
		{
			name:           "old node with failures outside window",
			hostname:       "old-node",
			clusterID:      "test-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    3,
			now:            baseTime.Add(3 * time.Hour),
			want:           false,
		},
		{
			name:           "non-existent node",
			hostname:       "non-existent-node",
			clusterID:      "test-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    3,
			now:            baseTime.Add(3 * time.Hour),
			want:           false,
		},
		{
			name:           "different cluster",
			hostname:       "recidivist-node",
			clusterID:      "different-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    3,
			now:            baseTime.Add(3 * time.Hour),
			want:           false,
		},
		{
			name:           "lower repeat count threshold",
			hostname:       "normal-node",
			clusterID:      "test-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    2,
			now:            baseTime.Add(3 * time.Hour),
			want:           true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := mod.activityIsRecidivist(ctx, isRecidivistInputArgs{
				ClusterID:      tt.clusterID,
				Hostname:       tt.hostname,
				WindowDuration: tt.windowDuration,
				RepeatCount:    tt.repeatCount,
				Now:            tt.now,
			})
			if err != nil {
				t.Fatalf("activityIsRecidivist() error = %v", err)
			}
			if result.IsRecidivist != tt.want {
				t.Errorf("activityIsRecidivist() = %v, want %v", result.IsRecidivist, tt.want)
			}
		})
	}
	// Now the recidivist node is replaced and has a new serial number. The current implementation will not detect it as recidivist.
	mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		{
			CreatedAt:  baseTime.Add(3 * time.Hour),
			OccurredAt: baseTime.Add(3 * time.Hour),
			Hostname:   "recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"serial_number": "SN999999",
			},
		},
	})
	for _, tt := range []struct {
		name           string
		hostname       string
		clusterID      string
		windowDuration time.Duration
		repeatCount    int
		stableIDField  string
		now            time.Time
		want           bool
	}{
		{
			name:           "serial number changed is not detected as recidivist if using hostname",
			hostname:       "recidivist-node",
			clusterID:      "test-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    3,
			stableIDField:  "",
			now:            baseTime.Add(3 * time.Hour),
			want:           true,
		},
		{
			name:           "serial number changed is detected as recidivist if using serial number",
			hostname:       "recidivist-node",
			clusterID:      "test-cluster",
			windowDuration: 48 * time.Hour,
			repeatCount:    3,
			stableIDField:  "serial_number",
			now:            baseTime.Add(3 * time.Hour),
			want:           false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result, err := mod.activityIsRecidivist(ctx, isRecidivistInputArgs{
				ClusterID:      tt.clusterID,
				Hostname:       tt.hostname,
				WindowDuration: tt.windowDuration,
				RepeatCount:    tt.repeatCount,
				StableIDField:  tt.stableIDField,
				Now:            tt.now,
			})
			if err != nil {
				t.Fatalf("activityIsRecidivist() error = %v", err)
			}
			if result.IsRecidivist != tt.want {
				t.Errorf("activityIsRecidivist() = %v, want %v", result.IsRecidivist, tt.want)
			}
		})
	}
}

func TestModule_IsRecidivismActivityWithCustomConfig(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	// Create module with custom recidivism config
	pool := dbtest.NewMaestroTestDB(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	// Custom config with different thresholds
	config := &ModuleConfig{
		TimeWindow:     "24h", // 24 hours instead of 48
		RepeatFailures: 2,     // 2 failures instead of 3
	}

	// Create mock node registry
	datacenterNode := []*noderegistry.DatacenterNode{
		{
			DatacenterNodeID: "custom-recidivist-node-serial",
			ClusterID:        "test-cluster",
			Hostname:         "custom-recidivist-node",
		},
		{
			DatacenterNodeID: "custom-partial-recidivist-node-serial",
			ClusterID:        "test-cluster",
			Hostname:         "custom-partial-recidivist-node",
		},
	}

	mod := &Module{
		historyModule:      historyModule,
		noderegistryModule: &noderegistry.MockNodeRegistry{Nodes: datacenterNode},
		cfg:                config,
		logger:             logger,
	}

	// Insert test data
	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	err = mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		// Node with 2 breakfix events in 24-hour window (should be recidivist with custom config)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "custom-recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour), // Within 24-hour window
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "custom-recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-002",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		// Node with 2 breakfix events but one outside 24-hour window
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "partial-recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-003",
			BreakfixID: 3,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(25 * time.Hour), // Outside 24-hour window
			OccurredAt: baseTime.Add(25 * time.Hour),
			Hostname:   "partial-recidivist-node",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-004",
			BreakfixID: 4,
			EventType:  history.ENTERED_BREAKFIX,
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	tests := []struct {
		name                    string
		hostname                string
		clusterID               string
		windowDuration          time.Duration
		repeatCount             int
		sameClassCountThreshold int
		now                     time.Time
		want                    bool
	}{
		{
			name:           "custom recidivist node with 2 failures in 24h window",
			hostname:       "custom-recidivist-node",
			clusterID:      "test-cluster",
			windowDuration: 24 * time.Hour,
			repeatCount:    2,
			now:            baseTime.Add(13 * time.Hour),
			want:           true,
		},
		{
			name:           "partial recidivist node with failures outside window",
			hostname:       "partial-recidivist-node",
			clusterID:      "test-cluster",
			windowDuration: 24 * time.Hour,
			repeatCount:    2,
			now:            baseTime.Add(26 * time.Hour),
			want:           false,
		},
		{
			name:                    "node with 2 same class failures in 24h window",
			hostname:                "custom-recidivist-node",
			clusterID:               "test-cluster",
			windowDuration:          24 * time.Hour,
			repeatCount:             3,
			sameClassCountThreshold: 2,
			now:                     baseTime.Add(13 * time.Hour),
			want:                    true,
		},
		{
			name:                    "node with 2 same class failures in 24h window but same class failure threshold is 3",
			hostname:                "custom-recidivist-node",
			clusterID:               "test-cluster",
			windowDuration:          24 * time.Hour,
			repeatCount:             3,
			sameClassCountThreshold: 3,
			now:                     baseTime.Add(13 * time.Hour),
			want:                    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := mod.activityIsRecidivist(ctx, isRecidivistInputArgs{
				ClusterID:               tt.clusterID,
				Hostname:                tt.hostname,
				WindowDuration:          tt.windowDuration,
				RepeatCount:             tt.repeatCount,
				SameClassCountThreshold: tt.sameClassCountThreshold,
				Now:                     tt.now,
			})
			if err != nil {
				t.Fatalf("activityIsRecidivist() error = %v", err)
			}
			if result.IsRecidivist != tt.want {
				t.Errorf("activityIsRecidivist() = %v, want %v", result.IsRecidivist, tt.want)
			}
		})
	}
}

func TestModule_IsRecidivismActivityWithTriageClasses(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	// Create module with custom recidivism config
	pool := dbtest.NewMaestroTestDB(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	// Custom config with different thresholds
	config := &ModuleConfig{
		TimeWindow:                "24h", // 24 hours instead of 48
		RepeatFailures:            3,
		ExcludedClasses:           []string{"triage_class_1", "triage_class_2"},
		SameClassFailureThreshold: 2,
	}

	// Create mock node registry
	datacenterNode := []*noderegistry.DatacenterNode{
		{
			DatacenterNodeID: "node-1-serial",
			ClusterID:        "test-cluster",
			Hostname:         "node-1",
		},
		{
			DatacenterNodeID: "node-2-serial",
			ClusterID:        "test-cluster",
			Hostname:         "node-2",
		},
		{
			DatacenterNodeID: "node-3-serial",
			ClusterID:        "test-cluster",
			Hostname:         "node-3",
		},
		{
			DatacenterNodeID: "node-4-serial",
			ClusterID:        "test-cluster",
			Hostname:         "node-4",
		},
		{
			DatacenterNodeID: "node-5-serial",
			ClusterID:        "test-cluster",
			Hostname:         "node-5",
		},
	}

	mod := &Module{
		historyModule:      historyModule,
		noderegistryModule: &noderegistry.MockNodeRegistry{Nodes: datacenterNode},
		cfg:                config,
		logger:             logger,
	}

	// Insert test data
	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	err = mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		// Node failed with 1 excluded triage class and 2 non-excluded triage classes
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1", // excluded triage class
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-002",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_3", // non-excluded triage class
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-003",
			BreakfixID: 3,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_4", // non-excluded triage class
			},
		},
		// Node with 3 breakfix events with non-excluded triage class in 24-hour window (should be recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-004",
			BreakfixID: 4,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0", // non-excluded triage class
			},
		},
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-005",
			BreakfixID: 5,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0", // non-excluded triage class
			},
		},
		{
			CreatedAt:  baseTime.Add(8 * time.Hour),
			OccurredAt: baseTime.Add(8 * time.Hour),
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-006",
			BreakfixID: 6,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0", // non-excluded triage class
			},
		},
		// Node with 2 same class failures (should be recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-007",
			BreakfixID: 7,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-008",
			BreakfixID: 8,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		// Node with 2 same classexcluded failures and 1 non-excluded failure
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-009",
			BreakfixID: 9,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
			},
		},
		{
			CreatedAt:  baseTime.Add(6 * time.Hour),
			OccurredAt: baseTime.Add(6 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-010",
			BreakfixID: 10,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-011",
			BreakfixID: 11,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_3",
			},
		},
		// Node with 2 failures but no triage class in 24h window
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-5",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-012",
			BreakfixID: 12,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-5",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-013",
			BreakfixID: 13,
			EventType:  history.ENTERED_BREAKFIX,
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	tests := []struct {
		name               string
		hostname           string
		clusterID          string
		currentTriageClass string
		now                time.Time
		want               bool
	}{
		{
			name:      "node with 1 excluded failure and 2 non-excluded failures",
			hostname:  "node-1",
			clusterID: "test-cluster",
			now:       baseTime.Add(26 * time.Hour),
			want:      false,
		},
		{
			name:      "node with 3 non-excluded failures",
			hostname:  "node-2",
			clusterID: "test-cluster",
			now:       baseTime.Add(13 * time.Hour),
			want:      true,
		},
		{
			name:      "node with 2 same triage class failures",
			hostname:  "node-3",
			clusterID: "test-cluster",
			now:       baseTime.Add(13 * time.Hour),
			want:      true,
		},
		{
			name:               "node with 2 same triage class failures but current triage class is not the same",
			hostname:           "node-3",
			clusterID:          "test-cluster",
			currentTriageClass: "triage_class_not_repeated",
			now:                baseTime.Add(13 * time.Hour),
			want:               false,
		},
		{
			name:               "node with 2 same triage class failures and current triage class is the same",
			hostname:           "node-3",
			clusterID:          "test-cluster",
			currentTriageClass: "triage_class_0",
			now:                baseTime.Add(13 * time.Hour),
			want:               true,
		},
		{
			name:      "node with 2 same excluded failures",
			hostname:  "node-4",
			clusterID: "test-cluster",
			now:       baseTime.Add(24 * time.Hour),
			want:      false,
		},
		{
			name:      "node with 2 failures but no triage class in 24h window",
			hostname:  "node-5",
			clusterID: "test-cluster",
			now:       baseTime.Add(24 * time.Hour),
			want:      false,
		},
	}

	windowDuration, err := time.ParseDuration(config.TimeWindow)
	if err != nil {
		t.Fatalf("failed to parse time window: %v", err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := mod.activityIsRecidivist(ctx, isRecidivistInputArgs{
				ClusterID:               tt.clusterID,
				Hostname:                tt.hostname,
				WindowDuration:          windowDuration,
				RepeatCount:             config.RepeatFailures,
				SameClassCountThreshold: config.SameClassFailureThreshold,
				ExcludedClasses:         config.ExcludedClasses,
				CurrentTriageClass:      tt.currentTriageClass,
				Now:                     tt.now,
			})
			if err != nil {
				t.Fatalf("activityIsRecidivist() error = %v", err)
			}
			if result.IsRecidivist != tt.want {
				t.Errorf("activityIsRecidivist() = %v, want %v", result.IsRecidivist, tt.want)
			}
		})
	}
}

func TestModule_GetRecidivists(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	// Create module with custom recidivism config
	pool := dbtest.NewMaestroTestDB(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	config := &ModuleConfig{
		TimeWindow:                "24h",
		RepeatFailures:            3,
		ExcludedClasses:           []string{"triage_class_excluded"},
		SameClassFailureThreshold: 2,
	}

	mod := &Module{
		historyModule:      historyModule,
		noderegistryModule: &noderegistry.MockNodeRegistry{},
		cfg:                config,
		logger:             logger,
	}

	// Insert test data
	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	err = mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		// Node 1 failed 3 times with different triage classes, meeting the threshold of 3 (recidivist).
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-002",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_2",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-003",
			BreakfixID: 3,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_3",
			},
		},
		// Node 2 failed 3 times with the same triage class (recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-004",
			BreakfixID: 4,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-005",
			BreakfixID: 5,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		{
			CreatedAt:  baseTime.Add(8 * time.Hour),
			OccurredAt: baseTime.Add(8 * time.Hour),
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-006",
			BreakfixID: 6,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		// Node 3 failed 4 times with excluded triage class. Not recidivist.
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-007",
			BreakfixID: 7,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-008",
			BreakfixID: 8,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_excluded",
			},
		},
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-009",
			BreakfixID: 9,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_excluded",
			},
		},
		{
			CreatedAt:  baseTime.Add(6 * time.Hour),
			OccurredAt: baseTime.Add(6 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-010",
			BreakfixID: 10,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_excluded",
			},
		},
		// Node 4 failed 4 times with different triage classes. recidivist.
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-011",
			BreakfixID: 11,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
			},
		},
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-012",
			BreakfixID: 12,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_2",
			},
		},
		{
			CreatedAt:  baseTime.Add(8 * time.Hour),
			OccurredAt: baseTime.Add(8 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-013",
			BreakfixID: 13,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_3",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-014",
			BreakfixID: 14,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_4",
			},
		},
		// Node 5 failed 2 times without triage class. should not be recidivist.
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-5",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-015",
			BreakfixID: 15,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(6 * time.Hour),
			OccurredAt: baseTime.Add(6 * time.Hour),
			Hostname:   "node-5",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-016",
			BreakfixID: 16,
			EventType:  history.ENTERED_BREAKFIX,
		},
		// Node 6 failed 4 times without triage class. recidivist.
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-6",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-018",
			BreakfixID: 18,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "node-6",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-019",
			BreakfixID: 19,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(8 * time.Hour),
			OccurredAt: baseTime.Add(8 * time.Hour),
			Hostname:   "node-6",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-020",
			BreakfixID: 20,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-6",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-021",
			BreakfixID: 21,
			EventType:  history.ENTERED_BREAKFIX,
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	// get recidivists
	recidivists, err := mod.GetRecidivists(ctx, baseTime.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("failed to get recidivists: %v", err)
	}

	// set up test cases
	tests := []struct {
		name             string
		hostname         string
		wantIsRecidivist bool
		wantRepeatCount  int
		wantRepeatClass  string
	}{
		{
			name:             "node meeting the threshold of 3",
			hostname:         "node-1",
			wantRepeatCount:  3,
			wantIsRecidivist: true,
		},
		{
			name:             "node with 2 same class failures",
			hostname:         "node-2",
			wantIsRecidivist: true,
			wantRepeatCount:  3,
			wantRepeatClass:  "triage_class_0",
		},
		{
			name:             "node with excluded triage class failure",
			hostname:         "node-3",
			wantIsRecidivist: false,
		},
		{
			name:             "node with 4 failures meeting the threshold of 3",
			hostname:         "node-4",
			wantIsRecidivist: true,
			wantRepeatCount:  4,
		},
		{
			name:             "node with 3 failures without triage class (not recidivist)",
			hostname:         "node-5",
			wantIsRecidivist: false,
		},
		{
			name:             "node with 4 failures without triage class (recidivist)",
			hostname:         "node-6",
			wantIsRecidivist: true,
			wantRepeatCount:  4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recidivist, ok := recidivists[tt.hostname]
			if !tt.wantIsRecidivist && ok {
				t.Fatalf("hostname %s is reported as a recidivist incorrectly", tt.hostname)
			}
			if tt.wantIsRecidivist && !ok {
				t.Fatalf("hostname %s is not reported as a recidivist", tt.hostname)
			}

			if tt.wantIsRecidivist {
				if len(recidivist.FailureHistory) != tt.wantRepeatCount {
					t.Errorf("RepeatCount = %v, want %v", len(recidivist.FailureHistory), tt.wantRepeatCount)
				}
				if recidivist.RepeatClass != tt.wantRepeatClass {
					t.Errorf("RepeatClass = %v, want %v", recidivist.RepeatClass, tt.wantRepeatClass)
				}
			}
		})
	}
}

func TestModule_GetRecidivistsNoTriageClass(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	// Create module with custom recidivism config
	pool := dbtest.NewMaestroTestDB(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	config := &ModuleConfig{
		TimeWindow:     "24h",
		RepeatFailures: 3,
	}

	mod := &Module{
		historyModule:      historyModule,
		noderegistryModule: &noderegistry.MockNodeRegistry{},
		cfg:                config,
		logger:             logger,
	}

	// Insert test data
	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	err = mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		// Node 1 failed 3 times (recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(6 * time.Hour),
			OccurredAt: baseTime.Add(6 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-002",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-003",
			BreakfixID: 3,
			EventType:  history.ENTERED_BREAKFIX,
		},
		// Node 2 failed 2 times (not recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-004",
			BreakfixID: 4,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(6 * time.Hour),
			OccurredAt: baseTime.Add(6 * time.Hour),
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-005",
			BreakfixID: 5,
			EventType:  history.ENTERED_BREAKFIX,
		},
		// Node 3 failed 4 times with 2 times inside the time window (not recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-006",
			BreakfixID: 6,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(4 * time.Hour),
			OccurredAt: baseTime.Add(4 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-007",
			BreakfixID: 7,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(-8 * time.Hour),
			OccurredAt: baseTime.Add(-8 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-008",
			BreakfixID: 8,
			EventType:  history.ENTERED_BREAKFIX,
		},
		{
			CreatedAt:  baseTime.Add(-12 * time.Hour),
			OccurredAt: baseTime.Add(-12 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-009",
			BreakfixID: 9,
			EventType:  history.ENTERED_BREAKFIX,
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	// get recidivists
	recidivists, err := mod.GetRecidivists(ctx, baseTime.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("failed to get recidivists: %v", err)
	}

	t.Logf("recidivists: %v", recidivists)

	// set up test cases
	tests := []struct {
		name             string
		hostname         string
		wantIsRecidivist bool
		wantRepeatCount  int
	}{
		{
			name:             "node with 3 failures (recidivist)",
			hostname:         "node-1",
			wantIsRecidivist: true,
			wantRepeatCount:  3,
		},
		{
			name:             "node with 2 failures (not recidivist)",
			hostname:         "node-2",
			wantIsRecidivist: false,
		},
		{
			name:             "node with 4 failures and two times inside the time window (not recidivist)",
			hostname:         "node-3",
			wantIsRecidivist: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recidivist, ok := recidivists[tt.hostname]
			if !tt.wantIsRecidivist && ok {
				t.Fatalf("hostname %s is reported as a recidivist incorrectly", tt.hostname)
			}
			if tt.wantIsRecidivist && !ok {
				t.Fatalf("hostname %s is not reported as a recidivist", tt.hostname)
			}

			if tt.wantIsRecidivist {
				if len(recidivist.FailureHistory) != tt.wantRepeatCount {
					t.Errorf("RepeatCount = %v, want %v", len(recidivist.FailureHistory), tt.wantRepeatCount)
				}
			}
		})
	}
}

func TestModule_GetRecidivistsWithStableID(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	// Create module with custom recidivism config
	pool := dbtest.NewMaestroTestDB(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	config := &ModuleConfig{
		TimeWindow:                "24h",
		RepeatFailures:            3,
		ExcludedClasses:           []string{"triage_class_excluded"},
		SameClassFailureThreshold: 2,
		StableIDField:             "serial",
	}

	mod := &Module{
		historyModule:      historyModule,
		noderegistryModule: &noderegistry.MockNodeRegistry{},
		cfg:                config,
		logger:             logger,
	}

	// Insert test data
	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	err = mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		// Node 1 failed 3 times with different triage classes, not yet exceeding the threshold of 3.
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
				"serial":       "serial-1",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-002",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_2",
				"serial":       "serial-1",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-003",
			BreakfixID: 3,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_3",
				"serial":       "serial-1",
			},
		},
		// Node 2 failed 3 times with the same triage class (recidivist)
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-004",
			BreakfixID: 4,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
				"serial":       "serial-2",
			},
		},
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-005",
			BreakfixID: 5,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
				"serial":       "serial-2",
			},
		},
		{
			CreatedAt:  baseTime.Add(8 * time.Hour),
			OccurredAt: baseTime.Add(8 * time.Hour),
			Hostname:   "node-2",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-006",
			BreakfixID: 6,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_0",
				"serial":       "serial-2",
			},
		},
		// Node 3 failed 4 times with different serial numbers. Not recidivist.
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-007",
			BreakfixID: 7,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
				"serial":       "serial-3",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-008",
			BreakfixID: 8,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_2",
				"serial":       "serial-3",
			},
		},
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-009",
			BreakfixID: 9,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
				"serial":       "serial-3-new",
			},
		},
		{
			CreatedAt:  baseTime.Add(6 * time.Hour),
			OccurredAt: baseTime.Add(6 * time.Hour),
			Hostname:   "node-3",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-010",
			BreakfixID: 10,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_2",
				"serial":       "serial-3-new",
			},
		},
		// Node 4 failed 4 times without triage class in tag. recidivist.
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-011",
			BreakfixID: 11,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"serial": "serial-4",
			},
		},
		{
			CreatedAt:  baseTime.Add(2 * time.Hour),
			OccurredAt: baseTime.Add(2 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-012",
			BreakfixID: 12,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"serial": "serial-4",
			},
		},
		{
			CreatedAt:  baseTime.Add(8 * time.Hour),
			OccurredAt: baseTime.Add(8 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-013",
			BreakfixID: 13,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"serial": "serial-4",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-4",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-014",
			BreakfixID: 14,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"serial": "serial-4",
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	// get recidivists
	recidivists, err := mod.GetRecidivists(ctx, baseTime.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("failed to get recidivists: %v", err)
	}

	t.Logf("recidivists: %v", recidivists)

	// set up test cases
	tests := []struct {
		name             string
		hostname         string
		wantIsRecidivist bool
		wantRepeatCount  int
		wantRepeatClass  string
	}{
		{
			name:             "node meets the threshold of 3",
			hostname:         "node-1",
			wantIsRecidivist: true,
			wantRepeatCount:  3,
		},
		{
			name:             "node with 2 same class failures",
			hostname:         "node-2",
			wantIsRecidivist: true,
			wantRepeatCount:  3,
			wantRepeatClass:  "triage_class_0",
		},
		{
			name:             "node with excluded triage class failure",
			hostname:         "node-3",
			wantIsRecidivist: false,
		},
		{
			name:             "node with 4 failures exceeding the threshold of 3",
			hostname:         "node-4",
			wantIsRecidivist: true,
			wantRepeatCount:  4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recidivist, ok := recidivists[tt.hostname]
			if !tt.wantIsRecidivist && ok {
				t.Fatalf("hostname %s is reported as a recidivist incorrectly", tt.hostname)
			}
			if tt.wantIsRecidivist && !ok {
				t.Fatalf("hostname %s is not reported as a recidivist", tt.hostname)
			}

			if tt.wantIsRecidivist {
				if len(recidivist.FailureHistory) != tt.wantRepeatCount {
					t.Errorf("RepeatCount = %v, want %v", len(recidivist.FailureHistory), tt.wantRepeatCount)
				}
				if recidivist.RepeatClass != tt.wantRepeatClass {
					t.Errorf("RepeatClass = %v, want %v", recidivist.RepeatClass, tt.wantRepeatClass)
				}
			}
		})
	}
}

func TestModule_GetRecidivistsWithDrainReason(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	pool := dbtest.NewMaestroTestDB(t)
	historyModule, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), logger)
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	config := &ModuleConfig{
		TimeWindow:                "24h",
		RepeatFailures:            3,
		ExcludedClasses:           []string{"triage_class_excluded"},
		SameClassFailureThreshold: 2,
	}

	mod := &Module{
		historyModule:      historyModule,
		noderegistryModule: &noderegistry.MockNodeRegistry{},
		cfg:                config,
		logger:             logger,
	}

	// Insert test data
	baseTime := time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC)
	err = mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		{
			CreatedAt:  baseTime,
			OccurredAt: baseTime,
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-001",
			BreakfixID: 1,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
				"reason":       "test reason",
			},
		},
		{
			CreatedAt:  baseTime.Add(12 * time.Hour),
			OccurredAt: baseTime.Add(12 * time.Hour),
			Hostname:   "node-1",
			ClusterID:  "test-cluster",
			WorkflowID: "workflow-002",
			BreakfixID: 2,
			EventType:  history.ENTERED_BREAKFIX,
			Tags: map[string]string{
				"triage_class": "triage_class_1",
				"reason":       "test reason",
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	recidivists, err := mod.GetRecidivists(ctx, baseTime.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("failed to get recidivists: %v", err)
	}
	t.Logf("recidivists: %v", recidivists)

	if len(recidivists) != 1 {
		t.Fatalf("expected 1 recidivist, got %d", len(recidivists))
	}

	recidivist, ok := recidivists["node-1"]
	if !ok {
		t.Fatalf("node-1 not found in recidivists")
	}
	if len(recidivist.FailureHistory) != 2 {
		t.Fatalf("expected 2 failures, got %d", len(recidivist.FailureHistory))
	}

	for _, failure := range recidivist.FailureHistory {
		if failure.DrainReason != "test reason" {
			t.Fatalf("expected drain reason to be 'test reason', got %s", failure.DrainReason)
		}
	}
}

// RecidivistSummary matches the stable ID literally and resolves it as of the
// summary's end; it falls back to hostname only when the host's latest record
// lacks the field and fails when the stable ID lookup fails. The live check
// keeps its pattern match.
func TestModule_RecidivistSummaryStableID(t *testing.T) {
	ctx := t.Context()
	mod := createTestRecidivismModule(t, slogt.New(t), nil)
	base := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	now := base.Add(3 * time.Hour)
	breakfixID := 0
	entry := func(host string, at time.Time, tags map[string]string) *history.NodeHistory {
		breakfixID++
		return &history.NodeHistory{CreatedAt: at, OccurredAt: at, Hostname: host, ClusterID: "c1", WorkflowID: "wf", BreakfixID: breakfixID, EventType: history.ENTERED_BREAKFIX, Tags: tags}
	}
	serial := func(s string) map[string]string { return map[string]string{"serial_number": s} }
	if err := mod.historyModule.BatchInsert(ctx, []*history.NodeHistory{
		// One failure for SN_1%; ILIKE would also count SNX1-tail and sn_1%.
		entry("host-a", base, serial("SN_1%")),
		entry("host-b", base.Add(time.Minute), serial("SNX1-tail")),
		entry("host-c", base.Add(2*time.Minute), serial("sn_1%")),
		// Three failures without the field: the summary judges by hostname.
		entry("host-n", base, map[string]string{}),
		entry("host-n", base.Add(time.Minute), map[string]string{}),
		entry("host-n", base.Add(2*time.Minute), map[string]string{}),
		// Three failures as OLD before the cutoff; the host reads NEW after it.
		entry("host-r", base, serial("OLD")),
		entry("host-r", base.Add(time.Minute), serial("OLD")),
		entry("host-r", base.Add(2*time.Minute), serial("OLD")),
		entry("host-r", now.Add(time.Hour), serial("NEW")),
	}); err != nil {
		t.Fatalf("seed history: %v", err)
	}

	for _, tc := range []struct {
		name          string
		input         CheckRecidivistInput
		wantField     string
		wantID        string
		wantFailures  int
		wantRecurrent bool
	}{
		{"serial is literal", CheckRecidivistInput{Hostname: "host-a", StableIDField: "serial_number", DatacenterNodeID: "SN_1%"}, "serial_number", "SN_1%", 1, false},
		{"resolved serial is literal", CheckRecidivistInput{Hostname: "host-a", StableIDField: "serial_number"}, "serial_number", "SN_1%", 1, false},
		{"missing field falls back to hostname", CheckRecidivistInput{Hostname: "host-n", StableIDField: "serial_number"}, "hostname", "host-n", 3, true},
		{"serial resolves as of the summary end", CheckRecidivistInput{Hostname: "host-r", StableIDField: "serial_number"}, "serial_number", "OLD", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.input.ClusterID, tc.input.SameClassCountThreshold, tc.input.Now = "c1", -1, now
			got, err := mod.RecidivistSummary(ctx, tc.input)
			if err != nil {
				t.Fatalf("RecidivistSummary: %v", err)
			}
			if got.RecidivistIDField != tc.wantField || got.RecidivistID != tc.wantID || len(got.FailureHistory) != tc.wantFailures || got.IsRecidivist != tc.wantRecurrent {
				t.Errorf("RecidivistSummary = %s=%q failures %d recurrent %v, want %s=%q %d %v",
					got.RecidivistIDField, got.RecidivistID, len(got.FailureHistory), got.IsRecidivist, tc.wantField, tc.wantID, tc.wantFailures, tc.wantRecurrent)
			}
		})
	}

	t.Run("live check keeps its pattern match", func(t *testing.T) {
		args, err := mod.syncArgs(CheckRecidivistInput{ClusterID: "c1", Hostname: "host-a", StableIDField: "serial_number", DatacenterNodeID: "SN_1%", SameClassCountThreshold: -1, Now: now})
		if err != nil {
			t.Fatalf("syncArgs: %v", err)
		}
		got, err := mod.evaluateRecidivist(ctx, args, false)
		if err != nil {
			t.Fatalf("evaluateRecidivist: %v", err)
		}
		if len(got.FailureHistory) != 3 || !got.IsRecidivist {
			t.Errorf("live check = failures %d recurrent %v, want 3 true", len(got.FailureHistory), got.IsRecidivist)
		}
	})

	t.Run("stable ID lookup failure fails the summary", func(t *testing.T) {
		failed, cancel := context.WithCancel(ctx)
		cancel()
		_, err := mod.RecidivistSummary(failed, CheckRecidivistInput{ClusterID: "c1", Hostname: "host-a", StableIDField: "serial_number", SameClassCountThreshold: -1, Now: now})
		if err == nil || !strings.Contains(err.Error(), "failed to query for stable ID") {
			t.Fatalf("RecidivistSummary error = %v, want the stable ID lookup failure", err)
		}
	})
}
