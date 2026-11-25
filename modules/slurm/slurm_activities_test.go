// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestGetNodes(t *testing.T) {
	tests := []struct {
		name        string
		input       SlurmDBRowsContent
		expected    []Node
		preValidate func(*slurmActivities, context.Context, *testing.T)
	}{
		{
			name:     "Empty database returns empty list",
			expected: []Node{},
		},
		{
			name: "Node with no relationships returns correctly",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						NodeID:          "node1",
						ScontrolState:   []string{"IDLE"},
						Reason:          "Test reason",
						ReasonChangedAt: time.Unix(100, 0).UTC(),
						LastBusyAt:      time.Unix(200, 0).UTC(),
					},
				},
			},
			expected: []Node{
				{
					NodeID:               "node1",
					ScontrolState:        []string{"IDLE"},
					Reason:               "Test reason",
					ReasonChangedAt:      time.Unix(100, 0).UTC(),
					LastBusyAt:           time.Unix(200, 0).UTC(),
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "Node with active and inactive reservations separates inactive reservations",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						NodeID:        "node1",
						ScontrolState: []string{"IDLE"},
						Reservations:  []string{"active_resv", "inactive_resv"},
					},
				},
				ReservationRows: []ReservationRowContent{
					{
						Name:      "active_resv",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
					{
						Name:      "inactive_resv",
						StartTime: time.Now().Add(-2 * time.Hour),
						EndTime:   time.Now().Add(-1 * time.Hour),
					},
				},
			},
			expected: []Node{
				{
					NodeID:               "node1",
					ScontrolState:        []string{"IDLE"},
					Reason:               "",
					ActiveReservations:   []string{"active_resv"},
					InactiveReservations: []string{"inactive_resv"},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "Node with reservation with unspecified start and end timestamps is active",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						NodeID:        "node1",
						ScontrolState: []string{"IDLE"},
						Reservations:  []string{"default_time_resv"},
					},
				},
				ReservationRows: []ReservationRowContent{
					{
						Name: "default_time_resv",
					},
				},
			},
			expected: []Node{
				{
					NodeID:               "node1",
					ScontrolState:        []string{"IDLE"},
					Reason:               "",
					ActiveReservations:   []string{"default_time_resv"},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "Node with partitions returns correctly",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						NodeID:        "node1",
						ScontrolState: []string{"IDLE"},
						Partitions:    []string{"part1", "part2"},
					},
				},
				PartitionRows: []PartitionRowContent{
					{Name: "part1"},
					{Name: "part2"},
				},
			},
			expected: []Node{
				{
					NodeID:               "node1",
					ScontrolState:        []string{"IDLE"},
					Reason:               "",
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{"part1", "part2"},
				},
			},
		},
		{
			name: "Stale nodes are returned properly",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						NodeID:        "node1",
						ScontrolState: []string{"IDLE"},
						Reason:        "Will be stale",
						Partitions:    []string{"part1"},
					},
					{
						NodeID:        "node2",
						ScontrolState: []string{"DOWN"},
						Reason:        "Will stay fresh",
						Partitions:    []string{"part1"},
					},
				},
				PartitionRows: []PartitionRowContent{
					{Name: "part1"},
				},
			},
			expected: []Node{
				{
					NodeID:               "node1",
					ScontrolState:        []string{"IDLE"},
					Reason:               "Will be stale",
					Partitions:           []string{"part1"},
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Stale:                true,
				},
				{
					NodeID:               "node2",
					ScontrolState:        []string{"DOWN"},
					Reason:               "Will stay fresh",
					Partitions:           []string{"part1"},
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
				},
			},
			preValidate: func(sa *slurmActivities, ctx context.Context, t *testing.T) {
				// Mark node1 as stale
				if _, err := sa.markNodeAsStale(ctx, markNodeAsStaleArgs{NodeID: "node1"}); err != nil {
					t.Fatalf("failed to mark node as stale: %v", err)
				}

				// Verify the node was actually marked as stale in the database
				var stale bool
				err := sa.pool.QueryRow(ctx, "SELECT stale FROM slurm_nodes WHERE node_id = 'node1'").Scan(&stale)
				if err != nil {
					t.Fatalf("failed to query node stale status: %v", err)
				}
				if !stale {
					t.Error("node1 was not marked as stale")
				}
			},
		},
	}

	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := truncateTables(pool, ctx); err != nil {
				t.Fatalf("failed to truncate tables: %v", err)
			}

			if err := syncWriter.setSlurmDB(ctx, tc.input); err != nil {
				t.Fatalf("setSlurmDB failed: %v", err)
			}

			if tc.preValidate != nil {
				tc.preValidate(sa, ctx, t)
			}

			result, err := sa.getNodesWithPagination(ctx, getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 1000,
				},
				NodeFilters: NodeFilters{},
			})
			if err != nil {
				t.Fatalf("getNodes failed: %v", err)
			}
			nodes := result.Nodes

			// Convert []*Node to []Node
			actualNodes := make([]Node, len(nodes.Nodes))
			for i, n := range nodes.Nodes {
				actualNodes[i] = *n
				actualNodes[i].UpdatedAt = time.Time{} // Do not compare UpdatedAt timestamp because it varies
			}

			// Sort both slices by NodeID for consistent comparison
			sort.Slice(actualNodes, func(i, j int) bool {
				return actualNodes[i].NodeID < actualNodes[j].NodeID
			})
			sort.Slice(tc.expected, func(i, j int) bool {
				return tc.expected[i].NodeID < tc.expected[j].NodeID
			})
			if !reflect.DeepEqual(actualNodes, tc.expected) {
				t.Errorf("nodes not equal:\ngot:  %#v\nwant: %#v", actualNodes, tc.expected)
				// Compare individual fields
				for i := range actualNodes {
					if i < len(tc.expected) {
						if !reflect.DeepEqual(actualNodes[i], tc.expected[i]) {
							t.Errorf("node %d differs:\ngot:  %#v\nwant: %#v", i, actualNodes[i], tc.expected[i])
						}
					}
				}
			}
		})
	}
}

func TestTriggerCallbackBatch(t *testing.T) {
	t.Run("classifies every candidate", func(t *testing.T) {
		candidates := []string{"success-1", "permanent", "retryable", "success-2"}
		permanentErr := temporal.NewNonRetryableApplicationError("permanent failure", "test", nil)
		retryableErr := errors.New("retryable failure")
		errorsByCandidate := map[string]error{
			"permanent": permanentErr,
			"retryable": retryableErr,
		}
		calls := make([]int, len(candidates))
		type loggedError struct {
			candidate string
			err       error
		}
		var logged []loggedError

		result, err := triggerCallbackBatch(
			context.Background(),
			candidates,
			func(_ context.Context, candidate string) error {
				index := slices.Index(candidates, candidate)
				calls[index]++
				return errorsByCandidate[candidate]
			},
			func(candidate string, err error) {
				logged = append(logged, loggedError{candidate: candidate, err: err})
			},
		)
		if err != nil {
			t.Fatalf("triggerCallbackBatch returned error: %v", err)
		}
		for i, count := range calls {
			if count != 1 {
				t.Fatalf("candidate %q call count = %d, want 1", candidates[i], count)
			}
		}
		if result.FailureCount != 1 {
			t.Fatalf("FailureCount = %d, want 1", result.FailureCount)
		}
		if !slices.Equal(result.RetryIndexes, []int{2}) {
			t.Fatalf("RetryIndexes = %v, want [2]", result.RetryIndexes)
		}
		if len(logged) != 2 {
			t.Fatalf("logged error count = %d, want 2", len(logged))
		}
		if logged[0].candidate != "permanent" || logged[0].err != permanentErr {
			t.Fatalf("first logged error = %#v, want permanent candidate error", logged[0])
		}
		if logged[1].candidate != "retryable" || logged[1].err != retryableErr {
			t.Fatalf("second logged error = %#v, want retryable candidate error", logged[1])
		}
	})

	t.Run("returns cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		result, err := triggerCallbackBatch(
			ctx,
			[]string{"node-1"},
			func(_ context.Context, _ string) error { return nil },
			func(_ string, _ error) {},
		)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("triggerCallbackBatch error = %v, want context.Canceled", err)
		}
		if result != nil {
			t.Fatalf("triggerCallbackBatch result = %#v, want nil", result)
		}
	})
}

func TestGetNode(t *testing.T) {
	tests := []struct {
		name        string
		input       SlurmDBRowsContent
		expected    getNodeByKeyResult
		expectedErr string
	}{
		{
			name:        "non existent node returns non-retryable error",
			expectedErr: "node not found in slurm",
		},
		{
			name: "node with active and inactive reservations separates inactive reservations",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"IDLE"},
						Reservations:  []string{"active_resv", "inactive_resv"},
					},
				},
				ReservationRows: []ReservationRowContent{
					{
						ClusterID: "cluster1",
						Name:      "active_resv",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
					{
						ClusterID: "cluster1",
						Name:      "inactive_resv",
						StartTime: time.Now().Add(-2 * time.Hour),
						EndTime:   time.Now().Add(-1 * time.Hour),
					},
				},
			},
			expected: getNodeByKeyResult{
				Node: &Node{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"IDLE"},
					Partitions:           []string{},
					Reason:               "",
					ActiveReservations:   []string{"active_resv"},
					InactiveReservations: []string{"inactive_resv"},
				},
			},
		},
	}

	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := truncateTables(pool, ctx); err != nil {
				t.Fatalf("failed to truncate tables: %v", err)
			}

			if err := syncWriter.setSlurmDB(ctx, tc.input); err != nil {
				t.Fatalf("setSlurmDB failed: %v", err)
			}

			result, err := sa.getNodeByKey(ctx, getNodeByKeyArgs{ClusterID: "cluster1", NodeID: "node1"})
			if err != nil {
				if !strings.Contains(err.Error(), tc.expectedErr) {
					t.Errorf("expected error: %v, got: %v", tc.expectedErr, err)
				}
				return
			}

			result.Node.UpdatedAt = time.Time{} // Do not compare UpdatedAt timestamp because it varies
			if !reflect.DeepEqual(*result.Node, *tc.expected.Node) {
				t.Errorf("node not equal:\ngot:  %#v\nwant: %#v", *result.Node, *tc.expected.Node)
			}
		})
	}
}

func TestNodeAllReservations(t *testing.T) {
	node := &Node{
		ActiveReservations:   []string{"active_resv", "shared_resv"},
		InactiveReservations: []string{"inactive_resv", "shared_resv"},
	}

	want := []string{"active_resv", "shared_resv", "inactive_resv"}
	if got := node.allReservations(); !reflect.DeepEqual(got, want) {
		t.Fatalf("allReservations() = %#v, want %#v", got, want)
	}
}

func TestGetNodeByKeyScopesByTenant(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	clusterID := "shared-cluster"
	nodeID := "shared-node"
	reservationName := "shared-reservation"
	now := time.Now()

	if err := syncWriter.setSlurmDB(ctxA, SlurmDBRowsContent{
		ClusterID: clusterID,
		NodeRows: []NodeRowContent{{
			ClusterID:     clusterID,
			NodeID:        nodeID,
			ScontrolState: []string{"IDLE"},
			Reason:        "tenant-a-reason",
			Partitions:    []string{"tenant-a-partition"},
			Reservations:  []string{reservationName},
		}},
		ReservationRows: []ReservationRowContent{{
			ClusterID: clusterID,
			Name:      reservationName,
			StartTime: now.Add(-time.Hour),
			EndTime:   now.Add(time.Hour),
		}},
		PartitionRows: []PartitionRowContent{{
			ClusterID: clusterID,
			Name:      "tenant-a-partition",
		}},
	}); err != nil {
		t.Fatalf("tenant A setSlurmDB failed: %v", err)
	}

	if err := syncWriter.setSlurmDB(ctxB, SlurmDBRowsContent{
		ClusterID: clusterID,
		NodeRows: []NodeRowContent{{
			ClusterID:     clusterID,
			NodeID:        nodeID,
			ScontrolState: []string{"DOWN"},
			Reason:        "tenant-b-reason",
			Partitions:    []string{"tenant-b-partition"},
			Reservations:  []string{reservationName},
		}},
		ReservationRows: []ReservationRowContent{{
			ClusterID: clusterID,
			Name:      reservationName,
			StartTime: now.Add(-3 * time.Hour),
			EndTime:   now.Add(-2 * time.Hour),
		}},
		PartitionRows: []PartitionRowContent{{
			ClusterID: clusterID,
			Name:      "tenant-b-partition",
		}},
	}); err != nil {
		t.Fatalf("tenant B setSlurmDB failed: %v", err)
	}

	resultA, err := sa.getNodeByKey(ctxA, getNodeByKeyArgs{ClusterID: clusterID, NodeID: nodeID})
	require.NoError(t, err)
	require.Equal(t, []string{"IDLE"}, resultA.Node.ScontrolState)
	require.Equal(t, "tenant-a-reason", resultA.Node.Reason)
	require.ElementsMatch(t, []string{"tenant-a-partition"}, resultA.Node.Partitions)
	require.ElementsMatch(t, []string{reservationName}, resultA.Node.ActiveReservations)

	resultB, err := sa.getNodeByKey(ctxB, getNodeByKeyArgs{ClusterID: clusterID, NodeID: nodeID})
	require.NoError(t, err)
	require.Equal(t, []string{"DOWN"}, resultB.Node.ScontrolState)
	require.Equal(t, "tenant-b-reason", resultB.Node.Reason)
	require.ElementsMatch(t, []string{"tenant-b-partition"}, resultB.Node.Partitions)
	if len(resultB.Node.ActiveReservations) != 0 {
		t.Fatalf("tenant B active reservations = %#v, want empty", resultB.Node.ActiveReservations)
	}
	if got, want := resultB.Node.InactiveReservations, []string{reservationName}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tenant B inactive reservations = %#v, want %#v", got, want)
	}
}

func TestGetDrainedNodes(t *testing.T) {
	tests := []struct {
		name        string
		input       SlurmDBRowsContent
		expected    []Node
		preValidate func(*slurmActivities, context.Context, *testing.T)
	}{
		{
			name:     "Empty database returns empty list",
			expected: []Node{},
		},
		{
			name: "Non-drained node is not returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"IDLE"},
					},
				},
			},
			expected: []Node{},
		},
		{
			name: "Single drained node is returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:       "cluster1",
						NodeID:          "node1",
						ScontrolState:   []string{"DRAIN"},
						Reason:          "Test drain",
						ReasonChangedAt: time.Unix(1714857600, 0).UTC(),
						LastBusyAt:      time.Unix(1714757600, 0).UTC(),
					},
				},
			},
			expected: []Node{
				{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"DRAIN"},
					Reason:               "Test drain",
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{},
					ReasonChangedAt:      time.Unix(1714857600, 0).UTC(),
					LastBusyAt:           time.Unix(1714757600, 0).UTC(),
				},
			},
		},
		{
			name: "Multiple nodes with only drained ones returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DRAIN"},
						Reason:        "Test drain 1",
					},
					{
						ClusterID:     "cluster1",
						NodeID:        "node2",
						ScontrolState: []string{"IDLE"},
						Reason:        "Not drained",
					},
					{
						ClusterID:     "cluster2",
						NodeID:        "node3",
						ScontrolState: []string{"DRAIN"},
						Reason:        "Test drain 2",
					},
				},
			},
			expected: []Node{
				{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"DRAIN"},
					Reason:               "Test drain 1",
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
				{
					ClusterID:            "cluster2",
					NodeID:               "node3",
					ScontrolState:        []string{"DRAIN"},
					Reason:               "Test drain 2",
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "Drained node with active reservation is returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DRAIN"},
						Reason:        "Test drain",
						Reservations:  []string{"active_resv", "active_resv2"},
					},
				},
				ReservationRows: []ReservationRowContent{
					{
						ClusterID: "cluster1",
						Name:      "active_resv",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
					{
						ClusterID: "cluster1",
						Name:      "active_resv2",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
				},
			},
			expected: []Node{
				{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"DRAIN"},
					Reason:               "Test drain",
					ActiveReservations:   []string{"active_resv", "active_resv2"},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "Drained nodes get only their own reservations",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						NodeID:        "node1",
						ScontrolState: []string{"DRAIN"},
						Reason:        "Test drain",
						Reservations:  []string{"active_resv", "future_resv"},
					},
					{
						NodeID:        "node2",
						ScontrolState: []string{"DRAIN"},
						Reason:        "Test drain",
						Reservations:  []string{"active_resv"},
					},
				},
				ReservationRows: []ReservationRowContent{
					{
						Name:      "active_resv",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
					{
						Name:      "future_resv",
						StartTime: time.Now().Add(time.Hour),
						EndTime:   time.Now().Add(2 * time.Hour),
					},
				},
			},
			expected: []Node{
				{
					NodeID:               "node1",
					ScontrolState:        []string{"DRAIN"},
					Reason:               "Test drain",
					ActiveReservations:   []string{"active_resv"},
					InactiveReservations: []string{"future_resv"},
					Partitions:           []string{},
				},
				{
					NodeID:               "node2",
					ScontrolState:        []string{"DRAIN"},
					Reason:               "Test drain",
					ActiveReservations:   []string{"active_resv"},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "Drained node with partitions",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DRAIN"},
						Reason:        "Test drain",
						Partitions:    []string{"part1", "part2"},
					},
				},
				PartitionRows: []PartitionRowContent{
					{ClusterID: "cluster1", Name: "part1"},
					{ClusterID: "cluster1", Name: "part2"},
				},
			},
			expected: []Node{
				{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"DRAIN"},
					Reason:               "Test drain",
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{"part1", "part2"},
				},
			},
		},
		{
			name: "Stale drained node is not returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DRAIN"},
						Reason:        "Will be stale",
					},
				},
			},
			expected: []Node{},
			preValidate: func(sa *slurmActivities, ctx context.Context, t *testing.T) {
				if _, err := sa.markNodeAsStale(ctx, markNodeAsStaleArgs{NodeID: "node1", ClusterID: "cluster1"}); err != nil {
					t.Fatalf("failed to mark node as stale: %v", err)
				}
			},
		},
		{
			name: "DOWN node is returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DOWN"},
						Reason:        "Test down",
					},
				},
			},
			expected: []Node{
				{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"DOWN"},
					Reason:               "Test down",
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "DOWN+DRAIN node is returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DOWN", "DRAIN"},
						Reason:        "Test down+drain",
					},
				},
			},
			expected: []Node{
				{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"DOWN", "DRAIN"},
					Reason:               "Test down+drain",
					ActiveReservations:   []string{},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "DOWN node with active reservation is returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DOWN"},
						Reason:        "Test down",
						Reservations:  []string{"active_resv"},
					},
				},
				ReservationRows: []ReservationRowContent{
					{
						ClusterID: "cluster1",
						Name:      "active_resv",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
				},
			},
			expected: []Node{
				{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"DOWN"},
					Reason:               "Test down",
					ActiveReservations:   []string{"active_resv"},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
			},
		},
		{
			name: "ALLOCATED/MIXED/UNKNOWN nodes are not returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DOWN", "ALLOCATED"},
						Reason:        "Test down+allocated",
					},
					{
						ClusterID:     "cluster1",
						NodeID:        "node2",
						ScontrolState: []string{"DRAIN", "MIXED"},
						Reason:        "Test drain+mixed",
					},
					{
						ClusterID:     "cluster1",
						NodeID:        "node3",
						ScontrolState: []string{"DOWN", "UNKNOWN"},
						Reason:        "Test down+unknown",
					},
				},
			},
			expected: []Node{},
		},
		{
			name: "Stale DOWN node is not returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"DOWN"},
						Reason:        "Will be stale",
					},
				},
			},
			expected: []Node{},
			preValidate: func(sa *slurmActivities, ctx context.Context, t *testing.T) {
				if _, err := sa.markNodeAsStale(ctx, markNodeAsStaleArgs{NodeID: "node1", ClusterID: "cluster1"}); err != nil {
					t.Fatalf("failed to mark node as stale: %v", err)
				}
			},
		},
		{
			name: "FUTURE+DRAIN node is not returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"FUTURE", "DRAIN"},
						Reason:        "Test future",
					},
				},
			},
			expected: []Node{},
		},
	}

	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := truncateTables(pool, ctx); err != nil {
				t.Fatalf("failed to truncate tables: %v", err)
			}

			if err := syncWriter.setSlurmDB(ctx, tc.input); err != nil {
				t.Fatalf("setSlurmDB failed: %v", err)
			}

			if tc.preValidate != nil {
				tc.preValidate(sa, ctx, t)
			}

			result, err := sa.getDrainedNodes(ctx, getDrainedNodesArgs{})
			if err != nil {
				t.Fatalf("getDrainedNodes failed: %v", err)
			}
			nodes := result.Nodes

			// Convert []*Node to []Node
			actualNodes := make([]Node, len(nodes))
			for i, n := range nodes {
				actualNodes[i] = *n
				actualNodes[i].UpdatedAt = time.Time{} // Do not compare UpdatedAt timestamp because it varies
			}

			// Sort both slices by NodeID for consistent comparison
			sort.Slice(actualNodes, func(i, j int) bool {
				return actualNodes[i].NodeID < actualNodes[j].NodeID
			})
			sort.Slice(tc.expected, func(i, j int) bool {
				return tc.expected[i].NodeID < tc.expected[j].NodeID
			})

			if !reflect.DeepEqual(actualNodes, tc.expected) {
				t.Errorf("nodes not equal:\ngot:  %#v\nwant: %#v", actualNodes, tc.expected)
				// Compare individual fields for better error messages
				for i := range actualNodes {
					if i < len(tc.expected) {
						if !reflect.DeepEqual(actualNodes[i], tc.expected[i]) {
							t.Errorf("node %d differs:\ngot:  %#v\nwant: %#v", i, actualNodes[i], tc.expected[i])
						}
					}
				}
			}
		})
	}
}

func TestGetDrainedNodesPagination(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}
	tenantA := tenantcontext.WithTenantUUIDInContext(ctx, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := tenantcontext.WithTenantUUIDInContext(ctx, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

	if err := syncWriter.setSlurmDB(tenantA, SlurmDBRowsContent{NodeRows: []NodeRowContent{
		{NodeID: "node-01", ScontrolState: []string{"DRAIN"}},
		{NodeID: "node-02", ScontrolState: []string{"DRAIN"}},
		{NodeID: "node-03", ScontrolState: []string{"DRAIN"}},
	}}); err != nil {
		t.Fatalf("setSlurmDB for tenant A failed: %v", err)
	}
	if err := syncWriter.setSlurmDB(tenantB, SlurmDBRowsContent{NodeRows: []NodeRowContent{
		{NodeID: "node-00", ScontrolState: []string{"DRAIN"}},
	}}); err != nil {
		t.Fatalf("setSlurmDB for tenant B failed: %v", err)
	}

	firstPage, err := sa.getDrainedNodes(tenantA, getDrainedNodesArgs{PageSize: 2})
	if err != nil {
		t.Fatalf("getDrainedNodes first page failed: %v", err)
	}
	if len(firstPage.Nodes) != 2 {
		t.Fatalf("first page returned %d nodes, want 2", len(firstPage.Nodes))
	}
	secondPage, err := sa.getDrainedNodes(tenantA, getDrainedNodesArgs{
		PageSize:    2,
		AfterNodeID: firstPage.Nodes[len(firstPage.Nodes)-1].NodeID,
	})
	if err != nil {
		t.Fatalf("getDrainedNodes second page failed: %v", err)
	}

	var got []string
	for _, node := range append(firstPage.Nodes, secondPage.Nodes...) {
		got = append(got, node.NodeID)
	}
	want := []string{"node-01", "node-02", "node-03"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("paged node IDs = %v, want %v", got, want)
	}

	unbounded, err := sa.getDrainedNodes(tenantA, getDrainedNodesArgs{})
	if err != nil {
		t.Fatalf("getDrainedNodes unbounded call failed: %v", err)
	}
	if len(unbounded.Nodes) != len(want) {
		t.Fatalf("unbounded call returned %d nodes, want %d", len(unbounded.Nodes), len(want))
	}

	isolated, err := sa.getDrainedNodes(tenantB, getDrainedNodesArgs{PageSize: 2})
	if err != nil {
		t.Fatalf("getDrainedNodes for tenant B failed: %v", err)
	}
	if len(isolated.Nodes) != 1 || isolated.Nodes[0].NodeID != "node-00" {
		t.Fatalf("tenant B nodes = %#v, want only node-00", isolated.Nodes)
	}
}

func TestGetReservedNodes(t *testing.T) {
	tests := []struct {
		name        string
		input       SlurmDBRowsContent
		expected    []NodeReservation
		preValidate func(*pgxpool.Pool, context.Context, *testing.T)
	}{
		{
			name:     "Empty database returns empty list",
			expected: []NodeReservation{},
		},
		{
			name: "Node in reservation is returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"IDLE"},
					Reservations:  []string{"resv1"},
				}},
				ReservationRows: []ReservationRowContent{{
					ClusterID: "cluster1",
					Name:      "resv1",
					StartTime: time.Now().Add(-1 * time.Hour),
					EndTime:   time.Now().Add(time.Hour),
				}},
			},
			expected: []NodeReservation{{
				Node: &Node{
					ClusterID:            "cluster1",
					NodeID:               "node1",
					ScontrolState:        []string{"IDLE"},
					ActiveReservations:   []string{"resv1"},
					InactiveReservations: []string{},
					Partitions:           []string{},
				},
				ReservationName: "resv1",
			}},
		},
		{
			name: "Stale node with new reservation is not returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"IDLE"},
					Reservations:  []string{"resv1"},
				}},
				ReservationRows: []ReservationRowContent{{
					ClusterID: "cluster1",
					Name:      "resv1",
					StartTime: time.Now().Add(-1 * time.Hour),
					EndTime:   time.Now().Add(time.Hour),
				}},
			},
			expected: []NodeReservation{},
			preValidate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
				sa := &slurmActivities{pool: pool}
				if _, err := sa.markNodeAsStale(ctx, markNodeAsStaleArgs{ClusterID: "cluster1", NodeID: "node1"}); err != nil {
					t.Fatalf("failed to mark node as stale: %v", err)
				}
			},
		},
		{
			name: "Node with multiple new reservations returns one entry per reservation",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"IDLE"},
					Reservations:  []string{"resv1", "resv2"},
				}},
				ReservationRows: []ReservationRowContent{
					{
						ClusterID: "cluster1",
						Name:      "resv1",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
					{
						ClusterID: "cluster1",
						Name:      "resv2",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
				},
			},
			expected: []NodeReservation{
				{
					Node: &Node{
						ClusterID:            "cluster1",
						NodeID:               "node1",
						ScontrolState:        []string{"IDLE"},
						ActiveReservations:   []string{"resv1", "resv2"},
						InactiveReservations: []string{},
						Partitions:           []string{},
					},
					ReservationName: "resv1",
				},
				{
					Node: &Node{
						ClusterID:            "cluster1",
						NodeID:               "node1",
						ScontrolState:        []string{"IDLE"},
						ActiveReservations:   []string{"resv1", "resv2"},
						InactiveReservations: []string{},
						Partitions:           []string{},
					},
					ReservationName: "resv2",
				},
			},
		},
		{
			name: "Nodes from multiple clusters are each returned",
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{
					{
						ClusterID:     "cluster1",
						NodeID:        "node1",
						ScontrolState: []string{"IDLE"},
						Reservations:  []string{"resv1"},
					},
					{
						ClusterID:     "cluster2",
						NodeID:        "node2",
						ScontrolState: []string{"IDLE"},
						Reservations:  []string{"resv2"},
					},
				},
				ReservationRows: []ReservationRowContent{
					{
						ClusterID: "cluster1",
						Name:      "resv1",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
					{
						ClusterID: "cluster2",
						Name:      "resv2",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
				},
			},
			expected: []NodeReservation{
				{
					Node: &Node{
						ClusterID:            "cluster1",
						NodeID:               "node1",
						ScontrolState:        []string{"IDLE"},
						ActiveReservations:   []string{"resv1"},
						InactiveReservations: []string{},
						Partitions:           []string{},
					},
					ReservationName: "resv1",
				},
				{
					Node: &Node{
						ClusterID:            "cluster2",
						NodeID:               "node2",
						ScontrolState:        []string{"IDLE"},
						ActiveReservations:   []string{"resv2"},
						InactiveReservations: []string{},
						Partitions:           []string{},
					},
					ReservationName: "resv2",
				},
			},
		},
	}

	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := truncateTables(pool, ctx); err != nil {
				t.Fatalf("failed to truncate tables: %v", err)
			}

			if err := syncWriter.setSlurmDB(ctx, tc.input); err != nil {
				t.Fatalf("setSlurmDB failed: %v", err)
			}

			if tc.preValidate != nil {
				tc.preValidate(pool, ctx, t)
			}

			result, err := sa.getReservedNodes(ctx, getReservedNodesArgs{})
			if err != nil {
				t.Fatalf("getReservedNodes failed: %v", err)
			}

			actual := make([]NodeReservation, len(result.NodeReservations))
			for i, nr := range result.NodeReservations {
				actual[i] = NodeReservation{Node: nr.Node, ReservationName: nr.ReservationName}
				actual[i].Node.UpdatedAt = time.Time{}
			}

			sort.Slice(actual, func(i, j int) bool {
				if actual[i].Node.NodeID != actual[j].Node.NodeID {
					return actual[i].Node.NodeID < actual[j].Node.NodeID
				}
				return actual[i].ReservationName < actual[j].ReservationName
			})
			sort.Slice(tc.expected, func(i, j int) bool {
				if tc.expected[i].Node.NodeID != tc.expected[j].Node.NodeID {
					return tc.expected[i].Node.NodeID < tc.expected[j].Node.NodeID
				}
				return tc.expected[i].ReservationName < tc.expected[j].ReservationName
			})

			if !reflect.DeepEqual(actual, tc.expected) {
				t.Errorf("node reservations not equal:\ngot:  %#v\nwant: %#v", actual, tc.expected)
				for i := range actual {
					if i < len(tc.expected) {
						if !reflect.DeepEqual(actual[i], tc.expected[i]) {
							t.Errorf("entry %d differs:\ngot:  %#v\nwant: %#v", i, actual[i], tc.expected[i])
						}
					}
				}
			}
		})
	}
}

func TestGetReservedNodesPagination(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}
	tenantA := tenantcontext.WithTenantUUIDInContext(ctx, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := tenantcontext.WithTenantUUIDInContext(ctx, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	now := time.Now()

	if err := syncWriter.setSlurmDB(tenantA, SlurmDBRowsContent{
		NodeRows: []NodeRowContent{
			{NodeID: "node-01", ScontrolState: []string{"IDLE"}, Reservations: []string{"res-a", "res-b"}},
			{NodeID: "node-02", ScontrolState: []string{"IDLE"}, Reservations: []string{"res-a"}},
		},
		ReservationRows: []ReservationRowContent{
			{Name: "res-a", StartTime: now.Add(-time.Hour), EndTime: now.Add(time.Hour)},
			{Name: "res-b", StartTime: now.Add(-time.Hour), EndTime: now.Add(time.Hour)},
		},
	}); err != nil {
		t.Fatalf("setSlurmDB for tenant A failed: %v", err)
	}
	if err := syncWriter.setSlurmDB(tenantB, SlurmDBRowsContent{
		NodeRows: []NodeRowContent{{
			NodeID: "node-00", ScontrolState: []string{"IDLE"}, Reservations: []string{"res-z"},
		}},
		ReservationRows: []ReservationRowContent{{
			Name: "res-z", StartTime: now.Add(-time.Hour), EndTime: now.Add(time.Hour),
		}},
	}); err != nil {
		t.Fatalf("setSlurmDB for tenant B failed: %v", err)
	}

	firstPage, err := sa.getReservedNodes(tenantA, getReservedNodesArgs{PageSize: 2})
	if err != nil {
		t.Fatalf("getReservedNodes first page failed: %v", err)
	}
	if len(firstPage.NodeReservations) != 2 {
		t.Fatalf("first page returned %d reservations, want 2", len(firstPage.NodeReservations))
	}
	last := firstPage.NodeReservations[len(firstPage.NodeReservations)-1]
	secondPage, err := sa.getReservedNodes(tenantA, getReservedNodesArgs{
		PageSize:             2,
		AfterNodeID:          last.Node.NodeID,
		AfterReservationName: last.ReservationName,
	})
	if err != nil {
		t.Fatalf("getReservedNodes second page failed: %v", err)
	}

	var got []string
	for _, nodeReservation := range append(firstPage.NodeReservations, secondPage.NodeReservations...) {
		got = append(got, nodeReservation.Node.NodeID+"/"+nodeReservation.ReservationName)
	}
	want := []string{"node-01/res-a", "node-01/res-b", "node-02/res-a"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("paged node reservations = %v, want %v", got, want)
	}

	unbounded, err := sa.getReservedNodes(tenantA, getReservedNodesArgs{})
	if err != nil {
		t.Fatalf("getReservedNodes unbounded call failed: %v", err)
	}
	if len(unbounded.NodeReservations) != len(want) {
		t.Fatalf("unbounded call returned %d reservations, want %d", len(unbounded.NodeReservations), len(want))
	}

	isolated, err := sa.getReservedNodes(tenantB, getReservedNodesArgs{PageSize: 2})
	if err != nil {
		t.Fatalf("getReservedNodes for tenant B failed: %v", err)
	}
	if len(isolated.NodeReservations) != 1 || isolated.NodeReservations[0].Node.NodeID != "node-00" || isolated.NodeReservations[0].ReservationName != "res-z" {
		t.Fatalf("tenant B reservations = %#v, want only node-00/res-z", isolated.NodeReservations)
	}
}

func TestGetReservedNodesUsesAsOf(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}
	asOf := time.Now().Add(-2 * time.Hour).UTC()

	if err := syncWriter.setSlurmDB(ctx, SlurmDBRowsContent{
		NodeRows: []NodeRowContent{{
			NodeID:        "node-01",
			ScontrolState: []string{"IDLE"},
			Reservations:  []string{"expired-reservation", "current-reservation"},
		}},
		ReservationRows: []ReservationRowContent{
			{
				Name:      "expired-reservation",
				StartTime: asOf.Add(-time.Hour),
				EndTime:   asOf.Add(time.Hour),
			},
			{
				Name:      "current-reservation",
				StartTime: asOf.Add(30 * time.Minute),
				EndTime:   asOf.Add(3 * time.Hour),
			},
		},
	}); err != nil {
		t.Fatalf("setSlurmDB failed: %v", err)
	}

	result, err := sa.getReservedNodes(ctx, getReservedNodesArgs{AsOf: &asOf})
	if err != nil {
		t.Fatalf("getReservedNodes with AsOf failed: %v", err)
	}
	if len(result.NodeReservations) != 1 {
		t.Fatalf("getReservedNodes with AsOf returned %d reservations, want 1", len(result.NodeReservations))
	}
	got := result.NodeReservations[0]
	if got.Node.NodeID != "node-01" || got.ReservationName != "expired-reservation" {
		t.Fatalf("getReservedNodes with AsOf returned %#v, want node-01/expired-reservation", got)
	}
	if !reflect.DeepEqual(got.Node.ActiveReservations, []string{"expired-reservation"}) {
		t.Fatalf("active reservations = %v, want [expired-reservation]", got.Node.ActiveReservations)
	}
	if !reflect.DeepEqual(got.Node.InactiveReservations, []string{"current-reservation"}) {
		t.Fatalf("inactive reservations = %v, want [current-reservation]", got.Node.InactiveReservations)
	}

	current, err := sa.getReservedNodes(ctx, getReservedNodesArgs{})
	if err != nil {
		t.Fatalf("getReservedNodes without AsOf failed: %v", err)
	}
	if len(current.NodeReservations) != 1 {
		t.Fatalf("getReservedNodes without AsOf returned %d reservations, want 1", len(current.NodeReservations))
	}
	got = current.NodeReservations[0]
	if got.Node.NodeID != "node-01" || got.ReservationName != "current-reservation" {
		t.Fatalf("getReservedNodes without AsOf returned %#v, want node-01/current-reservation", got)
	}
	if !reflect.DeepEqual(got.Node.ActiveReservations, []string{"current-reservation"}) {
		t.Fatalf("current active reservations = %v, want [current-reservation]", got.Node.ActiveReservations)
	}
	if !reflect.DeepEqual(got.Node.InactiveReservations, []string{"expired-reservation"}) {
		t.Fatalf("current inactive reservations = %v, want [expired-reservation]", got.Node.InactiveReservations)
	}
}

func TestAggregateReadsScopeByTenant(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	clusterID := "shared-cluster"
	sharedNodeID := "nvl72001-T01"
	now := time.Now()

	if err := syncWriter.setSlurmDB(ctxA, SlurmDBRowsContent{
		ClusterID: clusterID,
		NodeRows: []NodeRowContent{
			{
				ClusterID:     clusterID,
				NodeID:        sharedNodeID,
				ScontrolState: []string{"DRAIN"},
				Reason:        "tenant-a-drain",
				Partitions:    []string{"tenant-a-partition"},
				Reservations:  []string{"shared-reservation", "tenant-a-reservation"},
			},
			{
				ClusterID:     clusterID,
				NodeID:        "nvl72002-T01",
				ScontrolState: []string{"IDLE"},
				Reason:        "tenant-a-idle",
				Partitions:    []string{"tenant-a-partition"},
			},
		},
		ReservationRows: []ReservationRowContent{
			{
				ClusterID: clusterID,
				Name:      "shared-reservation",
				StartTime: now.Add(-time.Hour),
				EndTime:   now.Add(time.Hour),
			},
			{
				ClusterID: clusterID,
				Name:      "tenant-a-reservation",
				StartTime: now.Add(-time.Hour),
				EndTime:   now.Add(time.Hour),
			},
		},
		PartitionRows: []PartitionRowContent{{
			ClusterID: clusterID,
			Name:      "tenant-a-partition",
		}},
	}); err != nil {
		t.Fatalf("tenant A setSlurmDB failed: %v", err)
	}

	if err := syncWriter.setSlurmDB(ctxB, SlurmDBRowsContent{
		ClusterID: clusterID,
		NodeRows: []NodeRowContent{{
			ClusterID:     clusterID,
			NodeID:        sharedNodeID,
			ScontrolState: []string{"DOWN"},
			Reason:        "tenant-b-down",
			Partitions:    []string{"tenant-b-partition"},
			Reservations:  []string{"shared-reservation"},
		}},
		ReservationRows: []ReservationRowContent{{
			ClusterID: clusterID,
			Name:      "shared-reservation",
			StartTime: now.Add(-time.Hour),
			EndTime:   now.Add(time.Hour),
		}},
		PartitionRows: []PartitionRowContent{{
			ClusterID: clusterID,
			Name:      "tenant-b-partition",
		}},
	}); err != nil {
		t.Fatalf("tenant B setSlurmDB failed: %v", err)
	}

	t.Run("drained nodes", func(t *testing.T) {
		resultA, err := sa.getDrainedNodes(ctxA, getDrainedNodesArgs{})
		require.NoError(t, err)
		require.Len(t, resultA.Nodes, 1)
		require.Equal(t, sharedNodeID, resultA.Nodes[0].NodeID)
		require.Equal(t, "tenant-a-drain", resultA.Nodes[0].Reason)
		require.ElementsMatch(t, []string{"DRAIN"}, resultA.Nodes[0].ScontrolState)
		require.ElementsMatch(t, []string{"tenant-a-partition"}, resultA.Nodes[0].Partitions)
		require.ElementsMatch(t, []string{"shared-reservation", "tenant-a-reservation"}, resultA.Nodes[0].ActiveReservations)

		resultB, err := sa.getDrainedNodes(ctxB, getDrainedNodesArgs{})
		require.NoError(t, err)
		require.Len(t, resultB.Nodes, 1)
		require.Equal(t, sharedNodeID, resultB.Nodes[0].NodeID)
		require.Equal(t, "tenant-b-down", resultB.Nodes[0].Reason)
		require.ElementsMatch(t, []string{"DOWN"}, resultB.Nodes[0].ScontrolState)
		require.ElementsMatch(t, []string{"tenant-b-partition"}, resultB.Nodes[0].Partitions)
		require.ElementsMatch(t, []string{"shared-reservation"}, resultB.Nodes[0].ActiveReservations)
	})

	t.Run("reserved nodes", func(t *testing.T) {
		resultA, err := sa.getReservedNodes(ctxA, getReservedNodesArgs{})
		require.NoError(t, err)
		require.Len(t, resultA.NodeReservations, 2)
		reservationsA := make([]string, 0, len(resultA.NodeReservations))
		for _, nodeReservation := range resultA.NodeReservations {
			require.Equal(t, sharedNodeID, nodeReservation.Node.NodeID)
			require.ElementsMatch(t, []string{"tenant-a-partition"}, nodeReservation.Node.Partitions)
			require.ElementsMatch(t, []string{"shared-reservation", "tenant-a-reservation"}, nodeReservation.Node.ActiveReservations)
			reservationsA = append(reservationsA, nodeReservation.ReservationName)
		}
		require.ElementsMatch(t, []string{"shared-reservation", "tenant-a-reservation"}, reservationsA)

		resultB, err := sa.getReservedNodes(ctxB, getReservedNodesArgs{})
		require.NoError(t, err)
		require.Len(t, resultB.NodeReservations, 1)
		require.Equal(t, sharedNodeID, resultB.NodeReservations[0].Node.NodeID)
		require.Equal(t, "shared-reservation", resultB.NodeReservations[0].ReservationName)
		require.ElementsMatch(t, []string{"tenant-b-partition"}, resultB.NodeReservations[0].Node.Partitions)
		require.ElementsMatch(t, []string{"shared-reservation"}, resultB.NodeReservations[0].Node.ActiveReservations)
	})

	t.Run("rack unhealthy distribution", func(t *testing.T) {
		resultA, err := sa.getRackUnhealthyDistribution(ctxA, getRackUnhealthyDistributionArgs{
			RackPattern:        `(nvl72[0-9]+)-T[0-9]+`,
			RackNameMatchGroup: 1,
		})
		require.NoError(t, err)
		distributionA := map[int]int{}
		for _, row := range resultA.Distribution {
			distributionA[row.UnhealthyCount] = row.RackCount
		}
		require.Equal(t, map[int]int{0: 1, 1: 1}, distributionA)

		resultB, err := sa.getRackUnhealthyDistribution(ctxB, getRackUnhealthyDistributionArgs{
			RackPattern:        `(nvl72[0-9]+)-T[0-9]+`,
			RackNameMatchGroup: 1,
		})
		require.NoError(t, err)
		distributionB := map[int]int{}
		for _, row := range resultB.Distribution {
			distributionB[row.UnhealthyCount] = row.RackCount
		}
		require.Equal(t, map[int]int{1: 1}, distributionB)
	})

	t.Run("rack unhealthy distribution uses configured rack name match group", func(t *testing.T) {
		resultA, err := sa.getRackUnhealthyDistribution(ctxA, getRackUnhealthyDistributionArgs{
			RackPattern:        `(nvl72)([0-9]+)-T[0-9]+`,
			RackNameMatchGroup: 2,
		})
		require.NoError(t, err)

		distributionA := map[int]int{}
		for _, row := range resultA.Distribution {
			distributionA[row.UnhealthyCount] = row.RackCount
		}
		require.Equal(t, map[int]int{0: 1, 1: 1}, distributionA)
	})

	t.Run("reservation distribution", func(t *testing.T) {
		resultA, err := sa.getReservationDistribution(ctxA, getReservationDistributionArgs{})
		require.NoError(t, err)
		distributionA := map[string]int{}
		for _, row := range resultA.Distribution {
			distributionA[row.Reservation] = row.NodeCount
		}
		require.Equal(t, map[string]int{
			"No Reservation":       1,
			"shared-reservation":   1,
			"tenant-a-reservation": 1,
		}, distributionA)

		resultB, err := sa.getReservationDistribution(ctxB, getReservationDistributionArgs{})
		require.NoError(t, err)
		distributionB := map[string]int{}
		for _, row := range resultB.Distribution {
			distributionB[row.Reservation] = row.NodeCount
		}
		require.Equal(t, map[string]int{"shared-reservation": 1}, distributionB)
	})
}

func TestCheckNodeHasActiveReservations(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	tests := []struct {
		name                  string
		clusterID             string
		nodeID                string
		desiredReservations   []string
		undesiredReservations []string
		input                 SlurmDBRowsContent
		preValidate           func(*slurmActivities, context.Context, *testing.T)
		wantErr               string
	}{
		{
			name:                  "stale node",
			clusterID:             "test-cluster",
			nodeID:                "test-node-1",
			desiredReservations:   []string{"resv1"},
			undesiredReservations: []string{"resv2"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-1",
					ScontrolState: []string{"IDLE"},
					Reservations:  []string{"resv1"},
				}},
				ReservationRows: []ReservationRowContent{{
					ClusterID: "test-cluster",
					Name:      "resv1",
					StartTime: time.Now().Add(-1 * time.Hour),
					EndTime:   time.Now().Add(time.Hour),
				}},
			},
			preValidate: func(sa *slurmActivities, ctx context.Context, t *testing.T) {
				if _, err := sa.markNodeAsStale(ctx, markNodeAsStaleArgs{ClusterID: "test-cluster", NodeID: "test-node-1"}); err != nil {
					t.Fatalf("failed to mark node as stale: %v", err)
				}
			},
			wantErr: "node test-node-1 in cluster test-cluster is stale",
		},
		{
			name:                  "node has both desired and undesired reservations",
			clusterID:             "test-cluster",
			nodeID:                "test-node-2",
			desiredReservations:   []string{"resv1", "resv2"},
			undesiredReservations: []string{"resv3"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-2",
					ScontrolState: []string{"IDLE"},
					Reservations:  []string{"resv1", "resv3"},
				}},
				ReservationRows: []ReservationRowContent{
					{
						ClusterID: "test-cluster",
						Name:      "resv1",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
					{
						ClusterID: "test-cluster",
						Name:      "resv3",
						StartTime: time.Now().Add(-1 * time.Hour),
						EndTime:   time.Now().Add(time.Hour),
					},
				},
			},
			wantErr: "node test-node-2 in cluster test-cluster does not have the desired active reservations",
		},
		{
			name:                  "node has undesired reservation and no desired ones",
			clusterID:             "test-cluster",
			nodeID:                "test-node-4",
			desiredReservations:   []string{"resv1", "resv2"},
			undesiredReservations: []string{"resv3"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-4",
					ScontrolState: []string{"IDLE"},
					Reservations:  []string{"resv3"},
				}},
				ReservationRows: []ReservationRowContent{{
					ClusterID: "test-cluster",
					Name:      "resv3",
					StartTime: time.Now().Add(-1 * time.Hour),
					EndTime:   time.Now().Add(time.Hour),
				}},
			},
			wantErr: "node test-node-4 in cluster test-cluster does not have the desired active reservations",
		},
		{
			name:                  "node has desired reservation and no undesired ones",
			clusterID:             "test-cluster",
			nodeID:                "test-node-3",
			desiredReservations:   []string{"resv1", "resv2"},
			undesiredReservations: []string{"resv3"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-3",
					ScontrolState: []string{"IDLE"},
					Reservations:  []string{"resv1"},
				}},
				ReservationRows: []ReservationRowContent{{
					ClusterID: "test-cluster",
					Name:      "resv1",
					StartTime: time.Now().Add(-1 * time.Hour),
					EndTime:   time.Now().Add(time.Hour),
				}},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := truncateTables(pool, ctx); err != nil {
				t.Fatalf("failed to truncate tables: %v", err)
			}

			if err := syncWriter.setSlurmDB(ctx, tc.input); err != nil {
				t.Fatalf("setSlurmDB failed: %v", err)
			}

			if tc.preValidate != nil {
				tc.preValidate(sa, ctx, t)
			}

			_, err := sa.checkNodeHasActiveReservations(ctx, checkNodeHasActiveReservationsArgs{
				ClusterID:             tc.clusterID,
				NodeID:                tc.nodeID,
				DesiredReservations:   tc.desiredReservations,
				UndesiredReservations: tc.undesiredReservations,
			})

			if tc.wantErr != "" {
				if err == nil {
					t.Errorf("expected error containing %q, got nil", tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("expected error containing %q, got %v", tc.wantErr, err)
				}
			} else if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}

func TestHasNodeReachedState(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	tests := []struct {
		name            string
		clusterID       string
		nodeID          string
		desiredStates   []string
		undesiredStates []string
		input           SlurmDBRowsContent
		preValidate     func(*slurmActivities, context.Context, *testing.T)
		wantErr         string
	}{
		{
			name:            "stale node",
			clusterID:       "test-cluster",
			nodeID:          "test-node-1",
			desiredStates:   []string{"IDLE"},
			undesiredStates: []string{"DOWN"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-1",
					ScontrolState: []string{"IDLE"},
					Reason:        "",
				}},
			},
			preValidate: func(sa *slurmActivities, ctx context.Context, t *testing.T) {
				if _, err := sa.markNodeAsStale(ctx, markNodeAsStaleArgs{ClusterID: "test-cluster", NodeID: "test-node-1"}); err != nil {
					t.Fatalf("failed to mark node as stale: %v", err)
				}
			},
			wantErr: "node test-node-1 in cluster test-cluster is stale",
		},
		{
			name:            "node has both desired and undesired states",
			clusterID:       "test-cluster",
			nodeID:          "test-node-2",
			desiredStates:   []string{"IDLE", "ALLOCATED"},
			undesiredStates: []string{"DOWN"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-2",
					ScontrolState: []string{"IDLE", "DOWN"},
					Reason:        "",
				}},
			},
			wantErr: "node test-node-2 in cluster test-cluster is not in the desired state",
		},
		{
			name:            "node has no desired or undesired states",
			clusterID:       "test-cluster",
			nodeID:          "test-node-3",
			desiredStates:   []string{"IDLE", "ALLOCATED"},
			undesiredStates: []string{"DOWN"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-3",
					ScontrolState: []string{"MIXED"},
					Reason:        "",
				}},
			},
			wantErr: "node test-node-3 in cluster test-cluster is not in the desired state",
		},
		{
			name:            "node has only desired states",
			clusterID:       "test-cluster",
			nodeID:          "test-node-4",
			desiredStates:   []string{"IDLE", "ALLOCATED"},
			undesiredStates: []string{"DOWN"},
			input: SlurmDBRowsContent{
				NodeRows: []NodeRowContent{{
					ClusterID:     "test-cluster",
					NodeID:        "test-node-4",
					ScontrolState: []string{"IDLE"},
					Reason:        "",
				}},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := truncateTables(pool, ctx); err != nil {
				t.Fatalf("failed to truncate tables: %v", err)
			}

			if err := syncWriter.setSlurmDB(ctx, tc.input); err != nil {
				t.Fatalf("setSlurmDB failed: %v", err)
			}

			if tc.preValidate != nil {
				tc.preValidate(sa, ctx, t)
			}

			_, err := sa.checkNodeHasReachedState(ctx, checkNodeHasReachedStateArgs{
				ClusterID:       tc.clusterID,
				NodeID:          tc.nodeID,
				DesiredStates:   tc.desiredStates,
				UndesiredStates: tc.undesiredStates,
			})
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("expected no error, got: %v", err)
				}
			} else {
				if err == nil {
					t.Errorf("expected error containing %q, got nil", tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("expected error containing %q, got: %v", tc.wantErr, err)
				}
			}
		})
	}
}

func TestGetNodesWithPagination(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	// Insert test data
	// Create nodes
	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at)
		VALUES 
			('cluster1', 'node1', ARRAY['ALLOCATED'], 'None', false, now()),
			('cluster1', 'node2', ARRAY['IDLE'], 'Maintenance', false, now()),
			('cluster2', 'node3', ARRAY['DOWN'], 'Hardware failure', true, now())
	`)
	require.NoError(t, err)

	// Create partitions
	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_partitions (cluster_id, name, updated_at)
		VALUES 
			('cluster1', 'compute', now()),
			('cluster1', 'gpu', now()),
			('cluster2', 'debug', now())
	`)
	require.NoError(t, err)

	// Create node-partition relationships
	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes_partitions (cluster_id, node_id, partition_name, updated_at)
		VALUES 
			('cluster1', 'node1', 'compute', now()),
			('cluster1', 'node1', 'gpu', now()),
			('cluster1', 'node2', 'compute', now()),
			('cluster2', 'node3', 'debug', now())
	`)
	require.NoError(t, err)

	// Create reservations
	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, updated_at)
		VALUES 
			('cluster1', 'resv1', now(), now() + interval '1 hour', now()),
			('cluster1', 'resv2', now(), now() + interval '1 hour', now())
	`)
	require.NoError(t, err)

	// Create node-reservation relationships
	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name, updated_at)
		VALUES 
			('cluster1', 'node1', 'resv1', now()),
			('cluster1', 'node2', 'resv2', now())
	`)
	require.NoError(t, err)

	tests := []struct {
		name            string
		args            getNodesWithPaginationArgs
		expectedNodeIDs []string
		expectedCount   int
	}{
		{
			name: "get all nodes - no filters",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
			},
			expectedNodeIDs: []string{"node1", "node2", "node3"},
			expectedCount:   3,
		},
		{
			name: "filter by cluster ID",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialClusterIDFilter: "cluster1",
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "filter by multiple exact cluster IDs",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					ExactClusterIDsFilter: []string{"cluster1", "cluster2"},
				},
			},
			expectedNodeIDs: []string{"node1", "node2", "node3"},
			expectedCount:   3,
		},
		{
			name: "filter by node ID",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					NodeIDFilter: mustNewNodeListFilter(t, "node1"),
				},
			},
			expectedNodeIDs: []string{"node1"},
			expectedCount:   1,
		},
		{
			name: "filter by multiple exact node IDs",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					ExactNodeIDsFilter: []string{"node1", "node2"},
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "filter by state",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialStateFilter: "IDLE",
				},
			},
			expectedNodeIDs: []string{"node2"},
			expectedCount:   1,
		},
		{
			name: "filter by multiple exact states",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					ExactStatesFilter: []string{"IDLE", "ALLOCATED"},
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "filter by reason",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialReasonFilter: "hardware",
				},
			},
			expectedNodeIDs: []string{"node3"},
			expectedCount:   1,
		},
		{
			name: "filter by multiple exact reasons",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					ExactReasonsFilter: []string{"Hardware failure", "Maintenance"},
				},
			},
			expectedNodeIDs: []string{"node2", "node3"},
			expectedCount:   2,
		},
		{
			name: "filter by partition",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialPartitionFilter: "gpu",
				},
			},
			expectedNodeIDs: []string{"node1"},
			expectedCount:   1,
		},
		{
			name: "filter by multiple exact partitions",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					ExactPartitionsFilter: []string{"gpu", "compute"},
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "filter by reservation",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialReservationFilter: "resv1",
				},
			},
			expectedNodeIDs: []string{"node1"},
			expectedCount:   1,
		},
		{
			name: "filter by reservation regex alternation",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialReservationFilter: "resv1|resv2",
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "exclude nodes with reservation matching regex",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialReservationFilter: "!resv1",
				},
			},
			expectedNodeIDs: []string{"node2", "node3"},
			expectedCount:   2,
		},
		{
			name: "exclude nodes with reservation matching multiple regex",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialReservationFilter: "!(resv1|resv2)",
				},
			},
			expectedNodeIDs: []string{"node3"},
			expectedCount:   1,
		},
		{
			name: "exclude nodes with any reservation matching regex prefix",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					PartialReservationFilter: "!^resv",
				},
			},
			expectedNodeIDs: []string{"node3"},
			expectedCount:   1,
		},
		{
			name: "filter by multiple exact reservations",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					ExactReservationsFilter: []string{"resv1", "resv2"},
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "multiple filters",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					NodeIDFilter:           mustNewNodeListFilter(t, "node"),
					PartialPartitionFilter: "compute",
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "multiple filters with multiple exact values for the same filter",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					NodeIDFilter:          mustNewNodeListFilter(t, "node"),
					ExactPartitionsFilter: []string{"compute", "gpu"},
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "exclude stale nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					ExcludeStaleNodes: true,
				},
			},
			expectedNodeIDs: []string{"node1", "node2"},
			expectedCount:   2,
		},
		{
			name: "exclude nodes with reservations",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					AllowedReservations: []string{}, // Empty slice = exclude nodes with reservations
				},
			},
			expectedNodeIDs: []string{"node3"},
			expectedCount:   1, // Only node3 has no reservations
		},
		{
			name: "exclude nodes with reservations combined with other filters",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					AllowedReservations: []string{}, // Empty slice = exclude nodes with reservations
					ExcludeStaleNodes:   true,
				},
			},
			expectedNodeIDs: []string{}, // node3 is stale and has no reservations, but we're excluding stale nodes
			expectedCount:   0,
		},
		{
			name: "partial match filter",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					NodeIDFilter: mustNewNodeListFilter(t, "node"),
				},
			},
			expectedNodeIDs: []string{"node1", "node2", "node3"},
			expectedCount:   3,
		},
		{
			name: "pagination - page 1, size 1",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 1,
				},
			},
			expectedNodeIDs: []string{"node1"},
			expectedCount:   3, // Total count should still be 3
		},
		{
			name: "pagination - page 2, size 1",
			args: getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     2,
					PageSize: 1,
				},
			},
			expectedNodeIDs: []string{"node2"},
			expectedCount:   3, // Total count should still be 3
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := sa.getNodesWithPagination(ctx, tt.args)
			require.NoError(t, err)
			require.NotNil(t, result)
			require.NotNil(t, result.Nodes)

			// Check total count
			require.Equal(t, tt.expectedCount, result.Nodes.Total)

			// Check node IDs
			actualNodeIDs := make([]string, len(result.Nodes.Nodes))
			for i, node := range result.Nodes.Nodes {
				actualNodeIDs[i] = node.NodeID
			}
			require.ElementsMatch(t, tt.expectedNodeIDs, actualNodeIDs)

			// the summary read answers the same page of the same rows, in the
			// same order, carrying only the projected fields
			summaries, err := sa.getNodeSummariesWithPagination(ctx, tt.args)
			if err != nil {
				t.Fatalf("getNodeSummariesWithPagination: %v", err)
			}
			if summaries.Total != result.Nodes.Total || len(summaries.Nodes) != len(result.Nodes.Nodes) {
				t.Fatalf("summaries = %d of %d, want %d of %d", len(summaries.Nodes), summaries.Total, len(result.Nodes.Nodes), result.Nodes.Total)
			}
			for i, full := range result.Nodes.Nodes {
				want := &NodeSummary{NodeID: full.NodeID, ScontrolState: full.ScontrolState, ActiveReservations: full.ActiveReservations, InactiveReservations: full.InactiveReservations, Reason: full.Reason}
				if !reflect.DeepEqual(summaries.Nodes[i], want) {
					t.Errorf("summary %d = %+v, want %+v", i, summaries.Nodes[i], want)
				}
			}
		})
	}
}

func TestGetNodesWithPaginationTimeRangeFilters(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	now := time.Now().UTC()
	oneHourAgo := now.Add(-1 * time.Hour)
	twoHoursAgo := now.Add(-2 * time.Hour)
	threeHoursAgo := now.Add(-3 * time.Hour)

	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at, last_busy_at, reason_changed_at)
		VALUES
			('cluster1', 'recent',    ARRAY['IDLE'], '', false, $1, $1, $1),
			('cluster1', 'mid',       ARRAY['IDLE'], '', false, $2, $2, $2),
			('cluster1', 'old',       ARRAY['IDLE'], '', false, $3, $3, $3)
	`, oneHourAgo, twoHoursAgo, threeHoursAgo)
	if err != nil {
		t.Fatalf("insert test nodes: %v", err)
	}

	basePagination := PaginationArgs{Page: 1, PageSize: 10}

	tests := []struct {
		name            string
		args            getNodesWithPaginationArgs
		expectedNodeIDs []string
	}{
		{
			name: "updated_at_after filters out older nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters:    NodeFilters{UpdatedAfterFilter: twoHoursAgo},
			},
			expectedNodeIDs: []string{"recent", "mid"},
		},
		{
			name: "updated_at_before filters out newer nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters:    NodeFilters{UpdatedBeforeFilter: twoHoursAgo},
			},
			expectedNodeIDs: []string{"old"},
		},
		{
			name: "updated_at range selects middle node",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters: NodeFilters{
					UpdatedAfterFilter:  twoHoursAgo,
					UpdatedBeforeFilter: oneHourAgo,
				},
			},
			expectedNodeIDs: []string{"mid"},
		},
		{
			name: "last_busy_at_after filters out older nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters:    NodeFilters{LastBusyAfterFilter: twoHoursAgo},
			},
			expectedNodeIDs: []string{"recent", "mid"},
		},
		{
			name: "last_busy_at_before filters out newer nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters:    NodeFilters{LastBusyBeforeFilter: twoHoursAgo},
			},
			expectedNodeIDs: []string{"old"},
		},
		{
			name: "reason_changed_at_after filters out older nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters:    NodeFilters{ReasonChangedAfterFilter: twoHoursAgo},
			},
			expectedNodeIDs: []string{"recent", "mid"},
		},
		{
			name: "reason_changed_at_before filters out newer nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters:    NodeFilters{ReasonChangedBeforeFilter: twoHoursAgo},
			},
			expectedNodeIDs: []string{"old"},
		},
		{
			name: "no time filters returns all nodes",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
			},
			expectedNodeIDs: []string{"recent", "mid", "old"},
		},
		{
			name: "combined time filters across different fields",
			args: getNodesWithPaginationArgs{
				PaginationArgs: basePagination,
				NodeFilters: NodeFilters{
					UpdatedAfterFilter:       threeHoursAgo,
					LastBusyBeforeFilter:     oneHourAgo,
					ReasonChangedAfterFilter: threeHoursAgo,
				},
			},
			expectedNodeIDs: []string{"mid", "old"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := sa.getNodesWithPagination(ctx, tt.args)
			if err != nil {
				t.Fatalf("getNodesWithPagination() error: %v", err)
			}
			if result.Nodes == nil {
				t.Fatal("getNodesWithPagination() returned nil Nodes")
			}

			actualNodeIDs := make([]string, len(result.Nodes.Nodes))
			for i, node := range result.Nodes.Nodes {
				actualNodeIDs[i] = node.NodeID
			}
			sort.Strings(actualNodeIDs)
			sort.Strings(tt.expectedNodeIDs)
			if !reflect.DeepEqual(actualNodeIDs, tt.expectedNodeIDs) {
				t.Errorf("node IDs = %v, want %v", actualNodeIDs, tt.expectedNodeIDs)
			}
			if result.Nodes.Total != len(tt.expectedNodeIDs) {
				t.Errorf("total count = %d, want %d", result.Nodes.Total, len(tt.expectedNodeIDs))
			}
		})
	}
}

func TestGetNodesWithPaginationScopesByTenant(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	clusterID := "shared-cluster"
	now := time.Now()

	if err := syncWriter.setSlurmDB(ctxA, SlurmDBRowsContent{
		ClusterID: clusterID,
		NodeRows: []NodeRowContent{
			{
				ClusterID:     clusterID,
				NodeID:        "shared-node",
				ScontrolState: []string{"IDLE"},
				Reason:        "tenant-a-reason",
				Partitions:    []string{"tenant-a-partition"},
				Reservations:  []string{"shared-reservation", "tenant-a-reservation"},
			},
			{
				ClusterID:     clusterID,
				NodeID:        "tenant-a-node",
				ScontrolState: []string{"ALLOCATED"},
				Reason:        "tenant-a-only",
				Partitions:    []string{"tenant-a-partition"},
			},
		},
		ReservationRows: []ReservationRowContent{
			{
				ClusterID: clusterID,
				Name:      "shared-reservation",
				StartTime: now.Add(-time.Hour),
				EndTime:   now.Add(time.Hour),
			},
			{
				ClusterID: clusterID,
				Name:      "tenant-a-reservation",
				StartTime: now.Add(-time.Hour),
				EndTime:   now.Add(time.Hour),
			},
		},
		PartitionRows: []PartitionRowContent{{
			ClusterID: clusterID,
			Name:      "tenant-a-partition",
		}},
	}); err != nil {
		t.Fatalf("tenant A setSlurmDB failed: %v", err)
	}

	if err := syncWriter.setSlurmDB(ctxB, SlurmDBRowsContent{
		ClusterID: clusterID,
		NodeRows: []NodeRowContent{{
			ClusterID:     clusterID,
			NodeID:        "shared-node",
			ScontrolState: []string{"DOWN"},
			Reason:        "tenant-b-reason",
			Partitions:    []string{"tenant-b-partition"},
			Reservations:  []string{"tenant-b-reservation"},
		}},
		ReservationRows: []ReservationRowContent{{
			ClusterID: clusterID,
			Name:      "tenant-b-reservation",
			StartTime: now.Add(-time.Hour),
			EndTime:   now.Add(time.Hour),
		}},
		PartitionRows: []PartitionRowContent{{
			ClusterID: clusterID,
			Name:      "tenant-b-partition",
		}},
	}); err != nil {
		t.Fatalf("tenant B setSlurmDB failed: %v", err)
	}

	resultA, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
	})
	require.NoError(t, err)
	require.Equal(t, 2, resultA.Nodes.Total)
	require.Len(t, resultA.Nodes.Nodes, 2)
	nodesA := map[string]*Node{}
	for _, node := range resultA.Nodes.Nodes {
		nodesA[node.NodeID] = node
	}
	require.NotNil(t, nodesA["shared-node"])
	require.Equal(t, []string{"IDLE"}, nodesA["shared-node"].ScontrolState)
	require.Equal(t, "tenant-a-reason", nodesA["shared-node"].Reason)
	require.ElementsMatch(t, []string{"tenant-a-partition"}, nodesA["shared-node"].Partitions)
	require.ElementsMatch(t, []string{"shared-reservation", "tenant-a-reservation"}, nodesA["shared-node"].ActiveReservations)

	resultB, err := sa.getNodesWithPagination(ctxB, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
	})
	require.NoError(t, err)
	require.Equal(t, 1, resultB.Nodes.Total)
	require.Len(t, resultB.Nodes.Nodes, 1)
	require.Equal(t, "shared-node", resultB.Nodes.Nodes[0].NodeID)
	require.Equal(t, []string{"DOWN"}, resultB.Nodes.Nodes[0].ScontrolState)
	require.Equal(t, "tenant-b-reason", resultB.Nodes.Nodes[0].Reason)
	require.ElementsMatch(t, []string{"tenant-b-partition"}, resultB.Nodes.Nodes[0].Partitions)
	require.ElementsMatch(t, []string{"tenant-b-reservation"}, resultB.Nodes.Nodes[0].ActiveReservations)

	pageA, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 1},
	})
	require.NoError(t, err)
	require.Equal(t, 2, pageA.Nodes.Total)
	require.Len(t, pageA.Nodes.Nodes, 1)
	require.Equal(t, "shared-node", pageA.Nodes.Nodes[0].NodeID)

	tenantBPartition, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
		NodeFilters:    NodeFilters{PartialPartitionFilter: "tenant-b-partition"},
	})
	require.NoError(t, err)
	require.Equal(t, 0, tenantBPartition.Nodes.Total)
	require.Empty(t, tenantBPartition.Nodes.Nodes)

	exactTenantBPartition, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
		NodeFilters:    NodeFilters{ExactPartitionsFilter: []string{"tenant-b-partition"}},
	})
	require.NoError(t, err)
	require.Equal(t, 0, exactTenantBPartition.Nodes.Total)
	require.Empty(t, exactTenantBPartition.Nodes.Nodes)

	tenantBReservation, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
		NodeFilters:    NodeFilters{PartialReservationFilter: "tenant-b-reservation"},
	})
	require.NoError(t, err)
	require.Equal(t, 0, tenantBReservation.Nodes.Total)
	require.Empty(t, tenantBReservation.Nodes.Nodes)

	exactTenantBReservation, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
		NodeFilters:    NodeFilters{ExactReservationsFilter: []string{"tenant-b-reservation"}},
	})
	require.NoError(t, err)
	require.Equal(t, 0, exactTenantBReservation.Nodes.Total)
	require.Empty(t, exactTenantBReservation.Nodes.Nodes)

	allowedA, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
		NodeFilters: NodeFilters{
			AllowedReservations: []string{"shared-reservation", "tenant-a-reservation"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 2, allowedA.Nodes.Total)

	countA, err := sa.getNodesWithPagination(ctxA, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
		NodeFilters: NodeFilters{
			ReservationCountOperator: "gt",
			ReservationCountValue:    1,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, countA.Nodes.Total)
	require.Len(t, countA.Nodes.Nodes, 1)
	require.Equal(t, "shared-node", countA.Nodes.Nodes[0].NodeID)

	countB, err := sa.getNodesWithPagination(ctxB, getNodesWithPaginationArgs{
		PaginationArgs: PaginationArgs{Page: 1, PageSize: 10},
		NodeFilters: NodeFilters{
			ReservationCountOperator: "gt",
			ReservationCountValue:    1,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 0, countB.Nodes.Total)
	require.Empty(t, countB.Nodes.Nodes)
}

func TestGetAllReservations(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	// Create reservations
	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, updated_at)
		VALUES 
			('cluster1', 'resv1', now(), now() + interval '1 hour', now()),
			('cluster1', 'resv2', now(), now() + interval '1 hour', now())
	`)
	require.NoError(t, err)

	// Get all reservations
	result, err := sa.getAllReservations(ctx, getAllReservationsArgs{})
	require.NoError(t, err)
	require.Equal(t, 2, len(result.Reservations))
	require.ElementsMatch(t, []string{"resv1", "resv2"}, result.Reservations)
}

func TestGetNodeReservationConflicts(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}
	now := time.Now()

	if err := syncWriter.setSlurmDB(ctx, SlurmDBRowsContent{
		NodeRows: []NodeRowContent{{
			ClusterID:     "cluster1",
			NodeID:        "node1",
			ScontrolState: []string{"IDLE"},
			Reservations:  []string{"target", "active-conflict", "future-conflict", "past", "after-target"},
		}},
		ReservationRows: []ReservationRowContent{
			{ClusterID: "cluster1", Name: "target", StartTime: now.Add(-24 * time.Hour), EndTime: now.Add(30 * 24 * time.Hour)},
			{ClusterID: "cluster1", Name: "active-conflict", StartTime: now.Add(-time.Hour), EndTime: now.Add(time.Hour)},
			{ClusterID: "cluster1", Name: "future-conflict", StartTime: now.Add(24 * time.Hour), EndTime: now.Add(48 * time.Hour)},
			{ClusterID: "cluster1", Name: "past", StartTime: now.Add(-12 * time.Hour), EndTime: now.Add(-time.Hour)},
			{ClusterID: "cluster1", Name: "after-target", StartTime: now.Add(31 * 24 * time.Hour), EndTime: now.Add(32 * 24 * time.Hour)},
		},
	}); err != nil {
		t.Fatalf("setSlurmDB failed: %v", err)
	}

	result, err := sa.getNodeReservationConflicts(ctx, getNodeReservationConflictsArgs{
		NodeID:          "node1",
		ReservationName: "target",
	})
	if err != nil {
		t.Fatalf("getNodeReservationConflicts failed: %v", err)
	}
	want := []string{"active-conflict", "future-conflict"}
	if !reflect.DeepEqual(result.Reservations, want) {
		t.Errorf("reservations = %v, want %v", result.Reservations, want)
	}
}

func TestGetActiveReservations(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	// Create reservations with different end times
	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, updated_at)
		VALUES 
			-- Active reservations (currently active)
			('cluster1', 'active_resv1', now() - interval '1 hour', now() + interval '1 hour', now()),
			('cluster1', 'active_resv2', now() - interval '2 hours', now() + interval '2 hours', now()),
			-- Not yet started reservation (start in the future)
			('cluster1', 'future_resv1', now() + interval '1 hour', now() + interval '3 hours', now()),
			-- Expired reservations (end in the past)
			('cluster1', 'expired_resv1', now() - interval '3 hours', now() - interval '1 hour', now()),
			('cluster1', 'expired_resv2', now() - interval '4 hours', now() - interval '2 hours', now())
	`)
	require.NoError(t, err)

	// Get active reservations
	result, err := sa.getActiveReservations(ctx, getActiveReservationsArgs{})
	require.NoError(t, err)

	// Should only return the 2 currently active reservations (not expired, not future)
	require.Equal(t, 2, len(result.Reservations))

	// Extract names for comparison
	names := make([]string, len(result.Reservations))
	for i, r := range result.Reservations {
		names[i] = r.Name
		// Verify that full reservation data is returned
		require.NotEmpty(t, r.ClusterID)
		require.NotEmpty(t, r.Name)
		require.False(t, r.StartTime.IsZero())
		require.False(t, r.EndTime.IsZero())
		require.False(t, r.UpdatedAt.IsZero())
	}
	require.ElementsMatch(t, []string{"active_resv1", "active_resv2"}, names)
}

func TestReservationDistributionCountsOnlyActiveReservations(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, stale, updated_at)
		VALUES
			('cluster1', 'node_active_and_expired', ARRAY['IDLE'], false, now()),
			('cluster1', 'node_expired_only', ARRAY['IDLE'], false, now()),
			('cluster1', 'node_without_reservation', ARRAY['IDLE'], false, now())
	`)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, updated_at)
		VALUES
			('cluster1', 'active_resv', now() - interval '1 hour', now() + interval '1 hour', now()),
			('cluster1', 'expired_resv', now() - interval '3 hours', now() - interval '1 hour', now()),
			('cluster1', 'expired_only_resv', now() - interval '4 hours', now() - interval '2 hours', now())
	`)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name, updated_at)
		VALUES
			('cluster1', 'node_active_and_expired', 'active_resv', now()),
			('cluster1', 'node_active_and_expired', 'expired_resv', now()),
			('cluster1', 'node_expired_only', 'expired_only_resv', now())
	`)
	require.NoError(t, err)

	result, err := sa.getReservationDistribution(ctx, getReservationDistributionArgs{})
	require.NoError(t, err)

	distribution := make(map[string]int, len(result.Distribution))
	for _, row := range result.Distribution {
		distribution[row.Reservation] = row.NodeCount
	}

	require.Equal(t, map[string]int{
		"active_resv":    1,
		"No Reservation": 2,
	}, distribution)
	require.NotContains(t, distribution, "expired_resv")
	require.NotContains(t, distribution, "expired_only_resv")
}

func TestReservationReadsScopeByTenant(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	syncWriter := &slurmSyncWriter{pool: pool}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())
	now := time.Now()

	if err := syncWriter.setSlurmDB(ctxA, SlurmDBRowsContent{
		ClusterID: "cluster-a",
		ReservationRows: []ReservationRowContent{
			{
				ClusterID: "cluster-a",
				Name:      "shared-reservation",
				StartTime: now.Add(-time.Hour),
				EndTime:   now.Add(time.Hour),
			},
			{
				ClusterID: "cluster-a",
				Name:      "tenant-a-reservation",
				StartTime: now.Add(-time.Hour),
				EndTime:   now.Add(time.Hour),
			},
		},
	}); err != nil {
		t.Fatalf("tenant A setSlurmDB failed: %v", err)
	}

	if err := syncWriter.setSlurmDB(ctxB, SlurmDBRowsContent{
		ClusterID: "cluster-b",
		ReservationRows: []ReservationRowContent{
			{
				ClusterID: "cluster-b",
				Name:      "shared-reservation",
				StartTime: now.Add(-3 * time.Hour),
				EndTime:   now.Add(-2 * time.Hour),
			},
			{
				ClusterID: "cluster-b",
				Name:      "tenant-b-reservation",
				StartTime: now.Add(-time.Hour),
				EndTime:   now.Add(time.Hour),
			},
		},
	}); err != nil {
		t.Fatalf("tenant B setSlurmDB failed: %v", err)
	}

	allA, err := sa.getAllReservations(ctxA, getAllReservationsArgs{})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"shared-reservation", "tenant-a-reservation"}, allA.Reservations)

	allB, err := sa.getAllReservations(ctxB, getAllReservationsArgs{})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"shared-reservation", "tenant-b-reservation"}, allB.Reservations)

	activeA, err := sa.getActiveReservations(ctxA, getActiveReservationsArgs{})
	require.NoError(t, err)
	activeANames := make([]string, len(activeA.Reservations))
	for i, reservation := range activeA.Reservations {
		activeANames[i] = reservation.Name
	}
	require.ElementsMatch(t, []string{"shared-reservation", "tenant-a-reservation"}, activeANames)

	activeB, err := sa.getActiveReservations(ctxB, getActiveReservationsArgs{})
	require.NoError(t, err)
	activeBNames := make([]string, len(activeB.Reservations))
	for i, reservation := range activeB.Reservations {
		activeBNames[i] = reservation.Name
	}
	require.ElementsMatch(t, []string{"tenant-b-reservation"}, activeBNames)
}

func TestAllowedReservationsFilter(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	// Create nodes - one with reservation, one without
	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at)
		VALUES 
			('cluster1', 'node_with_resv', ARRAY['IDLE'], 'None', false, now()),
			('cluster1', 'node_without_resv', ARRAY['IDLE'], 'None', false, now())
	`)
	require.NoError(t, err)

	// Create reservation
	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, updated_at)
		VALUES ('cluster1', 'test_resv', now(), now() + interval '1 hour', now())
	`)
	require.NoError(t, err)

	// Assign one node to reservation
	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name, updated_at)
		VALUES ('cluster1', 'node_with_resv', 'test_resv', now())
	`)
	require.NoError(t, err)

	tests := []struct {
		name                string
		allowedReservations []string
		expectedNodeIDs     []string
		expectedCount       int
	}{
		{
			name:                "exclude nodes with reservations (empty slice)",
			allowedReservations: []string{},
			expectedNodeIDs:     []string{"node_without_resv"},
			expectedCount:       1,
		},
		{
			name:                "allow all nodes (nil slice)",
			allowedReservations: nil,
			expectedNodeIDs:     []string{"node_with_resv", "node_without_resv"},
			expectedCount:       2,
		},
		{
			name:                "allow specific reservations",
			allowedReservations: []string{"test_resv"},
			expectedNodeIDs:     []string{"node_with_resv", "node_without_resv"},
			expectedCount:       2,
		},
		{
			name:                "allow different reservations (excludes our test_resv)",
			allowedReservations: []string{"other_resv"},
			expectedNodeIDs:     []string{"node_without_resv"},
			expectedCount:       1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := sa.getNodesWithPagination(ctx, getNodesWithPaginationArgs{
				PaginationArgs: PaginationArgs{
					Page:     1,
					PageSize: 10,
				},
				NodeFilters: NodeFilters{
					AllowedReservations: tt.allowedReservations,
				},
			})
			require.NoError(t, err)
			require.NotNil(t, result)
			require.NotNil(t, result.Nodes)

			// Check total count
			require.Equal(t, tt.expectedCount, result.Nodes.Total)

			// Check node IDs
			actualNodeIDs := make([]string, len(result.Nodes.Nodes))
			for i, node := range result.Nodes.Nodes {
				actualNodeIDs[i] = node.NodeID
			}
			require.ElementsMatch(t, tt.expectedNodeIDs, actualNodeIDs)
		})
	}
}

func TestGetLastUpdateTime(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	// Test with empty table
	result, err := sa.getLastUpdateTime(ctx, getLastUpdateTimeArgs{})
	require.NoError(t, err)
	require.True(t, result.LastUpdateTime.IsZero()) // Should return zero time when table is empty

	// Insert some nodes with different update times
	updateTime1 := time.Now().Add(-2 * time.Hour).UTC()
	updateTime2 := time.Now().Add(-1 * time.Hour).UTC()
	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, updated_at)
		VALUES 
			('cluster1', 'node1', '{}', $1),
			('cluster1', 'node2', '{}', $2)
	`, updateTime1, updateTime2)
	require.NoError(t, err)

	// Get last update time - should return the most recent update
	result, err = sa.getLastUpdateTime(ctx, getLastUpdateTimeArgs{})
	require.NoError(t, err)
	require.Equal(t, updateTime2.Unix(), result.LastUpdateTime.Unix())
}

func TestCheckIfLastUpdateAfter(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	// Insert a node with known update time
	updateTime := time.Now().Add(-1 * time.Hour).UTC()
	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, updated_at)
		VALUES ('cluster1', 'node1', '{}', $1)
	`, updateTime)
	require.NoError(t, err)

	tests := []struct {
		name        string
		minimumTime time.Time
		wantErr     bool
	}{
		{
			name:        "minimum time before update time",
			minimumTime: updateTime.Add(-2 * time.Hour),
			wantErr:     false,
		},
		{
			name:        "minimum time after update time",
			minimumTime: updateTime.Add(time.Hour),
			wantErr:     true,
		},
		{
			name:        "minimum time equal to update time",
			minimumTime: updateTime,
			wantErr:     true, // Should fail as we need strictly after
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := sa.checkIfLastUpdateAfter(ctx, checkIfLastUpdateAfterArgs{
				MinimumTime: tt.minimumTime,
			})
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// A sync that read Slurm before a wait began holds the state from before the
// waiting script's own change, so it must not end the wait even when it commits
// after the wait began.
func TestWaitIsEndedOnlyBySyncsThatReadAfterItBegan(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}
	writer := &slurmSyncWriter{pool: pool}
	dbNow := func() time.Time {
		var now time.Time
		if err := pool.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			t.Fatalf("read database time: %v", err)
		}
		return now
	}
	sync := func(readAt time.Time) {
		if err := writer.setSlurmDB(ctx, SlurmDBRowsContent{
			ClusterID: "cluster1",
			ReadAt:    readAt,
			NodeRows:  []NodeRowContent{{ClusterID: "cluster1", NodeID: "node1", ScontrolState: []string{"IDLE"}}},
		}); err != nil {
			t.Fatalf("setSlurmDB failed: %v", err)
		}
	}

	sync(dbNow())
	inFlightReadAt := dbNow()
	wait, err := sa.getLastUpdateTime(ctx, getLastUpdateTimeArgs{})
	if err != nil {
		t.Fatalf("getLastUpdateTime failed: %v", err)
	}

	sync(inFlightReadAt)
	if _, err := sa.checkIfLastUpdateAfter(ctx, checkIfLastUpdateAfterArgs{MinimumTime: wait.minimumTime()}); err == nil {
		t.Fatal("a sync that read before the wait began ended the wait")
	}

	sync(dbNow())
	if _, err := sa.checkIfLastUpdateAfter(ctx, checkIfLastUpdateAfterArgs{MinimumTime: wait.minimumTime()}); err != nil {
		t.Fatalf("a sync that read after the wait began did not end it: %v", err)
	}
}

func TestLastUpdateChecksScopeByTenant(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	sa := &slurmActivities{pool: pool}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	tenantAUpdate := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	tenantBUpdate := time.Date(2026, 1, 1, 11, 0, 0, 0, time.UTC)
	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, updated_at)
		VALUES
			($1, 'shared-cluster', 'shared-node', '{}', $2),
			($3, 'shared-cluster', 'shared-node', '{}', $4)
	`, tenantA, tenantAUpdate, tenantB, tenantBUpdate)
	require.NoError(t, err)

	resultA, err := sa.getLastUpdateTime(ctxA, getLastUpdateTimeArgs{})
	require.NoError(t, err)
	require.Equal(t, tenantAUpdate.Unix(), resultA.LastUpdateTime.Unix())

	resultB, err := sa.getLastUpdateTime(ctxB, getLastUpdateTimeArgs{})
	require.NoError(t, err)
	require.Equal(t, tenantBUpdate.Unix(), resultB.LastUpdateTime.Unix())

	threshold := tenantAUpdate.Add(30 * time.Minute)
	_, err = sa.checkIfLastUpdateAfter(ctxA, checkIfLastUpdateAfterArgs{MinimumTime: threshold})
	require.Error(t, err)

	_, err = sa.checkIfLastUpdateAfter(ctxB, checkIfLastUpdateAfterArgs{MinimumTime: threshold})
	require.NoError(t, err)
}

// TestGetNodesWithPaginationMultiplePages verifies that the pagination loop pattern
// correctly fetches all nodes across multiple pages. This validates the fix for a bug
// where the loop condition exited prematurely, missing nodes beyond the first few pages.
//
// The same pagination pattern is used by the get_nodes Starlark function iterator.
func TestGetNodesWithPaginationMultiplePages(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	// Create 100 nodes to ensure multiple pages are needed
	nodeCount := 100
	_, err := PrepopulateDB(ctx, pool, nodeCount, 3, 3, true, false, false)
	require.NoError(t, err)

	sa := &slurmActivities{pool: pool}

	// Fetch nodes with a small page size to force multiple pages
	pageSize := 25
	var allNodes []*Node

	for page := 1; ; page++ {
		result, err := sa.getNodesWithPagination(ctx, getNodesWithPaginationArgs{
			PaginationArgs: PaginationArgs{
				Page:     page,
				PageSize: pageSize,
			},
		})
		require.NoError(t, err)

		allNodes = append(allNodes, result.Nodes.Nodes...)

		// Break if we've fetched all nodes, or if no more results are returned
		if len(allNodes) >= result.Nodes.Total || len(result.Nodes.Nodes) == 0 {
			break
		}
	}

	// Verify we got all nodes
	require.Equal(t, nodeCount, len(allNodes), "Should fetch all %d nodes across multiple pages", nodeCount)
}

func TestRecordSeenNodesFromSyncRecordsRecentNodes(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("history.NewModule returned error: %v", err)
	}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	cutoff := time.Date(2026, 6, 8, 12, 0, 0, 0, time.UTC)
	_, _, err = historyMod.RecordSeenNodes(ctxA, "wf-before", "run-before", "cluster1", []string{"known-node", "missing-node"})
	if err != nil {
		t.Fatalf("seed history: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
		VALUES
			($1, 'cluster1', 'known-node', ARRAY['IDLE'], '', false, $3, $3),
			($1, 'cluster1', 'new-node', ARRAY['IDLE'], '', false, $3, $3),
			($1, 'cluster1', 'stale-before-cutoff-node', ARRAY['IDLE'], '', false, $4, $4),
			($2, 'cluster1', 'tenant-b-node', ARRAY['IDLE'], '', false, $3, $3)
	`, tenantA, tenantB, cutoff.Add(time.Minute), cutoff.Add(-time.Minute))
	if err != nil {
		t.Fatalf("seed slurm nodes: %v", err)
	}

	sm := &Module{sa: &slurmActivities{pool: pool}, history: historyMod, clusterID: "module-cluster"}
	result, err := executeSlurmActivity[recordSeenNodesFromSyncResult](t, sm.recordSeenNodesFromSync, recordSeenNodesFromSyncArgs{Cutoff: cutoff}, ctxA)
	if err != nil {
		t.Fatalf("recordSeenNodesFromSync returned error: %v", err)
	}
	if result.RecentlySeenNodes != 2 {
		t.Fatalf("RecentlySeenNodes = %d, want 2", result.RecentlySeenNodes)
	}
	if result.CountSeen != 1 {
		t.Fatalf("CountSeen = %d, want 1", result.CountSeen)
	}
	if result.CountUnseen != 1 {
		t.Fatalf("CountUnseen = %d, want 1", result.CountUnseen)
	}

	knownHosts, err := historyMod.KnownHosts(ctxA, "cluster1")
	if err != nil {
		t.Fatalf("KnownHosts returned error: %v", err)
	}
	wantKnownHosts := []string{"known-node", "new-node"}
	if !reflect.DeepEqual(knownHosts, wantKnownHosts) {
		t.Fatalf("KnownHosts = %v, want %v", knownHosts, wantKnownHosts)
	}

	moduleClusterKnownHosts, err := historyMod.KnownHosts(ctxA, "module-cluster")
	if err != nil {
		t.Fatalf("KnownHosts module cluster returned error: %v", err)
	}
	if len(moduleClusterKnownHosts) != 0 {
		t.Fatalf("KnownHosts module cluster = %v, want empty", moduleClusterKnownHosts)
	}

	tenantBKnownHosts, err := historyMod.KnownHosts(ctxB, "cluster1")
	if err != nil {
		t.Fatalf("KnownHosts tenantB returned error: %v", err)
	}
	if len(tenantBKnownHosts) != 0 {
		t.Fatalf("KnownHosts tenantB = %v, want empty", tenantBKnownHosts)
	}
}

func TestRecordSeenNodesFromSyncKeepsKnownHostsWhenNoRecentNodes(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("history.NewModule returned error: %v", err)
	}

	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())

	cutoff := time.Date(2026, 6, 8, 12, 0, 0, 0, time.UTC)
	_, _, err = historyMod.RecordSeenNodes(ctxA, "wf-before", "run-before", "cluster1", []string{"known-node", "missing-node"})
	if err != nil {
		t.Fatalf("seed history: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
		VALUES
			($1, 'cluster1', 'known-node', ARRAY['IDLE'], '', false, $2, $2),
			($1, 'cluster1', 'missing-node', ARRAY['IDLE'], '', false, $2, $2)
	`, tenantA, cutoff.Add(-time.Minute))
	if err != nil {
		t.Fatalf("seed slurm nodes: %v", err)
	}

	sm := &Module{sa: &slurmActivities{pool: pool}, history: historyMod, clusterID: "cluster1"}
	result, err := executeSlurmActivity[recordSeenNodesFromSyncResult](t, sm.recordSeenNodesFromSync, recordSeenNodesFromSyncArgs{Cutoff: cutoff}, ctxA)
	if err != nil {
		t.Fatalf("recordSeenNodesFromSync returned error: %v", err)
	}
	if result.RecentlySeenNodes != 0 {
		t.Fatalf("RecentlySeenNodes = %d, want 0", result.RecentlySeenNodes)
	}
	if result.CountSeen != 0 {
		t.Fatalf("CountSeen = %d, want 0", result.CountSeen)
	}
	if result.CountUnseen != 0 {
		t.Fatalf("CountUnseen = %d, want 0", result.CountUnseen)
	}

	knownHosts, err := historyMod.KnownHosts(ctxA, "cluster1")
	if err != nil {
		t.Fatalf("KnownHosts returned error: %v", err)
	}
	wantKnownHosts := []string{"known-node", "missing-node"}
	if !reflect.DeepEqual(knownHosts, wantKnownHosts) {
		t.Fatalf("KnownHosts = %v, want %v", knownHosts, wantKnownHosts)
	}
}

func TestRecordSeenNodesFromSyncReturnsRetryableErrors(t *testing.T) {
	t.Run("query failure returns activity error", func(t *testing.T) {
		pool := dbtest.NewMaestroTestDB(t)
		historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
		if err != nil {
			t.Fatalf("history.NewModule returned error: %v", err)
		}
		pool.Close()

		sm := &Module{sa: &slurmActivities{pool: pool}, history: historyMod}
		_, err = executeSlurmActivity[recordSeenNodesFromSyncResult](t, sm.recordSeenNodesFromSync, recordSeenNodesFromSyncArgs{Cutoff: time.Now()})

		assertRetryableActivityError(t, err)
	})

	t.Run("history failure returns activity error", func(t *testing.T) {
		ctx := context.Background()
		slurmPool := dbtest.NewMaestroTestDB(t)
		historyPool := dbtest.NewMaestroTestDB(t)
		historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", historyPool, worker.NewMockWorker(), slogt.New(t))
		if err != nil {
			t.Fatalf("history.NewModule returned error: %v", err)
		}

		cutoff := time.Date(2026, 6, 8, 12, 0, 0, 0, time.UTC)
		_, err = slurmPool.Exec(ctx, `
			INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, updated_at, reason_changed_at)
			VALUES ('cluster1', 'new-node', ARRAY['IDLE'], '', false, $1, $1)
		`, cutoff.Add(time.Minute))
		if err != nil {
			t.Fatalf("seed slurm nodes: %v", err)
		}
		historyPool.Close()

		sm := &Module{sa: &slurmActivities{pool: slurmPool}, history: historyMod}
		_, err = executeSlurmActivity[recordSeenNodesFromSyncResult](t, sm.recordSeenNodesFromSync, recordSeenNodesFromSyncArgs{Cutoff: cutoff})

		assertRetryableActivityError(t, err)
	})
}

func TestTriggerOnDrainNodeCallbackPassesLatestNodeAndPoliciesToBreakfixExclude(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScriptWithPolicies("callback"), executor, nil)
	latestNode := *node
	latestNode.ActiveReservations = []string{"target-reservation"}
	seedSlurmCallbackNode(t, &slurmSyncWriter{pool: sa.pool}, t.Context(), &latestNode)

	result, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})
	if err != nil {
		t.Fatalf("triggerOnDrainNodeCallbacks returned error: %v", err)
	}
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusSkipped,
		Reason:       "breakfix_exclude_node_fn returned true",
	})
	if got := len(executor.calls); got != 0 {
		t.Fatalf("workflow starts = %d, want 0", got)
	}
}

func TestTriggerOnDrainNodeCallbackPassesBreakfixPolicies(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScriptWithPolicies("callback"), executor, nil)
	sa.breakfixPolicies = BreakfixPoliciesConfig{
		BreakfixReservation:       "breakfix",
		AllowedIngestReservations: []string{"target-reservation"},
	}

	_, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})
	if err != nil {
		t.Fatalf("triggerOnDrainNodeCallbacks returned error: %v", err)
	}
	if got, want := len(executor.calls), 1; got != want {
		t.Fatalf("workflow starts = %d, want %d", got, want)
	}
	policies, ok := executor.calls[0].Args["breakfix_policies"].(*BreakfixPoliciesConfig)
	if !ok {
		t.Fatalf("breakfix_policies = %T, want *BreakfixPoliciesConfig", executor.calls[0].Args["breakfix_policies"])
	}
	if policies.BreakfixReservation != "breakfix" {
		t.Fatalf("BreakfixReservation = %q, want %q", policies.BreakfixReservation, "breakfix")
	}
	if !reflect.DeepEqual(policies.AllowedIngestReservations, []string{"target-reservation"}) {
		t.Fatalf("AllowedIngestReservations = %v, want [target-reservation]", policies.AllowedIngestReservations)
	}
}

func TestTriggerOnDrainNodeCallbackFallsBackToExcludeNodeFn(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScriptWithExclude("callback"), executor, nil)
	latestNode := *node
	latestNode.ActiveReservations = []string{"target-reservation"}
	seedSlurmCallbackNode(t, &slurmSyncWriter{pool: sa.pool}, t.Context(), &latestNode)

	result, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})
	if err != nil {
		t.Fatalf("triggerOnDrainNodeCallbacks returned error: %v", err)
	}
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusSkipped,
		Reason:       "exclude_node_fn returned true",
	})
	if got := len(executor.calls); got != 0 {
		t.Fatalf("workflow starts = %d, want 0", got)
	}
}

func TestOnDrainNodeRejectsMultipleExcludeFunctions(t *testing.T) {
	script := scriptrt.Script{
		ID:   uuid.New(),
		Name: "callback.star",
		Contents: `
def exclude_node(node):
    return False

def exclude_breakfix_node(node, breakfix_policies):
    return False

def breakfix(node, dry_run=False):
    pass

wf = register_workflow(breakfix)
slurm.on_drain_node(
    "callback",
    wf,
    "0s",
    exclude_node_fn=exclude_node,
    breakfix_exclude_node_fn=exclude_breakfix_node,
)
`,
	}
	slurmModule := &Module{}
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("slurm", scriptrt.ModuleFunc(
			"slurm module",
			func() scriptrt.StarDict {
				return slurmModule.ToStarDict()
			},
			slurmModule.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	_, err := rt.LoadScript(&script)
	if err == nil || !strings.Contains(err.Error(), "exclude_node_fn and breakfix_exclude_node_fn cannot both be provided") {
		t.Fatalf("LoadScript() error = %v, want mutually exclusive exclusion functions error", err)
	}
}

func TestTriggerOnDrainNodeCallbackSkipsWorkflowAlreadyExists(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{defaultErr: fmt.Errorf("start callback: %w", core.ErrWorkflowAlreadyExists)}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScript("callback"), executor, nil)

	result, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})
	if err != nil {
		t.Fatalf("triggerOnDrainNodeCallbacks returned error: %v", err)
	}
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusSkipped,
		Reason:       "workflow already exists",
		WorkflowID:   "on_drain_node_callback.star_callback-test-cluster-test-node",
	})
	if got, want := len(executor.calls), 1; got != want {
		t.Fatalf("workflow starts = %d, want %d", got, want)
	}
}

func TestTriggerOnDrainNodeCallbackReportsStartedWorkflow(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScript("callback"), executor, nil)

	result, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})
	if err != nil {
		t.Fatalf("triggerOnDrainNodeCallbacks returned error: %v", err)
	}
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusStarted,
		Reason:       "workflow started",
		WorkflowID:   "on_drain_node_callback.star_callback-test-cluster-test-node",
		RunID:        "test-run-id",
	})
	if got, want := len(executor.calls), 1; got != want {
		t.Fatalf("workflow starts = %d, want %d", got, want)
	}
	assertCallbackFailConflictPolicy(t, executor.calls[0])
}

func TestTriggerOnDrainNodeCallbackScopesWorkflowIDWithTenantContext(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScript("callback"), executor, nil)
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), "11111111-1111-1111-1111-111111111111")
	ctx = tenantcontext.WithTenantIDInContext(ctx, "pdx-prod")
	seedSlurmCallbackNode(t, &slurmSyncWriter{pool: sa.pool}, ctx, node)

	result, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node}, ctx)
	if err != nil {
		t.Fatalf("triggerOnDrainNodeCallbacks returned error: %v", err)
	}
	wantWorkflowID := "pdx-prod:11111111-1111-1111-1111-111111111111:on_drain_node_callback.star_callback-test-cluster-test-node"
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusStarted,
		Reason:       "workflow started",
		WorkflowID:   wantWorkflowID,
		RunID:        "test-run-id",
	})
	if got, want := executor.calls[0].WorkflowID, "on_drain_node_callback.star_callback-test-cluster-test-node"; got != want {
		t.Fatalf("logical workflow ID = %q, want %q", got, want)
	}
}

func TestTriggerOnReserveNodeCallbackSkipsWorkflowAlreadyExists(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{defaultErr: fmt.Errorf("start callback: %w", core.ErrWorkflowAlreadyExists)}
	sa, node := testSlurmCallbackActivities(t, testReserveCallbackScript(false, "callback"), executor, nil)

	result, err := executeSlurmActivity[triggerOnReserveNodeCallbacksResult](t, sa.triggerOnReserveNodeCallbacks, triggerOnReserveNodeCallbacksArgs{
		NodeReservation: &NodeReservation{Node: node, ReservationName: "target-reservation"},
	})
	if err != nil {
		t.Fatalf("triggerOnReserveNodeCallbacks returned error: %v", err)
	}
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusSkipped,
		Reason:       "workflow already exists",
		WorkflowID:   "on_reserve_node_callback.star_callback-test-cluster-test-node",
	})
	if got, want := len(executor.calls), 1; got != want {
		t.Fatalf("workflow starts = %d, want %d", got, want)
	}
	assertCallbackFailConflictPolicy(t, executor.calls[0])
}

func TestTriggerOnReserveNodeCallbackScopesWorkflowIDWithTenantContext(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, testReserveCallbackScript(false, "callback"), executor, nil)
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), "11111111-1111-1111-1111-111111111111")
	ctx = tenantcontext.WithTenantIDInContext(ctx, "pdx-prod")
	seedSlurmCallbackNode(t, &slurmSyncWriter{pool: sa.pool}, ctx, node)

	result, err := executeSlurmActivity[triggerOnReserveNodeCallbacksResult](t, sa.triggerOnReserveNodeCallbacks, triggerOnReserveNodeCallbacksArgs{
		NodeReservation: &NodeReservation{Node: node, ReservationName: "target-reservation"},
	}, ctx)
	if err != nil {
		t.Fatalf("triggerOnReserveNodeCallbacks returned error: %v", err)
	}
	wantWorkflowID := "pdx-prod:11111111-1111-1111-1111-111111111111:on_reserve_node_callback.star_callback-test-cluster-test-node"
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusStarted,
		Reason:       "workflow started",
		WorkflowID:   wantWorkflowID,
		RunID:        "test-run-id",
	})
	if got, want := executor.calls[0].WorkflowID, "on_reserve_node_callback.star_callback-test-cluster-test-node"; got != want {
		t.Fatalf("logical workflow ID = %q, want %q", got, want)
	}
}

func TestTriggerOnReserveNodeCallbackReportsReservationMismatchSkip(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, testReserveCallbackScript(false, "callback"), executor, nil)

	result, err := executeSlurmActivity[triggerOnReserveNodeCallbacksResult](t, sa.triggerOnReserveNodeCallbacks, triggerOnReserveNodeCallbacksArgs{
		NodeReservation: &NodeReservation{Node: node, ReservationName: "other-reservation"},
	})
	if err != nil {
		t.Fatalf("triggerOnReserveNodeCallbacks returned error: %v", err)
	}
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusSkipped,
		Reason:       "reservation \"other-reservation\" did not match pattern \"target-reservation\"",
	})
	if got := len(executor.calls); got != 0 {
		t.Fatalf("workflow starts = %d, want 0", got)
	}
}

func TestTriggerOnDrainNodeCallbacksRetriesWorkflowStartDeadline(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{defaultErr: fmt.Errorf("start callback: %w", context.DeadlineExceeded)}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScript("callback"), executor, nil)

	_, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})

	assertRetryableActivityError(t, err)
	if got, want := len(executor.calls), 1; got != want {
		t.Fatalf("workflow starts = %d, want %d", got, want)
	}
}

func TestTriggerOnReserveNodeCallbacksRetriesWrappedGRPCWorkflowStartDeadlineBeforeErrorHandler(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{
		defaultErr: fmt.Errorf("failed to execute workflow reserve: %w", status.Error(codes.DeadlineExceeded, "temporal start timed out")),
	}
	handlerCalls := 0
	sa, node := testSlurmCallbackActivities(t, testReserveCallbackScript(true, "callback"), executor, func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
		handlerCalls++
		return nil, nil
	})

	_, err := executeSlurmActivity[triggerOnReserveNodeCallbacksResult](t, sa.triggerOnReserveNodeCallbacks, triggerOnReserveNodeCallbacksArgs{
		NodeReservation: &NodeReservation{Node: node, ReservationName: "target-reservation"},
	})

	assertRetryableActivityError(t, err)
	if handlerCalls != 0 {
		t.Fatalf("error handler calls = %d, want 0", handlerCalls)
	}
}

func TestTriggerOnReserveNodeCallbackKeepsErrorHandlerForUnknownWorkflowStartError(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{defaultErr: errors.New("workflow start failed")}
	handlerCalls := 0
	sa, node := testSlurmCallbackActivities(t, testReserveCallbackScript(true, "callback"), executor, func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
		handlerCalls++
		return nil, nil
	})

	result, err := executeSlurmActivity[triggerOnReserveNodeCallbacksResult](t, sa.triggerOnReserveNodeCallbacks, triggerOnReserveNodeCallbacksArgs{
		NodeReservation: &NodeReservation{Node: node, ReservationName: "target-reservation"},
	})
	if err != nil {
		t.Fatalf("triggerOnReserveNodeCallbacks returned error: %v", err)
	}
	assertSingleCallbackResult(t, result.Results, triggerCallbackResult{
		ScriptName:   "callback.star",
		CallbackName: "callback",
		Status:       triggerCallbackStatusHandled,
		Reason:       "error_handler_fn handled workflow start error: workflow start failed",
		WorkflowID:   "on_reserve_node_callback.star_callback-test-cluster-test-node",
	})
	if handlerCalls != 1 {
		t.Fatalf("error handler calls = %d, want 1", handlerCalls)
	}
}

func TestTriggerOnDrainNodeCallbacksKeepsUnknownWorkflowStartErrorsNonRetryable(t *testing.T) {
	executor := &fakeSlurmCallbackWorkflowExecutor{defaultErr: errors.New("workflow start failed")}
	sa, node := testSlurmCallbackActivities(t, testDrainCallbackScript("callback"), executor, nil)

	_, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})

	assertNonRetryableActivityError(t, err, "FailedToTriggerSomeOnDrainNodeCallbacks")
}

func TestTriggerOnDrainNodeCallbacksKeepsMixedErrorsNonRetryable(t *testing.T) {
	script := testDrainCallbackScript("retry", "permanent")
	retryWorkflowID := fmt.Sprintf("%s_%s_retry-test-cluster-test-node", scriptrt.EntrypointTypeOnDrainNode, script.Name)
	permanentWorkflowID := fmt.Sprintf("%s_%s_permanent-test-cluster-test-node", scriptrt.EntrypointTypeOnDrainNode, script.Name)
	executor := &fakeSlurmCallbackWorkflowExecutor{errsByWorkflowID: map[string]error{
		retryWorkflowID:     context.DeadlineExceeded,
		permanentWorkflowID: errors.New("workflow start failed"),
	}}
	sa, node := testSlurmCallbackActivities(t, script, executor, nil)

	_, err := executeSlurmActivity[triggerOnDrainNodeCallbacksResult](t, sa.triggerOnDrainNodeCallbacks, triggerOnDrainNodeCallbacksArgs{Node: node})

	assertNonRetryableActivityError(t, err, "FailedToTriggerSomeOnDrainNodeCallbacks")
}

func TestTriggerOnReserveNodeCallbacksKeepsMixedErrorsNonRetryable(t *testing.T) {
	script := testReserveCallbackScript(false, "retry", "permanent")
	executor := &fakeSlurmCallbackWorkflowExecutor{}
	sa, node := testSlurmCallbackActivities(t, script, executor, nil)
	retryWorkflowID := fmt.Sprintf("%s_%s_retry-%s-%s", scriptrt.EntrypointTypeOnReserveNode, script.Name, node.ClusterID, node.NodeID)
	permanentWorkflowID := fmt.Sprintf("%s_%s_permanent-%s-%s", scriptrt.EntrypointTypeOnReserveNode, script.Name, node.ClusterID, node.NodeID)
	executor.errsByWorkflowID = map[string]error{
		retryWorkflowID:     context.DeadlineExceeded,
		permanentWorkflowID: errors.New("workflow start failed"),
	}

	_, err := executeSlurmActivity[triggerOnReserveNodeCallbacksResult](t, sa.triggerOnReserveNodeCallbacks, triggerOnReserveNodeCallbacksArgs{
		NodeReservation: &NodeReservation{Node: node, ReservationName: "target-reservation"},
	})

	assertNonRetryableActivityError(t, err, "FailedToTriggerSomeOnReserveNodeCallbacks")
}

func TestTriggerOnDrainNodeCallbackBatchLooksUpCallbacksOnce(t *testing.T) {
	t.Run("rows share the lookup", func(t *testing.T) {
		executor := &fakeSlurmCallbackWorkflowExecutor{}
		sa, node := testSlurmCallbackActivities(t, testDrainCallbackScript("callback"), executor, nil)
		store := &countingEntrypointStore{Store: sa.store}
		sa.store = store

		result, err := executeSlurmActivity[triggerNodeCallbackBatchResult](t, sa.triggerOnDrainNodeCallbackBatch, triggerOnDrainNodeCallbackBatchArgs{
			Nodes: []*Node{node, node},
		})
		if err != nil {
			t.Fatalf("triggerOnDrainNodeCallbackBatch returned error: %v", err)
		}
		if result.FailureCount != 0 || len(result.RetryIndexes) != 0 {
			t.Fatalf("result = %#v, want no failures or retries", result)
		}
		if got, want := store.calls.Load(), int32(1); got != want {
			t.Fatalf("GetLatestEntrypoints calls = %d, want %d", got, want)
		}
		if got, want := len(executor.calls), 2; got != want {
			t.Fatalf("workflow starts = %d, want %d", got, want)
		}
	})

	t.Run("lookup failure fails the batch", func(t *testing.T) {
		executor := &fakeSlurmCallbackWorkflowExecutor{}
		sa, node := testSlurmCallbackActivities(t, testDrainCallbackScript("callback"), executor, nil)
		sa.store = &countingEntrypointStore{Store: sa.store, err: errors.New("lookup failed")}

		_, err := executeSlurmActivity[triggerNodeCallbackBatchResult](t, sa.triggerOnDrainNodeCallbackBatch, triggerOnDrainNodeCallbackBatchArgs{
			Nodes: []*Node{node, node},
		})

		assertRetryableActivityError(t, err)
		if got := len(executor.calls); got != 0 {
			t.Fatalf("workflow starts = %d, want 0", got)
		}
	})
}

func TestTriggerOnReserveNodeCallbackBatchLooksUpCallbacksOnce(t *testing.T) {
	t.Run("rows share the lookup", func(t *testing.T) {
		executor := &fakeSlurmCallbackWorkflowExecutor{}
		sa, node := testSlurmCallbackActivities(t, testReserveCallbackScript(false, "callback"), executor, nil)
		store := &countingEntrypointStore{Store: sa.store}
		sa.store = store
		nodeReservation := &NodeReservation{Node: node, ReservationName: "target-reservation"}

		result, err := executeSlurmActivity[triggerNodeCallbackBatchResult](t, sa.triggerOnReserveNodeCallbackBatch, triggerOnReserveNodeCallbackBatchArgs{
			NodeReservations: []*NodeReservation{nodeReservation, nodeReservation},
		})
		if err != nil {
			t.Fatalf("triggerOnReserveNodeCallbackBatch returned error: %v", err)
		}
		if result.FailureCount != 0 || len(result.RetryIndexes) != 0 {
			t.Fatalf("result = %#v, want no failures or retries", result)
		}
		if got, want := store.calls.Load(), int32(1); got != want {
			t.Fatalf("GetLatestEntrypoints calls = %d, want %d", got, want)
		}
		if got, want := len(executor.calls), 2; got != want {
			t.Fatalf("workflow starts = %d, want %d", got, want)
		}
	})

	t.Run("lookup failure fails the batch", func(t *testing.T) {
		executor := &fakeSlurmCallbackWorkflowExecutor{}
		sa, node := testSlurmCallbackActivities(t, testReserveCallbackScript(false, "callback"), executor, nil)
		sa.store = &countingEntrypointStore{Store: sa.store, err: errors.New("lookup failed")}
		nodeReservation := &NodeReservation{Node: node, ReservationName: "target-reservation"}

		_, err := executeSlurmActivity[triggerNodeCallbackBatchResult](t, sa.triggerOnReserveNodeCallbackBatch, triggerOnReserveNodeCallbackBatchArgs{
			NodeReservations: []*NodeReservation{nodeReservation, nodeReservation},
		})

		assertRetryableActivityError(t, err)
		if got := len(executor.calls); got != 0 {
			t.Fatalf("workflow starts = %d, want 0", got)
		}
	})
}

type countingEntrypointStore struct {
	store.Store
	err   error
	calls atomic.Int32
}

func (s *countingEntrypointStore) GetLatestEntrypoints(ctx context.Context, entrypointType scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	s.calls.Add(1)
	if s.err != nil {
		return nil, s.err
	}
	return s.Store.GetLatestEntrypoints(ctx, entrypointType)
}

type fakeSlurmCallbackWorkflowExecutor struct {
	defaultErr       error
	errsByWorkflowID map[string]error
	mu               sync.Mutex
	calls            []core.WorkflowExecutionRequest
}

func assertCallbackFailConflictPolicy(t *testing.T, req core.WorkflowExecutionRequest) {
	t.Helper()
	var opts core.ExecuteWorkflowOptions
	for _, opt := range req.Options {
		opt(&opts)
	}
	if got := opts.WorkflowIDConflictPolicy; got != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL {
		t.Fatalf("WorkflowIDConflictPolicy = %v, want FAIL", got)
	}
}

func (f *fakeSlurmCallbackWorkflowExecutor) executeWorkflow(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
	f.mu.Lock()
	f.calls = append(f.calls, req)
	f.mu.Unlock()
	if err, ok := f.errsByWorkflowID[req.WorkflowID]; ok {
		return nil, err
	}
	if f.defaultErr != nil {
		return nil, f.defaultErr
	}
	workflowID := tenant.ScopedID(
		tenantcontext.TenantIDFromActivityContext(ctx),
		tenantcontext.FromActivityContext(ctx),
		req.WorkflowID,
	)
	return fakeSlurmWorkflowRun{workflowID: workflowID, runID: "test-run-id"}, nil
}

type fakeSlurmWorkflowRun struct {
	workflowID string
	runID      string
}

func (r fakeSlurmWorkflowRun) GetID() string                  { return r.workflowID }
func (r fakeSlurmWorkflowRun) GetFirstExecutionRunID() string { return r.GetRunID() }

func (r fakeSlurmWorkflowRun) GetRunID() string { return r.runID }
func (r fakeSlurmWorkflowRun) Get(context.Context, interface{}) error {
	return nil
}

func (r fakeSlurmWorkflowRun) GetWithOptions(context.Context, interface{}, client.WorkflowRunGetOptions) error {
	return nil
}

func testSlurmCallbackActivities(
	t *testing.T,
	script scriptrt.Script,
	executor *fakeSlurmCallbackWorkflowExecutor,
	executeFn func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error),
) (*slurmActivities, *Node) {
	t.Helper()

	pool := dbtest.NewMaestroTestDB(t)
	node := &Node{
		ClusterID:       "test-cluster",
		NodeID:          "test-node",
		ScontrolState:   []string{"IDLE"},
		ReasonChangedAt: time.Now().Add(-time.Hour),
	}
	syncWriter := &slurmSyncWriter{pool: pool}
	seedSlurmCallbackNode(t, syncWriter, t.Context(), node)

	store := mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{script}})
	slurmModule := &Module{}
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("slurm", scriptrt.ModuleFunc(
			"slurm module",
			func() scriptrt.StarDict {
				return slurmModule.ToStarDict()
			},
			slurmModule.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&script)
	if err != nil {
		t.Fatalf("load Slurm callback script: %v", err)
	}
	entrypoints, err := session.GetEntrypoints()
	if err != nil {
		t.Fatalf("get Slurm callback entrypoints: %v", err)
	}
	for _, entrypoint := range entrypoints {
		switch entrypoint.Type() {
		case scriptrt.EntrypointTypeOnDrainNode, scriptrt.EntrypointTypeOnReserveNode:
			if err := store.AddOrUpdateEntrypoint(t.Context(), entrypoint); err != nil {
				t.Fatalf("save Slurm callback entrypoint: %v", err)
			}
		}
	}

	if executeFn == nil {
		executeFn = core.NewMinimal(t.Context(), store, rt, worker.NewMockWorker(), nil).ExecuteFn
	}

	return &slurmActivities{
		store:           store,
		pool:            pool,
		executeWorkflow: executor.executeWorkflow,
		executeFn:       executeFn,
	}, node
}

func seedSlurmCallbackNode(t *testing.T, syncWriter *slurmSyncWriter, ctx context.Context, node *Node) {
	t.Helper()
	if err := syncWriter.setSlurmDB(ctx, SlurmDBRowsContent{
		NodeRows: []NodeRowContent{{
			ClusterID:       node.ClusterID,
			NodeID:          node.NodeID,
			ScontrolState:   node.ScontrolState,
			Reservations:    node.ActiveReservations,
			ReasonChangedAt: node.ReasonChangedAt,
		}},
		ReservationRows: []ReservationRowContent{{
			ClusterID: node.ClusterID,
			Name:      "target-reservation",
			StartTime: time.Now().Add(-time.Hour),
			EndTime:   time.Now().Add(time.Hour),
		}},
	}); err != nil {
		t.Fatalf("setSlurmDB failed: %v", err)
	}
}

func testDrainCallbackScript(callbackNames ...string) scriptrt.Script {
	var callbacks strings.Builder
	for _, callbackName := range callbackNames {
		fmt.Fprintf(&callbacks, "slurm.on_drain_node(%q, wf, \"0s\")\n", callbackName)
	}
	return scriptrt.Script{
		ID:   uuid.New(),
		Name: "callback.star",
		Contents: fmt.Sprintf(`
def breakfix(node, dry_run=False):
    pass

wf = register_workflow(breakfix)
%s`, callbacks.String()),
	}
}

func testDrainCallbackScriptWithPolicies(callbackNames ...string) scriptrt.Script {
	var callbacks strings.Builder
	for _, callbackName := range callbackNames {
		fmt.Fprintf(&callbacks, "slurm.on_drain_node(%q, wf, \"0s\", breakfix_exclude_node_fn=exclude_breakfix_node)\n", callbackName)
	}
	return scriptrt.Script{
		ID:   uuid.New(),
		Name: "callback.star",
		Contents: fmt.Sprintf(`
def exclude_breakfix_node(node, breakfix_policies):
    """Exclude reserved nodes when no ingest reservations are allowed.

    Args:
        node: slurm.Node, the latest node state.
        breakfix_policies: slurm.BreakfixPoliciesConfig, the configured policies.
    """
    return len(node.active_reservations) > 0 and len(breakfix_policies.allowed_ingest_reservations) == 0

def breakfix(node, breakfix_policies, dry_run=False):
    pass

wf = register_workflow(breakfix)
%s`, callbacks.String()),
	}
}

func testDrainCallbackScriptWithExclude(callbackNames ...string) scriptrt.Script {
	var callbacks strings.Builder
	for _, callbackName := range callbackNames {
		fmt.Fprintf(&callbacks, "slurm.on_drain_node(%q, wf, \"0s\", exclude_node_fn=exclude_node)\n", callbackName)
	}
	return scriptrt.Script{
		ID:   uuid.New(),
		Name: "callback.star",
		Contents: fmt.Sprintf(`
def exclude_node(node):
    """Exclude nodes with active reservations.

    Args:
        node: slurm.Node, the latest node state.
    """
    return len(node.active_reservations) > 0

def breakfix(node, dry_run=False):
    pass

wf = register_workflow(breakfix)
%s`, callbacks.String()),
	}
}

func testReserveCallbackScript(withErrorHandler bool, callbackNames ...string) scriptrt.Script {
	var callbacks strings.Builder
	for _, callbackName := range callbackNames {
		if withErrorHandler {
			fmt.Fprintf(&callbacks, "slurm.on_reserve_node(%q, wf, \"target-reservation\", error_handler_fn=handle_error)\n", callbackName)
			continue
		}
		fmt.Fprintf(&callbacks, "slurm.on_reserve_node(%q, wf, \"target-reservation\")\n", callbackName)
	}
	return scriptrt.Script{
		ID:   uuid.New(),
		Name: "callback.star",
		Contents: fmt.Sprintf(`
def reserve(node, reservation_name):
    pass

def handle_error(error):
    pass

wf = register_workflow(reserve)
%s`, callbacks.String()),
	}
}

func executeSlurmActivity[T any](t *testing.T, fn any, args any, backgroundContexts ...context.Context) (*T, error) {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	if len(backgroundContexts) > 0 {
		env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: backgroundContexts[0]})
	}
	env.RegisterActivity(fn)
	val, err := env.ExecuteActivity(fn, args)
	if err != nil {
		return nil, err
	}
	var result T
	if err := val.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	return &result, nil
}

func assertSingleCallbackResult(t *testing.T, results []triggerCallbackResult, want triggerCallbackResult) {
	t.Helper()

	if got, wantLen := len(results), 1; got != wantLen {
		t.Fatalf("callback results = %d, want %d", got, wantLen)
	}
	if results[0] != want {
		t.Fatalf("callback result = %+v, want %+v", results[0], want)
	}
}

func assertRetryableActivityError(t *testing.T, err error) {
	t.Helper()

	if err == nil {
		t.Fatal("expected retryable activity error")
	}
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.NonRetryable() {
		t.Fatalf("expected retryable error, got non-retryable application error %q: %v", appErr.Type(), err)
	}
}

func assertNonRetryableActivityError(t *testing.T, err error, expectedType string) {
	t.Helper()

	if err == nil {
		t.Fatal("expected non-retryable activity error")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("expected application error, got %T: %v", err, err)
	}
	if !appErr.NonRetryable() {
		t.Fatalf("expected non-retryable application error, got retryable error: %v", err)
	}
	if appErr.Type() != expectedType {
		t.Fatalf("application error type = %q, want %q", appErr.Type(), expectedType)
	}
}

func mustNewNodeListFilter(t *testing.T, filter string) *slurmutil.NodeListFilter {
	t.Helper()
	nf, err := slurmutil.NewNodeListFilter(filter)
	if err != nil {
		t.Fatalf("NewNodeListFilter(%q): %v", filter, err)
	}
	return nf
}
