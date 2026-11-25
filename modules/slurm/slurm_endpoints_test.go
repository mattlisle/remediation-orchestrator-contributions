// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmseed"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func newSlurmEndpointsHTTPTestServer(se *slurmEndpoints, authorizer authz.Authorizer) *httptest.Server {
	return newSlurmResolveNodeWorkflowsTestServer(se.resolveNodeWorkflowsEndpoint, authorizer)
}

func newSlurmResolveNodeWorkflowsTestServer(
	handler http.HandlerFunc,
	authorizer authz.Authorizer,
) *httptest.Server {
	return httptest.NewServer(newSlurmResolveNodeWorkflowsTestHandler(handler, authorizer))
}

func newSlurmResolveNodeWorkflowsTestHandler(
	handler http.HandlerFunc,
	authorizer authz.Authorizer,
) http.Handler {
	mux := http.NewServeMux()
	authMux := authz.NewAuthorizedMux(mux, authorizer)
	authMux.HandleFunc("POST /api/v1/slurm/resolve_node_workflows", rbac.ScopeWorkflowOperate, handler)
	return authz.WithAuthorizer(authorizer, mux)
}

type testCase struct {
	name           string
	insertData     func(pool *pgxpool.Pool, ctx context.Context) error
	input          SlurmDBRowsContent
	validate       func(pool *pgxpool.Pool, ctx context.Context, t *testing.T)
	loadTestCounts struct {
		numNodes             int
		numReservations      int
		numPartitions        int
		relationshipsPerNode int
	}
}

var tests = []testCase{
	{
		name: "Test initial insert",
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			NodeRows: []NodeRowContent{
				{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"IDLE"},
					Partitions:    []string{"part1"},
					Reservations:  []string{"resv1"},
					Reason:        "Initial state",
				},
			},
			ReservationRows: []ReservationRowContent{
				{
					ClusterID: "cluster1",
					Name:      "resv1",
					StartTime: time.Unix(0, 0),
					EndTime:   time.Unix(0, 0).Add(time.Hour),
					Flags:     []string{"flag1"},
				},
			},
			PartitionRows: []PartitionRowContent{
				{
					ClusterID: "cluster1",
					Name:      "part1",
				},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			// Check node contents
			var nodeState []string
			var reason string
			var nodeUpdatedAt time.Time
			err := pool.QueryRow(ctx, "SELECT scontrol_state, reason, updated_at FROM slurm_nodes WHERE node_id = 'node1' AND cluster_id = 'cluster1'").Scan(&nodeState, &reason, &nodeUpdatedAt)
			if err != nil {
				t.Errorf("failed to query node: %v", err)
			}
			if nodeState[0] != "IDLE" || reason != "Initial state" {
				t.Errorf("unexpected node state or reason: got state=%v reason=%s", nodeState, reason)
			}
			if time.Since(nodeUpdatedAt) > time.Hour*24*7 {
				t.Error("node updated_at timestamp not recent (or test has been stuck running for a week)")
			}

			// Check partition contents
			var partitionName string
			var partitionUpdatedAt time.Time
			err = pool.QueryRow(ctx, `
				SELECT name, updated_at 
				FROM slurm_partitions 
				WHERE name = 'part1' AND cluster_id = 'cluster1'
			`).Scan(&partitionName, &partitionUpdatedAt)
			if err != nil {
				t.Errorf("failed to query partition: %v", err)
			}
			if partitionName != "part1" {
				t.Errorf("unexpected partition name: got %s, want part1", partitionName)
			}
			if time.Since(partitionUpdatedAt) > time.Hour*24*7 {
				t.Error("partition updated_at timestamp not recent (or test has been stuck running for a week)")
			}

			// Check node-partition relationship
			var partCount int
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes_partitions WHERE cluster_id = 'cluster1' AND node_id = 'node1' AND partition_name = 'part1'").Scan(&partCount)
			if err != nil {
				t.Errorf("failed to query partition mapping: %v", err)
			}
			if partCount != 1 {
				t.Error("partition mapping not found")
			}

			// Check reservation contents
			var startTime, endTime time.Time
			var flags []string
			var reservationUpdatedAt time.Time
			err = pool.QueryRow(ctx, `
                SELECT start_time, end_time, flags, updated_at 
                FROM slurm_reservations 
                WHERE name = 'resv1' AND cluster_id = 'cluster1'
            `).Scan(&startTime, &endTime, &flags, &reservationUpdatedAt)
			if err != nil {
				t.Errorf("failed to query reservation: %v", err)
			}
			if len(flags) != 1 || flags[0] != "flag1" {
				t.Errorf("unexpected reservation flags: got %v, want [flag1]", flags)
			}
			if startTime != time.Unix(0, 0) {
				t.Errorf("unexpected start time: got %v, wanted %v", startTime, time.Unix(0, 0))
			}
			if endTime != time.Unix(0, 0).Add(time.Hour) {
				t.Errorf("unexpected end time: got %v, wanted %v", endTime, time.Unix(0, 0).Add(time.Hour))
			}
			if time.Since(reservationUpdatedAt) > time.Hour*24*7 {
				t.Error("reservation updated_at timestamp not recent (or test has been stuck running for a week)")
			}

			// Check node-reservation relationship
			var resvCount int
			err = pool.QueryRow(ctx, `
                SELECT COUNT(*) 
                FROM slurm_nodes_reservations 
                WHERE node_id = 'node1' AND reservation_name = 'resv1' AND cluster_id = 'cluster1'
            `).Scan(&resvCount)
			if err != nil {
				t.Errorf("failed to query reservation mapping: %v", err)
			}
			if resvCount != 1 {
				t.Error("reservation mapping not found")
			}
		},
	},
	{
		name: "Test insert with existing data",
		insertData: func(pool *pgxpool.Pool, ctx context.Context) error {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			// Insert nodes
			_, err = tx.Exec(ctx, `
				INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state)
				VALUES ('cluster1', 'node0', array['IDLE'])`)
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
				INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state)
				VALUES ('cluster1', 'node1', array['IDLE'])`)
			if err != nil {
				return err
			}

			// Insert partitions
			_, err = tx.Exec(ctx, `
				INSERT INTO slurm_partitions (cluster_id, name)
				VALUES ('cluster1', 'partitionA'), ('cluster1', 'partitionB')`)
			if err != nil {
				return err
			}

			// Insert reservations
			_, err = tx.Exec(ctx, `
				INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time)
				VALUES ('cluster1', 'reservationA', $1, $2), ('cluster1', 'reservationB', $1, $2)`,
				time.Unix(0, 0), time.Unix(0, 0).Add(time.Hour))
			if err != nil {
				return err
			}

			// Set initial relationships
			_, err = tx.Exec(ctx, `
				INSERT INTO slurm_nodes_partitions (cluster_id, node_id, partition_name)
				VALUES ('cluster1', 'node1', 'partitionA')`)
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
				INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name)
				VALUES ('cluster1', 'node1', 'reservationA')`)
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			NodeRows: []NodeRowContent{
				{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"ACTIVE"},
					Partitions:    []string{"partitionB", "partitionC"},
					Reservations:  []string{"reservationB", "reservationC"},
				},
				{
					ClusterID:     "cluster1",
					NodeID:        "node2",
					ScontrolState: []string{"IDLE"},
					Partitions:    []string{"partitionC"},
					Reservations:  []string{"reservationC"},
				},
			},
			PartitionRows: []PartitionRowContent{
				{
					ClusterID: "cluster1",
					Name:      "partitionB",
				},
				{
					ClusterID: "cluster1",
					Name:      "partitionC",
				},
			},
			ReservationRows: []ReservationRowContent{
				{
					ClusterID: "cluster1",
					Name:      "reservationB",
					StartTime: time.Unix(0, 0),
					EndTime:   time.Unix(0, 0).Add(time.Hour),
					Flags:     []string{"flag1"},
				},
				{
					ClusterID: "cluster1",
					Name:      "reservationC",
					StartTime: time.Unix(0, 0),
					EndTime:   time.Unix(0, 0).Add(time.Hour),
					Flags:     []string{"flag1"},
				},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			// Check node counts
			var count int
			err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes WHERE node_id = 'node0' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query node0 count: %v", err)
				return
			}
			if count != 0 {
				t.Errorf("node0 still in table, but shouldnt be")
			}

			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes WHERE node_id = 'node1' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query node1 count: %v", err)
				return
			}
			if count != 1 {
				t.Errorf("node1 not in table, but should be")
			}

			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes WHERE node_id = 'node2' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query node2 count: %v", err)
				return
			}
			if count != 1 {
				t.Errorf("node2 not in table, but should be")
			}

			// Check partition counts
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_partitions WHERE name = 'partitionA' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query partitionA count: %v", err)
				return
			}
			if count != 0 {
				t.Errorf("partitionA still in table, but shouldnt be")
			}

			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_partitions WHERE name = 'partitionB' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query partitionB count: %v", err)
				return
			}
			if count != 1 {
				t.Errorf("partitionB not in table, but should be")
			}

			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_partitions WHERE name = 'partitionC' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query partitionC count: %v", err)
				return
			}
			if count != 1 {
				t.Errorf("partitionC not in table, but should be")
			}

			// Check reservation counts
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_reservations WHERE name = 'reservationA' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query reservationA count: %v", err)
				return
			}
			if count != 0 {
				t.Errorf("reservationA still in table, but shouldnt be")
			}

			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_reservations WHERE name = 'reservationB' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query reservationB count: %v", err)
				return
			}
			if count != 1 {
				t.Errorf("reservationB not in table, but should be")
			}

			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_reservations WHERE name = 'reservationC' AND cluster_id = 'cluster1'").Scan(&count)
			if err != nil {
				t.Errorf("failed to query reservationC count: %v", err)
				return
			}
			if count != 1 {
				t.Errorf("reservationC not in table, but should be")
			}

			// Check partition relationships for node1
			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_partitions 
				WHERE node_id = 'node1' AND partition_name = 'partitionA' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query old partition relationship: %v", err)
			}
			if count != 0 {
				t.Error("old partition relationship still exists")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_partitions 
				WHERE node_id = 'node1' AND partition_name = 'partitionB' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new partition relationship: %v", err)
			}
			if count != 1 {
				t.Error("new partition relationship not created")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_partitions 
				WHERE node_id = 'node1' AND partition_name = 'partitionC' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new partition relationship: %v", err)
			}
			if count != 1 {
				t.Error("new partition relationship not created")
			}

			// Check partition relationships for node2
			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_partitions 
				WHERE node_id = 'node2' AND partition_name = 'partitionA' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query old partition relationship: %v", err)
			}
			if count != 0 {
				t.Error("old partition relationship still exists")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_partitions 
				WHERE node_id = 'node2' AND partition_name = 'partitionB' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new partition relationship: %v", err)
			}
			if count != 0 {
				t.Error("new partition relationship not created")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_partitions 
				WHERE node_id = 'node2' AND partition_name = 'partitionC' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new partition relationship: %v", err)
			}
			if count != 1 {
				t.Error("new partition relationship not created")
			}

			// Check reservation relationships for node1
			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_reservations 
				WHERE node_id = 'node1' AND reservation_name = 'reservationA' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query old reservation relationship: %v", err)
			}
			if count != 0 {
				t.Error("old reservation relationship still exists")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_reservations 
				WHERE node_id = 'node1' AND reservation_name = 'reservationB' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new reservation relationship: %v", err)
			}
			if count != 1 {
				t.Error("new reservation relationship not created")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_reservations 
				WHERE node_id = 'node1' AND reservation_name = 'reservationC' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new reservation relationship: %v", err)
			}
			if count != 1 {
				t.Error("new reservation relationship not created")
			}

			// Check reservation relationships for node2
			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_reservations 
				WHERE node_id = 'node2' AND reservation_name = 'reservationA' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query old reservation relationship: %v", err)
			}
			if count != 0 {
				t.Error("old reservation relationship still exists")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_reservations 
				WHERE node_id = 'node2' AND reservation_name = 'reservationB' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new reservation relationship: %v", err)
			}
			if count != 0 {
				t.Error("new reservation relationship not created")
			}

			err = pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM slurm_nodes_reservations 
				WHERE node_id = 'node2' AND reservation_name = 'reservationC' AND cluster_id = 'cluster1'`).Scan(&count)
			if err != nil {
				t.Errorf("failed to query new reservation relationship: %v", err)
			}
			if count != 1 {
				t.Error("new reservation relationship not created")
			}
		},
	},
	{
		name: "Test update existing node",
		insertData: func(pool *pgxpool.Pool, ctx context.Context) error {
			_, err := pool.Exec(ctx, `
                INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason)
                VALUES ($1, $2, $3, $4)`,
				"cluster1", "node1", []string{"IDLE"}, "Old reason")
			return err
		},
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			NodeRows: []NodeRowContent{
				{
					ClusterID:       "cluster1",
					NodeID:          "node1",
					ScontrolState:   []string{"DOWN"},
					Partitions:      []string{"part1"},
					Reason:          "New reason",
					ReasonChangedAt: time.Unix(100, 0),
					LastBusyAt:      time.Unix(200, 0),
				},
			},
			PartitionRows: []PartitionRowContent{
				{ClusterID: "cluster1", Name: "part1"},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			var state []string
			var reason string
			var reasonChangedAt time.Time
			var updatedAt time.Time
			var lastBusyAt time.Time
			err := pool.QueryRow(ctx, "SELECT scontrol_state, reason, reason_changed_at, updated_at, last_busy_at FROM slurm_nodes WHERE node_id = 'node1' AND cluster_id = 'cluster1'").Scan(&state, &reason, &reasonChangedAt, &updatedAt, &lastBusyAt)
			if err != nil {
				t.Errorf("failed to query node: %v", err)
			}
			if state[0] != "DOWN" || reason != "New reason" {
				t.Errorf("node not updated correctly: got state=%v reason=%s", state, reason)
			}
			if reasonChangedAt != time.Unix(100, 0) {
				t.Errorf("node not updated correctly: got reasonChangedAt=%v ", reasonChangedAt)
			}
			if lastBusyAt != time.Unix(200, 0) {
				t.Errorf("node not updated correctly: got lastBusyAt=%v ", lastBusyAt)
			}
			if time.Since(updatedAt) > time.Minute {
				t.Error("updated_at timestamp not refreshed")
			}
		},
	},
	{
		name: "Test update existing reservation",
		insertData: func(pool *pgxpool.Pool, ctx context.Context) error {
			_, err := pool.Exec(ctx, `
				INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, flags)
				VALUES ($1, $2, $3, $4, $5)`,
				"cluster1",
				"resv1",
				time.Unix(0, 0),
				time.Unix(0, 0).Add(time.Hour),
				[]string{"old_flag"})
			return err
		},
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			ReservationRows: []ReservationRowContent{
				{
					ClusterID: "cluster1",
					Name:      "resv1",
					StartTime: time.Unix(0, 0).Add(time.Hour),
					EndTime:   time.Unix(0, 0).Add(2 * time.Hour),
					Flags:     []string{"new_flag"},
				},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			var startTime, endTime, updatedAt time.Time
			var flags []string
			err := pool.QueryRow(ctx, `
				SELECT start_time, end_time, flags, updated_at
				FROM slurm_reservations 
				WHERE name = 'resv1' AND cluster_id = 'cluster1'
			`).Scan(&startTime, &endTime, &flags, &updatedAt)
			if err != nil {
				t.Errorf("failed to query reservation: %v", err)
			}

			if !startTime.Equal(time.Unix(0, 0).Add(time.Hour)) {
				t.Errorf("start time not updated: got %v, want %v", startTime, time.Unix(0, 0).Add(time.Hour))
			}
			if !endTime.Equal(time.Unix(0, 0).Add(2 * time.Hour)) {
				t.Errorf("end time not updated: got %v, want %v", endTime, time.Unix(0, 0).Add(2*time.Hour))
			}
			if len(flags) != 1 || flags[0] != "new_flag" {
				t.Errorf("flags not updated: got %v, want [new_flag]", flags)
			}
		},
	},
	{
		name: "Test update existing partition",
		insertData: func(pool *pgxpool.Pool, ctx context.Context) error {
			_, err := pool.Exec(ctx, `
				INSERT INTO slurm_partitions (cluster_id, name)
				VALUES ('cluster1', 'part1')`)
			return err
		},
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			PartitionRows: []PartitionRowContent{
				{ClusterID: "cluster1", Name: "part1"},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			var partitionName string
			var updatedAt time.Time
			err := pool.QueryRow(ctx, `
				SELECT name, updated_at
				FROM slurm_partitions 
				WHERE name = 'part1' AND cluster_id = 'cluster1'
			`).Scan(&partitionName, &updatedAt)
			if err != nil {
				t.Errorf("failed to query partition: %v", err)
			}

			if partitionName != "part1" {
				t.Errorf("partition name changed: got %v, want part1", partitionName)
			}
			if time.Since(updatedAt) > time.Minute {
				t.Error("updated_at timestamp not refreshed")
			}
		},
	},
	{
		name: "Test partition relationships",
		insertData: func(pool *pgxpool.Pool, ctx context.Context) error {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state)
                VALUES ($1, $2, $3)`, "cluster1", "node1", []string{"IDLE"})
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_partitions (cluster_id, name)
                VALUES ($1, $2)`, "cluster1", "old_part")
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes_partitions (cluster_id, node_id, partition_name)
                VALUES ($1, $2, $3)`, "cluster1", "node1", "old_part")
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			NodeRows: []NodeRowContent{
				{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"IDLE"},
					Partitions:    []string{"new_part"},
				},
			},
			PartitionRows: []PartitionRowContent{
				{ClusterID: "cluster1", Name: "new_part"},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			var oldPartCount, newPartCount int
			err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes_partitions WHERE node_id = 'node1' AND partition_name = 'old_part' AND cluster_id = 'cluster1'").Scan(&oldPartCount)
			if err != nil {
				t.Errorf("failed to query old partition: %v", err)
			}
			if oldPartCount != 0 {
				t.Error("old partition relationship not removed")
			}

			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes_partitions WHERE node_id = 'node1' AND partition_name = 'new_part' AND cluster_id = 'cluster1'").Scan(&newPartCount)
			if err != nil {
				t.Errorf("failed to query new partition: %v", err)
			}
			if newPartCount != 1 {
				t.Error("new partition relationship not created")
			}
		},
	},
	{
		name: "Test updating stale node makes it not stale",
		insertData: func(pool *pgxpool.Pool, ctx context.Context) error {
			_, err := pool.Exec(ctx, `
				INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, stale)
				VALUES ($1, $2, $3, true)`,
				"cluster1", "node1", []string{"IDLE"})
			return err
		},
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			NodeRows: []NodeRowContent{
				{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"DOWN"},
					Partitions:    []string{"part1"},
				},
			},
			PartitionRows: []PartitionRowContent{
				{ClusterID: "cluster1", Name: "part1"},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			var state []string
			var stale bool
			var updatedAt time.Time
			err := pool.QueryRow(ctx, "SELECT scontrol_state, stale, updated_at FROM slurm_nodes WHERE node_id = 'node1' AND cluster_id = 'cluster1'").Scan(&state, &stale, &updatedAt)
			if err != nil {
				t.Errorf("failed to query node: %v", err)
			}
			if state[0] != "DOWN" {
				t.Errorf("node state not updated correctly: got state=%v", state)
			}
			if stale {
				t.Error("node still marked as stale after update")
			}
			if time.Since(updatedAt) > time.Minute {
				t.Error("updated_at timestamp not refreshed")
			}
		},
	},
	{
		name: "Test deleting rows from stale clusters",
		insertData: func(pool *pgxpool.Pool, ctx context.Context) error {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state)
                VALUES ($1, $2, $3)`, "cluster1", "node1", []string{"IDLE"})
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_partitions (cluster_id, name)
                VALUES ($1, $2)`, "cluster1", "interactive")
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes_partitions (cluster_id, node_id, partition_name)
                VALUES ($1, $2, $3)`, "cluster1", "node1", "interactive")
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, flags)
                VALUES ($1, $2, $3, $4, $5)`, "cluster1", "test_reservation", time.Now(), time.Now().Add(time.Hour), []string{})
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name)
                VALUES ($1, $2, $3)`, "cluster1", "node1", "test_reservation")
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state)
                VALUES ($1, $2, $3)`, "stale_cluster", "stale_node", []string{"IDLE"})
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_partitions (cluster_id, name)
                VALUES ($1, $2)`, "stale_cluster", "stale_partition")
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes_partitions (cluster_id, node_id, partition_name)
                VALUES ($1, $2, $3)`, "stale_cluster", "stale_node", "stale_partition")
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_reservations (cluster_id, name, start_time, end_time, flags)
                VALUES ($1, $2, $3, $4, $5)`, "stale_cluster", "stale_reservation", time.Now(), time.Now().Add(time.Hour), []string{})
			if err != nil {
				return err
			}

			_, err = tx.Exec(ctx, `
                INSERT INTO slurm_nodes_reservations (cluster_id, node_id, reservation_name)
                VALUES ($1, $2, $3)`, "stale_cluster", "stale_node", "stale_reservation")
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
		// Production-shaped payload: a full sync for cluster1 re-reports its rows
		// and must prune the pre-seeded stale_cluster rows while keeping cluster1's.
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			NodeRows: []NodeRowContent{
				{
					ClusterID:     "cluster1",
					NodeID:        "node1",
					ScontrolState: []string{"IDLE"},
					Partitions:    []string{"interactive"},
					Reservations:  []string{"test_reservation"},
				},
			},
			PartitionRows: []PartitionRowContent{
				{ClusterID: "cluster1", Name: "interactive"},
			},
			ReservationRows: []ReservationRowContent{
				{ClusterID: "cluster1", Name: "test_reservation"},
			},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			var stalePartitionCount, staleReservationCount, nodeCount, partitionCount, reservationCount int
			err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_partitions WHERE cluster_id = 'stale_cluster'").Scan(&stalePartitionCount)
			if err != nil {
				t.Errorf("failed to query stale partition: %v", err)
			}
			if stalePartitionCount != 0 {
				t.Errorf("stale partition still exists: got count=%d", stalePartitionCount)
			}
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_reservations WHERE cluster_id = 'stale_cluster'").Scan(&staleReservationCount)
			if err != nil {
				t.Errorf("failed to query stale reservation: %v", err)
			}
			if staleReservationCount != 0 {
				t.Errorf("stale reservation still exists: got count=%d", staleReservationCount)
			}
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes WHERE cluster_id = 'stale_cluster'").Scan(&nodeCount)
			if err != nil {
				t.Errorf("failed to query node: %v", err)
			}
			if nodeCount != 0 {
				t.Errorf("node still exists: got count=%d", nodeCount)
			}
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes_partitions WHERE cluster_id = 'stale_cluster'").Scan(&partitionCount)
			if err != nil {
				t.Errorf("failed to query partition: %v", err)
			}
			if partitionCount != 0 {
				t.Errorf("partition still exists: got count=%d", partitionCount)
			}
			err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM slurm_nodes_reservations WHERE cluster_id = 'stale_cluster'").Scan(&reservationCount)
			if err != nil {
				t.Errorf("failed to query reservation: %v", err)
			}
			if reservationCount != 0 {
				t.Errorf("reservation still exists: got count=%d", reservationCount)
			}
			// The synced cluster's rows must survive the stale-cluster prune.
			for _, table := range []string{"slurm_nodes", "slurm_partitions", "slurm_reservations", "slurm_nodes_partitions", "slurm_nodes_reservations"} {
				var count int
				if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM "+table+" WHERE cluster_id = 'cluster1'").Scan(&count); err != nil {
					t.Errorf("failed to query %s: %v", table, err)
				} else if count != 1 {
					t.Errorf("%s: cluster1 rows = %d, want 1", table, count)
				}
			}
		},
	},
	func() testCase {
		const (
			numNodes             = 10000
			numReservations      = 20
			numPartitions        = 20
			relationshipsPerNode = 4 // Each node connects to this many partitions and reservations
		)

		return testCase{
			name: "Test large scale insertion (10k nodes, 20 reservations, 20 partitions, 4 relationships per node)",
			input: SlurmDBRowsContent{
				ClusterID: "cluster1",
				NodeRows: func() []NodeRowContent {
					rows := make([]NodeRowContent, numNodes)
					for i := 0; i < numNodes; i++ {
						// Create pools of available indices
						partIndices := make([]int, numPartitions)
						resvIndices := make([]int, numReservations)
						for j := 0; j < numPartitions; j++ {
							partIndices[j] = j
						}
						for j := 0; j < numReservations; j++ {
							resvIndices[j] = j
						}

						// Shuffle the indices
						rand.Shuffle(len(partIndices), func(i, j int) {
							partIndices[i], partIndices[j] = partIndices[j], partIndices[i]
						})
						rand.Shuffle(len(resvIndices), func(i, j int) {
							resvIndices[i], resvIndices[j] = resvIndices[j], resvIndices[i]
						})

						// Take the first relationshipsPerNode indices for assignments
						partitions := make([]string, relationshipsPerNode)
						reservations := make([]string, relationshipsPerNode)
						for j := 0; j < relationshipsPerNode; j++ {
							partitions[j] = fmt.Sprintf("partition%d", partIndices[j])
							reservations[j] = fmt.Sprintf("reservation%d", resvIndices[j])
						}

						rows[i] = NodeRowContent{
							ClusterID:     "cluster1",
							NodeID:        fmt.Sprintf("node%d", i),
							ScontrolState: []string{"IDLE"},
							Partitions:    partitions,
							Reservations:  reservations,
						}
					}
					return rows
				}(),
				PartitionRows: func() []PartitionRowContent {
					rows := make([]PartitionRowContent, numPartitions)
					for i := 0; i < numPartitions; i++ {
						rows[i] = PartitionRowContent{
							ClusterID: "cluster1",
							Name:      fmt.Sprintf("partition%d", i),
						}
					}
					return rows
				}(),
				ReservationRows: func() []ReservationRowContent {
					rows := make([]ReservationRowContent, numReservations)
					baseTime := time.Now()
					for i := 0; i < numReservations; i++ {
						rows[i] = ReservationRowContent{
							ClusterID: "cluster1",
							Name:      fmt.Sprintf("reservation%d", i),
							StartTime: baseTime,
							EndTime:   baseTime.Add(time.Hour),
						}
					}
					return rows
				}(),
			},
			validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
				validateCount := func(table string, expectedCount int) {
					var count int
					err := pool.QueryRow(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s", table)).Scan(&count)
					if err != nil {
						t.Errorf("failed to count %s: %v", table, err)
					}
					if count != expectedCount {
						t.Errorf("unexpected count in %s: got %d, want %d", table, count, expectedCount)
					}
				}

				validateCount("slurm_nodes", numNodes)
				validateCount("slurm_partitions", numPartitions)
				validateCount("slurm_reservations", numReservations)
				validateCount("slurm_nodes_partitions", numNodes*relationshipsPerNode)
				validateCount("slurm_nodes_reservations", numNodes*relationshipsPerNode)
			},
		}
	}(),
	{
		name: "Test node with reason_set_by_user field",
		input: SlurmDBRowsContent{
			ClusterID: "cluster1",
			NodeRows: []NodeRowContent{
				{
					ClusterID:       "cluster1",
					NodeID:          "test-node",
					ScontrolState:   []string{"DRAIN"},
					Partitions:      []string{"main"},
					Reservations:    []string{},
					Reason:          "Hardware issue",
					ReasonSetByUser: "admin",
					ReasonChangedAt: time.Unix(1700000000, 0),
				},
			},
			PartitionRows: []PartitionRowContent{
				{
					ClusterID: "cluster1",
					Name:      "main",
				},
			},
			ReservationRows: []ReservationRowContent{},
		},
		validate: func(pool *pgxpool.Pool, ctx context.Context, t *testing.T) {
			var reason string
			var reasonSetByUser string
			var reasonChangedAt time.Time
			err := pool.QueryRow(ctx, `
				SELECT reason, reason_set_by_user, reason_changed_at
				FROM slurm_nodes
				WHERE node_id = 'test-node' AND cluster_id = 'cluster1'
			`).Scan(&reason, &reasonSetByUser, &reasonChangedAt)
			if err != nil {
				t.Errorf("failed to query node: %v", err)
			}
			if reason != "Hardware issue" {
				t.Errorf("unexpected reason: got %s, want 'Hardware issue'", reason)
			}
			if reasonSetByUser != "admin" {
				t.Errorf("unexpected reason_set_by_user: got %s, want 'admin'", reasonSetByUser)
			}
			expectedTime := time.Unix(1700000000, 0)
			if !reasonChangedAt.Equal(expectedTime) {
				t.Errorf("unexpected reason_changed_at: got %v, want %v", reasonChangedAt, expectedTime)
			}
		},
	},
}

func TestSetSlurmDB(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	for _, tt := range tests {
		syncWriter := &slurmSyncWriter{pool: pool}
		t.Run(tt.name, func(t *testing.T) {
			// Truncate tables before each test
			if err := truncateTables(pool, ctx); err != nil {
				t.Fatalf("failed to truncate tables: %v", err)
			}

			if tt.insertData != nil {
				if err := tt.insertData(pool, ctx); err != nil {
					t.Fatalf("failed to insert test data: %v", err)
				}
			}

			if err := syncWriter.setSlurmDB(ctx, tt.input); err != nil {
				t.Fatalf("failed to set slurm db: %v", err)
			}

			tt.validate(pool, ctx, t)
		})
	}

	if err := truncateTables(pool, ctx); err != nil {
		t.Fatalf("failed to truncate tables: %v", err)
	}
}

func truncateTables(pool *pgxpool.Pool, ctx context.Context) error {
	_, err := pool.Exec(ctx, `
		TRUNCATE TABLE slurm_nodes_reservations, slurm_nodes_partitions;
		TRUNCATE TABLE slurm_nodes, slurm_reservations, slurm_partitions CASCADE;
	`)
	return err
}

func TestGetNodeStateEndpoint(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)

	se := &slurmEndpoints{activities: &slurmActivities{pool: pool}}

	mux := http.NewServeMux()
	endpointPath := "/api/v1/slurm/node_state"
	mux.HandleFunc(endpointPath, se.getNodeStateEndpoint)

	server := httptest.NewServer(mux)
	defer server.Close()
	client := server.Client()

	clusters := []string{"cluster1", "cluster2"}
	nodesPerCluster := 100

	// Seed directly: a production sync writes one cluster and prunes the rest,
	// so it cannot produce the multi-cluster state this endpoint fixture needs.
	for _, cluster := range clusters {
		for i := 0; i < nodesPerCluster; i++ {
			if _, err := pool.Exec(t.Context(), `
                INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason)
                VALUES ($1, $2, $3, '')`, cluster, fmt.Sprintf("node-%s-%d", cluster, i), []string{"IDLE"}); err != nil {
				t.Fatalf("failed to seed slurm rows: %v", err)
			}
		}
	}

	type testCase struct {
		name                   string
		queryParams            url.Values
		expectedStatus         int
		expectedErrorMessage   string
		expectedPageDescriptor PageDescriptor
		expectedNodeCount      int
	}

	cases := []testCase{
		{
			name: "all clusters",
			queryParams: url.Values{
				"page":     []string{"1"},
				"pageSize": []string{"10"},
			},
			expectedStatus: http.StatusOK,
			expectedPageDescriptor: PageDescriptor{
				Index:        1,
				Size:         10,
				TotalRecords: 200,
				TotalPages:   20,
			},
			expectedNodeCount: 10,
		},
		{
			name: "specific cluster",
			queryParams: url.Values{
				"clusterID": []string{"cluster1"},
				"page":      []string{"1"},
				"pageSize":  []string{"10"},
			},
			expectedStatus: http.StatusOK,
			expectedPageDescriptor: PageDescriptor{
				Index:        1,
				Size:         10,
				TotalRecords: 100,
				TotalPages:   10,
			},
			expectedNodeCount: 10,
		},
		{
			name: "non-existent cluster",
			queryParams: url.Values{
				"clusterID": []string{"no-existo"},
				"page":      []string{"1"},
				"pageSize":  []string{"10"},
			},
			expectedStatus: http.StatusOK,
			expectedPageDescriptor: PageDescriptor{
				Index:        1,
				Size:         10,
				TotalRecords: 0,
				TotalPages:   0,
			},
			expectedNodeCount: 0,
		},
		{
			name: "second page",
			queryParams: url.Values{
				"page":     []string{"2"},
				"pageSize": []string{"10"},
			},
			expectedStatus: http.StatusOK,
			expectedPageDescriptor: PageDescriptor{
				Index:        2,
				Size:         10,
				TotalRecords: 200,
				TotalPages:   20,
			},
			expectedNodeCount: 10,
		},
		{
			name: "page out of bounds",
			queryParams: url.Values{
				"page":     []string{"100"},
				"pageSize": []string{"10"},
			},
			expectedStatus: http.StatusOK,
			expectedPageDescriptor: PageDescriptor{
				Index:        100,
				Size:         10,
				TotalRecords: 200,
				TotalPages:   20,
			},
			expectedNodeCount: 0,
		},
		{
			name: "large page size",
			queryParams: url.Values{
				"page":     []string{"1"},
				"pageSize": []string{"1000"},
			},
			expectedStatus: http.StatusOK,
			expectedPageDescriptor: PageDescriptor{
				Index:        1,
				Size:         1000,
				TotalRecords: 200,
				TotalPages:   1,
			},
			expectedNodeCount: 200,
		},
		{
			name: "negative page index`",
			queryParams: url.Values{
				"page":     []string{"-1"},
				"pageSize": []string{"10"},
			},
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "page and page_size must be positive",
		},
		{
			name: "negative page size",
			queryParams: url.Values{
				"page":     []string{"1"},
				"pageSize": []string{"-1"},
			},
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "page and page_size must be positive",
		},
		{
			name: "invalid page index",
			queryParams: url.Values{
				"page":     []string{"invalid"},
				"pageSize": []string{"10"},
			},
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "failed to parse page parameter: strconv.Atoi: parsing \"invalid\": invalid syntax",
		},
		{
			name: "invalid page size",
			queryParams: url.Values{
				"page":     []string{"1"},
				"pageSize": []string{"invalid"},
			},
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "failed to parse pageSize parameter: strconv.Atoi: parsing \"invalid\": invalid syntax",
		},
		{
			name: "zero page size",
			queryParams: url.Values{
				"page":     []string{"1"},
				"pageSize": []string{"0"},
			},
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "page and page_size must be positive",
		},
		{
			name: "zero page index",
			queryParams: url.Values{
				"page":     []string{"0"},
				"pageSize": []string{"10"},
			},
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "page and page_size must be positive",
		},
		{
			name: "very large page size",
			queryParams: url.Values{
				"page":     []string{"1"},
				"pageSize": []string{"999999"},
			},
			expectedStatus: http.StatusOK,
			expectedPageDescriptor: PageDescriptor{
				Index:        1,
				Size:         999999,
				TotalRecords: 200,
				TotalPages:   1,
			},
			expectedNodeCount: 200,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+endpointPath, nil)
			if err != nil {
				t.Fatalf("failed to create request: %v", err)
			}
			req.URL.RawQuery = tt.queryParams.Encode()
			if req == nil {
				t.Fatalf("request is nil")
			}

			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("failed to send request: %v", err)
			}

			if resp.StatusCode != tt.expectedStatus {
				t.Fatalf("expected status %d, got %d", tt.expectedStatus, resp.StatusCode)
			}

			if tt.expectedErrorMessage != "" {
				defer resp.Body.Close()
				body, _ := io.ReadAll(resp.Body)
				var errorResponse map[string]string
				json.Unmarshal(body, &errorResponse)
				if errorResponse["error"] != tt.expectedErrorMessage {
					t.Fatalf("expected error message %s, got %s", tt.expectedErrorMessage, errorResponse["error"])
				}
				return
			}

			result := GetNodesEndpointResponse{}

			defer resp.Body.Close()
			err = json.NewDecoder(resp.Body).Decode(&result)
			if err != nil {
				t.Fatalf("failed to decode response: %v", err)
			}

			// Page descriptor shold match expectations
			if result.Page != tt.expectedPageDescriptor {
				t.Fatalf("expected page descriptor %v, got %v", tt.expectedPageDescriptor, result.Page)
			}

			// Number of nodes should match the page descriptor
			if len(result.Nodes) != tt.expectedNodeCount {
				t.Fatalf("expected %d nodes, got %d", tt.expectedNodeCount, len(result.Nodes))
			}

			if tt.queryParams.Has("cluster_id") {
				clusterID := tt.queryParams.Get("cluster_id")
				for _, node := range result.Nodes {
					if node.ClusterID != clusterID {
						t.Fatalf("expected all node cluster_ids to match %s, got %s", clusterID, node.ClusterID)
					}
				}
			}
		})
	}
}

func TestSyncToKnowledgeGraph_MultiplePartitions_CreatesDuplicateFactIDs(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	// Create knowledge graph
	kg := knowledge.New(pool)

	syncWriter := &slurmSyncWriter{pool: pool, kg: kg}

	// This test demonstrates the BUG where a node with multiple partitions
	// causes duplicate fact_ids to be created when partitions are reported
	// in different orders across syncs.
	//
	// Reproduce duplicate facts caused by partition ordering with synthetic node data.

	// First sync: Node with 8 partitions in alphabetical order
	sync1 := SlurmDBRowsContent{
		NodeRows: []NodeRowContent{
			{
				NodeID:        "example-node-003",
				ScontrolState: []string{"ALLOCATED"},
				// Partitions in alphabetical order
				Partitions: []string{
					"admin",
					"backfill",
					"batch",
					"batch_large",
					"batch_large_long",
					"batch_long",
					"batch_short",
					"interactive",
				},
				LastBusyAt:      time.Date(2025, 12, 9, 13, 0, 24, 0, time.FixedZone("PST", -8*3600)),
				ReasonChangedAt: time.Date(1969, 12, 31, 16, 0, 0, 0, time.FixedZone("PST", -8*3600)),
			},
		},
		PartitionRows: []PartitionRowContent{
			{Name: "admin"},
			{Name: "backfill"},
			{Name: "batch"},
			{Name: "batch_large"},
			{Name: "batch_large_long"},
			{Name: "batch_long"},
			{Name: "batch_short"},
			{Name: "interactive"},
		},
	}

	err := syncWriter.setSlurmDB(ctx, sync1)
	if err != nil {
		t.Fatalf("First sync failed: %v", err)
	}

	// Count fact_ids after first sync
	var factIDs1 []int64
	rows, err := pool.Query(ctx,
		"SELECT fact_id FROM knowledgegraph_facts WHERE tenant_uuid = $1 AND system_key = $2 ORDER BY fact_id",
		tenant.DefaultTenantUUID, "example-node-003")
	if err != nil {
		t.Fatalf("Failed to query fact_ids: %v", err)
	}
	for rows.Next() {
		var id int64
		rows.Scan(&id)
		factIDs1 = append(factIDs1, id)
	}
	rows.Close()

	// Second sync: SAME node, SAME partitions, but in DIFFERENT order
	// This simulates what happens in production when Slurm returns data in varying order
	sync2 := SlurmDBRowsContent{
		NodeRows: []NodeRowContent{
			{
				NodeID:        "example-node-003",
				ScontrolState: []string{"ALLOCATED"},
				// Same partitions but in REVERSE alphabetical order
				Partitions: []string{
					"interactive",
					"batch_short",
					"batch_long",
					"batch_large_long",
					"batch_large",
					"batch",
					"backfill",
					"admin",
				},
				LastBusyAt:      time.Date(2025, 12, 9, 13, 0, 24, 0, time.FixedZone("PST", -8*3600)),
				ReasonChangedAt: time.Date(1969, 12, 31, 16, 0, 0, 0, time.FixedZone("PST", -8*3600)),
			},
		},
		PartitionRows: []PartitionRowContent{
			{Name: "admin"},
			{Name: "backfill"},
			{Name: "batch"},
			{Name: "batch_large"},
			{Name: "batch_large_long"},
			{Name: "batch_long"},
			{Name: "batch_short"},
			{Name: "interactive"},
		},
	}

	err = syncWriter.setSlurmDB(ctx, sync2)
	if err != nil {
		t.Fatalf("Second sync failed: %v", err)
	}

	// Count fact_ids after second sync
	var factIDs2 []int64
	rows, err = pool.Query(ctx,
		"SELECT fact_id FROM knowledgegraph_facts WHERE tenant_uuid = $1 AND system_key = $2 ORDER BY fact_id",
		tenant.DefaultTenantUUID, "example-node-003")
	if err != nil {
		t.Fatalf("Failed to query fact_ids after 2nd sync: %v", err)
	}
	for rows.Next() {
		var id int64
		rows.Scan(&id)
		factIDs2 = append(factIDs2, id)
	}
	rows.Close()

	// Third sync: Yet another different partition order
	sync3 := SlurmDBRowsContent{
		NodeRows: []NodeRowContent{
			{
				NodeID:        "example-node-003",
				ScontrolState: []string{"ALLOCATED"},
				// Random ordering
				Partitions: []string{
					"batch",
					"interactive",
					"admin",
					"batch_large_long",
					"backfill",
					"batch_short",
					"batch_large",
					"batch_long",
				},
				LastBusyAt:      time.Date(2025, 12, 9, 13, 0, 24, 0, time.FixedZone("PST", -8*3600)),
				ReasonChangedAt: time.Date(1969, 12, 31, 16, 0, 0, 0, time.FixedZone("PST", -8*3600)),
			},
		},
		PartitionRows: []PartitionRowContent{
			{Name: "admin"},
			{Name: "backfill"},
			{Name: "batch"},
			{Name: "batch_large"},
			{Name: "batch_large_long"},
			{Name: "batch_long"},
			{Name: "batch_short"},
			{Name: "interactive"},
		},
	}

	err = syncWriter.setSlurmDB(ctx, sync3)
	if err != nil {
		t.Fatalf("Third sync failed: %v", err)
	}

	// Count fact_ids after third sync
	var factIDs3 []int64
	rows, err = pool.Query(ctx,
		"SELECT fact_id FROM knowledgegraph_facts WHERE tenant_uuid = $1 AND system_key = $2 ORDER BY fact_id",
		tenant.DefaultTenantUUID, "example-node-003")
	if err != nil {
		t.Fatalf("Failed to query fact_ids after 3rd sync: %v", err)
	}
	for rows.Next() {
		var id int64
		rows.Scan(&id)
		factIDs3 = append(factIDs3, id)
	}
	rows.Close()

	// Log results
	t.Logf("\n=== Multi-Partition Property Ordering Bug ===")
	t.Logf("After 1st sync (partitions in order A): %d fact_id(s): %v", len(factIDs1), factIDs1)
	t.Logf("After 2nd sync (partitions in order B): %d fact_id(s): %v", len(factIDs2), factIDs2)
	t.Logf("After 3rd sync (partitions in order C): %d fact_id(s): %v", len(factIDs3), factIDs3)

	// Check for the bug
	if len(factIDs3) > 1 {
		t.Errorf("BUG DETECTED: Expected 1 fact_id total, but got %d fact_ids", len(factIDs3))
		t.Logf("")
		t.Logf("ROOT CAUSE: factChanged() in graph.go compares properties sequentially")
		t.Logf("without sorting them first. When syncToKnowledgeGraph() appends partitions")
		t.Logf("in different orders (as they come from Slurm), the comparison fails and")
		t.Logf("the system thinks the fact changed, creating a new fact_id and closing the old one.")
		t.Logf("")
		t.Logf("The original failure produced 11")
		t.Logf("different fact_ids because partitions were reported in different orders")
		t.Logf("across multiple syncs.")
	} else {
		t.Logf("PASS: Only 1 fact_id created (bug is fixed)")
	}
}

func TestSyncToKnowledgeGraph_ReasonSetByUser(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	// Create knowledge graph
	kg := knowledge.New(pool)

	syncWriter := &slurmSyncWriter{pool: pool, kg: kg}

	// Insert node with reason_set_by_user field
	nodeData := SlurmDBRowsContent{
		ClusterID: "test-cluster",
		NodeRows: []NodeRowContent{
			{
				ClusterID:       "test-cluster",
				NodeID:          "test-node-001",
				ScontrolState:   []string{"DRAIN"},
				Partitions:      []string{"batch"},
				Reason:          "Hardware maintenance",
				ReasonSetByUser: "admin_user",
				ReasonChangedAt: time.Unix(1700000000, 0),
			},
		},
		PartitionRows: []PartitionRowContent{
			{ClusterID: "test-cluster", Name: "batch"},
		},
	}

	// Call syncToKnowledgeGraph directly since we're testing it specifically
	err := syncWriter.syncToKnowledgeGraph(ctx, nodeData)
	if err != nil {
		t.Fatalf("Failed to sync to knowledge graph: %v", err)
	}

	// Query knowledge graph to verify reason_set_by_user property exists
	var propValue string
	err = pool.QueryRow(ctx, `
		SELECT p.prop_value
		FROM knowledgegraph_facts f
		JOIN knowledgegraph_properties p ON f.fact_id = p.fact_id
		WHERE f.system = 'slurm'
		  AND f.tenant_uuid = $1
		  AND f.system_key = $2
		  AND p.prop_type = 'reason_set_by_user'
	`, tenant.DefaultTenantUUID, "test-node-001").Scan(&propValue)
	if err != nil {
		t.Fatalf("Failed to query reason_set_by_user from knowledge graph: %v", err)
	}

	if propValue != "admin_user" {
		t.Errorf("Expected reason_set_by_user to be 'admin_user', got '%s'", propValue)
	}

	// Also verify that the reason property is present
	var reasonValue string
	err = pool.QueryRow(ctx, `
		SELECT p.prop_value
		FROM knowledgegraph_facts f
		JOIN knowledgegraph_properties p ON f.fact_id = p.fact_id
		WHERE f.system = 'slurm'
		  AND f.tenant_uuid = $1
		  AND f.system_key = $2
		  AND p.prop_type = 'reason'
	`, tenant.DefaultTenantUUID, "test-node-001").Scan(&reasonValue)
	if err != nil {
		t.Fatalf("Failed to query reason from knowledge graph: %v", err)
	}

	if reasonValue != "Hardware maintenance" {
		t.Errorf("Expected reason to be 'Hardware maintenance', got '%s'", reasonValue)
	}

	// Verify that hostname property is also present
	var hostnameValue string
	err = pool.QueryRow(ctx, `
		SELECT p.prop_value
		FROM knowledgegraph_facts f
		JOIN knowledgegraph_properties p ON f.fact_id = p.fact_id
		WHERE f.system = 'slurm'
		  AND f.tenant_uuid = $1
		  AND f.system_key = $2
		  AND p.prop_type = 'hostname'
	`, tenant.DefaultTenantUUID, "test-node-001").Scan(&hostnameValue)
	if err != nil {
		t.Fatalf("Failed to query hostname from knowledge graph: %v", err)
	}

	if hostnameValue != "test-node-001" {
		t.Errorf("Expected hostname to be 'test-node-001', got '%s'", hostnameValue)
	}

	// Test with node that has no reason_set_by_user
	nodeDataNoUser := SlurmDBRowsContent{
		ClusterID: "test-cluster-2",
		NodeRows: []NodeRowContent{
			{
				ClusterID:     "test-cluster-2",
				NodeID:        "test-node-002",
				ScontrolState: []string{"IDLE"},
				Partitions:    []string{"batch"},
				Reason:        "No issue",
				// ReasonSetByUser not set
			},
		},
		PartitionRows: []PartitionRowContent{
			{ClusterID: "test-cluster-2", Name: "batch"},
		},
	}

	err = syncWriter.syncToKnowledgeGraph(ctx, nodeDataNoUser)
	if err != nil {
		t.Fatalf("Failed to sync node without reason_set_by_user: %v", err)
	}

	// Verify that reason_set_by_user property is NOT present for this node
	var count int
	err = pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM knowledgegraph_facts f
		JOIN knowledgegraph_properties p ON f.fact_id = p.fact_id
		WHERE f.system = 'slurm'
		  AND f.tenant_uuid = $1
		  AND f.system_key = $2
		  AND p.prop_type = 'reason_set_by_user'
	`, tenant.DefaultTenantUUID, "test-node-002").Scan(&count)
	if err != nil {
		t.Fatalf("Failed to query count of reason_set_by_user: %v", err)
	}

	if count != 0 {
		t.Errorf("Expected no reason_set_by_user property for node without it, but found %d", count)
	}
}

func TestResolveNodeWorkflowsEndpoint_Validation(t *testing.T) {
	// Validation tests don't need a DB or Temporal client since the endpoint
	// returns before reaching those code paths.
	se := &slurmEndpoints{}
	server := newSlurmEndpointsHTTPTestServer(se, authz.NewAllowAllAuthorizer())
	defer server.Close()
	httpClient := server.Client()

	type testCase struct {
		name                 string
		body                 string
		expectedStatus       int
		expectedErrorMessage string
	}

	cases := []testCase{
		{
			name:                 "empty body",
			body:                 `{}`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "nodes list cannot be empty",
		},
		{
			name:                 "empty nodes list",
			body:                 `{"nodes":[]}`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "nodes list cannot be empty",
		},
		{
			name:                 "invalid JSON",
			body:                 `not json`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: "invalid request body",
		},
		{
			name:                 "hostname with single quote (injection attempt)",
			body:                 `{"nodes":[{"node_id":"foo' OR 1=1 OR Hostname='bar","cluster_id":"c1"}]}`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: `invalid node_id: "foo' OR 1=1 OR Hostname='bar"`,
		},
		{
			name:                 "hostname with spaces",
			body:                 `{"nodes":[{"node_id":"foo bar","cluster_id":"c1"}]}`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: `invalid node_id: "foo bar"`,
		},
		{
			name:                 "hostname starting with hyphen",
			body:                 `{"nodes":[{"node_id":"-node","cluster_id":"c1"}]}`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: `invalid node_id: "-node"`,
		},
		{
			name:                 "empty hostname",
			body:                 `{"nodes":[{"node_id":"","cluster_id":"c1"}]}`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: `invalid node_id: ""`,
		},
		{
			name:                 "empty cluster_id",
			body:                 `{"nodes":[{"node_id":"node01","cluster_id":""}]}`,
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: `invalid cluster_id: ""`,
		},
		{
			name: "too many nodes",
			body: func() string {
				var nodes []string
				for i := range maxResolveNodes + 1 {
					nodes = append(nodes, fmt.Sprintf(`{"node_id":"node%05d","cluster_id":"c1"}`, i))
				}
				return `{"nodes":[` + strings.Join(nodes, ",") + `]}`
			}(),
			expectedStatus:       http.StatusBadRequest,
			expectedErrorMessage: fmt.Sprintf("too many nodes (max %d)", maxResolveNodes),
		},
		{
			name: "body too large",
			body: func() string {
				node := `{"node_id":"node00001","cluster_id":"c1"}`
				count := (maxResolveBodySize / len(node)) + 1
				var nodes []string
				for range count {
					nodes = append(nodes, node)
				}
				return `{"nodes":[` + strings.Join(nodes, ",") + `]}`
			}(),
			expectedStatus:       http.StatusRequestEntityTooLarge,
			expectedErrorMessage: "request body too large",
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := httpClient.Post(
				server.URL+"/api/v1/slurm/resolve_node_workflows",
				"application/json",
				strings.NewReader(tt.body),
			)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tt.expectedStatus {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("expected status %d, got %d (body: %s)", tt.expectedStatus, resp.StatusCode, body)
			}

			if tt.expectedErrorMessage != "" {
				body, _ := io.ReadAll(resp.Body)
				var errorResponse map[string]string
				json.Unmarshal(body, &errorResponse)
				if errorResponse["error"] != tt.expectedErrorMessage {
					t.Fatalf("expected error %q, got %q", tt.expectedErrorMessage, errorResponse["error"])
				}
			}
		})
	}
}

func TestResolveNodeWorkflowsEndpoint_ViewerForbidden(t *testing.T) {
	se := &slurmEndpoints{}
	authorizer := authz.NewRBACAuthorizer()
	handler := newSlurmResolveNodeWorkflowsTestHandler(se.resolveNodeWorkflowsEndpoint, authorizer)

	req := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/slurm/resolve_node_workflows",
		strings.NewReader(`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`),
	)
	req.Header.Set("Content-Type", "application/json")
	ctx := rbac.ContextWithRole(req.Context(), rbac.RoleViewer)
	ctx = token.ContextWithClaims(ctx, &token.Claims{Email: "test@example.com"})
	req = req.WithContext(ctx)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusForbidden, rec.Body.String())
	}

	var payload struct {
		Error string `json:"error"`
		Scope string `json:"scope"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Error != "forbidden" {
		t.Errorf("error = %q, want forbidden", payload.Error)
	}
	if payload.Scope != rbac.ScopeWorkflowOperate {
		t.Errorf("scope = %q, want %q", payload.Scope, rbac.ScopeWorkflowOperate)
	}
}

type resolveNodeWorkflowsEndpointTest struct {
	status   int
	body     string
	response resolveNodeWorkflowsResponse
}

func testSlurmActivitiesWithOnDrainWorkflow(t *testing.T, scriptName, workflowName string) *slurmActivities {
	t.Helper()

	script := scriptrt.Script{
		ID:   uuid.New(),
		Name: scriptName,
		Contents: fmt.Sprintf(`
def %[1]s(node, dry_run=False):
    pass

wf = register_workflow(%[1]s)
slurm.on_drain_node("test_callback", wf, "0s")
`, workflowName),
	}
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
		t.Fatalf("load Slurm on-drain script: %v", err)
	}
	entrypoints, err := session.GetEntrypoints()
	if err != nil {
		t.Fatalf("get Slurm on-drain entrypoints: %v", err)
	}
	for _, entrypoint := range entrypoints {
		if entrypoint.Type() != scriptrt.EntrypointTypeOnDrainNode {
			continue
		}
		if err := store.AddOrUpdateEntrypoint(t.Context(), entrypoint); err != nil {
			t.Fatalf("save Slurm on-drain entrypoint: %v", err)
		}
	}
	return &slurmActivities{store: store}
}

func testOnDrainScriptWorkflows(names ...string) map[string]struct{} {
	workflows := make(map[string]struct{}, len(names))
	for _, name := range names {
		workflows[name] = struct{}{}
	}
	return workflows
}

func postResolveNodeWorkflows(
	t *testing.T,
	workflowClient client.Client,
	historyRows []*history.NodeHistory,
	requestBody string,
) resolveNodeWorkflowsEndpointTest {
	t.Helper()
	return postResolveNodeWorkflowsWithActivities(
		t,
		testSlurmActivitiesWithOnDrainWorkflow(t, "break_fix.star", "break_fix_entry"),
		workflowClient,
		historyRows,
		requestBody,
	)
}

func postResolveNodeWorkflowsWithActivities(
	t *testing.T,
	activities *slurmActivities,
	workflowClient client.Client,
	historyRows []*history.NodeHistory,
	requestBody string,
) resolveNodeWorkflowsEndpointTest {
	t.Helper()
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}
	for _, row := range historyRows {
		if insertErr := historyMod.Insert(t.Context(), row); insertErr != nil {
			t.Fatalf("failed to insert history: %v", insertErr)
		}
	}

	se := newSlurmEndpoints(activities, historyMod)
	handler := http.HandlerFunc(se.resolveNodeWorkflowsEndpoint)
	if workflowClient != nil {
		handler = func(w http.ResponseWriter, r *http.Request) {
			se.resolveNodeWorkflowsEndpoint(w, r.WithContext(temporalutil.WithClient(r.Context(), workflowClient)))
		}
	}
	server := newSlurmResolveNodeWorkflowsTestServer(handler, authz.NewAllowAllAuthorizer())
	defer server.Close()

	resp, err := server.Client().Post(
		server.URL+"/api/v1/slurm/resolve_node_workflows",
		"application/json",
		strings.NewReader(requestBody),
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}

	result := resolveNodeWorkflowsResponse{}
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(body, &result); err != nil {
			t.Fatalf("failed to decode response: %v", err)
		}
	}

	return resolveNodeWorkflowsEndpointTest{
		status:   resp.StatusCode,
		body:     string(body),
		response: result,
	}
}

func TestResolveNodeWorkflowsEndpoint_HappyPath(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	// Insert ENTERED_BREAKFIX records for two nodes
	for _, rec := range []*history.NodeHistory{
		{Hostname: "node01", ClusterID: "cluster-a", WorkflowID: "wf-1", RunID: "run-1", EventType: history.ENTERED_BREAKFIX},
		{Hostname: "node02", ClusterID: "cluster-a", WorkflowID: "wf-2", RunID: "run-2", EventType: history.ENTERED_BREAKFIX},
	} {
		if insertErr := historyMod.Insert(t.Context(), rec); insertErr != nil {
			t.Fatalf("failed to insert history: %v", insertErr)
		}
	}

	se := &slurmEndpoints{history: historyMod}
	server := newSlurmEndpointsHTTPTestServer(se, authz.NewAllowAllAuthorizer())
	defer server.Close()
	httpClient := server.Client()

	// Request: 3 nodes, 2 with active breakfixes, 1 without
	body := `{"nodes":[
		{"node_id":"node01","cluster_id":"cluster-a"},
		{"node_id":"node02","cluster_id":"cluster-a"},
		{"node_id":"node03","cluster_id":"cluster-a"}
	]}`
	resp, err := httpClient.Post(
		server.URL+"/api/v1/slurm/resolve_node_workflows",
		"application/json",
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, respBody)
	}

	var result resolveNodeWorkflowsResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if len(result.Workflows) != 2 {
		t.Fatalf("expected 2 workflows, got %d", len(result.Workflows))
	}
	if len(result.NodesWithoutWorkflows) != 1 {
		t.Fatalf("expected 1 node without workflow, got %d", len(result.NodesWithoutWorkflows))
	}
	if result.NodesWithoutWorkflows[0].NodeID != "node03" {
		t.Fatalf("expected node03 without workflow, got %s", result.NodesWithoutWorkflows[0].NodeID)
	}

	// Verify the workflow mappings
	wfByNode := map[string]string{}
	for _, wf := range result.Workflows {
		wfByNode[wf.NodeID] = wf.WorkflowID
	}
	if wfByNode["node01"] != "wf-1" {
		t.Fatalf("expected node01 -> wf-1, got %s", wfByNode["node01"])
	}
	if wfByNode["node02"] != "wf-2" {
		t.Fatalf("expected node02 -> wf-2, got %s", wfByNode["node02"])
	}
}

func TestResolveNodeWorkflowsEndpoint_ReturnsLatestRunForActiveBreakfix(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	baseTime := time.Date(2026, 3, 24, 12, 0, 0, 0, time.UTC)
	for _, rec := range []*history.NodeHistory{
		{OccurredAt: baseTime, Hostname: "node01", ClusterID: "cluster-a", WorkflowID: "wf-1", RunID: "run-1", EventType: history.ENTERED_BREAKFIX},
		{OccurredAt: baseTime.Add(1 * time.Hour), Hostname: "node01", ClusterID: "cluster-a", WorkflowID: "wf-1", RunID: "run-2", EventType: history.DIAGNOSED},
	} {
		if insertErr := historyMod.Insert(t.Context(), rec); insertErr != nil {
			t.Fatalf("failed to insert history: %v", insertErr)
		}
	}

	se := &slurmEndpoints{history: historyMod}
	server := newSlurmEndpointsHTTPTestServer(se, authz.NewAllowAllAuthorizer())
	defer server.Close()

	resp, err := server.Client().Post(
		server.URL+"/api/v1/slurm/resolve_node_workflows",
		"application/json",
		strings.NewReader(`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`),
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, respBody)
	}

	var result resolveNodeWorkflowsResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(result.Workflows) != 1 {
		t.Fatalf("expected 1 workflow, got %d", len(result.Workflows))
	}
	if result.Workflows[0].RunID != "run-2" {
		t.Fatalf("expected latest run_id run-2, got %s", result.Workflows[0].RunID)
	}
}

func TestResolveNodeWorkflowsEndpoint_DeduplicatesWorkflowResults(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	insertErr := historyMod.Insert(t.Context(), &history.NodeHistory{
		Hostname:   "node01",
		ClusterID:  "cluster-a",
		WorkflowID: "wf-1",
		RunID:      "run-1",
		EventType:  history.ENTERED_BREAKFIX,
	})
	if insertErr != nil {
		t.Fatalf("failed to insert history: %v", insertErr)
	}

	se := &slurmEndpoints{history: historyMod}
	server := newSlurmEndpointsHTTPTestServer(se, authz.NewAllowAllAuthorizer())
	defer server.Close()

	resp, err := server.Client().Post(
		server.URL+"/api/v1/slurm/resolve_node_workflows",
		"application/json",
		strings.NewReader(`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"},{"node_id":"node01","cluster_id":"cluster-a"}]}`),
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, respBody)
	}

	var result resolveNodeWorkflowsResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(result.Workflows) != 1 {
		t.Fatalf("expected 1 workflow, got %d", len(result.Workflows))
	}
	if len(result.NodesWithoutWorkflows) != 0 {
		t.Fatalf("expected no nodes without workflows, got %d", len(result.NodesWithoutWorkflows))
	}
	if result.Workflows[0].NodeID != "node01" {
		t.Fatalf("expected node01, got %s", result.Workflows[0].NodeID)
	}
}

func TestResolveNodeWorkflowsEndpoint_DeduplicatesNodesWithoutWorkflows(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	se := &slurmEndpoints{history: historyMod}
	server := newSlurmEndpointsHTTPTestServer(se, authz.NewAllowAllAuthorizer())
	defer server.Close()

	resp, err := server.Client().Post(
		server.URL+"/api/v1/slurm/resolve_node_workflows",
		"application/json",
		strings.NewReader(`{"nodes":[{"node_id":"node03","cluster_id":"cluster-a"},{"node_id":"node03","cluster_id":"cluster-a"}]}`),
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, respBody)
	}

	var result resolveNodeWorkflowsResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(result.Workflows) != 0 {
		t.Fatalf("expected no workflows, got %d", len(result.Workflows))
	}
	if len(result.NodesWithoutWorkflows) != 1 {
		t.Fatalf("expected 1 node without workflow, got %d", len(result.NodesWithoutWorkflows))
	}
	if result.NodesWithoutWorkflows[0].NodeID != "node03" {
		t.Fatalf("expected node03, got %s", result.NodesWithoutWorkflows[0].NodeID)
	}
}

func TestResolveNodeWorkflowsEndpoint_PreservesFirstSeenOrderAfterDeduplication(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	historyMod, err := history.NewModule(&history.ModuleConfig{}, "http://localhost:4444/", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("failed to create history module: %v", err)
	}

	for _, rec := range []*history.NodeHistory{
		{Hostname: "node02", ClusterID: "cluster-a", WorkflowID: "wf-2", RunID: "run-2", EventType: history.ENTERED_BREAKFIX},
		{Hostname: "node01", ClusterID: "cluster-a", WorkflowID: "wf-1", RunID: "run-1", EventType: history.ENTERED_BREAKFIX},
	} {
		if insertErr := historyMod.Insert(t.Context(), rec); insertErr != nil {
			t.Fatalf("failed to insert history: %v", insertErr)
		}
	}

	se := &slurmEndpoints{history: historyMod}
	server := newSlurmEndpointsHTTPTestServer(se, authz.NewAllowAllAuthorizer())
	defer server.Close()

	resp, err := server.Client().Post(
		server.URL+"/api/v1/slurm/resolve_node_workflows",
		"application/json",
		strings.NewReader(`{"nodes":[
			{"node_id":"node02","cluster_id":"cluster-a"},
			{"node_id":"node01","cluster_id":"cluster-a"},
			{"node_id":"node02","cluster_id":"cluster-a"},
			{"node_id":"node03","cluster_id":"cluster-a"},
			{"node_id":"node01","cluster_id":"cluster-a"},
			{"node_id":"node04","cluster_id":"cluster-a"}
		]}`),
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, respBody)
	}

	var result resolveNodeWorkflowsResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if len(result.Workflows) != 2 {
		t.Fatalf("expected 2 workflows, got %d", len(result.Workflows))
	}
	if got := []string{result.Workflows[0].NodeID, result.Workflows[1].NodeID}; got[0] != "node02" || got[1] != "node01" {
		t.Fatalf("expected workflow order [node02 node01], got %v", got)
	}

	if len(result.NodesWithoutWorkflows) != 2 {
		t.Fatalf("expected 2 nodes without workflows, got %d", len(result.NodesWithoutWorkflows))
	}
	if got := []string{result.NodesWithoutWorkflows[0].NodeID, result.NodesWithoutWorkflows[1].NodeID}; got[0] != "node03" || got[1] != "node04" {
		t.Fatalf("expected missing node order [node03 node04], got %v", got)
	}
}

func makeScriptWorkflowExecution(wfID, runID, hostname, clusterID, scriptWorkflowName string) *workflowpb.WorkflowExecutionInfo {
	fields := map[string]*commonpb.Payload{
		core.SearchAttributeHostname:           {Data: []byte(`"` + hostname + `"`)},
		core.SearchAttributeScriptWorkflowName: {Data: []byte(`"` + scriptWorkflowName + `"`)},
	}
	if clusterID != "" {
		fields[core.SearchAttributeClusterID] = &commonpb.Payload{Data: []byte(`"` + clusterID + `"`)}
	}
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: wfID,
			RunId:      runID,
		},
		Type: &commonpb.WorkflowType{Name: core.ScriptWorkflowName},
		SearchAttributes: &commonpb.SearchAttributes{
			IndexedFields: fields,
		},
	}
}

func withWorkflowTenant(workflowExecution *workflowpb.WorkflowExecutionInfo, tenantUUID string) *workflowpb.WorkflowExecutionInfo {
	workflowExecution.SearchAttributes.IndexedFields[core.SearchAttributeTenantUUID] = &commonpb.Payload{Data: []byte(`"` + tenantUUID + `"`)}
	return workflowExecution
}

func makeBreakfixWorkflowExecution(wfID, runID, hostname, clusterID string) *workflowpb.WorkflowExecutionInfo {
	return makeScriptWorkflowExecution(wfID, runID, hostname, clusterID, "break_fix.star/break_fix_entry")
}

func makeNonBreakfixWorkflowExecution(wfID, runID, hostname, clusterID string) *workflowpb.WorkflowExecutionInfo {
	return makeScriptWorkflowExecution(wfID, runID, hostname, clusterID, "maintenance.star/reboot")
}

func makeBreakfixScriptHelperWorkflowExecution(wfID, runID, hostname, clusterID string) *workflowpb.WorkflowExecutionInfo {
	return makeScriptWorkflowExecution(wfID, runID, hostname, clusterID, "break_fix.star/open_cw_ticket")
}

func makeBreakfixWorkflowExecutionWithoutHostname(wfID, runID, clusterID string) *workflowpb.WorkflowExecutionInfo {
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: wfID,
			RunId:      runID,
		},
		Type: &commonpb.WorkflowType{Name: core.ScriptWorkflowName},
		SearchAttributes: &commonpb.SearchAttributes{
			IndexedFields: map[string]*commonpb.Payload{
				core.SearchAttributeClusterID:          {Data: []byte(`"` + clusterID + `"`)},
				core.SearchAttributeScriptWorkflowName: {Data: []byte(`"break_fix.star/break_fix_entry"`)},
			},
		},
	}
}

func makeStubWorkflowExecution(wfID, runID, hostname, clusterID, scriptWorkflowName, createdBy string) *workflowpb.WorkflowExecutionInfo {
	fields := map[string]*commonpb.Payload{
		core.SearchAttributeHostname:           {Data: []byte(`"` + hostname + `"`)},
		core.SearchAttributeScriptWorkflowName: {Data: []byte(`"` + scriptWorkflowName + `"`)},
	}
	if clusterID != "" {
		fields[core.SearchAttributeClusterID] = &commonpb.Payload{Data: []byte(`"` + clusterID + `"`)}
	}
	if createdBy != "" {
		fields[core.SearchAttributeCreatedBy] = &commonpb.Payload{Data: []byte(`"` + createdBy + `"`)}
	}
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: wfID,
			RunId:      runID,
		},
		Type: &commonpb.WorkflowType{Name: slurmseed.StubBreakfixWorkflowName},
		SearchAttributes: &commonpb.SearchAttributes{
			IndexedFields: fields,
		},
	}
}

func makeSeedStubBreakfixWorkflowExecution(wfID, runID, hostname, clusterID string) *workflowpb.WorkflowExecutionInfo {
	return makeStubWorkflowExecution(wfID, runID, hostname, clusterID, slurmseed.SeedScriptWorkflowName, slurmseed.SeedCreatedBy)
}

func makeUnprovenStubBreakfixWorkflowExecution(wfID, runID, hostname, clusterID string) *workflowpb.WorkflowExecutionInfo {
	return makeStubWorkflowExecution(wfID, runID, hostname, clusterID, "other_breakfix.star/breakfix", slurmseed.SeedCreatedBy)
}

func makeSeedStubBreakfixWorkflowExecutionWithoutCreatedBy(wfID, runID, hostname, clusterID string) *workflowpb.WorkflowExecutionInfo {
	return makeStubWorkflowExecution(wfID, runID, hostname, clusterID, slurmseed.SeedScriptWorkflowName, "")
}

func verifyHistoryWorkflow(
	t *testing.T,
	ctx context.Context,
	workflowID string,
	executions []*workflowpb.WorkflowExecutionInfo,
	onDrainScriptWorkflows map[string]struct{},
	validateRequest func(*workflowservice.ListWorkflowExecutionsRequest),
) ([]history.NodeWorkflow, []nodeWorkflow) {
	t.Helper()

	workflowClient := &mockTemporalClient{
		ListWorkflowFunc: func(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
			if validateRequest != nil {
				validateRequest(req)
			}
			return &workflowservice.ListWorkflowExecutionsResponse{
				Executions: executions,
			}, nil
		},
	}
	verified, unverified, err := verifyHistoryWorkflowsRunning(ctx, workflowClient, []history.NodeWorkflow{{
		NodeIdentifier: history.NodeIdentifier{Hostname: "node01", ClusterID: "cluster-a"},
		WorkflowID:     workflowID,
		RunID:          "run-recorded",
	}}, onDrainScriptWorkflows)
	if err != nil {
		t.Fatalf("verifyHistoryWorkflowsRunning returned error: %v", err)
	}
	return verified, unverified
}

func TestTemporalQueryLiteral(t *testing.T) {
	got := temporalQueryLiteral(`wf-"quoted"\path`)
	want := `"wf-\"quoted\"\\path"`
	if got != want {
		t.Fatalf("temporalQueryLiteral() = %q, want %q", got, want)
	}
}

func TestVerifyHistoryWorkflowsRunning(t *testing.T) {
	t.Run("matches node attributes and updates live run id", func(t *testing.T) {
		workflowID := `wf-"quoted"\path`
		verified, unverified := verifyHistoryWorkflow(
			t,
			t.Context(),
			workflowID,
			[]*workflowpb.WorkflowExecutionInfo{
				makeBreakfixWorkflowExecution(workflowID, "run-live", "node01", "cluster-a"),
			},
			testOnDrainScriptWorkflows("break_fix.star/break_fix_entry"),
			func(req *workflowservice.ListWorkflowExecutionsRequest) {
				if !strings.Contains(req.Query, "WorkflowId = "+temporalQueryLiteral(workflowID)) {
					t.Fatalf("query %q does not include escaped workflow id %s", req.Query, temporalQueryLiteral(workflowID))
				}
			},
		)
		if len(verified) != 1 {
			t.Fatalf("expected 1 verified workflow, got %d: %+v", len(verified), verified)
		}
		if len(unverified) != 0 {
			t.Fatalf("expected no unverified workflows, got %+v", unverified)
		}
		if verified[0].RunID != "run-live" {
			t.Fatalf("RunID = %q, want run-live", verified[0].RunID)
		}
	})

	t.Run("registered Slurm on-drain workflow name verifies", func(t *testing.T) {
		scriptWorkflowName := "custom.star/custom_breakfix"
		verified, unverified := verifyHistoryWorkflow(t, t.Context(), "wf-1", []*workflowpb.WorkflowExecutionInfo{
			makeScriptWorkflowExecution("wf-1", "run-live", "node01", "cluster-a", scriptWorkflowName),
		}, testOnDrainScriptWorkflows(scriptWorkflowName), nil)
		if len(verified) != 1 || verified[0].RunID != "run-live" {
			t.Fatalf("expected registered workflow to verify, got %+v", verified)
		}
		if len(unverified) != 0 {
			t.Fatalf("expected no unverified workflows, got %+v", unverified)
		}
	})

	t.Run("non-default tenant query filters history verification", func(t *testing.T) {
		tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		verified, unverified := verifyHistoryWorkflow(
			t,
			tenantcontext.WithTenantUUIDInContext(t.Context(), tenantA.String()),
			"wf-tenant",
			[]*workflowpb.WorkflowExecutionInfo{
				withWorkflowTenant(makeBreakfixWorkflowExecution("wf-tenant", "run-a", "node01", "cluster-a"), tenantA.String()),
				withWorkflowTenant(makeBreakfixWorkflowExecution("wf-tenant", "run-b", "node01", "cluster-a"), tenantB.String()),
				makeBreakfixWorkflowExecution("wf-tenant", "run-legacy", "node01", "cluster-a"),
			},
			testOnDrainScriptWorkflows("break_fix.star/break_fix_entry"),
			func(req *workflowservice.ListWorkflowExecutionsRequest) {
				wantTenantClause := fmt.Sprintf("%s = %s", core.SearchAttributeTenantUUID, temporalQueryLiteral(tenantA.String()))
				if !strings.Contains(req.Query, wantTenantClause) {
					t.Fatalf("query %q does not include %q", req.Query, wantTenantClause)
				}
			},
		)
		if len(verified) != 1 || verified[0].RunID != "run-a" {
			t.Fatalf("expected tenant A workflow to verify, got %+v", verified)
		}
		if len(unverified) != 0 {
			t.Fatalf("expected no unverified workflows, got %+v", unverified)
		}
	})

	t.Run("default tenant accepts legacy history verification", func(t *testing.T) {
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		verified, unverified := verifyHistoryWorkflow(
			t,
			t.Context(),
			"wf-default",
			[]*workflowpb.WorkflowExecutionInfo{
				withWorkflowTenant(makeBreakfixWorkflowExecution("wf-default", "run-b", "node01", "cluster-a"), tenantB.String()),
				makeBreakfixWorkflowExecution("wf-default", "run-legacy", "node01", "cluster-a"),
			},
			testOnDrainScriptWorkflows("break_fix.star/break_fix_entry"),
			func(req *workflowservice.ListWorkflowExecutionsRequest) {
				if strings.Contains(req.Query, core.SearchAttributeTenantUUID) {
					t.Fatalf("default tenant query %q should not require TenantUUID", req.Query)
				}
			},
		)
		if len(verified) != 1 || verified[0].RunID != "run-legacy" {
			t.Fatalf("expected legacy default workflow to verify, got %+v", verified)
		}
		if len(unverified) != 0 {
			t.Fatalf("expected no unverified workflows, got %+v", unverified)
		}
	})

	for _, tc := range []struct {
		name      string
		execution *workflowpb.WorkflowExecutionInfo
	}{
		{
			name:      "hostname mismatch",
			execution: makeBreakfixWorkflowExecution("wf-1", "run-live", "other-node", "cluster-a"),
		},
		{
			name:      "cluster mismatch",
			execution: makeBreakfixWorkflowExecution("wf-1", "run-live", "node01", "cluster-b"),
		},
		{
			name:      "missing ClusterID",
			execution: makeBreakfixWorkflowExecution("wf-1", "run-live", "node01", ""),
		},
		{
			name:      "missing Hostname",
			execution: makeBreakfixWorkflowExecutionWithoutHostname("wf-1", "run-live", "cluster-a"),
		},
		{
			name:      "same breakfix script helper workflow",
			execution: makeBreakfixScriptHelperWorkflowExecution("wf-1", "run-live", "node01", "cluster-a"),
		},
		{
			name:      "malformed ScriptWorkflowName",
			execution: makeScriptWorkflowExecution("wf-1", "run-live", "node01", "cluster-a", "breakfix"),
		},
		{
			name:      "unproven seed stub",
			execution: makeUnprovenStubBreakfixWorkflowExecution("wf-1", "run-live", "node01", "cluster-a"),
		},
		{
			name:      "seed stub missing CreatedBy",
			execution: makeSeedStubBreakfixWorkflowExecutionWithoutCreatedBy("wf-1", "run-live", "node01", "cluster-a"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verified, unverified := verifyHistoryWorkflow(t, t.Context(), "wf-1", []*workflowpb.WorkflowExecutionInfo{tc.execution}, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry"), nil)
			if len(verified) != 0 {
				t.Fatalf("expected no verified workflows, got %+v", verified)
			}
			if len(unverified) != 1 {
				t.Fatalf("expected one unverified workflow, got %+v", unverified)
			}
			if unverified[0].NodeID != "node01" || unverified[0].ClusterID != "cluster-a" {
				t.Fatalf("expected unverified node01/cluster-a, got %+v", unverified[0])
			}
		})
	}

	t.Run("stale history without running execution is not unverified", func(t *testing.T) {
		verified, unverified := verifyHistoryWorkflow(t, t.Context(), "wf-1", nil, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry"), nil)
		if len(verified) != 0 {
			t.Fatalf("expected no verified workflows, got %+v", verified)
		}
		if len(unverified) != 0 {
			t.Fatalf("expected no unverified workflows, got %+v", unverified)
		}
	})

	t.Run("seed stub with proof attributes is accepted", func(t *testing.T) {
		verified, unverified := verifyHistoryWorkflow(t, t.Context(), "wf-1", []*workflowpb.WorkflowExecutionInfo{
			makeSeedStubBreakfixWorkflowExecution("wf-1", "run-live", "node01", "cluster-a"),
		}, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry"), nil)
		if len(verified) != 1 || verified[0].RunID != "run-live" {
			t.Fatalf("expected seed stub to verify with live run, got %+v", verified)
		}
		if len(unverified) != 0 {
			t.Fatalf("expected no unverified workflows, got %+v", unverified)
		}
	})
}

func TestResolveNodeWorkflowsEndpoint_TemporalFallbackErrorReturns500(t *testing.T) {
	result := postResolveNodeWorkflows(
		t,
		&mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				return nil, fmt.Errorf("temporal unavailable")
			},
		},
		nil,
		`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`,
	)

	if result.status != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d: %s", result.status, result.body)
	}
}

func TestResolveNodeWorkflowsEndpoint_DropsHistoryEntriesNotRunningInTemporal(t *testing.T) {
	result := postResolveNodeWorkflows(
		t,
		&mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				return &workflowservice.ListWorkflowExecutionsResponse{}, nil
			},
		},
		[]*history.NodeHistory{{
			Hostname:   "node01",
			ClusterID:  "cluster-a",
			WorkflowID: "wf-stale",
			RunID:      "run-stale",
			EventType:  history.ENTERED_BREAKFIX,
		}},
		`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`,
	)

	if result.status != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", result.status, result.body)
	}
	if len(result.response.Workflows) != 0 {
		t.Fatalf("expected no workflows, got %d: %+v", len(result.response.Workflows), result.response.Workflows)
	}
	if len(result.response.NodesWithoutWorkflows) != 1 || result.response.NodesWithoutWorkflows[0].NodeID != "node01" {
		t.Fatalf("expected node01 in nodes_without_workflows, got %+v", result.response.NodesWithoutWorkflows)
	}
}

func TestResolveNodeWorkflowsEndpoint_KeepsHistoryEntriesConfirmedRunning(t *testing.T) {
	result := postResolveNodeWorkflows(
		t,
		&mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				if !strings.Contains(req.Query, "WorkflowId = "+temporalQueryLiteral("wf-1")) {
					return nil, fmt.Errorf("expected verification query for wf-1, got %q", req.Query)
				}
				return &workflowservice.ListWorkflowExecutionsResponse{
					Executions: []*workflowpb.WorkflowExecutionInfo{
						makeBreakfixWorkflowExecution("wf-1", "run-live", "node01", "cluster-a"),
					},
				}, nil
			},
		},
		[]*history.NodeHistory{{
			Hostname:   "node01",
			ClusterID:  "cluster-a",
			WorkflowID: "wf-1",
			RunID:      "run-recorded",
			EventType:  history.ENTERED_BREAKFIX,
		}},
		`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`,
	)

	if result.status != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", result.status, result.body)
	}
	if len(result.response.Workflows) != 1 {
		t.Fatalf("expected 1 workflow, got %d: %+v", len(result.response.Workflows), result.response.Workflows)
	}
	if result.response.Workflows[0].WorkflowID != "wf-1" || result.response.Workflows[0].RunID != "run-live" {
		t.Fatalf("expected wf-1/run-live, got %s/%s", result.response.Workflows[0].WorkflowID, result.response.Workflows[0].RunID)
	}
	if len(result.response.NodesWithoutWorkflows) != 0 {
		t.Fatalf("expected no nodes_without_workflows, got %+v", result.response.NodesWithoutWorkflows)
	}
}

func TestResolveNodeWorkflowsEndpoint_UsesRegisteredOnDrainWorkflowName(t *testing.T) {
	result := postResolveNodeWorkflowsWithActivities(
		t,
		testSlurmActivitiesWithOnDrainWorkflow(t, "custom.star", "custom_breakfix"),
		&mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				if !strings.Contains(req.Query, "WorkflowId = "+temporalQueryLiteral("wf-1")) {
					return nil, fmt.Errorf("expected verification query for wf-1, got %q", req.Query)
				}
				return &workflowservice.ListWorkflowExecutionsResponse{
					Executions: []*workflowpb.WorkflowExecutionInfo{
						makeScriptWorkflowExecution("wf-1", "run-live", "node01", "cluster-a", "custom.star/custom_breakfix"),
					},
				}, nil
			},
		},
		[]*history.NodeHistory{{
			Hostname:   "node01",
			ClusterID:  "cluster-a",
			WorkflowID: "wf-1",
			RunID:      "run-recorded",
			EventType:  history.ENTERED_BREAKFIX,
		}},
		`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`,
	)

	if result.status != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", result.status, result.body)
	}
	if len(result.response.Workflows) != 1 {
		t.Fatalf("expected 1 workflow, got %+v", result.response.Workflows)
	}
	if result.response.Workflows[0].RunID != "run-live" {
		t.Fatalf("expected run-live, got %s", result.response.Workflows[0].RunID)
	}
}

func TestResolveNodeWorkflowsEndpoint_EntrypointLookupFailureReturns500(t *testing.T) {
	result := postResolveNodeWorkflowsWithActivities(
		t,
		nil,
		&mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				return nil, fmt.Errorf("Temporal should not be queried when entrypoint lookup fails")
			},
		},
		[]*history.NodeHistory{{
			Hostname:   "node01",
			ClusterID:  "cluster-a",
			WorkflowID: "wf-1",
			RunID:      "run-recorded",
			EventType:  history.ENTERED_BREAKFIX,
		}},
		`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`,
	)

	if result.status != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d: %s", result.status, result.body)
	}
	if !strings.Contains(result.body, "failed to load Slurm on-drain entrypoints") {
		t.Fatalf("expected entrypoint error response, got %s", result.body)
	}
}

func TestResolveNodeWorkflowsEndpoint_ReturnsUnverifiedHistoryEntriesWithoutBreakfixTemporalType(t *testing.T) {
	result := postResolveNodeWorkflows(
		t,
		&mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				switch {
				case strings.Contains(req.Query, "WorkflowId = "+temporalQueryLiteral("wf-1")):
					return &workflowservice.ListWorkflowExecutionsResponse{
						Executions: []*workflowpb.WorkflowExecutionInfo{
							makeNonBreakfixWorkflowExecution("wf-1", "run-live", "node01", "cluster-a"),
						},
					}, nil
				case strings.Contains(req.Query, "Hostname = "+temporalQueryLiteral("node01")):
					return nil, fmt.Errorf("unverified history workflow should not fall back to hostname query: %q", req.Query)
				default:
					return nil, fmt.Errorf("unexpected Temporal query: %q", req.Query)
				}
			},
		},
		[]*history.NodeHistory{{
			Hostname:   "node01",
			ClusterID:  "cluster-a",
			WorkflowID: "wf-1",
			RunID:      "run-recorded",
			EventType:  history.ENTERED_BREAKFIX,
		}},
		`{"nodes":[{"node_id":"node01","cluster_id":"cluster-a"}]}`,
	)

	if result.status != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", result.status, result.body)
	}
	if len(result.response.Workflows) != 0 {
		t.Fatalf("expected no workflows, got %d: %+v", len(result.response.Workflows), result.response.Workflows)
	}
	if len(result.response.NodesWithoutWorkflows) != 0 {
		t.Fatalf("expected no nodes_without_workflows, got %+v", result.response.NodesWithoutWorkflows)
	}
	if len(result.response.UnverifiedWorkflows) != 1 {
		t.Fatalf("expected one unverified workflow, got %+v", result.response.UnverifiedWorkflows)
	}
	if result.response.UnverifiedWorkflows[0].NodeID != "node01" || result.response.UnverifiedWorkflows[0].WorkflowID != "wf-1" {
		t.Fatalf("expected node01/wf-1 in unverified_workflows, got %+v", result.response.UnverifiedWorkflows)
	}
}

func TestResolveNodeWorkflowsEndpoint_CombinedHistoryAndVisibility(t *testing.T) {
	type temporalCallDeadline struct {
		phase    string
		deadline time.Time
	}
	deadlineEvents := make(chan temporalCallDeadline, 2)

	result := postResolveNodeWorkflows(
		t,
		&mockTemporalClient{
			ListWorkflowFunc: func(ctx context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				deadline, ok := ctx.Deadline()
				if !ok {
					return nil, fmt.Errorf("Temporal query %q missing deadline", req.Query)
				}
				switch {
				case strings.Contains(req.Query, "WorkflowId = "+temporalQueryLiteral("wf-hist")):
					deadlineEvents <- temporalCallDeadline{phase: "verification", deadline: deadline}
					return &workflowservice.ListWorkflowExecutionsResponse{
						Executions: []*workflowpb.WorkflowExecutionInfo{
							makeBreakfixWorkflowExecution("wf-hist", "run-hist-live", "node-hist", "cluster-a"),
						},
					}, nil
				case strings.Contains(req.Query, "Hostname = "+temporalQueryLiteral("node-vis")):
					deadlineEvents <- temporalCallDeadline{phase: "visibility", deadline: deadline}
					return &workflowservice.ListWorkflowExecutionsResponse{
						Executions: []*workflowpb.WorkflowExecutionInfo{
							makeBreakfixWorkflowExecution("wf-vis", "run-vis", "node-vis", "cluster-a"),
						},
					}, nil
				default:
					return nil, fmt.Errorf("unexpected Temporal query: %q", req.Query)
				}
			},
		},
		[]*history.NodeHistory{{
			Hostname:   "node-hist",
			ClusterID:  "cluster-a",
			WorkflowID: "wf-hist",
			RunID:      "run-hist-db",
			EventType:  history.ENTERED_BREAKFIX,
		}},
		`{"nodes":[{"node_id":"node-hist","cluster_id":"cluster-a"},{"node_id":"node-vis","cluster_id":"cluster-a"}]}`,
	)

	if result.status != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", result.status, result.body)
	}
	if len(result.response.Workflows) != 2 {
		t.Fatalf("expected 2 workflows, got %d: %+v", len(result.response.Workflows), result.response.Workflows)
	}

	got := map[string]string{}
	for _, wf := range result.response.Workflows {
		got[wf.NodeID] = wf.WorkflowID + "/" + wf.RunID
	}
	if got["node-hist"] != "wf-hist/run-hist-live" {
		t.Fatalf("expected node-hist -> wf-hist/run-hist-live, got %s", got["node-hist"])
	}
	if got["node-vis"] != "wf-vis/run-vis" {
		t.Fatalf("expected node-vis -> wf-vis/run-vis, got %s", got["node-vis"])
	}

	deadlinesByPhase := map[string]time.Time{}
	for i := 0; i < 2; i++ {
		select {
		case event := <-deadlineEvents:
			deadlinesByPhase[event.phase] = event.deadline
		default:
			t.Fatalf("expected both Temporal phase deadlines, got %v", deadlinesByPhase)
		}
	}
	if !deadlinesByPhase["visibility"].After(deadlinesByPhase["verification"]) {
		t.Fatalf("expected visibility deadline %s to be after verification deadline %s", deadlinesByPhase["visibility"], deadlinesByPhase["verification"])
	}
}

func TestValidResolveIdentifierRegex(t *testing.T) {
	valid := []string{
		"node01",
		"example-node-003",
		"example-node-003.example.com",
		"10.0.0.1",
		"node_with_underscores",
		"A",
		strings.Repeat("a", 253), // max identifier length
	}
	invalid := []string{
		"",
		"-starts-with-hyphen",
		".starts-with-dot",
		"_starts-with-underscore",
		"has spaces",
		"has'quote",
		"has\"doublequote",
		"has;semicolon",
		"has(paren)",
		strings.Repeat("a", 254), // exceeds max identifier length
	}

	for _, h := range valid {
		if !validResolveIdentifier.MatchString(h) {
			t.Errorf("expected %q to be a valid identifier", h)
		}
	}
	for _, h := range invalid {
		if validResolveIdentifier.MatchString(h) {
			t.Errorf("expected %q to be an invalid identifier", h)
		}
	}
}

func TestQueryTemporalForHostnames(t *testing.T) {
	t.Run("ClusterID SA matches correct cluster only", func(t *testing.T) {
		mc := &mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				return &workflowservice.ListWorkflowExecutionsResponse{
					Executions: []*workflowpb.WorkflowExecutionInfo{
						makeBreakfixWorkflowExecution("wf-1", "run-1", "node01", "cluster-a"),
					},
				}, nil
			},
		}
		seen := map[string]workflowKey{}
		nodes := []resolveNodeIdentifier{
			{NodeID: "node01", ClusterID: "cluster-a"},
			{NodeID: "node01", ClusterID: "cluster-b"},
		}
		if err := queryTemporalForHostnames(t.Context(), mc, nodes, seen, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry")); err != nil {
			t.Fatalf("queryTemporalForHostnames returned error: %v", err)
		}

		if _, ok := seen["node01|cluster-a"]; !ok {
			t.Fatal("expected node01|cluster-a to be resolved")
		}
		if _, ok := seen["node01|cluster-b"]; ok {
			t.Fatal("node01|cluster-b should NOT be resolved when ClusterID SA is set")
		}
	})

	t.Run("non-default tenant query filters workflow visibility", func(t *testing.T) {
		tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		mc := &mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				wantTenantClause := fmt.Sprintf("%s = %s", core.SearchAttributeTenantUUID, temporalQueryLiteral(tenantA.String()))
				if !strings.Contains(req.Query, wantTenantClause) {
					t.Fatalf("query %q does not include %q", req.Query, wantTenantClause)
				}
				return &workflowservice.ListWorkflowExecutionsResponse{
					Executions: []*workflowpb.WorkflowExecutionInfo{
						withWorkflowTenant(makeBreakfixWorkflowExecution("wf-a", "run-a", "node01", "cluster-a"), tenantA.String()),
						withWorkflowTenant(makeBreakfixWorkflowExecution("wf-b", "run-b", "node01", "cluster-a"), tenantB.String()),
						makeBreakfixWorkflowExecution("wf-legacy", "run-legacy", "node01", "cluster-a"),
					},
				}, nil
			},
		}
		seen := map[string]workflowKey{}
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantA.String())
		nodes := []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}}
		if err := queryTemporalForHostnames(ctx, mc, nodes, seen, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry")); err != nil {
			t.Fatalf("queryTemporalForHostnames returned error: %v", err)
		}
		if got := seen["node01|cluster-a"]; got != (workflowKey{workflowID: "wf-a", runID: "run-a"}) {
			t.Fatalf("resolved workflow = %+v, want tenant A workflow", got)
		}
	})

	t.Run("default tenant accepts legacy workflows and ignores non-default tenant workflows", func(t *testing.T) {
		tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
		mc := &mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				if strings.Contains(req.Query, core.SearchAttributeTenantUUID) {
					t.Fatalf("default tenant query %q should not require TenantUUID", req.Query)
				}
				return &workflowservice.ListWorkflowExecutionsResponse{
					Executions: []*workflowpb.WorkflowExecutionInfo{
						withWorkflowTenant(makeBreakfixWorkflowExecution("wf-b", "run-b", "node01", "cluster-a"), tenantB.String()),
						makeBreakfixWorkflowExecution("wf-legacy", "run-legacy", "node01", "cluster-a"),
					},
				}, nil
			},
		}
		seen := map[string]workflowKey{}
		nodes := []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}}
		if err := queryTemporalForHostnames(t.Context(), mc, nodes, seen, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry")); err != nil {
			t.Fatalf("queryTemporalForHostnames returned error: %v", err)
		}
		if got := seen["node01|cluster-a"]; got != (workflowKey{workflowID: "wf-legacy", runID: "run-legacy"}) {
			t.Fatalf("resolved workflow = %+v, want legacy default workflow", got)
		}
	})

	for _, tc := range []struct {
		name       string
		executions []*workflowpb.WorkflowExecutionInfo
		nodes      []resolveNodeIdentifier
		wantKeys   []string
	}{
		{
			name:       "non breakfix script workflow is ignored",
			executions: []*workflowpb.WorkflowExecutionInfo{makeNonBreakfixWorkflowExecution("wf-1", "run-1", "node01", "cluster-a")},
			nodes:      []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}},
		},
		{
			name:       "same breakfix script helper workflow is ignored",
			executions: []*workflowpb.WorkflowExecutionInfo{makeBreakfixScriptHelperWorkflowExecution("wf-1", "run-1", "node01", "cluster-a")},
			nodes:      []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}},
		},
		{
			name:       "seed stub workflow is ignored by hostname fallback",
			executions: []*workflowpb.WorkflowExecutionInfo{makeSeedStubBreakfixWorkflowExecution("wf-1", "run-1", "node01", "cluster-a")},
			nodes:      []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}},
		},
		{
			name:       "single requested cluster can use clusterless execution",
			executions: []*workflowpb.WorkflowExecutionInfo{makeBreakfixWorkflowExecution("wf-1", "run-1", "node01", "")},
			nodes:      []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}},
			wantKeys:   []string{"node01|cluster-a"},
		},
		{
			name:       "clusterless execution is ignored for multi-cluster hostnames",
			executions: []*workflowpb.WorkflowExecutionInfo{makeBreakfixWorkflowExecution("wf-1", "run-1", "node01", "")},
			nodes: []resolveNodeIdentifier{
				{NodeID: "node01", ClusterID: "cluster-a"},
				{NodeID: "node01", ClusterID: "cluster-b"},
			},
		},
		{
			name: "duplicate eligible hits are treated as ambiguous",
			executions: []*workflowpb.WorkflowExecutionInfo{
				makeBreakfixWorkflowExecution("wf-1", "run-1", "node01", "cluster-a"),
				makeBreakfixWorkflowExecution("wf-2", "run-2", "node01", "cluster-a"),
			},
			nodes: []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc := &mockTemporalClient{
				ListWorkflowFunc: func(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
					return &workflowservice.ListWorkflowExecutionsResponse{Executions: tc.executions}, nil
				},
			}
			seen := map[string]workflowKey{}
			if err := queryTemporalForHostnames(t.Context(), mc, tc.nodes, seen, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry")); err != nil {
				t.Fatalf("queryTemporalForHostnames returned error: %v", err)
			}

			if len(seen) != len(tc.wantKeys) {
				t.Fatalf("resolved keys = %v, want %v", seen, tc.wantKeys)
			}
			for _, wantKey := range tc.wantKeys {
				if _, ok := seen[wantKey]; !ok {
					t.Fatalf("missing resolved key %q from %v", wantKey, seen)
				}
			}
		})
	}

	t.Run("pagination", func(t *testing.T) {
		callCount := 0
		mc := &mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				callCount++
				if !strings.Contains(req.Query, fmt.Sprintf("WorkflowType = %s", temporalQueryLiteral(core.ScriptWorkflowName))) {
					t.Fatalf("query %q does not filter by workflow type", req.Query)
				}
				if strings.Contains(req.Query, slurmseed.StubBreakfixWorkflowName) {
					t.Fatalf("query %q should not include seed stub workflow type", req.Query)
				}
				if !strings.Contains(req.Query, "ExecutionStatus = "+temporalQueryLiteral("Running")) {
					t.Fatalf("query %q does not filter by running status", req.Query)
				}
				if !strings.Contains(req.Query, "Hostname = "+temporalQueryLiteral("node01")) || !strings.Contains(req.Query, "Hostname = "+temporalQueryLiteral("node02")) {
					t.Fatalf("query %q does not include requested hostnames", req.Query)
				}
				if len(req.NextPageToken) == 0 {
					return &workflowservice.ListWorkflowExecutionsResponse{
						Executions:    []*workflowpb.WorkflowExecutionInfo{makeBreakfixWorkflowExecution("wf-1", "run-1", "node01", "cluster-a")},
						NextPageToken: []byte("page2"),
					}, nil
				}
				return &workflowservice.ListWorkflowExecutionsResponse{
					Executions: []*workflowpb.WorkflowExecutionInfo{makeBreakfixWorkflowExecution("wf-2", "run-2", "node02", "cluster-a")},
				}, nil
			},
		}
		seen := map[string]workflowKey{}
		nodes := []resolveNodeIdentifier{
			{NodeID: "node01", ClusterID: "cluster-a"},
			{NodeID: "node02", ClusterID: "cluster-a"},
		}
		if err := queryTemporalForHostnames(t.Context(), mc, nodes, seen, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry")); err != nil {
			t.Fatalf("queryTemporalForHostnames returned error: %v", err)
		}

		if callCount != 2 {
			t.Fatalf("expected 2 ListWorkflow calls (pagination), got %d", callCount)
		}
		if _, ok := seen["node01|cluster-a"]; !ok {
			t.Fatal("expected node01 from page 1")
		}
		if _, ok := seen["node02|cluster-a"]; !ok {
			t.Fatal("expected node02 from page 2")
		}
	})

	t.Run("error mid-batch returns error", func(t *testing.T) {
		mc := &mockTemporalClient{
			ListWorkflowFunc: func(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				return nil, fmt.Errorf("temporal unavailable")
			},
		}
		seen := map[string]workflowKey{}
		nodes := []resolveNodeIdentifier{{NodeID: "node01", ClusterID: "cluster-a"}}
		err := queryTemporalForHostnames(t.Context(), mc, nodes, seen, testOnDrainScriptWorkflows("break_fix.star/break_fix_entry"))

		if err == nil {
			t.Fatal("expected error")
		}
		if len(seen) != 0 {
			t.Fatal("expected no results on error")
		}
	})
}
