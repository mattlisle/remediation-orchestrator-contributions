// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ratelimiter"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

func TestWaitForNodeStateTimeoutCallback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		retry     bool
		wantCalls int32
		wantErr   string
	}{
		{name: "true retries", retry: true, wantCalls: 2},
		{name: "false stops", retry: false, wantCalls: 1, wantErr: `timeout waiting for node "node-1" to reach a desired state`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			var calls atomic.Int32
			checkState := func(ctx context.Context, args checkNodeHasReachedStateArgs) (*checkNodeHasReachedStateResult, error) {
				if calls.Add(1) == 1 {
					return nil, errors.New("node has not reached the desired state")
				}
				return &checkNodeHasReachedStateResult{}, nil
			}
			env.RegisterActivityWithOptions(checkState, activity.RegisterOptions{Name: "slurm/test_check_node_has_reached_state"})
			sm := &Module{
				checkNodeHasReachedStateFn: temporalutil.NewExecuteActivityFunc(
					"slurm",
					"test_check_node_has_reached_state",
					checkState,
					temporalutil.Timeout{StartToClose: time.Minute, ScheduleToClose: 24 * time.Hour},
					// Longer than the 30m timeout so the callback runs before the same activity retries, and short enough that the retry lands in the next wait.
					temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{InitialInterval: 45 * time.Minute, MaximumInterval: 45 * time.Minute}),
				),
			}

			thread := &starlark.Thread{Name: "wait_for_node_state timeout test"}
			globals, err := starlark.ExecFileOptions(&syntax.FileOptions{}, thread, "test.star", fmt.Sprintf(`
def retry(node_id):
    return node_id == "node-1" and %s
`, map[bool]string{true: "True", false: "False"}[tc.retry]), nil)
			if err != nil {
				t.Fatalf("failed to create retry function: %v", err)
			}
			retryTimeoutFn, ok := globals["retry"].(*starlark.Function)
			if !ok {
				t.Fatalf("retry has type %T, want *starlark.Function", globals["retry"])
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				return sm.waitForNodeState(ctx, "node-1", []string{"IDLE"}, []string{"NOT_RESPONDING"}, "30m", retryTimeoutFn, thread)
			})

			err = env.GetWorkflowError()
			if tc.wantErr == "" && err != nil {
				t.Fatalf("workflow returned error: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("workflow error = %v, want containing %q", err, tc.wantErr)
			}
			if got := calls.Load(); got != tc.wantCalls {
				t.Fatalf("check state activity calls = %d, want %d", got, tc.wantCalls)
			}
		})
	}
}

func TestClassifyRetryableScontrolError(t *testing.T) {
	tests := []struct {
		name string
		res  *command.ExecuteCommandResult
		want bool
	}{
		{
			name: "zero bytes error with exact message",
			res: &command.ExecuteCommandResult{
				ExitCode: 1,
				Stderr:   "error: Zero bytes were transmitted",
			},
			want: true,
		},
		{
			name: "zero bytes error with exact message and exit code 2",
			res: &command.ExecuteCommandResult{
				ExitCode: 2,
				Stderr:   "error: Zero bytes were transmitted",
			},
			want: true,
		},
		{
			name: "zero bytes error with different case",
			res: &command.ExecuteCommandResult{
				ExitCode: 1,
				Stderr:   "Error: ZERO BYTES WERE TRANSMITTED",
			},
			want: true,
		},
		{
			name: "zero bytes error with additional text",
			res: &command.ExecuteCommandResult{
				ExitCode: 1,
				Stderr:   "some prefix error: Zero bytes were transmitted and some suffix",
			},
			want: true,
		},
		{
			name: "socket timeout error",
			res: &command.ExecuteCommandResult{
				ExitCode: 1,
				Stderr:   "error: Socket timed out on send/recv operation",
			},
			want: true,
		},
		{
			name: "backup controller in standby error",
			res: &command.ExecuteCommandResult{
				ExitCode: 1,
				Stderr:   "Slurm backup controller in standby mode",
			},
			want: true,
		},
		{
			name: "connection reset by peer error",
			res: &command.ExecuteCommandResult{
				ExitCode: 1,
				Stderr:   "Connection reset by peer",
			},
			want: true,
		},
		{
			name: "not a zero bytes error",
			res: &command.ExecuteCommandResult{
				ExitCode: 1,
				Stderr:   "some other error message",
			},
			want: false,
		},
		{
			name: "success result",
			res: &command.ExecuteCommandResult{
				ExitCode: 0,
				Stdout:   "success",
			},
			want: false,
		},
		{
			name: "zero bytes text but exit code 0",
			res: &command.ExecuteCommandResult{
				ExitCode: 0,
				Stderr:   "Zero bytes were transmitted",
			},
			want: false,
		},
		{
			name: "empty result",
			res:  &command.ExecuteCommandResult{},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("legacy_version", func(t *testing.T) {
				_, got := classifyRetryableScontrolError(tt.res, workflow.DefaultVersion)
				want := tt.want
				if !strings.Contains(strings.ToLower(tt.res.Stderr), "zero bytes were transmitted") {
					want = false
				}
				assert.Equal(t, want, got)
			})

			t.Run("new_version", func(t *testing.T) {
				_, got := classifyRetryableScontrolError(tt.res, workflow.Version(1))
				assert.Equal(t, tt.want, got)
			})
		})
	}
}

func TestCallScontrol(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	tests := []struct {
		name          string
		scontrolCmd   string
		scontrolArgs  []string
		retryConfig   scontrolRetryConfig
		mockResponses []*command.ExecuteCommandResult
		mockErrors    []error
		wantErr       bool
		wantErrSubstr string
		wantRetries   int
		wantDelays    []time.Duration // expected workflow.Sleep durations (base*2^attempt capped at max); nil = skip
		useSudo       bool
	}{
		{
			name:         "successful command execution with useSudo false",
			scontrolCmd:  "update",
			scontrolArgs: []string{"state=DRAIN", "nodename=node1"},
			mockResponses: []*command.ExecuteCommandResult{
				{
					ExitCode: 0,
					Stdout:   "success",
				},
			},
			mockErrors:  []error{nil},
			wantErr:     false,
			wantRetries: 0,
		},
		{
			name:         "successful command execution with useSudo true",
			scontrolCmd:  "update",
			scontrolArgs: []string{"state=DRAIN", "nodename=node1"},
			mockResponses: []*command.ExecuteCommandResult{
				{
					ExitCode: 0,
					Stdout:   "success",
				},
			},
			mockErrors:  []error{nil},
			wantErr:     false,
			wantRetries: 0,
			useSudo:     true,
		},
		{
			name:         "non-retryable error",
			scontrolCmd:  "update",
			scontrolArgs: []string{"state=DRAIN", "nodename=node1"},
			mockResponses: []*command.ExecuteCommandResult{
				{
					ExitCode: 1,
					Stderr:   "invalid node state",
				},
			},
			mockErrors:  []error{nil},
			wantErr:     false,
			wantRetries: 0,
		},
		{
			name:         "retries on zero bytes error then succeeds",
			scontrolCmd:  "update",
			scontrolArgs: []string{"state=DRAIN", "nodename=node1"},
			mockResponses: []*command.ExecuteCommandResult{
				{
					ExitCode: 1,
					Stderr:   "error: Zero bytes were transmitted",
				},
				{
					ExitCode: 0,
					Stdout:   "success",
				},
			},
			mockErrors:  []error{nil, nil},
			wantErr:     false,
			wantRetries: 1,
			wantDelays:  []time.Duration{10 * time.Second},
		},
		{
			name:         "exceeds max retries",
			scontrolCmd:  "update",
			scontrolArgs: []string{"state=DRAIN", "nodename=node1"},
			mockResponses: []*command.ExecuteCommandResult{
				{ExitCode: 1, Stderr: "error: Zero bytes were transmitted"},
				{ExitCode: 1, Stderr: "error: Zero bytes were transmitted"},
				{ExitCode: 1, Stderr: "error: Zero bytes were transmitted"},
				{ExitCode: 1, Stderr: "error: Zero bytes were transmitted"},
				{ExitCode: 1, Stderr: "error: Zero bytes were transmitted"},
			},
			mockErrors:    []error{nil, nil, nil, nil, nil},
			wantErr:       true,
			wantErrSubstr: "exceeded 5 retries",
			wantRetries:   4,
			wantDelays:    []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute},
		},
		{
			name:         "partial config - only maxRetries set",
			scontrolCmd:  "ping",
			scontrolArgs: []string{},
			retryConfig: scontrolRetryConfig{
				maxRetries: 2,
			},
			mockResponses: []*command.ExecuteCommandResult{
				{
					ExitCode: 1,
					Stdout:   "",
					Stderr:   "error: Zero bytes were transmitted",
				},
				{
					ExitCode: 1,
					Stdout:   "",
					Stderr:   "error: Zero bytes were transmitted",
				},
			},
			mockErrors:    []error{nil, nil},
			wantErr:       true,
			wantErrSubstr: "exceeded 2 retries",
			wantRetries:   1,
			wantDelays:    []time.Duration{10 * time.Second},
		},
		{
			name:         "partial config - only baseRetryDelay, maxRetryDelay set",
			scontrolCmd:  "ping",
			scontrolArgs: []string{},
			retryConfig: scontrolRetryConfig{
				baseRetryDelay: 3 * time.Second,
				maxRetryDelay:  5 * time.Second,
			},
			mockResponses: []*command.ExecuteCommandResult{
				{ExitCode: 1, Stderr: "error: Zero bytes were transmitted"},
				{ExitCode: 1, Stderr: "error: Zero bytes were transmitted"},
				{
					ExitCode: 0,
					Stdout:   "Slurmctld(primary/backup/controller) at node01 are UP",
					Stderr:   "",
				},
			},
			mockErrors:  []error{nil, nil, nil},
			wantErr:     false,
			wantRetries: 2,
			wantDelays:  []time.Duration{3 * time.Second, 5 * time.Second},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			var sleepDurations []time.Duration
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) {
				sleepDurations = append(sleepDurations, d)
			})

			// Setup test data
			nodeID := "test-node"
			availableNode := &noderegistry.DatacenterNode{
				DatacenterNodeID: nodeID,
				Hostname:         "test-node-hostname",
			}

			// Create mapping for mock responses
			mapping := make(map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse)
			commandName := "$(which scontrol)"
			args := append([]string{tt.scontrolCmd}, tt.scontrolArgs...)
			if tt.useSudo {
				commandName = "sudo"
				args = append([]string{"$(which scontrol)", tt.scontrolCmd}, tt.scontrolArgs...)
			}

			// Create sequence of responses for this command
			mockArgs := commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: commandName,
				Args:    args,
			})

			responses := make([]*commandtest.MockCommandResponse, len(tt.mockResponses))
			for i := range tt.mockResponses {
				responses[i] = &commandtest.MockCommandResponse{
					Result: tt.mockResponses[i],
					Error:  tt.mockErrors[i],
				}
			}
			mapping[mockArgs] = responses

			mockExecutor := commandtest.NewSequentialMockCommandExecutor(mapping)

			module := &Module{
				command: mockExecutor,
				useSudo: tt.useSudo,
			}

			// Execute the workflow
			env.ExecuteWorkflow(func(ctx workflow.Context) (*command.ExecuteCommandResult, error) {
				return module.callScontrol(ctx, availableNode, tt.retryConfig, append([]string{tt.scontrolCmd}, tt.scontrolArgs...)...)
			})

			// Get the result and error
			var result *command.ExecuteCommandResult
			err := env.GetWorkflowResult(&result)

			// Verify error conditions
			if tt.wantErr {
				assert.Error(t, err)
				if tt.wantErrSubstr != "" {
					assert.Contains(t, err.Error(), tt.wantErrSubstr)
				}
			} else {
				assert.NoError(t, err)
				assert.Greater(t, len(tt.mockResponses), 0)
				// Fall back to checking against last mock response
				lastResponse := tt.mockResponses[len(tt.mockResponses)-1]
				assert.NotNil(t, lastResponse)
				assert.Equal(t, lastResponse.ExitCode, result.ExitCode)
				assert.Equal(t, lastResponse.Stdout, result.Stdout)
				assert.Equal(t, lastResponse.Stderr, result.Stderr)
			}

			// Verify retry count by checking actual number of command executions
			expectedCalls := tt.wantRetries + 1
			assert.Equal(t, expectedCalls, mockExecutor.GetExecuteCommandCallCount(), "unexpected number of command executions")

			if tt.wantDelays != nil {
				assert.Equal(t, tt.wantDelays, sleepDurations, "workflow.Sleep should have been called with these backoff durations")
			}
		})
	}
}

func TestRemoveAllAndAddNewReservationBatch(t *testing.T) {
	type calls struct {
		markNodesAsStaleArgs *markNodesAsStaleArgs
		getNodesArgs         []getNodesWithPaginationArgs
	}

	makeNodes := func(count int) ([]string, []*Node) {
		nodeIDs := make([]string, 0, count)
		nodes := make([]*Node, 0, count)
		for i := 1; i <= count; i++ {
			nodeID := fmt.Sprintf("node%03d", i)
			nodeIDs = append(nodeIDs, nodeID)
			nodes = append(nodes, &Node{
				ClusterID: "test-cluster",
				NodeID:    nodeID,
			})
		}
		return nodeIDs, nodes
	}

	setup := func(t *testing.T, nodes []*Node, markErr func(markNodesAsStaleArgs) error, scontrolResponses map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse) (*testsuite.TestWorkflowEnvironment, *Module, *commandtest.MockCommandExecutor, *calls) {
		t.Helper()

		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		c := &calls{}
		scontrolNode := &noderegistry.DatacenterNode{
			ClusterID:        "test-cluster",
			DatacenterNodeID: "scontrol-node-id",
			Hostname:         "scontrol-node",
			Tags:             []string{"scontrol-host"},
			Sync: noderegistry.SyncInfo{
				Status: noderegistry.SyncStatusCurrent,
			},
		}

		mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "which",
				Args:    []string{"scontrol"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 0},
			},
		}
		for args, response := range scontrolResponses {
			mapping[args] = response
		}
		mockExecutor := commandtest.NewMockCommandExecutor(mapping)

		sm := &Module{
			clusterID:       "test-cluster",
			command:         mockExecutor,
			noderegistry:    &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{scontrolNode}},
			scontrolNodeTag: "scontrol-host",
			markNodesAsStaleFn: temporalutil.NewExecuteActivityFunc[markNodesAsStaleArgs, markNodesAsStaleResult](
				"slurm", "mark_nodes_as_stale", nil, temporalutil.DefaultFastTimeout),
			getNodesWithPaginationFn: temporalutil.NewExecuteActivityFunc[getNodesWithPaginationArgs, getNodesWithPaginationResult](
				"slurm", "get_nodes_with_pagination", nil, temporalutil.DefaultFastTimeout),
		}

		env.RegisterActivityWithOptions(
			func(_ context.Context, args markNodesAsStaleArgs) (*markNodesAsStaleResult, error) {
				c.markNodesAsStaleArgs = &args
				if markErr != nil {
					if err := markErr(args); err != nil {
						return nil, err
					}
				}
				return &markNodesAsStaleResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/mark_nodes_as_stale"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getNodesWithPaginationArgs) (*getNodesWithPaginationResult, error) {
				c.getNodesArgs = append(c.getNodesArgs, args)
				start := (args.Page - 1) * args.PageSize
				if start > len(nodes) {
					start = len(nodes)
				}
				end := start + args.PageSize
				if end > len(nodes) {
					end = len(nodes)
				}
				return &getNodesWithPaginationResult{
					Nodes: &PaginatedNodes{
						Nodes: nodes[start:end],
						Total: len(nodes),
					},
				}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_nodes_with_pagination"},
		)

		return env, sm, mockExecutor, c
	}

	nodeIDs := []string{"node-01", "node-02", "node-03"}
	nodes := []*Node{
		{
			ClusterID:            "test-cluster",
			NodeID:               "node-01",
			ActiveReservations:   []string{"old-a", "old-b"},
			InactiveReservations: []string{"old-c"},
		},
		{
			ClusterID:          "test-cluster",
			NodeID:             "node-02",
			ActiveReservations: []string{"old-a"},
		},
		{
			ClusterID:          "test-cluster",
			NodeID:             "node-03",
			ActiveReservations: []string{},
		},
	}

	t.Run("empty node list is no-op", func(t *testing.T) {
		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		mockExecutor := commandtest.NewMockCommandExecutor(nil)
		sm := &Module{command: mockExecutor}

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nil, "new-reservation", nil, false)
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("RemoveAllAndAddNewReservationBatch returned error: %v", err)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 0 {
			t.Fatalf("command call count = %d, want 0", got)
		}
	})

	t.Run("stale mark failure prevents reads and scontrol", func(t *testing.T) {
		env, sm, mockExecutor, c := setup(t, nodes, func(markNodesAsStaleArgs) error { return errors.New("stale write failed") }, nil)

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs, "new-reservation", nil, false)
		})

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("RemoveAllAndAddNewReservationBatch returned nil error, want stale failure")
		}
		if !strings.Contains(err.Error(), "stale write failed") {
			t.Fatalf("RemoveAllAndAddNewReservationBatch error = %q, want stale failure", err.Error())
		}
		if len(c.getNodesArgs) != 0 {
			t.Fatalf("get_nodes_with_pagination called after stale failure: %+v", c.getNodesArgs)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 0 {
			t.Fatalf("command call count = %d, want 0", got)
		}
	})

	t.Run("invalid reservation name is rejected before side effects", func(t *testing.T) {
		env, sm, mockExecutor, c := setup(t, nodes, nil, nil)

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs, "new reservation", nil, false)
		})

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("RemoveAllAndAddNewReservationBatch returned nil error, want invalid reservation name")
		}
		if !strings.Contains(err.Error(), "invalid reservation name") {
			t.Fatalf("RemoveAllAndAddNewReservationBatch error = %q, want invalid reservation name", err.Error())
		}
		if c.markNodesAsStaleArgs != nil {
			t.Fatalf("mark_nodes_as_stale called after invalid reservation name: %+v", c.markNodesAsStaleArgs)
		}
		if len(c.getNodesArgs) != 0 {
			t.Fatalf("get_nodes_with_pagination called after invalid reservation name: %+v", c.getNodesArgs)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 0 {
			t.Fatalf("command call count = %d, want 0", got)
		}
	})

	t.Run("groups removals and honors safe reservation filter", func(t *testing.T) {
		env, sm, mockExecutor, c := setup(t, nodes, nil, nil)

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs, "new-reservation", []string{"old-a", "old-c"}, false)
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("RemoveAllAndAddNewReservationBatch returned error: %v", err)
		}
		if c.markNodesAsStaleArgs == nil {
			t.Fatal("mark_nodes_as_stale was not called")
		}
		if !slices.Equal(c.markNodesAsStaleArgs.NodeIDs, nodeIDs) {
			t.Fatalf("stale node IDs = %v, want %v", c.markNodesAsStaleArgs.NodeIDs, nodeIDs)
		}
		if len(c.getNodesArgs) == 0 {
			t.Fatal("get_nodes_with_pagination was not called")
		}
		if !slices.Equal(c.getNodesArgs[0].ExactNodeIDsFilter, nodeIDs) {
			t.Fatalf("ExactNodeIDsFilter = %v, want %v", c.getNodesArgs[0].ExactNodeIDsFilter, nodeIDs)
		}
		for _, args := range [][]string{
			{"update", "reservation=old-a", "'nodes-=node-[01-02]'"},
			{"update", "reservation=old-c", "nodes-=node-01"},
			{"update", "reservation=new-reservation", "'nodes+=node-[01-03]'"},
		} {
			mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    args,
			})
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 4 {
			t.Fatalf("command call count = %d, want 4; safe_reservations_to_remove should leave old-b attached", got)
		}
	})

	t.Run("reads requested nodes across pages", func(t *testing.T) {
		manyNodeIDs, manyNodes := makeNodes(reservationBatchNodeReadPageSize + 1)
		env, sm, mockExecutor, c := setup(t, manyNodes, nil, nil)

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, manyNodeIDs, "new-reservation", nil, false)
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("RemoveAllAndAddNewReservationBatch returned error: %v", err)
		}
		if got, want := len(c.getNodesArgs), 2; got != want {
			t.Fatalf("get_nodes_with_pagination calls = %d, want %d", got, want)
		}
		if c.getNodesArgs[0].Page != 1 || c.getNodesArgs[1].Page != 2 {
			t.Fatalf("get_nodes_with_pagination pages = [%d, %d], want [1, 2]", c.getNodesArgs[0].Page, c.getNodesArgs[1].Page)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 2 {
			t.Fatalf("command call count = %d, want 2", got)
		}
	})

	t.Run("missing old reservation is non-fatal", func(t *testing.T) {
		invalidReservationResponse := &commandtest.MockCommandResponse{
			Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "reservation is invalid"},
		}
		env, sm, _, _ := setup(t, nodes[:2], nil, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "reservation=old-a", "'nodes-=node-[01-02]'"},
			}): invalidReservationResponse,
		})

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs[:2], "new-reservation", []string{"old-a"}, false)
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("RemoveAllAndAddNewReservationBatch returned error for missing old reservation: %v", err)
		}
	})

	t.Run("add failure restores successfully removed reservations", func(t *testing.T) {
		targetAddFailure := &commandtest.MockCommandResponse{
			Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "target reservation rejected nodes"},
		}
		env, sm, mockExecutor, _ := setup(t, nodes, nil, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "reservation=new-reservation", "'nodes+=node-[01-03]'"},
			}): targetAddFailure,
		})

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs, "new-reservation", []string{"old-a", "old-c"}, false)
		})

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("RemoveAllAndAddNewReservationBatch returned nil error, want add failure")
		}
		if !strings.Contains(err.Error(), "target reservation rejected nodes") {
			t.Fatalf("RemoveAllAndAddNewReservationBatch error = %q, want add failure", err.Error())
		}
		for _, args := range [][]string{
			{"update", "reservation=old-a", "'nodes+=node-[01-02]'"},
			{"update", "reservation=old-c", "nodes+=node-01"},
		} {
			mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    args,
			})
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 6 {
			t.Fatalf("command call count = %d, want 6 (which, two removals, failed add, two restores)", got)
		}
	})

	t.Run("restore continues after one restore failure", func(t *testing.T) {
		targetAddFailure := &commandtest.MockCommandResponse{
			Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "target reservation rejected nodes"},
		}
		oldCRestoreFailure := &commandtest.MockCommandResponse{
			Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "old-c restore rejected nodes"},
		}
		env, sm, mockExecutor, _ := setup(t, nodes, nil, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "reservation=new-reservation", "'nodes+=node-[01-03]'"},
			}): targetAddFailure,
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "reservation=old-c", "nodes+=node-01"},
			}): oldCRestoreFailure,
		})

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs, "new-reservation", []string{"old-a", "old-c"}, false)
		})

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("RemoveAllAndAddNewReservationBatch returned nil error, want add and restore failure")
		}
		for _, want := range []string{
			"target reservation rejected nodes",
			"old-c restore rejected nodes",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("RemoveAllAndAddNewReservationBatch error = %q, want %q", err.Error(), want)
			}
		}
		mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
			NodeID:  "scontrol-node-id",
			Command: "$(which scontrol)",
			Args:    []string{"update", "reservation=old-a", "'nodes+=node-[01-02]'"},
		})
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 6 {
			t.Fatalf("command call count = %d, want 6 (which, two removals, failed add, failed restore, successful restore)", got)
		}
	})

	t.Run("later remove failure restores earlier successful removals", func(t *testing.T) {
		oldCRemoveFailure := &commandtest.MockCommandResponse{
			Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "old-c rejected removal"},
		}
		env, sm, mockExecutor, _ := setup(t, nodes[:2], nil, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "reservation=old-c", "nodes-=node-01"},
			}): oldCRemoveFailure,
		})

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs[:2], "new-reservation", []string{"old-a", "old-c"}, false)
		})

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("RemoveAllAndAddNewReservationBatch returned nil error, want remove failure")
		}
		if !strings.Contains(err.Error(), "old-c rejected removal") {
			t.Fatalf("RemoveAllAndAddNewReservationBatch error = %q, want old-c remove failure", err.Error())
		}
		mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
			NodeID:  "scontrol-node-id",
			Command: "$(which scontrol)",
			Args:    []string{"update", "reservation=old-a", "'nodes+=node-[01-02]'"},
		})
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 4 {
			t.Fatalf("command call count = %d, want 4 (which, successful remove, failed remove, restore)", got)
		}
	})

	t.Run("stale mark failure after a removal still restores it", func(t *testing.T) {
		pairMarks := 0
		env, sm, mockExecutor, _ := setup(t, nodes[:2], func(args markNodesAsStaleArgs) error {
			if !slices.Equal(args.NodeIDs, nodeIDs[:2]) {
				return nil
			}
			// The first mark of the pair comes before any update, the second follows the old-a removal.
			if pairMarks++; pairMarks > 1 {
				return errors.New("stale write failed")
			}
			return nil
		}, nil)

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs[:2], "new-reservation", []string{"old-a", "old-c"}, false)
		})

		err := env.GetWorkflowError()
		if err == nil || !strings.Contains(err.Error(), "stale write failed") {
			t.Fatalf("RemoveAllAndAddNewReservationBatch error = %v, want stale failure", err)
		}
		mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
			NodeID:  "scontrol-node-id",
			Command: "$(which scontrol)",
			Args:    []string{"update", "reservation=old-a", "'nodes+=node-[01-02]'"},
		})
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 3 {
			t.Fatalf("command call count = %d, want 3 (which, landed remove, restore)", got)
		}
	})

	t.Run("strip without add issues only the removals", func(t *testing.T) {
		env, sm, mockExecutor, _ := setup(t, nodes, nil, nil)

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveNodesFromAllReservationsBatch(ctx, nodeIDs, []string{"old-a", "old-c"}, false)
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("RemoveNodesFromAllReservationsBatch returned error: %v", err)
		}
		for _, args := range [][]string{
			{"update", "reservation=old-a", "'nodes-=node-[01-02]'"},
			{"update", "reservation=old-c", "nodes-=node-01"},
		} {
			mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    args,
			})
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 3 {
			t.Fatalf("command call count = %d, want 3 (which, two removals, no add)", got)
		}
	})

	t.Run("strip later failure restores earlier successful removals", func(t *testing.T) {
		oldCRemoveFailure := &commandtest.MockCommandResponse{
			Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "old-c rejected removal"},
		}
		env, sm, mockExecutor, _ := setup(t, nodes[:2], nil, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "reservation=old-c", "nodes-=node-01"},
			}): oldCRemoveFailure,
		})

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveNodesFromAllReservationsBatch(ctx, nodeIDs[:2], []string{"old-a", "old-c"}, false)
		})

		err := env.GetWorkflowError()
		if err == nil {
			t.Fatal("RemoveNodesFromAllReservationsBatch returned nil error, want remove failure")
		}
		if !strings.Contains(err.Error(), "old-c rejected removal") {
			t.Fatalf("RemoveNodesFromAllReservationsBatch error = %q, want old-c remove failure", err.Error())
		}
		mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
			NodeID:  "scontrol-node-id",
			Command: "$(which scontrol)",
			Args:    []string{"update", "reservation=old-a", "'nodes+=node-[01-02]'"},
		})
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 4 {
			t.Fatalf("command call count = %d, want 4 (which, successful remove, failed remove, restore)", got)
		}
	})

	t.Run("strip with an empty node list is a no-op", func(t *testing.T) {
		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		mockExecutor := commandtest.NewMockCommandExecutor(nil)
		sm := &Module{command: mockExecutor}

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveNodesFromAllReservationsBatch(ctx, nil, nil, false)
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("RemoveNodesFromAllReservationsBatch returned error: %v", err)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 0 {
			t.Fatalf("command call count = %d, want 0", got)
		}
	})

	t.Run("stale mark failure after the target add keeps the move", func(t *testing.T) {
		fullMarks := 0
		env, sm, mockExecutor, _ := setup(t, nodes, func(args markNodesAsStaleArgs) error {
			if !slices.Equal(args.NodeIDs, nodeIDs) {
				return nil
			}
			// The first mark of the whole cohort comes before any update.
			if fullMarks++; fullMarks > 1 {
				return errors.New("stale write failed")
			}
			return nil
		}, nil)

		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			return sm.RemoveAllAndAddNewReservationBatch(ctx, nodeIDs, "new-reservation", []string{"old-a", "old-c"}, false)
		})

		err := env.GetWorkflowError()
		if err == nil || !strings.Contains(err.Error(), "stale write failed") {
			t.Fatalf("RemoveAllAndAddNewReservationBatch error = %v, want stale failure", err)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 4 {
			t.Fatalf("command call count = %d, want 4 (which, two removals, landed add) with no restore", got)
		}
	})
}

func TestBulkSetSlurmState(t *testing.T) {
	type calls struct {
		markNodesAsStaleArgs *markNodesAsStaleArgs
		staleMarkNodeIDs     [][]string
	}

	nodeIDs := []string{"nvl72d001-T01", "nvl72d001-T02", "nvl72d001-T03"}
	defaultReadBackNodes := []*Node{
		{NodeID: "nvl72d001-T01", ScontrolState: []string{"IDLE"}},
		{NodeID: "nvl72d001-T02", ScontrolState: []string{"IDLE"}},
		{NodeID: "nvl72d001-T03", ScontrolState: []string{"IDLE"}},
	}

	setup := func(t *testing.T, scontrolResponses map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse, readBackNodes []*Node) (*testsuite.TestWorkflowEnvironment, *Module, *commandtest.MockCommandExecutor, *calls) {
		t.Helper()
		if readBackNodes == nil {
			readBackNodes = defaultReadBackNodes
		}

		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		c := &calls{}
		scontrolNode := &noderegistry.DatacenterNode{
			ClusterID:        "test-cluster",
			DatacenterNodeID: "scontrol-node-id",
			Hostname:         "scontrol-node",
			Tags:             []string{"scontrol-host"},
			Sync: noderegistry.SyncInfo{
				Status: noderegistry.SyncStatusCurrent,
			},
		}

		mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "which",
				Args:    []string{"scontrol"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 0},
			},
		}
		for args, response := range scontrolResponses {
			mapping[args] = response
		}
		mockExecutor := commandtest.NewMockCommandExecutor(mapping)

		sm := &Module{
			clusterID:       "test-cluster",
			command:         mockExecutor,
			noderegistry:    &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{scontrolNode}},
			scontrolNodeTag: "scontrol-host",
			resolveScontrolHostFn: func(_ workflow.Context, node *noderegistry.DatacenterNode) (string, error) {
				return node.Hostname, nil
			},
			markNodesAsStaleFn: temporalutil.NewExecuteActivityFunc[markNodesAsStaleArgs, markNodesAsStaleResult](
				"slurm", "mark_nodes_as_stale", nil, temporalutil.DefaultFastTimeout),
			readNodeStatesDirectFn: temporalutil.NewExecuteActivityFunc[readNodeStatesDirectArgs, readNodeStatesDirectResult](
				"slurm", "read_node_states_direct", nil, temporalutil.DefaultFastTimeout),
			getNodesWithPaginationFn: temporalutil.NewExecuteActivityFunc[getNodesWithPaginationArgs, getNodesWithPaginationResult](
				"slurm", "get_nodes_with_pagination", nil, temporalutil.DefaultFastTimeout),
			getLastUpdateTimeFn: temporalutil.NewExecuteActivityFunc[getLastUpdateTimeArgs, getLastUpdateTimeResult](
				"slurm", "get_last_update_time", nil, temporalutil.DefaultFastTimeout),
			pollUntilLastUpdateAfterFn: temporalutil.NewExecuteActivityFunc[checkIfLastUpdateAfterArgs, checkIfLastUpdateAfterResult](
				"slurm", "poll_until_last_update_after", nil, temporalutil.DefaultFastTimeout),
		}

		env.RegisterActivityWithOptions(
			func(_ context.Context, args markNodesAsStaleArgs) (*markNodesAsStaleResult, error) {
				c.markNodesAsStaleArgs = &args
				c.staleMarkNodeIDs = append(c.staleMarkNodeIDs, args.NodeIDs)
				return &markNodesAsStaleResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/mark_nodes_as_stale"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ readNodeStatesDirectArgs) (*readNodeStatesDirectResult, error) {
				res := &readNodeStatesDirectResult{Nodes: map[string]nodeStateReadback{}}
				for _, node := range readBackNodes {
					res.Nodes[node.NodeID] = nodeStateReadback{States: node.ScontrolState, Reason: node.Reason}
				}
				return res, nil
			},
			activity.RegisterOptions{Name: "slurm/read_node_states_direct"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getNodesWithPaginationArgs) (*getNodesWithPaginationResult, error) {
				return &getNodesWithPaginationResult{
					Nodes: &PaginatedNodes{Nodes: readBackNodes, Total: len(readBackNodes)},
				}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_nodes_with_pagination"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getLastUpdateTimeArgs) (*getLastUpdateTimeResult, error) {
				return &getLastUpdateTimeResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_last_update_time"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ checkIfLastUpdateAfterArgs) (*checkIfLastUpdateAfterResult, error) {
				return &checkIfLastUpdateAfterResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/poll_until_last_update_after"},
		)

		return env, sm, mockExecutor, c
	}

	t.Run("empty node list is no-op", func(t *testing.T) {
		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		mockExecutor := commandtest.NewMockCommandExecutor(nil)
		sm := &Module{command: mockExecutor}

		var result *BulkSetSlurmStateResult
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			result, err = sm.BulkSetSlurmState(ctx, nil, "RESUME", false)
			return err
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("BulkSetSlurmState returned error: %v", err)
		}
		if result == nil {
			t.Fatal("BulkSetSlurmState returned nil result")
		}
		if result.Status != "success" {
			t.Fatalf("result status = %q, want success", result.Status)
		}
		if result.Summary.Total != 0 || result.Summary.Succeeded != 0 || result.Summary.Failed != 0 {
			t.Fatalf("result summary = %+v, want 0 total/succeeded/failed", result.Summary)
		}
		if len(result.Results) != 0 {
			t.Fatalf("result count = %d, want 0", len(result.Results))
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 0 {
			t.Fatalf("command call count = %d, want 0", got)
		}
	})

	t.Run("sets state for the whole cohort in one scontrol call", func(t *testing.T) {
		env, sm, mockExecutor, c := setup(t, nil, nil)

		var result *BulkSetSlurmStateResult
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			result, err = sm.BulkSetSlurmState(ctx, nodeIDs, "RESUME", false)
			return err
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("BulkSetSlurmState returned error: %v", err)
		}
		if result == nil {
			t.Fatal("BulkSetSlurmState returned nil result")
		}
		if result.Status != "success" {
			t.Fatalf("result status = %q, want success", result.Status)
		}
		if result.Summary.Total != 3 || result.Summary.Succeeded != 3 || result.Summary.Failed != 0 {
			t.Fatalf("result summary = %+v, want 3 total, 3 succeeded, 0 failed", result.Summary)
		}
		if len(result.Results) != 3 {
			t.Fatalf("result count = %d, want 3", len(result.Results))
		}
		for _, nodeResult := range result.Results {
			if !nodeResult.Success {
				t.Fatalf("node result %+v, want success", nodeResult)
			}
			if nodeResult.PreviousState != "IDLE" || nodeResult.CurrentState != "IDLE" {
				t.Fatalf("node result %+v, want IDLE before and after", nodeResult)
			}
		}
		if c.markNodesAsStaleArgs == nil {
			t.Fatal("mark_nodes_as_stale was not called")
		}
		if !slices.Equal(c.markNodesAsStaleArgs.NodeIDs, nodeIDs) {
			t.Fatalf("stale node IDs = %v, want %v", c.markNodesAsStaleArgs.NodeIDs, nodeIDs)
		}
		mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
			NodeID:  "scontrol-node-id",
			Command: "$(which scontrol)",
			Args:    []string{"update", "state=RESUME", "'nodename=nvl72d001-T[01-03]'"},
		})
		// which + one update: the cohort must not fan out per node; readbacks are a separate
		// activity, not command-executor calls.
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 2 {
			t.Fatalf("command call count = %d, want 2 (which, one batched update)", got)
		}
	})

	t.Run("non-zero exit returns failed node results", func(t *testing.T) {
		env, sm, mockExecutor, _ := setup(t, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "state=RESUME", "'nodename=nvl72d001-T[01-03]'"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "Invalid node state specified"},
			},
		}, []*Node{
			{NodeID: "nvl72d001-T01", ScontrolState: []string{"DOWN", "DRAIN"}},
			{NodeID: "nvl72d001-T02", ScontrolState: []string{"DOWN", "DRAIN"}},
			{NodeID: "nvl72d001-T03", ScontrolState: []string{"DOWN", "DRAIN"}},
		})

		var result *BulkSetSlurmStateResult
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			result, err = sm.BulkSetSlurmState(ctx, nodeIDs, "RESUME", false)
			return err
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("BulkSetSlurmState returned error: %v", err)
		}
		if result == nil {
			t.Fatal("BulkSetSlurmState returned nil result")
		}
		if result.Status != "failed" {
			t.Fatalf("result status = %q, want failed", result.Status)
		}
		if result.Summary.Total != 3 || result.Summary.Succeeded != 0 || result.Summary.Failed != 3 {
			t.Fatalf("result summary = %+v, want 3 total, 0 succeeded, 3 failed", result.Summary)
		}
		for _, nodeResult := range result.Results {
			if nodeResult.Success {
				t.Fatalf("node result %+v, want failure", nodeResult)
			}
			if nodeResult.CurrentState != "DOWN+DRAIN" {
				t.Fatalf("node result current_state = %q, want DOWN+DRAIN", nodeResult.CurrentState)
			}
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 2 {
			t.Fatalf("command call count = %d, want 2 (which, bulk update)", got)
		}
	})

	// Slurm rejects RESUME on a node that is already resumed, so a cohort that reached its
	// intended state must not be reported as a failure. Mirrors SetSlurmState.
	t.Run("already-resumed cohort is not an error", func(t *testing.T) {
		env, sm, mockExecutor, _ := setup(t, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "state=RESUME", "'nodename=nvl72d001-T[01-03]'"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "Invalid node state specified"},
			},
		}, []*Node{
			{NodeID: "nvl72d001-T01", ScontrolState: []string{"IDLE"}},
			{NodeID: "nvl72d001-T02", ScontrolState: []string{"ALLOCATED"}},
			{NodeID: "nvl72d001-T03", ScontrolState: []string{"IDLE"}},
		})

		var result *BulkSetSlurmStateResult
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			result, err = sm.BulkSetSlurmState(ctx, nodeIDs, "RESUME", false)
			return err
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("BulkSetSlurmState returned %v, want nil when every node is already resumed", err)
		}
		if result == nil {
			t.Fatal("BulkSetSlurmState returned nil result")
		}
		if result.Status != "success" {
			t.Fatalf("result status = %q, want success", result.Status)
		}
		if result.Summary.Total != 3 || result.Summary.Succeeded != 3 || result.Summary.Failed != 0 {
			t.Fatalf("result summary = %+v, want 3 total, 3 succeeded, 0 failed", result.Summary)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 2 {
			t.Fatalf("command call count = %d, want 2 (which, bulk update)", got)
		}
	})

	// A node drained while its jobs are still running comes back as MIXED, not IDLE or ALLOCATED.
	// scontrol accepts the RESUME for it and only rejects the node that was already resumed, so
	// the cohort reached its intended state and the per-node path would return nil for every node.
	t.Run("cohort that resumed into MIXED is not an error", func(t *testing.T) {
		env, sm, mockExecutor, _ := setup(t, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "state=RESUME", "'nodename=nvl72d001-T[01-03]'"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "Invalid node state specified"},
			},
		}, []*Node{
			{NodeID: "nvl72d001-T01", ScontrolState: []string{"MIXED"}},
			{NodeID: "nvl72d001-T02", ScontrolState: []string{"MIXED"}},
			{NodeID: "nvl72d001-T03", ScontrolState: []string{"IDLE"}},
		})

		var result *BulkSetSlurmStateResult
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			result, err = sm.BulkSetSlurmState(ctx, nodeIDs, "RESUME", false)
			return err
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("BulkSetSlurmState returned %v, want nil when no node is left drained", err)
		}
		if result == nil {
			t.Fatal("BulkSetSlurmState returned nil result")
		}
		if result.Status != "success" {
			t.Fatalf("result status = %q, want success", result.Status)
		}
		if result.Summary.Total != 3 || result.Summary.Succeeded != 3 || result.Summary.Failed != 0 {
			t.Fatalf("result summary = %+v, want 3 total, 3 succeeded, 0 failed", result.Summary)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 2 {
			t.Fatalf("command call count = %d, want 2 (which, bulk update)", got)
		}
	})

	// UNKNOWN (slurmd unreachable) and FUTURE (not yet part of the cluster) are not in-service
	// states, so a node sitting in one after a rejected RESUME must not be reported as resumed
	// even though RESUME does not clear those states.
	t.Run("node in UNKNOWN or FUTURE after a rejected resume is a partial success", func(t *testing.T) {
		env, sm, mockExecutor, _ := setup(t, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "state=RESUME", "'nodename=nvl72d001-T[01-03]'"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "Invalid node state specified"},
			},
		}, []*Node{
			{NodeID: "nvl72d001-T01", ScontrolState: []string{"IDLE"}},
			{NodeID: "nvl72d001-T02", ScontrolState: []string{"UNKNOWN"}},
			{NodeID: "nvl72d001-T03", ScontrolState: []string{"FUTURE"}},
		})

		var result *BulkSetSlurmStateResult
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			result, err = sm.BulkSetSlurmState(ctx, nodeIDs, "RESUME", false)
			return err
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("BulkSetSlurmState returned error: %v", err)
		}
		if result == nil {
			t.Fatal("BulkSetSlurmState returned nil result")
		}
		if result.Status != "partial_success" {
			t.Fatalf("result status = %q, want partial_success", result.Status)
		}
		if result.Summary.Total != 3 || result.Summary.Succeeded != 1 || result.Summary.Failed != 2 {
			t.Fatalf("result summary = %+v, want 3 total, 1 succeeded, 2 failed", result.Summary)
		}
		if result.Results[0].NodeID != "nvl72d001-T01" || !result.Results[0].Success {
			t.Fatalf("first node result = %+v, want T01 success", result.Results[0])
		}
		for _, nodeResult := range result.Results[1:] {
			if nodeResult.Success {
				t.Fatalf("node result %+v, want failure", nodeResult)
			}
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 2 {
			t.Fatalf("command call count = %d, want 2 (which, bulk update)", got)
		}
	})

	t.Run("node still drained after a rejected resume is a partial success", func(t *testing.T) {
		env, sm, mockExecutor, _ := setup(t, map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "state=RESUME", "'nodename=nvl72d001-T[01-03]'"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "Invalid node state specified"},
			},
		}, []*Node{
			{NodeID: "nvl72d001-T01", ScontrolState: []string{"IDLE"}},
			{NodeID: "nvl72d001-T02", ScontrolState: []string{"IDLE"}},
			{NodeID: "nvl72d001-T03", ScontrolState: []string{"DOWN", "DRAIN"}},
		})

		var result *BulkSetSlurmStateResult
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			result, err = sm.BulkSetSlurmState(ctx, nodeIDs, "RESUME", false)
			return err
		})

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("BulkSetSlurmState returned error: %v", err)
		}
		if result == nil {
			t.Fatal("BulkSetSlurmState returned nil result")
		}
		if result.Status != "partial_success" {
			t.Fatalf("result status = %q, want partial_success", result.Status)
		}
		if result.Summary.Total != 3 || result.Summary.Succeeded != 2 || result.Summary.Failed != 1 {
			t.Fatalf("result summary = %+v, want 3 total, 2 succeeded, 1 failed", result.Summary)
		}
		failedResult := result.Results[2]
		if failedResult.NodeID != "nvl72d001-T03" || failedResult.Success {
			t.Fatalf("third node result = %+v, want T03 failure", failedResult)
		}
		if got := mockExecutor.GetExecuteCommandCallCount(); got != 2 {
			t.Fatalf("command call count = %d, want 2 (which, bulk update)", got)
		}
	})
}

// TestBulkSetSlurmStateMatchesPerNodePath pins the contract the binding's name implies: one
// BulkSetSlurmState call over a cohort has to agree with a loop of SetSlurmState over the same
// nodes. Both halves run against identical cluster state, so a disagreement is a divergence
// between the two implementations rather than between two fixtures.
func TestBulkSetSlurmStateMatchesPerNodePath(t *testing.T) {
	nodeIDs := []string{"nvl72d001-T01", "nvl72d001-T02", "nvl72d001-T03"}

	// T01 and T02 were drained while their jobs were still running, so scontrol accepts the RESUME
	// and clears the drain flag but they settle at MIXED rather than IDLE. T03 was already resumed
	// and is the only node scontrol rejects, which on its own makes the batched call exit non-zero.
	readBack := []*Node{
		{ClusterID: "test-cluster", NodeID: "nvl72d001-T01", ScontrolState: []string{"MIXED"}},
		{ClusterID: "test-cluster", NodeID: "nvl72d001-T02", ScontrolState: []string{"MIXED"}},
		{ClusterID: "test-cluster", NodeID: "nvl72d001-T03", ScontrolState: []string{"IDLE"}},
	}

	newEnv := func(t *testing.T, rejected []string) (*testsuite.TestWorkflowEnvironment, *Module) {
		t.Helper()

		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		scontrolNode := &noderegistry.DatacenterNode{
			ClusterID:        "test-cluster",
			DatacenterNodeID: "scontrol-node-id",
			Hostname:         "scontrol-node",
			Tags:             []string{"scontrol-host"},
			Sync: noderegistry.SyncInfo{
				Status: noderegistry.SyncStatusCurrent,
			},
		}

		// Unmapped commands succeed, so only the rejected node lists need an entry.
		mapping := map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "which",
				Args:    []string{"scontrol"},
			}): {
				Result: &command.ExecuteCommandResult{ExitCode: 0},
			},
		}
		for _, nodeList := range rejected {
			mapping[commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
				NodeID:  "scontrol-node-id",
				Command: "$(which scontrol)",
				Args:    []string{"update", "state=RESUME", "nodename=" + nodeList},
			})] = &commandtest.MockCommandResponse{
				Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "Invalid node state specified"},
			}
		}

		sm := &Module{
			clusterID:       "test-cluster",
			command:         commandtest.NewMockCommandExecutor(mapping),
			noderegistry:    &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{scontrolNode}},
			scontrolNodeTag: "scontrol-host",
			resolveScontrolHostFn: func(_ workflow.Context, node *noderegistry.DatacenterNode) (string, error) {
				return node.Hostname, nil
			},
			readNodeStatesDirectFn: temporalutil.NewExecuteActivityFunc[readNodeStatesDirectArgs, readNodeStatesDirectResult](
				"slurm", "read_node_states_direct", nil, temporalutil.DefaultFastTimeout),
			markNodeAsStaleFn: temporalutil.NewExecuteActivityFunc[markNodeAsStaleArgs, markNodeAsStaleResult](
				"slurm", "mark_node_as_stale", nil, temporalutil.DefaultFastTimeout),
			markNodesAsStaleFn: temporalutil.NewExecuteActivityFunc[markNodesAsStaleArgs, markNodesAsStaleResult](
				"slurm", "mark_nodes_as_stale", nil, temporalutil.DefaultFastTimeout),
			getNodeByKeyFn: temporalutil.NewExecuteActivityFunc[getNodeByKeyArgs, getNodeByKeyResult](
				"slurm", "get_node_by_key", nil, temporalutil.DefaultFastTimeout),
			getNodesWithPaginationFn: temporalutil.NewExecuteActivityFunc[getNodesWithPaginationArgs, getNodesWithPaginationResult](
				"slurm", "get_nodes_with_pagination", nil, temporalutil.DefaultFastTimeout),
			getLastUpdateTimeFn: temporalutil.NewExecuteActivityFunc[getLastUpdateTimeArgs, getLastUpdateTimeResult](
				"slurm", "get_last_update_time", nil, temporalutil.DefaultFastTimeout),
			pollUntilLastUpdateAfterFn: temporalutil.NewExecuteActivityFunc[checkIfLastUpdateAfterArgs, checkIfLastUpdateAfterResult](
				"slurm", "poll_until_last_update_after", nil, temporalutil.DefaultFastTimeout),
		}

		env.RegisterActivityWithOptions(
			func(_ context.Context, _ markNodeAsStaleArgs) (*markNodeAsStaleResult, error) {
				return &markNodeAsStaleResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/mark_node_as_stale"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ readNodeStatesDirectArgs) (*readNodeStatesDirectResult, error) {
				res := &readNodeStatesDirectResult{Nodes: map[string]nodeStateReadback{}}
				for _, node := range readBack {
					res.Nodes[node.NodeID] = nodeStateReadback{States: node.ScontrolState, Reason: node.Reason}
				}
				return res, nil
			},
			activity.RegisterOptions{Name: "slurm/read_node_states_direct"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ markNodesAsStaleArgs) (*markNodesAsStaleResult, error) {
				return &markNodesAsStaleResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/mark_nodes_as_stale"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getNodeByKeyArgs) (*getNodeByKeyResult, error) {
				for _, node := range readBack {
					if node.NodeID == args.NodeID {
						return &getNodeByKeyResult{Node: node}, nil
					}
				}
				return nil, fmt.Errorf("node %s not found", args.NodeID)
			},
			activity.RegisterOptions{Name: "slurm/get_node_by_key"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getNodesWithPaginationArgs) (*getNodesWithPaginationResult, error) {
				return &getNodesWithPaginationResult{
					Nodes: &PaginatedNodes{Nodes: readBack, Total: len(readBack)},
				}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_nodes_with_pagination"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getLastUpdateTimeArgs) (*getLastUpdateTimeResult, error) {
				return &getLastUpdateTimeResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_last_update_time"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ checkIfLastUpdateAfterArgs) (*checkIfLastUpdateAfterResult, error) {
				return &checkIfLastUpdateAfterResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/poll_until_last_update_after"},
		)

		return env, sm
	}

	// scontrol is called once per node here, so the rejection is confined to T03.
	perNodeEnv, perNodeModule := newEnv(t, []string{"nvl72d001-T03"})
	perNodeEnv.ExecuteWorkflow(func(ctx workflow.Context) error {
		for _, nodeID := range nodeIDs {
			if err := perNodeModule.SetSlurmState(ctx, nodeID, "RESUME", false); err != nil {
				return err
			}
		}
		return nil
	})
	perNodeErr := perNodeEnv.GetWorkflowError()

	// One call over the compressed list, non-zero because T03 was rejected.
	bulkEnv, bulkModule := newEnv(t, []string{"nvl72d001-T[01-03]"})
	bulkEnv.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := bulkModule.BulkSetSlurmState(ctx, nodeIDs, "RESUME", false)
		return err
	})
	bulkErr := bulkEnv.GetWorkflowError()

	if perNodeErr != nil {
		t.Fatalf("per-node loop returned %v, want nil", perNodeErr)
	}
	if bulkErr != nil {
		t.Fatalf("bulk returned %v, but the per-node loop over the same cohort returned nil", bulkErr)
	}
}

// orderedCommandExecutor records each command into the same event list the stale-mark activities
// write to, so a test can assert what ran between two commands.
type orderedCommandExecutor struct {
	*commandtest.MockCommandExecutor
	events *[]string
}

func (e orderedCommandExecutor) ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	*e.events = append(*e.events, strings.Join(append([]string{args.Command}, args.Args...), " "))
	return e.MockCommandExecutor.ExecuteCommand(ctx, args)
}

// TestScontrolUpdatesMarkNodesStaleAfterWriting pins that every scontrol update is followed by a
// stale mark of the nodes it wrote before anything else runs, whether or not the update succeeded.
// The mark taken before the update cannot cover a sync that reads Slurm between that mark and the
// update, so only a mark after the update keeps the nodes stale until a sync sees the write.
func TestScontrolUpdatesMarkNodesStaleAfterWriting(t *testing.T) {
	const scontrol = "$(which scontrol)"
	cmd := func(args ...string) commandtest.MockExecuteCommandArgs {
		return commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{NodeID: "scontrol-node-id", Command: scontrol, Args: args})
	}
	pair := []string{"nvl72d001-T01", "nvl72d001-T02"}

	tests := []struct {
		name       string
		responses  map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse
		run        func(ctx workflow.Context, sm *Module) error
		wantMarks  [][]string
		wantErr    string
		wantUpdate string
	}{
		{
			name: "AddTagToDrainReason/FUTURE",
			responses: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				// Slurm hides FUTURE nodes unless the query explicitly includes them.
				cmd("show", "node", "nvl72d001-T01", "--json"):             {Result: &command.ExecuteCommandResult{Stdout: `{"nodes":[]}`}},
				cmd("show", "node", "nvl72d001-T01", "--json", "--future"): {Result: &command.ExecuteCommandResult{Stdout: `{"nodes":[{"state":["FUTURE"],"reason":"old"}]}`}},
			},
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.AddTagToDrainReason(ctx, "nvl72d001-T01", "tag", "message", false)
			},
			wantMarks:  [][]string{{"nvl72d001-T01"}},
			wantUpdate: scontrol + ` update nodename=nvl72d001-T01 reason="[tag] message; old"`,
		},
		{
			name: "SetSlurmState",
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.SetSlurmState(ctx, "nvl72d001-T01", "DOWN", false)
			},
			wantMarks: [][]string{{"nvl72d001-T01"}},
		},
		{
			name: "DrainNode",
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.DrainNode(ctx, "nvl72d001-T01", "reason", false)
			},
			wantMarks: [][]string{{"nvl72d001-T01"}},
		},
		{
			name: "DrainNode whose command fails to run",
			responses: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				cmd("update", "state=DRAIN", "nodename=nvl72d001-T01", `reason="reason"`): {Error: errors.New("connection lost")},
			},
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.DrainNode(ctx, "nvl72d001-T01", "reason", false)
			},
			wantMarks: [][]string{{"nvl72d001-T01"}},
			wantErr:   "connection lost",
		},
		{
			name: "BulkDrain",
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.BulkDrain(ctx, pair, "reason", false)
			},
			wantMarks: [][]string{pair},
		},
		{
			name: "BulkSetSlurmState",
			run: func(ctx workflow.Context, sm *Module) error {
				_, err := sm.BulkSetSlurmState(ctx, pair, "RESUME", false)
				return err
			},
			wantMarks: [][]string{pair},
		},
		{
			name: "AddNodeToReservation",
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.AddNodeToReservation(ctx, "nvl72d001-T01", "new-reservation", false)
			},
			wantMarks: [][]string{{"nvl72d001-T01"}},
		},
		{
			name: "RemoveNodeFromReservation",
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.RemoveNodeFromReservation(ctx, "nvl72d001-T01", "old-a", false)
			},
			wantMarks: [][]string{{"nvl72d001-T01"}},
		},
		{
			name: "RemoveAllAndAddNewReservationBatch removal, failed add and restore",
			responses: map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				cmd("update", "reservation=new-reservation", "'nodes+=nvl72d001-T[01-02]'"): {Result: &command.ExecuteCommandResult{ExitCode: 1, Stderr: "add failed"}},
			},
			run: func(ctx workflow.Context, sm *Module) error {
				return sm.RemoveAllAndAddNewReservationBatch(ctx, pair, "new-reservation", nil, false)
			},
			wantMarks: [][]string{pair, pair, pair},
			wantErr:   "add failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var testSuite testsuite.WorkflowTestSuite
			env := testSuite.NewTestWorkflowEnvironment()
			var events []string
			scontrolNode := &noderegistry.DatacenterNode{
				ClusterID:        "test-cluster",
				DatacenterNodeID: "scontrol-node-id",
				Hostname:         "scontrol-node",
				Tags:             []string{"scontrol-host"},
				Sync:             noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent},
			}
			sm := &Module{
				clusterID:       "test-cluster",
				command:         orderedCommandExecutor{MockCommandExecutor: commandtest.NewMockCommandExecutor(tt.responses), events: &events},
				noderegistry:    &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{scontrolNode}},
				scontrolNodeTag: "scontrol-host",
				resolveScontrolHostFn: func(_ workflow.Context, node *noderegistry.DatacenterNode) (string, error) {
					return node.Hostname, nil
				},
				markNodeAsStaleFn: temporalutil.NewExecuteActivityFunc[markNodeAsStaleArgs, markNodeAsStaleResult](
					"slurm", "mark_node_as_stale", nil, temporalutil.DefaultFastTimeout),
				markNodesAsStaleFn: temporalutil.NewExecuteActivityFunc[markNodesAsStaleArgs, markNodesAsStaleResult](
					"slurm", "mark_nodes_as_stale", nil, temporalutil.DefaultFastTimeout),
				readNodeStatesDirectFn: temporalutil.NewExecuteActivityFunc[readNodeStatesDirectArgs, readNodeStatesDirectResult](
					"slurm", "read_node_states_direct", nil, temporalutil.DefaultFastTimeout),
				getNodesWithPaginationFn: temporalutil.NewExecuteActivityFunc[getNodesWithPaginationArgs, getNodesWithPaginationResult](
					"slurm", "get_nodes_with_pagination", nil, temporalutil.DefaultFastTimeout),
			}
			env.RegisterActivityWithOptions(
				func(_ context.Context, args markNodeAsStaleArgs) (*markNodeAsStaleResult, error) {
					events = append(events, "stale "+args.NodeID)
					return &markNodeAsStaleResult{}, nil
				},
				activity.RegisterOptions{Name: "slurm/mark_node_as_stale"},
			)
			env.RegisterActivityWithOptions(
				func(_ context.Context, args markNodesAsStaleArgs) (*markNodesAsStaleResult, error) {
					events = append(events, "stale "+strings.Join(args.NodeIDs, ","))
					return &markNodesAsStaleResult{}, nil
				},
				activity.RegisterOptions{Name: "slurm/mark_nodes_as_stale"},
			)
			env.RegisterActivityWithOptions(
				func(_ context.Context, _ readNodeStatesDirectArgs) (*readNodeStatesDirectResult, error) {
					return &readNodeStatesDirectResult{Nodes: map[string]nodeStateReadback{
						"nvl72d001-T01": {States: []string{"IDLE"}},
						"nvl72d001-T02": {States: []string{"IDLE"}},
					}}, nil
				},
				activity.RegisterOptions{Name: "slurm/read_node_states_direct"},
			)
			env.RegisterActivityWithOptions(
				func(_ context.Context, _ getNodesWithPaginationArgs) (*getNodesWithPaginationResult, error) {
					nodes := []*Node{
						{ClusterID: "test-cluster", NodeID: "nvl72d001-T01", ActiveReservations: []string{"old-a"}},
						{ClusterID: "test-cluster", NodeID: "nvl72d001-T02", ActiveReservations: []string{"old-a"}},
					}
					return &getNodesWithPaginationResult{Nodes: &PaginatedNodes{Nodes: nodes, Total: len(nodes)}}, nil
				},
				activity.RegisterOptions{Name: "slurm/get_nodes_with_pagination"},
			)

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				return tt.run(ctx, sm)
			})

			err := env.GetWorkflowError()
			if tt.wantErr == "" && err != nil {
				t.Fatalf("returned error: %v", err)
			}
			if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("error = %v, want one containing %q", err, tt.wantErr)
			}
			var marks [][]string
			for i, event := range events {
				if !strings.HasPrefix(event, scontrol+" update ") {
					continue
				}
				if i+1 == len(events) || !strings.HasPrefix(events[i+1], "stale ") {
					t.Fatalf("%q was not followed by a stale mark; events: %q", event, events)
				}
				marks = append(marks, strings.Split(strings.TrimPrefix(events[i+1], "stale "), ","))
			}
			if !slices.EqualFunc(marks, tt.wantMarks, slices.Equal) {
				t.Fatalf("stale marks after updates = %v, want %v; events: %q", marks, tt.wantMarks, events)
			}
			if tt.wantUpdate != "" && !slices.Contains(events, tt.wantUpdate) {
				t.Fatalf("missing update %q; events: %q", tt.wantUpdate, events)
			}
		})
	}
}

// TestEscapeForShellDoubleQuotes tests the escapeForShellDoubleQuotes function with various special characters
func TestEscapeForShellDoubleQuotes(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "simple text without special characters",
			input:    "simple text",
			expected: "simple text",
		},
		{
			name:     "text with double quotes",
			input:    `Python error: File "test.py" not found`,
			expected: `Python error: File \"test.py\" not found`,
		},
		{
			name:     "text with dollar sign",
			input:    "Error: $HOME directory not accessible",
			expected: `Error: \$HOME directory not accessible`,
		},
		{
			name:     "text with backticks",
			input:    "Error: `command` failed",
			expected: "Error: \\`command\\` failed",
		},
		{
			name:     "text with backslashes",
			input:    `Path: C:\Users\test`,
			expected: `Path: C:\\Users\\test`,
		},
		{
			name:     "text with newlines and tabs",
			input:    "Line 1\nLine 2\tTabbed",
			expected: "Line 1\nLine 2\tTabbed", // Actual newline and tab pass through unchanged
		},
		{
			name:     "complex Python error with multiple special characters",
			input:    `Python error: File "config.json" not found at "$HOME/project"`,
			expected: `Python error: File \"config.json\" not found at \"\$HOME/project\"`,
		},
		{
			name:     "text with command substitution attempt",
			input:    "Error: $(rm -rf /) command injection",
			expected: `Error: \$(rm -rf /) command injection`,
		},
		{
			name:     "text with all special characters",
			input:    `Test: "$HOME" and ` + "`pwd`" + ` with \ and "quotes"`,
			expected: "Test: \\\"\\$HOME\\\" and \\`pwd\\` with \\\\ and \\\"quotes\\\"",
		},
		{
			name:     "empty string",
			input:    "",
			expected: "",
		},
		{
			name:     "single quote in double quotes context",
			input:    "Error: can't process file",
			expected: "Error: can't process file", // Single quotes don't need escaping in double quotes
		},
		{
			name:     "literal backslash-n sequence (not a newline)",
			input:    `Line 1\nLine 2`,  // Two characters: backslash and 'n'
			expected: `Line 1\\nLine 2`, // Backslash gets escaped
		},
		{
			name:     "literal backslash-t sequence (not a tab)",
			input:    `Column1\tColumn2`,  // Two characters: backslash and 't'
			expected: `Column1\\tColumn2`, // Backslash gets escaped
		},
		{
			name:     "backslash at end of string",
			input:    `End with backslash\`,
			expected: `End with backslash\\`,
		},
		{
			name:     "actual tab character",
			input:    "Column1	Column2", // Actual tab character between columns
			expected: "Column1	Column2", // Tab passes through unchanged
		},
		{
			name:     "mixed actual newline and literal \\n",
			input:    "Line 1\nLine 2\\nLine 3",   // First is actual newline, second is literal \n
			expected: "Line 1\nLine 2\\\\nLine 3", // Actual newline unchanged, backslash escaped
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := escapeForShellDoubleQuotes(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestGetRecentDrainEvents(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	timeZone, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatalf("failed to load time zone: %v", err)
	}

	tests := []struct {
		name           string
		nodeID         string
		start          time.Time
		end            time.Time
		limit          int
		stdout         string
		expectedArgs   []string
		expectedEvents []*DrainEvent
	}{
		{
			name:   "test unknown end time",
			nodeID: "nvl72D008-T03",
			start:  time.Date(2025, 11, 14, 20, 0, 0, 0, time.UTC),
			limit:  10,
			stdout: `example-cluster-v1|nvl72D008-T03|2025-11-14T12:52:43|2025-11-14T13:01:22|DRAIN|[HC] SEND_TO_PROVIDER (S6r9ZLlz) hw_drv_gpu_nvlink_active: found 'inActive': 1 times not 0 times; hw_drv_gpu_nvlink_error_counters: expected 18 lanes but found 0 for a GPU; hw_drv_gpu_nvlink_bandwidth_count_speed: expected bandwidth of|slurm(450)
example-cluster-v1|nvl72D008-T03|2025-11-14T14:52:43|Unknown|DRAIN|[HC] GPU_RESET (kb319pl) other_reason: Some other reason|slurm(450)`,
			expectedArgs: []string{
				"--parsable2",
				"--noheader",
				"format=Cluster,NodeName,TimeStart,TimeEnd,State,Reason,User",
				"'Node=nvl72D008-T03'",
				"State=DRAIN",
				"Start=2025-11-14T12:00:00",
			},
			expectedEvents: []*DrainEvent{
				{
					NodeID:    "nvl72D008-T03",
					StartTime: time.Date(2025, 11, 14, 14, 52, 43, 0, timeZone),
					EndTime:   time.Time{},
					Reason:    "[HC] GPU_RESET (kb319pl) other_reason: Some other reason",
					User:      "slurm(450)",
				},
				{
					NodeID:    "nvl72D008-T03",
					StartTime: time.Date(2025, 11, 14, 12, 52, 43, 0, timeZone),
					EndTime:   time.Date(2025, 11, 14, 13, 1, 22, 0, timeZone),
					Reason:    "[HC] SEND_TO_PROVIDER (S6r9ZLlz) hw_drv_gpu_nvlink_active: found 'inActive': 1 times not 0 times; hw_drv_gpu_nvlink_error_counters: expected 18 lanes but found 0 for a GPU; hw_drv_gpu_nvlink_bandwidth_count_speed: expected bandwidth of",
					User:      "slurm(450)",
				},
			},
		},
		{
			name:   "test limit is less than the number of events",
			nodeID: "nvl72D008-T03",
			start:  time.Date(2025, 11, 14, 20, 0, 0, 0, time.UTC),
			limit:  1,
			stdout: `example-cluster-v1|nvl72D008-T03|2025-11-14T12:52:43|2025-11-14T13:01:22|DRAIN|[HC] SEND_TO_PROVIDER (S6r9ZLlz) hw_drv_gpu_nvlink_active: found 'inActive': 1 times not 0 times; hw_drv_gpu_nvlink_error_counters: expected 18 lanes but found 0 for a GPU; hw_drv_gpu_nvlink_bandwidth_count_speed: expected bandwidth of|slurm(450)
example-cluster-v1|nvl72D008-T03|2025-11-14T14:52:43|Unknown|DRAIN|[HC] GPU_RESET (kb319pl) other_reason: Some other reason|slurm(450)`,
			expectedArgs: []string{
				"--parsable2",
				"--noheader",
				"format=Cluster,NodeName,TimeStart,TimeEnd,State,Reason,User",
				"'Node=nvl72D008-T03'",
				"State=DRAIN",
				"Start=2025-11-14T12:00:00",
			},
			expectedEvents: []*DrainEvent{
				{
					NodeID:    "nvl72D008-T03",
					StartTime: time.Date(2025, 11, 14, 14, 52, 43, 0, timeZone),
					EndTime:   time.Time{},
					Reason:    "[HC] GPU_RESET (kb319pl) other_reason: Some other reason",
					User:      "slurm(450)",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := testSuite.NewTestWorkflowEnvironment()

			// Setup test data
			nodeID := "test-node"
			availableNode := &noderegistry.DatacenterNode{
				DatacenterNodeID: nodeID,
				Hostname:         "test-node-hostname",
			}

			mockExecutor := commandtest.NewMockCommandExecutor(
				map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
					commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
						NodeID:  nodeID,
						Command: "sacctmgr show Event where",
						Args:    tt.expectedArgs,
					}): {
						Result: &command.ExecuteCommandResult{
							ExitCode: 0,
							Stdout:   tt.stdout,
						},
					},
					commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
						NodeID:  nodeID,
						Command: "timedatectl",
						Args:    []string{"show", "--property=Timezone"},
					}): {
						Result: &command.ExecuteCommandResult{
							ExitCode: 0,
							Stdout:   "Timezone=America/Los_Angeles\n",
						},
					},
				},
			)
			module := &Module{
				command: mockExecutor,
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) ([]*DrainEvent, error) {
				timeZone, err := module.NodeTimeZone(ctx, availableNode)
				if err != nil {
					return nil, err
				}
				return module.GetRecentDrainEventsVia(ctx, availableNode, timeZone, tt.nodeID, tt.start, tt.end, tt.limit)
			})

			// Get the result and error
			var result []*DrainEvent
			err := env.GetWorkflowResult(&result)

			assert.NoError(t, err)

			mockExecutor.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{
				NodeID:  nodeID,
				Command: "sacctmgr show Event where",
				Args:    tt.expectedArgs,
			})
			for i, event := range result {
				assert.Equal(t, tt.expectedEvents[i].NodeID, event.NodeID)

				// testify's equality check of time treats the time zones of the source and test values as
				// different, even though they are the same value. So we use WithinDuration to check for equality.
				assert.WithinDuration(t, tt.expectedEvents[i].StartTime, event.StartTime, 0)
				assert.WithinDuration(t, tt.expectedEvents[i].EndTime, event.EndTime, 0)
				assert.Equal(t, tt.expectedEvents[i].Reason, event.Reason)
				assert.Equal(t, tt.expectedEvents[i].User, event.User)
			}
		})
	}
}

func TestGetClusterID(t *testing.T) {
	tests := []struct {
		name       string
		module     *Module
		expectedID string
	}{
		{
			name: "Module with clusterID set directly",
			module: &Module{
				clusterID: "test-cluster-123",
			},
			expectedID: "test-cluster-123",
		},
		{
			name: "Module with empty clusterID",
			module: &Module{
				clusterID: "",
			},
			expectedID: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clusterID := tt.module.GetClusterID()

			if clusterID != tt.expectedID {
				t.Errorf("expected cluster ID %q, got %q", tt.expectedID, clusterID)
			}
		})
	}
}

// ResolveClusterID input permutations are covered by TestModuleConfig_ResolveClusterID;
// this only checks NewModule wires the resolved value (and the use_sudo default) through.
func TestNewModuleUsesResolvedClusterID(t *testing.T) {
	cfg := &ModuleConfig{
		ManagedClusterIDs: []string{"legacy-cluster"},
		SyncInterval:      "1m",
		BreakfixBatchSize: 1,
		ScontrolNodeTag:   "slurm",
	}
	mod, err := NewModule(
		cfg,
		worker.NewMockWorker(),
		nil,
		nil,
		nil,
		nil,
		&history.Module{},
		metrics.NewModule(worker.NewMockWorker(), noop.NewMeterProvider(), "test-datacenter", slogt.New(t)),
		&command.Module{},
		&noderegistry.Module{},
		nil,
		&ssh.Module{},
	)
	if err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
	if got := mod.GetClusterID(); got != "legacy-cluster" {
		t.Fatalf("GetClusterID() = %q, want %q", got, "legacy-cluster")
	}
	if !mod.useSudo {
		t.Fatal("useSudo = false, want true when use_sudo is omitted")
	}
}

func TestModuleConfig_ResolveClusterID(t *testing.T) {
	tests := []struct {
		name              string
		config            ModuleConfig
		expectedClusterID string
	}{
		{
			name: "ClusterID set directly",
			config: ModuleConfig{
				ClusterID: "direct-cluster",
			},
			expectedClusterID: "direct-cluster",
		},
		{
			name: "Falls back to first ManagedClusterIDs when ClusterID is empty",
			config: ModuleConfig{
				ClusterID:         "",
				ManagedClusterIDs: []string{"legacy-cluster"},
			},
			expectedClusterID: "legacy-cluster",
		},
		{
			name: "Returns empty string when both are empty",
			config: ModuleConfig{
				ClusterID:         "",
				ManagedClusterIDs: []string{},
			},
			expectedClusterID: "",
		},
		{
			name: "Returns empty string when both are unset",
			config: ModuleConfig{
				ClusterID:         "",
				ManagedClusterIDs: nil,
			},
			expectedClusterID: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clusterID := tt.config.ResolveClusterID()

			if clusterID != tt.expectedClusterID {
				t.Errorf("expected cluster ID %q, got %q", tt.expectedClusterID, clusterID)
			}
		})
	}
}

func TestModuleConfig_UseSudoEnabled(t *testing.T) {
	useSudo := true
	useSudoFalse := false

	tests := []struct {
		name    string
		config  ModuleConfig
		wantUse bool
	}{
		{
			name:    "defaults to true when omitted",
			config:  ModuleConfig{},
			wantUse: true,
		},
		{
			name:    "explicit true",
			config:  ModuleConfig{UseSudo: &useSudo},
			wantUse: true,
		},
		{
			name:    "explicit false",
			config:  ModuleConfig{UseSudo: &useSudoFalse},
			wantUse: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.config.UseSudoEnabled(); got != tt.wantUse {
				t.Fatalf("UseSudoEnabled() = %v, want %v", got, tt.wantUse)
			}
		})
	}
}

func TestModuleConfigValidate_ClusterID(t *testing.T) {
	tests := []struct {
		name          string
		config        ModuleConfig
		expectError   bool
		errorContains string
	}{
		{
			name: "Valid: ClusterID set directly",
			config: ModuleConfig{
				ClusterID:         "my-cluster",
				SyncInterval:      "1m",
				BreakfixBatchSize: 1,
				ScontrolNodeTag:   "slurm",
			},
			expectError: false,
		},
		{
			name: "Valid: Only ManagedClusterIDs with single value",
			config: ModuleConfig{
				ManagedClusterIDs: []string{"legacy-cluster"},
				SyncInterval:      "1m",
				BreakfixBatchSize: 1,
				ScontrolNodeTag:   "slurm",
			},
			expectError: false,
		},
		{
			name: "Valid: ClusterID and matching ManagedClusterIDs",
			config: ModuleConfig{
				ClusterID:         "matching-cluster",
				ManagedClusterIDs: []string{"matching-cluster"},
				SyncInterval:      "1m",
				BreakfixBatchSize: 1,
				ScontrolNodeTag:   "slurm",
			},
			expectError: false,
		},
		{
			name: "Invalid: Empty ClusterID and empty ManagedClusterIDs",
			config: ModuleConfig{
				ClusterID:         "",
				ManagedClusterIDs: []string{},
				SyncInterval:      "1m",
			},
			expectError:   true,
			errorContains: "at least one of cluster_id or managed_cluster_ids must be specified",
		},
		{
			name: "Invalid: Both fields nil/empty",
			config: ModuleConfig{
				ClusterID:         "",
				ManagedClusterIDs: nil,
				SyncInterval:      "1m",
			},
			expectError:   true,
			errorContains: "at least one of cluster_id or managed_cluster_ids must be specified",
		},
		{
			name: "Invalid: ManagedClusterIDs single empty value",
			config: ModuleConfig{
				ManagedClusterIDs: []string{""},
				SyncInterval:      "1m",
			},
			expectError:   true,
			errorContains: "must not be empty",
		},
		{
			name: "Invalid: Empty ClusterID with multiple ManagedClusterIDs",
			config: ModuleConfig{
				ClusterID:         "",
				ManagedClusterIDs: []string{"cluster1", "cluster2"},
				SyncInterval:      "1m",
			},
			expectError:   true,
			errorContains: "managed_cluster_ids must specify at most one clusterID",
		},
		{
			name: "Invalid: ClusterID and ManagedClusterIDs don't match",
			config: ModuleConfig{
				ClusterID:         "cluster-a",
				ManagedClusterIDs: []string{"cluster-b"},
				SyncInterval:      "1m",
			},
			expectError:   true,
			errorContains: "cluster_id and the first element of managed_cluster_ids must match",
		},
		{
			name: "Invalid: ClusterID with multiple ManagedClusterIDs",
			config: ModuleConfig{
				ClusterID:         "primary",
				ManagedClusterIDs: []string{"primary", "secondary"},
				SyncInterval:      "1m",
			},
			expectError:   true,
			errorContains: "managed_cluster_ids must specify at most one clusterID",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()

			if tt.expectError {
				if err == nil {
					t.Errorf("expected validation error but got none")
				} else if tt.errorContains != "" && !strings.Contains(err.Error(), tt.errorContains) {
					t.Errorf("expected error to contain %q, got %q", tt.errorContains, err.Error())
				}
			} else {
				if err != nil {
					t.Errorf("unexpected validation error: %v", err)
				}
			}
		})
	}
}

func TestRackNamingConfigFromParsedConfig(t *testing.T) {
	cfg := RackNamingConfigFromParsedConfig(&tenant.ParsedConfig{
		Modules: map[string]any{
			"slurm": map[string]any{
				"rack_naming_pattern": map[string]any{
					"node_id_pattern":         "^(domain-[a-z]+)-(rack-[0-9]+)-node-([0-9]+)$",
					"domain_name_match_group": int64(1),
					"rack_name_match_group":   int64(2),
					"node_index_match_group":  int64(3),
					"nodes_per_rack":          int64(18),
				},
			},
		},
	})
	if cfg.NodeIDPattern != "^(domain-[a-z]+)-(rack-[0-9]+)-node-([0-9]+)$" {
		t.Fatalf("NodeIDPattern = %q", cfg.NodeIDPattern)
	}
	if cfg.DomainNameMatchGroup != 1 || cfg.RackNameMatchGroup != 2 || cfg.NodeIndexMatchGroup != 3 {
		t.Fatalf("match groups = domain %d, rack %d, node %d", cfg.DomainNameMatchGroup, cfg.RackNameMatchGroup, cfg.NodeIndexMatchGroup)
	}
	if !cfg.Validate() {
		t.Fatal("expected valid rack naming config")
	}
	if RackNamingConfigFromParsedConfig(nil).Validate() {
		t.Fatal("expected zero config from nil ParsedConfig")
	}
}

func TestRackNamingConfigValidateMatchGroupBounds(t *testing.T) {
	tests := []struct {
		name        string
		domainGroup int
		rackGroup   int
		nodeGroup   int
		wantValid   bool
	}{
		{name: "groups within capture count", domainGroup: 1, rackGroup: 2, nodeGroup: 3, wantValid: true},
		{name: "domain group exceeds capture count", domainGroup: 4, rackGroup: 2, nodeGroup: 3, wantValid: false},
		{name: "rack group exceeds capture count", domainGroup: 1, rackGroup: 4, nodeGroup: 3, wantValid: false},
		{name: "node group exceeds capture count", domainGroup: 1, rackGroup: 2, nodeGroup: 4, wantValid: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := RackNamingConfig{
				NodeIDPattern:        `^(domain)-(rack)-(node)$`,
				DomainNameMatchGroup: tc.domainGroup,
				RackNameMatchGroup:   tc.rackGroup,
				NodeIndexMatchGroup:  tc.nodeGroup,
				NodesPerRack:         1,
			}
			if got := cfg.Validate(); got != tc.wantValid {
				t.Fatalf("Validate() = %v, want %v", got, tc.wantValid)
			}
		})
	}
}

func TestModuleGetTopologyNames(t *testing.T) {
	tests := []struct {
		name       string
		cfg        RackNamingConfig
		hostname   string
		wantDomain string
		wantRack   string
	}{
		{
			name: "flat topology keeps rack as domain",
			cfg: RackNamingConfig{
				NodeIDPattern:       `^(rack-[0-9]+)-node-([0-9]+)$`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        4,
			},
			hostname:   "rack-01-node-03",
			wantDomain: "rack-01",
			wantRack:   "rack-01",
		},
		{
			name: "legacy flat topology without marker",
			cfg: RackNamingConfig{
				NodeIDPattern:       `(nvl72\d+)-T(\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
			hostname:   "nvl72001-T03",
			wantDomain: "nvl72001",
			wantRack:   "nvl72001",
		},
		{
			name: "legacy flat topology with lowercase marker",
			cfg: RackNamingConfig{
				NodeIDPattern:       `(nvl72d\d+)-T(\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
			hostname:   "nvl72d001-T03",
			wantDomain: "nvl72d001",
			wantRack:   "nvl72d001",
		},
		{
			name: "legacy flat topology with optional lowercase marker present",
			cfg: RackNamingConfig{
				NodeIDPattern:       `(nvl72d?\d+)-T(\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
			hostname:   "nvl72d001-T03",
			wantDomain: "nvl72d001",
			wantRack:   "nvl72d001",
		},
		{
			name: "legacy flat topology with optional lowercase marker absent",
			cfg: RackNamingConfig{
				NodeIDPattern:       `(nvl72d?\d+)-T(\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
			hostname:   "nvl72001-T03",
			wantDomain: "nvl72001",
			wantRack:   "nvl72001",
		},
		{
			name: "legacy flat topology with uppercase marker",
			cfg: RackNamingConfig{
				NodeIDPattern:       `(nvl72D\d+)-T(\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
			hostname:   "nvl72D001-T03",
			wantDomain: "nvl72D001",
			wantRack:   "nvl72D001",
		},
		{
			name: "legacy flat topology with optional separator present",
			cfg: RackNamingConfig{
				NodeIDPattern:       `(nvl72-?\d+)-T(\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
			hostname:   "nvl72-001-T03",
			wantDomain: "nvl72-001",
			wantRack:   "nvl72-001",
		},
		{
			name: "legacy flat topology with optional separator absent",
			cfg: RackNamingConfig{
				NodeIDPattern:       `(nvl72-?\d+)-T(\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
			hostname:   "nvl72001-T03",
			wantDomain: "nvl72001",
			wantRack:   "nvl72001",
		},
		{
			name: "hierarchical topology separates domain and rack",
			cfg: RackNamingConfig{
				NodeIDPattern:        `^(domain-[a-z]+)-(rack-[0-9]+)-node-([0-9]+)$`,
				DomainNameMatchGroup: 1,
				RackNameMatchGroup:   2,
				NodeIndexMatchGroup:  3,
				NodesPerRack:         4,
			},
			hostname:   "domain-a-rack-01-node-03",
			wantDomain: "domain-a",
			wantRack:   "rack-01",
		},
		{
			name: "hierarchical topology supports domain-qualified rack names",
			cfg: RackNamingConfig{
				NodeIDPattern:        `^((fabric[0-9]+)-R[0-9]+)-T([0-9]+)$`,
				DomainNameMatchGroup: 2,
				RackNameMatchGroup:   1,
				NodeIndexMatchGroup:  3,
				NodesPerRack:         4,
			},
			hostname:   "fabric002-R10-T01",
			wantDomain: "fabric002",
			wantRack:   "fabric002-R10",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			module := &Module{rackNamingConfig: tt.cfg}
			domain, err := module.GetDomainName(t.Context(), tt.hostname)
			if err != nil {
				t.Fatalf("GetDomainName() error = %v", err)
			}
			if domain != tt.wantDomain {
				t.Fatalf("GetDomainName() = %q, want %q", domain, tt.wantDomain)
			}
			rack, err := module.GetRackName(tt.hostname)
			if err != nil {
				t.Fatalf("GetRackName() error = %v", err)
			}
			if rack != tt.wantRack {
				t.Fatalf("GetRackName() = %q, want %q", rack, tt.wantRack)
			}
			location, err := module.getTopologyNodeLocation(tt.hostname)
			if err != nil {
				t.Fatalf("getTopologyNodeLocation() error = %v", err)
			}
			if location.NodeName != tt.hostname || location.DomainName != domain || location.RackName != rack {
				t.Fatalf("getTopologyNodeLocation() = %+v, want node %q, domain %q, rack %q", location, tt.hostname, domain, rack)
			}
			// GetNodeLocation resolves from the name alone, so a host that no
			// topology block lists still places in its domain and rack.
			resolved, err := module.GetNodeLocation(t.Context(), tt.hostname)
			if err != nil {
				t.Fatalf("GetNodeLocation() error = %v", err)
			}
			if resolved.NodeName != tt.hostname || resolved.DomainName != tt.wantDomain || resolved.RackName != tt.wantRack {
				t.Fatalf("GetNodeLocation() = %+v, want node %q, domain %q, rack %q", resolved, tt.hostname, tt.wantDomain, tt.wantRack)
			}
		})
	}
}

func TestModule_RegisterAuthorizedRoutes(t *testing.T) {
	mux := http.NewServeMux()
	authMux := authz.NewAuthorizedMux(router.WithRouteTags(mux), authz.NewAllowAllAuthorizer())
	mod := &Module{sa: &slurmActivities{}, rackNamingConfig: RackNamingConfig{}}
	mod.RegisterAuthorizedRoutes(authMux)

	apiReq := httptest.NewRequest(http.MethodGet, "/api/v1/slurm/node_state?page=bad", nil)
	apiResp := httptest.NewRecorder()
	mux.ServeHTTP(apiResp, apiReq)

	if apiResp.Code != http.StatusBadRequest {
		t.Fatalf("GET /api/v1/slurm/node_state status = %d, want %d", apiResp.Code, http.StatusBadRequest)
	}
	if !strings.Contains(apiResp.Body.String(), "failed to parse page parameter") {
		t.Fatalf("GET /api/v1/slurm/node_state body = %q, want page parse error", apiResp.Body.String())
	}
}

func TestModule_PersistentWorkflowSpecs(t *testing.T) {
	mod := &Module{slurmUpdatesPerSecond: 2.5}
	specs := mod.PersistentWorkflowSpecs()

	if len(specs) != 1 {
		t.Fatalf("PersistentWorkflowSpecs returned %d specs, want 1", len(specs))
	}
	workflowName := ratelimiter.GetWorkflowName(slurmRateLimiterIdentifier)
	if specs[0].WorkflowID != workflowName {
		t.Fatalf("PersistentWorkflowSpecs workflow ID = %q, want %q", specs[0].WorkflowID, workflowName)
	}
	if specs[0].WorkflowName != workflowName {
		t.Fatalf("PersistentWorkflowSpecs workflow name = %q, want %q", specs[0].WorkflowName, workflowName)
	}
	if specs[0].Workflow == nil {
		t.Fatal("PersistentWorkflowSpecs workflow = nil, want rate limiter workflow")
	}
	if len(specs[0].StartArgs) != 1 {
		t.Fatalf("PersistentWorkflowSpecs start args length = %d, want 1", len(specs[0].StartArgs))
	}
	if specs[0].AlreadyStartedSignal == nil {
		t.Fatal("PersistentWorkflowSpecs already-started signal = nil, want update signal")
	}
}

func TestModule_PersistentWorkflowSpecsDisabled(t *testing.T) {
	mod := &Module{disableRateLimiter: true, slurmUpdatesPerSecond: 2.5}
	if specs := mod.PersistentWorkflowSpecs(); specs != nil {
		t.Fatalf("PersistentWorkflowSpecs returned %v, want nil", specs)
	}
}

func newCallbackCandidateTestModule(batchSize int) *Module {
	sm := &Module{breakfixBatchSize: batchSize}
	sm.getDrainedNodesFn = temporalutil.NewExecuteActivityFunc[getDrainedNodesArgs, getDrainedNodesResult](
		"slurm", "get_drained_nodes", nil, temporalutil.DefaultFastTimeout)
	sm.triggerOnDrainNodeCallbacksFn = temporalutil.NewExecuteActivityFunc[triggerOnDrainNodeCallbacksArgs, triggerOnDrainNodeCallbacksResult](
		"slurm", "trigger_on_drain_node_callbacks", nil, temporalutil.DefaultFastTimeout)
	sm.triggerOnDrainNodeCallbackBatchFn = temporalutil.NewExecuteActivityFunc[triggerOnDrainNodeCallbackBatchArgs, triggerNodeCallbackBatchResult](
		"slurm", "trigger_on_drain_node_callback_batch", nil, temporalutil.DefaultFastTimeout)
	sm.getReservedNodesFn = temporalutil.NewExecuteActivityFunc[getReservedNodesArgs, getReservedNodesResult](
		"slurm", "get_reserved_nodes", nil, temporalutil.DefaultFastTimeout)
	sm.triggerOnReserveNodeCallbacksFn = temporalutil.NewExecuteActivityFunc[triggerOnReserveNodeCallbacksArgs, triggerOnReserveNodeCallbacksResult](
		"slurm", "trigger_on_reserve_node_callbacks", nil, temporalutil.DefaultFastTimeout)
	sm.triggerOnReserveNodeCallbackBatchFn = temporalutil.NewExecuteActivityFunc[triggerOnReserveNodeCallbackBatchArgs, triggerNodeCallbackBatchResult](
		"slurm", "trigger_on_reserve_node_callback_batch", nil, temporalutil.DefaultFastTimeout)
	return sm
}

func TestPollNodesAndTriggerCallbacksStreamsCandidatePages(t *testing.T) {
	t.Run("version 1 processes each page before fetching the next", func(t *testing.T) {
		startTime := time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC)
		drainedNodes := make([]*Node, slurmCallbackCandidatePageSize+1)
		nodeReservations := make([]*NodeReservation, slurmCallbackCandidatePageSize+1)
		for i := range drainedNodes {
			drainedNodes[i] = &Node{NodeID: fmt.Sprintf("drained-%03d", i)}
			nodeReservations[i] = &NodeReservation{
				Node:            &Node{NodeID: fmt.Sprintf("reserved-%03d", i)},
				ReservationName: "reservation",
			}
		}

		var mu sync.Mutex
		var drainedCalls []getDrainedNodesArgs
		var reservedCalls []getReservedNodesArgs
		drainTriggerCounts := map[string]int{}
		reserveTriggerCounts := map[string]int{}
		var drainBatchSizes []int
		var reserveBatchSizes []int
		legacyDrainTriggerCount := 0
		legacyReserveTriggerCount := 0
		secondDrainPageStartedBeforeFirstCompleted := false
		reserveStartedBeforeDrainsCompleted := false
		secondReservePageStartedBeforeFirstCompleted := false

		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		env.SetStartTime(startTime)
		sm := newCallbackCandidateTestModule(37)
		env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
		env.OnGetVersion(slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getDrainedNodesArgs) (*getDrainedNodesResult, error) {
				mu.Lock()
				drainedCalls = append(drainedCalls, args)
				if args.AfterNodeID != "" && len(drainTriggerCounts) != slurmCallbackCandidatePageSize {
					secondDrainPageStartedBeforeFirstCompleted = true
				}
				mu.Unlock()
				switch args.AfterNodeID {
				case "":
					return &getDrainedNodesResult{Nodes: drainedNodes[:slurmCallbackCandidatePageSize]}, nil
				case drainedNodes[slurmCallbackCandidatePageSize-1].NodeID:
					return &getDrainedNodesResult{Nodes: drainedNodes[slurmCallbackCandidatePageSize:]}, nil
				default:
					return nil, fmt.Errorf("unexpected drained-node cursor %q", args.AfterNodeID)
				}
			},
			activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
				mu.Lock()
				legacyDrainTriggerCount++
				mu.Unlock()
				return &triggerOnDrainNodeCallbacksResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callbacks"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args triggerOnDrainNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
				mu.Lock()
				drainBatchSizes = append(drainBatchSizes, len(args.Nodes))
				for _, node := range args.Nodes {
					drainTriggerCounts[node.NodeID]++
				}
				mu.Unlock()
				return &triggerNodeCallbackBatchResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callback_batch"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getReservedNodesArgs) (*getReservedNodesResult, error) {
				mu.Lock()
				reservedCalls = append(reservedCalls, args)
				if len(drainTriggerCounts) != len(drainedNodes) {
					reserveStartedBeforeDrainsCompleted = true
				}
				if args.AfterNodeID != "" && len(reserveTriggerCounts) != slurmCallbackCandidatePageSize {
					secondReservePageStartedBeforeFirstCompleted = true
				}
				mu.Unlock()
				switch {
				case args.AfterNodeID == "" && args.AfterReservationName == "":
					return &getReservedNodesResult{NodeReservations: nodeReservations[:slurmCallbackCandidatePageSize]}, nil
				case args.AfterNodeID == nodeReservations[slurmCallbackCandidatePageSize-1].Node.NodeID &&
					args.AfterReservationName == nodeReservations[slurmCallbackCandidatePageSize-1].ReservationName:
					return &getReservedNodesResult{NodeReservations: nodeReservations[slurmCallbackCandidatePageSize:]}, nil
				default:
					return nil, fmt.Errorf("unexpected reserved-node cursor %q/%q", args.AfterNodeID, args.AfterReservationName)
				}
			},
			activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ triggerOnReserveNodeCallbacksArgs) (*triggerOnReserveNodeCallbacksResult, error) {
				mu.Lock()
				legacyReserveTriggerCount++
				mu.Unlock()
				return &triggerOnReserveNodeCallbacksResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_reserve_node_callbacks"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args triggerOnReserveNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
				mu.Lock()
				reserveBatchSizes = append(reserveBatchSizes, len(args.NodeReservations))
				for _, nodeReservation := range args.NodeReservations {
					key := nodeReservation.Node.NodeID + "/" + nodeReservation.ReservationName
					reserveTriggerCounts[key]++
				}
				mu.Unlock()
				return &triggerNodeCallbackBatchResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_reserve_node_callback_batch"},
		)
		env.RegisterWorkflow(sm.pollNodesAndTriggerCallbacks)

		env.ExecuteWorkflow(sm.pollNodesAndTriggerCallbacks)

		if !env.IsWorkflowCompleted() {
			t.Fatal("pollNodesAndTriggerCallbacks did not complete")
		}
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("pollNodesAndTriggerCallbacks returned error: %v", err)
		}
		if len(drainedCalls) != 2 {
			t.Fatalf("get_drained_nodes calls = %d, want 2", len(drainedCalls))
		}
		if drainedCalls[0] != (getDrainedNodesArgs{PageSize: slurmCallbackCandidatePageSize}) {
			t.Fatalf("first drained-node args = %#v", drainedCalls[0])
		}
		wantDrainedCursor := drainedNodes[slurmCallbackCandidatePageSize-1].NodeID
		if drainedCalls[1] != (getDrainedNodesArgs{PageSize: slurmCallbackCandidatePageSize, AfterNodeID: wantDrainedCursor}) {
			t.Fatalf("second drained-node args = %#v, want cursor %q", drainedCalls[1], wantDrainedCursor)
		}
		if len(reservedCalls) != 2 {
			t.Fatalf("get_reserved_nodes calls = %d, want 2", len(reservedCalls))
		}
		if reservedCalls[0].PageSize != slurmCallbackCandidatePageSize || reservedCalls[0].AfterNodeID != "" || reservedCalls[0].AfterReservationName != "" {
			t.Fatalf("first reserved-node args = %#v", reservedCalls[0])
		}
		if reservedCalls[0].AsOf == nil || !reservedCalls[0].AsOf.Equal(startTime) {
			t.Fatalf("first reserved-node AsOf = %v, want %v", reservedCalls[0].AsOf, startTime)
		}
		wantLastReservation := nodeReservations[slurmCallbackCandidatePageSize-1]
		if reservedCalls[1].PageSize != slurmCallbackCandidatePageSize ||
			reservedCalls[1].AfterNodeID != wantLastReservation.Node.NodeID ||
			reservedCalls[1].AfterReservationName != wantLastReservation.ReservationName {
			t.Fatalf("second reserved-node args = %#v", reservedCalls[1])
		}
		if reservedCalls[1].AsOf == nil || !reservedCalls[1].AsOf.Equal(startTime) {
			t.Fatalf("second reserved-node AsOf = %v, want %v", reservedCalls[1].AsOf, startTime)
		}
		if reserveStartedBeforeDrainsCompleted {
			t.Fatal("reserved-node processing started before all drain callbacks completed")
		}
		if secondDrainPageStartedBeforeFirstCompleted {
			t.Fatal("second drained-node page started before first-page callbacks completed")
		}
		if secondReservePageStartedBeforeFirstCompleted {
			t.Fatal("second reserved-node page started before first-page callbacks completed")
		}
		if legacyDrainTriggerCount != 0 || legacyReserveTriggerCount != 0 {
			t.Fatalf("legacy callback counts = drain %d, reserve %d; want 0", legacyDrainTriggerCount, legacyReserveTriggerCount)
		}
		for _, batchSize := range append(drainBatchSizes, reserveBatchSizes...) {
			if batchSize < 1 || batchSize > 37 {
				t.Fatalf("callback batch size = %d, want 1..37", batchSize)
			}
		}
		for i := range drainedNodes {
			if got := drainTriggerCounts[drainedNodes[i].NodeID]; got != 1 {
				t.Fatalf("drain callback count for %s = %d, want 1", drainedNodes[i].NodeID, got)
			}
			reservationKey := nodeReservations[i].Node.NodeID + "/" + nodeReservations[i].ReservationName
			if got := reserveTriggerCounts[reservationKey]; got != 1 {
				t.Fatalf("reserve callback count for %s = %d, want 1", reservationKey, got)
			}
		}
	})

	t.Run("default version keeps one unbounded fetch per phase", func(t *testing.T) {
		var drainedCalls []getDrainedNodesArgs
		var reservedCalls []getReservedNodesArgs
		drainedNode := &Node{NodeID: "drained"}
		nodeReservation := &NodeReservation{Node: &Node{NodeID: "reserved"}, ReservationName: "reservation"}
		legacyDrainTriggerCount := 0
		legacyReserveTriggerCount := 0
		bulkTriggerCount := 0
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		sm := newCallbackCandidateTestModule(37)
		env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
		env.OnGetVersion(slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getDrainedNodesArgs) (*getDrainedNodesResult, error) {
				drainedCalls = append(drainedCalls, args)
				return &getDrainedNodesResult{Nodes: []*Node{drainedNode}}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
				if args.Node.NodeID != drainedNode.NodeID {
					return nil, fmt.Errorf("unexpected drained node %q", args.Node.NodeID)
				}
				legacyDrainTriggerCount++
				return &triggerOnDrainNodeCallbacksResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callbacks"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ triggerOnDrainNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
				bulkTriggerCount++
				return &triggerNodeCallbackBatchResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callback_batch"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getReservedNodesArgs) (*getReservedNodesResult, error) {
				reservedCalls = append(reservedCalls, args)
				return &getReservedNodesResult{NodeReservations: []*NodeReservation{nodeReservation}}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args triggerOnReserveNodeCallbacksArgs) (*triggerOnReserveNodeCallbacksResult, error) {
				if args.NodeReservation.Node.NodeID != nodeReservation.Node.NodeID {
					return nil, fmt.Errorf("unexpected reserved node %q", args.NodeReservation.Node.NodeID)
				}
				legacyReserveTriggerCount++
				return &triggerOnReserveNodeCallbacksResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_reserve_node_callbacks"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ triggerOnReserveNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
				bulkTriggerCount++
				return &triggerNodeCallbackBatchResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/trigger_on_reserve_node_callback_batch"},
		)
		env.RegisterWorkflow(sm.pollNodesAndTriggerCallbacks)

		env.ExecuteWorkflow(sm.pollNodesAndTriggerCallbacks)

		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("pollNodesAndTriggerCallbacks returned error: %v", err)
		}
		if len(drainedCalls) != 1 || drainedCalls[0] != (getDrainedNodesArgs{}) {
			t.Fatalf("legacy drained-node calls = %#v, want one zero-valued call", drainedCalls)
		}
		if len(reservedCalls) != 1 || reservedCalls[0] != (getReservedNodesArgs{}) {
			t.Fatalf("legacy reserved-node calls = %#v, want one zero-valued call", reservedCalls)
		}
		if legacyDrainTriggerCount != 1 || legacyReserveTriggerCount != 1 {
			t.Fatalf("legacy callback counts = drain %d, reserve %d; want 1 each", legacyDrainTriggerCount, legacyReserveTriggerCount)
		}
		if bulkTriggerCount != 0 {
			t.Fatalf("bulk callback count = %d, want 0", bulkTriggerCount)
		}
	})
}

func TestPollNodesAndTriggerCallbacksContinuesDrainPagesAfterCallbackError(t *testing.T) {
	drainedNodes := make([]*Node, slurmCallbackCandidatePageSize+1)
	for i := range drainedNodes {
		drainedNodes[i] = &Node{NodeID: fmt.Sprintf("drained-%03d", i)}
	}

	var mu sync.Mutex
	var drainedCalls []getDrainedNodesArgs
	drainTriggerCounts := map[string]int{}
	legacyTriggerCount := 0
	reservedNodesCalled := false

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	sm := newCallbackCandidateTestModule(37)
	env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.OnGetVersion(slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.RegisterActivityWithOptions(
		func(_ context.Context, args getDrainedNodesArgs) (*getDrainedNodesResult, error) {
			mu.Lock()
			drainedCalls = append(drainedCalls, args)
			mu.Unlock()
			switch args.AfterNodeID {
			case "":
				return &getDrainedNodesResult{Nodes: drainedNodes[:slurmCallbackCandidatePageSize]}, nil
			case drainedNodes[slurmCallbackCandidatePageSize-1].NodeID:
				return &getDrainedNodesResult{Nodes: drainedNodes[slurmCallbackCandidatePageSize:]}, nil
			default:
				return nil, fmt.Errorf("unexpected drained-node cursor %q", args.AfterNodeID)
			}
		},
		activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
			mu.Lock()
			legacyTriggerCount++
			mu.Unlock()
			return &triggerOnDrainNodeCallbacksResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callbacks"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnDrainNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
			failureCount := 0
			mu.Lock()
			for _, node := range args.Nodes {
				drainTriggerCounts[node.NodeID]++
				if node.NodeID == drainedNodes[0].NodeID || node.NodeID == drainedNodes[len(drainedNodes)-1].NodeID {
					failureCount++
				}
			}
			mu.Unlock()
			return &triggerNodeCallbackBatchResult{FailureCount: failureCount}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callback_batch"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getReservedNodesArgs) (*getReservedNodesResult, error) {
			mu.Lock()
			reservedNodesCalled = true
			mu.Unlock()
			return &getReservedNodesResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
	)
	env.RegisterWorkflow(sm.pollNodesAndTriggerCallbacks)

	env.ExecuteWorkflow(sm.pollNodesAndTriggerCallbacks)

	workflowErr := env.GetWorkflowError()
	if workflowErr == nil || !strings.Contains(workflowErr.Error(), "failed to trigger on_drain_node callbacks for 2 nodes") {
		t.Fatalf("pollNodesAndTriggerCallbacks error = %v, want drain callback error", workflowErr)
	}
	if strings.Contains(workflowErr.Error(), "callback failed") {
		t.Fatalf("pollNodesAndTriggerCallbacks error includes an individual activity failure: %v", workflowErr)
	}
	if len(drainedCalls) != 2 {
		t.Fatalf("get_drained_nodes calls = %d, want 2", len(drainedCalls))
	}
	if len(drainTriggerCounts) != len(drainedNodes) {
		t.Fatalf("drain callback count = %d, want %d", len(drainTriggerCounts), len(drainedNodes))
	}
	for _, node := range drainedNodes {
		if got := drainTriggerCounts[node.NodeID]; got != 1 {
			t.Fatalf("drain callback count for %s = %d, want 1", node.NodeID, got)
		}
	}
	if legacyTriggerCount != 0 {
		t.Fatalf("legacy drain callback count = %d, want 0", legacyTriggerCount)
	}
	if reservedNodesCalled {
		t.Fatal("reserved-node polling started after drain callback failure")
	}
}

func TestPollNodesAndTriggerCallbacksCountsReserveCallbackErrors(t *testing.T) {
	nodeReservations := []*NodeReservation{
		{Node: &Node{NodeID: "node-01"}, ReservationName: "reservation"},
		{Node: &Node{NodeID: "node-02"}, ReservationName: "reservation"},
	}
	var mu sync.Mutex
	reserveTriggerCounts := map[string]int{}
	legacyTriggerCount := 0

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	sm := newCallbackCandidateTestModule(2)
	env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.OnGetVersion(slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getDrainedNodesArgs) (*getDrainedNodesResult, error) {
			return &getDrainedNodesResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
			return &triggerOnDrainNodeCallbacksResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callbacks"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getReservedNodesArgs) (*getReservedNodesResult, error) {
			return &getReservedNodesResult{NodeReservations: nodeReservations}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ triggerOnReserveNodeCallbacksArgs) (*triggerOnReserveNodeCallbacksResult, error) {
			mu.Lock()
			legacyTriggerCount++
			mu.Unlock()
			return &triggerOnReserveNodeCallbacksResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_reserve_node_callbacks"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnReserveNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
			mu.Lock()
			for _, nodeReservation := range args.NodeReservations {
				key := nodeReservation.Node.NodeID + "/" + nodeReservation.ReservationName
				reserveTriggerCounts[key]++
			}
			mu.Unlock()
			return &triggerNodeCallbackBatchResult{FailureCount: len(args.NodeReservations)}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_reserve_node_callback_batch"},
	)
	env.RegisterWorkflow(sm.pollNodesAndTriggerCallbacks)

	env.ExecuteWorkflow(sm.pollNodesAndTriggerCallbacks)

	workflowErr := env.GetWorkflowError()
	if workflowErr == nil || !strings.Contains(workflowErr.Error(), "failed to trigger on_reserve_node callbacks for 2 node-reservation candidates") {
		t.Fatalf("pollNodesAndTriggerCallbacks error = %v, want reserve callback count", workflowErr)
	}
	if strings.Contains(workflowErr.Error(), "reservation callback failed") {
		t.Fatalf("pollNodesAndTriggerCallbacks error includes an individual activity failure: %v", workflowErr)
	}
	if len(reserveTriggerCounts) != len(nodeReservations) {
		t.Fatalf("reserve callback count = %d, want %d", len(reserveTriggerCounts), len(nodeReservations))
	}
	for _, nodeReservation := range nodeReservations {
		key := nodeReservation.Node.NodeID + "/" + nodeReservation.ReservationName
		if got := reserveTriggerCounts[key]; got != 1 {
			t.Fatalf("reserve callback count for %s = %d, want 1", key, got)
		}
	}
	if legacyTriggerCount != 0 {
		t.Fatalf("legacy reserve callback count = %d, want 0", legacyTriggerCount)
	}
}

func TestPollNodesAndTriggerCallbacksRetriesOnlyRetryableBatchCandidates(t *testing.T) {
	drainedNodes := []*Node{
		{NodeID: "permanent"},
		{NodeID: "retry-success"},
		{NodeID: "retry-failure"},
		{NodeID: "success"},
	}
	var mu sync.Mutex
	legacyTriggerCounts := map[string]int{}
	bulkCallCount := 0

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	sm := newCallbackCandidateTestModule(4)
	env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.OnGetVersion(slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getDrainedNodesArgs) (*getDrainedNodesResult, error) {
			return &getDrainedNodesResult{Nodes: drainedNodes}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnDrainNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
			bulkCallCount++
			if len(args.Nodes) != len(drainedNodes) {
				return nil, temporal.NewNonRetryableApplicationError("unexpected batch size", "test", nil)
			}
			for i, node := range args.Nodes {
				if node.NodeID != drainedNodes[i].NodeID {
					return nil, temporal.NewNonRetryableApplicationError("unexpected batch order", "test", nil)
				}
			}
			return &triggerNodeCallbackBatchResult{FailureCount: 1, RetryIndexes: []int{1, 2}}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callback_batch"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
			mu.Lock()
			legacyTriggerCounts[args.Node.NodeID]++
			mu.Unlock()
			if args.Node.NodeID == "retry-failure" {
				return nil, temporal.NewNonRetryableApplicationError("fallback failed", "test", nil)
			}
			return &triggerOnDrainNodeCallbacksResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callbacks"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getReservedNodesArgs) (*getReservedNodesResult, error) {
			return &getReservedNodesResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
	)
	env.RegisterWorkflow(sm.pollNodesAndTriggerCallbacks)

	env.ExecuteWorkflow(sm.pollNodesAndTriggerCallbacks)

	workflowErr := env.GetWorkflowError()
	if workflowErr == nil || !strings.Contains(workflowErr.Error(), "failed to trigger on_drain_node callbacks for 2 nodes") {
		t.Fatalf("pollNodesAndTriggerCallbacks error = %v, want two drain callback failures", workflowErr)
	}
	if bulkCallCount != 1 {
		t.Fatalf("bulk callback count = %d, want 1", bulkCallCount)
	}
	if len(legacyTriggerCounts) != 2 || legacyTriggerCounts["retry-success"] != 1 || legacyTriggerCounts["retry-failure"] != 1 {
		t.Fatalf("legacy callback counts = %v, want only retry candidates once", legacyTriggerCounts)
	}
}

func TestPollNodesAndTriggerCallbacksCountsExhaustedBulkActivityOnce(t *testing.T) {
	drainedNodes := []*Node{
		{NodeID: "node-1"},
		{NodeID: "node-2"},
		{NodeID: "node-3"},
		{NodeID: "node-4"},
		{NodeID: "node-5"},
	}
	var mu sync.Mutex
	var batchNodeIDs [][]string
	legacyTriggerCount := 0
	reservedNodesCalled := false

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	sm := newCallbackCandidateTestModule(3)
	env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.OnGetVersion(slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getDrainedNodesArgs) (*getDrainedNodesResult, error) {
			return &getDrainedNodesResult{Nodes: drainedNodes}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnDrainNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
			nodeIDs := make([]string, len(args.Nodes))
			for i, node := range args.Nodes {
				nodeIDs[i] = node.NodeID
			}
			mu.Lock()
			batchNodeIDs = append(batchNodeIDs, nodeIDs)
			mu.Unlock()
			if args.Nodes[0].NodeID == "node-1" {
				return nil, temporal.NewNonRetryableApplicationError("bulk activity failed", "test", nil)
			}
			return &triggerNodeCallbackBatchResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callback_batch"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
			mu.Lock()
			legacyTriggerCount++
			mu.Unlock()
			return &triggerOnDrainNodeCallbacksResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callbacks"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getReservedNodesArgs) (*getReservedNodesResult, error) {
			reservedNodesCalled = true
			return &getReservedNodesResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
	)
	env.RegisterWorkflow(sm.pollNodesAndTriggerCallbacks)

	env.ExecuteWorkflow(sm.pollNodesAndTriggerCallbacks)

	workflowErr := env.GetWorkflowError()
	if workflowErr == nil || !strings.Contains(workflowErr.Error(), "failed to trigger on_drain_node callbacks for 3 nodes") {
		t.Fatalf("pollNodesAndTriggerCallbacks error = %v, want three drain callback failures", workflowErr)
	}
	wantBatchNodeIDs := [][]string{{"node-1", "node-2", "node-3"}, {"node-4", "node-5"}}
	if !slices.EqualFunc(batchNodeIDs, wantBatchNodeIDs, slices.Equal[[]string]) {
		t.Fatalf("bulk callback batches = %v, want %v", batchNodeIDs, wantBatchNodeIDs)
	}
	if legacyTriggerCount != 0 {
		t.Fatalf("legacy callback count = %d, want 0", legacyTriggerCount)
	}
	if reservedNodesCalled {
		t.Fatal("reserved-node polling started after drain callback failure")
	}
}

func TestPollNodesAndTriggerCallbacksReturnsLaterQueryError(t *testing.T) {
	drainedNodes := make([]*Node, slurmCallbackCandidatePageSize)
	for i := range drainedNodes {
		drainedNodes[i] = &Node{NodeID: fmt.Sprintf("drained-%03d", i)}
	}

	var mu sync.Mutex
	queryCalls := 0
	drainTriggerCounts := map[string]int{}
	legacyTriggerCount := 0
	reservedNodesCalled := false

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	sm := newCallbackCandidateTestModule(37)
	env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.OnGetVersion(slurmCallbackActivityBatchingVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
	env.RegisterActivityWithOptions(
		func(_ context.Context, args getDrainedNodesArgs) (*getDrainedNodesResult, error) {
			mu.Lock()
			queryCalls++
			mu.Unlock()
			if args.AfterNodeID == "" {
				return &getDrainedNodesResult{Nodes: drainedNodes}, nil
			}
			if args.AfterNodeID != drainedNodes[len(drainedNodes)-1].NodeID {
				return nil, fmt.Errorf("unexpected drained-node cursor %q", args.AfterNodeID)
			}
			return nil, temporal.NewNonRetryableApplicationError("query failed", "test", nil)
		},
		activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ triggerOnDrainNodeCallbacksArgs) (*triggerOnDrainNodeCallbacksResult, error) {
			mu.Lock()
			legacyTriggerCount++
			mu.Unlock()
			return &triggerOnDrainNodeCallbacksResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callbacks"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnDrainNodeCallbackBatchArgs) (*triggerNodeCallbackBatchResult, error) {
			mu.Lock()
			for _, node := range args.Nodes {
				drainTriggerCounts[node.NodeID]++
			}
			mu.Unlock()
			return &triggerNodeCallbackBatchResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/trigger_on_drain_node_callback_batch"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getReservedNodesArgs) (*getReservedNodesResult, error) {
			mu.Lock()
			reservedNodesCalled = true
			mu.Unlock()
			return &getReservedNodesResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
	)
	env.RegisterWorkflow(sm.pollNodesAndTriggerCallbacks)

	env.ExecuteWorkflow(sm.pollNodesAndTriggerCallbacks)

	workflowErr := env.GetWorkflowError()
	if workflowErr == nil || !strings.Contains(workflowErr.Error(), "failed to get drained nodes") {
		t.Fatalf("pollNodesAndTriggerCallbacks error = %v, want drained-node query error", workflowErr)
	}
	if queryCalls != 2 {
		t.Fatalf("get_drained_nodes calls = %d, want 2", queryCalls)
	}
	if len(drainTriggerCounts) != len(drainedNodes) {
		t.Fatalf("drain callback count = %d, want %d", len(drainTriggerCounts), len(drainedNodes))
	}
	if legacyTriggerCount != 0 {
		t.Fatalf("legacy drain callback count = %d, want 0", legacyTriggerCount)
	}
	if reservedNodesCalled {
		t.Fatal("reserved-node polling started after drained-node query failure")
	}
}

func TestSyncNodesTableFromSlurmRoutesSeenNodeRecordingByVersion(t *testing.T) {
	type calls struct {
		compactSeenNodeActivityCalled bool
		legacyPaginationCalled        bool
		legacyPaginationArgs          getNodesWithPaginationArgs
		drainedNodesCalled            bool
		reservedNodesCalled           bool
	}

	setup := func(t *testing.T, version workflow.Version, compactErr error) (*testsuite.TestWorkflowEnvironment, *Module, *calls) {
		t.Helper()

		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		c := &calls{}
		sm := &Module{
			skipRealSync:      true,
			topologyEnabled:   false,
			breakfixBatchSize: 1,
		}

		sm.recordSeenNodesFromSyncFn = temporalutil.NewExecuteActivityFunc[recordSeenNodesFromSyncArgs, recordSeenNodesFromSyncResult](
			"slurm", "record_seen_nodes_from_sync", nil, temporalutil.DefaultFastTimeout)
		sm.getNodesWithPaginationFn = temporalutil.NewExecuteActivityFunc[getNodesWithPaginationArgs, getNodesWithPaginationResult](
			"slurm", "get_nodes_with_pagination", nil, temporalutil.DefaultFastTimeout)
		sm.getDrainedNodesFn = temporalutil.NewExecuteActivityFunc[getDrainedNodesArgs, getDrainedNodesResult](
			"slurm", "get_drained_nodes", nil, temporalutil.DefaultFastTimeout)
		sm.getReservedNodesFn = temporalutil.NewExecuteActivityFunc[getReservedNodesArgs, getReservedNodesResult](
			"slurm", "get_reserved_nodes", nil, temporalutil.DefaultFastTimeout)

		env.OnGetVersion(slurmRecordSeenFromSyncVersion, workflow.DefaultVersion, workflow.Version(1)).Return(version)
		env.OnGetVersion(slurmCallbackCandidatePaginationVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ recordSeenNodesFromSyncArgs) (*recordSeenNodesFromSyncResult, error) {
				c.compactSeenNodeActivityCalled = true
				if compactErr != nil {
					return nil, compactErr
				}
				return &recordSeenNodesFromSyncResult{RecentlySeenNodes: 2, CountSeen: 1, CountUnseen: 1}, nil
			},
			activity.RegisterOptions{Name: "slurm/record_seen_nodes_from_sync"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getNodesWithPaginationArgs) (*getNodesWithPaginationResult, error) {
				c.legacyPaginationCalled = true
				c.legacyPaginationArgs = args
				return &getNodesWithPaginationResult{Nodes: &PaginatedNodes{}}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_nodes_with_pagination"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getDrainedNodesArgs) (*getDrainedNodesResult, error) {
				c.drainedNodesCalled = true
				return &getDrainedNodesResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_drained_nodes"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getReservedNodesArgs) (*getReservedNodesResult, error) {
				c.reservedNodesCalled = true
				return &getReservedNodesResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_reserved_nodes"},
		)
		env.RegisterWorkflow(sm.syncNodesTableFromSlurm)

		return env, sm, c
	}

	for _, tc := range []struct {
		name                string
		version             workflow.Version
		compactErr          error
		wantCompactActivity bool
		wantLegacyActivity  bool
	}{
		{
			name:                "new version uses compact activity",
			version:             workflow.Version(1),
			wantCompactActivity: true,
		},
		{
			name:                "new version continues when compact activity errors",
			version:             workflow.Version(1),
			compactErr:          errors.New("compact activity failed"),
			wantCompactActivity: true,
		},
		{
			name:               "default version uses legacy pagination",
			version:            workflow.DefaultVersion,
			wantLegacyActivity: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, sm, calls := setup(t, tc.version, tc.compactErr)
			env.ExecuteWorkflow(sm.syncNodesTableFromSlurm)

			if !env.IsWorkflowCompleted() {
				t.Fatal("syncNodesTableFromSlurm did not complete")
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("syncNodesTableFromSlurm returned error: %v", err)
			}
			if calls.compactSeenNodeActivityCalled != tc.wantCompactActivity {
				t.Fatalf("compact activity called = %v, want %v", calls.compactSeenNodeActivityCalled, tc.wantCompactActivity)
			}
			if calls.legacyPaginationCalled != tc.wantLegacyActivity {
				t.Fatalf("legacy pagination called = %v, want %v", calls.legacyPaginationCalled, tc.wantLegacyActivity)
			}
			if tc.wantLegacyActivity {
				if calls.legacyPaginationArgs.Page != 1 {
					t.Fatalf("legacy pagination Page = %d, want 1", calls.legacyPaginationArgs.Page)
				}
				if calls.legacyPaginationArgs.PageSize != 4096 {
					t.Fatalf("legacy pagination PageSize = %d, want 4096", calls.legacyPaginationArgs.PageSize)
				}
			}
			if !calls.drainedNodesCalled {
				t.Fatal("get_drained_nodes was not called")
			}
			if !calls.reservedNodesCalled {
				t.Fatal("get_reserved_nodes was not called")
			}
		})
	}
}

func TestOnReserveNodeInvalidReservationPattern(t *testing.T) {
	sm := &Module{}
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("slurm", scriptrt.ModuleFunc(
			"slurm module",
			func() scriptrt.StarDict {
				return sm.ToStarDict()
			},
			sm.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)

	script := `
def handle_reservation(node, reservation_name):
    """Handle reserved node.

    Args:
        node: slurm.Node, the reserved node
        reservation_name: string, the reservation name
    """
    pass

wf = register_workflow(handle_reservation)
slurm.on_reserve_node("test_cb", wf, "[invalid")
`
	_, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: script})
	if err == nil {
		t.Fatal("expected error for invalid reservation_pattern, got nil")
	}
	if !strings.Contains(err.Error(), "invalid reservation_pattern") {
		t.Errorf("expected error to contain 'invalid reservation_pattern', got: %v", err)
	}
}

// A caller can resolve the CLI host and its time zone once and reuse them across many nodes.
// Reimplementing GetRecentDrainEventsVia as a passthrough to GetRecentDrainEvents would restore
// the per-node setup cost, so pin the command count: 2 setup + 1 sacctmgr per node.
func TestDrainEventSetupResolvesOncePerRun(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	scontrolNode := &noderegistry.DatacenterNode{
		DatacenterNodeID: "scontrol-node-id",
		Hostname:         "scontrol-node",
		Tags:             []string{"scontrol-host"},
		Sync:             noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent},
	}
	mockExecutor := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
		commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
			NodeID: "scontrol-node-id", Command: "which", Args: []string{"scontrol"},
		}): {Result: &command.ExecuteCommandResult{ExitCode: 0}},
		commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
			NodeID: "scontrol-node-id", Command: "timedatectl", Args: []string{"show", "--property=Timezone"},
		}): {Result: &command.ExecuteCommandResult{ExitCode: 0, Stdout: "Timezone=America/Los_Angeles\n"}},
	})
	module := &Module{
		command:         mockExecutor,
		noderegistry:    &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{scontrolNode}},
		scontrolNodeTag: "scontrol-host",
	}

	nodeIDs := []string{"nvl72D008-T01", "nvl72D008-T02", "nvl72D008-T03"}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		availableNode, err := module.GetScontrolNode(ctx, false)
		if err != nil {
			return err
		}
		timeZone, err := module.NodeTimeZone(ctx, availableNode)
		if err != nil {
			return err
		}
		for _, nodeID := range nodeIDs {
			if _, err := module.GetRecentDrainEventsVia(ctx, availableNode, timeZone, nodeID, time.Time{}, time.Time{}, 1); err != nil {
				return err
			}
		}
		return nil
	})

	if !env.IsWorkflowCompleted() {
		t.Fatalf("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow returned error: %v", err)
	}
	// 1 which + 1 timedatectl + 1 sacctmgr per node. Per-node setup would make this 9.
	if got := mockExecutor.GetExecuteCommandCallCount(); got != 2+len(nodeIDs) {
		t.Fatalf("ExecuteCommand calls = %d, want %d (setup must be resolved once per run)", got, 2+len(nodeIDs))
	}
}

// A caller that passes an unresolved node or time zone must be rejected rather than panicking
// inside workflow code. Assert the guard's own message, not just that an error came back: the test
// environment surfaces a panic as a workflow error too, so "err != nil" alone cannot tell a clean
// rejection from the nil dereference the guard exists to prevent.
func TestGetRecentDrainEventsViaRejectsUnresolvedSetup(t *testing.T) {
	tests := []struct {
		name     string
		node     *noderegistry.DatacenterNode
		timeZone *time.Location
	}{
		{name: "nil node", node: nil, timeZone: time.UTC},
		{name: "nil time zone", node: &noderegistry.DatacenterNode{DatacenterNodeID: "scontrol-node-id"}, timeZone: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			module := &Module{}

			// A non-zero start reaches start.In(timeZone), which is where an unguarded nil time
			// zone would panic. Fixed rather than time.Now() so the workflow stays deterministic.
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := module.GetRecentDrainEventsVia(ctx, tt.node, tt.timeZone, "nvl72D008-T01", start, time.Time{}, 1)
				return err
			})

			if !env.IsWorkflowCompleted() {
				t.Fatalf("workflow did not complete")
			}
			err := env.GetWorkflowError()
			if err == nil {
				t.Fatalf("GetRecentDrainEventsVia(%s) error = nil, want an error", tt.name)
			}
			if !strings.Contains(err.Error(), "requires a resolved scontrol node and time zone") {
				t.Fatalf("GetRecentDrainEventsVia(%s) error = %v, want the guard's rejection", tt.name, err)
			}
		})
	}
}

// the summary read pages and syncs like the full read, and carries the
// projected fields through the activity boundary
func TestGetAllNodeSummariesPaged(t *testing.T) {
	t.Parallel()
	var testSuite testsuite.WorkflowTestSuite
	env := testSuite.NewTestWorkflowEnvironment()
	const total = 2592
	var pageCalls []getNodesWithPaginationArgs
	sm := &Module{
		getNodeSummariesFn: temporalutil.NewExecuteActivityFunc[getNodesWithPaginationArgs, getNodeSummariesResult](
			"slurm", "get_node_summaries_with_pagination", nil, temporalutil.DefaultFastTimeout),
		getLastUpdateTimeFn: temporalutil.NewExecuteActivityFunc[getLastUpdateTimeArgs, getLastUpdateTimeResult](
			"slurm", "get_last_update_time", nil, temporalutil.DefaultFastTimeout),
		pollUntilLastUpdateAfterFn: temporalutil.NewExecuteActivityFunc[checkIfLastUpdateAfterArgs, checkIfLastUpdateAfterResult](
			"slurm", "poll_until_last_update_after", nil, temporalutil.DefaultFastTimeout),
	}
	env.RegisterActivityWithOptions(
		func(_ context.Context, args getNodesWithPaginationArgs) (*getNodeSummariesResult, error) {
			pageCalls = append(pageCalls, args)
			start := min((args.Page-1)*args.PageSize, total)
			end := min(start+args.PageSize, total)
			nodes := make([]*NodeSummary, 0, end-start)
			for i := start; i < end; i++ {
				nodes = append(nodes, &NodeSummary{NodeID: fmt.Sprintf("node%05d", i), ScontrolState: []string{"IDLE"}, ActiveReservations: []string{"r"}, Reason: "why"})
			}
			return &getNodeSummariesResult{Nodes: nodes, Total: total}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_node_summaries_with_pagination"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ getLastUpdateTimeArgs) (*getLastUpdateTimeResult, error) {
			return &getLastUpdateTimeResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/get_last_update_time"},
	)
	syncs := 0
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ checkIfLastUpdateAfterArgs) (*checkIfLastUpdateAfterResult, error) {
			syncs++
			return &checkIfLastUpdateAfterResult{}, nil
		},
		activity.RegisterOptions{Name: "slurm/poll_until_last_update_after"},
	)

	env.ExecuteWorkflow(func(ctx workflow.Context) ([]*NodeSummary, error) {
		return sm.GetAllNodeSummariesPaged(ctx, NodeFilters{}, true, 1000)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("GetAllNodeSummariesPaged: %v", err)
	}
	var got []*NodeSummary
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatalf("result: %v", err)
	}
	if len(got) != total || len(pageCalls) != 3 {
		t.Fatalf("summaries = %d in %d pages, want %d in 3", len(got), len(pageCalls), total)
	}
	if syncs != 1 {
		t.Errorf("sync waits = %d, want one before the first page", syncs)
	}
	node := got[7].AsNode()
	if node.NodeID != "node00007" || node.Reason != "why" || len(node.ScontrolState) != 1 || len(node.ActiveReservations) != 1 {
		t.Errorf("widened node = %+v, want the summary's fields", node)
	}
}

func TestGetAllNodes(t *testing.T) {
	makeNodes := func(count int) []*Node {
		nodes := make([]*Node, 0, count)
		for i := 1; i <= count; i++ {
			nodes = append(nodes, &Node{NodeID: fmt.Sprintf("node%05d", i)})
		}
		return nodes
	}

	setup := func(t *testing.T, nodes []*Node, errOnPage int) (*testsuite.TestWorkflowEnvironment, *Module, *[]getNodesWithPaginationArgs) {
		t.Helper()
		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		var pageCalls []getNodesWithPaginationArgs
		sm := &Module{
			getNodesWithPaginationFn: temporalutil.NewExecuteActivityFunc[getNodesWithPaginationArgs, getNodesWithPaginationResult](
				"slurm", "get_nodes_with_pagination", nil, temporalutil.DefaultFastTimeout),
		}
		env.RegisterActivityWithOptions(
			func(_ context.Context, args getNodesWithPaginationArgs) (*getNodesWithPaginationResult, error) {
				pageCalls = append(pageCalls, args)
				if errOnPage > 0 && args.Page == errOnPage {
					return nil, fmt.Errorf("page %d unavailable", args.Page)
				}
				start := min((args.Page-1)*args.PageSize, len(nodes))
				end := min(start+args.PageSize, len(nodes))
				return &getNodesWithPaginationResult{
					Nodes: &PaginatedNodes{Nodes: nodes[start:end], Total: len(nodes)},
				}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_nodes_with_pagination"},
		)
		return env, sm, &pageCalls
	}

	t.Run("aggregates every page", func(t *testing.T) {
		nodes := makeNodes(NodeReadPageSize*2 + 1)
		env, sm, pageCalls := setup(t, nodes, 0)

		env.ExecuteWorkflow(func(ctx workflow.Context) ([]*Node, error) {
			return sm.GetAllNodes(ctx, NodeFilters{}, false)
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("GetAllNodes: %v", err)
		}
		var got []*Node
		if err := env.GetWorkflowResult(&got); err != nil {
			t.Fatalf("result: %v", err)
		}
		if len(got) != len(nodes) {
			t.Fatalf("nodes = %d, want %d across the pages", len(got), len(nodes))
		}
		if got[0].NodeID != nodes[0].NodeID || got[len(got)-1].NodeID != nodes[len(nodes)-1].NodeID {
			t.Errorf("page order not preserved: first %s last %s", got[0].NodeID, got[len(got)-1].NodeID)
		}
		if len(*pageCalls) != 3 {
			t.Fatalf("page reads = %d, want 3", len(*pageCalls))
		}
		for i, call := range *pageCalls {
			if call.Page != i+1 || call.PageSize != NodeReadPageSize {
				t.Errorf("read %d = page %d size %d, want page %d size %d", i, call.Page, call.PageSize, i+1, NodeReadPageSize)
			}
		}
	})

	t.Run("paged read of 2592 nodes is three pages syncing once", func(t *testing.T) {
		nodes := makeNodes(2592)
		env, sm, pageCalls := setup(t, nodes, 0)
		syncs := 0
		sm.getLastUpdateTimeFn = temporalutil.NewExecuteActivityFunc[getLastUpdateTimeArgs, getLastUpdateTimeResult](
			"slurm", "get_last_update_time", nil, temporalutil.DefaultFastTimeout)
		sm.pollUntilLastUpdateAfterFn = temporalutil.NewExecuteActivityFunc[checkIfLastUpdateAfterArgs, checkIfLastUpdateAfterResult](
			"slurm", "poll_until_last_update_after", nil, temporalutil.DefaultFastTimeout)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getLastUpdateTimeArgs) (*getLastUpdateTimeResult, error) {
				return &getLastUpdateTimeResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_last_update_time"},
		)
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ checkIfLastUpdateAfterArgs) (*checkIfLastUpdateAfterResult, error) {
				syncs++
				return &checkIfLastUpdateAfterResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/poll_until_last_update_after"},
		)

		env.ExecuteWorkflow(func(ctx workflow.Context) ([]*Node, error) {
			return sm.GetAllNodesPaged(ctx, NodeFilters{}, true, 1000)
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("GetAllNodesPaged: %v", err)
		}
		var got []*Node
		if err := env.GetWorkflowResult(&got); err != nil {
			t.Fatalf("result: %v", err)
		}
		if len(got) != len(nodes) || len(*pageCalls) != 3 {
			t.Fatalf("nodes = %d in %d pages, want %d in 3", len(got), len(*pageCalls), len(nodes))
		}
		for i, call := range *pageCalls {
			if call.PageSize != 1000 {
				t.Errorf("read %d page size = %d, want 1000", i, call.PageSize)
			}
		}
		if syncs != 1 {
			t.Errorf("sync waits = %d, want one before the first page", syncs)
		}
	})

	t.Run("empty population reads one page", func(t *testing.T) {
		env, sm, pageCalls := setup(t, nil, 0)

		env.ExecuteWorkflow(func(ctx workflow.Context) ([]*Node, error) {
			return sm.GetAllNodes(ctx, NodeFilters{}, false)
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("GetAllNodes: %v", err)
		}
		var got []*Node
		if err := env.GetWorkflowResult(&got); err != nil {
			t.Fatalf("result: %v", err)
		}
		if len(got) != 0 || len(*pageCalls) != 1 {
			t.Errorf("nodes = %d, page reads = %d; want an empty result from a single read", len(got), len(*pageCalls))
		}
	})

	t.Run("a failed page fails the read", func(t *testing.T) {
		env, sm, _ := setup(t, makeNodes(NodeReadPageSize+1), 2)

		env.ExecuteWorkflow(func(ctx workflow.Context) ([]*Node, error) {
			return sm.GetAllNodes(ctx, NodeFilters{}, false)
		})
		if env.GetWorkflowError() == nil {
			t.Error("a failed page returned a partial population instead of an error")
		}
	})
}

func TestGetActiveReservationsWorkflowMethod(t *testing.T) {
	setup := func(t *testing.T, reservations []*Reservation, activityErr error) (*testsuite.TestWorkflowEnvironment, *Module) {
		t.Helper()
		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		sm := &Module{
			getActiveReservationsFn: temporalutil.NewExecuteActivityFunc[getActiveReservationsArgs, getActiveReservationsResult](
				"slurm", "get_active_reservations", nil, temporalutil.DefaultFastTimeout),
		}
		env.RegisterActivityWithOptions(
			func(_ context.Context, _ getActiveReservationsArgs) (*getActiveReservationsResult, error) {
				if activityErr != nil {
					return nil, activityErr
				}
				return &getActiveReservationsResult{Reservations: reservations}, nil
			},
			activity.RegisterOptions{Name: "slurm/get_active_reservations"},
		)
		return env, sm
	}

	t.Run("returns the reservations", func(t *testing.T) {
		env, sm := setup(t, []*Reservation{{Name: "resv_a"}, {Name: "resv_b"}}, nil)
		env.ExecuteWorkflow(func(ctx workflow.Context) ([]*Reservation, error) {
			return sm.GetActiveReservations(ctx)
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("GetActiveReservations: %v", err)
		}
		var got []*Reservation
		if err := env.GetWorkflowResult(&got); err != nil {
			t.Fatalf("result: %v", err)
		}
		if len(got) != 2 || got[0].Name != "resv_a" || got[1].Name != "resv_b" {
			t.Errorf("reservations = %+v, want resv_a and resv_b", got)
		}
	})

	t.Run("propagates read errors", func(t *testing.T) {
		env, sm := setup(t, nil, fmt.Errorf("scontrol unavailable"))
		env.ExecuteWorkflow(func(ctx workflow.Context) ([]*Reservation, error) {
			return sm.GetActiveReservations(ctx)
		})
		if env.GetWorkflowError() == nil {
			t.Error("a reservation read error was swallowed")
		}
	})
}

// eventRecordingExecutor logs commands beside the stale marks so tests can pin their order
type eventRecordingExecutor struct {
	*commandtest.MockCommandExecutor
	events *[]string
}

func (e eventRecordingExecutor) ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	*e.events = append(*e.events, "command "+args.NodeID)
	return e.MockCommandExecutor.ExecuteCommand(ctx, args)
}

// carriedError is an error that crossed the workflow boundary as text, keeping
// the one sentinel identity the tests check
type carriedError struct {
	text       string
	notStarted bool
}

func (e *carriedError) Error() string { return e.text }

func (e *carriedError) Is(target error) bool {
	return e.notStarted && target == ErrScontrolNotStarted
}

func TestRunScontrolUpdates(t *testing.T) {
	const script = "(\n  timeout 30 $(which scontrol) update 'a=b' || exit 1\n)\n"
	tagged := func(id string) *noderegistry.DatacenterNode {
		return &noderegistry.DatacenterNode{
			ClusterID: "test-cluster", DatacenterNodeID: id, Hostname: id, Tags: []string{"scontrol-host"},
			Sync: noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent},
		}
	}
	untagged := tagged("untagged")
	untagged.Tags = nil

	// markErrOn is the 1-based stale mark that fails, zero for none
	run := func(t *testing.T, nodes []*noderegistry.DatacenterNode, response *commandtest.MockCommandResponse, markErrOn int, markErr error) (*command.ExecuteCommandResult, []string, *commandtest.MockCommandExecutor, error) {
		t.Helper()
		var testSuite testsuite.WorkflowTestSuite
		env := testSuite.NewTestWorkflowEnvironment()
		var events []string
		marks := 0
		env.RegisterActivityWithOptions(
			func(_ context.Context, args markNodesAsStaleArgs) (*markNodesAsStaleResult, error) {
				events = append(events, "stale "+strings.Join(args.NodeIDs, ","))
				marks++
				if marks >= markErrOn && markErrOn > 0 {
					return nil, markErr
				}
				return &markNodesAsStaleResult{}, nil
			},
			activity.RegisterOptions{Name: "slurm/mark_nodes_as_stale"},
		)
		mock := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
			commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{NodeID: "scontrol-1", Command: script, Timeout: 90 * time.Second}): response,
		})
		sm := &Module{
			clusterID:       "test-cluster",
			command:         eventRecordingExecutor{MockCommandExecutor: mock, events: &events},
			noderegistry:    &noderegistry.MockNodeRegistry{Nodes: nodes},
			scontrolNodeTag: "scontrol-host",
			markNodesAsStaleFn: temporalutil.NewExecuteActivityFunc[markNodesAsStaleArgs, markNodesAsStaleResult](
				"slurm", "mark_nodes_as_stale", nil, temporalutil.DefaultFastTimeout),
		}
		// a workflow error drops the result, so the error travels as text beside it
		type outcome struct {
			Result     *command.ExecuteCommandResult
			Err        string
			NotStarted bool
		}
		env.ExecuteWorkflow(func(ctx workflow.Context) (outcome, error) {
			result, err := sm.RunScontrolUpdates(ctx, []string{"n1", "n2"}, script, 90*time.Second)
			if err != nil {
				return outcome{Result: result, Err: err.Error(), NotStarted: errors.Is(err, ErrScontrolNotStarted)}, nil
			}
			return outcome{Result: result}, nil
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow: %v", err)
		}
		var got outcome
		if err := env.GetWorkflowResult(&got); err != nil {
			t.Fatalf("workflow result: %v", err)
		}
		if got.Err != "" {
			return got.Result, events, mock, &carriedError{text: got.Err, notStarted: got.NotStarted}
		}
		return got.Result, events, mock, nil
	}
	wantEvents := func(t *testing.T, got []string, want ...string) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("events = %v, want %v", got, want)
		}
	}

	t.Run("marks stale around one command on the first tagged host without a probe", func(t *testing.T) {
		result, events, mock, err := run(t, []*noderegistry.DatacenterNode{untagged, tagged("scontrol-1"), tagged("scontrol-2")},
			&commandtest.MockCommandResponse{Result: &command.ExecuteCommandResult{Stdout: "group n[1-2] exit=0\n"}}, 0, nil)
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if result.Stdout != "group n[1-2] exit=0\n" {
			t.Errorf("stdout = %q", result.Stdout)
		}
		wantEvents(t, events, "stale n1,n2", "command scontrol-1", "stale n1,n2")
		if got := mock.GetExecuteCommandCallCount(); got != 1 {
			t.Errorf("commands = %d, want 1: a probe would be a second command", got)
		}
		mock.AssertExecuteCommandCalledWithArgs(t, command.ExecuteCommandArgs{NodeID: "scontrol-1", Command: script, Timeout: 90 * time.Second})
	})

	t.Run("a non-zero exit is a result and still marks stale after", func(t *testing.T) {
		result, events, _, err := run(t, []*noderegistry.DatacenterNode{tagged("scontrol-1")},
			&commandtest.MockCommandResponse{Result: &command.ExecuteCommandResult{ExitCode: 3, Stdout: "group n[1-2] exit=3\n"}}, 0, nil)
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if result.ExitCode != 3 {
			t.Errorf("exit code = %d, want 3", result.ExitCode)
		}
		wantEvents(t, events, "stale n1,n2", "command scontrol-1", "stale n1,n2")
	})

	t.Run("a failed mark after the script returns the result with the error", func(t *testing.T) {
		result, events, _, err := run(t, []*noderegistry.DatacenterNode{tagged("scontrol-1")},
			&commandtest.MockCommandResponse{Result: &command.ExecuteCommandResult{Stdout: "group n[1-2] exit=0\n"}}, 2, fmt.Errorf("db down"))
		if err == nil || !strings.Contains(err.Error(), "db down") {
			t.Errorf("err = %v, want the mark failure", err)
		}
		if result == nil || result.Stdout != "group n[1-2] exit=0\n" {
			t.Errorf("result = %+v, want the script's result alongside the error", result)
		}
		if len(events) < 3 || events[1] != "command scontrol-1" {
			t.Errorf("events = %v, want the command between the marks", events)
		}
	})

	t.Run("a transport failure is an error and still marks stale after", func(t *testing.T) {
		t.Parallel()
		_, events, _, err := run(t, []*noderegistry.DatacenterNode{tagged("scontrol-1")},
			&commandtest.MockCommandResponse{Error: fmt.Errorf("connection lost")}, 0, nil)
		if err == nil || !strings.Contains(err.Error(), "connection lost") {
			t.Errorf("err = %v, want the transport failure", err)
		}
		if errors.Is(err, ErrScontrolNotStarted) {
			t.Errorf("err = %v, want no sentinel once the command started", err)
		}
		wantEvents(t, events, "stale n1,n2", "command scontrol-1", "stale n1,n2")
	})

	t.Run("no tagged host is an error and still marks stale after", func(t *testing.T) {
		t.Parallel()
		_, events, _, err := run(t, []*noderegistry.DatacenterNode{untagged}, &commandtest.MockCommandResponse{}, 0, nil)
		if err == nil || !strings.Contains(err.Error(), "no scontrol host") {
			t.Errorf("err = %v, want no scontrol host", err)
		}
		if !errors.Is(err, ErrScontrolNotStarted) {
			t.Errorf("err = %v, want the not-started sentinel: no command was sent", err)
		}
		wantEvents(t, events, "stale n1,n2", "stale n1,n2")
	})

	t.Run("a failed first mark runs nothing", func(t *testing.T) {
		t.Parallel()
		_, events, mock, err := run(t, []*noderegistry.DatacenterNode{tagged("scontrol-1")}, &commandtest.MockCommandResponse{}, 1, fmt.Errorf("db down"))
		if err == nil || !strings.Contains(err.Error(), "db down") {
			t.Errorf("err = %v, want the mark failure", err)
		}
		if !errors.Is(err, ErrScontrolNotStarted) {
			t.Errorf("err = %v, want the not-started sentinel", err)
		}
		// the activity retries its own failure, so only the absence of a command is pinned
		if slices.Contains(events, "command scontrol-1") || mock.GetExecuteCommandCallCount() != 0 {
			t.Errorf("events = %v, want no command after a failed first mark", events)
		}
	})
}

func TestScontrolInvocation(t *testing.T) {
	for _, tc := range []struct {
		useSudo bool
		want    string
	}{
		{useSudo: true, want: "sudo $(which scontrol)"},
		{useSudo: false, want: "$(which scontrol)"},
	} {
		t.Run(fmt.Sprintf("sudo=%t", tc.useSudo), func(t *testing.T) {
			var testSuite testsuite.WorkflowTestSuite
			env := testSuite.NewTestWorkflowEnvironment()
			sm := &Module{useSudo: tc.useSudo}
			env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) { return sm.ScontrolInvocation(ctx) })
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow: %v", err)
			}
			var got string
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatalf("workflow result: %v", err)
			}
			if got != tc.want {
				t.Errorf("invocation = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestScontrolHostFiltersAreShared(t *testing.T) {
	sm := &Module{clusterID: "test-cluster", scontrolNodeTag: "scontrol-host"}
	wantFilters := noderegistry.ListNodesWithFiltersArgs{
		ClusterIDs: []string{"test-cluster"},
		SyncStatus: noderegistry.SyncStatusCurrent,
		Page:       1,
		PageSize:   10,
		Randomize:  true,
		Tags:       []string{"scontrol-host"},
	}
	if got := sm.scontrolHostFilters(); !reflect.DeepEqual(got, wantFilters) {
		t.Errorf("filters = %+v, want %+v", got, wantFilters)
	}

	node := &noderegistry.DatacenterNode{
		ClusterID: "test-cluster", DatacenterNodeID: "scontrol-1", Tags: []string{"scontrol-host"},
		Sync: noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent},
	}
	mock := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
		commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{NodeID: "scontrol-1", Command: "which", Args: []string{"scontrol"}}): {
			Result: &command.ExecuteCommandResult{},
		},
	})
	sm.command = mock
	sm.noderegistry = &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{node}}
	var testSuite testsuite.WorkflowTestSuite
	env := testSuite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		got, err := sm.GetScontrolNode(ctx, false)
		if err != nil {
			return "", err
		}
		return got.DatacenterNodeID, nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	var id string
	if err := env.GetWorkflowResult(&id); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if id != "scontrol-1" {
		t.Errorf("host = %q, want scontrol-1", id)
	}
}
