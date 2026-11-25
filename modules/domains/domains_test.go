// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package domains

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	topo "github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type staticTopologyProvider struct {
	hierarchy *topo.Hierarchy
	err       error
}

func (p staticTopologyProvider) GetHostnamesInDomain(context.Context, string, string) ([]string, error) {
	return nil, nil
}

func (p staticTopologyProvider) GetTopologyHierarchyCtx(context.Context) (*topo.Hierarchy, error) {
	return p.hierarchy, p.err
}

func TestActivitiesGetRacksInDomain(t *testing.T) {
	hierarchy, err := topo.NewHierarchy([]topo.NodeLocation{
		{NodeName: "domain-a-rack-02-node-02", DomainName: "domain-a", RackName: "domain-a-rack-02"},
		{NodeName: "domain-a-rack-01-node-01", DomainName: "domain-a", RackName: "domain-a-rack-01"},
		{NodeName: "domain-a-rack-02-node-01", DomainName: "domain-a", RackName: "domain-a-rack-02"},
		{NodeName: "domain-b-rack-01-node-01", DomainName: "domain-b", RackName: "domain-b-rack-01"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() failed: %v", err)
	}

	a := &activities{topology: staticTopologyProvider{hierarchy: hierarchy}}
	result, err := a.getRacksInDomain(t.Context(), getRacksArgs{DomainName: "domain-a"})
	if err != nil {
		t.Fatalf("getRacksInDomain() failed: %v", err)
	}
	if len(result.Racks) != 2 {
		t.Fatalf("racks = %v, want 2 entries", result.Racks)
	}
	if got := result.Racks[0]; got.DomainName != "domain-a" || got.Name != "domain-a-rack-01" || !slices.Equal(got.Hostnames, []string{"domain-a-rack-01-node-01"}) {
		t.Fatalf("first rack = %+v", got)
	}
	wantRackTwoNodes := []string{"domain-a-rack-02-node-01", "domain-a-rack-02-node-02"}
	if got := result.Racks[1]; got.DomainName != "domain-a" || got.Name != "domain-a-rack-02" || !slices.Equal(got.Hostnames, wantRackTwoNodes) {
		t.Fatalf("second rack = %+v, want nodes %v", got, wantRackTwoNodes)
	}

	flatHierarchy, err := topo.NewHierarchy([]topo.NodeLocation{
		{NodeName: "rack-a-node-02", DomainName: "rack-a", RackName: "rack-a"},
		{NodeName: "rack-a-node-01", DomainName: "rack-a", RackName: "rack-a"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy(flat) failed: %v", err)
	}
	flatActivities := &activities{topology: staticTopologyProvider{hierarchy: flatHierarchy}}
	flatResult, err := flatActivities.getRacksInDomain(t.Context(), getRacksArgs{DomainName: "rack-a"})
	if err != nil {
		t.Fatalf("getRacksInDomain(flat) failed: %v", err)
	}
	wantFlatNodes := []string{"rack-a-node-01", "rack-a-node-02"}
	if len(flatResult.Racks) != 1 || flatResult.Racks[0].Name != "rack-a" || !slices.Equal(flatResult.Racks[0].Hostnames, wantFlatNodes) {
		t.Fatalf("flat racks = %+v, want one rack with nodes %v", flatResult.Racks, wantFlatNodes)
	}

	domainOnlyHierarchy, err := topo.NewHierarchy([]topo.NodeLocation{
		{NodeName: "node-01", DomainName: "domain-only"},
		{NodeName: "node-02", DomainName: "domain-only"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy(domain-only) failed: %v", err)
	}
	domainOnlyActivities := &activities{topology: staticTopologyProvider{hierarchy: domainOnlyHierarchy}}
	domainOnlyResult, err := domainOnlyActivities.getRacksInDomain(t.Context(), getRacksArgs{DomainName: "domain-only"})
	if err != nil {
		t.Fatalf("getRacksInDomain(domain-only) failed: %v", err)
	}
	if len(domainOnlyResult.Racks) != 0 {
		t.Fatalf("domain-only racks = %+v, want no racks", domainOnlyResult.Racks)
	}
}

func TestActivitiesGetRacksInDomainRejectsInvalidTopology(t *testing.T) {
	providerErr := errors.New("topology unavailable")
	emptyHierarchy, err := topo.NewHierarchy(nil)
	if err != nil {
		t.Fatalf("NewHierarchy(empty) failed: %v", err)
	}
	tests := []struct {
		name          string
		activities    activities
		domainName    string
		wantContains  string
		wantErr       error
		wantErrorType string
	}{
		{name: "domain name is required", domainName: "", wantContains: "domain name is required", wantErrorType: "InvalidArgument"},
		{name: "provider is required", domainName: "domain-a", wantContains: "topology provider is unavailable", wantErrorType: "MissingDependency"},
		{
			name:         "provider error is propagated",
			activities:   activities{topology: staticTopologyProvider{err: providerErr}},
			domainName:   "domain-a",
			wantContains: "failed to get topology hierarchy",
			wantErr:      providerErr,
		},
		{
			name:         "nil hierarchy is rejected",
			activities:   activities{topology: staticTopologyProvider{}},
			domainName:   "domain-a",
			wantContains: "topology provider returned no hierarchy",
		},
		{
			name:         "unknown domain is rejected",
			activities:   activities{topology: staticTopologyProvider{hierarchy: emptyHierarchy}},
			domainName:   "domain-a",
			wantContains: `domain "domain-a" is not present in the topology hierarchy`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.activities.getRacksInDomain(t.Context(), getRacksArgs{DomainName: tt.domainName})
			if err == nil || !strings.Contains(err.Error(), tt.wantContains) {
				t.Fatalf("getRacksInDomain() error = %v, want containing %q", err, tt.wantContains)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("getRacksInDomain() error = %v, want wrapping %v", err, tt.wantErr)
			}
			if tt.wantErrorType != "" {
				var applicationErr interface {
					NonRetryable() bool
					Type() string
				}
				if !errors.As(err, &applicationErr) {
					t.Fatalf("getRacksInDomain() error = %T, want an application error", err)
				}
				if !applicationErr.NonRetryable() || applicationErr.Type() != tt.wantErrorType {
					t.Fatalf("getRacksInDomain() error = (non-retryable %v, type %q), want (true, %q)", applicationErr.NonRetryable(), applicationErr.Type(), tt.wantErrorType)
				}
			}
		})
	}
}

func TestModuleExposesRackTopologyAPI(t *testing.T) {
	bindings := (&Module{}).ToStarDict()
	if bindings["get_racks"] == nil {
		t.Fatal("domains.get_racks binding is missing")
	}

	attrs := (&RackResult{}).Attrs()
	if attrs["hostnames"] == nil {
		t.Fatal("RackResult.hostnames attribute is missing")
	}
}

func TestPerformOnDomain(t *testing.T) {
	tests := []struct {
		name              string
		hostname          string
		excludeTriggering bool
		timeout           time.Duration
		domainNodes       []string
		permanentFails    map[string]error
		failUntilAttempt  map[string]int
		wantSucceeded     []string
		wantFailed        []string
	}{
		{
			name:              "all nodes succeed",
			hostname:          "nvl72D001-T03",
			excludeTriggering: true,
			timeout:           defaultPerformTimeout,
			domainNodes:       []string{"nvl72D001-T01", "nvl72D001-T02", "nvl72D001-T03"},
			wantSucceeded:     []string{"nvl72D001-T01", "nvl72D001-T02"},
		},
		{
			name:              "exclude_triggering false includes all nodes",
			hostname:          "nvl72D001-T03",
			excludeTriggering: false,
			timeout:           defaultPerformTimeout,
			domainNodes:       []string{"nvl72D001-T01", "nvl72D001-T02", "nvl72D001-T03"},
			wantSucceeded:     []string{"nvl72D001-T01", "nvl72D001-T02", "nvl72D001-T03"},
		},
		{
			name:              "transient failure succeeds on retry",
			hostname:          "nvl72D001-T03",
			excludeTriggering: true,
			timeout:           defaultPerformTimeout,
			domainNodes:       []string{"nvl72D001-T01", "nvl72D001-T02", "nvl72D001-T03"},
			failUntilAttempt:  map[string]int{"nvl72D001-T02": 2},
			wantSucceeded:     []string{"nvl72D001-T01", "nvl72D001-T02"},
		},
		{
			name:              "permanent failure returns in failed list",
			hostname:          "nvl72D001-T03",
			excludeTriggering: true,
			timeout:           2 * time.Minute,
			domainNodes:       []string{"nvl72D001-T01", "nvl72D001-T02", "nvl72D001-T03"},
			permanentFails:    map[string]error{"nvl72D001-T02": fmt.Errorf("Slurm down")},
			wantSucceeded:     []string{"nvl72D001-T01"},
			wantFailed:        []string{"nvl72D001-T02"},
		},
		{
			name:              "multiple transient failures succeed on different retries",
			hostname:          "nvl72D001-T03",
			excludeTriggering: true,
			timeout:           defaultPerformTimeout,
			domainNodes:       []string{"nvl72D001-T01", "nvl72D001-T02", "nvl72D001-T03", "nvl72D001-T04"},
			failUntilAttempt: map[string]int{
				"nvl72D001-T01": 2,
				"nvl72D001-T04": 3,
			},
			wantSucceeded: []string{"nvl72D001-T02", "nvl72D001-T01", "nvl72D001-T04"},
		},
		{
			name:              "mix of transient and permanent failures",
			hostname:          "nvl72D001-T03",
			excludeTriggering: true,
			timeout:           2 * time.Minute,
			domainNodes:       []string{"nvl72D001-T01", "nvl72D001-T02", "nvl72D001-T03", "nvl72D001-T04"},
			failUntilAttempt:  map[string]int{"nvl72D001-T01": 2},
			permanentFails:    map[string]error{"nvl72D001-T04": fmt.Errorf("Slurm down")},
			wantSucceeded:     []string{"nvl72D001-T02", "nvl72D001-T01"},
			wantFailed:        []string{"nvl72D001-T04"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			testFn, succeeded := makeTestCallable(tc.permanentFails, tc.failUntilAttempt)

			getNodesActivity := func(_ context.Context, _ getNodesArgs) (*getNodesResult, error) {
				return &getNodesResult{Hostnames: tc.domainNodes}, nil
			}

			m := &Module{
				clusterID: func() string { return "test-cluster" },
				getNodesInDomainFn: temporalutil.RegisterActivity(
					worker.NewMockWorker(), "domains", "get_nodes",
					getNodesActivity, temporalutil.DefaultFastTimeout,
				),
			}

			var performResult *PerformResult
			testWorkflow := func(ctx workflow.Context) error {
				t := &starlark.Thread{}
				var err error
				performResult, err = m.performOnDomain(ctx, t, "test-cluster", tc.hostname, testFn, tc.excludeTriggering, tc.timeout)
				return err
			}

			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			env.RegisterWorkflow(testWorkflow)
			env.RegisterActivityWithOptions(getNodesActivity, activity.RegisterOptions{
				Name: "domains/get_nodes",
			})

			env.ExecuteWorkflow(testWorkflow)

			assert.NoError(t, env.GetWorkflowError())
			assert.NotNil(t, performResult)
			assert.ElementsMatch(t, tc.wantSucceeded, performResult.Succeeded)
			if len(tc.wantFailed) > 0 {
				assert.ElementsMatch(t, tc.wantFailed, performResult.Failed)
			} else {
				assert.Empty(t, performResult.Failed)
			}
			assert.ElementsMatch(t, tc.wantSucceeded, *succeeded)
		})
	}
}

func TestCancelWorkflowsVisibilityQueryTenantScope(t *testing.T) {
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")

	nonDefaultQuery := cancelWorkflowsVisibilityQuery("break_fix.star", tenantA)
	if !strings.Contains(nonDefaultQuery, `TenantUUID = "`+tenantA.String()+`"`) {
		t.Fatalf("non-default tenant query %q does not include TenantUUID", nonDefaultQuery)
	}
	if !strings.Contains(nonDefaultQuery, `ScriptWorkflowName STARTS_WITH 'break_fix.star'`) {
		t.Fatalf("query %q does not include script-name filter", nonDefaultQuery)
	}
	quotedQuery := cancelWorkflowsVisibilityQuery("break'fix.star", tenantA)
	if !strings.Contains(quotedQuery, `ScriptWorkflowName STARTS_WITH 'break''fix.star'`) {
		t.Fatalf("query %q does not escape script-name filter", quotedQuery)
	}

	defaultQuery := cancelWorkflowsVisibilityQuery("break_fix.star", tenant.DefaultTenantUUID)
	if strings.Contains(defaultQuery, core.SearchAttributeTenantUUID) {
		t.Fatalf("default tenant query %q should not require TenantUUID", defaultQuery)
	}
}

func TestShouldCancelDomainWorkflowScopesByTenant(t *testing.T) {
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	hostnamesToCancel := map[string]bool{"node01": true}

	testCases := []struct {
		name       string
		execution  *workflowpb.WorkflowExecutionInfo
		tenantUUID uuid.UUID
		want       bool
	}{
		{
			name:       "current tenant hostname matches",
			execution:  domainWorkflowExecution("workflow-node01-run", "run-a", tenantA.String()),
			tenantUUID: tenantA,
			want:       true,
		},
		{
			name:       "other tenant hostname does not match",
			execution:  domainWorkflowExecution("workflow-node01-run", "run-b", tenantB.String()),
			tenantUUID: tenantA,
			want:       false,
		},
		{
			name:       "legacy missing tenant matches default tenant",
			execution:  domainWorkflowExecution("workflow-node01-run", "run-default", ""),
			tenantUUID: tenant.DefaultTenantUUID,
			want:       true,
		},
		{
			name:       "legacy missing tenant does not match non-default tenant",
			execution:  domainWorkflowExecution("workflow-node01-run", "run-legacy", ""),
			tenantUUID: tenantA,
			want:       false,
		},
		{
			name:       "current tenant non-domain hostname does not match",
			execution:  domainWorkflowExecution("workflow-node02-run", "run-a", tenantA.String()),
			tenantUUID: tenantA,
			want:       false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldCancelDomainWorkflow(tc.execution, tc.tenantUUID, hostnamesToCancel); got != tc.want {
				t.Fatalf("shouldCancelDomainWorkflow() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestJoinDomainCoordinator(t *testing.T) {
	t.Run("nil joinCoordinator returns unavailable", func(t *testing.T) {
		m := &Module{joinCoordinator: nil}

		testWorkflow := func(ctx workflow.Context) error {
			_, err := m.joinDomainCoordinator(ctx, "test-domain", 2, "member-1", "", "", "", "")
			return err
		}

		testSuite := &testsuite.WorkflowTestSuite{}
		env := testSuite.NewTestWorkflowEnvironment()
		env.RegisterWorkflow(testWorkflow)
		env.ExecuteWorkflow(testWorkflow)

		err := env.GetWorkflowError()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "join_domain_coordinator is unavailable")
	})

	t.Run("invalid ack_timeout returns error", func(t *testing.T) {
		m := &Module{joinCoordinator: func(workflow.Context, string, int, string, string, string, time.Duration, time.Duration) (*core.CoordinatorProceedSignal, error) {
			return &core.CoordinatorProceedSignal{}, nil
		}}
		testWorkflow := func(ctx workflow.Context) error {
			_, err := m.joinDomainCoordinator(ctx, "d", 2, "m", "", "", "not-a-duration", "")
			return err
		}
		testSuite := &testsuite.WorkflowTestSuite{}
		env := testSuite.NewTestWorkflowEnvironment()
		env.RegisterWorkflow(testWorkflow)
		env.ExecuteWorkflow(testWorkflow)
		assert.Error(t, env.GetWorkflowError())
		assert.Contains(t, env.GetWorkflowError().Error(), "invalid ack_timeout")
	})

	t.Run("formats coordinator ID and passes args correctly", func(t *testing.T) {
		type capturedCoordinatorArgs struct {
			CoordinatorWorkflowID string
			ExpectedAcks          int
			MemberKey             string
		}
		var captured capturedCoordinatorArgs

		mockJoinCoordinator := func(ctx workflow.Context, coordinatorWorkflowID string, expectedAcks int, memberKey, coordinatorScriptName, coordinatorFunctionName string, ackTimeout, proceedTimeout time.Duration) (*core.CoordinatorProceedSignal, error) {
			captured = capturedCoordinatorArgs{
				CoordinatorWorkflowID: coordinatorWorkflowID,
				ExpectedAcks:          expectedAcks,
				MemberKey:             memberKey,
			}
			return &core.CoordinatorProceedSignal{AckedCount: expectedAcks}, nil
		}

		m := &Module{joinCoordinator: mockJoinCoordinator}

		testWorkflow := func(ctx workflow.Context) error {
			_, err := m.joinDomainCoordinator(ctx, "my-switch-domain", 3, "gpu-node-42", "", "", "", "")
			return err
		}

		testSuite := &testsuite.WorkflowTestSuite{}
		env := testSuite.NewTestWorkflowEnvironment()
		env.RegisterWorkflow(testWorkflow)

		env.ExecuteWorkflow(testWorkflow)

		assert.NoError(t, env.GetWorkflowError())
		assert.Equal(t, "domain-coordinator-my-switch-domain", captured.CoordinatorWorkflowID)
		assert.Equal(t, 3, captured.ExpectedAcks)
		assert.Equal(t, "gpu-node-42", captured.MemberKey)
	})
}

func domainWorkflowExecution(workflowID, runID, tenantUUID string) *workflowpb.WorkflowExecutionInfo {
	fields := map[string]*commonpb.Payload{}
	if tenantUUID != "" {
		fields[core.SearchAttributeTenantUUID] = &commonpb.Payload{Data: []byte(`"` + tenantUUID + `"`)}
	}
	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowID,
			RunId:      runID,
		},
		SearchAttributes: &commonpb.SearchAttributes{
			IndexedFields: fields,
		},
	}
}

func makeTestCallable(permanentFails map[string]error, failUntilAttempt map[string]int) (starlark.Callable, *[]string) {
	var succeeded []string
	attempts := map[string]int{}

	fn := starlark.NewBuiltin("test_fn", func(_ *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		var nodeID string
		if err := starlark.UnpackArgs(b.Name(), args, kwargs, "node_id", &nodeID); err != nil {
			return nil, err
		}
		attempts[nodeID]++

		if err, ok := permanentFails[nodeID]; ok {
			return nil, err
		}
		if threshold, ok := failUntilAttempt[nodeID]; ok && attempts[nodeID] < threshold {
			return nil, fmt.Errorf("transient failure on %s (attempt %d)", nodeID, attempts[nodeID])
		}
		succeeded = append(succeeded, nodeID)
		return starlark.None, nil
	})

	return fn, &succeeded
}

func TestSetGetDomain(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := context.Background()
	a := &activities{pool: pool}

	t.Run("get on missing row returns error", func(t *testing.T) {
		_, err := a.getDomain(ctx, getDomainArgs{ClusterID: "c1", Name: "missing"})
		assert.Error(t, err)
	})

	t.Run("set creates a new row with empty state when state is not provided", func(t *testing.T) {
		_, err := a.setDomain(ctx, setDomainArgs{ClusterID: "c1", Name: "rack01"})
		require.NoError(t, err)

		got, err := a.getDomain(ctx, getDomainArgs{ClusterID: "c1", Name: "rack01"})
		require.NoError(t, err)
		assert.Equal(t, "", got.State, "empty state on insert should leave state unasserted (NULL), not invent a default")
		assert.Empty(t, got.Metadata)
	})

	t.Run("set with state and metadata writes both", func(t *testing.T) {
		_, err := a.setDomain(ctx, setDomainArgs{
			ClusterID: "c1", Name: "rack02",
			State:    "draining",
			Metadata: map[string]any{"reason": "NVSwitch failure"},
		})
		require.NoError(t, err)

		got, err := a.getDomain(ctx, getDomainArgs{ClusterID: "c1", Name: "rack02"})
		require.NoError(t, err)
		assert.Equal(t, "draining", got.State)
		assert.Equal(t, "NVSwitch failure", got.Metadata["reason"])
	})

	t.Run("set with empty state preserves existing state", func(t *testing.T) {
		_, err := a.setDomain(ctx, setDomainArgs{
			ClusterID: "c1", Name: "rack03", State: "draining",
		})
		require.NoError(t, err)

		_, err = a.setDomain(ctx, setDomainArgs{
			ClusterID: "c1", Name: "rack03",
			Metadata: map[string]any{"ticket": "DCA-1"},
		})
		require.NoError(t, err)

		got, err := a.getDomain(ctx, getDomainArgs{ClusterID: "c1", Name: "rack03"})
		require.NoError(t, err)
		assert.Equal(t, "draining", got.State, "empty state on update should preserve existing state")
		assert.Equal(t, "DCA-1", got.Metadata["ticket"])
	})

	t.Run("set with empty metadata preserves existing metadata", func(t *testing.T) {
		_, err := a.setDomain(ctx, setDomainArgs{
			ClusterID: "c1", Name: "rack04",
			State:    "draining",
			Metadata: map[string]any{"reason": "keep me"},
		})
		require.NoError(t, err)

		// Update only state; pass empty metadata to leave it alone.
		_, err = a.setDomain(ctx, setDomainArgs{
			ClusterID: "c1", Name: "rack04",
			State:    "with_provider",
			Metadata: map[string]any{},
		})
		require.NoError(t, err)

		got, err := a.getDomain(ctx, getDomainArgs{ClusterID: "c1", Name: "rack04"})
		require.NoError(t, err)
		assert.Equal(t, "with_provider", got.State)
		assert.Equal(t, "keep me", got.Metadata["reason"], "empty metadata should preserve existing metadata")
	})

	t.Run("set rejects unknown state", func(t *testing.T) {
		_, err := a.setDomain(ctx, setDomainArgs{
			ClusterID: "c1", Name: "rack-bad", State: "totally_made_up",
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid domain state")
	})

	t.Run("rows are scoped per cluster_id", func(t *testing.T) {
		_, err := a.setDomain(ctx, setDomainArgs{ClusterID: "c1", Name: "rack05", State: "draining"})
		require.NoError(t, err)
		_, err = a.setDomain(ctx, setDomainArgs{ClusterID: "c2", Name: "rack05", State: "healthy"})
		require.NoError(t, err)

		got1, _ := a.getDomain(ctx, getDomainArgs{ClusterID: "c1", Name: "rack05"})
		got2, _ := a.getDomain(ctx, getDomainArgs{ClusterID: "c2", Name: "rack05"})
		assert.Equal(t, "draining", got1.State)
		assert.Equal(t, "healthy", got2.State)
	})

	t.Run("rows are scoped per tenant", func(t *testing.T) {
		ctxA := tenantcontext.WithTenantUUIDInContext(ctx, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		ctxB := tenantcontext.WithTenantUUIDInContext(ctx, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

		_, err := a.setDomain(ctxA, setDomainArgs{
			ClusterID: "tenant-cluster",
			Name:      "shared-rack",
			State:     "draining",
			Metadata:  map[string]any{"owner": "tenant-a"},
		})
		if err != nil {
			t.Fatalf("set tenant A shared domain: %v", err)
		}
		_, err = a.setDomain(ctxB, setDomainArgs{
			ClusterID: "tenant-cluster",
			Name:      "shared-rack",
			State:     "healthy",
			Metadata:  map[string]any{"owner": "tenant-b"},
		})
		if err != nil {
			t.Fatalf("set tenant B shared domain: %v", err)
		}

		gotA, err := a.getDomain(ctxA, getDomainArgs{ClusterID: "tenant-cluster", Name: "shared-rack"})
		if err != nil {
			t.Fatalf("get tenant A shared domain: %v", err)
		}
		if gotA.State != "draining" {
			t.Fatalf("tenant A state = %q, want draining", gotA.State)
		}
		if gotA.Metadata["owner"] != "tenant-a" {
			t.Fatalf("tenant A owner = %v, want tenant-a", gotA.Metadata["owner"])
		}

		gotB, err := a.getDomain(ctxB, getDomainArgs{ClusterID: "tenant-cluster", Name: "shared-rack"})
		if err != nil {
			t.Fatalf("get tenant B shared domain: %v", err)
		}
		if gotB.State != "healthy" {
			t.Fatalf("tenant B state = %q, want healthy", gotB.State)
		}
		if gotB.Metadata["owner"] != "tenant-b" {
			t.Fatalf("tenant B owner = %v, want tenant-b", gotB.Metadata["owner"])
		}

		_, err = a.setDomain(ctxA, setDomainArgs{
			ClusterID: "tenant-cluster",
			Name:      "tenant-a-only",
			State:     "with_provider",
		})
		if err != nil {
			t.Fatalf("set tenant A only domain: %v", err)
		}

		listA, err := a.listDomains(ctxA, listDomainsArgs{ClusterID: "tenant-cluster"})
		if err != nil {
			t.Fatalf("list tenant A domains: %v", err)
		}
		if len(listA.Names) != 2 || listA.Names[0] != "shared-rack" || listA.Names[1] != "tenant-a-only" {
			t.Fatalf("tenant A domains = %v, want [shared-rack tenant-a-only]", listA.Names)
		}

		listB, err := a.listDomains(ctxB, listDomainsArgs{ClusterID: "tenant-cluster"})
		if err != nil {
			t.Fatalf("list tenant B domains: %v", err)
		}
		if len(listB.Names) != 1 || listB.Names[0] != "shared-rack" {
			t.Fatalf("tenant B domains = %v, want [shared-rack]", listB.Names)
		}

		_, err = a.setDomain(ctxA, setDomainArgs{
			ClusterID: "tenant-cluster",
			Name:      "shared-rack",
			State:     "with_provider",
			Metadata:  map[string]any{"owner": "tenant-a-updated"},
		})
		if err != nil {
			t.Fatalf("update tenant A shared domain: %v", err)
		}

		gotB, err = a.getDomain(ctxB, getDomainArgs{ClusterID: "tenant-cluster", Name: "shared-rack"})
		if err != nil {
			t.Fatalf("get tenant B shared domain after tenant A update: %v", err)
		}
		if gotB.State != "healthy" {
			t.Fatalf("tenant B state after tenant A update = %q, want healthy", gotB.State)
		}
		if gotB.Metadata["owner"] != "tenant-b" {
			t.Fatalf("tenant B owner after tenant A update = %v, want tenant-b", gotB.Metadata["owner"])
		}
	})

	t.Run("list returns names for cluster sorted ascending", func(t *testing.T) {
		_, err := a.setDomain(ctx, setDomainArgs{ClusterID: "clist", Name: "zebra"})
		require.NoError(t, err)
		_, err = a.setDomain(ctx, setDomainArgs{ClusterID: "clist", Name: "alpha"})
		require.NoError(t, err)
		_, err = a.setDomain(ctx, setDomainArgs{ClusterID: "other", Name: "only-other"})
		require.NoError(t, err)

		got, err := a.listDomains(ctx, listDomainsArgs{ClusterID: "clist"})
		require.NoError(t, err)
		assert.Equal(t, []string{"alpha", "zebra"}, got.Names)
	})

	t.Run("list empty cluster returns empty slice", func(t *testing.T) {
		got, err := a.listDomains(ctx, listDomainsArgs{ClusterID: "no-such-cluster-yet"})
		require.NoError(t, err)
		assert.NotNil(t, got.Names)
		assert.Empty(t, got.Names)
	})
}
