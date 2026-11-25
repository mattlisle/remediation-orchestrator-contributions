// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	temporalmocks "go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestExternalRemediationPollingEligibility(t *testing.T) {
	tests := []struct {
		name           string
		ownership      string
		completion     string
		completionTime bool
		deleting       bool
		healthEvent    any
		wantReady      bool
	}{
		{name: "ready", ownership: "True", completion: "Unknown", wantReady: true},
		{name: "completion absent", ownership: "True", wantReady: true},
		{name: "ownership absent", completion: "Unknown"},
		{name: "ownership false", ownership: "False", completion: "Unknown"},
		{name: "ownership unknown", ownership: "Unknown", completion: "Unknown"},
		{name: "completed", ownership: "True", completion: "True"},
		{name: "failed", ownership: "True", completion: "False"},
		{name: "closed", ownership: "True", completion: "Unknown", completionTime: true},
		{name: "deleting", ownership: "True", completion: "Unknown", deleting: true},
		{name: "malformed event", ownership: "True", completion: "Unknown", healthEvent: "invalid"},
		{name: "missing node", ownership: "True", completion: "Unknown", healthEvent: map[string]any{"checkName": "maintenance"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate := externalRemediationObject("candidate", "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-1")
			conditions := []any{}
			if tt.ownership != "" {
				conditions = append(conditions, map[string]any{"type": "NVSentinelOwnershipReleased", "status": tt.ownership})
			}
			if tt.completion != "" {
				conditions = append(conditions, map[string]any{"type": "ExternalRemediationComplete", "status": tt.completion})
			}
			status := map[string]any{"conditions": conditions}
			if tt.completionTime {
				status["completionTime"] = "2026-10-02T03:00:00Z"
			}
			candidate["status"] = status
			if tt.deleting {
				candidate["metadata"].(map[string]any)["deletionTimestamp"] = "2026-10-02T03:00:00Z"
			}
			if tt.healthEvent != nil {
				candidate["spec"].(map[string]any)["healthEvent"] = tt.healthEvent
			}
			control := externalRemediationObject("control", "22222222-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-2")
			a := externalRemediationTestActivities(t, DefaultExternalRemediationGVR(), map[string][]map[string]any{"alpha": {candidate, control}})
			a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), false)}}
			var names []string
			a.executeWorkflow = func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				names = append(names, req.Args["cr_name"].(string))
				return nil, nil
			}
			pending, err := a.getPendingExtRRs(t.Context(), "alpha")
			if err != nil {
				t.Fatal(err)
			}
			result := runExternalRemediationDispatch(t, t.Context(), a, "alpha", pending)
			want := []string{"control"}
			if tt.wantReady {
				want = []string{"candidate", "control"}
			}
			if !reflect.DeepEqual(names, want) {
				t.Errorf("dispatched requests = %v, want %v", names, want)
			}
			if result.NumWorkflowsLaunched != len(want) || len(result.Errors) != 0 {
				t.Errorf("dispatch result = %+v", result)
			}
		})
	}
}

func TestExternalRemediationRouting(t *testing.T) {
	wantDefault := schema.GroupVersionResource{Group: "nvsentinel.dgxc.nvidia.com", Version: "v1", Resource: "externalremediationrequests"}
	if got := DefaultExternalRemediationGVR().GroupVersionResource; got != wantDefault {
		t.Fatalf("default GVR = %v, want %v", got, wantDefault)
	}
	for _, allClusters := range []bool{false, true} {
		for _, tc := range []struct {
			cluster, name, uid, node, workflowID string
			gvr                                  *GVR
		}{
			{"alpha", "request-1", "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-1", "on_external_remediation_remediate.star-handoff-alpha-request-1-11111111", DefaultExternalRemediationGVR()},
			{"beta", "request-2", "22222222-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-2", "on_external_remediation_remediate.star-handoff-beta-request-2-22222222", DefaultExternalRemediationGVR()},
			{"alpha", "request-1", "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-1", "on_external_remediation_remediate.star-handoff-alpha-request-1-11111111", &GVR{schema.GroupVersionResource{Group: "remediation.example.com", Version: "v2", Resource: "handoffs"}}},
		} {
			t.Run(fmt.Sprintf("all=%t/cluster=%s/resource=%s", allClusters, tc.cluster, tc.gvr.Resource), func(t *testing.T) {
				entrypoint := testExternalRemediationEntrypoint(t, "handoff", allClusters, tc.gvr, false)
				store := &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entrypoint}}
				items := map[string][]map[string]any{
					"alpha": {externalRemediationObject("request-1", "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-1")},
					"beta":  {externalRemediationObject("request-2", "22222222-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-2")},
				}
				for _, objects := range items {
					for _, object := range objects {
						object["apiVersion"] = tc.gvr.Group + "/" + tc.gvr.Version
					}
				}
				a := externalRemediationTestActivities(t, tc.gvr, items)
				a.store = store
				ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
				ctx = tenantcontext.WithTenantIDInContext(ctx, "tenant-a")
				pending, err := a.getPendingExtRRs(ctx, tc.cluster)
				if err != nil {
					t.Fatal(err)
				}
				wantCount := 1
				if !allClusters && tc.cluster == "beta" {
					wantCount = 0
				}
				if len(pending) != wantCount {
					t.Fatalf("pending = %v, want %d", pending, wantCount)
				}
				if store.tenantUUID != "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa" {
					t.Fatalf("poll tenant = %s", store.tenantUUID)
				}
				// Inject a candidate even for an unmatched registration to check dispatch independently of polling.
				if len(pending) == 0 {
					pending = []*ExtRR{{Name: tc.name, NodeName: tc.node, UID: tc.uid, GVR: tc.gvr}}
				}
				var requests []core.WorkflowExecutionRequest
				a.executeWorkflow = func(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
					requests = append(requests, req)
					if tenantcontext.FromActivityContext(ctx) != "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa" || tenantcontext.TenantIDFromActivityContext(ctx) != "tenant-a" {
						t.Errorf("dispatch lost tenant context")
					}
					if req.TaskQueue == "" || req.TaskQueue != activity.GetInfo(ctx).TaskQueue {
						t.Errorf("task queue = %q", req.TaskQueue)
					}
					return nil, nil
				}
				result := runExternalRemediationDispatch(t, ctx, a, tc.cluster, pending)
				if result.NumWorkflowsLaunched != wantCount || len(requests) != wantCount || len(result.Errors) != 0 {
					t.Fatalf("dispatch result = %+v; requests = %d", result, len(requests))
				}
				if wantCount == 0 {
					return
				}
				req := requests[0]
				wantID := tc.workflowID
				if req.WorkflowID != wantID || result.WorkflowsLaunched[0] != wantID {
					t.Errorf("workflow IDs = %q, %v, want %q", req.WorkflowID, result.WorkflowsLaunched, wantID)
				}
				if req.ScriptName != "remediate.star" || req.WorkflowName != "callback" || req.Workflow != entrypoint.Workflow() {
					t.Errorf("wrong workflow definition: %+v", req)
				}
				wantArgs := map[string]any{"cr_name": tc.name, "cr_uid": tc.uid, "node_name": tc.node, "cluster_name": tc.cluster, "gvr_group": tc.gvr.Group, "gvr_version": tc.gvr.Version, "gvr_resource": tc.gvr.Resource, "marker": "operator-value", "health_event": map[string]any{"nodeName": tc.node, "checkName": "maintenance"}}
				if !reflect.DeepEqual(req.Args, wantArgs) {
					t.Errorf("args = %#v, want %#v", req.Args, wantArgs)
				}
				var opts core.ExecuteWorkflowOptions
				for _, opt := range req.Options {
					opt(&opts)
				}
				if !opts.GlobalDedupe || opts.Hostname != tc.node {
					t.Errorf("options = %+v", opts)
				}
				if opts.WorkflowIDReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE || opts.WorkflowIDConflictPolicy != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL {
					t.Errorf("duplicate policies = %v / %v, want REJECT_DUPLICATE / FAIL", opts.WorkflowIDReusePolicy, opts.WorkflowIDConflictPolicy)
				}
			})
		}
	}
}

func TestExternalRemediationDispatchThroughCore(t *testing.T) {
	ids := []string{
		"on_external_remediation_remediate.star-handoff-alpha-request-1-11111111",
		"on_external_remediation_remediate.star-handoff-alpha-request-2-22222222",
	}
	for _, scenario := range []struct {
		name     string
		customID bool
		startErr error
	}{
		{name: "generated IDs"},
		{name: "custom ID cutover blocked", customID: true},
		{name: "start failure", startErr: serviceerror.NewUnavailable("Temporal start unavailable")},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			tc := temporalmocks.NewClient(t)
			ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: tc})
			m := core.NewMinimal(ctx, mockstore.NewMockStore(mockstore.MockStoreData{}),
				scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules()),
				worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
			entrypoint := testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), scenario.customID)
			original := *entrypoint.Workflow()
			if scenario.customID && original.IDFn == nil {
				t.Fatal("custom workflow ID was not registered")
			}
			a := externalRemediationTestActivities(t, DefaultExternalRemediationGVR(), map[string][]map[string]any{
				"alpha": {
					externalRemediationObject("request-1", "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "same-worker"),
					externalRemediationObject("request-2", "22222222-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "same-worker"),
				},
			})
			a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entrypoint}}
			var taskQueue string
			a.executeWorkflow = func(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				taskQueue = activity.GetInfo(ctx).TaskQueue
				return m.ExecuteWorkflow(ctx, req)
			}
			polls := []struct {
				name, tenantID, tenantUUID string
				existing                   bool
			}{
				{"first poll", "tenant-a", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", false},
				{"repeated poll", "tenant-a", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", true},
				{"independent tenant", "tenant-b", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", false},
			}
			if scenario.startErr != nil || scenario.customID {
				polls = polls[:1]
			}
			var starts []client.StartWorkflowOptions
			var wantStarts []string
			for _, poll := range polls {
				t.Run(poll.name, func(t *testing.T) {
					wantLaunched := []string{}
					for i, id := range ids {
						physicalID := poll.tenantID + ":" + poll.tenantUUID + ":" + id
						if poll.existing {
							tc.On("DescribeWorkflowExecution", mock.Anything, physicalID, "").Return(&workflowservice.DescribeWorkflowExecutionResponse{
								WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED},
							}, nil).Once()
							continue
						}
						describe := tc.On("DescribeWorkflowExecution", mock.Anything, physicalID, "").Return(nil, serviceerror.NewNotFound("workflow not found"))
						var startErr error
						if i == 0 {
							startErr = scenario.startErr
						}
						start := tc.On("ExecuteWorkflow", mock.Anything, mock.MatchedBy(func(opts client.StartWorkflowOptions) bool { return opts.ID == physicalID }), core.ScriptWorkflowName, mock.Anything).
							Run(func(args mock.Arguments) {
								starts = append(starts, args.Get(1).(client.StartWorkflowOptions))
								input := args.Get(3).(core.ScriptWorkflowArgs)
								wantUID := []string{"11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "22222222-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}[i]
								if input.FunctionArgs.Positional["cr_uid"] != wantUID {
									t.Errorf("Temporal callback UID = %v, want %s", input.FunctionArgs.Positional["cr_uid"], wantUID)
								}
							}).Return(nil, startErr)
						if scenario.customID {
							describe.Maybe()
							start.Maybe()
							continue
						}
						describe.Once()
						start.Once()
						wantStarts = append(wantStarts, physicalID)
						if startErr == nil {
							wantLaunched = append(wantLaunched, id)
						}
					}
					activityCtx := tenantcontext.WithTenantUUIDInContext(ctx, poll.tenantUUID)
					activityCtx = tenantcontext.WithTenantIDInContext(activityCtx, poll.tenantID)
					pending, err := a.getPendingExtRRs(activityCtx, "alpha")
					if err != nil {
						t.Fatal(err)
					}
					result := runExternalRemediationDispatch(t, activityCtx, a, "alpha", pending)
					if result.NumWorkflowsLaunched != len(wantLaunched) || !reflect.DeepEqual(result.WorkflowsLaunched, wantLaunched) || len(starts) != len(wantStarts) {
						t.Fatalf("dispatch = %+v, want launches %v; Temporal attempts = %d, want %d", result, wantLaunched, len(starts), len(wantStarts))
					}
					if scenario.customID {
						if len(result.Errors) != 1 {
							t.Fatalf("dispatch errors = %v, want visible custom-ID rejection", result.Errors)
						}
						for _, detail := range []string{"request-1", "request-2", "workflow_id", "reconcile"} {
							if !strings.Contains(result.Errors[0], detail) {
								t.Errorf("dispatch error %q missing %q", result.Errors[0], detail)
							}
						}
						tc.AssertNotCalled(t, "DescribeWorkflowExecution", mock.Anything, mock.Anything, mock.Anything)
					} else if scenario.startErr != nil {
						if len(result.Errors) != 1 || !strings.Contains(result.Errors[0], "request-1") || !strings.Contains(result.Errors[0], scenario.startErr.Error()) {
							t.Errorf("dispatch errors = %v, want failed request name and original Temporal error", result.Errors)
						}
					} else if len(result.Errors) != 0 {
						t.Errorf("dispatch errors = %v, want none", result.Errors)
					}
				})
			}
			if len(starts) != len(wantStarts) {
				t.Fatalf("Temporal attempts = %d, want %d", len(starts), len(wantStarts))
			}
			for i, opts := range starts {
				if opts.ID != wantStarts[i] || opts.TaskQueue == "" || opts.TaskQueue != taskQueue {
					t.Errorf("Temporal start = %+v, want ID %q and task queue %q", opts, wantStarts[i], taskQueue)
				}
				if opts.WorkflowIDReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE || opts.WorkflowIDConflictPolicy != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL || !opts.WorkflowExecutionErrorWhenAlreadyStarted {
					t.Errorf("Temporal duplicate policies = %+v", opts)
				}
			}
			if !reflect.DeepEqual(*entrypoint.Workflow(), original) {
				t.Error("ExtRR dispatch changed the shared workflow definition")
			}
		})
	}
}

func TestExternalRemediationDispatchIndependentRequests(t *testing.T) {
	entrypoint := testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), false)
	first := externalRemediationObject("request-1", "11111111-original", "worker-1")
	first["spec"].(map[string]any)["healthEvent"].(map[string]any)["message"] = "first request"
	a := externalRemediationTestActivities(t, DefaultExternalRemediationGVR(), map[string][]map[string]any{
		"alpha": {first, externalRemediationObject("request-2", "22222222-original", "worker-2")},
	})
	a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entrypoint}}
	requests, err := a.getPendingExtRRs(t.Context(), "alpha")
	if err != nil {
		t.Fatal(err)
	}
	requests = append(requests, &ExtRR{Name: "no-gvr", NodeName: "worker-3"})
	for _, gvr := range []schema.GroupVersionResource{
		{Group: "other.example", Version: "v1", Resource: "externalremediationrequests"},
		{Group: "nvsentinel.dgxc.nvidia.com", Version: "v2", Resource: "externalremediationrequests"},
		{Group: "nvsentinel.dgxc.nvidia.com", Version: "v1", Resource: "otherrequests"},
	} {
		requests = append(requests, &ExtRR{Name: "mismatch", GVR: &GVR{GroupVersionResource: gvr}})
	}
	var calls []core.WorkflowExecutionRequest
	a.executeWorkflow = func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
		calls = append(calls, req)
		return nil, nil
	}
	result := runExternalRemediationDispatch(t, t.Context(), a, "alpha", requests)
	wantIDs := []string{"on_external_remediation_remediate.star-handoff-alpha-request-1-11111111", "on_external_remediation_remediate.star-handoff-alpha-request-2-22222222"}
	if !reflect.DeepEqual(result.WorkflowsLaunched, wantIDs) || len(calls) != 2 {
		t.Fatalf("colliding identities or GVR mismatch: result=%+v calls=%d", result, len(calls))
	}
	if calls[0].Args["cr_name"] != "request-1" || calls[0].Args["node_name"] != "worker-1" || calls[1].Args["cr_name"] != "request-2" || calls[1].Args["node_name"] != "worker-2" {
		t.Fatalf("request arguments leaked: %#v / %#v", calls[0].Args, calls[1].Args)
	}
	if !reflect.DeepEqual(calls[1].Args["health_event"], map[string]any{"nodeName": "worker-2", "checkName": "maintenance"}) {
		t.Fatal("health event leaked to another request")
	}
	recreated := externalRemediationTestActivities(t, DefaultExternalRemediationGVR(), map[string][]map[string]any{
		"alpha": {externalRemediationObject("request-1", "33333333-recreated", "worker-1")},
	})
	recreated.store, recreated.executeWorkflow = a.store, a.executeWorkflow
	requests, err = recreated.getPendingExtRRs(t.Context(), "alpha")
	if err != nil {
		t.Fatal(err)
	}
	result = runExternalRemediationDispatch(t, t.Context(), recreated, "alpha", requests)
	if !reflect.DeepEqual(result.WorkflowsLaunched, []string{"on_external_remediation_remediate.star-handoff-alpha-request-1-33333333"}) || len(calls) != 3 {
		t.Fatalf("recreated request lost its identity: %+v, calls = %d", result, len(calls))
	}
	if !reflect.DeepEqual(entrypoint.Args(), map[string]any{"marker": "operator-value"}) {
		t.Fatalf("base args changed: %#v", entrypoint.Args())
	}
}

func TestExternalRemediationDispatchErrors(t *testing.T) {
	for _, launchErr := range []error{core.ErrWorkflowAlreadyExists, core.ErrEntrypointDisabled, core.ErrCircuitBreakerOpen} {
		t.Run(launchErr.Error(), func(t *testing.T) {
			a := externalRemediationTestActivities(t, DefaultExternalRemediationGVR(), map[string][]map[string]any{
				"alpha": {externalRemediationObject("rejected", "11111111", "worker-1"), externalRemediationObject("independent", "22222222", "worker-2")},
			})
			a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), false)}}
			pending, err := a.getPendingExtRRs(t.Context(), "alpha")
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			a.executeWorkflow = func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				calls++
				if req.Args["cr_name"] == "rejected" {
					return nil, fmt.Errorf("launch: %w", launchErr)
				}
				return nil, nil
			}
			result := runExternalRemediationDispatch(t, t.Context(), a, "alpha", pending)
			if calls != 2 || result.NumWorkflowsLaunched != 1 || !reflect.DeepEqual(result.WorkflowsLaunched, []string{"on_external_remediation_remediate.star-handoff-alpha-independent-22222222"}) {
				t.Fatalf("result=%+v calls=%d", result, calls)
			}
			if launchErr == core.ErrWorkflowAlreadyExists {
				if len(result.Errors) != 0 {
					t.Errorf("duplicate reported as error: %v", result.Errors)
				}
				return
			}
			if len(result.Errors) != 1 || !strings.Contains(result.Errors[0], "rejected") || !strings.Contains(result.Errors[0], launchErr.Error()) {
				t.Errorf("lost launch error: %v", result.Errors)
			}
		})
	}
}

func runExternalRemediationDispatch(t *testing.T, ctx context.Context, a *Activities, cluster string, requests []*ExtRR) triggerOnExternalRemediationResult {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: ctx})
	env.RegisterActivity(a.triggerOnExternalRemediationWorkflows)
	value, err := env.ExecuteActivity(a.triggerOnExternalRemediationWorkflows, triggerOnExternalRemediationArgs{ClusterName: cluster, PendingExtRRs: requests})
	if err != nil {
		t.Fatal(err)
	}
	var result triggerOnExternalRemediationResult
	if err := value.Get(&result); err != nil {
		t.Fatal(err)
	}
	return result
}

func externalRemediationObject(name, uid, node string) map[string]any {
	return map[string]any{
		"apiVersion": "nvsentinel.dgxc.nvidia.com/v1", "kind": "ExternalRemediationRequest",
		"metadata": map[string]any{"name": name, "uid": uid},
		"spec":     map[string]any{"healthEvent": map[string]any{"nodeName": node, "checkName": "maintenance"}},
		"status":   map[string]any{"conditions": []any{map[string]any{"type": "NVSentinelOwnershipReleased", "status": "True"}, map[string]any{"type": "ExternalRemediationComplete", "status": "Unknown"}}},
	}
}

func externalRemediationTestActivities(t *testing.T, gvr *GVR, itemsByCluster map[string][]map[string]any) *Activities {
	t.Helper()
	return externalRemediationTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		cluster, resourcePath, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		items, ok := itemsByCluster[cluster]
		basePath := fmt.Sprintf("apis/%s/%s/%s", gvr.Group, gvr.Version, gvr.Resource)
		if !ok || r.Method != http.MethodGet || (resourcePath != basePath && !strings.HasPrefix(resourcePath, basePath+"/")) {
			t.Errorf("unexpected Kubernetes request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		var response any = map[string]any{"apiVersion": gvr.Group + "/" + gvr.Version, "kind": "ExternalRemediationRequestList", "metadata": map[string]any{}, "items": items}
		if resourcePath != basePath {
			name := strings.TrimPrefix(resourcePath, basePath+"/")
			response = nil
			for _, item := range items {
				if item["metadata"].(map[string]any)["name"] == name {
					response = item
					break
				}
			}
			if response == nil {
				http.NotFound(w, r)
				return
			}
		}
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	})
}

func externalRemediationTestServer(t *testing.T, handler http.HandlerFunc) *Activities {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	config := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: alpha
  cluster:
    server: %s/alpha
- name: beta
  cluster:
    server: %s/beta
contexts:
- name: alpha
  context:
    cluster: alpha
    user: test
- name: beta
  context:
    cluster: beta
    user: test
users:
- name: test
  user: {}
`, server.URL, server.URL)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	a := NewActivities(path)
	a.SetClusterNames([]string{"alpha", "beta"})
	return a
}

func testExternalRemediationEntrypoint(t *testing.T, name string, allClusters bool, gvr *GVR, customWorkflowID bool) *scriptrt.Entrypoint {
	t.Helper()
	registration := `kubernetes.on_external_remediation("handoff", wf, "alpha", kubernetes.external_remediation_gvr, args={"marker": "operator-value"})`
	if allClusters {
		registration = `kubernetes.on_external_remediation_all_configured_clusters("handoff", wf, kubernetes.external_remediation_gvr, args={"marker": "operator-value"})`
	}
	if *gvr != *DefaultExternalRemediationGVR() {
		registration = strings.ReplaceAll(registration, "kubernetes.external_remediation_gvr", fmt.Sprintf("kubernetes.gvr(%q, %q, %q)", gvr.Group, gvr.Version, gvr.Resource))
	}
	registration = strings.ReplaceAll(registration, `"handoff"`, fmt.Sprintf("%q", name))
	workflowRegistration := "wf = register_workflow(callback)"
	if customWorkflowID {
		workflowRegistration = "wf = register_workflow(callback, workflow_id=callback_id)"
	}
	km := &Module{}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc("kubernetes module", func() scriptrt.StarDict { return km.ToStarDict() }, km.StarTypes()...)),
	))
	session, err := rt.LoadScript(&scriptrt.Script{ID: uuid.New(), Name: "remediate.star", Contents: `
def callback(cr_name, cr_uid, node_name, cluster_name, gvr_group, gvr_version, gvr_resource, health_event=None, marker=""):
    """Handle an external remediation request.

    Args:
        cr_name: string, request name.
        cr_uid: string, original request UID.
        node_name: string, node name.
        cluster_name: string, Kubernetes context.
        gvr_group: string, API group.
        gvr_version: string, API version.
        gvr_resource: string, resource name.
    Kwargs:
        health_event: dict[string:any], health event payload.
        marker: string, operator argument.
    """
    return None

def callback_id(cr_name, cr_uid, node_name, cluster_name, gvr_group, gvr_version, gvr_resource, health_event=None, marker=""):
    return node_name
` + workflowRegistration + "\n" + registration})
	if err != nil {
		t.Fatal(err)
	}
	entrypoint, err := session.GetEntrypoint(scriptrt.EntrypointTypeOnExternalRemediation, name)
	if err != nil {
		t.Fatal(err)
	}
	return entrypoint
}

func TestCRDispatchUIDCompatibility(t *testing.T) {
	for _, trigger := range []scriptrt.EntrypointType{scriptrt.EntrypointTypeOnExternalRemediation, scriptrt.EntrypointTypeOnCRCreated} {
		for _, mode := range []string{"legacy", "required UID", "optional UID"} {
			t.Run(string(trigger)+"/"+mode, func(t *testing.T) {
				const originalUID = "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
				parameters, docs := "", ""
				baseArgs := "{}"
				if mode != "legacy" {
					parameters = ", cr_uid"
					docs = "        cr_uid: string, original request UID.\n"
					baseArgs = `{"cr_uid": "operator-value-must-not-override-request"}`
					if mode == "optional UID" {
						parameters += `=""`
						docs = "    Kwargs:\n" + docs
					}
				}
				km := &Module{}
				runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
					scriptrt.WithBuiltin(workflows.NewModule(nil)),
					scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc("kubernetes module", func() scriptrt.StarDict { return km.ToStarDict() }, km.StarTypes()...)),
				))
				source := fmt.Sprintf(`
def callback(cr_name, node_name, cluster_name, gvr_group, gvr_version, gvr_resource%s):
    """Handle a request.

    Args:
        cr_name: string, request name.
        node_name: string, node name.
        cluster_name: string, Kubernetes context.
        gvr_group: string, API group.
        gvr_version: string, API version.
        gvr_resource: string, resource name.
%s    """
    return None
wf = register_workflow(callback)
kubernetes.%s("handoff", wf, "alpha", kubernetes.external_remediation_gvr, args=%s)
`, parameters, docs, trigger, baseArgs)
				// ExtRR callbacks also receive the health event, independently of UID opt-in.
				if trigger == scriptrt.EntrypointTypeOnExternalRemediation {
					source = strings.Replace(source, "gvr_resource"+parameters+"):", "gvr_resource, health_event"+parameters+"):", 1)
					source = strings.Replace(source, "        gvr_resource: string, resource name.\n", "        gvr_resource: string, resource name.\n        health_event: dict[string:any], health event.\n", 1)
				}
				session, err := runtime.LoadScript(&scriptrt.Script{ID: uuid.New(), Name: "remediate.star", Contents: source})
				if err != nil {
					t.Fatal(err)
				}
				entrypoint, err := session.GetEntrypoint(trigger, "handoff")
				if err != nil {
					t.Fatal(err)
				}
				tc := temporalmocks.NewClient(t)
				ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: tc})
				m := core.NewMinimal(ctx, mockstore.NewMockStore(mockstore.MockStoreData{}), runtime,
					worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
				tc.On("DescribeWorkflowExecution", mock.Anything, mock.Anything, "").Return(nil, serviceerror.NewNotFound("not found")).Once()
				starts := 0
				tc.On("ExecuteWorkflow", mock.Anything, mock.Anything, core.ScriptWorkflowName, mock.Anything).
					Run(func(args mock.Arguments) {
						starts++
						input := args.Get(3).(core.ScriptWorkflowArgs)
						uid, present := input.FunctionArgs.Positional["cr_uid"]
						if mode == "optional UID" {
							uid, present = input.FunctionArgs.Keyword["cr_uid"]
						}
						if present != (mode != "legacy") || (present && uid != originalUID) {
							t.Errorf("callback UID = %v (present %t), mode %s", uid, present, mode)
						}
						if mode == "legacy" {
							if _, exists := input.FunctionArgs.Keyword["cr_uid"]; exists {
								t.Error("UID leaked into legacy callback kwargs")
							}
						}
					}).Return(nil, nil).Once()
				a := externalRemediationTestActivities(t, DefaultExternalRemediationGVR(), map[string][]map[string]any{
					"alpha": {externalRemediationObject("request", originalUID, "worker-1")},
				})
				a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entrypoint}}
				a.executeWorkflow = m.ExecuteWorkflow
				if trigger == scriptrt.EntrypointTypeOnExternalRemediation {
					pending, err := a.getPendingExtRRs(ctx, "alpha")
					if err != nil {
						t.Fatal(err)
					}
					result := runExternalRemediationDispatch(t, ctx, a, "alpha", pending)
					if result.NumWorkflowsLaunched != 1 || len(result.Errors) != 0 {
						t.Fatalf("dispatch = %+v", result)
					}
				} else {
					var suite testsuite.WorkflowTestSuite
					env := suite.NewTestActivityEnvironment()
					env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: ctx})
					env.RegisterActivity(a.triggerOnCRCreatedWorkflows)
					value, err := env.ExecuteActivity(a.triggerOnCRCreatedWorkflows, triggerOnCRCreatedArgs{
						ClusterName: "alpha", PendingCRs: []*CR{{Name: "request", UID: originalUID, NodeName: "worker-1", GVR: DefaultExternalRemediationGVR()}},
					})
					if err != nil {
						t.Fatal(err)
					}
					var result triggerOnCRCreatedResult
					if err := value.Get(&result); err != nil || result.NumWorkflowsLaunched != 1 || len(result.Errors) != 0 {
						t.Fatalf("dispatch = %+v, error = %v", result, err)
					}
				}
				if starts != 1 {
					t.Fatalf("Temporal starts = %d, want 1", starts)
				}
				if mode != "legacy" && entrypoint.Args()["cr_uid"] != "operator-value-must-not-override-request" {
					t.Error("dispatch mutated shared entrypoint arguments")
				}
			})
		}
	}
}
