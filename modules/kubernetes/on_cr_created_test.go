// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func crCallbackScript(t *testing.T, group, version, resource string, identity bool) (*scriptrt.Runtime, *scriptrt.Session, *scriptrt.Entrypoint) {
	t.Helper()
	params, docs := "", ""
	if identity {
		params = ", cr_namespace, cr_uid, node_names"
		docs = "        cr_namespace: string, request namespace.\n        cr_uid: string, request UID.\n        node_names: list[string], all request nodes.\n"
	}
	return loadCRCallbackScript(t, fmt.Sprintf(`
def callback(cr_name, node_name, cluster_name, gvr_group, gvr_version, gvr_resource, marker%s):
    """Handle a request.

    Args:
        cr_name: string, request name.
        node_name: string, node name.
        cluster_name: string, cluster name.
        gvr_group: string, group.
        gvr_version: string, version.
        gvr_resource: string, resource.
        marker: string, user argument.
%s    """
    if marker != "preserved":
        fail("user argument changed")
    return None

wf = register_workflow(callback)
kubernetes.on_cr_created("requests", wf, "test", kubernetes.gvr(%q, %q, %q), args={"marker":"preserved"})
`, params, docs, group, version, resource))
}

func loadCRCallbackScript(t *testing.T, contents string) (*scriptrt.Runtime, *scriptrt.Session, *scriptrt.Entrypoint) {
	t.Helper()
	module := &Module{}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc("kubernetes", func() scriptrt.StarDict { return module.ToStarDict() }, module.StarTypes()...)),
	))
	session, err := rt.LoadScript(&scriptrt.Script{ID: uuid.New(), Name: "requests.star", Contents: contents})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := session.GetEntrypoints()
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Type() == scriptrt.EntrypointTypeOnCRCreated {
			return rt, session, entry
		}
	}
	t.Fatal("on_cr_created entrypoint was not registered")
	return nil, nil, nil
}

func TestNativeCRDiscoveryDispatchesStarlarkCallbacks(t *testing.T) {
	for _, tc := range []struct {
		name, group, version, resource, spec, script, want string
		malformedSpec, invalidField                        string
	}{
		{
			name: "validation uses all node_names", group: "nvsentinel.nvidia.com", version: "v1alpha1", resource: "validationrequests",
			spec: `{"nodes":[{"name":"worker-1"},{"name":"worker-2"}]}`, script: validationCRCallbackScript, want: "worker-1,worker-2",
		},
		{
			name: "validation uses singleton node_names", group: "nvsentinel.nvidia.com", version: "v1alpha1", resource: "validationrequests",
			spec: `{"nodes":[{"name":"worker-1"}]}`, script: validationCRCallbackScript, want: "worker-1",
			malformedSpec: `{"nodes":[{"name":"worker-3"},{"name":""}]}`, invalidField: "spec.nodes[1].name",
		},
		{
			name: "maintenance uses node_name without declaring node_names", group: "nvsentinel.dgxc.nvidia.com", version: "v1", resource: "maintenancerequests",
			spec: `{"healthEvent":{"nodeName":"worker-1"},"nodeName":"wrong"}`, script: maintenanceCRCallbackScript, want: "worker-1",
			malformedSpec: `{"healthEvent":{"nodeName":42}}`, invalidField: "spec.healthEvent.nodeName",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt, _, entry := loadCRCallbackScript(t, tc.script)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes" {
					fmt.Fprint(w, `{"apiVersion":"v1","kind":"NodeList","items":[]}`)
					return
				}
				if r.Method != http.MethodGet || r.URL.Path != "/apis/"+tc.group+"/"+tc.version+"/"+tc.resource {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				fmt.Fprintf(w, `{"apiVersion":%q,"kind":"List","items":[`, tc.group+"/"+tc.version)
				if tc.malformedSpec != "" {
					fmt.Fprintf(w, `{"metadata":{"name":"malformed","uid":"malformed-uid"},"spec":%s},`, tc.malformedSpec)
				}
				fmt.Fprintf(w, `{"metadata":{"name":"request","uid":"request-uid"},"spec":%s}]}`, tc.spec)
			}))
			defer server.Close()
			a := NewActivities(writeTestKubeconfig(t, server.URL))
			a.p = dbtest.NewMaestroTestDB(t)
			a.store = &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entry}}
			var requests []core.WorkflowExecutionRequest
			a.executeWorkflow = func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				requests = append(requests, req)
				return nil, nil
			}
			var suite testsuite.WorkflowTestSuite
			activityEnv := suite.NewTestActivityEnvironment()
			activityEnv.RegisterActivity(a.syncNodesToDB)
			activityEnv.RegisterActivity(a.triggerOnCRCreatedWorkflows)
			syncValue, err := activityEnv.ExecuteActivity(a.syncNodesToDB, syncNodesToDBArgs{ClusterName: "test"})
			if err != nil {
				t.Fatal(err)
			}
			var synced syncNodesToDBResult
			if decodeErr := syncValue.Get(&synced); decodeErr != nil {
				t.Fatal(decodeErr)
			}
			if tc.invalidField != "" {
				if len(synced.Errors) != 1 || !strings.Contains(synced.Errors[0], tc.invalidField) || !strings.Contains(synced.Errors[0], "malformed") {
					t.Fatalf("sync errors = %v, want %s for malformed", synced.Errors, tc.invalidField)
				}
			} else if len(synced.Errors) != 0 {
				t.Fatalf("sync errors = %v, want none", synced.Errors)
			}
			value, err := activityEnv.ExecuteActivity(a.triggerOnCRCreatedWorkflows, triggerOnCRCreatedArgs{
				ClusterName: "test",
				PendingCRs:  synced.PendingCRs,
			})
			if err != nil {
				t.Fatal(err)
			}
			var dispatched triggerOnCRCreatedResult
			if decodeErr := value.Get(&dispatched); decodeErr != nil {
				t.Fatal(decodeErr)
			}
			if len(dispatched.Errors) != 0 || dispatched.NumWorkflowsLaunched != 1 || len(requests) != 1 {
				t.Fatalf("dispatch = %+v, requests = %d", dispatched, len(requests))
			}
			req := requests[0]
			workflowEnv := suite.NewTestWorkflowEnvironment()
			workflowEnv.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
				handle, callErr := scriptrt.ExecuteFn(ctx, rt, req.Workflow.MainFn, req.Args)
				if callErr != nil {
					return "", callErr
				}
				var result string
				if getErr := handle.Get(&result); getErr != nil {
					return "", getErr
				}
				return result, nil
			})
			if workflowErr := workflowEnv.GetWorkflowError(); workflowErr != nil {
				t.Fatal(workflowErr)
			}
			var got string
			if resultErr := workflowEnv.GetWorkflowResult(&got); resultErr != nil {
				t.Fatal(resultErr)
			}
			if got != tc.want {
				t.Fatalf("Starlark callback returned %q, want %q", got, tc.want)
			}
		})
	}
}

const validationCRCallbackScript = `
def handle_validation(cr_name, node_name, cluster_name, gvr_group, gvr_version, gvr_resource, node_names):
    """Read the nodes from a ValidationRequest.

    Args:
        cr_name: string, request name.
        node_name: string, node name for a singleton request, otherwise empty.
        cluster_name: string, Kubernetes context name.
        gvr_group: string, request API group.
        gvr_version: string, request API version.
        gvr_resource: string, request resource name.
        node_names: list[string], all nodes in this request.
    """
    return ",".join(node_names)

kubernetes.on_cr_created(
    "validation",
    register_workflow(handle_validation),
    "test",
    kubernetes.gvr("nvsentinel.nvidia.com", "v1alpha1", "validationrequests"),
)
`

const maintenanceCRCallbackScript = `
def handle_maintenance(cr_name, node_name, cluster_name, gvr_group, gvr_version, gvr_resource):
    """Read the node from a MaintenanceRequest.

    Args:
        cr_name: string, request name.
        node_name: string, node from spec.healthEvent.nodeName.
        cluster_name: string, Kubernetes context name.
        gvr_group: string, request API group.
        gvr_version: string, request API version.
        gvr_resource: string, request resource name.
    """
    return node_name

kubernetes.on_cr_created(
    "maintenance",
    register_workflow(handle_maintenance),
    "test",
    kubernetes.gvr("nvsentinel.dgxc.nvidia.com", "v1", "maintenancerequests"),
)
`

func TestOnCRCreatedDispatchAndBinding(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		identity, multi, duplicate bool
	}{
		{name: "existing callback"},
		{name: "request identity", identity: true},
		{name: "multiple validation nodes", identity: true, multi: true},
		{name: "multiple nodes need explicit binding", multi: true},
		{name: "existing workflow", duplicate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt, _, entry := crCallbackScript(t, "nvsentinel.nvidia.com", "v1alpha1", "validationrequests", tc.identity)
			opts, err := scriptrt.GetEntrypointOpt[onCRCreatedOpts](entry, "opts")
			if err != nil {
				t.Fatal(err)
			}
			var requests []core.WorkflowExecutionRequest
			a := &Activities{store: &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entry}}, executeWorkflow: func(ctx context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
				if _, callErr := scriptrt.ExecuteFnInActivity(ctx, rt, req.Workflow.MainFn, req.Args); callErr != nil {
					return nil, callErr
				}
				requests = append(requests, req)
				if tc.duplicate {
					return nil, core.ErrWorkflowAlreadyExists
				}
				return nil, nil
			}}
			pending := []*CR{}
			for _, ns := range []string{"team-a", "team-b"} {
				cr := &CR{Name: "same-name", Namespace: ns, UID: "12345678-" + ns, NodeName: "worker-1", NodeNames: []string{"worker-1"}, GVR: opts.GVR}
				if tc.multi {
					cr.NodeName = ""
					cr.NodeNames = append(cr.NodeNames, "worker-2")
				}
				pending = append(pending, cr)
			}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestActivityEnvironment()
			env.RegisterActivity(a.triggerOnCRCreatedWorkflows)
			value, err := env.ExecuteActivity(a.triggerOnCRCreatedWorkflows, triggerOnCRCreatedArgs{ClusterName: "test", PendingCRs: pending})
			if err != nil {
				t.Fatal(err)
			}
			var result triggerOnCRCreatedResult
			if err := value.Get(&result); err != nil {
				t.Fatal(err)
			}
			if tc.multi && !tc.identity {
				if len(result.Errors) != 1 || !strings.Contains(result.Errors[0], "must declare node_names") || len(requests) != 0 {
					t.Fatalf("result = %+v, requests = %d", result, len(requests))
				}
				return
			}
			if len(result.Errors) != 0 || len(requests) != 2 {
				t.Fatalf("result = %+v, requests = %d", result, len(requests))
			}
			wantLaunched := 2
			if tc.duplicate {
				wantLaunched = 0
			}
			if result.NumWorkflowsLaunched != wantLaunched {
				t.Fatalf("launched = %d", result.NumWorkflowsLaunched)
			}
			if requests[0].WorkflowID == requests[1].WorkflowID {
				t.Fatal("namespaces share a workflow ID")
			}
			for i, req := range requests {
				for key, want := range map[string]any{"cr_name": "same-name", "node_name": pending[i].NodeName, "cluster_name": "test", "gvr_group": opts.GVR.Group, "gvr_version": opts.GVR.Version, "gvr_resource": opts.GVR.Resource, "marker": "preserved"} {
					if req.Args[key] != want {
						t.Fatalf("%s = %v, want %v", key, req.Args[key], want)
					}
				}
				if tc.identity {
					if req.Args["cr_namespace"] != pending[i].Namespace || req.Args["cr_uid"] != pending[i].UID {
						t.Fatalf("identity args = %+v", req.Args)
					}
					names := req.Args["node_names"].([]string)
					if len(names) != len(pending[i].NodeNames) {
						t.Fatalf("node_names = %v", names)
					}
				} else if len(req.Args) != 7 {
					t.Fatalf("legacy args = %+v", req.Args)
				}
			}
		})
	}
}

func TestCRStarlarkBindingsPreserveLegacyActivityArgs(t *testing.T) {
	for _, identity := range []bool{false, true} {
		t.Run(fmt.Sprint(identity), func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			var readArgs getCRArgs
			var writeArgs setCRStatusConditionArgs
			env.RegisterActivityWithOptions(func(_ context.Context, args getCRArgs) (*getCRResult, error) {
				readArgs = args
				return &getCRResult{Object: map[string]any{}}, nil
			}, activity.RegisterOptions{Name: ModuleName + "/get_cr"})
			env.RegisterActivityWithOptions(func(_ context.Context, args setCRStatusConditionArgs) (*setCRStatusConditionResult, error) {
				writeArgs = args
				return &setCRStatusConditionResult{Success: true}, nil
			}, activity.RegisterOptions{Name: ModuleName + "/set_cr_status_condition"})
			module := &Module{getCRFn: temporalutil.NewExecuteActivityFunc[getCRArgs, getCRResult](ModuleName, "get_cr", nil, temporalutil.DefaultFastTimeout), setCRStatusConditionFn: temporalutil.NewExecuteActivityFunc[setCRStatusConditionArgs, setCRStatusConditionResult](ModuleName, "set_cr_status_condition", nil, temporalutil.DefaultFastTimeout)}
			extra := ""
			if identity {
				extra = `, namespace="team-a", expected_uid="request-uid"`
			}
			rt, session := nodeMutationScript(t, module, fmt.Sprintf(`
    gvr = kubernetes.gvr("nvsentinel.nvidia.com", "v1alpha1", "drainrequests")
    kubernetes.get_cr("test", "request", gvr%s)
    kubernetes.set_cr_condition("test", "request", gvr, "DrainComplete", "True", "Complete", "completed"%s)
`, extra, extra))
			env.ExecuteWorkflow(func(ctx workflow.Context) error { return executeNodeMutationScript(ctx, rt, session) })
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if readArgs.ClusterName != "test" || readArgs.CRName != "request" || writeArgs.Condition.Type != "DrainComplete" {
				t.Fatalf("activity args = %+v, %+v", readArgs, writeArgs)
			}
			if identity {
				if readArgs.Namespace != "team-a" || readArgs.ExpectedUID != "request-uid" || writeArgs.Namespace != "team-a" || writeArgs.ExpectedUID != "request-uid" {
					t.Fatalf("identity args = %+v, %+v", readArgs, writeArgs)
				}
			} else {
				for _, args := range []any{readArgs, writeArgs} {
					data, err := json.Marshal(args)
					if err != nil {
						t.Fatal(err)
					}
					if strings.Contains(string(data), "namespace") || strings.Contains(string(data), "expected_uid") {
						t.Fatalf("legacy activity payload changed: %s", data)
					}
				}
			}
		})
	}
}

func TestCRBindingsReplayLegacyHistory(t *testing.T) {
	module := &Module{getCRFn: temporalutil.NewExecuteActivityFunc[getCRArgs, getCRResult](ModuleName, "get_cr", nil, temporalutil.DefaultFastTimeout), setCRStatusConditionFn: temporalutil.NewExecuteActivityFunc[setCRStatusConditionArgs, setCRStatusConditionResult](ModuleName, "set_cr_status_condition", nil, temporalutil.DefaultFastTimeout)}
	rt, session := nodeMutationScript(t, module, `
    gvr = kubernetes.gvr("example.com", "v1", "requests")
    kubernetes.get_cr("test", "request", gvr)
    kubernetes.set_cr_condition("test", "request", gvr, "Complete", "True", "Complete", "completed")
`)
	payload := func(value any) string {
		t.Helper()
		p, err := converter.GetDefaultDataConverter().ToPayloads(value)
		if err != nil {
			t.Fatal(err)
		}
		b, err := protojson.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	// This command stream predates namespace and expected_uid arguments.
	encoded := fmt.Sprintf(`{"events":[
{"eventId":"1","eventType":"EVENT_TYPE_WORKFLOW_EXECUTION_STARTED","workflowExecutionStartedEventAttributes":{"workflowType":{"name":"legacy-cr"},"taskQueue":{"name":"test"}}},
{"eventId":"2","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"3","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"4","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"2","startedEventId":"3"}},
{"eventId":"5","eventType":"EVENT_TYPE_ACTIVITY_TASK_SCHEDULED","activityTaskScheduledEventAttributes":{"activityId":"5","activityType":{"name":"kubernetes/get_cr"},"taskQueue":{"name":"test"},"workflowTaskCompletedEventId":"4"}},
{"eventId":"6","eventType":"EVENT_TYPE_ACTIVITY_TASK_STARTED","activityTaskStartedEventAttributes":{"scheduledEventId":"5"}},
{"eventId":"7","eventType":"EVENT_TYPE_ACTIVITY_TASK_COMPLETED","activityTaskCompletedEventAttributes":{"scheduledEventId":"5","startedEventId":"6","result":%s}},
{"eventId":"8","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"9","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"10","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"8","startedEventId":"9"}},
{"eventId":"11","eventType":"EVENT_TYPE_ACTIVITY_TASK_SCHEDULED","activityTaskScheduledEventAttributes":{"activityId":"11","activityType":{"name":"kubernetes/set_cr_status_condition"},"taskQueue":{"name":"test"},"workflowTaskCompletedEventId":"10"}},
{"eventId":"12","eventType":"EVENT_TYPE_ACTIVITY_TASK_STARTED","activityTaskStartedEventAttributes":{"scheduledEventId":"11"}},
{"eventId":"13","eventType":"EVENT_TYPE_ACTIVITY_TASK_COMPLETED","activityTaskCompletedEventAttributes":{"scheduledEventId":"11","startedEventId":"12","result":%s}},
{"eventId":"14","eventType":"EVENT_TYPE_WORKFLOW_TASK_SCHEDULED","workflowTaskScheduledEventAttributes":{}},
{"eventId":"15","eventType":"EVENT_TYPE_WORKFLOW_TASK_STARTED"},
{"eventId":"16","eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED","workflowTaskCompletedEventAttributes":{"scheduledEventId":"14","startedEventId":"15"}},
{"eventId":"17","eventType":"EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED","workflowExecutionCompletedEventAttributes":{"workflowTaskCompletedEventId":"16"}}
]}`, payload(map[string]any{"object": map[string]any{}}), payload(map[string]any{"success": true}))
	var history historypb.History
	if err := protojson.Unmarshal([]byte(encoded), &history); err != nil {
		t.Fatal(err)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error { return executeNodeMutationScript(ctx, rt, session) }, workflow.RegisterOptions{Name: "legacy-cr"})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), &history); err != nil {
		t.Fatal(err)
	}
}
