// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	coreV1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func activitiesWithNodeClient(clientset kubernetes.Interface) *Activities {
	return &Activities{
		clientsetFactory: func(_ string) (kubernetes.Interface, error) {
			return clientset, nil
		},
	}
}

func TestSetNodeStatusCondition(t *testing.T) {
	t.Parallel()

	transitionTime := metaV1.NewTime(time.Date(2026, time.July, 1, 12, 0, 0, 0, time.UTC))
	clientset := fake.NewSimpleClientset(&coreV1.Node{
		ObjectMeta: metaV1.ObjectMeta{Name: "worker-1", ResourceVersion: "7"},
		Status: coreV1.NodeStatus{Conditions: []coreV1.NodeCondition{
			{Type: coreV1.NodeReady, Status: coreV1.ConditionTrue},
			{
				Type:               coreV1.NodeConditionType("Maintenance"),
				Status:             coreV1.ConditionFalse,
				LastTransitionTime: transitionTime,
			},
		}},
	})
	activities := activitiesWithNodeClient(clientset)

	result, err := activities.setNodeStatusCondition(context.Background(), setNodeStatusConditionArgs{
		ClusterName:   "cluster-a",
		NodeName:      "worker-1",
		ConditionType: coreV1.NodeConditionType("Maintenance"),
		Status:        coreV1.ConditionFalse,
		Reason:        "Scheduled",
		Message:       "maintenance requested",
	})
	if err != nil {
		t.Fatalf("setNodeStatusCondition() error = %v", err)
	}
	if !result.Success {
		t.Fatal("setNodeStatusCondition() Success = false, want true")
	}

	node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated node: %v", err)
	}
	if len(node.Status.Conditions) != 2 {
		t.Fatalf("len(Conditions) = %d, want 2", len(node.Status.Conditions))
	}
	condition := node.Status.Conditions[1]
	if condition.Reason != "Scheduled" || condition.Message != "maintenance requested" {
		t.Fatalf("condition = %+v, want updated reason and message", condition)
	}
	if !condition.LastTransitionTime.Equal(&transitionTime) {
		t.Fatalf("LastTransitionTime = %v, want %v", condition.LastTransitionTime, transitionTime)
	}
	if condition.LastHeartbeatTime.IsZero() {
		t.Fatal("LastHeartbeatTime is zero")
	}

	actions := clientset.Actions()
	patchAction, ok := actions[len(actions)-2].(clienttesting.PatchAction)
	if !ok {
		t.Fatalf("mutation action = %T, want clienttesting.PatchAction", actions[len(actions)-2])
	}
	if got := patchAction.GetSubresource(); got != "status" {
		t.Fatalf("update subresource = %q, want status", got)
	}
	if got := patchAction.GetPatchType(); got != types.StrategicMergePatchType {
		t.Fatalf("patch type = %q, want %q", got, types.StrategicMergePatchType)
	}
	var patch struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Status struct {
			Conditions []nodeConditionStrategicMergePatch `json:"conditions"`
		} `json:"status"`
	}
	if err := json.Unmarshal(patchAction.GetPatch(), &patch); err != nil {
		t.Fatalf("unmarshal condition patch: %v", err)
	}
	if patch.Metadata.ResourceVersion != "7" {
		t.Fatalf("patch resourceVersion = %q, want 7", patch.Metadata.ResourceVersion)
	}
	if len(patch.Status.Conditions) != 1 || patch.Status.Conditions[0].Type != coreV1.NodeConditionType("Maintenance") {
		t.Fatalf("patch conditions = %#v, want only Maintenance", patch.Status.Conditions)
	}
}

func TestSetNodeStatusConditionAppendsNewType(t *testing.T) {
	t.Parallel()

	clientset := fake.NewSimpleClientset(&coreV1.Node{
		ObjectMeta: metaV1.ObjectMeta{Name: "worker-1"},
		Status: coreV1.NodeStatus{Conditions: []coreV1.NodeCondition{
			{Type: coreV1.NodeReady, Status: coreV1.ConditionTrue},
		}},
	})
	activities := activitiesWithNodeClient(clientset)

	_, err := activities.setNodeStatusCondition(context.Background(), setNodeStatusConditionArgs{
		NodeName:      "worker-1",
		ConditionType: coreV1.NodeConditionType("PhaseState"),
		Status:        coreV1.ConditionTrue,
		Reason:        "production-powerreset",
	})
	if err != nil {
		t.Fatalf("setNodeStatusCondition() error = %v", err)
	}

	node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated node: %v", err)
	}
	if len(node.Status.Conditions) != 2 {
		t.Fatalf("len(Conditions) = %d, want 2", len(node.Status.Conditions))
	}
	found := false
	for _, condition := range node.Status.Conditions {
		if condition.Type == coreV1.NodeConditionType("PhaseState") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("Conditions = %#v, want PhaseState", node.Status.Conditions)
	}
}

func TestRemoveNodeStatusCondition(t *testing.T) {
	t.Parallel()

	clientset := fake.NewSimpleClientset(&coreV1.Node{
		ObjectMeta: metaV1.ObjectMeta{Name: "worker-1"},
		Status: coreV1.NodeStatus{Conditions: []coreV1.NodeCondition{
			{Type: coreV1.NodeReady, Status: coreV1.ConditionTrue},
			{Type: coreV1.NodeConditionType("PendingPhaseState"), Status: coreV1.ConditionTrue},
		}},
	})
	activities := activitiesWithNodeClient(clientset)
	args := removeNodeStatusConditionArgs{
		NodeName:      "worker-1",
		ConditionType: coreV1.NodeConditionType("PendingPhaseState"),
	}

	if _, err := activities.removeNodeStatusCondition(context.Background(), args); err != nil {
		t.Fatalf("removeNodeStatusCondition() error = %v", err)
	}
	if _, err := activities.removeNodeStatusCondition(context.Background(), args); err != nil {
		t.Fatalf("second removeNodeStatusCondition() error = %v", err)
	}

	node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated node: %v", err)
	}
	if len(node.Status.Conditions) != 1 || node.Status.Conditions[0].Type != coreV1.NodeReady {
		t.Fatalf("Conditions = %+v, want only Ready", node.Status.Conditions)
	}

	statusPatches := 0
	for _, action := range clientset.Actions() {
		if action.GetVerb() == "patch" && action.GetSubresource() == "status" {
			statusPatches++
			patchAction, ok := action.(clienttesting.PatchAction)
			if !ok {
				t.Fatalf("mutation action = %T, want clienttesting.PatchAction", action)
			}
			if patchAction.GetPatchType() != types.StrategicMergePatchType {
				t.Fatalf("patch type = %q, want %q", patchAction.GetPatchType(), types.StrategicMergePatchType)
			}
			var patch struct {
				Status struct {
					Conditions []nodeConditionStrategicMergePatch `json:"conditions"`
				} `json:"status"`
			}
			if err := json.Unmarshal(patchAction.GetPatch(), &patch); err != nil {
				t.Fatalf("unmarshal condition patch: %v", err)
			}
			if len(patch.Status.Conditions) != 1 ||
				patch.Status.Conditions[0].Patch != "delete" ||
				patch.Status.Conditions[0].Type != coreV1.NodeConditionType("PendingPhaseState") {
				t.Fatalf("patch conditions = %#v, want PendingPhaseState delete", patch.Status.Conditions)
			}
		}
	}
	if statusPatches != 2 {
		t.Fatalf("status patch actions = %d, want 2", statusPatches)
	}
}

func TestSetAndRemoveNodeLabel(t *testing.T) {
	t.Parallel()

	clientset := fake.NewSimpleClientset(&coreV1.Node{
		ObjectMeta: metaV1.ObjectMeta{
			Name:   "worker-1",
			Labels: map[string]string{"existing": "preserved"},
		},
	})
	activities := activitiesWithNodeClient(clientset)

	if _, err := activities.setNodeLabel(context.Background(), setNodeLabelArgs{
		NodeName: "worker-1",
		Key:      "node.example.com/pending-state",
		Value:    "production-powerreset",
	}); err != nil {
		t.Fatalf("setNodeLabel() error = %v", err)
	}
	removeArgs := removeNodeLabelArgs{
		NodeName: "worker-1",
		Key:      "node.example.com/pending-state",
	}
	if _, err := activities.removeNodeLabel(context.Background(), removeArgs); err != nil {
		t.Fatalf("removeNodeLabel() error = %v", err)
	}
	if _, err := activities.removeNodeLabel(context.Background(), removeArgs); err != nil {
		t.Fatalf("second removeNodeLabel() error = %v", err)
	}

	node, err := clientset.CoreV1().Nodes().Get(context.Background(), "worker-1", metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated node: %v", err)
	}
	if got := node.Labels["existing"]; got != "preserved" {
		t.Fatalf("existing label = %q, want preserved", got)
	}
	if _, ok := node.Labels["node.example.com/pending-state"]; ok {
		t.Fatal("pending-state label still exists")
	}

	labelPatches := 0
	for _, action := range clientset.Actions() {
		if action.GetVerb() != "patch" || action.GetSubresource() != "" {
			continue
		}
		labelPatches++
		patchAction, ok := action.(clienttesting.PatchAction)
		if !ok {
			t.Fatalf("mutation action = %T, want clienttesting.PatchAction", action)
		}
		if patchAction.GetPatchType() != types.StrategicMergePatchType {
			t.Fatalf("patch type = %q, want %q", patchAction.GetPatchType(), types.StrategicMergePatchType)
		}
	}
	if labelPatches != 3 {
		t.Fatalf("label patch actions = %d, want 3", labelPatches)
	}
}

func TestSetNodeLabelChecksUIDAndPriorValueInPatch(t *testing.T) {
	t.Parallel()
	const key = "node.example.com/state"
	const uid = "original-uid"
	for _, tc := range []struct {
		name, nodeUID, priorValue string
		labels                    map[string]string
		wantErr                   bool
	}{
		{name: "matching", nodeUID: uid, priorValue: "draining", labels: map[string]string{key: "draining"}},
		{name: "replacement node", nodeUID: "replacement-uid", priorValue: "draining", labels: map[string]string{key: "draining"}, wantErr: true},
		{name: "changed label", nodeUID: uid, priorValue: "draining", labels: map[string]string{key: "other"}, wantErr: true},
		{name: "desired value on first attempt", nodeUID: uid, priorValue: "draining", labels: map[string]string{key: "ready"}, wantErr: true},
		{name: "matching empty value", nodeUID: uid, labels: map[string]string{key: ""}},
		{name: "absent label differs from an empty value", nodeUID: uid, labels: map[string]string{}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.labels["other"] = "preserved"
			clientset := fake.NewSimpleClientset(&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{
				Name: "worker-1", UID: types.UID(tc.nodeUID), Labels: tc.labels,
			}})
			args := setNodeLabelArgs{NodeName: "worker-1", Key: key, Value: "ready", ExpectedUID: uid, ExpectedValue: &tc.priorValue}
			result, err := activitiesWithNodeClient(clientset).setNodeLabel(t.Context(), args)
			if tc.wantErr {
				if err == nil || result != nil {
					t.Fatalf("setNodeLabel() = %+v, %v, want a rejected patch", result, err)
				}
			} else if err != nil || result == nil || !result.Success {
				t.Fatalf("setNodeLabel() = %+v, %v, want success", result, err)
			}
			actions := clientset.Actions()
			if len(actions) != 1 {
				t.Fatalf("got %d API calls, want a single patch", len(actions))
			}
			patch, ok := actions[0].(clienttesting.PatchAction)
			if !ok || patch.GetPatchType() != types.JSONPatchType {
				t.Fatalf("action = %#v, want JSON Patch", actions[0])
			}
			node, err := clientset.CoreV1().Nodes().Get(t.Context(), args.NodeName, metaV1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want, present := tc.labels[key]
			if !tc.wantErr {
				want, present = args.Value, true
			}
			got, exists := node.Labels[key]
			if got != want || exists != present || node.Labels["other"] != "preserved" {
				t.Fatalf("labels after patch = %v, want %q present=%v and other label preserved", node.Labels, want, present)
			}
		})
	}
}

func TestSetNodeLabelRetriesAfterLostPatchResponse(t *testing.T) {
	t.Parallel()
	const (
		key = "node.example.com/state"
		uid = "original-uid"
	)
	for _, tc := range []struct {
		name        string
		replaceNode bool
		wantActions []string
	}{
		{name: "same node", wantActions: []string{"patch", "get"}},
		{name: "replacement node with desired label", replaceNode: true, wantActions: []string{"patch", "get", "patch"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			priorValue := "draining"
			args := setNodeLabelArgs{NodeName: "worker-1", Key: key, Value: "ready", ExpectedUID: uid, ExpectedValue: &priorValue}
			clientset := fake.NewSimpleClientset(&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{
				Name: args.NodeName, UID: uid, Labels: map[string]string{key: priorValue},
			}})
			applyPatch := clienttesting.ObjectReaction(clientset.Tracker())
			clientset.PrependReactor("patch", "nodes", func(action clienttesting.Action) (bool, runtime.Object, error) {
				handled, updated, err := applyPatch(action)
				if err != nil {
					return handled, updated, err
				}
				if tc.replaceNode {
					replacement := updated.(*coreV1.Node).DeepCopy()
					replacement.UID = "replacement-uid"
					if err := clientset.Tracker().Update(action.GetResource(), replacement, action.GetNamespace()); err != nil {
						return true, nil, err
					}
				}
				return true, nil, errors.New("patch response lost")
			})

			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			setLabel := activitiesWithNodeClient(clientset).setNodeLabel
			env.RegisterActivity(setLabel)
			env.ExecuteWorkflow(func(ctx workflow.Context) (bool, error) {
				ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
					StartToCloseTimeout: time.Minute,
					RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 2},
				})
				var result setNodeLabelResult
				err := workflow.ExecuteActivity(ctx, setLabel, args).Get(ctx, &result)
				return result.Success, err
			})
			if err := env.GetWorkflowError(); (err != nil) != tc.replaceNode {
				t.Fatalf("workflow error = %v, want error %t", err, tc.replaceNode)
			}
			if !tc.replaceNode {
				var success bool
				if err := env.GetWorkflowResult(&success); err != nil || !success {
					t.Fatalf("workflow success = %t, error = %v", success, err)
				}
			}
			actions := clientset.Actions()
			if len(actions) != len(tc.wantActions) {
				t.Fatalf("got %d Kubernetes calls, want %v", len(actions), tc.wantActions)
			}
			for i, want := range tc.wantActions {
				if got := actions[i].GetVerb(); got != want {
					t.Errorf("Kubernetes call %d = %q, want %q", i, got, want)
				}
			}
		})
	}
}

func TestNodeMutationValidation(t *testing.T) {
	t.Parallel()

	activities := &Activities{}
	tests := []struct {
		name string
		call func() error
	}{
		{
			name: "condition requires node",
			call: func() error {
				_, err := activities.setNodeStatusCondition(context.Background(), setNodeStatusConditionArgs{})
				return err
			},
		},
		{
			name: "condition status is validated",
			call: func() error {
				_, err := activities.setNodeStatusCondition(context.Background(), setNodeStatusConditionArgs{
					NodeName:      "worker-1",
					ConditionType: "Test",
					Status:        "invalid",
				})
				return err
			},
		},
		{
			name: "label requires key",
			call: func() error {
				_, err := activities.setNodeLabel(context.Background(), setNodeLabelArgs{NodeName: "worker-1"})
				return err
			},
		},
		{
			name: "label guard with UID alone",
			call: func() error {
				_, err := activities.setNodeLabel(context.Background(), setNodeLabelArgs{NodeName: "worker-1", Key: "state", ExpectedUID: "original-uid"})
				return err
			},
		},
		{
			name: "label guard with prior value alone",
			call: func() error {
				value := ""
				_, err := activities.setNodeLabel(context.Background(), setNodeLabelArgs{NodeName: "worker-1", Key: "state", ExpectedValue: &value})
				return err
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := test.call()
			if err == nil {
				t.Fatal("error = nil, want validation error")
			}
			appErr, ok := err.(*temporal.ApplicationError)
			if !ok {
				t.Fatalf("error type = %T, want *temporal.ApplicationError", err)
			}
			if !appErr.NonRetryable() {
				t.Fatal("validation error is retryable, want non-retryable")
			}
			if appErr.Type() != nonRetryableErrorTypeInvalidArgs {
				t.Fatalf("error type = %q, want %q", appErr.Type(), nonRetryableErrorTypeInvalidArgs)
			}
		})
	}
}

func TestWrapNodeMutationError(t *testing.T) {
	t.Parallel()

	permanentErrors := []error{
		k8serrors.NewBadRequest("invalid label"),
		k8serrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "worker-1", errors.New("forbidden")),
		k8serrors.NewNotFound(schema.GroupResource{Resource: "nodes"}, "worker-1"),
	}
	for _, permanentErr := range permanentErrors {
		wrapped := wrapNodeMutationError(permanentErr, "couldn't mutate node %q", "worker-1")
		appErr, ok := wrapped.(*temporal.ApplicationError)
		if !ok {
			t.Fatalf("error type = %T, want *temporal.ApplicationError", wrapped)
		}
		if !appErr.NonRetryable() {
			t.Fatalf("error %v is retryable, want non-retryable", permanentErr)
		}
		if appErr.Type() != nonRetryableErrorTypeNodeMutation {
			t.Fatalf("error type = %q, want %q", appErr.Type(), nonRetryableErrorTypeNodeMutation)
		}
	}

	transientErr := errors.New("connection reset")
	wrapped := wrapNodeMutationError(transientErr, "couldn't mutate node %q", "worker-1")
	if _, ok := wrapped.(*temporal.ApplicationError); ok {
		t.Fatalf("error type = %T, want retryable wrapped error", wrapped)
	}
	if !errors.Is(wrapped, transientErr) {
		t.Fatalf("error = %v, want wrapped transient error", wrapped)
	}
}

func nodeMutationScript(t *testing.T, module *Module, body string) (*scriptrt.Runtime, *scriptrt.Session) {
	t.Helper()

	runtime := scriptrt.NewRuntimeWithModules(
		slogt.New(t),
		scriptrt.NewModules(
			scriptrt.WithBuiltin(workflows.NewModule(nil)),
			scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
				"kubernetes module",
				func() scriptrt.StarDict {
					return module.ToStarDict()
				},
				module.StarTypes()...,
			)),
		),
	)
	session, err := runtime.LoadScript(&scriptrt.Script{
		Name: "node_mutations.star",
		Contents: fmt.Sprintf(`
def main():
%s
`, body),
	})
	if err != nil {
		t.Fatalf("load node mutation script: %v", err)
	}
	return runtime, session
}

func executeNodeMutationScript(ctx workflow.Context, runtime *scriptrt.Runtime, session *scriptrt.Session) error {
	mainValue, err := session.GetGlobal("main")
	if err != nil {
		return err
	}
	mainFn, ok := mainValue.(*starlark.Function)
	if !ok {
		return fmt.Errorf("main is %T, want *starlark.Function", mainValue)
	}
	_, err = scriptrt.ExecuteFn(ctx, runtime, mainFn, nil)
	return err
}

func TestNodeMutationStarlarkBindings(t *testing.T) {
	t.Parallel()

	var (
		setConditionArgs    setNodeStatusConditionArgs
		removeConditionArgs removeNodeStatusConditionArgs
		setLabelArgs        []setNodeLabelArgs
		removeLabelArgs     removeNodeLabelArgs
	)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(_ context.Context, args setNodeStatusConditionArgs) (*setNodeStatusConditionResult, error) {
			setConditionArgs = args
			return &setNodeStatusConditionResult{Success: true}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/set_node_status_condition"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args removeNodeStatusConditionArgs) (*removeNodeStatusConditionResult, error) {
			removeConditionArgs = args
			return &removeNodeStatusConditionResult{Success: true}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/remove_node_status_condition"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args setNodeLabelArgs) (*setNodeLabelResult, error) {
			setLabelArgs = append(setLabelArgs, args)
			return &setNodeLabelResult{Success: true}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/set_node_label"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args removeNodeLabelArgs) (*removeNodeLabelResult, error) {
			removeLabelArgs = args
			return &removeNodeLabelResult{Success: true}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/remove_node_label"},
	)

	module := &Module{
		setNodeStatusConditionFn: temporalutil.NewExecuteActivityFunc[setNodeStatusConditionArgs, setNodeStatusConditionResult](
			ModuleName, "set_node_status_condition", nil, temporalutil.DefaultFastTimeout,
		),
		removeNodeStatusConditionFn: temporalutil.NewExecuteActivityFunc[removeNodeStatusConditionArgs, removeNodeStatusConditionResult](
			ModuleName, "remove_node_status_condition", nil, temporalutil.DefaultFastTimeout,
		),
		setNodeLabelFn: temporalutil.NewExecuteActivityFunc[setNodeLabelArgs, setNodeLabelResult](
			ModuleName, "set_node_label", nil, temporalutil.DefaultFastTimeout,
		),
		removeNodeLabelFn: temporalutil.NewExecuteActivityFunc[removeNodeLabelArgs, removeNodeLabelResult](
			ModuleName, "remove_node_label", nil, temporalutil.DefaultFastTimeout,
		),
	}
	runtime, session := nodeMutationScript(t, module, `
    kubernetes.set_node_status_condition("cluster-a", "worker-1", "PhaseState", "True", reason="production-powerreset", message="reboot requested")
    kubernetes.remove_node_status_condition("cluster-a", "worker-1", "PendingPhaseState")
    kubernetes.set_node_label("cluster-a", "worker-1", "node.example.com/pending-state", "production-powerreset")
    kubernetes.set_node_label("cluster-a", "worker-1", "node.example.com/state", "ready", expected_uid="original-uid", expected_value="")
    kubernetes.remove_node_label("cluster-a", "worker-1", "node.example.com/pending-state")
`)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return executeNodeMutationScript(ctx, runtime, session)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("node mutation workflow error = %v", err)
	}

	if setConditionArgs.ClusterName != "cluster-a" || setConditionArgs.NodeName != "worker-1" {
		t.Fatalf("set condition target = %#v", setConditionArgs)
	}
	if setConditionArgs.ConditionType != "PhaseState" || setConditionArgs.Status != coreV1.ConditionTrue {
		t.Fatalf("set condition value = %#v", setConditionArgs)
	}
	if setConditionArgs.Reason != "production-powerreset" || setConditionArgs.Message != "reboot requested" {
		t.Fatalf("set condition details = %#v", setConditionArgs)
	}
	if removeConditionArgs.ConditionType != "PendingPhaseState" {
		t.Fatalf("remove condition args = %#v", removeConditionArgs)
	}
	if len(setLabelArgs) != 2 {
		t.Fatalf("set label calls = %d, want 2", len(setLabelArgs))
	}
	legacy := setLabelArgs[0]
	legacyJSON, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if string(legacyJSON) != `{"cluster_name":"cluster-a","node_name":"worker-1","key":"node.example.com/pending-state","value":"production-powerreset"}` {
		t.Fatalf("legacy set label activity payload = %s", legacyJSON)
	}
	guarded := setLabelArgs[1]
	if guarded.Key != "node.example.com/state" || guarded.Value != "ready" || guarded.ExpectedUID != "original-uid" || guarded.ExpectedValue == nil || *guarded.ExpectedValue != "" {
		t.Fatalf("set label args = %#v", setLabelArgs)
	}
	if removeLabelArgs.Key != "node.example.com/pending-state" {
		t.Fatalf("remove label args = %#v", removeLabelArgs)
	}
}

func TestSetNodeStatusConditionBindingRejectsInvalidStatus(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	runtime, session := nodeMutationScript(t, &Module{}, `
    kubernetes.set_node_status_condition("cluster-a", "worker-1", "PhaseState", "true")
`)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return executeNodeMutationScript(ctx, runtime, session)
	})
	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("workflow error = nil, want invalid status error")
	}
}
