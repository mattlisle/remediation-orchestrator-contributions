// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	coreV1 "k8s.io/api/core/v1"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/version"
	fakeDiscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes"
	kubernetesFake "k8s.io/client-go/kubernetes/fake"
	kubernetesTesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestCheckConnectivity(t *testing.T) {
	clientset := kubernetesFake.NewSimpleClientset(
		&coreV1.Node{ObjectMeta: metaV1.ObjectMeta{Name: "worker-1"}},
		&coreV1.Pod{ObjectMeta: metaV1.ObjectMeta{Name: "pod-1", Namespace: "default"}},
	)
	clientset.Discovery().(*fakeDiscovery.FakeDiscovery).FakedServerVersion = &version.Info{GitVersion: "v1.32.4"}

	activities := &Activities{
		allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
		clientsetFactory: func(clusterName string) (kubernetes.Interface, error) {
			if clusterName != "alpha" {
				t.Fatalf("clusterName = %q, want alpha", clusterName)
			}
			return clientset, nil
		},
	}

	result, err := activities.checkConnectivity(t.Context(), checkConnectivityArgs{ClusterName: "alpha"})
	if err != nil {
		t.Fatalf("checkConnectivity() error = %v", err)
	}
	if result.ClusterName != "alpha" {
		t.Errorf("ClusterName = %q, want alpha", result.ClusterName)
	}
	if result.ServerVersion != "v1.32.4" {
		t.Errorf("ServerVersion = %q, want v1.32.4", result.ServerVersion)
	}
	if result.NodeCount != 1 {
		t.Errorf("NodeCount = %d, want 1", result.NodeCount)
	}
	if result.PodCount != 1 {
		t.Errorf("PodCount = %d, want 1", result.PodCount)
	}
}

func TestCheckConnectivityReportsListFailure(t *testing.T) {
	clientset := kubernetesFake.NewSimpleClientset()
	clientset.PrependReactor("list", "nodes", func(kubernetesTesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("nodes denied")
	})

	activities := &Activities{
		clientsetFactory: func(string) (kubernetes.Interface, error) {
			return clientset, nil
		},
	}

	_, err := activities.checkConnectivity(t.Context(), checkConnectivityArgs{ClusterName: "alpha"})
	if err == nil {
		t.Fatal("checkConnectivity() error = nil, want node list error")
	}
	if !strings.Contains(err.Error(), `list Kubernetes nodes for context "alpha": nodes denied`) {
		t.Errorf("checkConnectivity() error = %v, want contextual node list error", err)
	}
}

func TestCheckConnectivityRequiresClusterName(t *testing.T) {
	activities := &Activities{
		clientsetFactory: func(string) (kubernetes.Interface, error) {
			t.Fatal("clientsetFactory called without a cluster name")
			return nil, nil
		},
	}

	_, err := activities.checkConnectivity(t.Context(), checkConnectivityArgs{})
	if err == nil {
		t.Fatal("checkConnectivity() error = nil, want missing cluster name error")
	}
	if !strings.Contains(err.Error(), "cluster name is required") {
		t.Errorf("checkConnectivity() error = %v, want missing cluster name error", err)
	}
}

func TestSingleConnectivityClusterName(t *testing.T) {
	tests := []struct {
		name         string
		clusterNames []string
		want         string
		wantErr      bool
	}{
		{name: "one cluster", clusterNames: []string{"alpha"}, want: "alpha"},
		{name: "no clusters", wantErr: true},
		{name: "multiple clusters", clusterNames: []string{"alpha", "beta"}, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := singleConnectivityClusterName(test.clusterNames)
			if (err != nil) != test.wantErr {
				t.Fatalf("singleConnectivityClusterName() error = %v, wantErr %t", err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("singleConnectivityClusterName() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestConnectivitySmokeTestInterpretResult(t *testing.T) {
	test := &connectivitySmokeTest{}
	raw, err := json.Marshal(connectivitySmokeReturn{
		Passed:        true,
		ClusterName:   "alpha",
		ServerVersion: "v1.32.4",
		NodeCount:     1,
		PodCount:      1,
	})
	if err != nil {
		t.Fatal(err)
	}

	got := test.InterpretResult(json.RawMessage(raw))
	if got.Status != modules.SmokeTestPassed {
		t.Errorf("Status = %q, want passed", got.Status)
	}
	if got.Details["context"] != "alpha" {
		t.Errorf("Details[context] = %q, want alpha", got.Details["context"])
	}

	raw, err = json.Marshal(connectivitySmokeReturn{Passed: false, Error: "nodes is forbidden"})
	if err != nil {
		t.Fatal(err)
	}
	got = test.InterpretResult(json.RawMessage(raw))
	if got.Status != modules.SmokeTestFailed {
		t.Errorf("connectivity failure Status = %q, want failed so it is attributed to the config or cluster", got.Status)
	}
	if got.Details["error"] != "nodes is forbidden" {
		t.Errorf("connectivity failure Details[error] = %q, want the script's error", got.Details["error"])
	}

	got = test.InterpretResult(json.RawMessage(`{bogus`))
	if got.Status != modules.SmokeTestError {
		t.Errorf("malformed result Status = %q, want error", got.Status)
	}
}

func TestConnectivitySmokeTestRegistryAndScript(t *testing.T) {
	registered, ok := modules.GetSmokeTest("kubernetes.connectivity")
	if !ok {
		t.Fatal(`modules.GetSmokeTest("kubernetes.connectivity") returned false`)
	}
	script, ok := registered.(modules.ScriptSmokeTest)
	if !ok {
		t.Fatalf("kubernetes.connectivity registered as %T, want modules.ScriptSmokeTest", registered)
	}
	if script.ModuleName() != ModuleName {
		t.Errorf("ModuleName = %q, want %q", script.ModuleName(), ModuleName)
	}
	if script.ScriptName() != connectivitySmokeScriptName {
		t.Errorf("ScriptName = %q, want %q", script.ScriptName(), connectivitySmokeScriptName)
	}
	if script.FunctionName() != connectivitySmokeFunctionName {
		t.Errorf("FunctionName = %q, want %q", script.FunctionName(), connectivitySmokeFunctionName)
	}
	args, err := script.BuildArgs(modules.SmokeTestContext{
		TenantConfigTOML: `
[modules.kubernetes]
kube_config_path = "/etc/maestro/kubeconfig"
sync_nodes_interval = "5m"
cluster_names = ["alpha"]
`,
	}, nil)
	if err != nil {
		t.Fatalf("BuildArgs() error = %v", err)
	}
	if len(args) != 0 {
		t.Errorf("BuildArgs() = %v, want no arguments", args)
	}
	_, err = script.BuildArgs(modules.SmokeTestContext{
		TenantConfigTOML: `
[modules.kubernetes]
kube_config_path = "/etc/maestro/kubeconfig"
sync_nodes_interval = "5m"
`,
	}, nil)
	if !errors.Is(err, modules.ErrInputRequired) {
		t.Errorf("BuildArgs() missing cluster name error = %v, want ErrInputRequired", err)
	}
	_, err = script.BuildArgs(modules.SmokeTestContext{
		TenantConfigTOML: `
[modules.kubernetes]
kube_config_path = "/etc/maestro/kubeconfig"
`,
	}, nil)
	if !errors.Is(err, modules.ErrInputRequired) {
		t.Errorf("BuildArgs() invalid config error = %v, want ErrInputRequired", err)
	}

	foundScripts := false
	for _, registeredScripts := range modules.ListRegisteredSmokeTestScripts() {
		if registeredScripts.ModuleName == ModuleName {
			foundScripts = true
			break
		}
	}
	if !foundScripts {
		t.Fatalf("no registered smoke-test scripts found for module %q", ModuleName)
	}

	contents, err := smokeTestScripts.ReadFile(connectivitySmokeScriptName)
	if err != nil {
		t.Fatalf("read %s: %v", connectivitySmokeScriptName, err)
	}
	emptyModule := scriptrt.ModuleFunc("test stand-in", func() scriptrt.StarDict {
		return scriptrt.StarDict{}
	})
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule(ModuleName, emptyModule),
	))
	session, err := runtime.LoadScript(&scriptrt.Script{
		Name:     connectivitySmokeScriptName,
		Contents: string(contents),
	})
	if err != nil {
		t.Fatalf("load %s: %v", connectivitySmokeScriptName, err)
	}
	workflow, err := session.GetWorkflow(connectivitySmokeFunctionName)
	if err != nil {
		t.Fatalf("GetWorkflow(%q): %v", connectivitySmokeFunctionName, err)
	}
	if _, err := scriptrt.NewArgsFromMap(runtime, workflow.MainFn, args); err != nil {
		t.Errorf("NewArgsFromMap() error = %v", err)
	}
}
