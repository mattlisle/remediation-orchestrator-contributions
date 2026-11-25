// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	coreV1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	topo "github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type recordingEntrypointStore struct {
	store.Store
	calls          int
	tenantUUID     string
	entrypointType scriptrt.EntrypointType
	entrypoints    []*scriptrt.Entrypoint
}

func (s *recordingEntrypointStore) GetLatestEntrypoints(ctx context.Context, entrypointType scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	s.calls++
	s.entrypointType = entrypointType
	if tenantUUID := tenantcontext.ResolveUUIDFromContext(ctx); tenantUUID != nil {
		s.tenantUUID = tenantUUID.String()
	}
	return slices.DeleteFunc(slices.Clone(s.entrypoints), func(e *scriptrt.Entrypoint) bool {
		return e.Type() != entrypointType
	}), nil
}

func writeTestKubeConfig(t *testing.T) string {
	t.Helper()
	kubeConfig := `
apiVersion: v1
kind: Config
clusters:
- name: beta
  cluster:
    server: https://beta.example.invalid
- name: alpha
  cluster:
    server: https://alpha.example.invalid
contexts:
- name: beta
  context:
    cluster: beta
    user: beta
- name: alpha
  context:
    cluster: alpha
    user: alpha
current-context: beta
users:
- name: beta
  user:
    token: beta-token
- name: alpha
  user:
    token: alpha-token
`
	path := t.TempDir() + "/kubeconfig"
	if err := os.WriteFile(path, []byte(kubeConfig), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	return path
}

func TestUpsertNodes_DeletesStaleNodes(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	const tenantA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	const tenantB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	ctx := context.Background()
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA)
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB)
	a := &Activities{p: pool}

	oldTime := time.Now().UTC().Add(-1 * time.Hour)
	_, err := pool.Exec(ctx, `
		INSERT INTO kubernetes_nodes (tenant_uuid, name, cluster_name, uid, taints, unschedulable, updated_at)
		VALUES
			($1, 'stale-node', 'test-cluster', 'uid-stale-a', '[]', false, $3),
			($1, 'other-cluster-node', 'other-cluster', 'uid-other-a', '[]', false, $4),
			($2, 'stale-node', 'test-cluster', 'uid-stale-b', '[]', false, $5)
	`, tenantA, tenantB, oldTime, oldTime, oldTime)
	if err != nil {
		t.Fatalf("Failed to insert seed data: %v", err)
	}

	currentNodes := []*Node{
		{UID: "uid-active-1", Name: "active-node-1", Cluster: "test-cluster", Taints: []*Taint{}, DomainLabel: "rack01"},
		{UID: "uid-active-2", Name: "active-node-2", Cluster: "test-cluster", Taints: []*Taint{}, DomainLabel: "rack01"}, // dup → should dedupe
		{UID: "uid-active-3", Name: "active-node-3", Cluster: "test-cluster", Taints: []*Taint{}, DomainLabel: "rack02"},
		{UID: "", Name: "active-node-4", Cluster: "test-cluster", Taints: []*Taint{}, DomainLabel: ""}, // empty UID → should be skipped
	}
	err = a.upsertNodes(ctxA, currentNodes, "test-cluster")
	if err != nil {
		t.Fatalf("upsertNodes() error = %v", err)
	}

	var count int
	err = pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM kubernetes_nodes WHERE tenant_uuid = $1 AND cluster_name = 'test-cluster'`, tenantA).Scan(&count)
	if err != nil {
		t.Fatalf("Failed to query nodes: %v", err)
	}
	if count != 3 {
		t.Errorf("Expected 3 nodes in test-cluster (stale node deleted, empty UID skipped), got %d", count)
	}

	err = pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM kubernetes_nodes WHERE tenant_uuid = $1 AND cluster_name = 'other-cluster'`, tenantA).Scan(&count)
	if err != nil {
		t.Fatalf("Failed to query other-cluster nodes: %v", err)
	}
	if count != 1 {
		t.Errorf("Expected 1 node in other-cluster (untouched), got %d", count)
	}

	err = pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM kubernetes_nodes WHERE tenant_uuid = $1 AND cluster_name = 'test-cluster'`, tenantB).Scan(&count)
	if err != nil {
		t.Fatalf("Failed to query tenant B nodes: %v", err)
	}
	if count != 1 {
		t.Errorf("Expected 1 tenant B node in test-cluster (untouched), got %d", count)
	}

	err = pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM domains WHERE tenant_uuid = $1 AND cluster_id = 'test-cluster'`, tenantA).Scan(&count)
	if err != nil {
		t.Fatalf("Failed to query tenant domains: %v", err)
	}
	if count != 2 {
		t.Errorf("Expected 2 tenant domain rows, got %d", count)
	}

	err = pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM domains WHERE tenant_uuid = $1`, tenantB).Scan(&count)
	if err != nil {
		t.Fatalf("Failed to query tenant B domains: %v", err)
	}
	if count != 0 {
		t.Errorf("Expected 0 tenant B domain rows, got %d", count)
	}

	err = a.upsertNodes(ctxB, []*Node{
		{UID: "uid-active-b1", Name: "active-node-1", Cluster: "test-cluster", Taints: []*Taint{}, DomainLabel: "rack03"},
	}, "test-cluster")
	if err != nil {
		t.Fatalf("tenant B upsertNodes() error = %v", err)
	}

	nodesA, err := a.getNodesFromDB(ctxA)
	if err != nil {
		t.Fatalf("getNodesFromDB(ctxA) error = %v", err)
	}
	if len(nodesA) != 4 {
		t.Fatalf("getNodesFromDB(ctxA) returned %d nodes, want 4", len(nodesA))
	}
	hierarchyA, err := a.GetTopologyHierarchyCtx(ctxA)
	if err != nil {
		t.Fatalf("GetTopologyHierarchyCtx(ctxA) error = %v", err)
	}
	domainA := hierarchyA.Root().Child(topo.ScopeTypeDomain, "rack01")
	if domainA == nil {
		t.Fatal("GetTopologyHierarchyCtx(ctxA) is missing domain rack01")
	}
	if racks := domainA.ChildrenOfType(topo.ScopeTypeRack); len(racks) != 0 {
		t.Fatalf("GetTopologyHierarchyCtx(ctxA) racks = %v, want none", racks)
	}
	wantDomainNodes := []string{"active-node-1", "active-node-2"}
	if got := domainA.DescendantNodeNames(); !reflect.DeepEqual(got, wantDomainNodes) {
		t.Fatalf("GetTopologyHierarchyCtx(ctxA) domain nodes = %v, want %v", got, wantDomainNodes)
	}
	if unscoped := hierarchyA.Root().Child(topo.ScopeTypeNode, "other-cluster-node"); unscoped == nil {
		t.Fatal("GetTopologyHierarchyCtx(ctxA) is missing unscoped node")
	}

	nodesB, err := a.getNodesFromDB(ctxB)
	if err != nil {
		t.Fatalf("getNodesFromDB(ctxB) error = %v", err)
	}
	if len(nodesB) != 1 {
		t.Fatalf("getNodesFromDB(ctxB) returned %d nodes, want 1", len(nodesB))
	}
	if nodesB[0].Name != "active-node-1" || nodesB[0].DomainLabel != "rack03" {
		t.Fatalf("tenant B node = %+v, want active-node-1 with rack03", nodesB[0])
	}
	hierarchyB, err := a.GetTopologyHierarchyCtx(ctxB)
	if err != nil {
		t.Fatalf("GetTopologyHierarchyCtx(ctxB) error = %v", err)
	}
	if domainB := hierarchyB.Root().Child(topo.ScopeTypeDomain, "rack03"); domainB == nil {
		t.Fatal("GetTopologyHierarchyCtx(ctxB) is missing domain rack03")
	}

	defaultNodes, err := a.getNodesFromDB(context.Background())
	if err != nil {
		t.Fatalf("getNodesFromDB(default) error = %v", err)
	}
	if len(defaultNodes) != 0 {
		t.Fatalf("getNodesFromDB(default) returned %d nodes, want 0", len(defaultNodes))
	}

	var defaultCount int
	err = pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM kubernetes_nodes WHERE tenant_uuid = $1`, tenant.DefaultTenantUUID).Scan(&defaultCount)
	if err != nil {
		t.Fatalf("Failed to query default tenant nodes: %v", err)
	}
	if defaultCount != 0 {
		t.Fatalf("default tenant node count = %d, want 0", defaultCount)
	}
}

func TestUpsertNodes_HostnameReuseCreatesNewRow(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	const tenantA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantA)
	a := &Activities{p: pool}

	if err := a.upsertNodes(ctx, []*Node{
		{UID: "uid-old", Name: "worker-1", Cluster: "test-cluster", Taints: []*Taint{}},
	}, "test-cluster"); err != nil {
		t.Fatalf("initial upsertNodes() error = %v", err)
	}

	if err := a.upsertNodes(ctx, []*Node{
		{UID: "uid-new", Name: "worker-1", Cluster: "test-cluster", Taints: []*Taint{}},
	}, "test-cluster"); err != nil {
		t.Fatalf("replacement upsertNodes() error = %v", err)
	}

	var count int
	if err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM kubernetes_nodes WHERE tenant_uuid = $1 AND cluster_name = 'test-cluster' AND name = 'worker-1'`,
		tenantA).Scan(&count); err != nil {
		t.Fatalf("query hostname rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("hostname row count = %d, want 1", count)
	}

	var uid string
	if err := pool.QueryRow(ctx,
		`SELECT uid FROM kubernetes_nodes WHERE tenant_uuid = $1 AND cluster_name = 'test-cluster' AND name = 'worker-1'`,
		tenantA).Scan(&uid); err != nil {
		t.Fatalf("query uid: %v", err)
	}
	if uid != "uid-new" {
		t.Fatalf("uid = %q, want uid-new", uid)
	}
}

func TestUpsertNodesSyncsRuntimeStatus(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	const tenantUUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantUUID)
	a := &Activities{p: pool}

	if err := a.upsertNodes(ctx, []*Node{{
		UID:         "uid-worker-1",
		Name:        "worker-1",
		Cluster:     "test-cluster",
		ProviderID:  "oci://ocid1.instance.before",
		BootID:      "boot-before",
		ReadyStatus: "False",
		Taints:      []*Taint{},
	}}, "test-cluster"); err != nil {
		t.Fatalf("initial upsertNodes() error = %v", err)
	}

	if err := a.upsertNodes(ctx, []*Node{{
		UID:         "uid-worker-1",
		Name:        "worker-1",
		Cluster:     "test-cluster",
		ProviderID:  "oci://ocid1.instance.current",
		BootID:      "boot-after",
		ReadyStatus: "True",
		Taints:      []*Taint{},
	}}, "test-cluster"); err != nil {
		t.Fatalf("updated upsertNodes() error = %v", err)
	}

	nodes, err := a.getNodesFromDB(ctx)
	if err != nil {
		t.Fatalf("getNodesFromDB() error = %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("getNodesFromDB() returned %d nodes, want 1", len(nodes))
	}
	if nodes[0].ProviderID != "oci://ocid1.instance.current" {
		t.Fatalf("ProviderID = %q, want current OCI provider ID", nodes[0].ProviderID)
	}
	if nodes[0].BootID != "boot-after" {
		t.Fatalf("BootID = %q, want boot-after", nodes[0].BootID)
	}
	if nodes[0].ReadyStatus != "True" {
		t.Fatalf("ReadyStatus = %q, want True", nodes[0].ReadyStatus)
	}
}

func TestUpsertNodesBulkLoadsLargeCluster(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	const tenantUUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	const clusterName = "large-cluster"
	const nodeCount = 5914
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantUUID)
	a := &Activities{p: pool}

	nodes := make([]*Node, 0, nodeCount)
	for i := range nodeCount {
		nodes = append(nodes, &Node{
			UID:           fmt.Sprintf("uid-worker-%04d", i),
			Name:          fmt.Sprintf("worker-%04d", i),
			Cluster:       clusterName,
			ProviderID:    fmt.Sprintf("oci://ocid1.instance.%04d", i),
			BootID:        fmt.Sprintf("boot-%04d", i),
			ReadyStatus:   "True",
			Taints:        []*Taint{},
			Unschedulable: i%100 == 0,
			DomainLabel:   fmt.Sprintf("rack-%02d", i%100),
		})
	}
	nodes[0].Taints = []*Taint{{
		Key:    "dedicated",
		Value:  "breakfix",
		Effect: "NoSchedule",
	}}

	if err := a.upsertNodes(ctx, nodes, clusterName); err != nil {
		t.Fatalf("upsertNodes() error = %v", err)
	}
	nodes[nodeCount-1].ProviderID = "oci://ocid1.instance.updated"
	if err := a.upsertNodes(ctx, nodes, clusterName); err != nil {
		t.Fatalf("second upsertNodes() error = %v", err)
	}

	var count int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM kubernetes_nodes
		WHERE tenant_uuid = $1 AND cluster_name = $2
	`, tenantUUID, clusterName).Scan(&count); err != nil {
		t.Fatalf("query node count: %v", err)
	}
	if count != nodeCount {
		t.Fatalf("node count = %d, want %d", count, nodeCount)
	}

	var providerID string
	if err := pool.QueryRow(ctx, `
		SELECT provider_id
		FROM kubernetes_nodes
		WHERE tenant_uuid = $1 AND cluster_name = $2 AND uid = $3
	`, tenantUUID, clusterName, nodes[nodeCount-1].UID).Scan(&providerID); err != nil {
		t.Fatalf("query updated provider ID: %v", err)
	}
	if providerID != nodes[nodeCount-1].ProviderID {
		t.Fatalf("provider ID = %q, want %q", providerID, nodes[nodeCount-1].ProviderID)
	}

	var nonEmptyTaints []*Taint
	if err := pool.QueryRow(ctx, `
		SELECT taints
		FROM kubernetes_nodes
		WHERE tenant_uuid = $1 AND cluster_name = $2 AND uid = $3
	`, tenantUUID, clusterName, nodes[0].UID).Scan(&nonEmptyTaints); err != nil {
		t.Fatalf("query non-empty taints: %v", err)
	}
	if !reflect.DeepEqual(nonEmptyTaints, nodes[0].Taints) {
		t.Fatalf("taints = %#v, want %#v", nonEmptyTaints, nodes[0].Taints)
	}

	var emptyTaints []*Taint
	if err := pool.QueryRow(ctx, `
		SELECT taints
		FROM kubernetes_nodes
		WHERE tenant_uuid = $1 AND cluster_name = $2 AND uid = $3
	`, tenantUUID, clusterName, nodes[1].UID).Scan(&emptyTaints); err != nil {
		t.Fatalf("query empty taints: %v", err)
	}
	if len(emptyTaints) != 0 {
		t.Fatalf("empty taints = %#v, want empty", emptyTaints)
	}
}

func TestSyncNodesToDBIncludesPendingExternalRemediation(t *testing.T) {
	ctx := t.Context()
	entrypoint := testExternalRemediationEntrypoint(t, "handoff", false, DefaultExternalRemediationGVR(), false)
	st := mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{{ID: entrypoint.ScriptID(), Name: entrypoint.ScriptName()}}})
	if err := st.AddOrUpdateEntrypoint(ctx, entrypoint); err != nil {
		t.Fatal(err)
	}
	a := externalRemediationTestActivities(t, DefaultExternalRemediationGVR(), map[string][]map[string]any{
		"alpha": {externalRemediationObject("request-1", "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "worker-1")},
	})
	a.p = dbtest.NewMaestroTestDB(t)
	a.store = st
	a.clientsetFactory = func(cluster string) (kubernetes.Interface, error) {
		if cluster != "alpha" {
			t.Errorf("node list cluster = %q, want alpha", cluster)
		}
		return fake.NewClientset(), nil
	}
	result, err := a.syncNodesToDB(ctx, syncNodesToDBArgs{ClusterName: "alpha"})
	if err != nil {
		t.Fatal(err)
	}
	want := []*ExtRR{{Name: "request-1", UID: "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", NodeName: "worker-1", GVR: DefaultExternalRemediationGVR(), HealthEvent: map[string]any{"nodeName": "worker-1", "checkName": "maintenance"}}}
	if result.ClusterName != "alpha" || !reflect.DeepEqual(result.PendingExtRRs, want) {
		t.Fatalf("sync result = %+v, want cluster alpha and complete pending requests %+v", result, want)
	}
}

func TestSyncNodesToDBResultDoesNotContainNodeSnapshots(t *testing.T) {
	result := syncNodesToDBResult{
		syncNodesToDBArgs:  syncNodesToDBArgs{ClusterName: "large-cluster"},
		NumNodes:           5914,
		NumNodesWithTaints: 5911,
		NumCordonedNodes:   3,
	}

	payload, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	if len(payload) >= 1024 {
		t.Fatalf("serialized result is %d bytes, want less than 1024", len(payload))
	}
	for _, field := range []string{"nodes", "node_uid_by_name", "cordoned_nodes", "tainted_nodes"} {
		if strings.Contains(string(payload), `"`+field+`"`) {
			t.Fatalf("serialized result contains node snapshot field %q: %s", field, payload)
		}
	}
}

func TestGetPendingCRsUsesExplicitTenantContext(t *testing.T) {
	const explicitTenant = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	tests := []struct {
		name       string
		ctx        context.Context
		wantTenant string
	}{
		{
			name:       "defaults missing tenant context",
			ctx:        t.Context(),
			wantTenant: tenant.DefaultTenantUUID.String(),
		},
		{
			name:       "preserves tenant context",
			ctx:        tenantcontext.WithTenantUUIDInContext(t.Context(), explicitTenant),
			wantTenant: explicitTenant,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := &recordingEntrypointStore{}
			crs, pollErrors, err := (&Activities{
				kubeConfigPath: writeTestKubeConfig(t),
				store:          st,
			}).getPendingCRs(tc.ctx, "alpha")
			if err != nil {
				t.Fatal(err)
			}
			if len(crs) != 0 {
				t.Fatalf("pending CRs = %d, want 0", len(crs))
			}
			if len(pollErrors) != 0 {
				t.Fatalf("poll errors = %v, want none", pollErrors)
			}
			if st.calls != 1 {
				t.Fatalf("GetLatestEntrypoints calls = %d, want 1", st.calls)
			}
			if st.entrypointType != scriptrt.EntrypointTypeOnCRCreated {
				t.Fatalf("entrypoint type = %s, want %s", st.entrypointType, scriptrt.EntrypointTypeOnCRCreated)
			}
			if st.tenantUUID != tc.wantTenant {
				t.Fatalf("tenant UUID = %q, want %q", st.tenantUUID, tc.wantTenant)
			}
		})
	}
}

func TestGetPendingExtRRsUsesExplicitTenantContext(t *testing.T) {
	const explicitTenant = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	tests := []struct {
		name       string
		ctx        context.Context
		wantTenant string
	}{
		{
			name:       "defaults missing tenant context",
			ctx:        t.Context(),
			wantTenant: tenant.DefaultTenantUUID.String(),
		},
		{
			name:       "preserves tenant context",
			ctx:        tenantcontext.WithTenantUUIDInContext(t.Context(), explicitTenant),
			wantTenant: explicitTenant,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := &recordingEntrypointStore{}
			extrrs, err := (&Activities{
				kubeConfigPath: writeTestKubeConfig(t),
				store:          st,
			}).getPendingExtRRs(tc.ctx, "alpha")
			if err != nil {
				t.Fatal(err)
			}
			if len(extrrs) != 0 {
				t.Fatalf("pending ExtRRs = %d, want 0", len(extrrs))
			}
			if st.calls != 1 {
				t.Fatalf("GetLatestEntrypoints calls = %d, want 1", st.calls)
			}
			if st.entrypointType != scriptrt.EntrypointTypeOnExternalRemediation {
				t.Fatalf("entrypoint type = %s, want %s", st.entrypointType, scriptrt.EntrypointTypeOnExternalRemediation)
			}
			if st.tenantUUID != tc.wantTenant {
				t.Fatalf("tenant UUID = %q, want %q", st.tenantUUID, tc.wantTenant)
			}
		})
	}
}

func TestTriggerEntrypointActivitiesUseExplicitTenantContext(t *testing.T) {
	const explicitTenant = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	callbacks := []struct {
		name           string
		entrypointType scriptrt.EntrypointType
		call           func(context.Context, *Activities) error
	}{
		{
			name:           "cordon",
			entrypointType: scriptrt.EntrypointTypeOnCordonNode,
			call: func(ctx context.Context, a *Activities) error {
				_, err := a.triggerOnCordonWorkflows(ctx, triggerOnCordonArgs{ClusterName: "cluster"})
				return err
			},
		},
		{
			name:           "taint",
			entrypointType: scriptrt.EntrypointTypeOnTaintNode,
			call: func(ctx context.Context, a *Activities) error {
				_, err := a.triggerOnTaintWorkflows(ctx, triggerOnTaintArgs{ClusterName: "cluster"})
				return err
			},
		},
		{
			name:           "cr created",
			entrypointType: scriptrt.EntrypointTypeOnCRCreated,
			call: func(ctx context.Context, a *Activities) error {
				_, err := a.triggerOnCRCreatedWorkflows(ctx, triggerOnCRCreatedArgs{ClusterName: "cluster"})
				return err
			},
		},
		{
			name:           "external remediation",
			entrypointType: scriptrt.EntrypointTypeOnExternalRemediation,
			call: func(ctx context.Context, a *Activities) error {
				_, err := a.triggerOnExternalRemediationWorkflows(ctx, triggerOnExternalRemediationArgs{ClusterName: "cluster"})
				return err
			},
		},
	}

	for _, cb := range callbacks {
		t.Run(cb.name, func(t *testing.T) {
			tests := []struct {
				name       string
				ctx        context.Context
				wantTenant string
			}{
				{
					name:       "defaults missing tenant context",
					ctx:        t.Context(),
					wantTenant: tenant.DefaultTenantUUID.String(),
				},
				{
					name:       "preserves tenant context",
					ctx:        tenantcontext.WithTenantUUIDInContext(t.Context(), explicitTenant),
					wantTenant: explicitTenant,
				},
			}

			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					st := &recordingEntrypointStore{}
					if err := cb.call(tc.ctx, &Activities{
						store: st,
						p:     dbtest.NewMaestroTestDB(t),
					}); err != nil {
						t.Fatal(err)
					}
					if st.calls != 1 {
						t.Fatalf("GetLatestEntrypoints calls = %d, want 1", st.calls)
					}
					if st.entrypointType != cb.entrypointType {
						t.Fatalf("entrypoint type = %s, want %s", st.entrypointType, cb.entrypointType)
					}
					if st.tenantUUID != tc.wantTenant {
						t.Fatalf("tenant UUID = %q, want %q", st.tenantUUID, tc.wantTenant)
					}
				})
			}
		})
	}
}

func TestTriggerOnTaintWorkflowsUsesSharedEntrypointRequest(t *testing.T) {
	const (
		tenantID    = "tenant-a"
		tenantUUID  = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		clusterName = "cluster"
		nodeName    = "node-1"
		taintKey    = "tenant-taint"
	)
	tests := []struct {
		name               string
		scriptName         string
		callbackName       string
		entrypointTaintKey string
		wantTaintArg       bool
	}{
		{
			name:               "taint key entrypoint",
			scriptName:         "tenant_taint_key.star",
			callbackName:       "tenant_taint_key_callback",
			entrypointTaintKey: taintKey,
			wantTaintArg:       true,
		},
		{
			name:         "all taints entrypoint",
			scriptName:   "tenant_all_taints.star",
			callbackName: "tenant_all_taints_callback",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			entrypoint := testOnTaintEntrypoint(t, tc.scriptName, tc.callbackName, clusterName, tc.entrypointTaintKey)
			store := &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entrypoint}}
			executeWorkflowCalls := []core.WorkflowExecutionRequest{}
			activities := &Activities{
				store: store,
				p:     dbtest.NewMaestroTestDB(t),
				executeWorkflow: func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
					executeWorkflowCalls = append(executeWorkflowCalls, req)
					return nil, nil
				},
			}

			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestActivityEnvironment()
			activityCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
			activityCtx = tenantcontext.WithTenantIDInContext(activityCtx, tenantID)
			if err := activities.upsertNodes(activityCtx, []*Node{{
				UID:     "1234567890",
				Name:    nodeName,
				Cluster: clusterName,
				Taints:  []*Taint{{Key: taintKey}},
			}}, clusterName); err != nil {
				t.Fatalf("upsertNodes() error = %v", err)
			}
			env.SetWorkerOptions(temporalworker.Options{
				BackgroundActivityContext: activityCtx,
			})
			env.RegisterActivity(activities.triggerOnTaintWorkflows)

			val, err := env.ExecuteActivity(activities.triggerOnTaintWorkflows, triggerOnTaintArgs{ClusterName: clusterName})
			if err != nil {
				t.Fatalf("triggerOnTaintWorkflows() error = %v", err)
			}
			var result triggerOnTaintResult
			if err := val.Get(&result); err != nil {
				t.Fatalf("decode triggerOnTaintWorkflows result: %v", err)
			}

			wantWorkflowID := GetOnTaintWorkflowID(tc.scriptName, tc.callbackName, nodeName, "1234567890", tc.entrypointTaintKey)
			if store.calls != 1 {
				t.Fatalf("GetLatestEntrypoints calls = %d, want 1", store.calls)
			}
			if store.entrypointType != scriptrt.EntrypointTypeOnTaintNode {
				t.Fatalf("entrypoint type = %s, want %s", store.entrypointType, scriptrt.EntrypointTypeOnTaintNode)
			}
			if store.tenantUUID != tenantUUID {
				t.Fatalf("tenant UUID = %q, want %q", store.tenantUUID, tenantUUID)
			}
			if result.NumWorkflowsLaunched != 1 {
				t.Fatalf("NumWorkflowsLaunched = %d, want 1", result.NumWorkflowsLaunched)
			}
			if len(result.WorkflowsLaunched) != 1 || result.WorkflowsLaunched[0] != wantWorkflowID {
				t.Fatalf("WorkflowsLaunched = %v, want [%s]", result.WorkflowsLaunched, wantWorkflowID)
			}
			if len(result.Errors) != 0 {
				t.Fatalf("Errors = %v, want none", result.Errors)
			}
			if len(executeWorkflowCalls) != 1 {
				t.Fatalf("executeWorkflow calls = %d, want 1", len(executeWorkflowCalls))
			}

			req := executeWorkflowCalls[0]
			if req.WorkflowID != wantWorkflowID {
				t.Fatalf("WorkflowID = %q, want %q", req.WorkflowID, wantWorkflowID)
			}
			if req.ScriptName != tc.scriptName {
				t.Fatalf("ScriptName = %q, want %q", req.ScriptName, tc.scriptName)
			}
			if req.WorkflowName != "callback" {
				t.Fatalf("WorkflowName = %q, want callback", req.WorkflowName)
			}
			if req.Args["node_name"] != nodeName {
				t.Fatalf("node_name arg = %v, want %s", req.Args["node_name"], nodeName)
			}
			if req.Args["cluster_name"] != clusterName {
				t.Fatalf("cluster_name arg = %v, want %s", req.Args["cluster_name"], clusterName)
			}
			gotTaintKey, hasTaintKey := req.Args["taint_key"]
			if tc.wantTaintArg {
				if gotTaintKey != taintKey {
					t.Fatalf("taint_key arg = %v, want %s", gotTaintKey, taintKey)
				}
			} else if hasTaintKey {
				t.Fatalf("taint_key arg = %v, want absent", gotTaintKey)
			}
		})
	}
}

func TestTriggerOnCordonWorkflowsUsesPersistedNodeUID(t *testing.T) {
	const (
		tenantID     = "tenant-a"
		tenantUUID   = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		clusterName  = "cluster"
		nodeName     = "node-1"
		nodeUID      = "1234567890"
		scriptName   = "tenant_cordon.star"
		callbackName = "tenant_cordon_callback"
	)

	entrypoint := testOnCordonEntrypoint(t, scriptName, callbackName, clusterName)
	store := &recordingEntrypointStore{entrypoints: []*scriptrt.Entrypoint{entrypoint}}
	executeWorkflowCalls := []core.WorkflowExecutionRequest{}
	activities := &Activities{
		store: store,
		p:     dbtest.NewMaestroTestDB(t),
		executeWorkflow: func(_ context.Context, req core.WorkflowExecutionRequest) (client.WorkflowRun, error) {
			executeWorkflowCalls = append(executeWorkflowCalls, req)
			return nil, nil
		},
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	activityCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	activityCtx = tenantcontext.WithTenantIDInContext(activityCtx, tenantID)
	if err := activities.upsertNodes(activityCtx, []*Node{{
		UID:           nodeUID,
		Name:          nodeName,
		Cluster:       clusterName,
		Taints:        []*Taint{},
		Unschedulable: true,
	}}, clusterName); err != nil {
		t.Fatalf("upsertNodes() error = %v", err)
	}
	env.SetWorkerOptions(temporalworker.Options{
		BackgroundActivityContext: activityCtx,
	})
	env.RegisterActivity(activities.triggerOnCordonWorkflows)

	val, err := env.ExecuteActivity(activities.triggerOnCordonWorkflows, triggerOnCordonArgs{ClusterName: clusterName})
	if err != nil {
		t.Fatalf("triggerOnCordonWorkflows() error = %v", err)
	}
	var result triggerOnCordonResult
	if err := val.Get(&result); err != nil {
		t.Fatalf("decode triggerOnCordonWorkflows result: %v", err)
	}

	wantWorkflowID := GetOnCordonWorkflowID(scriptName, callbackName, nodeName, nodeUID)
	if result.NumWorkflowsLaunched != 1 {
		t.Fatalf("NumWorkflowsLaunched = %d, want 1", result.NumWorkflowsLaunched)
	}
	if len(executeWorkflowCalls) != 1 {
		t.Fatalf("executeWorkflow calls = %d, want 1", len(executeWorkflowCalls))
	}
	req := executeWorkflowCalls[0]
	if req.WorkflowID != wantWorkflowID {
		t.Fatalf("WorkflowID = %q, want %q", req.WorkflowID, wantWorkflowID)
	}
}

func testOnTaintEntrypoint(t *testing.T, scriptName, callbackName, clusterName, taintKey string) *scriptrt.Entrypoint {
	t.Helper()

	onTaintCall := fmt.Sprintf("kubernetes.on_taint(%q, wf, %q)", callbackName, clusterName)
	if taintKey != "" {
		onTaintCall = fmt.Sprintf("kubernetes.on_taint(%q, wf, %q, taint_key=%q)", callbackName, clusterName, taintKey)
	}

	kubernetesModule := &Module{}
	rt := scriptrt.NewRuntimeWithModules(
		slogt.New(t),
		scriptrt.NewModules(
			scriptrt.WithBuiltin(workflows.NewModule(nil)),
			scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
				"kubernetes module",
				func() scriptrt.StarDict {
					return kubernetesModule.ToStarDict()
				},
				kubernetesModule.StarTypes()...,
			)),
		),
	)
	session, err := rt.LoadScript(&scriptrt.Script{
		ID:   uuid.New(),
		Name: scriptName,
		Contents: fmt.Sprintf(`
def callback(node_name, cluster_name, taint_key=""):
    """Test callback.

    Args:
        node_name: string, node name.
        cluster_name: string, cluster name.
        taint_key: string, taint key.
    """
    return None

wf = register_workflow(callback)
%s
`, onTaintCall),
	})
	if err != nil {
		t.Fatalf("load on_taint script: %v", err)
	}
	entrypoints, err := session.GetEntrypoints()
	if err != nil {
		t.Fatalf("get on_taint entrypoints: %v", err)
	}
	for _, entrypoint := range entrypoints {
		if entrypoint.Type() == scriptrt.EntrypointTypeOnTaintNode && entrypoint.Name() == callbackName {
			return entrypoint
		}
	}
	t.Fatalf("on_taint entrypoint %q not found", callbackName)
	return nil
}

func testOnCordonEntrypoint(t *testing.T, scriptName, callbackName, clusterName string) *scriptrt.Entrypoint {
	t.Helper()

	kubernetesModule := &Module{}
	rt := scriptrt.NewRuntimeWithModules(
		slogt.New(t),
		scriptrt.NewModules(
			scriptrt.WithBuiltin(workflows.NewModule(nil)),
			scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
				"kubernetes module",
				func() scriptrt.StarDict {
					return kubernetesModule.ToStarDict()
				},
				kubernetesModule.StarTypes()...,
			)),
		),
	)
	session, err := rt.LoadScript(&scriptrt.Script{
		ID:   uuid.New(),
		Name: scriptName,
		Contents: fmt.Sprintf(`
def callback(node_name, cluster_name):
    """Test callback.

    Args:
        node_name: string, node name.
        cluster_name: string, cluster name.
    """
    return None

wf = register_workflow(callback)
kubernetes.on_cordon(%q, wf, %q)
`, callbackName, clusterName),
	})
	if err != nil {
		t.Fatalf("load on_cordon script: %v", err)
	}
	entrypoints, err := session.GetEntrypoints()
	if err != nil {
		t.Fatalf("get on_cordon entrypoints: %v", err)
	}
	for _, entrypoint := range entrypoints {
		if entrypoint.Type() == scriptrt.EntrypointTypeOnCordonNode && entrypoint.Name() == callbackName {
			return entrypoint
		}
	}
	t.Fatalf("on_cordon entrypoint %q not found", callbackName)
	return nil
}

func TestScheduleSpecsDeclaresCoordinatorSchedule(t *testing.T) {
	mod, err := NewModule(
		&ModuleConfig{
			KubeConfigPath:    t.TempDir() + "/missing-kubeconfig",
			SyncNodesInterval: "2m",
		},
		worker.NewMockWorker(),
		nil,
		nil,
		nil,
		nil,
		workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
	)
	if err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}

	specs := mod.ScheduleSpecs("test-task-queue")
	if len(specs) != 1 {
		t.Fatalf("ScheduleSpecs returned %d specs, want 1", len(specs))
	}
	spec := specs[0]
	if spec.ID != SyncNodesScheduleID {
		t.Fatalf("schedule ID = %q, want %q", spec.ID, SyncNodesScheduleID)
	}
	action, ok := spec.Action.(*client.ScheduleWorkflowAction)
	if !ok {
		t.Fatalf("schedule action = %T, want *client.ScheduleWorkflowAction", spec.Action)
	}
	if action.ID != SyncNodesScheduleID {
		t.Fatalf("action ID = %q, want %q", action.ID, SyncNodesScheduleID)
	}
	if action.Workflow != SyncAllNodesAndTriggerWorkflowName {
		t.Fatalf("action workflow = %q, want %q", action.Workflow, SyncAllNodesAndTriggerWorkflowName)
	}
	if action.TaskQueue != "test-task-queue" {
		t.Fatalf("action task queue = %q, want %q", action.TaskQueue, "test-task-queue")
	}
	if len(action.Args) != 0 {
		t.Fatalf("action args = %v, want none", action.Args)
	}
}

func TestGetClustersFromConfigReadsKubeConfigAtRuntime(t *testing.T) {
	result, err := (&Activities{kubeConfigPath: writeTestKubeConfig(t)}).getClustersFromConfig(t.Context(), getClustersFromConfigArgs{})
	if err != nil {
		t.Fatalf("getClustersFromConfig returned error: %v", err)
	}
	if want := []string{"alpha", "beta"}; !reflect.DeepEqual(result.Clusters, want) {
		t.Fatalf("clusters = %v, want %v", result.Clusters, want)
	}
}

func TestActivitiesAllowConfiguredClusters(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	a := &Activities{
		allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
		clientsetFactory: func(clusterName string) (kubernetes.Interface, error) {
			if clusterName != "alpha" {
				t.Fatalf("clusterName = %q, want alpha", clusterName)
			}
			return clientset, nil
		},
	}

	got, err := a.ClientsetForContext("alpha")
	if err != nil {
		t.Fatalf("ClientsetForContext() error = %v", err)
	}
	if got != clientset {
		t.Fatal("ClientsetForContext() returned unexpected clientset")
	}

	dynamicActivities := &Activities{
		kubeConfigPath:      writeTestKubeConfig(t),
		allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
	}
	if _, err := dynamicActivities.DynamicClientForContext("alpha"); err != nil {
		t.Fatalf("DynamicClientForContext() error = %v", err)
	}
}

func TestActivitiesRejectUnconfiguredClusters(t *testing.T) {
	a := &Activities{
		kubeConfigPath:      writeTestKubeConfig(t),
		allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
		clientsetFactory: func(clusterName string) (kubernetes.Interface, error) {
			t.Fatalf("clientset factory called for rejected cluster %q", clusterName)
			return nil, nil
		},
	}

	_, err := a.ClientsetForContext("beta")
	if err == nil {
		t.Fatal("ClientsetForContext() error = nil, want error")
	}
	if !strings.Contains(err.Error(), `cluster "beta" is not configured`) {
		t.Fatalf("ClientsetForContext() error = %v, want unconfigured cluster error", err)
	}

	_, err = a.DynamicClientForContext("beta")
	if err == nil {
		t.Fatal("DynamicClientForContext() error = nil, want error")
	}
	if !strings.Contains(err.Error(), `cluster "beta" is not configured`) {
		t.Fatalf("DynamicClientForContext() error = %v, want unconfigured cluster error", err)
	}
}

func TestModuleConfigParsesClusterNamesFromTOML(t *testing.T) {
	var cfg ModuleConfig
	if _, err := toml.Decode(`
kube_config_path = "/etc/maestro/kubeconfig"
sync_nodes_interval = "5m"
cluster_names = ["alpha", "beta"]
`, &cfg); err != nil {
		t.Fatalf("toml.Decode() error = %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	if want := []string{"alpha", "beta"}; !reflect.DeepEqual(cfg.ClusterNames, want) {
		t.Fatalf("ClusterNames = %v, want %v", cfg.ClusterNames, want)
	}
}

func TestModuleConfigValidateClusterAllowed(t *testing.T) {
	if err := (&ModuleConfig{}).validateClusterAllowed("beta"); err != nil {
		t.Fatalf("validateClusterAllowed() error = %v, want nil for empty cluster_names", err)
	}

	cfg := &ModuleConfig{ClusterNames: []string{"alpha"}}
	if err := cfg.validateClusterAllowed("alpha"); err != nil {
		t.Fatalf("validateClusterAllowed() error = %v, want nil", err)
	}
	err := cfg.validateClusterAllowed("beta")
	if err == nil {
		t.Fatal("validateClusterAllowed() error = nil, want error")
	}
	if !strings.Contains(err.Error(), `cluster "beta" is not configured`) {
		t.Fatalf("validateClusterAllowed() error = %v, want unconfigured cluster error", err)
	}
}

func TestSyncAllNodesAndTriggerFansOutToChildren(t *testing.T) {
	tests := []struct {
		name                      string
		config                    *ModuleConfig
		clusters                  []string
		childResult               func(SyncNodesAndTriggerArgs) (*SyncNodesAndTriggerResult, error)
		wantResult                SyncAllNodesAndTriggerResult
		wantChildren              []string
		wantErrContains           []string
		wantErrorInResultContains []string
	}{
		{
			name:     "aggregates child results",
			clusters: []string{"beta", "alpha"},
			childResult: func(args SyncNodesAndTriggerArgs) (*SyncNodesAndTriggerResult, error) {
				switch args.ClusterName {
				case "alpha":
					return &SyncNodesAndTriggerResult{NumNodes: 2, NumNodesWithTaints: 1, NumCordonedNodes: 1, NumPendingCRs: 0}, nil
				case "beta":
					return &SyncNodesAndTriggerResult{NumNodes: 3, NumNodesWithTaints: 0, NumCordonedNodes: 1, NumPendingCRs: 2}, nil
				default:
					return nil, errors.New("unexpected cluster")
				}
			},
			wantResult: SyncAllNodesAndTriggerResult{
				Clusters:           []string{"alpha", "beta"},
				NumClusters:        2,
				NumNodes:           5,
				NumNodesWithTaints: 1,
				NumCordonedNodes:   2,
				NumPendingCRs:      2,
			},
			wantChildren: []string{"alpha", "beta"},
		},
		{
			name:     "reports child failure after successful children finish",
			clusters: []string{"beta", "alpha"},
			childResult: func(args SyncNodesAndTriggerArgs) (*SyncNodesAndTriggerResult, error) {
				if args.ClusterName == "beta" {
					return nil, errors.New("sync failed")
				}
				return &SyncNodesAndTriggerResult{NumNodes: 2, NumNodesWithTaints: 1, NumCordonedNodes: 1, NumPendingCRs: 0}, nil
			},
			wantResult: SyncAllNodesAndTriggerResult{
				Clusters:           []string{"alpha", "beta"},
				NumClusters:        2,
				NumNodes:           2,
				NumNodesWithTaints: 1,
				NumCordonedNodes:   1,
			},
			wantChildren:              []string{"alpha", "beta"},
			wantErrContains:           []string{"one or more kubernetes sync workflows failed", "beta", "sync failed"},
			wantErrorInResultContains: []string{"beta", "sync failed"},
		},
		{
			name:     "filters configured cluster names",
			config:   &ModuleConfig{ClusterNames: []string{"beta"}},
			clusters: []string{"alpha", "beta"},
			childResult: func(args SyncNodesAndTriggerArgs) (*SyncNodesAndTriggerResult, error) {
				if args.ClusterName != "beta" {
					return nil, fmt.Errorf("unexpected cluster %q", args.ClusterName)
				}
				return &SyncNodesAndTriggerResult{NumNodes: 3, NumPendingExtRRs: 1}, nil
			},
			wantResult: SyncAllNodesAndTriggerResult{
				Clusters:         []string{"beta"},
				NumClusters:      1,
				NumNodes:         3,
				NumPendingExtRRs: 1,
			},
			wantChildren: []string{"beta"},
		},
		{
			name:     "aggregates child trigger errors without failing parent",
			clusters: []string{"alpha"},
			childResult: func(args SyncNodesAndTriggerArgs) (*SyncNodesAndTriggerResult, error) {
				return &SyncNodesAndTriggerResult{
					NumNodes:           2,
					NumNodesWithTaints: 1,
					NumCordonedNodes:   1,
					Errors:             []string{"on cordon: launch failed"},
				}, nil
			},
			wantResult: SyncAllNodesAndTriggerResult{
				Clusters:           []string{"alpha"},
				NumClusters:        1,
				NumNodes:           2,
				NumNodesWithTaints: 1,
				NumCordonedNodes:   1,
				Errors:             []string{"alpha: on cordon: launch failed"},
			},
			wantChildren: []string{"alpha"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			suite := &testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			executor := workflowexec.NewTenantExecutor(workflowexec.ModeSingle)
			mod := &Module{
				config:                 tt.config,
				tenantWorkflowExecutor: executor,
				getClustersFromConfigFn: temporalutil.NewExecuteActivityFunc[getClustersFromConfigArgs, getClustersFromConfigResult](
					"kubernetes",
					"get_clusters_from_config",
					nil,
					temporalutil.DefaultFastTimeout,
				),
			}
			childClusters := map[string]int{}

			env.RegisterActivityWithOptions(
				func(context.Context, getClustersFromConfigArgs) (*getClustersFromConfigResult, error) {
					return &getClustersFromConfigResult{Clusters: tt.clusters}, nil
				},
				activity.RegisterOptions{Name: "kubernetes/get_clusters_from_config"},
			)
			env.RegisterWorkflowWithOptions(
				func(_ workflow.Context, args SyncNodesAndTriggerArgs) (*SyncNodesAndTriggerResult, error) {
					childClusters[args.ClusterName]++
					return tt.childResult(args)
				},
				workflow.RegisterOptions{Name: SyncNodesAndTriggerWorkflowsName},
			)

			type workflowResult struct {
				Result *SyncAllNodesAndTriggerResult
				Error  string
			}
			wf := func(ctx workflow.Context) (*workflowResult, error) {
				result, err := mod.syncAllNodesAndTrigger(ctx)
				if err != nil {
					return &workflowResult{Result: result, Error: err.Error()}, nil
				}
				return &workflowResult{Result: result}, nil
			}
			env.RegisterWorkflow(wf)
			env.ExecuteWorkflow(wf)
			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}

			var got workflowResult
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatalf("GetWorkflowResult() error = %v", err)
			}
			if got.Result == nil {
				t.Fatal("result is nil")
			}
			gotResult := *got.Result
			wantResult := tt.wantResult
			gotResultForCompare := gotResult
			if len(tt.wantErrorInResultContains) > 0 {
				gotResultForCompare.Errors = nil
				wantResult.Errors = nil
			}
			if !reflect.DeepEqual(gotResultForCompare, wantResult) {
				t.Fatalf("result = %+v, want %+v", gotResultForCompare, wantResult)
			}
			for _, want := range tt.wantErrContains {
				if !strings.Contains(got.Error, want) {
					t.Fatalf("error = %q, want to contain %q", got.Error, want)
				}
			}
			if len(tt.wantErrContains) > 0 && got.Error == "" {
				t.Fatal("expected workflow error, got none")
			}
			if len(tt.wantErrContains) == 0 && got.Error != "" {
				t.Fatalf("unexpected workflow error: %q", got.Error)
			}
			if len(tt.wantErrorInResultContains) > 0 {
				if len(gotResult.Errors) != 1 {
					t.Fatalf("result errors = %v, want one child failure", gotResult.Errors)
				}
				for _, want := range tt.wantErrorInResultContains {
					if !strings.Contains(gotResult.Errors[0], want) {
						t.Fatalf("result errors[0] = %q, want to contain %q", gotResult.Errors[0], want)
					}
				}
			}
			wantChildren := map[string]int{}
			for _, cluster := range tt.wantChildren {
				wantChildren[cluster]++
			}
			if !reflect.DeepEqual(childClusters, wantChildren) {
				t.Fatalf("child clusters = %v, want %v", childClusters, wantChildren)
			}
		})
	}
}

func TestSyncNodesAndTriggerContinuesAfterTriggerErrors(t *testing.T) {
	for _, failure := range []string{"result error", "activity failure", "poll error", "poll error without requests"} {
		t.Run(failure, func(t *testing.T) {
			testSyncNodesAndTriggerContinuesAfterTriggerErrors(t, failure)
		})
	}
}

func testSyncNodesAndTriggerContinuesAfterTriggerErrors(t *testing.T, failure string) {
	t.Helper()
	const clusterName = "cluster"
	taintTriggered := false
	crTriggered := false
	var cordonArgs triggerOnCordonArgs
	var taintArgs triggerOnTaintArgs
	var externalArgs triggerOnExternalRemediationArgs
	externalCalls := 0
	pending := []*ExtRR{
		{Name: "request-1", UID: "11111111-aaaa-aaaa-aaaa-aaaaaaaaaaaa", NodeName: "worker-1", GVR: DefaultExternalRemediationGVR(), HealthEvent: map[string]any{"nodeName": "worker-1", "checkName": "maintenance"}},
		{Name: "request-2", UID: "22222222-aaaa-aaaa-aaaa-aaaaaaaaaaaa", NodeName: "worker-2", GVR: DefaultExternalRemediationGVR(), HealthEvent: map[string]any{"nodeName": "worker-2", "checkName": "maintenance"}},
	}

	pollError := strings.HasPrefix(failure, "poll error")
	if failure == "poll error without requests" {
		pending = nil
	}

	mod := &Module{
		config: &ModuleConfig{},
		syncNodesToDBFn: temporalutil.NewExecuteActivityFunc[syncNodesToDBArgs, syncNodesToDBResult](
			"kubernetes", "sync_nodes_to_db", nil, temporalutil.DefaultFastTimeout,
		),
		triggerOnCordonFn: temporalutil.NewExecuteActivityFunc[triggerOnCordonArgs, triggerOnCordonResult](
			"kubernetes", "trigger_on_cordon_workflows", nil, temporalutil.DefaultFastTimeout,
		),
		triggerOnTaintFn: temporalutil.NewExecuteActivityFunc[triggerOnTaintArgs, triggerOnTaintResult](
			"kubernetes", "trigger_on_taint_workflows", nil, temporalutil.DefaultFastTimeout,
		),
		triggerOnCRCreatedFn: temporalutil.NewExecuteActivityFunc[triggerOnCRCreatedArgs, triggerOnCRCreatedResult](
			"kubernetes", "trigger_on_cr_created_workflows", nil, temporalutil.DefaultFastTimeout,
		),
		triggerOnExternalRemediationFn: temporalutil.NewExecuteActivityFunc[triggerOnExternalRemediationArgs, triggerOnExternalRemediationResult](
			"kubernetes", "trigger_on_external_remediation_workflows", nil, temporalutil.DefaultFastTimeout,
		),
	}

	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(context.Context, syncNodesToDBArgs) (map[string]any, error) {
			result := map[string]any{
				"pending_extrrs":        pending,
				"num_nodes":             1,
				"num_cordoned_nodes":    1,
				"num_nodes_with_taints": 1,
				"pending_crs":           []*CR{{Name: "cr-1"}},
			}
			if pollError {
				result["errors"] = []string{"polling denied"}
			}
			return result, nil
		},
		activity.RegisterOptions{Name: "kubernetes/sync_nodes_to_db"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnCordonArgs) (*triggerOnCordonResult, error) {
			cordonArgs = args
			return &triggerOnCordonResult{
				Errors: []string{"couldn't launch some on cordon workflows"},
			}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/trigger_on_cordon_workflows"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnTaintArgs) (*triggerOnTaintResult, error) {
			taintArgs = args
			taintTriggered = true
			return &triggerOnTaintResult{}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/trigger_on_taint_workflows"},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, triggerOnCRCreatedArgs) (*triggerOnCRCreatedResult, error) {
			crTriggered = true
			return &triggerOnCRCreatedResult{}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/trigger_on_cr_created_workflows"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnExternalRemediationArgs) (*triggerOnExternalRemediationResult, error) {
			externalCalls++
			externalArgs = args
			if failure == "activity failure" {
				return nil, temporal.NewNonRetryableApplicationError("external dispatch unavailable", "test", nil)
			}
			return &triggerOnExternalRemediationResult{Errors: []string{"request-1: external dispatch unavailable"}}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/trigger_on_external_remediation_workflows"},
	)
	env.RegisterWorkflowWithOptions(mod.syncNodesAndTrigger, workflow.RegisterOptions{Name: SyncNodesAndTriggerWorkflowsName})

	env.ExecuteWorkflow(mod.syncNodesAndTrigger, SyncNodesAndTriggerArgs{ClusterName: clusterName})
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	var result SyncNodesAndTriggerResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}
	if !taintTriggered {
		t.Fatal("on taint trigger was not called after on cordon errors")
	}
	if !crTriggered {
		t.Fatal("on cr created trigger was not called after on cordon errors")
	}
	wantExternalCalls := 1
	if len(pending) == 0 {
		wantExternalCalls = 0
	}
	if externalCalls != wantExternalCalls || (wantExternalCalls > 0 && (externalArgs.ClusterName != clusterName || !reflect.DeepEqual(externalArgs.PendingExtRRs, pending))) {
		t.Fatalf("external dispatch calls = %d, args = %+v, want cluster %q and requests %+v", externalCalls, externalArgs, clusterName, pending)
	}
	if result.NumPendingExtRRs != len(pending) {
		t.Errorf("NumPendingExtRRs = %d, want %d", result.NumPendingExtRRs, len(pending))
	}
	wantErrors := [][]string{{"on cordon"}}
	if pollError {
		wantErrors = append([][]string{{"sync nodes", "polling denied"}}, wantErrors...)
	}
	if wantExternalCalls > 0 {
		wantExternalError := "external dispatch unavailable"
		if failure != "activity failure" {
			wantExternalError = "request-1: " + wantExternalError
		}
		wantErrors = append(wantErrors, []string{"on external remediation", wantExternalError})
	}
	if len(result.Errors) != len(wantErrors) {
		t.Fatalf("Errors = %v, want %v", result.Errors, wantErrors)
	}
	for i, details := range wantErrors {
		for _, want := range details {
			if !strings.Contains(result.Errors[i], want) {
				t.Errorf("Errors[%d] = %q, want context %q", i, result.Errors[i], want)
			}
		}
	}
	if cordonArgs.ClusterName != clusterName || cordonArgs.Nodes != nil || cordonArgs.NodeUIDByName != nil {
		t.Fatalf("cordon args = %+v, want cluster-only args", cordonArgs)
	}
	if taintArgs.ClusterName != clusterName || taintArgs.NodesToTaints != nil || taintArgs.NodeUIDByName != nil {
		t.Fatalf("taint args = %+v, want cluster-only args", taintArgs)
	}
}

func TestSyncNodesAndTriggerReplaysLegacyNodeResult(t *testing.T) {
	const clusterName = "cluster"
	legacyNode := &Node{UID: "uid-1", Name: "worker-1"}
	legacyTaints := map[string][]*Taint{
		legacyNode.Name: {{Key: "dedicated", Effect: "NoSchedule"}},
	}
	legacyUIDs := map[string]string{legacyNode.Name: legacyNode.UID}
	var cordonArgs triggerOnCordonArgs
	var taintArgs triggerOnTaintArgs

	mod := &Module{
		config: &ModuleConfig{},
		syncNodesToDBFn: temporalutil.NewExecuteActivityFunc[syncNodesToDBArgs, syncNodesToDBResult](
			"kubernetes", "sync_nodes_to_db", nil, temporalutil.DefaultFastTimeout,
		),
		triggerOnCordonFn: temporalutil.NewExecuteActivityFunc[triggerOnCordonArgs, triggerOnCordonResult](
			"kubernetes", "trigger_on_cordon_workflows", nil, temporalutil.DefaultFastTimeout,
		),
		triggerOnTaintFn: temporalutil.NewExecuteActivityFunc[triggerOnTaintArgs, triggerOnTaintResult](
			"kubernetes", "trigger_on_taint_workflows", nil, temporalutil.DefaultFastTimeout,
		),
	}

	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(mod.syncNodesAndTrigger, workflow.RegisterOptions{Name: SyncNodesAndTriggerWorkflowsName})
	env.OnGetVersion(
		compactNodeSyncResultVersionKey,
		workflow.DefaultVersion,
		workflow.Version(compactNodeSyncResultVersion),
	).Return(workflow.DefaultVersion)
	env.RegisterActivityWithOptions(
		func(context.Context, syncNodesToDBArgs) (*syncNodesToDBResult, error) {
			return &syncNodesToDBResult{
				NumNodes:      1,
				CordonedNodes: []*Node{legacyNode},
				TaintedNodes:  legacyTaints,
				NodeUIDByName: legacyUIDs,
			}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/sync_nodes_to_db"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnCordonArgs) (*triggerOnCordonResult, error) {
			cordonArgs = args
			return &triggerOnCordonResult{}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/trigger_on_cordon_workflows"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args triggerOnTaintArgs) (*triggerOnTaintResult, error) {
			taintArgs = args
			return &triggerOnTaintResult{}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/trigger_on_taint_workflows"},
	)
	env.ExecuteWorkflow(mod.syncNodesAndTrigger, SyncNodesAndTriggerArgs{ClusterName: clusterName})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	var result SyncNodesAndTriggerResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}
	if result.NumCordonedNodes != 1 || result.NumNodesWithTaints != 1 {
		t.Fatalf("result = %+v, want one legacy cordoned and tainted node", result)
	}
	if !reflect.DeepEqual(cordonArgs.Nodes, []*Node{legacyNode}) || !reflect.DeepEqual(cordonArgs.NodeUIDByName, legacyUIDs) {
		t.Fatalf("cordon args = %+v, want legacy node data", cordonArgs)
	}
	if !reflect.DeepEqual(taintArgs.NodesToTaints, legacyTaints) || !reflect.DeepEqual(taintArgs.NodeUIDByName, legacyUIDs) {
		t.Fatalf("taint args = %+v, want legacy node data", taintArgs)
	}
}

func TestSyncNodesAndTriggerContinuesAfterIdleBlockerReconcileError(t *testing.T) {
	const clusterName = "cluster"
	cordonTriggered := false

	mod := &Module{
		config: &ModuleConfig{IdleBlockerEnabled: true},
		syncNodesToDBFn: temporalutil.NewExecuteActivityFunc[syncNodesToDBArgs, syncNodesToDBResult](
			"kubernetes", "sync_nodes_to_db", nil, temporalutil.DefaultFastTimeout,
		),
		reconcileIdleBlockerIntentFn: temporalutil.NewExecuteActivityFunc[reconcileIdleBlockerIntentArgs, reconcileIdleBlockerIntentResult](
			"kubernetes", "reconcile_idle_blocker_intent", nil, temporalutil.DefaultFastTimeout,
		),
		triggerOnCordonFn: temporalutil.NewExecuteActivityFunc[triggerOnCordonArgs, triggerOnCordonResult](
			"kubernetes", "trigger_on_cordon_workflows", nil, temporalutil.DefaultFastTimeout,
		),
	}

	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(context.Context, syncNodesToDBArgs) (*syncNodesToDBResult, error) {
			return &syncNodesToDBResult{
				NumNodes:         1,
				NumCordonedNodes: 1,
			}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/sync_nodes_to_db"},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, reconcileIdleBlockerIntentArgs) (*reconcileIdleBlockerIntentResult, error) {
			return &reconcileIdleBlockerIntentResult{
				Errors: []string{"node worker-2: existing idle-blocker pod failed to reach Running state"},
			}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/reconcile_idle_blocker_intent"},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, triggerOnCordonArgs) (*triggerOnCordonResult, error) {
			cordonTriggered = true
			return &triggerOnCordonResult{}, nil
		},
		activity.RegisterOptions{Name: "kubernetes/trigger_on_cordon_workflows"},
	)
	env.RegisterWorkflowWithOptions(mod.syncNodesAndTrigger, workflow.RegisterOptions{Name: SyncNodesAndTriggerWorkflowsName})

	env.ExecuteWorkflow(mod.syncNodesAndTrigger, SyncNodesAndTriggerArgs{ClusterName: clusterName})
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}

	var result SyncNodesAndTriggerResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}
	if !cordonTriggered {
		t.Fatal("on cordon trigger was not called after idle-blocker reconcile errors")
	}
	if len(result.Errors) != 1 {
		t.Fatalf("Errors = %v, want one idle-blocker reconcile error", result.Errors)
	}
	if !strings.Contains(result.Errors[0], "idle blocker reconcile") {
		t.Fatalf("Errors[0] = %q, want idle blocker reconcile error", result.Errors[0])
	}
}

func TestListPods(t *testing.T) {
	newPod := func(name, namespace string, podLabels map[string]string) *coreV1.Pod {
		return &coreV1.Pod{ObjectMeta: metaV1.ObjectMeta{Name: name, Namespace: namespace, Labels: podLabels}}
	}
	clientset := fake.NewSimpleClientset(
		newPod("mgmt-pod", "veracity", map[string]string{"app": "veracity", "role": "management"}),
		newPod("worker-pod", "veracity", map[string]string{"app": "veracity"}),
		newPod("other-ns-pod", "default", map[string]string{"app": "veracity", "role": "management"}),
	)
	a := &Activities{
		allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
		clientsetFactory: func(string) (kubernetes.Interface, error) {
			return clientset, nil
		},
	}

	tests := []struct {
		name      string
		args      listPodsArgs
		wantNames []string
		wantErr   string
	}{
		{
			name:      "matches label and namespace",
			args:      listPodsArgs{ClusterName: "alpha", Namespace: "veracity", LabelSelector: "app=veracity,role=management", Limit: 100},
			wantNames: []string{"mgmt-pod"},
		},
		{
			name:      "matches several pods",
			args:      listPodsArgs{ClusterName: "alpha", Namespace: "veracity", LabelSelector: "app=veracity", Limit: 100},
			wantNames: []string{"mgmt-pod", "worker-pod"},
		},
		{
			name:      "no matches",
			args:      listPodsArgs{ClusterName: "alpha", Namespace: "veracity", LabelSelector: "role=unknown", Limit: 100},
			wantNames: []string{},
		},
		{
			name:    "empty namespace rejected",
			args:    listPodsArgs{ClusterName: "alpha", Namespace: "", LabelSelector: "app=veracity"},
			wantErr: "namespace must not be empty",
		},
		{
			name:      "no filters lists the namespace",
			args:      listPodsArgs{ClusterName: "alpha", Namespace: "veracity", Limit: 100},
			wantNames: []string{"mgmt-pod", "worker-pod"},
		},
		{
			name:    "negative limit rejected",
			args:    listPodsArgs{ClusterName: "alpha", Namespace: "veracity", LabelSelector: "app=veracity", Limit: -1},
			wantErr: "limit must be positive",
		},
		{
			name:    "zero limit rejected",
			args:    listPodsArgs{ClusterName: "alpha", Namespace: "veracity", LabelSelector: "app=veracity"},
			wantErr: "limit must be positive",
		},
		{
			name:    "invalid selector rejected",
			args:    listPodsArgs{ClusterName: "alpha", Namespace: "veracity", LabelSelector: "=bad=", Limit: 100},
			wantErr: "invalid label selector",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := a.listPods(t.Context(), tt.args)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("listPods() error = %v, want error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("listPods() error = %v", err)
			}
			gotNames := make([]string, 0, len(result.Pods))
			for _, p := range result.Pods {
				gotNames = append(gotNames, p.Name)
			}
			slices.Sort(gotNames)
			if !slices.Equal(gotNames, tt.wantNames) {
				t.Fatalf("listPods() pods = %v, want %v", gotNames, tt.wantNames)
			}
		})
	}

	t.Run("limit trims the result", func(t *testing.T) {
		result, err := a.listPods(t.Context(), listPodsArgs{
			ClusterName: "alpha", Namespace: "veracity", LabelSelector: "app=veracity", Limit: 1,
		})
		if err != nil {
			t.Fatalf("listPods() error = %v", err)
		}
		if len(result.Pods) != 1 {
			t.Fatalf("listPods() returned %d pods, want 1", len(result.Pods))
		}
	})

	t.Run("labels are returned", func(t *testing.T) {
		result, err := a.listPods(t.Context(), listPodsArgs{
			ClusterName: "alpha", Namespace: "veracity", LabelSelector: "role=management", Limit: 100,
		})
		if err != nil {
			t.Fatalf("listPods() error = %v", err)
		}
		if len(result.Pods) != 1 || result.Pods[0].Labels["role"] != "management" {
			t.Fatalf("listPods() pods = %+v, want one pod carrying the role=management label", result.Pods)
		}
	})

	// The fake clientset ignores field selectors, so node filtering is
	// asserted on the request here and on real behavior in the k3s
	// integration test.
	t.Run("node filter alone sets a field selector", func(t *testing.T) {
		var gotFields string
		filtered := fake.NewSimpleClientset(newPod("mgmt-pod", "veracity", map[string]string{"app": "veracity"}))
		filtered.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			gotFields = action.(k8stesting.ListAction).GetListRestrictions().Fields.String()
			return false, nil, nil
		})
		a := &Activities{
			allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
			clientsetFactory: func(string) (kubernetes.Interface, error) {
				return filtered, nil
			},
		}
		_, err := a.listPods(t.Context(), listPodsArgs{
			ClusterName: "alpha", Namespace: "veracity", NodeName: "node-a", Limit: 100,
		})
		if err != nil {
			t.Fatalf("listPods() error = %v", err)
		}
		if gotFields != "spec.nodeName=node-a" {
			t.Fatalf("field selector = %q, want %q", gotFields, "spec.nodeName=node-a")
		}
	})

	// Phase Running alone proves neither readiness nor liveness: a pod with a
	// failing readiness probe and a terminating pod both keep the phase, so
	// the detail must carry both facts for resolvers picking among matches.
	t.Run("conditions and deleting reflect the pod status and deletion timestamp", func(t *testing.T) {
		running := coreV1.PodStatus{
			Phase: coreV1.PodRunning,
			Conditions: []coreV1.PodCondition{
				{Type: coreV1.PodReady, Status: coreV1.ConditionTrue},
				{Type: coreV1.PodScheduled, Status: coreV1.ConditionTrue},
			},
		}
		notReady := coreV1.PodStatus{
			Phase:      coreV1.PodRunning,
			Conditions: []coreV1.PodCondition{{Type: coreV1.PodReady, Status: coreV1.ConditionFalse}},
		}
		now := metaV1.Now()
		terminating := &coreV1.Pod{
			ObjectMeta: metaV1.ObjectMeta{Name: "terminating-pod", Namespace: "probe", DeletionTimestamp: &now},
			Status:     running,
		}
		readyPod := &coreV1.Pod{ObjectMeta: metaV1.ObjectMeta{Name: "ready-pod", Namespace: "probe"}, Status: running}
		unreadyPod := &coreV1.Pod{ObjectMeta: metaV1.ObjectMeta{Name: "unready-pod", Namespace: "probe"}, Status: notReady}
		noConditions := &coreV1.Pod{ObjectMeta: metaV1.ObjectMeta{Name: "bare-pod", Namespace: "probe"}}
		a := &Activities{
			allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
			clientsetFactory: func(string) (kubernetes.Interface, error) {
				return fake.NewSimpleClientset(terminating, readyPod, unreadyPod, noConditions), nil
			},
		}
		result, err := a.listPods(t.Context(), listPodsArgs{ClusterName: "alpha", Namespace: "probe", Limit: 100})
		if err != nil {
			t.Fatalf("listPods() error = %v", err)
		}
		runningConditions := map[string]string{"Ready": "True", "PodScheduled": "True"}
		want := map[string]struct {
			conditions map[string]string
			deleting   bool
		}{
			"ready-pod":       {conditions: runningConditions},
			"unready-pod":     {conditions: map[string]string{"Ready": "False"}},
			"bare-pod":        {conditions: map[string]string{}},
			"terminating-pod": {conditions: runningConditions, deleting: true},
		}
		if len(result.Pods) != len(want) {
			t.Fatalf("listPods() returned %d pods, want %d", len(result.Pods), len(want))
		}
		for _, p := range result.Pods {
			expected, known := want[p.Name]
			if !known {
				t.Fatalf("listPods() returned unexpected pod %q", p.Name)
			}
			deleting := p.DeletionTimestamp != nil
			if !maps.Equal(p.Conditions, expected.conditions) || deleting != expected.deleting {
				t.Fatalf("pod %q conditions=%v deletion_timestamp=%v, want conditions=%v deleting=%v",
					p.Name, p.Conditions, p.DeletionTimestamp, expected.conditions, expected.deleting)
			}
			if deleting && !p.DeletionTimestamp.Equal(now.Time) {
				t.Fatalf("pod %q deletion_timestamp=%v, want %v", p.Name, p.DeletionTimestamp, now.Time)
			}
		}
	})
}

func TestListCRsPages(t *testing.T) {
	type page struct {
		status int
		body   string
	}
	tests := []struct {
		name        string
		pages       map[string]page
		wantNames   []string
		wantExpired bool
	}{
		{
			name: "returns every page",
			pages: map[string]page{
				"":       {http.StatusOK, `{"kind":"PodList","apiVersion":"v1","metadata":{"continue":"page-2"},"items":[{"metadata":{"name":"a"}}]}`},
				"page-2": {http.StatusOK, `{"kind":"PodList","apiVersion":"v1","metadata":{"continue":"page-3"},"items":[{"metadata":{"name":"b"}}]}`},
				"page-3": {http.StatusOK, `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[{"metadata":{"name":"c"}}]}`},
			},
			wantNames: []string{"a", "b", "c"},
		},
		{
			name: "fails when the continue token expires",
			pages: map[string]page{
				"":       {http.StatusOK, `{"kind":"PodList","apiVersion":"v1","metadata":{"continue":"page-2"},"items":[{"metadata":{"name":"a"}}]}`},
				"page-2": {http.StatusGone, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"Expired","code":410,"message":"continue token expired"}`},
			},
			wantExpired: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				p, ok := tt.pages[r.URL.Query().Get("continue")]
				if !ok {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(p.status)
				_, _ = w.Write([]byte(p.body))
			}))
			t.Cleanup(server.Close)
			kubeConfig := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
contexts:
- name: test
  context:
    cluster: test
    user: test
users:
- name: test
  user: {}
`, server.URL)
			configPath := filepath.Join(t.TempDir(), "config")
			if err := os.WriteFile(configPath, []byte(kubeConfig), 0o600); err != nil {
				t.Fatal(err)
			}
			a := NewActivities(configPath)
			gvr := &GVR{GroupVersionResource: schema.GroupVersionResource{Version: "v1", Resource: "pods"}}

			got, err := a.listCRs(t.Context(), listCRsArgs{ClusterName: "test", GVR: gvr})
			if tt.wantExpired {
				if !k8serrors.IsResourceExpired(err) {
					t.Fatalf("listCRs() error = %v, want an expired continue token error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("listCRs: %v", err)
			}

			var names []string
			for _, cr := range got.CRs {
				names = append(names, cr.Name)
			}
			if !slices.Equal(names, tt.wantNames) {
				t.Errorf("listCRs() names = %v, want %v", names, tt.wantNames)
			}
		})
	}
}

func TestListNodeDetails(t *testing.T) {
	t.Parallel()

	roleKey := "screentest.dgxc.nvidia.com/role"
	roleTaint := coreV1.Taint{Key: roleKey, Value: "maestro", Effect: coreV1.TaintEffectNoSchedule}
	clientset := fake.NewSimpleClientset(
		&coreV1.Node{
			ObjectMeta: metaV1.ObjectMeta{
				Name:   "gpu-1",
				Labels: map[string]string{roleKey: "screening", "pool": "gpu", "kubernetes.io/arch": "arm64"},
			},
			Spec: coreV1.NodeSpec{Taints: []coreV1.Taint{roleTaint}, Unschedulable: true},
			Status: coreV1.NodeStatus{
				Conditions: []coreV1.NodeCondition{
					{Type: coreV1.NodeReady, Status: coreV1.ConditionFalse, Reason: "KubeletNotReady"},
				},
				// one of two GPUs marked unhealthy by the device plugin
				Capacity:    coreV1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")},
				Allocatable: coreV1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			},
		},
		&coreV1.Node{
			ObjectMeta: metaV1.ObjectMeta{Name: "gpu-2", Labels: map[string]string{"pool": "gpu"}},
			Status: coreV1.NodeStatus{Conditions: []coreV1.NodeCondition{
				{Type: coreV1.NodeReady, Status: coreV1.ConditionTrue, Reason: "KubeletReady"},
			}},
		},
		&coreV1.Node{
			ObjectMeta: metaV1.ObjectMeta{Name: "system-1", Labels: map[string]string{"pool": "system"}},
		},
	)
	activities := &Activities{
		allowedClusterNames: newAllowedClusterNames([]string{"alpha"}),
		clientsetFactory: func(string) (kubernetes.Interface, error) {
			return clientset, nil
		},
	}

	nodeByName := func(t *testing.T, result *listNodeDetailsResult, name string) *NodeDetail {
		t.Helper()
		for _, node := range result.Nodes {
			if node.Name == name {
				return node
			}
		}
		t.Fatalf("node %q not in result %+v", name, result.Nodes)
		return nil
	}

	t.Run("requested label keys are projected, absent keys omitted", func(t *testing.T) {
		result, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{
			ClusterName: "alpha",
			LabelKeys:   []string{roleKey, "no-such-key"},
			PageSize:    defaultNodeListPageSize,
		})
		if err != nil {
			t.Fatalf("listNodeDetails() error = %v", err)
		}
		if len(result.Nodes) != 3 {
			t.Fatalf("nodes = %+v, want all three nodes", result.Nodes)
		}
		labeled := nodeByName(t, result, "gpu-1")
		if len(labeled.Labels) != 1 || labeled.Labels[roleKey] != "screening" {
			t.Errorf("gpu-1 labels = %v, want only %s=screening", labeled.Labels, roleKey)
		}
		if unlabeled := nodeByName(t, result, "gpu-2"); len(unlabeled.Labels) != 0 {
			t.Errorf("gpu-2 labels = %v, want none", unlabeled.Labels)
		}
	})

	t.Run("no label keys returns no labels", func(t *testing.T) {
		result, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize})
		if err != nil {
			t.Fatalf("listNodeDetails() error = %v", err)
		}
		for _, node := range result.Nodes {
			if len(node.Labels) != 0 {
				t.Errorf("node %s labels = %v, want none", node.Name, node.Labels)
			}
		}
	})

	t.Run("taints, cordon state, and readiness come back unfiltered", func(t *testing.T) {
		result, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize})
		if err != nil {
			t.Fatalf("listNodeDetails() error = %v", err)
		}
		tainted := nodeByName(t, result, "gpu-1")
		if len(tainted.Taints) != 1 || tainted.Taints[0].Key != roleTaint.Key ||
			tainted.Taints[0].Value != roleTaint.Value || tainted.Taints[0].Effect != string(roleTaint.Effect) {
			t.Errorf("gpu-1 taints = %+v, want the %s taint", tainted.Taints, roleTaint.Key)
		}
		if !tainted.Unschedulable {
			t.Error("gpu-1 Unschedulable = false, want true")
		}
		if tainted.Ready != string(coreV1.ConditionFalse) || tainted.ReadyReason != "KubeletNotReady" {
			t.Errorf("gpu-1 readiness = %q/%q, want False/KubeletNotReady", tainted.Ready, tainted.ReadyReason)
		}
		ready := nodeByName(t, result, "gpu-2")
		if ready.Ready != string(coreV1.ConditionTrue) || ready.ReadyReason != "KubeletReady" {
			t.Errorf("gpu-2 readiness = %q/%q, want True/KubeletReady", ready.Ready, ready.ReadyReason)
		}
		if len(ready.Taints) != 0 || ready.Unschedulable {
			t.Errorf("gpu-2 = %+v, want no taints and schedulable", ready)
		}
	})

	listNames := func(t *testing.T, args listNodeDetailsArgs) []string {
		t.Helper()
		result, err := activities.listNodeDetails(t.Context(), args)
		if err != nil {
			t.Fatalf("listNodeDetails() error = %v", err)
		}
		names := make([]string, 0, len(result.Nodes))
		for _, node := range result.Nodes {
			names = append(names, node.Name)
		}
		slices.Sort(names)
		return names
	}

	t.Run("label selector filters on the server", func(t *testing.T) {
		if got := listNames(t, listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize, LabelSelector: "pool=gpu"}); !slices.Equal(got, []string{"gpu-1", "gpu-2"}) {
			t.Fatalf("nodes = %v, want gpu-1 and gpu-2", got)
		}
	})

	t.Run("taint key filters in the activity", func(t *testing.T) {
		if got := listNames(t, listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize, TaintKey: roleKey}); !slices.Equal(got, []string{"gpu-1"}) {
			t.Fatalf("nodes = %v, want only gpu-1", got)
		}
	})

	t.Run("selector and taint key compose", func(t *testing.T) {
		if got := listNames(t, listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize, LabelSelector: "pool=gpu", TaintKey: roleKey}); !slices.Equal(got, []string{"gpu-1"}) {
			t.Fatalf("nodes = %v, want only gpu-1", got)
		}
		if got := listNames(t, listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize, LabelSelector: "pool=system", TaintKey: roleKey}); len(got) != 0 {
			t.Fatalf("nodes = %v, want none", got)
		}
	})

	t.Run("gpu counts are projected, zero when absent", func(t *testing.T) {
		result, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize})
		if err != nil {
			t.Fatalf("listNodeDetails() error = %v", err)
		}
		gpu := nodeByName(t, result, "gpu-1")
		if gpu.GPUCapacity != 2 || gpu.GPUAllocatable != 1 {
			t.Errorf("gpu-1 GPUs = %d/%d, want capacity 2 and allocatable 1", gpu.GPUCapacity, gpu.GPUAllocatable)
		}
		system := nodeByName(t, result, "system-1")
		if system.GPUCapacity != 0 || system.GPUAllocatable != 0 {
			t.Errorf("system-1 GPUs = %d/%d, want 0/0", system.GPUCapacity, system.GPUAllocatable)
		}
	})

	t.Run("invalid selector rejected", func(t *testing.T) {
		_, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{ClusterName: "alpha", PageSize: defaultNodeListPageSize, LabelSelector: "=bad="})
		if err == nil || !strings.Contains(err.Error(), "invalid label selector") {
			t.Fatalf("listNodeDetails() error = %v, want invalid selector error", err)
		}
	})

	t.Run("negative page size rejected", func(t *testing.T) {
		_, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{ClusterName: "alpha", PageSize: -1})
		if err == nil || !strings.Contains(err.Error(), "page size must be positive") {
			t.Fatalf("listNodeDetails() error = %v, want negative page size error", err)
		}
	})

	t.Run("malformed label key rejected", func(t *testing.T) {
		_, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{
			ClusterName: "alpha", LabelKeys: []string{"bad key!"}, PageSize: defaultNodeListPageSize,
		})
		if err == nil || !strings.Contains(err.Error(), "invalid label key") {
			t.Fatalf("listNodeDetails() error = %v, want invalid label key error", err)
		}
	})

	t.Run("malformed taint key rejected", func(t *testing.T) {
		_, err := activities.listNodeDetails(t.Context(), listNodeDetailsArgs{
			ClusterName: "alpha", TaintKey: "bad key!", PageSize: defaultNodeListPageSize,
		})
		if err == nil || !strings.Contains(err.Error(), "invalid taint key") {
			t.Fatalf("listNodeDetails() error = %v, want invalid taint key error", err)
		}
	})
}

func TestNormalizeNodeListPageSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		pageSize int64
		want     int64
		wantErr  bool
	}{
		{name: "caller value within the max passes through", pageSize: 100, want: 100},
		{name: "values above the max are capped", pageSize: maxNodeListPageSize + 1, want: maxNodeListPageSize},
		{name: "zero is rejected", pageSize: 0, wantErr: true},
		{name: "negative is rejected", pageSize: -5, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizeNodeListPageSize(tt.pageSize)
			if tt.wantErr {
				if err == nil {
					t.Fatal("normalizeNodeListPageSize() error = nil, want invalid args error")
				}
				return
			}
			if err != nil {
				t.Fatalf("normalizeNodeListPageSize() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("normalizeNodeListPageSize() = %d, want %d", got, tt.want)
			}
		})
	}
}
