// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestGetVPCActivityUsesNamedDataHall(t *testing.T) {
	dh1Client := restClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	dh2Requests := 0
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		dh2Requests++
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/vpc/vpc-1" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeJSON(t, w, &VPC{ID: "vpc-1", SiteID: "site-2", Status: "Ready"})
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "site-1", client: dh1Client},
		{cluster: "dh2", siteID: "site-2", client: dh2Client},
	}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.GetVPCActivity)
	encoded, err := env.ExecuteActivity(activities.GetVPCActivity, GetVPCArgs{DataHall: "dh2", VPCID: "vpc-1"})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result GetVPCResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.Cluster != "dh2" || result.VPC == nil || result.VPC.ID != "vpc-1" {
		t.Fatalf("unexpected result: %#v", result)
	}
	if dh2Requests != 1 {
		t.Fatalf("dh2 GET requests = %d, want 1", dh2Requests)
	}
}

func TestCreateVPCActivityRoutesByDataHall(t *testing.T) {
	const (
		siteID = "72771e6a-6f5e-4de4-a5b9-1266c4197811"
		vpcID  = "68f1309b-c7f8-53ab-bd24-19f41306ace2"
	)
	dh1Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request to dh1: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
	})
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v2/org/test/nico/vpc" {
			t.Errorf("request = %s %s, want POST /v2/org/test/nico/vpc", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var request VPCCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if request.ID != vpcID || request.Name != "maestro-break-fix" || request.SiteID != siteID || request.Description != "Break-fix VPC" || request.Labels["managed-by"] != "maestro" {
			t.Errorf("create request = %#v", request)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, &VPC{ID: vpcID, Name: request.Name, SiteID: siteID, Status: "Pending", Labels: request.Labels})
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "34f5c98e-f430-457b-a812-92637d0c6fd0", client: dh1Client},
		{cluster: "dh2", siteID: siteID, client: dh2Client},
	}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.CreateVPCActivity)
	encoded, err := env.ExecuteActivity(activities.CreateVPCActivity, CreateVPCArgs{
		DataHall: "dh2", VPCID: vpcID, Name: "maestro-break-fix", SiteID: siteID, Description: "Break-fix VPC",
		Labels: map[string]string{"managed-by": "maestro"},
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result CreateVPCResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.Cluster != "dh2" || result.VPC == nil || result.VPC.ID != vpcID {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestEnsureTenantOperationsVPCActivityCreatesInNamedDataHall(t *testing.T) {
	dh1Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request to dh1: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
	})
	requests := 0
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		switch requests {
		case 1:
			w.WriteHeader(http.StatusNotFound)
		case 2:
			if r.Method != http.MethodPost {
				t.Errorf("request method = %s, want POST", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			var request VPCCreateRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if request.ID != testTenantOperationsVPCID || request.Name != tenantOperationsVPCName || request.SiteID != testTenantOperationsSiteID || request.Labels["purpose"] != "tenant-operations" {
				t.Errorf("create request = %#v", request)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			writeJSON(t, w, &VPC{ID: testTenantOperationsVPCID})
		case 3:
			if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/vpc/"+testTenantOperationsVPCID {
				t.Errorf("request = %s %s, want canonical VPC GET", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			writeJSON(t, w, testTenantOperationsVPC("Pending"))
		default:
			t.Errorf("unexpected request %d: %s %s", requests, r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "34f5c98e-f430-457b-a812-92637d0c6fd0", client: dh1Client},
		{cluster: "dh2", siteID: testTenantOperationsSiteID, client: dh2Client},
	}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.EnsureTenantOperationsVPCActivity)
	encoded, err := env.ExecuteActivity(activities.EnsureTenantOperationsVPCActivity, EnsureTenantOperationsVPCArgs{DataHall: "dh2", SiteID: testTenantOperationsSiteID})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result EnsureTenantOperationsVPCResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || !result.Created || result.Cluster != "dh2" || result.VPC == nil || result.VPC.Status != "Pending" || requests != 3 {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestResolveMachineNetworkContextActivityUsesNestedInstanceVPC(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/machine/machine-1" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeJSON(t, w, &Machine{
			ID:       "machine-1",
			Hostname: "host-1",
			SiteID:   "site-1",
			TenantID: "tenant-1",
			Instance: &Instance{
				ID:    "instance-1",
				VPCID: "tenant-vpc",
				Interfaces: []InstanceInterface{{
					ID:          "interface-1",
					IPAddresses: []string{"10.0.0.5"},
				}},
			},
		})
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveMachineNetworkContextActivity(t, activities, ResolveMachineNetworkContextArgs{DataHall: "dh1", MachineID: "machine-1"})
	assertResolvedMachineNetworkContext(t, result, "dh1", "site-1", "tenant-1", "instance-1", "tenant-vpc", []string{"10.0.0.5"})
}

func TestResolveMachineNetworkContextActivityLooksUpInstance(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method = %s, want GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/v2/org/test/nico/machine/machine-1":
			writeJSON(t, w, &Machine{
				ID:       "machine-1",
				Hostname: "host-1",
				SiteID:   "site-1",
				TenantID: "stale-tenant",
				Instance: &Instance{ID: "instance-1"},
			})
		case "/v2/org/test/nico/instance/instance-1":
			writeJSON(t, w, &Instance{
				ID:       "instance-1",
				TenantID: "tenant-1",
				VPCID:    "tenant-vpc",
				Interfaces: []InstanceInterface{{
					ID:          "interface-1",
					IPAddresses: []string{"10.0.0.5"},
				}},
			})
		default:
			t.Errorf("unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveMachineNetworkContextActivity(t, activities, ResolveMachineNetworkContextArgs{DataHall: "dh1", MachineID: "machine-1"})
	assertResolvedMachineNetworkContext(t, result, "dh1", "site-1", "tenant-1", "instance-1", "tenant-vpc", []string{"10.0.0.5"})
}

func TestResolveMachineNetworkContextActivityReadsMachineFromNamedHall(t *testing.T) {
	dh1Client := restClient(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	dh2Requests := 0
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		dh2Requests++
		if r.URL.Path != "/v2/org/test/nico/machine/machine-1" {
			t.Errorf("unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeJSON(t, w, &Machine{ID: "machine-1", SiteID: "site-2", TenantID: "tenant-1", Instance: &Instance{ID: "instance-1", VPCID: "tenant-vpc"}})
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: dh1Client}, {cluster: "dh2", siteID: "site-2", client: dh2Client}}}

	result := executeResolveMachineNetworkContextActivity(t, activities, ResolveMachineNetworkContextArgs{DataHall: "dh2", MachineID: "machine-1"})
	assertResolvedMachineNetworkContext(t, result, "dh2", "site-2", "tenant-1", "instance-1", "tenant-vpc", nil)
	if dh2Requests != 1 {
		t.Fatalf("dh2 machine requests = %d, want 1", dh2Requests)
	}
}

func TestResolveMachineNetworkContextActivityFallsBackToSubnet(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method = %s, want GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/v2/org/test/nico/machine/machine-1":
			writeJSON(t, w, &Machine{
				ID:         "machine-1",
				SiteID:     "site-1",
				TenantID:   "tenant-1",
				InstanceID: "instance-1",
			})
		case "/v2/org/test/nico/instance/instance-1":
			writeJSON(t, w, &Instance{
				ID: "instance-1",
				Interfaces: []InstanceInterface{{
					ID:          "interface-1",
					SubnetID:    "subnet-1",
					IPAddresses: []string{"10.0.0.5"},
				}},
			})
		case "/v2/org/test/nico/subnet/subnet-1":
			writeJSON(t, w, &Subnet{ID: "subnet-1", SiteID: "site-1", VPCID: "tenant-vpc"})
		default:
			t.Errorf("unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveMachineNetworkContextActivity(t, activities, ResolveMachineNetworkContextArgs{DataHall: "dh1", MachineID: "machine-1"})
	assertResolvedMachineNetworkContext(t, result, "dh1", "site-1", "tenant-1", "instance-1", "tenant-vpc", []string{"10.0.0.5"})
	if result.Context.SubnetID != "subnet-1" {
		t.Fatalf("subnet_id = %q, want subnet-1", result.Context.SubnetID)
	}
}

func TestResolveMachineNetworkContextActivityReturnsSuccessFalseWhenVPCCannotBeResolved(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/org/test/nico/machine/machine-1":
			writeJSON(t, w, &Machine{ID: "machine-1", SiteID: "site-1", TenantID: "tenant-1", InstanceID: "instance-1"})
		case "/v2/org/test/nico/instance/instance-1":
			writeJSON(t, w, &Instance{ID: "instance-1"})
		default:
			t.Errorf("unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveMachineNetworkContextActivity(t, activities, ResolveMachineNetworkContextArgs{DataHall: "dh1", MachineID: "machine-1"})
	if result.Success {
		t.Fatalf("Success = true, want false")
	}
	if result.Error == "" {
		t.Fatal("expected unresolved context error")
	}
}

func TestResolveBreakfixNetworkContextActivityUsesConfiguredMaestroVPC(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method = %s, want GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/v2/org/test/nico/vpc/maestro-vpc":
			writeJSON(t, w, &VPC{ID: "maestro-vpc", SiteID: "site-1", Status: "Ready"})
		case "/v2/org/test/nico/vpc/breakfix-vpc":
			writeJSON(t, w, &VPC{ID: "breakfix-vpc", SiteID: "site-1", Status: "Creating"})
		default:
			t.Errorf("unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{
		halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", maestroVPCID: "maestro-vpc", client: client}},
	}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:      "dh1",
		SiteID:        "site-1",
		BreakfixVPCID: "breakfix-vpc",
	})
	assertResolvedBreakfixNetworkContext(t, result, "dh1", "site-1", "maestro-vpc", "breakfix-vpc")
	if result.Context.BreakfixVPC.Status != "Creating" {
		t.Fatalf("BreakfixVPC.Status = %q, want Creating", result.Context.BreakfixVPC.Status)
	}
}

func TestResolveBreakfixNetworkContextActivityUsesSelectedDataHallMaestroVPC(t *testing.T) {
	dh1Requests := 0
	dh1Client := restClient(t, func(w http.ResponseWriter, _ *http.Request) {
		dh1Requests++
		w.WriteHeader(http.StatusInternalServerError)
	})
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/org/test/nico/vpc/maestro-vpc-dh2":
			writeJSON(t, w, &VPC{ID: "maestro-vpc-dh2", SiteID: "site-2", Status: "Ready"})
		case "/v2/org/test/nico/vpc/breakfix-vpc-dh2":
			writeJSON(t, w, &VPC{ID: "breakfix-vpc-dh2", SiteID: "site-2", Status: "Ready"})
		default:
			t.Errorf("unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "site-1", maestroVPCID: "maestro-vpc-dh1", client: dh1Client},
		{cluster: "dh2", siteID: "site-2", maestroVPCID: "maestro-vpc-dh2", client: dh2Client},
	}}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:      "dh2",
		SiteID:        "site-2",
		BreakfixVPCID: "breakfix-vpc-dh2",
	})
	assertResolvedBreakfixNetworkContext(t, result, "dh2", "site-2", "maestro-vpc-dh2", "breakfix-vpc-dh2")
	if dh1Requests != 0 {
		t.Fatalf("dh1 requests = %d, want 0", dh1Requests)
	}
}

func TestResolveBreakfixNetworkContextActivityRequiresConfiguredMaestroVPC(t *testing.T) {
	activities := &activities{halls: []dataHallEntry{{
		cluster: "dh1",
		siteID:  "site-1",
		client: restClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}),
	}}}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:      "dh1",
		SiteID:        "site-1",
		BreakfixVPCID: "breakfix-vpc",
	})
	if result.Success || result.Cluster != "dh1" || result.Error != "maestro_vpc_id is not configured" {
		t.Fatalf("result = %#v", result)
	}
}

func TestResolveBreakfixNetworkContextActivityRejectsIdenticalVPCs(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/vpc/shared-vpc" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeJSON(t, w, &VPC{ID: "shared-vpc", SiteID: "site-1", Status: "Ready"})
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:      "dh1",
		SiteID:        "site-1",
		MaestroVPCID:  "shared-vpc",
		BreakfixVPCID: "shared-vpc",
	})
	if result.Success {
		t.Fatal("Success = true, want false")
	}
	if result.Error == "" {
		t.Fatal("expected identical VPC error")
	}
}

func TestResolveBreakfixNetworkContextActivityLooksUpVPCs(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/vpc" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		wantQueryValues(t, r.URL.Query(), map[string]string{
			"siteId":     "site-1",
			"query":      r.URL.Query().Get("query"),
			"pageNumber": "1",
			"pageSize":   "100",
		})
		switch r.URL.Query().Get("query") {
		case "maestro":
			writeJSON(t, w, []*VPC{{ID: "maestro-vpc", SiteID: "site-1", Status: "Ready"}})
		case "break-fix":
			writeJSON(t, w, []*VPC{{ID: "breakfix-vpc", SiteID: "site-1", Status: "Ready"}})
		default:
			t.Errorf("unexpected query = %q", r.URL.Query().Get("query"))
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:         "dh1",
		SiteID:           "site-1",
		MaestroVPCQuery:  "maestro",
		BreakfixVPCQuery: "break-fix",
	})
	assertResolvedBreakfixNetworkContext(t, result, "dh1", "site-1", "maestro-vpc", "breakfix-vpc")
}

func TestResolveBreakfixNetworkContextActivityLooksUpVPCOnSecondPage(t *testing.T) {
	firstPage := make([]*VPC, defaultPageSize)
	for i := range firstPage {
		firstPage[i] = &VPC{ID: "other-site-vpc", SiteID: "site-2"}
	}
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc/maestro-vpc":
			writeJSON(t, w, &VPC{ID: "maestro-vpc", SiteID: "site-1", Status: "Ready"})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc":
			wantQueryValues(t, r.URL.Query(), map[string]string{
				"siteId":   "site-1",
				"query":    "break-fix",
				"pageSize": "100",
			})
			switch r.URL.Query().Get("pageNumber") {
			case "1":
				writeJSON(t, w, firstPage)
			case "2":
				writeJSON(t, w, []*VPC{{ID: "breakfix-vpc", SiteID: "site-1", Status: "Ready"}})
			default:
				t.Errorf("unexpected pageNumber = %q", r.URL.Query().Get("pageNumber"))
				w.WriteHeader(http.StatusBadRequest)
			}
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:         "dh1",
		SiteID:           "site-1",
		MaestroVPCID:     "maestro-vpc",
		BreakfixVPCQuery: "break-fix",
	})
	assertResolvedBreakfixNetworkContext(t, result, "dh1", "site-1", "maestro-vpc", "breakfix-vpc")
}

func TestResolveBreakfixNetworkContextActivityRejectsVPCFromAnotherSite(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/org/test/nico/vpc/maestro-vpc":
			writeJSON(t, w, &VPC{ID: "maestro-vpc", SiteID: "site-2"})
		default:
			t.Errorf("unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:      "dh1",
		SiteID:        "site-1",
		MaestroVPCID:  "maestro-vpc",
		BreakfixVPCID: "breakfix-vpc",
	})
	if result.Success {
		t.Fatal("Success = true, want false")
	}
	if result.Error == "" {
		t.Fatal("expected site mismatch error")
	}
}

func TestResolveBreakfixNetworkContextActivityRejectsAmbiguousVPCQuery(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/org/test/nico/vpc/maestro-vpc":
			writeJSON(t, w, &VPC{ID: "maestro-vpc", SiteID: "site-1"})
		case "/v2/org/test/nico/vpc":
			writeJSON(t, w, []*VPC{
				{ID: "breakfix-vpc-1", SiteID: "site-1"},
				{ID: "breakfix-vpc-2", SiteID: "site-1"},
			})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result := executeResolveBreakfixNetworkContextActivity(t, activities, ResolveBreakfixNetworkContextArgs{
		DataHall:         "dh1",
		SiteID:           "site-1",
		MaestroVPCID:     "maestro-vpc",
		BreakfixVPCQuery: "break-fix",
	})
	if result.Success {
		t.Fatal("Success = true, want false")
	}
	if result.Error == "" {
		t.Fatal("expected ambiguous Break-Fix VPC error")
	}
}

func executeResolveMachineNetworkContextActivity(
	t *testing.T,
	activities *activities,
	args ResolveMachineNetworkContextArgs,
) *ResolveMachineNetworkContextResult {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.ResolveMachineNetworkContextActivity)
	encoded, err := env.ExecuteActivity(activities.ResolveMachineNetworkContextActivity, args)
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result ResolveMachineNetworkContextResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	return &result
}

func executeResolveBreakfixNetworkContextActivity(
	t *testing.T,
	activities *activities,
	args ResolveBreakfixNetworkContextArgs,
) *ResolveBreakfixNetworkContextResult {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.ResolveBreakfixNetworkContextActivity)
	encoded, err := env.ExecuteActivity(activities.ResolveBreakfixNetworkContextActivity, args)
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result ResolveBreakfixNetworkContextResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	return &result
}

func executeEnsureVPCPeeringActivity(
	t *testing.T,
	activities *activities,
	args EnsureVPCPeeringArgs,
) (*EnsureVPCPeeringResult, error) {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.EnsureVPCPeeringActivity)
	encoded, err := env.ExecuteActivity(activities.EnsureVPCPeeringActivity, args)
	if err != nil {
		return nil, err
	}
	var result EnsureVPCPeeringResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	return &result, nil
}

func assertResolvedMachineNetworkContext(
	t *testing.T,
	result *ResolveMachineNetworkContextResult,
	wantCluster string,
	wantSiteID string,
	wantTenantID string,
	wantInstanceID string,
	wantTargetVPCID string,
	wantIPAddresses []string,
) {
	t.Helper()
	if result == nil {
		t.Fatal("result is nil")
	}
	if !result.Success {
		t.Fatalf("Success = false, error = %q", result.Error)
	}
	if result.Cluster != wantCluster {
		t.Fatalf("Cluster = %q, want %q", result.Cluster, wantCluster)
	}
	if result.Context == nil {
		t.Fatal("Context is nil")
	}
	if result.Context.SiteID != wantSiteID {
		t.Fatalf("SiteID = %q, want %q", result.Context.SiteID, wantSiteID)
	}
	if result.Context.TenantID != wantTenantID {
		t.Fatalf("TenantID = %q, want %q", result.Context.TenantID, wantTenantID)
	}
	if result.Context.InstanceID != wantInstanceID {
		t.Fatalf("InstanceID = %q, want %q", result.Context.InstanceID, wantInstanceID)
	}
	if result.Context.TargetVPCID != wantTargetVPCID {
		t.Fatalf("TargetVPCID = %q, want %q", result.Context.TargetVPCID, wantTargetVPCID)
	}
	if len(result.Context.IPAddresses) != len(wantIPAddresses) {
		t.Fatalf("IPAddresses = %#v, want %#v", result.Context.IPAddresses, wantIPAddresses)
	}
	for i := range wantIPAddresses {
		if result.Context.IPAddresses[i] != wantIPAddresses[i] {
			t.Fatalf("IPAddresses = %#v, want %#v", result.Context.IPAddresses, wantIPAddresses)
		}
	}
}

func assertResolvedBreakfixNetworkContext(
	t *testing.T,
	result *ResolveBreakfixNetworkContextResult,
	wantCluster string,
	wantSiteID string,
	wantMaestroVPCID string,
	wantBreakfixVPCID string,
) {
	t.Helper()
	if result == nil {
		t.Fatal("result is nil")
	}
	if !result.Success {
		t.Fatalf("Success = false, error = %q", result.Error)
	}
	if result.Cluster != wantCluster {
		t.Fatalf("Cluster = %q, want %q", result.Cluster, wantCluster)
	}
	if result.Context == nil {
		t.Fatal("Context is nil")
	}
	if result.Context.SiteID != wantSiteID {
		t.Fatalf("SiteID = %q, want %q", result.Context.SiteID, wantSiteID)
	}
	if result.Context.MaestroVPCID != wantMaestroVPCID {
		t.Fatalf("MaestroVPCID = %q, want %q", result.Context.MaestroVPCID, wantMaestroVPCID)
	}
	if result.Context.BreakfixVPCID != wantBreakfixVPCID {
		t.Fatalf("BreakfixVPCID = %q, want %q", result.Context.BreakfixVPCID, wantBreakfixVPCID)
	}
	if result.Context.MaestroVPC == nil || result.Context.BreakfixVPC == nil {
		t.Fatal("resolved VPC objects must be present")
	}
}

func TestLookupActivitiesReturnSuccessFalseForFastPathNotFound(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method = %s, want GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	tests := []struct {
		name string
		run  func(context.Context) (bool, string, error)
	}{
		{
			name: "instance",
			run: func(ctx context.Context) (bool, string, error) {
				result, err := activities.GetInstanceActivity(ctx, GetInstanceArgs{DataHall: "dh1", InstanceID: "missing-instance"})
				if result == nil {
					return false, "", err
				}
				return result.Success, result.Error, err
			},
		},
		{
			name: "subnet",
			run: func(ctx context.Context) (bool, string, error) {
				result, err := activities.GetSubnetActivity(ctx, GetSubnetArgs{DataHall: "dh1", SubnetID: "missing-subnet"})
				if result == nil {
					return false, "", err
				}
				return result.Success, result.Error, err
			},
		},
		{
			name: "vpc",
			run: func(ctx context.Context) (bool, string, error) {
				result, err := activities.GetVPCActivity(ctx, GetVPCArgs{VPCID: "missing-vpc", DataHall: "dh1"})
				if result == nil {
					return false, "", err
				}
				return result.Success, result.Error, err
			},
		},
		{
			name: "vpc peering",
			run: func(ctx context.Context) (bool, string, error) {
				result, err := activities.GetVPCPeeringActivity(ctx, GetVPCPeeringArgs{DataHall: "dh1", PeeringID: "missing-peering"})
				if result == nil {
					return false, "", err
				}
				return result.Success, result.Error, err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			success, errorMessage, err := tt.run(context.Background())
			if err != nil {
				t.Fatalf("activity returned retryable error: %v", err)
			}
			if success {
				t.Fatal("activity returned success for missing resource")
			}
			if errorMessage == "" {
				t.Fatal("activity did not include not-found error message")
			}
		})
	}
}

func TestCreateVPCPeeringActivityRoutesByDataHall(t *testing.T) {
	dh1Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request to dh1: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	})
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v2/org/test/nico/vpc-peering" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var request VPCPeeringCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if request.VPC1ID != "repair-vpc" || request.VPC2ID != "tenant-vpc" || request.SiteID != "site-2" {
			t.Errorf("unexpected request: %#v", request)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		writeJSON(t, w, &VPCPeering{
			ID: "peering-1", VPC1ID: request.VPC1ID, VPC2ID: request.VPC2ID, SiteID: request.SiteID, Status: "Pending",
		})
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "site-1", client: dh1Client},
		{cluster: "dh2", siteID: "site-2", client: dh2Client},
	}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.CreateVPCPeeringActivity)
	encoded, err := env.ExecuteActivity(activities.CreateVPCPeeringActivity, CreateVPCPeeringArgs{
		DataHall: "dh2",
		VPC1ID:   "repair-vpc",
		VPC2ID:   "tenant-vpc",
		SiteID:   "site-2",
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result CreateVPCPeeringResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.Cluster != "dh2" || result.Peering == nil || result.Peering.ID != "peering-1" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestListVPCPeeringsActivityRoutesByDataHall(t *testing.T) {
	dh1Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request to dh1: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	})
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/vpc-peering" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		wantQueryValues(t, r.URL.Query(), map[string]string{
			"siteId":     "site-2",
			"pageNumber": "1",
			"pageSize":   "100",
		})
		writeJSON(t, w, []*VPCPeering{{
			ID: "peering-1", VPC1ID: "repair-vpc", VPC2ID: "tenant-vpc", SiteID: "site-2", Status: VPCPeeringStatusReady,
		}})
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "site-1", client: dh1Client},
		{cluster: "dh2", siteID: "site-2", client: dh2Client},
	}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.ListVPCPeeringsActivity)
	encoded, err := env.ExecuteActivity(activities.ListVPCPeeringsActivity, ListVPCPeeringsArgs{DataHall: "dh2", SiteID: "site-2"})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result ListVPCPeeringsResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.Cluster != "dh2" || result.Count != 1 || result.Peerings[0].ID != "peering-1" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestGetVPCPeeringActivityUsesNamedDataHall(t *testing.T) {
	dh1Client := restClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	dh2Client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/vpc-peering/peering-1" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeJSON(t, w, &VPCPeering{
			ID: "peering-1", VPC1ID: "repair-vpc", VPC2ID: "tenant-vpc", SiteID: "site-2", Status: VPCPeeringStatusReady,
		})
	})
	activities := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: "site-1", client: dh1Client},
		{cluster: "dh2", siteID: "site-2", client: dh2Client},
	}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.GetVPCPeeringActivity)
	encoded, err := env.ExecuteActivity(activities.GetVPCPeeringActivity, GetVPCPeeringArgs{DataHall: "dh2", PeeringID: "peering-1"})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result GetVPCPeeringResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.Cluster != "dh2" || result.Peering == nil || result.Peering.ID != "peering-1" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestDeleteVPCPeeringActivityIsIdempotent(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/v2/org/test/nico/vpc-peering/peering-1" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusNotFound)
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(activities.DeleteVPCPeeringActivity)
	encoded, err := env.ExecuteActivity(activities.DeleteVPCPeeringActivity, DeleteVPCPeeringArgs{DataHall: "dh1", PeeringID: "peering-1"})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	var result DeleteVPCPeeringResult
	if err := encoded.Get(&result); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if !result.Success || result.PeeringID != "peering-1" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestEnsureVPCPeeringActivityTreatsExistingReadyAsSuccess(t *testing.T) {
	postRequests := 0
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			wantQueryValues(t, r.URL.Query(), map[string]string{
				"siteId":     "site-1",
				"pageNumber": "1",
				"pageSize":   "100",
			})
			writeJSON(t, w, []*VPCPeering{{
				ID: "peering-1", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", Status: VPCPeeringStatusReady,
			}})
		case r.Method == http.MethodPost:
			postRequests++
			t.Errorf("unexpected POST %s", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result, err := executeEnsureVPCPeeringActivity(t, activities, EnsureVPCPeeringArgs{
		DataHall: "dh1",
		VPC1ID:   "maestro-vpc",
		VPC2ID:   "breakfix-vpc",
		SiteID:   "site-1",
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	if !result.Success || result.Cluster != "dh1" || !result.Ready || !result.Reused || result.Created || result.PeeringID != "peering-1" || result.Attempts != 1 {
		t.Fatalf("unexpected result: %#v", result)
	}
	if postRequests != 0 {
		t.Fatalf("POST requests = %d, want 0", postRequests)
	}
}

func TestEnsureVPCPeeringActivityFindsExistingReadyOnSecondPage(t *testing.T) {
	firstPage := make([]*VPCPeering, defaultPageSize)
	for i := range firstPage {
		firstPage[i] = &VPCPeering{
			ID: "unrelated-peering", VPC1ID: "other-vpc-1", VPC2ID: "other-vpc-2", SiteID: "site-1", Status: VPCPeeringStatusReady,
		}
	}
	postRequests := 0
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			wantQueryValues(t, r.URL.Query(), map[string]string{
				"siteId":   "site-1",
				"pageSize": "100",
			})
			switch r.URL.Query().Get("pageNumber") {
			case "1":
				writeJSON(t, w, firstPage)
			case "2":
				writeJSON(t, w, []*VPCPeering{{
					ID: "peering-1", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", Status: VPCPeeringStatusReady,
				}})
			default:
				t.Errorf("unexpected pageNumber = %q", r.URL.Query().Get("pageNumber"))
				w.WriteHeader(http.StatusBadRequest)
			}
		case r.Method == http.MethodPost:
			postRequests++
			t.Errorf("unexpected POST %s", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result, err := executeEnsureVPCPeeringActivity(t, activities, EnsureVPCPeeringArgs{
		DataHall: "dh1",
		VPC1ID:   "maestro-vpc",
		VPC2ID:   "breakfix-vpc",
		SiteID:   "site-1",
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	if !result.Success || !result.Ready || !result.Reused || result.Created || result.PeeringID != "peering-1" {
		t.Fatalf("unexpected result: %#v", result)
	}
	if postRequests != 0 {
		t.Fatalf("POST requests = %d, want 0", postRequests)
	}
}

func TestEnsureVPCPeeringActivityCreatesAndWaitsForReady(t *testing.T) {
	getPeeringRequests := 0
	pollWaits := 0
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			writeJSON(t, w, []*VPCPeering{})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			var request VPCPeeringCreateRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if request.VPC1ID != "maestro-vpc" || request.VPC2ID != "breakfix-vpc" || request.SiteID != "site-1" {
				t.Errorf("unexpected request: %#v", request)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			writeJSON(t, w, &VPCPeering{
				ID: "peering-1", VPC1ID: request.VPC1ID, VPC2ID: request.VPC2ID, SiteID: request.SiteID, Status: VPCPeeringStatusPending,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering/peering-1":
			getPeeringRequests++
			writeJSON(t, w, &VPCPeering{
				ID: "peering-1", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", Status: VPCPeeringStatusReady,
			})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{
		halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}},
		waitForVPCPeeringPoll: func(context.Context) error {
			pollWaits++
			return nil
		},
	}

	result, err := executeEnsureVPCPeeringActivity(t, activities, EnsureVPCPeeringArgs{
		DataHall: "dh1",
		VPC1ID:   "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", MaxWaitAttempts: 2,
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	if !result.Success || !result.Ready || result.Reused || !result.Created || result.PeeringID != "peering-1" || result.Attempts != 2 {
		t.Fatalf("unexpected result: %#v", result)
	}
	if getPeeringRequests != 1 {
		t.Fatalf("GET peering requests = %d, want 1", getPeeringRequests)
	}
	if pollWaits != 1 {
		t.Fatalf("poll waits = %d, want 1", pollWaits)
	}
}

func TestEnsureVPCPeeringActivityReturnsErrorForCreateFailure(t *testing.T) {
	listRequests := 0
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			listRequests++
			writeJSON(t, w, []*VPCPeering{})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			http.Error(w, "create failed", http.StatusInternalServerError)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	_, err := executeEnsureVPCPeeringActivity(t, activities, EnsureVPCPeeringArgs{
		DataHall: "dh1",
		VPC1ID:   "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1",
	})
	if err == nil {
		t.Fatal("ExecuteActivity returned nil error, want create failure")
	}
	if listRequests != 1 {
		t.Fatalf("list requests = %d, want 1", listRequests)
	}
}

func TestEnsureVPCPeeringActivityReturnsSuccessFalseForStuckDeleting(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/org/test/nico/vpc-peering" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeJSON(t, w, []*VPCPeering{{
			ID: "peering-1", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", Status: VPCPeeringStatusDeleting,
		}})
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result, err := executeEnsureVPCPeeringActivity(t, activities, EnsureVPCPeeringArgs{
		DataHall: "dh1",
		VPC1ID:   "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1",
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	if result.Success || result.Ready || !result.Reused || result.Error == "" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestEnsureVPCPeeringActivityReturnsSuccessFalseForReadyTimeout(t *testing.T) {
	client := restClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			writeJSON(t, w, []*VPCPeering{})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/org/test/nico/vpc-peering":
			w.WriteHeader(http.StatusCreated)
			writeJSON(t, w, &VPCPeering{
				ID: "peering-1", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", Status: VPCPeeringStatusPending,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/vpc-peering/peering-1":
			writeJSON(t, w, &VPCPeering{
				ID: "peering-1", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", Status: VPCPeeringStatusPending,
			})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	})
	activities := &activities{halls: []dataHallEntry{{cluster: "dh1", siteID: "site-1", client: client}}}

	result, err := executeEnsureVPCPeeringActivity(t, activities, EnsureVPCPeeringArgs{
		DataHall: "dh1",
		VPC1ID:   "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1", MaxWaitAttempts: 2,
	})
	if err != nil {
		t.Fatalf("ExecuteActivity returned error: %v", err)
	}
	if result.Success || result.Ready || !result.Created || result.Error == "" || result.Attempts != 2 {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestVPCPeeringMatchesVPCPair(t *testing.T) {
	peering := &VPCPeering{VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc"}
	if !peering.MatchesVPCPair("maestro-vpc", "breakfix-vpc") {
		t.Fatal("expected direct VPC pair to match")
	}
	if !peering.MatchesVPCPair("breakfix-vpc", "maestro-vpc") {
		t.Fatal("expected reversed VPC pair to match")
	}
	if peering.MatchesVPCPair("maestro-vpc", "other-vpc") {
		t.Fatal("expected mismatched VPC pair not to match")
	}
	if peering.MatchesVPCPair("", "breakfix-vpc") {
		t.Fatal("expected empty VPC ID not to match")
	}
}

func TestFindVPCPeeringByVPCPair(t *testing.T) {
	want := &VPCPeering{ID: "match", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-1"}
	peerings := []*VPCPeering{
		nil,
		{ID: "wrong-site", VPC1ID: "maestro-vpc", VPC2ID: "breakfix-vpc", SiteID: "site-2"},
		{ID: "wrong-pair", VPC1ID: "maestro-vpc", VPC2ID: "other-vpc", SiteID: "site-1"},
		want,
	}

	got := FindVPCPeeringByVPCPair(peerings, "site-1", "breakfix-vpc", "maestro-vpc")
	if got != want {
		t.Fatalf("FindVPCPeeringByVPCPair returned %#v, want %#v", got, want)
	}
	if got := FindVPCPeeringByVPCPair(peerings, "site-3", "breakfix-vpc", "maestro-vpc"); got != nil {
		t.Fatalf("FindVPCPeeringByVPCPair returned %#v for wrong site, want nil", got)
	}
}

func TestVPCPeeringStatusHelpers(t *testing.T) {
	tests := []struct {
		name            string
		status          string
		wantReady       bool
		wantInProgress  bool
		wantTerminalErr bool
	}{
		{name: "creating", status: VPCPeeringStatusCreating, wantInProgress: true},
		{name: "pending", status: VPCPeeringStatusPending, wantInProgress: true},
		{name: "ready", status: VPCPeeringStatusReady, wantReady: true},
		{name: "deleting", status: VPCPeeringStatusDeleting, wantInProgress: true},
		{name: "failed", status: VPCPeeringStatusFailed, wantTerminalErr: true},
		{name: "error", status: VPCPeeringStatusError, wantTerminalErr: true},
		{name: "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peering := &VPCPeering{Status: tt.status}
			if got := peering.IsReady(); got != tt.wantReady {
				t.Fatalf("IsReady() = %t, want %t", got, tt.wantReady)
			}
			if got := peering.IsInProgress(); got != tt.wantInProgress {
				t.Fatalf("IsInProgress() = %t, want %t", got, tt.wantInProgress)
			}
			if got := peering.IsTerminalFailure(); got != tt.wantTerminalErr {
				t.Fatalf("IsTerminalFailure() = %t, want %t", got, tt.wantTerminalErr)
			}
		})
	}
}

func TestModuleExportsFunctions(t *testing.T) {
	module, err := NewModule(&ModuleConfig{
		Org:          "test",
		SSATokenURL:  "https://token.example.com/token",
		ClientID:     "client-id",
		ClientSecret: "client-secret",
		DataHalls: []DataHallConfig{{
			Cluster:     "dh1",
			RESTBaseURL: "https://nico.example.com",
			SiteID:      "site-1",
		}},
	}, worker.NewMockWorker())
	if err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := module.Close(); err != nil {
			t.Errorf("Close returned error: %v", err)
		}
	})

	dict := module.ToStarDict()
	for _, name := range []string{
		"INSTANCE_STATUS_READY",
		"create_repair_instance",
		"set_repair_outcome_labels",
		"release_repair_instance",
		"get_instance",
		"list_instances",
		"get_subnet",
		"get_vpc",
		"create_vpc",
		"ensure_tenant_operations_vpc",
		"ensure_dynamic_breakfix_peering",
		"resolve_machine_network_context",
		"resolve_breakfix_network_context",
		"list_vpcs",
		"create_vpc_peering",
		"list_vpc_peerings",
		"get_vpc_peering",
		"delete_vpc_peering",
		"ensure_vpc_peering",
	} {
		if _, ok := dict[name]; !ok {
			t.Errorf("ToStarDict missing %q", name)
		}
	}
	if module.createScreeningOSActFn == nil {
		t.Fatal("create_screening_operating_system activity function was not registered")
	}
	if module.listScreeningOSActFn == nil {
		t.Fatal("the reconciler's list_operating_systems stub was not built")
	}
	if module.fetchScreeningManifestActFn == nil {
		t.Fatal("fetch_screening_image_manifest activity function was not registered")
	}
	if _, exposed := dict["fetch_screening_image_manifest"]; exposed {
		t.Fatal("fetch_screening_image_manifest must not be a Starlark binding; the reconciler is its only caller")
	}
	if client := module.activities.manifestClient; client == nil || client.Timeout != defaultScreeningManifestTimeout || client.CheckRedirect == nil {
		t.Fatalf("manifest client = %+v, want the one newScreeningManifestClient builds, with the timeout and the redirect rule", client)
	}
	if _, exposed := dict["create_screening_operating_system"]; exposed {
		t.Fatal("create_screening_operating_system must not be a Starlark binding; the module registers the image itself")
	}
	if module.createRepairInstanceActFn == nil || module.setRepairOutcomeLabelsActFn == nil ||
		module.releaseRepairInstanceActFn == nil || module.resolveMachineNetworkContextActFn == nil ||
		module.resolveBreakfixNetworkCtx == nil ||
		module.createVPCPeeringActFn == nil || module.deleteVPCPeeringActFn == nil ||
		module.ensureVPCPeeringActFn == nil {
		t.Fatal("network activity functions were not registered")
	}
}
