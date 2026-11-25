// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gcp

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/compute/apiv1/computepb"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/cspdiscovereddomainsstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

const (
	exampleTopologyProject             = "example-project"
	exampleTopologyZone                = "us-central1-a"
	exampleReservationProjectID        = "123456789012"
	exampleReservation                 = "example-reservation"
	exampleBlock                       = "example-reservation-block-0001"
	exampleSubblock                    = "example-reservation-block-0001-subblock-0001"
	exampleHostname                    = "example-host-01"
	exampleInstanceName                = "example-cluster-v1-example-host-01"
	exampleNodeUUID                    = "00000000-0000-4000-8000-000000000001"
	examplePhysicalHost                = "/example-group/example-rack/example-host" // oss-allow: private-surface fictitious public-shape fixture
	exampleGPUSerialOne                = "EXAMPLE-GPU-SERIAL-01"
	exampleGPUSerialTwo                = "EXAMPLE-GPU-SERIAL-02"
	exampleInstanceID           uint64 = 1000000000000000001
	exampleUnrelatedID          uint64 = 1000000000000000002

	exampleResourceID          = exampleReservation + "/" + exampleBlock + "/" + exampleSubblock
	exampleZoneURL             = "https://www.googleapis.com/compute/v1/projects/" + exampleTopologyProject + "/zones/" + exampleTopologyZone // oss-allow: private-surface fictitious public-shape fixture
	exampleInstanceSelfLink    = "projects/" + exampleTopologyProject + "/zones/" + exampleTopologyZone + "/instances/1000000000000000001"    // oss-allow: private-surface fictitious public-shape fixture
	exampleReservationAffinity = "projects/" + exampleReservationProjectID + "/reservations/" + exampleReservation + "/reservationBlocks/" + exampleBlock + "/reservationSubBlocks/" + exampleSubblock
)

func TestModuleConfigValidate(t *testing.T) {
	base := ModuleConfig{
		Project: "test-project",
		Zone:    "us-central1-a",
		EnableReservationSubBlockDiscoverySchedule: true,
		ReservationSubBlockDiscoveryInterval:       "15m",
	}

	for testName, tc := range map[string]struct {
		modify  func(*ModuleConfig)
		wantErr bool
	}{
		"valid config":     {},
		"missing interval": {modify: func(c *ModuleConfig) { c.ReservationSubBlockDiscoveryInterval = "" }, wantErr: true},
		"invalid interval": {modify: func(c *ModuleConfig) { c.ReservationSubBlockDiscoveryInterval = "not-a-duration" }, wantErr: true},
		"zero interval":    {modify: func(c *ModuleConfig) { c.ReservationSubBlockDiscoveryInterval = "0s" }, wantErr: true},
		"schedule disabled ignores missing interval": {
			modify: func(c *ModuleConfig) {
				c.EnableReservationSubBlockDiscoverySchedule = false
				c.ReservationSubBlockDiscoveryInterval = ""
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			cfg := base
			if tc.modify != nil {
				tc.modify(&cfg)
			}
			err := cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestModuleToStarDictExportsSupportedSurface(t *testing.T) {
	dict := (&Module{}).ToStarDict()
	wantExports := []string{
		"FAULTY_BEHAVIOR_BEHAVIOR_UNSPECIFIED",
		"FAULTY_BEHAVIOR_PERFORMANCE",
		"FAULTY_BEHAVIOR_SILENT_DATA_CORRUPTION",
		"FAULTY_BEHAVIOR_UNRECOVERABLE_GPU_ERROR",
		"SUBBLOCK_FAILURE_COMPONENT_NVLINK_SWITCH",
		"SUBBLOCK_FAULT_BEHAVIOR_SWITCH_FAILURE",
		"check_domain_infra_healthy",
		"check_instance_has_no_maintenance",
		"describe_instance",
		"describe_subblock",
		"get_instance_maintenance_event",
		"get_instances",
		"get_subblock_maintenance_event",
		"list_orphan_instances",
		"list_reservation_subblocks",
		"on_domain_maintenance_event",
		"on_maintenance_event",
		"perform_maintenance_on_domain",
		"perform_maintenance_on_instance",
		"repair_faulty_host",
		"repair_faulty_host_with_reasons",
		"report_faulty_subblock",
		"reset_instance",
		"start_instance",
		"wait_until_instance_running",
	}
	if len(dict) != len(wantExports) {
		t.Fatalf("ToStarDict() returned %d exports, want %d", len(dict), len(wantExports))
	}
	for _, name := range wantExports {
		if _, ok := dict[name]; !ok {
			t.Errorf("ToStarDict() is missing supported export %q", name)
		}
	}
	if !strings.Contains(dict["repair_faulty_host_with_reasons"].Doc(), "Example:") {
		t.Errorf("repair_faulty_host_with_reasons documentation is missing an example: %q", dict["repair_faulty_host_with_reasons"].Doc())
	}
	if _, ok := dict["get_subblocks_with_maintenance_events"]; ok {
		t.Error("ToStarDict() exposes temporary get_subblocks_with_maintenance_events helper")
	}
}

func TestParseFaultReasons(t *testing.T) {
	t.Parallel()
	reasons, err := parseFaultReasons([]map[string]string{
		{"behavior": "UNRECOVERABLE_GPU_ERROR", "description": "log_path:gs://bucket/first.log.gz"},
		{"behavior": "PERFORMANCE", "description": "log_path:gs://bucket/second.log.gz"},
	})
	if err != nil {
		t.Fatalf("parseFaultReasons() error = %v", err)
	}
	if len(reasons) != 2 {
		t.Fatalf("reason count = %d, want 2", len(reasons))
	}
	if reasons[0].Behavior != computepb.InstancesReportHostAsFaultyRequestFaultReason_UNRECOVERABLE_GPU_ERROR {
		t.Errorf("first behavior = %s", reasons[0].Behavior)
	}

	for _, test := range []struct {
		name    string
		reasons []map[string]string
	}{
		{name: "empty"},
		{name: "missing description", reasons: []map[string]string{{"behavior": "PERFORMANCE"}}},
		{name: "unknown behavior", reasons: []map[string]string{{"behavior": "UNKNOWN", "description": "details"}}},
		{name: "extra field", reasons: []map[string]string{{"behavior": "PERFORMANCE", "description": "details", "extra": "value"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := parseFaultReasons(test.reasons); err == nil {
				t.Fatal("parseFaultReasons() succeeded, want error")
			}
		})
	}
}

func TestParseStarFaultReasons(t *testing.T) {
	t.Parallel()
	reasons, err := parseStarFaultReasons([]any{
		map[string]any{"behavior": "PERFORMANCE", "description": "log_path:gs://test-bucket/report.log.gz"},
	})
	if err != nil {
		t.Fatalf("parseStarFaultReasons() error = %v", err)
	}
	if len(reasons) != 1 || reasons[0].Behavior != computepb.InstancesReportHostAsFaultyRequestFaultReason_PERFORMANCE {
		t.Fatalf("parsed reasons = %#v", reasons)
	}

	for _, test := range []struct {
		name    string
		reasons []any
	}{
		{name: "non dictionary", reasons: []any{"not-a-dictionary"}},
		{name: "non string value", reasons: []any{map[string]any{"behavior": 1, "description": "details"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := parseStarFaultReasons(test.reasons); err == nil {
				t.Fatal("parseStarFaultReasons() succeeded, want error")
			}
		})
	}
}

func TestRepairFaultyHostRequestIDRetrySemantics(t *testing.T) {
	t.Parallel()

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	var mu sync.Mutex
	var reportCalls []reportHostAsFaultyArgs

	env.RegisterActivityWithOptions(
		func(context.Context, describeInstanceArgs) (*describeInstanceResult, error) {
			return &describeInstanceResult{Instance: &computepb.Instance{Status: proto.String(computepb.Instance_RUNNING.String())}}, nil
		},
		activity.RegisterOptions{Name: "gcp/describe_instance"},
	)
	env.RegisterActivityWithOptions(
		func(_ context.Context, args reportHostAsFaultyArgs) (*reportHostAsFaultyResult, error) {
			mu.Lock()
			reportCalls = append(reportCalls, args)
			call := len(reportCalls)
			mu.Unlock()
			if call == 1 {
				return nil, errors.New("ambiguous transport failure")
			}
			return &reportHostAsFaultyResult{OperationName: fmt.Sprintf("operation-%d", call)}, nil
		},
		activity.RegisterOptions{Name: "gcp/report_host_as_faulty"},
	)
	operationChecks := 0
	env.RegisterActivityWithOptions(
		func(context.Context, checkOperationDoneArgs) (*checkOperationDoneResult, error) {
			operationChecks++
			if operationChecks == 1 {
				return nil, temporal.NewNonRetryableApplicationError("rate limited", "OPERATION_RATE_EXCEEDED", nil)
			}
			return &checkOperationDoneResult{}, nil
		},
		activity.RegisterOptions{Name: "gcp/check_operation_done"},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, checkInstanceHasStatusArgs) (*checkInstanceHasStatusResult, error) {
			return &checkInstanceHasStatusResult{}, nil
		},
		activity.RegisterOptions{Name: "gcp/check_instance_has_status"},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, checkInstanceRunningArgs) (*checkInstanceRunningResult, error) {
			return &checkInstanceRunningResult{}, nil
		},
		activity.RegisterOptions{Name: "gcp/check_instance_running"},
	)

	module := &Module{
		describeInstanceFn:       temporalutil.NewExecuteActivityFunc[describeInstanceArgs, describeInstanceResult]("gcp", "describe_instance", nil, temporalutil.DefaultFastTimeout),
		reportHostAsFaultyFn:     temporalutil.NewExecuteActivityFunc[reportHostAsFaultyArgs, reportHostAsFaultyResult]("gcp", "report_host_as_faulty", nil, temporalutil.DefaultFastTimeout),
		checkOperationDoneFn:     temporalutil.NewExecuteActivityFunc[checkOperationDoneArgs, checkOperationDoneResult]("gcp", "check_operation_done", nil, temporalutil.DefaultFastTimeout),
		checkInstanceHasStatusFn: temporalutil.NewExecuteActivityFunc[checkInstanceHasStatusArgs, checkInstanceHasStatusResult]("gcp", "check_instance_has_status", nil, temporalutil.DefaultFastTimeout),
		checkInstanceRunningFn:   temporalutil.NewExecuteActivityFunc[checkInstanceRunningArgs, checkInstanceRunningResult]("gcp", "check_instance_running", nil, temporalutil.DefaultFastTimeout),
	}
	var result *RepairFaultyHostResult
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		result, err = module.repairFaultyHost(ctx, slog.Default(), "test-instance", []reportHostAsFaultyReason{{
			Behavior:    computepb.InstancesReportHostAsFaultyRequestFaultReason_PERFORMANCE,
			Description: "log_path:gs://test-bucket/report.log.gz",
		}}, "test-zone", false, false)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("repairFaultyHost() error = %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reportCalls) != 3 {
		t.Fatalf("report activity calls = %d, want 3", len(reportCalls))
	}
	if reportCalls[0].RequestID == "" || reportCalls[0].RequestID != reportCalls[1].RequestID {
		t.Errorf("ambiguous retry request IDs = %q and %q, want the same nonempty UUID", reportCalls[0].RequestID, reportCalls[1].RequestID)
	}
	if reportCalls[2].RequestID == reportCalls[1].RequestID {
		t.Errorf("new repair attempt reused request ID %q", reportCalls[2].RequestID)
	}
	if result == nil || result.OperationName != "operation-3" || result.RequestID != reportCalls[2].RequestID || !result.Submitted {
		t.Errorf("repair result = %#v, want final submitted operation and request ID", result)
	}
}

func TestIsGcpSubBlockAvailable(t *testing.T) {
	for testName, tc := range map[string]struct {
		sb   *ReservationSubBlockInfo
		want bool
	}{
		"zero count": {
			sb:   &ReservationSubBlockInfo{Count: 0, InUseCount: 0, HealthyHostCount: 4},
			want: false,
		},
		"in use": {
			sb:   &ReservationSubBlockInfo{Count: 8, InUseCount: 2, HealthyHostCount: 4},
			want: false,
		},
		"no healthy hosts": {
			sb:   &ReservationSubBlockInfo{Count: 8, InUseCount: 0, HealthyHostCount: 0},
			want: false,
		},
		"available": {
			sb:   &ReservationSubBlockInfo{Count: 8, InUseCount: 0, HealthyHostCount: 8},
			want: true,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			if got := isGcpSubBlockAvailable(tc.sb); got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGcpSubBlockToDiscoveredDomain(t *testing.T) {
	for testName, tc := range map[string]struct {
		sb       *ReservationSubBlockInfo
		validate func(*testing.T, *cspdiscovereddomainsstore.CSPDiscoveredDomain)
	}{
		"healthy sub-block maps to healthy domain": {
			sb: &ReservationSubBlockInfo{
				Name:             "subblock-0001",
				Reservation:      "res-1",
				Block:            "block-0001",
				Count:            8,
				InUseCount:       2,
				HealthyHostCount: 8,
				HealthStatus:     "HEALTHY",
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HealthStatus != cspdiscovereddomainsstore.DomainHealthStatusHealthy {
					t.Errorf("HealthStatus = %q, want HEALTHY", d.HealthStatus)
				}
				if d.HostCount != 8 {
					t.Errorf("HostCount = %d, want 8", d.HostCount)
				}
				if d.InUseCount != 2 {
					t.Errorf("InUseCount = %d, want 2", d.InUseCount)
				}
				if d.ResourceID != "res-1/block-0001/subblock-0001" {
					t.Errorf("ResourceID = %q, want res-1/block-0001/subblock-0001", d.ResourceID)
				}
				if d.Provider != cspdiscovereddomainsstore.ProviderGCP {
					t.Errorf("Provider = %q, want gcp", d.Provider)
				}
			},
		},
		"non-HEALTHY status maps to unhealthy domain": {
			sb: &ReservationSubBlockInfo{
				Name:         "subblock-0002",
				HealthStatus: "DEGRADED",
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HealthStatus != cspdiscovereddomainsstore.DomainHealthStatusUnhealthy {
					t.Errorf("HealthStatus = %q, want UNHEALTHY", d.HealthStatus)
				}
			},
		},
		"host count excludes degraded hosts": {
			sb: &ReservationSubBlockInfo{
				Name:              "subblock-degraded",
				Reservation:       "res-3",
				Block:             "block-0003",
				Count:             8,
				InUseCount:        2,
				HealthyHostCount:  5,
				DegradedHostCount: 3,
				HealthStatus:      "DEGRADED",
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HostCount != 5 {
					t.Errorf("HostCount = %d, want 5 (healthy hosts only)", d.HostCount)
				}
				if d.InUseCount != 2 {
					t.Errorf("InUseCount = %d, want 2 (occupancy ignores health)", d.InUseCount)
				}
			},
		},
		// GCP omits health_info for some sub-blocks, which flattens to a zero healthy
		// count. Report zero rather than the total: an unverified host is not capacity.
		"sub-block with no reported health has no healthy hosts": {
			sb: &ReservationSubBlockInfo{
				Name:        "subblock-no-health",
				Reservation: "res-4",
				Block:       "block-0004",
				Count:       8,
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HostCount != 0 {
					t.Errorf("HostCount = %d, want 0", d.HostCount)
				}
			},
		},
		"metadata fields are populated": {
			sb: &ReservationSubBlockInfo{
				Name:             "subblock-0003",
				Reservation:      "res-2",
				Block:            "block-0002",
				HealthyHostCount: 6,
				HealthStatus:     "HEALTHY",
				SchedulingType:   "GROUP_MAINTENANCE",
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.Metadata["reservation"] != "res-2" {
					t.Errorf("metadata[reservation] = %v, want res-2", d.Metadata["reservation"])
				}
				if d.Metadata["block"] != "block-0002" {
					t.Errorf("metadata[block] = %v, want block-0002", d.Metadata["block"])
				}
				if d.Metadata["subblock"] != "subblock-0003" {
					t.Errorf("metadata[subblock] = %v, want subblock-0003", d.Metadata["subblock"])
				}
				if d.Metadata["healthy_host_count"] != int32(6) {
					t.Errorf("metadata[healthy_host_count] = %v, want 6", d.Metadata["healthy_host_count"])
				}
				if d.Metadata["scheduling_type"] != "GROUP_MAINTENANCE" {
					t.Errorf("metadata[scheduling_type] = %v, want GROUP_MAINTENANCE", d.Metadata["scheduling_type"])
				}
			},
		},
		"nil returns nil": {
			sb: nil,
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d != nil {
					t.Errorf("expected nil, got %+v", d)
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			tc.validate(t, gcpSubBlockToDiscoveredDomain(tc.sb))
		})
	}
}

type testGCPBCMInventoryProvider struct {
	nodes      []bcm.NodeWithCloudSettings
	nodesErr   error
	sysInfo    []bcm.SysInfoCollector
	sysInfoErr error
}

// FetchNodesWithCloudSettings returns test BCM cloud settings for topology joins.
func (p testGCPBCMInventoryProvider) FetchNodesWithCloudSettings(context.Context) ([]bcm.NodeWithCloudSettings, error) {
	return p.nodes, p.nodesErr
}

// FetchSysInfo returns test BCM sysinfo for topology GPU serial enrichment.
func (p testGCPBCMInventoryProvider) FetchSysInfo(context.Context, []string) ([]bcm.SysInfoCollector, error) {
	return p.sysInfo, p.sysInfoErr
}

type failingGCPKnowledgeGraph struct {
	err          error
	insertCalled bool
}

func (g *failingGCPKnowledgeGraph) Insert(context.Context, []*knowledge.Fact, ...knowledge.InsertOption) (*knowledge.InsertStats, error) {
	g.insertCalled = true
	return nil, g.err
}

func (g *failingGCPKnowledgeGraph) Query(context.Context, *knowledge.Query, ...knowledge.QueryOption) (iter.Seq2[*knowledge.Fact, error], *knowledge.QueryStats, error) {
	return func(func(*knowledge.Fact, error) bool) {}, &knowledge.QueryStats{}, nil
}

func (g *failingGCPKnowledgeGraph) QueryLinkedHistory(context.Context, string, string, []string, ...knowledge.QueryLinkedHistoryOption) ([]*knowledge.LinkedPeriod, *knowledge.QueryStats, error) {
	return nil, &knowledge.QueryStats{}, nil
}

// queryGCPKnowledgeFacts reads topology facts from the test knowledge graph.
func queryGCPKnowledgeFacts(t *testing.T, ctx context.Context, kg knowledge.Graph, q *knowledge.Query) []*knowledge.Fact {
	t.Helper()
	seq, _, err := kg.Query(ctx, q)
	if err != nil {
		t.Fatalf("querying knowledge graph: %v", err)
	}
	var facts []*knowledge.Fact
	for fact, err := range seq {
		if err != nil {
			t.Fatalf("iterating knowledge graph query: %v", err)
		}
		facts = append(facts, fact)
	}
	return facts
}

// assertGCPKnowledgeProperty verifies a topology property exists on the fact.
func assertGCPKnowledgeProperty(t *testing.T, props []knowledge.Property, propType, value string) {
	t.Helper()
	for _, prop := range props {
		if prop.Type == propType && prop.Value == value {
			return
		}
	}
	t.Fatalf("expected property %s:%s in %#v", propType, value, props)
}

// TestUpsertGcpCSPDiscoveredDomainsInsertsTopology verifies the domain upsert
// activity also writes hostname-keyed GCP topology facts.
func TestUpsertGcpCSPDiscoveredDomainsInsertsTopology(t *testing.T) {
	domains := []*cspdiscovereddomainsstore.CSPDiscoveredDomain{{
		Provider:     cspdiscovereddomainsstore.ProviderGCP,
		ResourceID:   exampleResourceID,
		HostCount:    1,
		HealthStatus: cspdiscovereddomainsstore.DomainHealthStatusHealthy,
	}}
	pageTokens := []string{}
	kg := knowledge.New(dbtest.NewMaestroTestDB(t))
	activities := &gcpCSPDiscoveryActivities{
		store: cspdiscovereddomainsstore.NewMockCSPDiscoveredDomainsStore(),
		kg:    kg,
		bcmInventoryProvider: testGCPBCMInventoryProvider{
			nodes: []bcm.NodeWithCloudSettings{{
				Node: bcm.Node{Hostname: exampleHostname, UUID: exampleNodeUUID},
				CloudSettings: &bcm.CloudSettings{
					InstanceID: exampleInstanceSelfLink,
				},
			}},
			sysInfo: []bcm.SysInfoCollector{{
				UUID:      exampleNodeUUID,
				VendorTag: "EXAMPLE-VENDOR-TAG",
				GPUs: []bcm.GPU{
					{SerialNumber: exampleGPUSerialOne},
					{SerialNumber: exampleGPUSerialTwo},
				},
			}},
		},
		listInstancesPage: func(_ context.Context, args listInstancesPageArgs) (*listInstancesPageResult, error) {
			pageTokens = append(pageTokens, args.PageToken)
			if args.PageToken == "" {
				return &listInstancesPageResult{
					Instances: []*Instance{{
						ID:   exampleUnrelatedID,
						Name: "unrelated-instance",
						Zone: exampleZoneURL,
					}},
					NextPageToken: "next",
				}, nil
			}
			if args.PageToken != "next" {
				t.Fatalf("unexpected page token %q", args.PageToken)
			}
			return &listInstancesPageResult{Instances: []*Instance{{
				ID:                  exampleInstanceID,
				Name:                exampleInstanceName,
				Zone:                exampleZoneURL,
				PhysicalHost:        examplePhysicalHost,
				ReservationProject:  exampleReservationProjectID,
				Reservation:         exampleReservation,
				Block:               exampleBlock,
				Subblock:            exampleSubblock,
				ReservationAffinity: exampleReservationAffinity,
			}}}, nil
		},
	}

	if _, err := activities.upsertGcpCSPDiscoveredDomains(context.Background(), upsertGcpCSPDiscoveredDomainsArgs{
		Provider: cspdiscovereddomainsstore.ProviderGCP,
		Domains:  domains,
	}); err != nil {
		t.Fatalf("upsert failed: %v", err)
	}
	if len(pageTokens) != 2 || pageTokens[0] != "" || pageTokens[1] != "next" {
		t.Fatalf("page tokens = %#v, want first page then next page", pageTokens)
	}
	facts := queryGCPKnowledgeFacts(t, t.Context(), kg, &knowledge.Query{
		System:     knowledge.TopologySystemName,
		SystemKeys: []string{exampleHostname},
	})
	if len(facts) != 1 {
		t.Fatalf("expected 1 inserted topology fact, got %d: %#v", len(facts), facts)
	}
	fact := facts[0]
	if fact.System != knowledge.TopologySystemName || fact.SystemKey != exampleHostname {
		t.Fatalf("unexpected topology fact key: %#v", fact)
	}
	assertGCPKnowledgeProperty(t, fact.Properties, "hostname", exampleHostname)
	assertGCPKnowledgeProperty(t, fact.Properties, "csp", "gcp")
	assertGCPKnowledgeProperty(t, fact.Properties, "zone", exampleZoneURL)
	assertGCPKnowledgeProperty(t, fact.Properties, "tenant_id", exampleReservationProjectID)
	assertGCPKnowledgeProperty(t, fact.Properties, "capacity_reservation_id", exampleReservation)
	assertGCPKnowledgeProperty(t, fact.Properties, "capacity_block_id", exampleBlock)
	assertGCPKnowledgeProperty(t, fact.Properties, "capacity_subblock_id", exampleSubblock)
	assertGCPKnowledgeProperty(t, fact.Properties, "host_id", examplePhysicalHost)
	assertGCPKnowledgeProperty(t, fact.Properties, "instance_id", "1000000000000000001")
	assertGCPKnowledgeProperty(t, fact.Properties, "instance_name", exampleInstanceName)
	assertGCPKnowledgeProperty(t, fact.Properties, "bcm_instance_id", exampleInstanceSelfLink)
	assertGCPKnowledgeProperty(t, fact.Properties, "bcm_serial", exampleGPUSerialOne)
	assertGCPKnowledgeProperty(t, fact.Properties, "bcm_serial", exampleGPUSerialTwo)
}

// TestUpsertGcpCSPDiscoveredDomainsIgnoresTopologyFailures verifies topology
// capture stays best-effort and cannot break GCP discovered-domain persistence.
func TestUpsertGcpCSPDiscoveredDomainsIgnoresTopologyFailures(t *testing.T) {
	domains := []*cspdiscovereddomainsstore.CSPDiscoveredDomain{{
		Provider:     cspdiscovereddomainsstore.ProviderGCP,
		ResourceID:   "reservation/block/subblock",
		HostCount:    1,
		HealthStatus: cspdiscovereddomainsstore.DomainHealthStatusHealthy,
	}}

	for testName, tc := range map[string]struct {
		configure func(*testing.T, *cspdiscovereddomainsstore.MockCSPDiscoveredDomainsStore) (*gcpCSPDiscoveryActivities, func(*testing.T))
	}{
		"topology build failure": {
			configure: func(t *testing.T, store *cspdiscovereddomainsstore.MockCSPDiscoveredDomainsStore) (*gcpCSPDiscoveryActivities, func(*testing.T)) {
				t.Helper()
				kg := &failingGCPKnowledgeGraph{err: errTestSentinel}
				return &gcpCSPDiscoveryActivities{
					store:                store,
					kg:                   kg,
					bcmInventoryProvider: testGCPBCMInventoryProvider{nodesErr: errTestSentinel},
					listInstancesPage: func(context.Context, listInstancesPageArgs) (*listInstancesPageResult, error) {
						return &listInstancesPageResult{}, nil
					},
				}, func(t *testing.T) {
					t.Helper()
					if kg.insertCalled {
						t.Fatalf("topology insert should not run after topology build fails")
					}
				}
			},
		},
		"topology insert failure": {
			configure: func(t *testing.T, store *cspdiscovereddomainsstore.MockCSPDiscoveredDomainsStore) (*gcpCSPDiscoveryActivities, func(*testing.T)) {
				t.Helper()
				kg := &failingGCPKnowledgeGraph{err: errTestSentinel}
				return &gcpCSPDiscoveryActivities{
					store: store,
					kg:    kg,
					bcmInventoryProvider: testGCPBCMInventoryProvider{
						nodes: []bcm.NodeWithCloudSettings{{
							Node: bcm.Node{Hostname: exampleHostname, UUID: exampleNodeUUID},
							CloudSettings: &bcm.CloudSettings{
								InstanceID: exampleInstanceSelfLink,
							},
						}},
					},
					listInstancesPage: func(context.Context, listInstancesPageArgs) (*listInstancesPageResult, error) {
						return &listInstancesPageResult{Instances: []*Instance{{
							ID:   exampleInstanceID,
							Name: exampleInstanceName,
							Zone: exampleZoneURL,
						}}}, nil
					},
				}, func(t *testing.T) {
					t.Helper()
					if !kg.insertCalled {
						t.Fatalf("expected topology insert to run before the injected insert failure")
					}
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			store := cspdiscovereddomainsstore.NewMockCSPDiscoveredDomainsStore()
			activities, validate := tc.configure(t, store)

			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			env.RegisterActivity(activities.upsertGcpCSPDiscoveredDomains)
			value, err := env.ExecuteActivity(activities.upsertGcpCSPDiscoveredDomains, upsertGcpCSPDiscoveredDomainsArgs{
				Provider: cspdiscovereddomainsstore.ProviderGCP,
				Domains:  domains,
			})
			if err != nil {
				t.Fatalf("upsert should ignore topology failure, got %v", err)
			}
			var result struct{}
			if getErr := value.Get(&result); getErr != nil {
				t.Fatalf("getting activity result: %v", getErr)
			}
			activeDomains, err := store.GetActiveCSPDiscoveredDomains(context.Background(), cspdiscovereddomainsstore.ProviderGCP, cspdiscovereddomainsstore.ActiveDomainFilter{})
			if err != nil {
				t.Fatalf("getting active domains: %v", err)
			}
			if len(activeDomains) != 1 || activeDomains[0].ResourceID != "reservation/block/subblock" {
				t.Fatalf("domain upsert did not persist through topology failure: %#v", activeDomains)
			}
			validate(t)
		})
	}
}

var errTestSentinel = errors.New("injected test error")

func TestDiscoverGcpReservationSubBlocks(t *testing.T) {
	for testName, tc := range map[string]struct {
		fakeReservations []*fakeReservation
		insertErr        error
		upsertErr        error
		wantErr          bool
		validate         func(*testing.T, *cspdiscovereddomainsstore.MockCSPDiscoveredDomainsStore)
	}{
		"snapshot counts available and in-use correctly": {
			fakeReservations: []*fakeReservation{
				{
					name: "res-1",
					blocks: []*fakeBlock{
						{
							name: "block-1",
							subBlocks: []*fakeSubBlock{
								// available: count>0, in_use=0, healthy_host_count>0
								{name: "sb-available", count: 8, inUse: 0, healthyHostCount: 8, healthStatus: computepb.ReservationSubBlockHealthInfo_HEALTHY.String()},
								// in-use: in_use > 0
								{name: "sb-in-use", count: 8, inUse: 4, healthyHostCount: 8, healthStatus: computepb.ReservationSubBlockHealthInfo_HEALTHY.String()},
								// neither (no healthy hosts)
								{name: "sb-degraded", count: 8, inUse: 0, healthyHostCount: 0, healthStatus: "DEGRADED"},
							},
						},
					},
				},
			},
			validate: func(t *testing.T, store *cspdiscovereddomainsstore.MockCSPDiscoveredDomainsStore) {
				snap, err := store.GetLatestCSPDiscoveredDomainSnapshot(context.Background(), cspdiscovereddomainsstore.ProviderGCP)
				if err != nil {
					t.Fatalf("getting snapshot: %v", err)
				}
				if snap.TotalDomains != 3 {
					t.Errorf("TotalDomains = %d, want 3", snap.TotalDomains)
				}
				if snap.AvailableDomains != 1 {
					t.Errorf("AvailableDomains = %d, want 1", snap.AvailableDomains)
				}
				if snap.InUseDomains != 1 {
					t.Errorf("InUseDomains = %d, want 1", snap.InUseDomains)
				}
				if snap.AccountID != "test-project" {
					t.Errorf("AccountID = %q, want test-project", snap.AccountID)
				}
				domains, err := store.GetActiveCSPDiscoveredDomains(context.Background(), cspdiscovereddomainsstore.ProviderGCP, cspdiscovereddomainsstore.ActiveDomainFilter{})
				if err != nil {
					t.Fatalf("getting domains: %v", err)
				}
				if len(domains) != 3 {
					t.Errorf("upserted %d domains, want 3 (all sub-blocks)", len(domains))
				}
			},
		},
		"empty sub-blocks tombstones existing domains": {
			fakeReservations: nil,
			validate: func(t *testing.T, store *cspdiscovereddomainsstore.MockCSPDiscoveredDomainsStore) {
				snap, err := store.GetLatestCSPDiscoveredDomainSnapshot(context.Background(), cspdiscovereddomainsstore.ProviderGCP)
				if err != nil {
					t.Fatalf("getting snapshot: %v", err)
				}
				if snap.TotalDomains != 0 {
					t.Errorf("TotalDomains = %d, want 0", snap.TotalDomains)
				}
				domains, err := store.GetActiveCSPDiscoveredDomains(context.Background(), cspdiscovereddomainsstore.ProviderGCP, cspdiscovereddomainsstore.ActiveDomainFilter{})
				if err != nil {
					t.Fatalf("getting domains: %v", err)
				}
				if len(domains) != 0 {
					t.Errorf("expected 0 active domains after empty upsert, got %d", len(domains))
				}
			},
		},
		"insert error propagates": {
			fakeReservations: nil,
			insertErr:        errTestSentinel,
			wantErr:          true,
		},
		"upsert error propagates": {
			fakeReservations: nil,
			upsertErr:        errTestSentinel,
			wantErr:          true,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			mockStore := cspdiscovereddomainsstore.NewMockCSPDiscoveredDomainsStore()
			err := runGCPReservationSubBlockDiscovery(t, gcpReservationSubBlockDiscoveryTestRun{
				reservationProject: "test-project",
				fakeReservations:   tc.fakeReservations,
				store:              mockStore,
				insertErr:          tc.insertErr,
				upsertErr:          tc.upsertErr,
			})
			if (err != nil) != tc.wantErr {
				t.Errorf("wantErr=%v, got err=%v", tc.wantErr, err)
			}
			if !tc.wantErr && tc.validate != nil {
				tc.validate(t, mockStore)
			}
		})
	}
}

type fakeReservation struct {
	name   string
	blocks []*fakeBlock
}

type fakeBlock struct {
	name      string
	subBlocks []*fakeSubBlock
}

type fakeSubBlock struct {
	name             string
	count            int32
	inUse            int32
	healthyHostCount int32
	healthStatus     string
}

type builtFakeReservationsData struct {
	reservations []*computepb.Reservation
	blocks       map[string][]*computepb.ReservationBlock
	subBlocks    map[string][]*computepb.ReservationSubBlock
}

func buildFakeReservationsData(fakes []*fakeReservation) *builtFakeReservationsData {
	out := &builtFakeReservationsData{
		blocks:    make(map[string][]*computepb.ReservationBlock),
		subBlocks: make(map[string][]*computepb.ReservationSubBlock),
	}
	for _, r := range fakes {
		out.reservations = append(out.reservations, &computepb.Reservation{Name: proto.String(r.name)})
		for _, b := range r.blocks {
			out.blocks[r.name] = append(out.blocks[r.name], &computepb.ReservationBlock{Name: proto.String(b.name)})
			key := r.name + "/" + b.name
			for _, sb := range b.subBlocks {
				out.subBlocks[key] = append(out.subBlocks[key], &computepb.ReservationSubBlock{
					Name:       proto.String(sb.name),
					Count:      proto.Int32(sb.count),
					InUseCount: proto.Int32(sb.inUse),
					HealthInfo: &computepb.ReservationSubBlockHealthInfo{
						HealthyHostCount: proto.Int32(sb.healthyHostCount),
						HealthStatus:     proto.String(sb.healthStatus),
					},
				})
			}
		}
	}
	return out
}
