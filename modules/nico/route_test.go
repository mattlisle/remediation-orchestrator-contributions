// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

// routeFake is one configured NICo REST connection, counting every request
// it receives. The routing contract is about which connection is touched, so
// the fakes answer every path an activity under test can reach with a plausible
// success, or with 404 when notFound is set.
type routeFake struct {
	rest     *client
	requests atomic.Int32
	notFound bool
	// lastVPCCreate captures the body of POST nico/vpc for the site_id
	// forwarding witness.
	lastVPCCreate atomic.Pointer[VPCCreateRequest]
	// lastSiteID captures the siteId NICo received, from the query or the
	// JSON body, so tests can prove the caller's site was forwarded verbatim.
	lastSiteID atomic.Pointer[string]
}

func (f *routeFake) site() string {
	if s := f.lastSiteID.Load(); s != nil {
		return *s
	}
	return ""
}

func (f *routeFake) count() int32 { return f.requests.Load() }

func newRouteFake(t *testing.T, siteID string) *routeFake {
	t.Helper()
	f := &routeFake{}
	f.rest = restClient(t, func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		path := strings.TrimPrefix(r.URL.Path, "/v2/org/test/nico/")
		if site := r.URL.Query().Get("siteId"); site != "" {
			f.lastSiteID.Store(&site)
		} else if r.Method != http.MethodGet && r.Body != nil {
			var body map[string]any
			raw, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
			if json.Unmarshal(raw, &body) == nil {
				if site, ok := body["siteId"].(string); ok && site != "" {
					f.lastSiteID.Store(&site)
				}
			}
		}
		if f.notFound {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"message":"not found"}`)
			return
		}
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(path, "machine/") && strings.HasSuffix(path, "/health-report"):
			writeJSON(t, w, []*MachineHealthReport{})
		case r.Method == http.MethodGet && strings.HasPrefix(path, "machine/") && strings.HasSuffix(path, "/status-history"):
			writeJSON(t, w, []*StatusEntry{})
		case r.Method == http.MethodGet && strings.HasPrefix(path, "machine/"):
			writeJSON(t, w, &Machine{ID: strings.TrimPrefix(path, "machine/"), SiteID: siteID})
		case r.Method == http.MethodGet && path == "machine":
			writeJSON(t, w, []*Machine{{ID: "machine-" + siteID, SiteID: siteID}})
		case r.Method == http.MethodPatch && strings.HasPrefix(path, "machine/") && (strings.HasSuffix(path, "/power") || strings.HasSuffix(path, "/bmc/reset")):
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodPatch && strings.HasPrefix(path, "machine/"):
			writeJSON(t, w, &Machine{ID: strings.TrimPrefix(path, "machine/"), SiteID: siteID})
		case r.Method == http.MethodPut && strings.HasSuffix(path, "/health-report"):
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && path == "instance":
			writeJSON(t, w, []*Instance{})
		case r.Method == http.MethodGet && strings.HasPrefix(path, "instance/"):
			writeJSON(t, w, &Instance{ID: strings.TrimPrefix(path, "instance/")})
		case r.Method == http.MethodDelete && strings.HasPrefix(path, "instance/"):
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodPost && path == "instance":
			w.WriteHeader(http.StatusCreated)
			writeJSON(t, w, &Instance{ID: "instance-1"})
		case r.Method == http.MethodGet && path == "vpc":
			writeJSON(t, w, []*VPC{})
		case r.Method == http.MethodGet && strings.HasPrefix(path, "vpc/"):
			writeJSON(t, w, &VPC{ID: strings.TrimPrefix(path, "vpc/"), SiteID: siteID, Status: "Ready"})
		case r.Method == http.MethodPost && path == "vpc":
			var request VPCCreateRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode vpc create: %v", err)
			}
			f.lastVPCCreate.Store(&request)
			w.WriteHeader(http.StatusCreated)
			writeJSON(t, w, &VPC{ID: request.ID, SiteID: request.SiteID, Status: "Pending"})
		case r.Method == http.MethodDelete && strings.HasPrefix(path, "vpc-peering/"):
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet && path == "rack":
			writeJSON(t, w, []*Rack{})
		case r.Method == http.MethodGet && strings.HasPrefix(path, "rack/"):
			writeJSON(t, w, &Rack{ID: strings.TrimPrefix(path, "rack/")})
		case r.Method == http.MethodPatch && strings.HasPrefix(path, "rack/") && strings.HasSuffix(path, "/firmware"):
			fmt.Fprint(w, `{"taskIds":["task-1"]}`)
		case r.Method == http.MethodGet && strings.HasPrefix(path, "tray/"):
			writeJSON(t, w, &Tray{ID: strings.TrimPrefix(path, "tray/")})
		case r.Method == http.MethodPatch && strings.HasPrefix(path, "tray/") && strings.HasSuffix(path, "/power"):
			fmt.Fprint(w, `{"taskIds":["task-1"]}`)
		case r.Method == http.MethodGet && strings.HasPrefix(path, "task/run/") && strings.HasSuffix(path, "/target"):
			writeJSON(t, w, []*TaskRunTarget{})
		case r.Method == http.MethodPost && path == "task/run":
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, `{"id":"run-1","status":"Pending"}`)
		case r.Method == http.MethodPost && strings.HasPrefix(path, "task/run/") && strings.HasSuffix(path, "/pause"):
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, `{"id":"run-1","status":"Paused"}`)
		case r.Method == http.MethodGet && strings.HasPrefix(path, "task/run/"):
			fmt.Fprintf(w, `{"id":%q,"status":"Completed"}`, strings.TrimPrefix(path, "task/run/"))
		case r.Method == http.MethodGet && strings.HasPrefix(path, "task/"):
			fmt.Fprintf(w, `{"id":%q,"status":"Succeeded"}`, strings.TrimPrefix(path, "task/"))
		default:
			t.Errorf("route fake: unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	})

	return f
}

// Site IDs are UUIDs because VPC creation validates them.
const (
	routeTestSiteDH1   = "0e2f6b3a-1c4d-4e5f-8a9b-0c1d2e3f4a5b"
	routeTestSiteDH2   = testTenantOperationsSiteID
	routeTestOtherSite = "9f8e7d6c-5b4a-4392-8170-6f5e4d3c2b1a"
)

// twoRouteActivities returns dh1 and dh2 as two configured connections.
// With sharedSite both serve the same site, the configuration a site-keyed
// router could not disambiguate.
func twoRouteActivities(t *testing.T, sharedSite bool) (*activities, *routeFake, *routeFake) {
	t.Helper()
	dh1Site := routeTestSiteDH1
	if sharedSite {
		dh1Site = routeTestSiteDH2
	}
	dh1 := newRouteFake(t, dh1Site)
	dh2 := newRouteFake(t, routeTestSiteDH2)
	a := &activities{halls: []dataHallEntry{
		{cluster: "dh1", siteID: dh1Site, client: dh1.rest},
		{cluster: "dh2", siteID: routeTestSiteDH2, client: dh2.rest},
	}}
	return a, dh1, dh2
}

// routedOperation is one representative activity. siteID is passed only to
// families whose NICo call carries a site.
type routedOperation struct {
	name string
	run  func(t *testing.T, a *activities, dataHall, siteID string) error
	// requests is how many requests the operation makes on its routed
	// connection when every call succeeds.
	requests int32
	// forwardsSite marks operations whose NICo request carries the caller's
	// site, so the fake must observe it verbatim.
	forwardsSite bool
	// softNotFound marks operations that report a 404 from the routed
	// connection as a Success:false result rather than an error.
	softNotFound bool
}

func routedOperations() []routedOperation {
	return []routedOperation{
		// machine REST
		{name: "list_machines", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.ListMachinesActivity, ListMachinesArgs{DataHall: dataHall, SiteID: siteID})
			return err
		}},
		{name: "get_machine", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.GetMachineActivity, GetMachineArgs{DataHall: dataHall, MachineID: "machine-1"})
			return err
		}},
		{name: "power", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.PowerActivity, AdminPowerArgs{DataHall: dataHall, MachineID: "machine-1", Action: "On"})
			return err
		}},
		{name: "bmc_reset", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.BmcResetRESTActivity, BmcResetArgs{DataHall: dataHall, MachineID: "machine-1"})
			return err
		}},
		{name: "set_maintenance", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.SetMaintenanceRESTActivity, SetMaintenanceArgs{DataHall: dataHall, MachineID: "machine-1", Enable: true, Message: "ticket-123"})
			return err
		}},
		{name: "health_override_add", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.HealthOverrideAddRESTActivity, HealthOverrideAddArgs{DataHall: dataHall, MachineID: "machine-1", Template: "host-update"})
			return err
		}},
		{name: "status_history", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.StatusHistoryActivity, StatusHistoryArgs{DataHall: dataHall, MachineID: "machine-1", Limit: 10})
			return err
		}},
		// health report
		{name: "machine_health_reports", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.MachineHealthReportsActivity, MachineHealthReportsArgs{DataHall: dataHall, MachineID: "machine-1"})
			return err
		}},
		// repair: read then create / patch / delete
		{name: "create_repair_instance", requests: 2, softNotFound: true, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.CreateRepairInstanceActivity, CreateRepairInstanceArgs{
				DataHall: dataHall, MachineID: "machine-1", TenantID: "tenant-1", VPCID: "vpc-1", OperatingSystemID: "os-1", SubnetID: "subnet-1",
			})
			return err
		}},
		{name: "set_repair_outcome_labels", requests: 2, softNotFound: true, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.SetRepairOutcomeLabelsActivity, SetRepairOutcomeLabelsArgs{DataHall: dataHall, MachineID: "machine-1", Labels: map[string]string{"outcome": "repaired"}})
			return err
		}},
		{name: "release_repair_instance", requests: 2, softNotFound: true, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.ReleaseRepairInstanceActivity, ReleaseRepairInstanceArgs{DataHall: dataHall, InstanceID: "instance-1"})
			return err
		}},
		// network: ID-keyed reads and site-scoped calls
		{name: "get_vpc", requests: 1, softNotFound: true, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.GetVPCActivity, GetVPCArgs{DataHall: dataHall, VPCID: "vpc-1"})
			return err
		}},
		{name: "create_vpc", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.CreateVPCActivity, CreateVPCArgs{DataHall: dataHall, Name: "vpc", SiteID: siteID})
			return err
		}},
		{name: "list_vpcs", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.ListVPCsActivity, ListVPCsArgs{DataHall: dataHall, SiteID: siteID})
			return err
		}},
		{name: "list_instances", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.listInstancesActivity, ListInstancesArgs{DataHall: dataHall})
			return err
		}},
		{name: "delete_vpc_peering", requests: 1, run: func(t *testing.T, a *activities, dataHall, _ string) error {
			_, err := executeTestActivity(t, a.DeleteVPCPeeringActivity, DeleteVPCPeeringArgs{DataHall: dataHall, PeeringID: "peering-1"})
			return err
		}},
		// rack: a query read and a JSON-body submission
		{name: "list_racks", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.ListRacksActivity, ListRacksArgs{DataHall: dataHall, SiteID: siteID})
			return err
		}},
		{name: "get_rack", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.GetRackActivity, GetRackArgs{DataHall: dataHall, RackID: "rack-1", SiteID: siteID})
			return err
		}},
		{name: "firmware_update_rack", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.FirmwareUpdateRackActivity, FirmwareUpdateRackArgs{DataHall: dataHall, RackID: "rack-1", SiteID: siteID, Version: "v1"})
			return err
		}},
		// tray
		{name: "get_tray", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.GetTrayActivity, GetTrayArgs{DataHall: dataHall, TrayID: "tray-1", SiteID: siteID})
			return err
		}},
		{name: "power_cycle_tray", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.PowerControlTrayActivity, PowerControlTrayArgs{DataHall: dataHall, TrayID: "tray-1", SiteID: siteID, State: PowerStateOff})
			return err
		}},
		// task and task run, including the waits that route through helpers
		{name: "get_task", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.GetTaskActivity, GetTaskArgs{DataHall: dataHall, TaskID: "task-1", SiteID: siteID})
			return err
		}},
		{name: "wait_for_task", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.WaitForTaskActivity, GetTaskArgs{DataHall: dataHall, TaskID: "task-1", SiteID: siteID})
			return err
		}},
		{name: "list_task_run_targets", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.ListTaskRunTargetsActivity, ListTaskRunTargetsArgs{DataHall: dataHall, RunID: "run-1", SiteID: siteID})
			return err
		}},
		{name: "create_task_run", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.CreateTaskRunActivity, CreateTaskRunArgs{
				DataHall: dataHall, Name: "run", SiteID: siteID, MaxConcurrentTargets: 1,
				Operation: &TaskRunOperation{Firmware: &FirmwareOperation{Version: "v1"}},
			})
			return err
		}},
		{name: "pause_task_run", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.PauseTaskRunActivity, TaskRunRefArgs{DataHall: dataHall, RunID: "run-1", SiteID: siteID})
			return err
		}},
		{name: "wait_for_task_run", requests: 1, forwardsSite: true, run: func(t *testing.T, a *activities, dataHall, siteID string) error {
			_, err := executeTestActivity(t, a.WaitForTaskRunActivity, WaitForTaskRunArgs{DataHall: dataHall, RunID: "run-1", SiteID: siteID})
			return err
		}},
	}
}

// A2/A3: an empty route is refused before any I/O; there is no default.
func TestRoutedActivitiesRefuseEmptyRouteWithoutIO(t *testing.T) {
	for _, op := range routedOperations() {
		t.Run(op.name, func(t *testing.T) {
			a, dh1, dh2 := twoRouteActivities(t, true)
			err := op.run(t, a, "", routeTestSiteDH2)
			if dh1.count() != 0 || dh2.count() != 0 {
				t.Fatalf("unrouted call performed I/O: requests dh1 = %d, dh2 = %d, want 0 and 0", dh1.count(), dh2.count())
			}
			assertNonRetryableNICoError(t, err, "data_hall is required; configured: dh1, dh2")
		})
	}
}

// A2: an unknown route is refused before any I/O.
func TestRoutedActivitiesRefuseUnknownRouteWithoutIO(t *testing.T) {
	for _, op := range routedOperations() {
		t.Run(op.name, func(t *testing.T) {
			a, dh1, dh2 := twoRouteActivities(t, false)
			err := op.run(t, a, "dh99", routeTestSiteDH2)
			assertNonRetryableNICoError(t, err, `unknown data hall "dh99" (configured: dh1, dh2)`)
			if dh1.count() != 0 || dh2.count() != 0 {
				t.Fatalf("requests dh1 = %d, dh2 = %d, want 0 and 0", dh1.count(), dh2.count())
			}
		})
	}
}

// A3/A4: a named route touches exactly that connection even when both
// connections serve the same site, and the caller's site reaches NICo
// verbatim even when it differs from the connection's configured site.
func TestRoutedActivitiesUseExactlyTheNamedConnection(t *testing.T) {
	for _, op := range routedOperations() {
		t.Run(op.name, func(t *testing.T) {
			a, dh1, dh2 := twoRouteActivities(t, true)
			siteID := routeTestSiteDH2
			if op.forwardsSite {
				siteID = routeTestOtherSite
			}
			if err := op.run(t, a, "dh2", siteID); err != nil {
				t.Fatalf("%s(data_hall=dh2) error = %v", op.name, err)
			}
			if dh1.count() != 0 || dh2.count() != op.requests {
				t.Fatalf("requests dh1 = %d, dh2 = %d, want 0 and %d", dh1.count(), dh2.count(), op.requests)
			}
			if op.forwardsSite && dh2.site() != routeTestOtherSite {
				t.Fatalf("dh2 received siteId %q, want the caller's %q rather than the configured %q", dh2.site(), routeTestOtherSite, routeTestSiteDH2)
			}
		})
	}
}

// A5: a 404 from the routed connection is final. No other connection is
// consulted, whether the operation reports it as an error or a soft result.
func TestRoutedActivitiesNeverProbeAnotherConnectionOnNotFound(t *testing.T) {
	skip := map[string]bool{"list_machines": true, "delete_vpc_peering": true}
	for _, op := range routedOperations() {
		if skip[op.name] {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			a, dh1, dh2 := twoRouteActivities(t, true)
			dh2.notFound = true
			err := op.run(t, a, "dh2", routeTestSiteDH2)
			if err == nil && !op.softNotFound {
				t.Fatalf("%s returned no error for a 404 on the routed connection", op.name)
			}
			if dh1.count() != 0 {
				t.Fatalf("dh1 requests = %d, want 0: the other connection must not be probed", dh1.count())
			}
			if dh2.count() == 0 {
				t.Fatal("dh2 requests = 0, want the routed connection to have been asked")
			}
		})
	}
}

// A4: the site is an argument, validated independently of the route, and an
// empty one fails before I/O.
func TestSiteScopedActivitiesRejectEmptySiteWithoutIO(t *testing.T) {
	for _, op := range routedOperations() {
		if !op.forwardsSite || op.name == "list_vpcs" || op.name == "list_machines" {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			a, dh1, dh2 := twoRouteActivities(t, false)
			err := op.run(t, a, "dh2", "")
			if dh1.count() != 0 || dh2.count() != 0 {
				t.Fatalf("requests dh1 = %d, dh2 = %d, want 0 and 0", dh1.count(), dh2.count())
			}
			if err == nil {
				t.Fatal("empty site accepted")
			}
		})
	}
}

// A4: the configured site of a connection is not a filter on requests; NICo
// is the authority on which sites a deployment serves.
func TestCreateVPCForwardsSiteIDVerbatimToNamedConnection(t *testing.T) {
	a, dh1, dh2 := twoRouteActivities(t, false)
	result, err := executeTestActivity(t, a.CreateVPCActivity, CreateVPCArgs{DataHall: "dh1", Name: "vpc", SiteID: routeTestOtherSite})
	if err != nil || !result.Success {
		t.Fatalf("result = %#v, error = %v", result, err)
	}
	request := dh1.lastVPCCreate.Load()
	if request == nil || request.SiteID != routeTestOtherSite {
		t.Fatalf("dh1 create request = %+v, want the caller's siteId", request)
	}
	if dh2.count() != 0 {
		t.Fatalf("dh2 requests = %d, want 0", dh2.count())
	}
}

// A3/A4: list_machines routes by data_hall only. The caller's site is an
// optional NICo filter forwarded verbatim; when omitted no siteId is sent,
// and the connection's configured site is never substituted.
func TestListMachinesForwardsOnlyTheCallerSite(t *testing.T) {
	a, dh1, dh2 := twoRouteActivities(t, true)

	result, err := executeTestActivity(t, a.ListMachinesActivity, ListMachinesArgs{DataHall: "dh2", SiteID: routeTestOtherSite})
	if err != nil || !result.Success || result.Cluster != "dh2" {
		t.Fatalf("result = %#v, error = %v", result, err)
	}
	if dh2.site() != routeTestOtherSite {
		t.Fatalf("dh2 received siteId %q, want the caller's %q rather than the configured %q", dh2.site(), routeTestOtherSite, routeTestSiteDH2)
	}

	dh2.lastSiteID.Store(nil)
	if _, err := executeTestActivity(t, a.ListMachinesActivity, ListMachinesArgs{DataHall: "dh2"}); err != nil {
		t.Fatalf("ListMachinesActivity without site: %v", err)
	}
	if dh2.site() != "" {
		t.Fatalf("dh2 received siteId %q for a call with no caller site, want none", dh2.site())
	}
	if dh1.count() != 0 || dh2.count() != 2 {
		t.Fatalf("requests dh1 = %d, dh2 = %d, want 0 and 2", dh1.count(), dh2.count())
	}
}

func TestDeleteVPCPeeringTreatsNotFoundOnRoutedConnectionAsDeleted(t *testing.T) {
	a, _, dh2 := twoRouteActivities(t, false)
	result, err := executeTestActivity(t, a.DeleteVPCPeeringActivity, DeleteVPCPeeringArgs{DataHall: "dh2", PeeringID: "gone"})
	if err != nil || !result.Success || result.Cluster != "dh2" {
		t.Fatalf("result = %#v, error = %v", result, err)
	}
	if dh2.count() != 1 {
		t.Fatalf("dh2 requests = %d, want 1", dh2.count())
	}
}

// A6: a REST-disabled (admin gRPC only) configuration is valid and leaves
// every entry without a REST client. REST-backed activities must report that
// as nico_client_unavailable after routing, not panic.
func TestRESTBackedActivitiesReportMissingRESTClientWithoutPanic(t *testing.T) {
	cfg := validConfig()
	cfg.DataHalls[0].RESTBaseURL = ""
	cfg.DataHalls[0].SiteID = routeTestSiteDH2
	cfg.DataHalls[0].AdminGRPCAddr = "localhost:1"
	cfg.DataHalls[0].AdminGRPCAuthority = "admin.example.com"
	cfg.DataHalls[0].AdminClientCertPath = "/run/admin/client.crt"
	cfg.DataHalls[0].AdminClientKeyPath = "/run/admin/client.key"
	cfg.DataHalls[0].AdminRootCAPath = "/run/admin/ca.pem"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v, want a valid REST-disabled configuration", err)
	}
	a, err := newActivities(&cfg)
	if err != nil {
		t.Fatalf("newActivities() error = %v", err)
	}
	if a.halls[0].client != nil {
		t.Fatal("newActivities() configured a REST client with NICo REST disabled")
	}
	for _, op := range routedOperations() {
		t.Run(op.name, func(t *testing.T) {
			err := op.run(t, a, "dh1", routeTestSiteDH2)
			var applicationError *temporal.ApplicationError
			if !errors.As(err, &applicationError) || !applicationError.NonRetryable() || applicationError.Type() != "nico_client_unavailable" {
				t.Fatalf("error = %v, want non-retryable nico_client_unavailable", err)
			}
		})
	}
}

// --- workflow side: bindings ---

// twoRouteConfig is a direct REST route and an Agent relay route with
// distinct names; the module built from it is what scripts bind against.
func twoRouteConfig() ModuleConfig {
	cfg := validConfig()
	cfg.AgentClientCertPath = "/run/agent/client.crt"
	cfg.AgentClientKeyPath = "/run/agent/client.key"
	cfg.AgentRootCAPath = "/run/agent/ca.pem"
	cfg.AdminGRPCAuthority = "admin.example.com"
	cfg.AdminClientCertPath = "/run/admin/client.crt"
	cfg.AdminClientKeyPath = "/run/admin/client.key"
	cfg.AdminRootCAPath = "/run/admin/ca.pem"
	cfg.DataHalls = []DataHallConfig{
		{Cluster: "dh-direct", RESTBaseURL: "http://localhost:18081", SiteID: routeTestSiteDH1, AdminGRPCAddr: "localhost:1"},
		{Cluster: "dh2-agent", SiteID: routeTestSiteDH2, AgentRESTURL: "https://agent.example.com", AgentGRPCAddr: "localhost:1", AgentTLSServerName: "agent.example.com"},
	}
	return cfg
}

func newRoutingModule(t *testing.T) *Module {
	t.Helper()
	cfg := twoRouteConfig()
	mod, err := NewModule(&cfg, workertest.NewRecordingWorker())
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	t.Cleanup(func() {
		if err := mod.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return mod
}

func runRoutingScript(t *testing.T, mod *Module, env *testsuite.TestWorkflowEnvironment, call string) error {
	t.Helper()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	script := "def main():\n    return " + call + "\n"
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		session, err := rt.LoadScript(&scriptrt.Script{Name: "routing.star", Contents: script}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return fmt.Errorf("load script: %w", err)
		}
		main, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		_, err = session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	return env.GetWorkflowError()
}

// nonRoutedBindings perform no NICo I/O and take no route.
var nonRoutedBindings = map[string]bool{
	"get_data_hall_contexts":    true,
	"firmware_operation":        true,
	"phase_policy_percentage":   true,
	"phase_policy_count":        true,
	"phase_policy_equal":        true,
	"failure_count_gate":        true,
	"failure_rate_gate":         true,
	"dpu_recovery_policy":       true,
	"dpu_preservation_contract": true,
}

// A1: every NICo-backed binding leads with a required data_hall that maps to
// the first argument after the workflow context.
func TestEveryNICoBindingLeadsWithRequiredDataHall(t *testing.T) {
	mod := newRoutingModule(t)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	functions := mod.ToStarDict().Functions()
	routed := 0
	for name, fn := range functions {
		params, err := fn.Params(rt)
		if err != nil {
			t.Fatalf("%s Params: %v", name, err)
		}
		if nonRoutedBindings[name] {
			for _, p := range params {
				if p.Name == "data_hall" {
					t.Fatalf("%s performs no NICo I/O but takes data_hall", name)
				}
			}
			continue
		}
		routed++
		if len(params) == 0 || params[0].Name != "data_hall" || params[0].Optional {
			t.Fatalf("%s params = %#v, want required data_hall first", name, params)
		}
		for i, p := range params[1:] {
			if p.Name == "data_hall" {
				t.Fatalf("%s repeats data_hall at position %d", name, i+1)
			}
		}
		closure := fn.ReflectType()
		if closure.NumIn() < 2 || closure.In(1).Kind() != reflect.String {
			t.Fatalf("%s closure = %s, want (workflow.Context, dataHall string, ...)", name, closure)
		}
	}
	if routed != 69 {
		t.Fatalf("routed bindings = %d, want 69", routed)
	}
}

// scheduledCall records one activity invocation the test environment
// dispatched: the strongest observable that a binding scheduled its NICo
// activity, and with which frozen Args.
type scheduledCall struct {
	dataHall, siteID string
}

type routedBinding struct {
	name string
	// call renders the Starlark call; dataHall nil means omit the positional.
	call     func(dataHall *string) string
	register func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall)
	// positional is the number of required positionals the binder enforces.
	positional int
	// site is the caller's site the binding must carry verbatim, if any.
	site string
}

const bindingCallerSite = "site-9"

func quoteRoute(dataHall *string) string {
	if dataHall == nil {
		return ""
	}
	return fmt.Sprintf("%q, ", *dataHall)
}

func routedBindings() []routedBinding {
	return []routedBinding{
		{
			name: "get_machine", positional: 2, call: func(d *string) string { return `nico.get_machine(` + quoteRoute(d) + `"machine-1")` },
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args GetMachineArgs) (*GetMachineResult, error) {
					*calls = append(*calls, scheduledCall{dataHall: args.DataHall})
					return &GetMachineResult{Success: true, Cluster: args.DataHall, Machine: &Machine{ID: args.MachineID}}, nil
				}, activity.RegisterOptions{Name: "nico/get_machine"})
			},
		},
		{
			name: "list_machines", positional: 1, site: bindingCallerSite, call: func(d *string) string {
				if d == nil {
					return `nico.list_machines(site_id="site-9")`
				}
				return fmt.Sprintf(`nico.list_machines(%q, site_id="site-9")`, *d)
			},
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args ListMachinesArgs) (*ListMachinesResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &ListMachinesResult{Success: true, Cluster: args.DataHall}, nil
				}, activity.RegisterOptions{Name: "nico/list_machines"})
			},
		},
		{
			name: "create_vpc", positional: 3, site: routeTestOtherSite, call: func(d *string) string {
				return fmt.Sprintf(`nico.create_vpc(%s"vpc", %q)`, quoteRoute(d), routeTestOtherSite)
			},
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args CreateVPCArgs) (*CreateVPCResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &CreateVPCResult{Success: true, Cluster: args.DataHall, VPC: &VPC{ID: "vpc-1"}}, nil
				}, activity.RegisterOptions{Name: "nico/create_vpc"})
			},
		},
		// ensure_tenant_operations_vpc is a composite: one activity that reads
		// then creates through a helper. The binding must freeze the route.
		{
			name: "ensure_tenant_operations_vpc", positional: 2, site: routeTestOtherSite, call: func(d *string) string {
				return fmt.Sprintf(`nico.ensure_tenant_operations_vpc(%s%q)`, quoteRoute(d), routeTestOtherSite)
			},
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args EnsureTenantOperationsVPCArgs) (*EnsureTenantOperationsVPCResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &EnsureTenantOperationsVPCResult{Success: true, Cluster: args.DataHall, VPC: &VPC{ID: "vpc-1"}}, nil
				}, activity.RegisterOptions{Name: "nico/ensure_tenant_operations_vpc"})
			},
		},
		{
			name: "list_racks", positional: 2, site: bindingCallerSite, call: func(d *string) string { return `nico.list_racks(` + quoteRoute(d) + `"site-9")` },
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args ListRacksArgs) (*ListRacksResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &ListRacksResult{Racks: []*Rack{}}, nil
				}, activity.RegisterOptions{Name: "nico/list_racks"})
			},
		},
		{
			name: "get_tray", positional: 3, site: bindingCallerSite, call: func(d *string) string { return `nico.get_tray(` + quoteRoute(d) + `"tray-1", "site-9")` },
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args GetTrayArgs) (*GetTrayResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &GetTrayResult{Tray: &Tray{ID: args.TrayID}}, nil
				}, activity.RegisterOptions{Name: "nico/get_tray"})
			},
		},
		{
			name: "get_task", positional: 3, site: bindingCallerSite, call: func(d *string) string { return `nico.get_task(` + quoteRoute(d) + `"task-1", "site-9")` },
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args GetTaskArgs) (*GetTaskResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &GetTaskResult{Task: &Task{ID: args.TaskID, Status: TaskStatusSucceeded}}, nil
				}, activity.RegisterOptions{Name: "nico/get_task"})
			},
		},
		// wait_for_task reaches NICo through the same GetTaskArgs; the frozen
		// route must survive the wait wrapper.
		{
			name: "wait_for_task", positional: 3, site: bindingCallerSite, call: func(d *string) string {
				return `nico.wait_for_task(` + quoteRoute(d) + `"task-1", "site-9", timeout="1m", poll_interval="1s")`
			},
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args GetTaskArgs) (*WaitForTaskResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &WaitForTaskResult{Task: &Task{ID: args.TaskID, Status: TaskStatusSucceeded}}, nil
				}, activity.RegisterOptions{Name: "nico/wait_for_task"})
			},
		},
		{
			name: "wait_for_tasks", positional: 3, site: bindingCallerSite, call: func(d *string) string {
				return `nico.wait_for_tasks(` + quoteRoute(d) + `["task-1"], "site-9", timeout="1m", poll_interval="1s")`
			},
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args GetTaskArgs) (*WaitForTaskResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &WaitForTaskResult{Task: &Task{ID: args.TaskID, Status: TaskStatusSucceeded}}, nil
				}, activity.RegisterOptions{Name: "nico/wait_for_task"})
			},
		},
		{
			name: "pause_task_run", positional: 3, site: bindingCallerSite, call: func(d *string) string { return `nico.pause_task_run(` + quoteRoute(d) + `"run-1", "site-9")` },
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args TaskRunRefArgs) (*PauseTaskRunResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &PauseTaskRunResult{TaskRun: &TaskRun{ID: args.RunID}}, nil
				}, activity.RegisterOptions{Name: "nico/pause_task_run"})
			},
		},
		{
			name: "wait_for_task_run", positional: 3, site: bindingCallerSite, call: func(d *string) string {
				return `nico.wait_for_task_run(` + quoteRoute(d) + `"run-1", "site-9", timeout="1m", poll_interval="1s")`
			},
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args WaitForTaskRunArgs) (*WaitForTaskRunResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &WaitForTaskRunResult{TaskRun: &TaskRun{ID: args.RunID, Status: TaskRunStatusCompleted}}, nil
				}, activity.RegisterOptions{Name: "nico/wait_for_task_run"})
			},
		},
		{
			name: "list_task_run_targets", positional: 3, site: bindingCallerSite, call: func(d *string) string {
				return `nico.list_task_run_targets(` + quoteRoute(d) + `"run-1", "site-9")`
			},
			register: func(env *testsuite.TestWorkflowEnvironment, calls *[]scheduledCall) {
				env.RegisterActivityWithOptions(func(_ context.Context, args ListTaskRunTargetsArgs) (*ListTaskRunTargetsResult, error) {
					*calls = append(*calls, scheduledCall{args.DataHall, args.SiteID})
					return &ListTaskRunTargetsResult{Targets: []*TaskRunTarget{}}, nil
				}, activity.RegisterOptions{Name: "nico/list_task_run_targets"})
			},
		},
	}
}

// A2: a missing route never reaches the Go closure; an empty or unknown
// route fails before any activity is scheduled.
func TestRoutedBindingsRejectBeforeScheduling(t *testing.T) {
	empty, unknown := "", "dh99"
	cases := []struct {
		name     string
		dataHall *string
		wantErr  func(b routedBinding) string
	}{
		{name: "missing positional", dataHall: nil, wantErr: func(b routedBinding) string {
			noun := "arguments"
			if b.positional == 1 {
				noun = "argument"
			}
			return fmt.Sprintf("expected %d required %s, got %d: missing required argument", b.positional, noun, b.positional-1)
		}},
		{name: "empty", dataHall: &empty, wantErr: func(routedBinding) string { return "data_hall is required; configured: dh-direct, dh2-agent" }},
		{name: "unknown", dataHall: &unknown, wantErr: func(routedBinding) string { return `unknown data hall "dh99" (configured: dh-direct, dh2-agent)` }},
	}
	for _, binding := range routedBindings() {
		for _, tt := range cases {
			t.Run(binding.name+" "+tt.name, func(t *testing.T) {
				mod := newRoutingModule(t)
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				var calls []scheduledCall
				binding.register(env, &calls)

				err := runRoutingScript(t, mod, env, binding.call(tt.dataHall))
				if len(calls) != 0 {
					t.Fatalf("activity scheduled %d time(s) with %+v, want none", len(calls), calls)
				}
				if want := tt.wantErr(binding); err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("error = %v, want %q", err, want)
				}
			})
		}
	}
}

// A2/A7: a known route schedules exactly one activity carrying the canonical
// name, and the caller's site reaches Args unchanged.
func TestRoutedBindingsScheduleOnceWithTheCanonicalRoute(t *testing.T) {
	for _, binding := range routedBindings() {
		for _, route := range []string{"dh-direct", "dh2-agent"} {
			t.Run(binding.name+" "+route, func(t *testing.T) {
				mod := newRoutingModule(t)
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				var calls []scheduledCall
				binding.register(env, &calls)

				if err := runRoutingScript(t, mod, env, binding.call(&route)); err != nil {
					t.Fatalf("script error = %v", err)
				}
				want := scheduledCall{dataHall: route, siteID: binding.site}
				if len(calls) != 1 || calls[0] != want {
					t.Fatalf("scheduled calls = %+v, want exactly one %+v", calls, want)
				}
			})
		}
	}
}

// A7: the waits propagate the route through their internal get helpers:
// only the named connection is polled.
func TestWaitActivitiesPropagateTheRouteToTheirHelpers(t *testing.T) {
	a, dh1, dh2 := twoRouteActivities(t, true)
	if _, err := executeTestActivity(t, a.WaitForTaskActivity, GetTaskArgs{DataHall: "dh2", TaskID: "task-1", SiteID: routeTestSiteDH2}); err != nil {
		t.Fatalf("WaitForTaskActivity error = %v", err)
	}
	if _, err := executeTestActivity(t, a.WaitForTaskRunActivity, WaitForTaskRunArgs{DataHall: "dh2", RunID: "run-1", SiteID: routeTestSiteDH2}); err != nil {
		t.Fatalf("WaitForTaskRunActivity error = %v", err)
	}
	if dh1.count() != 0 || dh2.count() != 2 {
		t.Fatalf("requests dh1 = %d, dh2 = %d, want 0 and 2", dh1.count(), dh2.count())
	}
}

// A8: the live break-fix script's call shapes in their final form. Three
// machine calls name the direct route and the list names the Agent route; a
// route-less call does not survive the binder.
func TestLiveScriptShapesBindAndRoute(t *testing.T) {
	mod := newRoutingModule(t)
	direct := newRouteFake(t, routeTestSiteDH1)
	agent := newRouteFake(t, routeTestSiteDH2)
	mod.activities.halls[0].client = direct.rest
	mod.activities.halls[1].client = agent.rest

	w := workertest.NewRecordingWorker()
	if _, err := NewModule(mod.config, w); err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	newEnv := func() *testsuite.TestWorkflowEnvironment {
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		for name := range w.Activities {
			// Register the fake-backed module's activities under the real names.
			switch name {
			case "nico/get_machine":
				env.RegisterActivityWithOptions(mod.activities.GetMachineActivity, activity.RegisterOptions{Name: name})
			case "nico/status_history":
				env.RegisterActivityWithOptions(mod.activities.StatusHistoryActivity, activity.RegisterOptions{Name: name})
			case "nico/bmc_reset":
				env.RegisterActivityWithOptions(mod.activities.BmcResetRESTActivity, activity.RegisterOptions{Name: name})
			case "nico/list_machines":
				env.RegisterActivityWithOptions(mod.activities.ListMachinesActivity, activity.RegisterOptions{Name: name})
			}
		}
		return env
	}

	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", mod)))
	const script = `
def main():
    m = nico.get_machine("dh-direct", "machine-1", maestro = {"use_result": True})
    h = nico.status_history("dh-direct", "machine-1", 10, maestro = {"use_result": True})
    b = nico.bmc_reset("dh-direct", "machine-1", maestro = {"use_result": True})
    r = nico.list_machines("dh2-agent", site_id = "caller-site")
    return [m.unwrap().success, h.unwrap().success, b.unwrap().success, r.count, r.machines[0].data_hall]
`
	var value string
	env := newEnv()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		session, err := rt.LoadScript(&scriptrt.Script{Name: "live_shapes.star", Contents: script}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return fmt.Errorf("load script: %w", err)
		}
		main, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		handle, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		if err != nil {
			return fmt.Errorf("execute main: %w", err)
		}
		value = fmt.Sprint(handle.Value())
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if want := "[true true true 1 dh2-agent]"; value != want {
		t.Fatalf("script result = %s, want %s", value, want)
	}
	// get_machine, status_history and bmc_reset over REST.
	if direct.count() != 3 {
		t.Fatalf("direct requests = %d, want 3", direct.count())
	}
	if agent.count() != 1 || agent.site() != "caller-site" {
		t.Fatalf("agent requests = %d with siteId %q, want 1 carrying the caller's site", agent.count(), agent.site())
	}
	if direct.site() != "" {
		t.Fatalf("direct route received siteId %q from machine calls that carry none", direct.site())
	}

	// The old bare aggregate is not a valid call any more.
	err := runRoutingScript(t, mod, newEnv(), "nico.list_machines()")
	if err == nil || !strings.Contains(err.Error(), `expected 1 required argument, got 0: missing required argument "data_hall"`) {
		t.Fatalf("bare list_machines error = %v, want binder rejection", err)
	}
	if agent.count() != 1 || direct.count() != 3 {
		t.Fatalf("bare list_machines performed I/O: direct = %d, agent = %d", direct.count(), agent.count())
	}
}

// A4: two exact routes to one site, one direct and one through the Agent
// relay, stay distinguishable by name all the way through NewModule.
func TestNewModuleDistinguishesTwoRoutesToOneSite(t *testing.T) {
	cfg := twoRouteConfig()
	cfg.DataHalls[0].SiteID = routeTestSiteDH2
	mod, err := NewModule(&cfg, workertest.NewRecordingWorker())
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := mod.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
	direct, err := mod.activities.routeEntry("dh-direct")
	if err != nil || direct.cluster != "dh-direct" || direct.client.agent != nil {
		t.Fatalf("routeEntry(dh-direct) = %+v, %v; want the direct REST route", direct, err)
	}
	relay, err := mod.activities.routeEntry("dh2-agent")
	if err != nil || relay.cluster != "dh2-agent" || relay.client.agent == nil {
		t.Fatalf("routeEntry(dh2-agent) = %+v, %v; want the Agent relay route", relay, err)
	}
	if direct.siteID != relay.siteID {
		t.Fatalf("configured sites differ: %q vs %q", direct.siteID, relay.siteID)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	if err := runRoutingScript(t, mod, env, `nico.list_machines("")`); err == nil {
		t.Fatal("list_machines with an empty route succeeded, want rejection")
	}
}
