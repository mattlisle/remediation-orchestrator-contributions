// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	// Registers recidivism and, through its constructor's imports, the
	// modules it requires: history, noderegistry and metrics.
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/recidivism"
	// Recidivism asks for the slurm topology provider by name through
	// LoadOptionalDependency without importing it, so slurm must be
	// registered here for the optional dependency to resolve. No other
	// module is registered.
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/mcpserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/staticurl"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantmanager"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// The tests in this file compose the multitenant MCP path as the server
// assembles it with dynamic modules and RBAC: authentication -> tenant
// selection -> RBAC with per-tenant role mappings -> tenant routing -> cached
// per-tenant module mux and MCP server -> history and recidivism modules ->
// PostgreSQL. Only the identity provider is replaced, by fixed bearer tokens.

func TestMain(m *testing.M) {
	code := m.Run()
	if err := dbtest.CleanupTestProcess(); err != nil {
		log.Printf("dbtest cleanup failed: %v", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

const (
	isoCluster  = "cluster-shared"
	isoNode1    = "gpu-node-001"
	isoNode2    = "gpu-node-002"
	isoGroupAB  = "mcp-readers-ab"
	isoGroupA   = "mcp-readers-a"
	isoTokenAB  = "caller-ab-token"
	isoTokenA   = "caller-a-token"
	isoMCPPath  = "/api/v1/mcp"
	isoProtocol = "2025-06-18"
	// isoWindow is both the node_history default lookback (7 days) and every
	// tenant's recidivism time_window, so both tools read the same rows.
	isoWindow = 7 * 24 * time.Hour

	// isoQANode carries the same serial in alpha and bravo, with a failure
	// three days old, a failure three hours old and a diagnosis.
	isoQANode   = "gpu-node-qa"
	isoQASerial = "SN-QA-1"
	// isoQuietNode and isoUnseenSerial have no rows in any tenant.
	isoQuietNode    = "gpu-node-quiet"
	isoUnseenSerial = "SN-QA-UNSEEN"
)

var (
	isoNodes        = []string{isoNode1, isoNode2}
	isoTools        = []string{"node_history", "node_history_batch", "recidivist_check", "recidivist_check_batch"}
	isoHistoryTools = []string{"node_history", "node_history_batch"}
)

// isoNodeData is what one tenant recorded for one node.
type isoNodeData struct {
	marker       string
	triageClass  string
	tickets      []string // one ENTERED_BREAKFIX row per ticket
	exited       bool     // an EXITED_BREAKFIX row follows the entries
	isRecidivist bool     // the tenant's repeat or same-class threshold is met
}

func (d isoNodeData) currentState() string {
	if d.exited {
		return "HEALTHY"
	}
	return "IN_BREAKFIX"
}

// isoQAData is what one tenant recorded for isoQANode.
type isoQAData struct {
	marker, triageClass  string
	oldTicket, newTicket string
	component, reason    string
}

// isoTenant is one synthetic tenant with its own history for the shared node
// identifiers and its own recidivism thresholds, so a response produced by
// another tenant's rows or another tenant's module instance is visible.
type isoTenant struct {
	id        string
	uuid      uuid.UUID
	threshold int      // repeat_failures
	sameClass int      // same_class_failure_threshold; 0 disables it
	readers   []string // groups mapped to viewer; every other caller gets no-access
	nodes     map[string]isoNodeData
	qa        *isoQAData // isoQANode's rows, when seeded
	// offset shifts the tenant's shared-node rows by whole seconds, distinct
	// per tenant, so a timestamp taken from another tenant's row differs.
	offset time.Duration
	start  time.Time // the tenant's first row on each shared node
	// rowTag names the tenant in its rows' workflow and run IDs; id when "".
	rowTag string
}

// repeatClass is the class the same-class threshold flags for node, or "".
// Every row of a node shares one triage class.
func (tn *isoTenant) repeatClass(node string) string {
	if data := tn.nodes[node]; tn.sameClass > 0 && len(data.tickets) >= tn.sameClass {
		return data.triageClass
	}
	return ""
}

func (tn *isoTenant) configTOML() string {
	var b strings.Builder
	fmt.Fprintf(&b, "datacenter = \"dc-%s\"\n\n[modules.history]\n\n[modules.recidivism]\ntime_window = %q\nrepeat_failures = %d\nsame_class_failure_threshold = %d\n\n[rbac]\ndefault_role = \"no-access\"\n",
		tn.tag(), isoWindow.String(), tn.threshold, tn.sameClass)
	for _, group := range tn.readers {
		fmt.Fprintf(&b, "\n[[rbac.group_mappings]]\ngroup = %q\nrole = \"viewer\"\n", group)
	}
	return b.String()
}

// workflowID and runID are recorded on every row the tenant writes.
func (tn *isoTenant) workflowID() string { return "wf-" + tn.tag() }
func (tn *isoTenant) runID() string      { return "run-" + tn.tag() }

func (tn *isoTenant) tag() string {
	if tn.rowTag != "" {
		return tn.rowTag
	}
	return tn.id
}

// needles are the strings that identify this tenant's data on the wire: its
// rows' markers, classes, tickets and workflow and run IDs, and its UUID
// unless that is the well-known default. Shared node names, serials, the
// cluster and tenant IDs are routing labels, not data.
func (tn *isoTenant) needles() []string {
	out := []string{tn.workflowID(), tn.runID()}
	if tn.uuid != tenant.DefaultTenantUUID {
		out = append(out, tn.uuid.String())
	}
	for _, data := range tn.nodes {
		out = append(out, data.marker, data.triageClass)
		out = append(out, data.tickets...)
	}
	if qa := tn.qa; qa != nil {
		out = append(out, qa.marker, qa.triageClass, qa.oldTicket, qa.newTicket, qa.component, qa.reason)
	}
	return out
}

// rowTimes are the RFC3339 times of the tenant's rows for a shared node,
// oldest first: one entry per ticket, 30 minutes apart, then the exit.
func (tn *isoTenant) rowTimes(node string) []string {
	data := tn.nodes[node]
	out := make([]string, len(data.tickets), len(data.tickets)+1)
	if data.exited {
		out = append(out, "")
	}
	for i := range out {
		out[i] = tn.start.Add(time.Duration(i) * 30 * time.Minute).UTC().Format(time.RFC3339)
	}
	return out
}

func isoTenants() (alpha, bravo, deflt *isoTenant) {
	alpha = &isoTenant{
		id: "tenant-alpha", uuid: uuid.New(), threshold: 3, readers: []string{isoGroupAB, isoGroupA}, offset: 7 * time.Second,
		nodes: map[string]isoNodeData{
			isoNode1: {marker: "marker-alpha-n1", triageClass: "alpha-xid", tickets: []string{"ALPHA-101", "ALPHA-102", "ALPHA-103"}, isRecidivist: true},
			isoNode2: {marker: "marker-alpha-n2", triageClass: "alpha-pcie", tickets: []string{"ALPHA-201"}},
		},
		qa: &isoQAData{marker: "marker-alpha-qa", triageClass: "alpha-qa-xid", oldTicket: "ALPHA-QA-OLD", newTicket: "ALPHA-QA-NEW", component: "alpha-qa-gpu", reason: "alpha-qa-reason"},
	}
	bravo = &isoTenant{
		id: "tenant-bravo", uuid: uuid.New(), threshold: 4, readers: []string{isoGroupAB}, offset: 19 * time.Second,
		nodes: map[string]isoNodeData{
			isoNode1: {marker: "marker-bravo-n1", triageClass: "bravo-nvlink", tickets: []string{"BRAVO-101"}, exited: true},
			isoNode2: {marker: "marker-bravo-n2", triageClass: "bravo-ecc", tickets: []string{"BRAVO-201", "BRAVO-202", "BRAVO-203", "BRAVO-204"}, isRecidivist: true},
		},
		qa: &isoQAData{marker: "marker-bravo-qa", triageClass: "bravo-qa-xid", oldTicket: "BRAVO-QA-OLD", newTicket: "BRAVO-QA-NEW", component: "bravo-qa-gpu", reason: "bravo-qa-reason"},
	}
	// The default tenant's node 1 is a recidivist through the same-class
	// threshold alone: two failures of one class, below repeat_failures.
	deflt = &isoTenant{
		id: tenant.DefaultTenantID, uuid: tenant.DefaultTenantUUID, threshold: 5, sameClass: 2, readers: []string{isoGroupAB}, offset: 41 * time.Second,
		nodes: map[string]isoNodeData{
			isoNode1: {marker: "marker-default-n1", triageClass: "default-thermal", tickets: []string{"DEFAULT-101", "DEFAULT-102"}, isRecidivist: true},
			isoNode2: {marker: "marker-default-n2", triageClass: "default-psu", tickets: []string{"DEFAULT-201"}, exited: true},
		},
	}
	return alpha, bravo, deflt
}

// isoQueryCounter counts the modules' reads of protected data: every
// statement on the module pool, single, batched or copied, and every
// connection the module store acquires, whatever it then runs. An authorized
// call must reach them and a denied call must not.
type isoQueryCounter struct{ n atomic.Int64 }

func (q *isoQueryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	q.n.Add(1)
	return ctx
}

func (q *isoQueryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TraceBatchStart counts every statement the batch sends, consumed or not.
func (q *isoQueryCounter) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	q.n.Add(int64(data.Batch.Len()))
	return ctx
}

// countAcquires counts the connections a pool hands out. The module store
// sets its own tracer, so its reads are counted when they take a connection.
func (q *isoQueryCounter) countAcquires(cfg *pgxpool.Config) error {
	cfg.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		q.n.Add(1)
		return true, nil
	}
	return nil
}

func (q *isoQueryCounter) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (q *isoQueryCounter) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func (q *isoQueryCounter) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	q.n.Add(1)
	return ctx
}

func (q *isoQueryCounter) TraceCopyFromEnd(context.Context, *pgx.Conn, pgx.TraceCopyFromEndData) {}

var (
	_ pgx.QueryTracer    = (*isoQueryCounter)(nil)
	_ pgx.BatchTracer    = (*isoQueryCounter)(nil)
	_ pgx.CopyFromTracer = (*isoQueryCounter)(nil)
)

// isoAuthenticator stands in for the identity provider.
type isoAuthenticator map[string]*token.Claims

func (a isoAuthenticator) Authenticate(r *http.Request) *token.Authentication {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || a[raw] == nil {
		return nil
	}
	return &token.Authentication{Claims: a[raw], Mechanism: "test-bearer"}
}

var isoCallers = isoAuthenticator{
	isoTokenAB: {Email: "caller-ab@example.test", Groups: []string{isoGroupAB}},
	isoTokenA:  {Email: "caller-a@example.test", Groups: []string{isoGroupA}},
}

type isoFixture struct {
	serverURL           string
	queries             *isoQueryCounter
	alpha, bravo, deflt *isoTenant
	all                 []*isoTenant
	// now is when the fixture was seeded; isoQANode's rows are relative to it.
	now time.Time
	// metrics reads the counters the modules record.
	metrics *sdkmetric.ManualReader
	// rows is every seeded node_history row by the ID PostgreSQL assigned it.
	rows map[int]isoRow
	// beforeRouting, when set, runs once on the next request after its
	// request context, tenant config included, is built and before RBAC
	// and tenant routing see it.
	beforeRouting atomic.Pointer[func(*http.Request)]
}

// isoRow is what PostgreSQL stored for one node_history row.
type isoRow struct {
	tenantUUID, hostname, clusterID, eventType string
	breakfixID                                 int
	occurredAt                                 time.Time
	tags                                       map[string]string
}

// loadIsoRows reads back every seeded row.
func loadIsoRows(t *testing.T, pool *pgxpool.Pool) map[int]isoRow {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT id, breakfix_id, tenant_uuid::text, hostname, cluster_id, event_type::text, tags, occurred_at FROM node_history`)
	if err != nil {
		t.Fatalf("read seeded rows: %v", err)
	}
	out := map[int]isoRow{}
	var id int
	var row isoRow
	if _, err := pgx.ForEachRow(rows, []any{&id, &row.breakfixID, &row.tenantUUID, &row.hostname, &row.clusterID, &row.eventType, &row.tags, &row.occurredAt}, func() error {
		out[id] = row
		row.tags = nil
		return nil
	}); err != nil {
		t.Fatalf("read seeded rows: %v", err)
	}
	return out
}

// detections is the running total of maestro_recidivous_host_detected_total.
func (fx *isoFixture) detections(t *testing.T) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := fx.metrics.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	var total int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "maestro_recidivous_host_detected_total" {
				for _, point := range sum.DataPoints {
					total += point.Value
				}
			}
		}
	}
	return total
}

func newIsoFixture(t *testing.T) *isoFixture {
	t.Helper()
	ctx := t.Context()

	storePool := dbtest.NewMaestroTestDB(t)

	// Modules take the global meter provider when a tenant mux is built, on
	// the first request, so this reader sees their counters.
	metrics := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics))
	otel.SetMeterProvider(meterProvider)
	t.Cleanup(func() { _ = meterProvider.Shutdown(context.Background()) })

	alpha, bravo, deflt := isoTenants()
	fx := &isoFixture{queries: &isoQueryCounter{}, metrics: metrics, alpha: alpha, bravo: bravo, deflt: deflt, all: []*isoTenant{alpha, bravo, deflt}}

	tenantStore := tenantstore.NewPgxTenantStore(storePool)
	for _, tn := range fx.all {
		if err := tenantStore.UpsertDefaultTenant(ctx, tn.uuid, tn.id, tn.configTOML()); err != nil {
			t.Fatalf("create tenant %s: %v", tn.id, err)
		}
	}
	fx.now = time.Now().UTC().Truncate(time.Microsecond)
	seed := isoSeeder(t, storePool)
	for _, tn := range fx.all {
		seedIsoHistory(t, seed, tn, fx.now.Add(-6*time.Hour))
		seedIsoQA(t, seed, tn, fx.now)
	}
	fx.rows = loadIsoRows(t, storePool)
	tenantManager := newIsoServer(t, storePool, fx)
	fx.requirePreconditions(t, tenantManager, storePool)
	return fx
}

// newIsoServer serves the tenants in storePool as cmd/maestro/app does with
// dynamic modules, dynamic UI and MAESTRO_AUTHORIZATION_PROVIDER=rbac, and
// sets fx.serverURL. The static mux carries no MCP route in dynamic mode, so
// every MCP request reaches tenant routing. fx.queries counts the modules'
// reads.
func newIsoServer(t *testing.T, storePool *pgxpool.Pool, fx *isoFixture) *tenantmanager.TenantManager {
	t.Helper()
	ctx := t.Context()
	logger := slogt.New(t)
	connString := storePool.Config().ConnString()
	moduleCfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		t.Fatalf("parse module pool config: %v", err)
	}
	moduleCfg.ConnConfig.Tracer = fx.queries
	modulePool, err := pgxpool.NewWithConfig(ctx, moduleCfg)
	if err != nil {
		t.Fatalf("create module pool: %v", err)
	}
	t.Cleanup(modulePool.Close)
	// The store modules read scripts through, on its own pool; its reads are
	// counted as the connections it acquires.
	scriptStore, closeStore, err := pgxstore.NewPGXStore(ctx, connString, scriptrt.NewRuntime(logger), logger, fx.queries.countAcquires)
	if err != nil {
		t.Fatalf("create script store: %v", err)
	}
	t.Cleanup(closeStore)

	tenantManager := tenantmanager.NewTenantManager(tenantstore.NewPgxTenantStore(storePool), tenantmanager.WithDynamicUIBuilder())
	authorizer := authz.NewRBACAuthorizer()
	tenantMux, _ := moduleloader.NewDynamicTenantRouting(logger, tenantManager, moduleloader.ModuleInfra{
		Infra: modules.Infra{
			Store:                  scriptStore,
			Pool:                   modulePool,
			Logger:                 logger,
			TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeForDynamicLoading(true)),
		},
		Authorizer: authorizer,
	})
	handler := router.WithTenantRouting(http.NewServeMux(), tenantMux)
	handler = authz.WithAuthorizer(authorizer, handler)
	handler = router.WithPageRecoveryHandler(logger, handler)
	routed := handler
	handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hook := fx.beforeRouting.Swap(nil); hook != nil {
			(*hook)(r)
		}
		routed.ServeHTTP(w, r)
	})
	handler = router.WithRequestContext(tenantManager, nil, handler, staticurl.NoopProvider())
	handler = router.WithRequestLogger(logger, handler)
	handler = auth.Middleware(isoCallers)(handler)

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	fx.serverURL = server.URL
	return tenantManager
}

// isoSeeder writes a tenant's rows through the history module, as workflows
// do, so exits and diagnoses join the breakfix their entry opened.
func isoSeeder(t *testing.T, pool *pgxpool.Pool) func(tn *isoTenant, records ...*history.NodeHistory) {
	t.Helper()
	mod, err := history.NewModule(&history.ModuleConfig{}, "", pool, worker.NewMockWorker(), slogt.New(t))
	if err != nil {
		t.Fatalf("create history module: %v", err)
	}
	return func(tn *isoTenant, records ...*history.NodeHistory) {
		t.Helper()
		for _, rec := range records {
			rec.WorkflowID, rec.RunID, rec.ClusterID, rec.CreatedAt = tn.workflowID(), tn.runID(), isoCluster, rec.OccurredAt
		}
		if err := mod.BatchInsert(tenantcontext.WithTenantUUIDInContext(t.Context(), tn.uuid.String()), records); err != nil {
			t.Fatalf("seed %s: %v", tn.id, err)
		}
	}
}

// seedIsoHistory writes the tenant's rows for the shared node identifiers.
func seedIsoHistory(t *testing.T, seed func(*isoTenant, ...*history.NodeHistory), tn *isoTenant, start time.Time) {
	t.Helper()
	tn.start = start.Add(tn.offset)
	for _, node := range isoNodes {
		data, ok := tn.nodes[node]
		if !ok {
			continue
		}
		var records []*history.NodeHistory
		at := tn.start
		for _, ticket := range data.tickets {
			records = append(records, &history.NodeHistory{Hostname: node, EventType: history.ENTERED_BREAKFIX, OccurredAt: at, Tags: map[string]string{
				"tenant_marker": data.marker, "triage_class": data.triageClass, "ticket": ticket, "status": "OPEN",
			}})
			at = at.Add(30 * time.Minute)
		}
		if data.exited {
			records = append(records, &history.NodeHistory{Hostname: node, EventType: history.EXITED_BREAKFIX, OccurredAt: at, Tags: map[string]string{"tenant_marker": data.marker}})
		}
		seed(tn, records...)
	}
}

// isoQATimes are isoQANode's failure times: three days and three hours before
// now. The diagnosis is an hour before now.
func isoQATimes(now time.Time) (older, newer, diagnosed time.Time) {
	return now.Add(-72 * time.Hour), now.Add(-3 * time.Hour), now.Add(-time.Hour)
}

// seedIsoQA writes the tenant's isoQANode rows, if it has any.
func seedIsoQA(t *testing.T, seed func(*isoTenant, ...*history.NodeHistory), tn *isoTenant, now time.Time) {
	t.Helper()
	qa := tn.qa
	if qa == nil {
		return
	}
	older, newer, diagnosed := isoQATimes(now)
	entry := func(ticket string, at time.Time) *history.NodeHistory {
		return &history.NodeHistory{Hostname: isoQANode, EventType: history.ENTERED_BREAKFIX, OccurredAt: at, Tags: map[string]string{
			"tenant_marker": qa.marker, "triage_class": qa.triageClass, "ticket": ticket, "status": "OPEN", "serial_number": isoQASerial,
		}}
	}
	seed(tn, entry(qa.oldTicket+"-earlier", now.Add(-10*24*time.Hour)))
	seed(tn, entry(qa.oldTicket, older), entry(qa.newTicket, newer), &history.NodeHistory{
		Hostname: isoQANode, EventType: history.DIAGNOSED, OccurredAt: diagnosed,
		Tags: map[string]string{"tenant_marker": qa.marker, "component": qa.component, "reason": qa.reason, "serial_number": isoQASerial},
	})
}

// requirePreconditions refuses to run the isolation checks against a fixture
// that cannot show isolation.
func (fx *isoFixture) requirePreconditions(t *testing.T, tm *tenantmanager.TenantManager, pool *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	seen := map[uuid.UUID]bool{}
	thresholds := map[int]bool{}
	offsets := map[time.Duration]bool{}
	for _, tn := range fx.all {
		info, err := tm.ResolveTenant(ctx, tn.id)
		if err != nil {
			t.Fatalf("fixture precondition: tenant %s is not resolvable: %v", tn.id, err)
		}
		if info.Tenant.UUID != tn.uuid || info.Tenant.Status != tenantstore.TenantStatusActive || seen[tn.uuid] {
			t.Fatalf("fixture precondition: tenant %s = %s/%s, want unique %s/active", tn.id, info.Tenant.UUID, info.Tenant.Status, tn.uuid)
		}
		seen[tn.uuid] = true
		thresholds[tn.threshold] = true
		offsets[tn.offset%time.Minute] = true

		mapping := tenant.RoleMappingFromParsedConfig(info.ParsedConfig)
		for tok, claims := range isoCallers {
			// Caller AB reads every tenant; caller A-only reads alpha only.
			want := tok == isoTokenAB || tn == fx.alpha
			if got := mapping.ResolveRole(claims).Scopes[rbac.ScopeMCPRead]; got != want {
				t.Fatalf("fixture precondition: %s on tenant %s: %s = %v, want %v", claims.Email, tn.id, rbac.ScopeMCPRead, got, want)
			}
		}

		// Count only rows the tools can read: this tenant, this cluster,
		// inside the shared window.
		for _, node := range isoNodes {
			data := tn.nodes[node]
			var entered, exited, foreign int
			err = pool.QueryRow(ctx, `SELECT
				COUNT(*) FILTER (WHERE event_type = 'ENTERED_BREAKFIX' AND tags->>'tenant_marker' = $4 AND tags->>'triage_class' = $5),
				COUNT(*) FILTER (WHERE event_type = 'EXITED_BREAKFIX' AND tags->>'tenant_marker' = $4),
				COUNT(*) FILTER (WHERE tags->>'tenant_marker' IS DISTINCT FROM $4)
				FROM node_history
				WHERE tenant_uuid = $1 AND hostname = $2 AND cluster_id = $3 AND occurred_at BETWEEN $6 AND $7`,
				tn.uuid, node, isoCluster, data.marker, data.triageClass, fx.now.Add(-isoWindow), fx.now).Scan(&entered, &exited, &foreign)
			if err != nil {
				t.Fatalf("fixture precondition: count %s rows for %s: %v", tn.id, node, err)
			}
			if entered != len(data.tickets) || entered == 0 || (exited == 1) != data.exited || exited > 1 || foreign != 0 {
				t.Fatalf("fixture precondition: tenant %s node %s readable rows = %d entered, %d exited, %d foreign; want %d, %v, 0",
					tn.id, node, entered, exited, foreign, len(data.tickets), data.exited)
			}
			if (entered >= tn.threshold || tn.repeatClass(node) != "") != data.isRecidivist {
				t.Fatalf("fixture precondition: tenant %s node %s has %d readable failures against thresholds %d/%d, expected recidivist=%v",
					tn.id, node, entered, tn.threshold, tn.sameClass, data.isRecidivist)
			}
		}

		// isoQANode's two failures, under one serial, are below the
		// tenant's threshold alone and at or above it with the other
		// tenant's failures added.
		var qaEntered, qaDiagnosed, qaSerialFailures int
		err = pool.QueryRow(ctx, `SELECT
			COUNT(*) FILTER (WHERE tenant_uuid = $1 AND hostname = $2 AND event_type = 'ENTERED_BREAKFIX'),
			COUNT(*) FILTER (WHERE tenant_uuid = $1 AND hostname = $2 AND event_type = 'DIAGNOSED'),
			COUNT(*) FILTER (WHERE tags->>'serial_number' = $3 AND event_type = 'ENTERED_BREAKFIX')
			FROM node_history WHERE cluster_id = $4 AND occurred_at >= $5`,
			tn.uuid, isoQANode, isoQASerial, isoCluster, fx.now.Add(-isoWindow)).Scan(&qaEntered, &qaDiagnosed, &qaSerialFailures)
		if err != nil {
			t.Fatalf("fixture precondition: count %s %s rows: %v", tn.id, isoQANode, err)
		}
		if tn.qa != nil && (qaEntered != 2 || qaDiagnosed != 1 || qaEntered >= tn.threshold || qaSerialFailures < tn.threshold) {
			t.Fatalf("fixture precondition: tenant %s %s = %d entries, %d diagnoses, %d failures on %s across tenants (threshold %d)",
				tn.id, isoQANode, qaEntered, qaDiagnosed, qaSerialFailures, isoQASerial, tn.threshold)
		}
	}
	if len(thresholds) != len(fx.all) {
		t.Fatalf("fixture precondition: tenant recidivism thresholds are not distinct")
	}
	if len(offsets) != len(fx.all) {
		t.Fatalf("fixture precondition: tenant row second offsets are not distinct")
	}
	if n1 := fx.deflt.nodes[isoNode1]; !n1.isRecidivist || len(n1.tickets) >= fx.deflt.threshold || fx.deflt.repeatClass(isoNode1) == "" {
		t.Fatalf("fixture precondition: default %s must be a recidivist through the same-class threshold alone", isoNode1)
	}
	for _, node := range isoNodes {
		if fx.alpha.nodes[node].isRecidivist == fx.bravo.nodes[node].isRecidivist {
			t.Fatalf("fixture precondition: alpha and bravo agree on recidivism for %s", node)
		}
	}
}

// isoSelector is how a request names its tenant.
type isoSelector struct{ query, header string }

func (s isoSelector) String() string { return fmt.Sprintf("query=%q header=%q", s.query, s.header) }

type isoResponse struct {
	status      int
	contentType string
	sessionID   string
	body        []byte
}

// isoHTTP never follows a redirect: a 3xx is the response under test.
var isoHTTP = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// isoClient speaks raw Streamable HTTP so the test controls every selector,
// credential and session header it sends.
type isoClient struct {
	t         *testing.T
	fx        *isoFixture
	token     string
	sel       isoSelector
	sessionID string
	nextID    int
	// allowed is the only tenant whose data a response may carry; nil
	// allows none.
	allowed *isoTenant
	// path is the MCP endpoint posted to; isoMCPPath when "".
	path string
}

func (fx *isoFixture) client(t *testing.T, tok string, sel isoSelector, allowed *isoTenant) *isoClient {
	return &isoClient{t: t, fx: fx, token: tok, sel: sel, nextID: 1, allowed: allowed}
}

// post sends one request. It is the single disclosure guard: every response
// body, of any status and framing (JSON or SSE, text or structured content),
// must name no data of a tenant other than c.allowed.
func (c *isoClient) post(payload map[string]any) isoResponse {
	c.t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		c.t.Fatalf("marshal request: %v", err)
	}
	path := c.path
	if path == "" {
		path = isoMCPPath
	}
	target := c.fx.serverURL + path
	if c.sel.query != "" {
		target += "?" + url.Values{router.TenantQueryParam: {c.sel.query}}.Encode()
	}
	req, err := http.NewRequestWithContext(c.t.Context(), http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		c.t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if c.sel.header != "" {
		req.Header.Set(router.TenantHeader, c.sel.header)
	}
	if c.sessionID != "" {
		req.Header.Set("Mcp-Session-Id", c.sessionID)
		req.Header.Set("Mcp-Protocol-Version", isoProtocol)
	}
	resp, err := isoHTTP.Do(req)
	if err != nil {
		c.t.Fatalf("POST %s: %v", target, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatalf("read response: %v", err)
	}
	label := fmt.Sprint(payload["method"])
	if params, ok := payload["params"].(map[string]any); ok && params["name"] != nil {
		label += " " + fmt.Sprint(params["name"])
	}
	contentType := resp.Header.Get("Content-Type")
	c.fx.checkNoForeignData(c.t, fmt.Sprintf("%s (%s) HTTP %d", label, c.sel, resp.StatusCode), contentType, respBody, c.allowed)
	return isoResponse{status: resp.StatusCode, contentType: contentType, sessionID: resp.Header.Get("Mcp-Session-Id"), body: respBody}
}

func (c *isoClient) takeID() int {
	c.nextID++
	return c.nextID - 1
}

// isoInitialize is the body of an initialize request with the given ID.
func isoInitialize(id int) map[string]any {
	return map[string]any{
		"jsonrpc": "2.0", "id": id, "method": "initialize",
		"params": map[string]any{
			"protocolVersion": isoProtocol,
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "tenant-isolation-test", "version": "0"},
		},
	}
}

// initialize opens a session; on success the client keeps its ID.
func (c *isoClient) initialize() isoResponse {
	c.t.Helper()
	id := c.takeID()
	resp := c.post(isoInitialize(id))
	if resp.status != http.StatusOK {
		return resp
	}
	if resp.sessionID == "" {
		c.t.Fatalf("initialize (%s) returned 200 without a session ID", c.sel)
	}
	result, err := isoResult(resp.contentType, resp.body, id)
	var init struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	if err == nil {
		err = json.Unmarshal(result, &init)
	}
	if err != nil || init.ProtocolVersion != isoProtocol {
		c.t.Fatalf("initialize (%s) = %q: %v, want protocol %s", c.sel, resp.body, err, isoProtocol)
	}
	c.sessionID = resp.sessionID
	if ack := c.post(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"}); ack.status != http.StatusAccepted || len(ack.body) != 0 {
		c.t.Fatalf("notifications/initialized (%s) = %d %s, want 202", c.sel, ack.status, ack.body)
	}
	return resp
}

func (c *isoClient) mustInitialize() *isoClient {
	c.t.Helper()
	if resp := c.initialize(); resp.status != http.StatusOK {
		c.t.Fatalf("initialize (%s) = %d %s, want 200", c.sel, resp.status, resp.body)
	}
	return c
}

// rpc sends one JSON-RPC call and returns the HTTP response and the call ID.
func (c *isoClient) rpc(method string, params map[string]any) (isoResponse, int) {
	c.t.Helper()
	id := c.takeID()
	return c.post(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}), id
}

// isoEvents returns the payloads of a JSON body or an SSE stream. A JSON
// body is one payload; an SSE payload is its event's data lines joined by
// newlines. Any other framing or content type is an error.
func isoEvents(contentType string, body []byte) ([][]byte, error) {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, fmt.Errorf("content type %q: %w", contentType, err)
	}
	switch mediaType {
	case "application/json":
		return [][]byte{body}, nil
	case "text/event-stream":
	default:
		return nil, fmt.Errorf("unexpected content type %q", contentType)
	}
	var events [][]byte
	var data []string
	open := false
	// SSE ends a line at CRLF, LF or a bare CR.
	lines := strings.Split(strings.ReplaceAll(strings.ReplaceAll(string(body), "\r\n", "\n"), "\r", "\n"), "\n")
	if lines[len(lines)-1] != "" {
		return nil, errors.New("unterminated SSE line")
	}
	for _, line := range lines[:len(lines)-1] {
		if line == "" {
			if open {
				if data == nil {
					return nil, errors.New("SSE event without data")
				}
				events = append(events, []byte(strings.Join(data, "\n")))
				data, open = nil, false
			}
			continue
		}
		open = true
		name, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch name {
		case "data":
			data = append(data, value)
		case "id":
		case "event":
			if value != "message" {
				return nil, fmt.Errorf("SSE event type %q", value)
			}
		default:
			return nil, fmt.Errorf("SSE line %q", line)
		}
	}
	if open {
		return nil, errors.New("unterminated SSE event")
	}
	return events, nil
}

// isoToolText reads a tools/call result that must be exactly one text
// content item, with isError true when isError and absent otherwise, and
// returns the text.
func isoToolText(result json.RawMessage, isError bool) (string, error) {
	var fields map[string]json.RawMessage
	var content []map[string]json.RawMessage
	var text string
	wantFields := 1
	if isError {
		wantFields = 2
	}
	if json.Unmarshal(result, &fields) != nil || len(fields) != wantFields || (isError && string(fields["isError"]) != "true") ||
		json.Unmarshal(fields["content"], &content) != nil || len(content) != 1 || len(content[0]) != 2 ||
		string(content[0]["type"]) != `"text"` || json.Unmarshal(content[0]["text"], &text) != nil {
		return "", fmt.Errorf("result %s is not exactly one text item with isError=%v", result, isError)
	}
	return text, nil
}

// isoResult reads a body that must be exactly one JSON-RPC response, with
// the given ID and a result, and returns the result.
func isoResult(contentType string, body []byte, id int) (json.RawMessage, error) {
	events, err := isoEvents(contentType, body)
	if err != nil {
		return nil, err
	}
	if len(events) != 1 {
		return nil, fmt.Errorf("%d messages, want exactly one", len(events))
	}
	var msg map[string]json.RawMessage
	if err := json.Unmarshal(events[0], &msg); err != nil {
		return nil, err
	}
	if len(msg) != 3 || string(msg["jsonrpc"]) != `"2.0"` || string(msg["id"]) != strconv.Itoa(id) ||
		msg["result"] == nil || string(msg["result"]) == "null" {
		return nil, fmt.Errorf("envelope %s is not exactly jsonrpc 2.0, id %d and a result", events[0], id)
	}
	return msg["result"], nil
}

// result requires an HTTP 200 whose body isoResult accepts and decodes the
// result into out.
func (c *isoClient) result(resp isoResponse, id int, out any) {
	c.t.Helper()
	if resp.status != http.StatusOK {
		c.t.Fatalf("JSON-RPC %d (%s) = HTTP %d %s, want 200", id, c.sel, resp.status, resp.body)
	}
	result, err := isoResult(resp.contentType, resp.body, id)
	if err != nil {
		c.t.Fatalf("JSON-RPC %d (%s): %v: %q", id, c.sel, err, resp.body)
	}
	if err := json.Unmarshal(result, out); err != nil {
		c.t.Fatalf("JSON-RPC %d (%s) decode result: %v", id, c.sel, err)
	}
}

// call runs a tool that must succeed, decodes its JSON text into out and
// returns the text. Every failure detail of a decoded history result must be
// a row PostgreSQL stored for the allowed tenant under the same row ID,
// breakfix ID, host, cluster, event type and tags, with the tenant's
// workflow and run IDs.
func (c *isoClient) call(tool string, args map[string]any, out any) string {
	c.t.Helper()
	resp, id := c.rpc("tools/call", map[string]any{"name": tool, "arguments": args})
	var result json.RawMessage
	c.result(resp, id, &result)
	text, err := isoToolText(result, false)
	if err == nil {
		err = json.Unmarshal([]byte(text), out)
	}
	if err != nil {
		c.t.Fatalf("%s (%s): %v", tool, c.sel, err)
	}
	var details []mcpserver.NodeHistoryFailureDetail
	switch got := out.(type) {
	case *mcpserver.NodeHistoryResult:
		details = got.FailureDetails
	case *mcpserver.NodeHistoryBatchResult:
		for _, item := range got.Results {
			details = append(details, item.Data.FailureDetails...)
		}
	}
	for _, detail := range details {
		row, stored := c.fx.rows[detail.ID]
		if c.allowed == nil || !stored || row.tenantUUID != c.allowed.uuid.String() || row.breakfixID != detail.BreakfixID ||
			row.hostname != detail.Hostname || row.clusterID != detail.ClusterID || row.eventType != detail.EventType ||
			row.occurredAt.UTC().Format(time.RFC3339) != detail.OccurredAt ||
			!maps.Equal(row.tags, detail.Tags) || row.tags["triage_class"] != detail.TriageClass || row.tags["reason"] != detail.Reason ||
			detail.WorkflowID != c.allowed.workflowID() || detail.RunID != c.allowed.runID() {
			c.t.Errorf("%s (%s) failure detail is not the allowed tenant's stored row: %+v, stored %v %+v", tool, c.sel, detail, stored, row)
		}
	}
	return text
}

// nodeHistory runs node_history or, for one identifier, node_history_batch,
// and returns the node's result.
func (c *isoClient) nodeHistory(tool string, args map[string]any) mcpserver.NodeHistoryResult {
	c.t.Helper()
	var got mcpserver.NodeHistoryResult
	if tool == "node_history" {
		c.call(tool, args, &got)
		return got
	}
	var batch mcpserver.NodeHistoryBatchResult
	c.call(tool, args, &batch)
	if len(batch.Results) != 1 || len(batch.Errors) != 0 {
		c.t.Fatalf("%s (%s) %v = %+v, want one result", tool, c.sel, args, batch)
	}
	return batch.Results[0].Data
}

// isoArgs builds tool arguments; identifiers holds one node for the single
// tools and several for the batch tools.
func isoArgs(tool string, identifiers ...string) map[string]any {
	args := map[string]any{"identifier_type": "hostname", "cluster_id": isoCluster}
	if strings.HasPrefix(tool, "node_history") {
		args["include_tickets"] = true
		args["include_failure_details"] = true
	}
	if strings.HasSuffix(tool, "_batch") {
		args["identifiers"] = identifiers
	} else {
		args["identifier"] = identifiers[0]
	}
	return args
}

// checkNodeHistory asserts one node_history result is exactly the tenant's
// rows for the node, including the recurrence flag computed by the tenant's
// recidivism module.
func checkNodeHistory(t *testing.T, tn *isoTenant, node string, got mcpserver.NodeHistoryResult) {
	t.Helper()
	want := tn.nodes[node]
	entered := len(want.tickets)
	label := tn.id + "/" + node + " node_history"
	if got.HostName != node || got.ClusterID != isoCluster || got.CurrentState != want.currentState() {
		t.Errorf("%s identity/state = %s/%s/%s, want %s/%s/%s", label, got.HostName, got.ClusterID, got.CurrentState, node, isoCluster, want.currentState())
	}
	if got.Summary.TotalBreakfixEntries != entered || got.Summary.IsRecidivist != want.isRecidivist {
		t.Errorf("%s summary = {entries:%d recidivist:%v}, want {entries:%d recidivist:%v}",
			label, got.Summary.TotalBreakfixEntries, got.Summary.IsRecidivist, entered, want.isRecidivist)
	}
	times := tn.rowTimes(node)
	first, last := times[0], times[len(times)-1]
	gotTimes := make([]string, 0, len(got.FailureDetails))
	for _, detail := range got.FailureDetails {
		if detail.Tags["tenant_marker"] != want.marker || detail.TriageClass != want.triageClass || detail.Hostname != node {
			t.Errorf("%s failure detail is not this tenant's: %+v", label, detail)
		}
		gotTimes = append(gotTimes, detail.OccurredAt)
	}
	if !slices.Equal(gotTimes, times[:entered]) {
		t.Errorf("%s failure_details occurred_at = %v, want %v", label, gotTimes, times[:entered])
	}
	wantHost := mcpserver.NodeHistoryHostnameEntry{Hostname: node, FirstSeen: first, LastSeen: last}
	if got.HistoryWindow.FirstSeen != first || got.HistoryWindow.LastSeen != last || got.HistoryWindow.LookbackDays != 7 ||
		len(got.HostnameHistory) != 1 || got.HostnameHistory[0] != wantHost {
		t.Errorf("%s history_window = %+v, hostname_history = %+v, want first %s last %s lookback 7", label, got.HistoryWindow, got.HostnameHistory, first, last)
	}
	gotTickets := make([]string, 0, len(got.RecentTickets))
	for _, ticket := range got.RecentTickets {
		gotTickets = append(gotTickets, ticket.ID)
	}
	if !slices.Equal(gotTickets, want.tickets) {
		t.Errorf("%s recent_tickets = %v, want %v", label, gotTickets, want.tickets)
	}
	wantEvents := entered
	if want.exited {
		wantEvents++
	}
	var gotEntered, gotExited int
	for _, event := range got.Events {
		switch {
		case strings.Contains(event, " - "+history.ENTERED_BREAKFIX+": "+want.triageClass):
			gotEntered++
		case strings.HasSuffix(event, " - "+history.EXITED_BREAKFIX):
			gotExited++
		}
	}
	if len(got.Events) != wantEvents || gotEntered != entered || (gotExited == 1) != want.exited {
		t.Errorf("%s events = %q, want %d entries of %s and exited=%v", label, got.Events, entered, want.triageClass, want.exited)
	}
}

// checkRecidivist asserts one recidivist result is the tenant's own outcome
// under the tenant's own threshold.
func checkRecidivist(t *testing.T, tn *isoTenant, node string, got mcpserver.RecidivistCheckResult) {
	t.Helper()
	want := tn.nodes[node]
	label := tn.id + "/" + node + " recidivist"
	if got.ClusterID != isoCluster || got.RecidivistIDField != "hostname" || got.RecidivistID != node {
		t.Errorf("%s identity = %s/%s/%s", label, got.ClusterID, got.RecidivistIDField, got.RecidivistID)
	}
	if got.IsRecidivist != want.isRecidivist || got.FailureCount != len(want.tickets) ||
		got.TotalFailureThreshold != tn.threshold || got.RepeatFailureThreshold != tn.sameClass ||
		got.RepeatClass != tn.repeatClass(node) || got.TimeWindowDuration != isoWindow.String() {
		t.Errorf("%s = {is:%v count:%d thresholds:%d/%d class:%q window:%s}, want {is:%v count:%d thresholds:%d/%d class:%q window:%s}",
			label, got.IsRecidivist, got.FailureCount, got.TotalFailureThreshold, got.RepeatFailureThreshold, got.RepeatClass, got.TimeWindowDuration,
			want.isRecidivist, len(want.tickets), tn.threshold, tn.sameClass, tn.repeatClass(node), isoWindow)
	}
	gotTimes := make([]string, 0, len(got.FailureHistory))
	for _, entry := range got.FailureHistory {
		if entry.TriageClass != want.triageClass {
			t.Errorf("%s failure history entry is not this tenant's: %+v", label, entry)
		}
		gotTimes = append(gotTimes, entry.Timestamp)
	}
	slices.Sort(gotTimes)
	if wantTimes := tn.rowTimes(node)[:len(want.tickets)]; !slices.Equal(gotTimes, wantTimes) {
		t.Errorf("%s failure_history timestamps = %v, want %v", label, gotTimes, wantTimes)
	}
}

// checkNoForeignData fails if body names data of any tenant other than
// allowed (nil allows none). It reads the body as a client would: the raw
// bytes, the JSON body or each SSE data payload, every JSON string decoded
// from its escapes, and any JSON nested in a string, such as a tool's text.
func (fx *isoFixture) checkNoForeignData(t *testing.T, label, contentType string, body []byte, allowed *isoTenant) {
	t.Helper()
	texts := isoWireTexts(contentType, body)
	for _, tn := range fx.all {
		if allowed != nil && tn.uuid == allowed.uuid {
			continue
		}
		for _, needle := range tn.needles() {
			for _, text := range texts {
				if strings.Contains(text, needle) {
					t.Errorf("%s: response discloses %s data %q", label, tn.id, needle)
					break
				}
			}
		}
	}
}

// isoWireTexts returns body and every text a client can decode from it.
func isoWireTexts(contentType string, body []byte) []string {
	var texts []string
	var add func(text string)
	var walk func(value any)
	add = func(text string) {
		texts = append(texts, text)
		var value any
		if json.Unmarshal([]byte(text), &value) == nil {
			walk(value)
		}
	}
	walk = func(value any) {
		switch v := value.(type) {
		case string:
			add(v)
		case []any:
			for _, item := range v {
				walk(item)
			}
		case map[string]any:
			for key, item := range v {
				texts = append(texts, key)
				walk(item)
			}
		}
	}
	add(string(body))
	if events, err := isoEvents(contentType, body); err == nil {
		for _, event := range events {
			add(string(event))
		}
	}
	return texts
}

// authorized runs a tool call that must succeed and reach PostgreSQL; post
// checks that it returned none of another tenant's data.
func (fx *isoFixture) authorized(t *testing.T, c *isoClient, tn *isoTenant, tool string, out any, ids ...string) {
	t.Helper()
	if c.allowed != tn {
		t.Fatalf("%s %s (%s): client does not allow exactly this tenant", tn.id, tool, c.sel)
	}
	before := fx.queries.n.Load()
	c.call(tool, isoArgs(tool, ids...), out)
	if fx.queries.n.Load() == before {
		t.Errorf("%s %s (%s): no node_history query reached PostgreSQL", tn.id, tool, c.sel)
	}
}

// exerciseAllTools runs all four tools, single and batch, and asserts every
// result is the tenant's own.
func (fx *isoFixture) exerciseAllTools(t *testing.T, c *isoClient, tn *isoTenant) {
	t.Helper()
	for _, node := range isoNodes {
		var single mcpserver.NodeHistoryResult
		fx.authorized(t, c, tn, "node_history", &single, node)
		checkNodeHistory(t, tn, node, single)

		var check mcpserver.RecidivistCheckResult
		fx.authorized(t, c, tn, "recidivist_check", &check, node)
		checkRecidivist(t, tn, node, check)
	}

	var historyBatch mcpserver.NodeHistoryBatchResult
	fx.authorized(t, c, tn, "node_history_batch", &historyBatch, isoNodes...)
	if len(historyBatch.Errors) != 0 || len(historyBatch.Results) != len(isoNodes) {
		t.Fatalf("%s node_history_batch (%s) = %d results, errors %+v", tn.id, c.sel, len(historyBatch.Results), historyBatch.Errors)
	}
	for i, item := range historyBatch.Results {
		if item.Identifier != isoNodes[i] || item.IdentifierType != "hostname" {
			t.Errorf("%s node_history_batch[%d] = %s/%s", tn.id, i, item.Identifier, item.IdentifierType)
		}
		checkNodeHistory(t, tn, isoNodes[i], item.Data)
	}

	var recidivistBatch mcpserver.RecidivistCheckBatchResult
	fx.authorized(t, c, tn, "recidivist_check_batch", &recidivistBatch, isoNodes...)
	if len(recidivistBatch.Results) != len(isoNodes) {
		t.Fatalf("%s recidivist_check_batch (%s) = %d results", tn.id, c.sel, len(recidivistBatch.Results))
	}
	for _, node := range isoNodes {
		checkRecidivist(t, tn, node, recidivistBatch.Results[node])
	}
}

// isoDenial names the layer that must refuse a request. Each layer answers
// differently, so a refusal by the wrong layer fails the check.
type isoDenial int

const (
	// deniedByRBAC: the tenant's role mapping withholds mcp:read.
	deniedByRBAC isoDenial = iota
	// deniedBySessionOwner: the session guard rejects another caller's session.
	deniedBySessionOwner
	// deniedUnknownSession: the selected tenant's MCP handler never minted the session.
	deniedUnknownSession
)

// check requires the refusal's exact status and body.
func (d isoDenial) check(t *testing.T, label string, resp isoResponse) {
	t.Helper()
	switch d {
	case deniedByRBAC:
		if err := isoRBACBody(resp.contentType, resp.body); resp.status != http.StatusForbidden || err != nil {
			t.Errorf("%s = HTTP %d %s %q (%v), want RBAC 403 forbidden %s", label, resp.status, resp.contentType, resp.body, err, rbac.ScopeMCPRead)
		}
	case deniedBySessionOwner:
		if resp.status != http.StatusForbidden || string(resp.body) != "MCP session belongs to a different caller\n" {
			t.Errorf("%s = HTTP %d %q, want session-owner 403", label, resp.status, resp.body)
		}
	case deniedUnknownSession:
		if resp.status != http.StatusNotFound || string(resp.body) != "session not found\n" {
			t.Errorf("%s = HTTP %d %q, want unknown-session 404", label, resp.status, resp.body)
		}
	}
}

// isoRBACBody requires the RBAC refusal body: JSON with exactly error
// "forbidden" and scope mcp:read.
func isoRBACBody(contentType string, body []byte) error {
	if contentType != "application/json" {
		return fmt.Errorf("content type %q", contentType)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		return err
	}
	if len(got) != 2 || got["error"] != "forbidden" || got["scope"] != rbac.ScopeMCPRead {
		return fmt.Errorf("refusal %v", got)
	}
	return nil
}

// expectDenied sends every tool call and tools/list through c, which must
// allow no tenant, and requires the given refusal, no tenant data and no
// protected read.
func (fx *isoFixture) expectDenied(t *testing.T, label string, c *isoClient, denial isoDenial) {
	t.Helper()
	if c.allowed != nil {
		t.Fatalf("%s: a denied client must allow no tenant", label)
	}
	for _, tool := range isoTools {
		before := fx.queries.n.Load()
		resp, _ := c.rpc("tools/call", map[string]any{"name": tool, "arguments": isoArgs(tool, isoNodes...)})
		denial.check(t, label+" "+tool, resp)
		if fx.queries.n.Load() != before {
			t.Errorf("%s %s: denied request reached PostgreSQL", label, tool)
		}
	}
	before := fx.queries.n.Load()
	resp, _ := c.rpc("tools/list", map[string]any{})
	denial.check(t, label+" tools/list", resp)
	if fx.queries.n.Load() != before {
		t.Errorf("%s tools/list: denied request reached PostgreSQL", label)
	}
}

func TestMCPTenantIsolation(t *testing.T) {
	fx := newIsoFixture(t)
	alpha, bravo, deflt := fx.alpha, fx.bravo, fx.deflt
	selAlpha := isoSelector{query: alpha.id}
	selBravo := isoSelector{query: bravo.id}

	t.Run("caller AB reads each tenant's own data", func(t *testing.T) {
		fx.exerciseAllTools(t, fx.client(t, isoTokenAB, selAlpha, alpha).mustInitialize(), alpha)
		fx.exerciseAllTools(t, fx.client(t, isoTokenAB, selBravo, bravo).mustInitialize(), bravo)
		fx.exerciseAllTools(t, fx.client(t, isoTokenAB, isoSelector{}, deflt).mustInitialize(), deflt)
	})

	t.Run("history summaries do not count detections", func(t *testing.T) {
		// The summary reports alpha node 1's recurrence without recording it;
		// recidivist_check still records it, which shows the counter is live.
		c := fx.client(t, isoTokenAB, selAlpha, alpha).mustInitialize()
		before := fx.detections(t)
		for _, tool := range isoHistoryTools {
			checkNodeHistory(t, alpha, isoNode1, c.nodeHistory(tool, isoArgs(tool, isoNode1)))
		}
		if after := fx.detections(t); after != before {
			t.Errorf("node_history reads recorded %d detections, want 0", after-before)
		}
		var check mcpserver.RecidivistCheckResult
		fx.authorized(t, c, alpha, "recidivist_check", &check, isoNode1)
		if after := fx.detections(t); after != before+1 {
			t.Errorf("recidivist_check recorded %d detections, want 1", after-before)
		}
	})

	t.Run("history summary is judged as of as_of_time", func(t *testing.T) {
		// Alpha node 1 reaches repeat_failures only with its third failure,
		// 60 minutes after its first. A cutoff between the second and third
		// must not count the third.
		n1 := alpha.nodes[isoNode1]
		if !n1.isRecidivist || len(n1.tickets) != alpha.threshold || alpha.repeatClass(isoNode1) != "" {
			t.Fatalf("fixture precondition: alpha %s must reach repeat_failures with its last failure only", isoNode1)
		}
		cutoff := alpha.start.Add(45 * time.Minute).UTC().Format(time.RFC3339)
		c := fx.client(t, isoTokenAB, selAlpha, alpha).mustInitialize()
		for _, tool := range isoHistoryTools {
			args := isoArgs(tool, isoNode1)
			args["as_of_time"] = cutoff
			if got := c.nodeHistory(tool, args); got.Summary.TotalBreakfixEntries != 2 || got.Summary.IsRecidivist {
				t.Errorf("%s as of %s = %+v, want 2 entries and no recurrence", tool, cutoff, got.Summary)
			}
			// Half a microsecond after the last stored failure still
			// includes that failure under PostgreSQL timestamp precision.
			args["as_of_time"] = alpha.start.Add(time.Hour + 500*time.Nanosecond).Format(time.RFC3339Nano)
			if got := c.nodeHistory(tool, args); got.Summary.TotalBreakfixEntries != len(n1.tickets) || !got.Summary.IsRecidivist {
				t.Errorf("%s just after threshold-crossing row: %+v", tool, got.Summary)
			}
		}
	})

	t.Run("tenant selection is query over header over default", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			sel  isoSelector
			want *isoTenant
		}{
			{"query alpha beats header bravo", isoSelector{query: alpha.id, header: bravo.uuid.String()}, alpha},
			{"query bravo beats header alpha", isoSelector{query: bravo.id, header: alpha.uuid.String()}, bravo},
			{"header bravo beats default", isoSelector{header: bravo.uuid.String()}, bravo},
			{"header alpha beats default", isoSelector{header: alpha.uuid.String()}, alpha},
			{"no selector uses default", isoSelector{}, deflt},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := fx.client(t, isoTokenAB, tc.sel, tc.want).mustInitialize()
				var check mcpserver.RecidivistCheckResult
				fx.authorized(t, c, tc.want, "recidivist_check", &check, isoNode1)
				checkRecidivist(t, tc.want, isoNode1, check)
				var nodeHistory mcpserver.NodeHistoryResult
				fx.authorized(t, c, tc.want, "node_history", &nodeHistory, isoNode1)
				checkNodeHistory(t, tc.want, isoNode1, nodeHistory)
			})
		}
	})

	t.Run("caller A-only reads alpha and nothing else", func(t *testing.T) {
		fx.exerciseAllTools(t, fx.client(t, isoTokenA, selAlpha, alpha).mustInitialize(), alpha)
		// A header naming bravo cannot pull the caller off the query's tenant.
		fx.exerciseAllTools(t, fx.client(t, isoTokenA, isoSelector{query: alpha.id, header: bravo.uuid.String()}, alpha).mustInitialize(), alpha)

		for _, tc := range []struct {
			name string
			sel  isoSelector
		}{
			{"query bravo", selBravo},
			{"header bravo", isoSelector{header: bravo.uuid.String()}},
			{"query bravo beats header alpha", isoSelector{query: bravo.id, header: alpha.uuid.String()}},
			{"default tenant", isoSelector{}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := fx.client(t, isoTokenA, tc.sel, nil)
				before := fx.queries.n.Load()
				resp := c.initialize()
				deniedByRBAC.check(t, "A-only initialize "+tc.name, resp)
				if resp.sessionID != "" || fx.queries.n.Load() != before {
					t.Errorf("A-only initialize %s minted session %q or reached PostgreSQL", tc.name, resp.sessionID)
				}
				fx.expectDenied(t, "A-only "+tc.name, c, deniedByRBAC)
			})
		}
	})

	t.Run("reused sessions disclose nothing across tenants or callers", func(t *testing.T) {
		abAlpha := fx.client(t, isoTokenAB, selAlpha, alpha).mustInitialize()
		abBravo := fx.client(t, isoTokenAB, selBravo, bravo).mustInitialize()
		abDefault := fx.client(t, isoTokenAB, isoSelector{}, deflt).mustInitialize()
		aAlpha := fx.client(t, isoTokenA, selAlpha, alpha).mustInitialize()

		for _, tc := range []struct {
			name      string
			tok       string
			sel       isoSelector
			sessionID string
			denial    isoDenial
		}{
			// Each tenant's MCP handler owns its session table.
			{"AB alpha session sent to bravo", isoTokenAB, selBravo, abAlpha.sessionID, deniedUnknownSession},
			{"AB bravo session sent to alpha", isoTokenAB, selAlpha, abBravo.sessionID, deniedUnknownSession},
			{"AB default session sent to alpha", isoTokenAB, selAlpha, abDefault.sessionID, deniedUnknownSession},
			{"AB alpha session sent to default", isoTokenAB, isoSelector{}, abAlpha.sessionID, deniedUnknownSession},
			{"AB alpha session with header bravo", isoTokenAB, isoSelector{header: bravo.uuid.String()}, abAlpha.sessionID, deniedUnknownSession},
			{"A-only sends AB bravo session to alpha", isoTokenA, selAlpha, abBravo.sessionID, deniedUnknownSession},
			{"AB sends A-only alpha session to bravo", isoTokenAB, selBravo, aAlpha.sessionID, deniedUnknownSession},
			// The session guard binds a session to the caller that opened it.
			{"A-only replays AB alpha session", isoTokenA, selAlpha, abAlpha.sessionID, deniedBySessionOwner},
			{"AB replays A-only alpha session", isoTokenAB, selAlpha, aAlpha.sessionID, deniedBySessionOwner},
			// RBAC refuses before any session lookup: without it the first
			// case would be a 404 and the second a session-owner 403.
			{"A-only sends own alpha session to bravo", isoTokenA, selBravo, aAlpha.sessionID, deniedByRBAC},
			{"A-only replays AB bravo session on bravo", isoTokenA, selBravo, abBravo.sessionID, deniedByRBAC},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := fx.client(t, tc.tok, tc.sel, nil)
				c.sessionID = tc.sessionID
				c.nextID = 100
				fx.expectDenied(t, tc.name, c, tc.denial)
			})
		}

		// Refused replays leave the owners' sessions working on their tenant.
		fx.exerciseAllTools(t, abAlpha, alpha)
		fx.exerciseAllTools(t, abBravo, bravo)
		fx.exerciseAllTools(t, abDefault, deflt)
		fx.exerciseAllTools(t, aAlpha, alpha)
	})

	t.Run("named QA inputs", func(t *testing.T) {
		older, newer, diagnosed := isoQATimes(fx.now)
		rfc := func(at time.Time) string { return at.UTC().Format(time.RFC3339) }
		qaArgs := func(extra map[string]any) map[string]any {
			args := map[string]any{"identifier": isoQANode, "identifier_type": "hostname", "cluster_id": isoCluster}
			maps.Copy(args, extra)
			return args
		}

		t.Run("default seven-day window and summary", func(t *testing.T) {
			for _, tn := range []*isoTenant{alpha, bravo} {
				c := fx.client(t, isoTokenAB, isoSelector{header: tn.uuid.String()}, tn).mustInitialize()
				var got mcpserver.NodeHistoryResult
				c.call("node_history", qaArgs(nil), &got)
				if got.HostName != isoQANode || got.SerialNumber != isoQASerial || got.HistoryWindow.LookbackDays != 7 ||
					got.HistoryWindow.FirstSeen != rfc(older) || got.HistoryWindow.LastSeen != rfc(diagnosed) || len(got.Events) != 3 ||
					got.Summary.TotalBreakfixEntries != 2 || got.Summary.IsRecidivist {
					t.Errorf("%s %s = %+v, want 3 events, 2 entries from %s to %s, not a recidivist", tn.id, isoQANode, got, rfc(older), rfc(diagnosed))
				}
			}
		})

		t.Run("include flags are omitted by default and independent", func(t *testing.T) {
			sections := map[string]string{"include_tickets": "recent_tickets", "include_diagnostics": "diagnostics", "include_failure_details": "failure_details"}
			for _, tn := range []*isoTenant{alpha, bravo} {
				qa := tn.qa
				c := fx.client(t, isoTokenAB, isoSelector{header: tn.uuid.String()}, tn).mustInitialize()
				for _, flag := range []string{"", "include_tickets", "include_diagnostics", "include_failure_details"} {
					extra := map[string]any{}
					if flag != "" {
						extra[flag] = true
					}
					var got mcpserver.NodeHistoryResult
					text := c.call("node_history", qaArgs(extra), &got)
					var wire map[string]json.RawMessage
					if err := json.Unmarshal([]byte(text), &wire); err != nil {
						t.Fatalf("decode node_history text: %v", err)
					}
					for f, key := range sections {
						if _, present := wire[key]; present != (f == flag) {
							t.Errorf("%s flag %q: %s present=%v", tn.id, flag, key, present)
						}
					}
					switch flag {
					case "include_tickets":
						if len(got.RecentTickets) != 2 || got.RecentTickets[0].ID != qa.oldTicket || got.RecentTickets[1].ID != qa.newTicket {
							t.Errorf("%s recent_tickets = %+v, want %s then %s", tn.id, got.RecentTickets, qa.oldTicket, qa.newTicket)
						}
					case "include_diagnostics":
						want := mcpserver.NodeHistoryDiagnosticEntry{Timestamp: rfc(diagnosed), Type: qa.component, Result: qa.reason}
						if len(got.Diagnostics) != 1 || got.Diagnostics[0] != want {
							t.Errorf("%s diagnostics = %+v, want %+v", tn.id, got.Diagnostics, want)
						}
					case "include_failure_details":
						// call matched each detail to the tenant's stored row.
						if len(got.FailureDetails) != 2 || got.FailureDetails[0].OccurredAt != rfc(older) || got.FailureDetails[1].OccurredAt != rfc(newer) {
							t.Errorf("%s failure_details = %+v, want the failures at %s and %s", tn.id, got.FailureDetails, rfc(older), rfc(newer))
						}
					}
				}
			}
		})

		t.Run("lookback bounds the counted failures", func(t *testing.T) {
			c := fx.client(t, isoTokenAB, selAlpha, alpha).mustInitialize()
			for days, want := range map[int]int{1: 1, 7: 2, 14: 3} {
				for _, tool := range isoHistoryTools {
					args := qaArgs(map[string]any{"lookback_days": days})
					if tool == "node_history_batch" {
						delete(args, "identifier")
						args["identifiers"] = []string{isoQANode}
					}
					got := c.nodeHistory(tool, args)
					wantRecidivist := want >= alpha.threshold
					if got.HistoryWindow.LookbackDays != days || got.Summary.TotalBreakfixEntries != want || got.Summary.IsRecidivist != wantRecidivist {
						t.Errorf("%s %d days: window %+v, summary %+v; want %d failures, recidivist=%v", tool, days, got.HistoryWindow, got.Summary, want, wantRecidivist)
					}
				}
			}
		})

		t.Run("a batch of known and unseen identifiers", func(t *testing.T) {
			c := fx.client(t, isoTokenAB, selAlpha, alpha).mustInitialize()
			// The serial is alpha's and bravo's: alpha's two failures alone
			// stay below its threshold, with bravo's they would not.
			var bySerial mcpserver.NodeHistoryBatchResult
			c.call("node_history_batch", map[string]any{"identifiers": []string{isoQASerial, isoUnseenSerial}, "identifier_type": "serial", "cluster_id": isoCluster, "include_tickets": true}, &bySerial)
			if len(bySerial.Results) != 1 || len(bySerial.Errors) != 1 {
				t.Fatalf("serial batch = %+v, want one result and one error", bySerial)
			}
			known := bySerial.Results[0]
			if known.Identifier != isoQASerial || known.Data.HostName != isoQANode || known.Data.Summary.TotalBreakfixEntries != 2 ||
				known.Data.Summary.IsRecidivist || len(known.Data.RecentTickets) != 2 || known.Data.RecentTickets[1].ID != alpha.qa.newTicket {
				t.Errorf("serial batch known result = %+v", known)
			}
			if bySerial.Errors[0].Identifier != isoUnseenSerial || bySerial.Errors[0].Error == "" {
				t.Errorf("serial batch error = %+v, want one for %s", bySerial.Errors[0], isoUnseenSerial)
			}

			// An unseen hostname: record whether it is an empty result or
			// an error entry; the known hostname must be complete.
			var byHost mcpserver.NodeHistoryBatchResult
			c.call("node_history_batch", map[string]any{"identifiers": []string{isoQANode, isoQuietNode}, "identifier_type": "hostname", "cluster_id": isoCluster}, &byHost)
			var knownHosts, unseenHosts int
			for _, item := range byHost.Results {
				switch {
				case item.Identifier == isoQANode && item.Data.Summary.TotalBreakfixEntries == 2:
					knownHosts++
				case item.Identifier == isoQuietNode && len(item.Data.Events) == 0 && item.Data.Summary.TotalBreakfixEntries == 0:
					unseenHosts++
					t.Logf("unseen hostname %s: empty successful result", isoQuietNode)
				}
			}
			for _, item := range byHost.Errors {
				if item.Identifier == isoQuietNode && item.Error != "" {
					unseenHosts++
					t.Logf("unseen hostname %s: error entry %q", isoQuietNode, item.Error)
				}
			}
			if knownHosts != 1 || unseenHosts != 1 || len(byHost.Results)+len(byHost.Errors) != 2 {
				t.Errorf("hostname batch = %+v", byHost)
			}
		})

		t.Run("explicit thresholds and a failure-free node", func(t *testing.T) {
			c := fx.client(t, isoTokenAB, selAlpha, alpha).mustInitialize()
			var quiet mcpserver.RecidivistCheckResult
			text := c.call("recidivist_check", map[string]any{"identifier": isoQuietNode, "identifier_type": "hostname", "cluster_id": isoCluster,
				"time_window": "48h", "total_failure_threshold": 8, "repeat_failure_threshold": 4}, &quiet)
			if quiet.IsRecidivist || quiet.FailureCount != 0 || len(quiet.FailureHistory) != 0 || quiet.TotalFailureThreshold != 8 ||
				quiet.RepeatFailureThreshold != 4 || quiet.TimeWindowDuration != (48*time.Hour).String() || quiet.RecidivistID != isoQuietNode {
				t.Errorf("failure-free override = %+v", quiet)
			}
			var wire map[string]json.RawMessage
			if err := json.Unmarshal([]byte(text), &wire); err != nil {
				t.Fatalf("decode recidivist_check text: %v", err)
			}
			for _, key := range []string{"failure_count", "is_recidivist", "failure_history", "repeat_class", "total_failure_threshold", "repeat_failure_threshold", "time_window_duration"} {
				if _, ok := wire[key]; !ok {
					t.Errorf("failure-free result omits %s: %s", key, text)
				}
			}

			// The same history flips verdict with the thresholds alone.
			for _, tc := range []struct {
				name      string
				overrides map[string]any
				want      bool
				class     string
			}{
				{"tenant thresholds", nil, false, ""},
				{"total threshold 2", map[string]any{"total_failure_threshold": 2}, true, ""},
				{"same-class threshold 2", map[string]any{"total_failure_threshold": 9, "repeat_failure_threshold": 2}, true, alpha.qa.triageClass},
			} {
				for _, idType := range []string{"hostname", "serial"} {
					args := map[string]any{"identifier": isoQANode, "identifier_type": idType, "cluster_id": isoCluster}
					if idType == "serial" {
						args["identifier"] = isoQASerial
					}
					maps.Copy(args, tc.overrides)
					var got mcpserver.RecidivistCheckResult
					c.call("recidivist_check", args, &got)
					if got.IsRecidivist != tc.want || got.FailureCount != 2 || got.RepeatClass != tc.class {
						t.Errorf("%s by %s = {is:%v count:%d class:%q}, want {%v 2 %q}", tc.name, idType, got.IsRecidivist, got.FailureCount, got.RepeatClass, tc.want, tc.class)
					}
				}
			}
		})

		t.Run("recurrence batch judges every identifier by its tenant", func(t *testing.T) {
			ids := []string{isoQANode, isoQuietNode, "second-failure-free-node", isoNode1}
			for _, tn := range []*isoTenant{alpha, bravo} {
				c := fx.client(t, isoTokenAB, isoSelector{header: tn.uuid.String()}, tn).mustInitialize()
				// Pointers distinguish a field omitted from the wire from false,
				// zero or an empty array on a failure-free node.
				var batch struct {
					Results map[string]struct {
						Identifier string                           `json:"recidivist_id"`
						Recidivist *bool                            `json:"is_recidivist"`
						Count      *int                             `json:"failure_count"`
						History    *[]mcpserver.FailureHistoryEntry `json:"failure_history"`
						Threshold  int                              `json:"total_failure_threshold"`
					} `json:"results"`
				}
				c.call("recidivist_check_batch", map[string]any{"identifiers": ids, "identifier_type": "hostname", "cluster_id": isoCluster}, &batch)
				if len(batch.Results) != len(ids) {
					t.Fatalf("%s batch = %d results, want %d", tn.id, len(batch.Results), len(ids))
				}
				wantCounts := map[string]int{isoQANode: 2, isoNode1: len(tn.nodes[isoNode1].tickets)}
				for _, id := range ids {
					got := batch.Results[id]
					wantRecidivist := id == isoNode1 && tn.nodes[id].isRecidivist
					if got.Identifier != id || got.Recidivist == nil || *got.Recidivist != wantRecidivist || got.Count == nil || *got.Count != wantCounts[id] ||
						got.History == nil || len(*got.History) != wantCounts[id] || got.Threshold != tn.threshold {
						t.Errorf("%s batch %s = %+v; want recidivist=%v, %d failures and threshold %d", tn.id, id, got, wantRecidivist, wantCounts[id], tn.threshold)
					}
				}
			}
		})
	})
}

// TestMCPRoutesTheAuthorizedTenant checks that MCP serves the tenant whose
// role mapping authorized the request and that RBAC refuses before the
// tenant's modules are built.
func TestMCPRoutesTheAuthorizedTenant(t *testing.T) {
	ctx := t.Context()
	storePool := dbtest.NewMaestroTestDB(t)
	tenantStore := tenantstore.NewPgxTenantStore(storePool)

	// target's valid ID is shadow's UUID. Routing that looked target up
	// again by its ID would serve shadow's modules and thresholds, while
	// SQL still read target's rows.
	shadow := &isoTenant{
		id: "tenant-shadow", uuid: uuid.New(), threshold: 1, readers: []string{isoGroupAB}, offset: 3 * time.Second,
		nodes: map[string]isoNodeData{
			isoNode1: {marker: "marker-shadow-n1", triageClass: "shadow-xid", tickets: []string{"SHADOW-101"}, isRecidivist: true},
			isoNode2: {marker: "marker-shadow-n2", triageClass: "shadow-ecc", tickets: []string{"SHADOW-201"}, isRecidivist: true},
		},
	}
	target := &isoTenant{
		id: shadow.uuid.String(), uuid: uuid.New(), threshold: 2, readers: []string{isoGroupA}, offset: 11 * time.Second,
		rowTag: "tenant-target",
		nodes: map[string]isoNodeData{
			isoNode1: {marker: "marker-target-n1", triageClass: "target-xid", tickets: []string{"TARGET-101", "TARGET-102"}, isRecidivist: true},
			isoNode2: {marker: "marker-target-n2", triageClass: "target-pcie", tickets: []string{"TARGET-201"}, exited: true},
		},
	}
	// switchA is a tenant's first config; switchB, activated later, is the
	// same tenant with a higher threshold, under which node 1 is no longer a
	// recidivist.
	switchA := &isoTenant{
		id: "tenant-switch", uuid: uuid.New(), threshold: 2, readers: []string{isoGroupA}, offset: 23 * time.Second,
		nodes: map[string]isoNodeData{
			isoNode1: {marker: "marker-switch-n1", triageClass: "switch-xid", tickets: []string{"SWITCH-101", "SWITCH-102"}, isRecidivist: true},
			isoNode2: {marker: "marker-switch-n2", triageClass: "switch-ecc", tickets: []string{"SWITCH-201"}, exited: true},
		},
	}
	for _, tn := range []*isoTenant{shadow, target, switchA} {
		if err := tenantStore.UpsertDefaultTenant(ctx, tn.uuid, tn.id, tn.configTOML()); err != nil {
			t.Fatalf("create tenant %s: %v", tn.id, err)
		}
	}
	// broken's config names a file that does not exist: building its
	// modules fails, while its role mapping, read without resolving
	// placeholders, loads.
	const brokenID = "tenant-broken"
	brokenTOML := fmt.Sprintf("datacenter = \"{file:%s}\"\n\n[modules.history]\n\n[rbac]\ndefault_role = \"no-access\"\n\n[[rbac.group_mappings]]\ngroup = %q\nrole = \"viewer\"\n",
		filepath.Join(t.TempDir(), "missing"), isoGroupAB)
	if err := tenantStore.UpsertDefaultTenant(ctx, uuid.New(), brokenID, brokenTOML); err != nil {
		t.Fatalf("create tenant %s: %v", brokenID, err)
	}
	// historyOnly loads the history module without recidivism; both callers
	// read it.
	historyOnlyUUID := uuid.New()
	historyOnlyTOML := fmt.Sprintf("datacenter = \"dc-history-only\"\n\n[modules.history]\n\n[rbac]\ndefault_role = \"no-access\"\n\n[[rbac.group_mappings]]\ngroup = %q\nrole = \"viewer\"\n\n[[rbac.group_mappings]]\ngroup = %q\nrole = \"viewer\"\n",
		isoGroupA, isoGroupAB)
	if err := tenantStore.UpsertDefaultTenant(ctx, historyOnlyUUID, "tenant-history-only", historyOnlyTOML); err != nil {
		t.Fatalf("create tenant history-only: %v", err)
	}
	seed := isoSeeder(t, storePool)
	seedStart := time.Now().UTC().Add(-6 * time.Hour)
	for _, tn := range []*isoTenant{shadow, target, switchA} {
		seedIsoHistory(t, seed, tn, seedStart)
	}

	fx := &isoFixture{queries: &isoQueryCounter{}, all: []*isoTenant{shadow, target, switchA}}
	newIsoServer(t, storePool, fx)
	fx.rows = loadIsoRows(t, storePool)

	t.Run("a broken tenant's modules are not built for a denied caller", func(t *testing.T) {
		for _, path := range []string{isoMCPPath, isoMCPPath + "/"} {
			c := fx.client(t, isoTokenA, isoSelector{query: brokenID}, nil)
			c.path = path
			before := fx.queries.n.Load()
			resp := c.initialize()
			deniedByRBAC.check(t, "A-only initialize on "+path, resp)
			if resp.sessionID != "" || fx.queries.n.Load() != before {
				t.Errorf("A-only initialize on %s minted session %q or reached PostgreSQL", path, resp.sessionID)
			}
			fx.expectDenied(t, "A-only on "+path, c, deniedByRBAC)
		}
		// The same caller can read both tenants, but shadow's session cannot
		// open the broken tenant's modules or query its protected data.
		owner := fx.client(t, isoTokenAB, isoSelector{header: shadow.uuid.String()}, shadow).mustInitialize()
		replay := fx.client(t, isoTokenAB, isoSelector{query: brokenID}, nil)
		replay.sessionID = owner.sessionID
		fx.expectDenied(t, "replay on a cold tenant", replay, deniedUnknownSession)
		fx.exerciseAllTools(t, owner, shadow)

		// The caller it maps to viewer reaches the build, which fails.
		resp := fx.client(t, isoTokenAB, isoSelector{query: brokenID}, nil).initialize()
		if resp.status != http.StatusInternalServerError || resp.sessionID != "" {
			t.Errorf("AB initialize on %s = HTTP %d session %q, want 500 from the failed module build", brokenID, resp.status, resp.sessionID)
		}
	})

	t.Run("a tenant selected by UUID is served its own modules", func(t *testing.T) {
		for _, sel := range []isoSelector{{query: target.uuid.String()}, {header: target.uuid.String()}} {
			fx.exerciseAllTools(t, fx.client(t, isoTokenA, sel, target).mustInitialize(), target)
		}
		// target's ID selects shadow: selectors resolve UUIDs first, and
		// shadow's role mapping refuses the caller.
		c := fx.client(t, isoTokenA, isoSelector{query: target.id}, nil)
		deniedByRBAC.check(t, "A-only initialize by target's ID", c.initialize())
		fx.exerciseAllTools(t, fx.client(t, isoTokenAB, isoSelector{query: shadow.id}, shadow).mustInitialize(), shadow)
	})

	t.Run("tools/list names exactly the tenant's tools", func(t *testing.T) {
		list := func(c *isoClient) []string {
			t.Helper()
			resp, id := c.rpc("tools/list", map[string]any{})
			var got struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			}
			c.result(resp, id, &got)
			names := make([]string, 0, len(got.Tools))
			for _, tool := range got.Tools {
				names = append(names, tool.Name)
			}
			slices.Sort(names)
			return names
		}
		onTarget := fx.client(t, isoTokenA, isoSelector{header: target.uuid.String()}, target).mustInitialize()
		onHistoryOnly := fx.client(t, isoTokenA, isoSelector{header: historyOnlyUUID.String()}, nil).mustInitialize()
		if got := list(onTarget); !slices.Equal(got, isoTools) {
			t.Errorf("target tools/list = %v, want %v", got, isoTools)
		}
		if got := list(onHistoryOnly); !slices.Equal(got, isoHistoryTools) {
			t.Errorf("history-only tools/list = %v, want %v", got, isoHistoryTools)
		}
		// A tool the tenant does not register is refused before any read.
		for _, tool := range []string{"recidivist_check", "recidivist_check_batch"} {
			before := fx.queries.n.Load()
			resp, id := onHistoryOnly.rpc("tools/call", map[string]any{"name": tool, "arguments": isoArgs(tool, isoNode1)})
			events, err := isoEvents(resp.contentType, resp.body)
			var msg map[string]json.RawMessage
			if err != nil || resp.status != http.StatusOK || len(events) != 1 || json.Unmarshal(events[0], &msg) != nil ||
				string(msg["id"]) != strconv.Itoa(id) || msg["result"] != nil || !strings.Contains(string(msg["error"]), "unknown tool") {
				t.Errorf("history-only tools/call %s = HTTP %d %q (%v), want an unknown-tool error", tool, resp.status, resp.body, err)
			}
			if fx.queries.n.Load() != before {
				t.Errorf("history-only tools/call %s reached PostgreSQL", tool)
			}
		}
		// The history-only session lists nothing for another caller or on
		// another tenant, and still lists for its owner.
		for _, tc := range []struct {
			name   string
			tok    string
			sel    isoSelector
			denial isoDenial
		}{
			{"replayed by another caller", isoTokenAB, isoSelector{header: historyOnlyUUID.String()}, deniedBySessionOwner},
			{"sent to target", isoTokenA, isoSelector{header: target.uuid.String()}, deniedUnknownSession},
		} {
			c := fx.client(t, tc.tok, tc.sel, nil)
			c.sessionID = onHistoryOnly.sessionID
			c.nextID = 100
			fx.expectDenied(t, "history-only session "+tc.name, c, tc.denial)
		}
		if got := list(onHistoryOnly); !slices.Equal(got, isoHistoryTools) {
			t.Errorf("history-only owner tools/list after refused replays = %v, want %v", got, isoHistoryTools)
		}
	})

	t.Run("a request authorized under a replaced config is refused", func(t *testing.T) {
		sel := isoSelector{query: switchA.uuid.String()}
		var check mcpserver.RecidivistCheckResult
		fx.authorized(t, fx.client(t, isoTokenA, sel, switchA).mustInitialize(), switchA, "recidivist_check", &check, isoNode1)
		checkRecidivist(t, switchA, isoNode1, check)

		// The held request stops once its request context, with the tenant
		// config it loaded, is built, before RBAC and routing.
		held := make(chan struct{})
		release := make(chan struct{})
		hook := func(*http.Request) {
			close(held)
			<-release
		}
		body, err := json.Marshal(isoInitialize(1))
		if err != nil {
			t.Fatalf("marshal initialize: %v", err)
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
			fx.serverURL+isoMCPPath+"?"+url.Values{router.TenantQueryParam: {sel.query}}.Encode(), bytes.NewReader(body))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+isoTokenA)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		var heldResp isoResponse
		var heldErr error
		fx.beforeRouting.Store(&hook)
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			resp, err := isoHTTP.Do(req)
			if err != nil {
				heldErr = err
				return
			}
			defer resp.Body.Close()
			heldResp = isoResponse{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), sessionID: resp.Header.Get("Mcp-Session-Id")}
			heldResp.body, heldErr = io.ReadAll(resp.Body)
		}()
		releaseAndJoin := func() {
			fx.beforeRouting.Store(nil)
			select {
			case <-release:
			default:
				close(release)
			}
			<-finished
		}
		defer releaseAndJoin()
		select {
		case <-held:
		case <-finished:
			t.Fatalf("the held request finished without reaching the routing hook: %v", heldErr)
		}

		// Config B, with a higher threshold, becomes active.
		switchB := *switchA
		switchB.threshold = 3
		switchB.nodes = maps.Clone(switchA.nodes)
		n1 := switchB.nodes[isoNode1]
		n1.isRecidivist = false
		switchB.nodes[isoNode1] = n1
		if err := tenantStore.UpsertDefaultTenant(ctx, switchB.uuid, switchB.id, switchB.configTOML()); err != nil {
			t.Fatalf("activate %s config B: %v", switchB.id, err)
		}
		// A session opens on config B while the held request waits.
		onB := fx.client(t, isoTokenA, sel, switchA).mustInitialize()
		check = mcpserver.RecidivistCheckResult{}
		onB.call("recidivist_check", isoArgs("recidivist_check", isoNode1), &check)
		checkRecidivist(t, &switchB, isoNode1, check)

		releaseAndJoin()
		if heldErr != nil {
			t.Fatalf("held initialize: %v", heldErr)
		}
		fx.checkNoForeignData(t, "held initialize", heldResp.contentType, heldResp.body, switchA)
		if heldResp.status != http.StatusServiceUnavailable || heldResp.sessionID != "" {
			t.Errorf("held initialize = HTTP %d session %q %q, want 503 without a session", heldResp.status, heldResp.sessionID, heldResp.body)
		}

		// The refused request left B's session and cached mux in place.
		check = mcpserver.RecidivistCheckResult{}
		onB.call("recidivist_check", isoArgs("recidivist_check", isoNode1), &check)
		checkRecidivist(t, &switchB, isoNode1, check)
	})
}
