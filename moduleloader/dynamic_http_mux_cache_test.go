// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const routingTestInitialize = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"routing-test","version":"1"}}}`

const routingTestInitialized = `{"jsonrpc":"2.0","method":"notifications/initialized"}`

type routingTestConfig struct {
	Value string `toml:"value"`
}

func (routingTestConfig) Validate() error { return nil }

// routingTestGetter serves each tenant's active config, switchable mid-test.
type routingTestGetter struct {
	mu        sync.Mutex
	snapshots map[string]tenant.ConfigSnapshot
	keys      []string
}

func (g *routingTestGetter) set(id int64, value string) tenant.ConfigSnapshot {
	return g.setFor(routingTestTenantUUID.String(), id, value)
}

func (g *routingTestGetter) setFor(key string, id int64, value string) tenant.ConfigSnapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.snapshots == nil {
		g.snapshots = make(map[string]tenant.ConfigSnapshot)
	}
	snapshot := tenant.ConfigSnapshot{
		ConfigRef:  tenant.ConfigRef{ConfigID: id, ConfigSHA: value},
		ConfigTOML: "[modules.routingprobe]\nvalue = \"" + value + "\"\n",
	}
	g.snapshots[key] = snapshot
	return snapshot
}

func (g *routingTestGetter) GetDynamicConfigSnapshot(_ context.Context, tenantID string) (*tenant.ConfigSnapshot, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.keys = append(g.keys, tenantID)
	snapshot, ok := g.snapshots[tenantID]
	if !ok {
		return nil, fmt.Errorf("unknown tenant %q", tenantID)
	}
	return &snapshot, nil
}

func (g *routingTestGetter) GetDynamicConfigSnapshotByRef(context.Context, string, tenant.ConfigRef) (*tenant.ConfigSnapshot, error) {
	panic("routing does not read pinned configs")
}

// routingTestProbe counts tenant module builds and lets a test hold the build
// of one config value until it releases it.
type routingTestProbe struct {
	builds  atomic.Int32
	holdFor string
	entered chan struct{}
	release chan struct{}
}

func (p *routingTestProbe) spec() ModuleSpecConstructor {
	return NewModuleSpec("routingprobe", func(cfg *routingTestConfig, _ *ParsedTOMLConfig, _ ModuleInfra, _ *modules.Loader, _ worker.Worker) (scriptrt.Module, error) {
		p.builds.Add(1)
		if p.holdFor != "" && cfg.Value == p.holdFor {
			close(p.entered)
			<-p.release
		}
		return nil, nil
	})
}

var routingTestTenantUUID = uuid.MustParse("6a1f3c52-0d6e-4a59-9f4e-6f2b4b0a7c11")

// routingTestRequest is an MCP request whose context selected and authorized
// the tenant against configTOML.
func routingTestRequest(configTOML, body, session string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	if session != "" {
		r.Header.Set(mcpSessionHeader, session)
	}
	return r.WithContext(tenant.NewContext(r.Context(), &tenant.TenantContext{
		TenantID:        "tenant-a",
		SelectedTenants: []uuid.UUID{routingTestTenantUUID},
		TenantInfos:     map[uuid.UUID]*tenant.TenantInfo{routingTestTenantUUID: {ConfigTOML: configTOML}},
	}))
}

func serveRouted(t *testing.T, resolve router.TenantMuxResolver, r *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	mux, err := resolve(r)
	if err != nil || mux == nil {
		t.Fatalf("resolve() = %v, %v; want a mux", mux, err)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, r)
	return rec
}

func initializeSession(t *testing.T, resolve router.TenantMuxResolver, configTOML string) string {
	t.Helper()
	rec := serveRouted(t, resolve, routingTestRequest(configTOML, routingTestInitialize, ""))
	session := rec.Header().Get(mcpSessionHeader)
	if rec.Code != http.StatusOK || session == "" {
		t.Fatalf("initialize = %d with session %q: %s", rec.Code, session, rec.Body.String())
	}
	return session
}

// A request naming a session the tenant's cold handler cannot hold gets the
// unknown-session response without building the tenant's modules, and the
// session's owner keeps reaching it once the handler is cached.
func TestDynamicTenantRoutingAnswersColdSessionWithoutBuilding(t *testing.T) {
	t.Parallel()
	getter := &routingTestGetter{}
	active := getter.set(1, "first")
	probe := &routingTestProbe{}
	resolve, _ := NewDynamicTenantRouting(slogt.New(t), getter, NoopModuleInfra(), WithAdditionalModuleSpec(probe.spec()))

	cold := serveRouted(t, resolve, routingTestRequest(active.ConfigTOML, routingTestInitialized, "replayed-session"))
	if cold.Code != http.StatusNotFound || strings.TrimSpace(cold.Body.String()) != "session not found" {
		t.Fatalf("cold replay = %d %q, want 404 session not found", cold.Code, cold.Body.String())
	}
	if got := probe.builds.Load(); got != 0 {
		t.Fatalf("builds after cold replay = %d, want 0", got)
	}
	if want := []string{routingTestTenantUUID.String()}; len(getter.keys) != 1 || getter.keys[0] != want[0] {
		t.Fatalf("config lookups = %q, want the selected tenant UUID %q", getter.keys, want)
	}

	session := initializeSession(t, resolve, active.ConfigTOML)
	if rec := serveRouted(t, resolve, routingTestRequest(active.ConfigTOML, routingTestInitialized, session)); rec.Code != http.StatusAccepted {
		t.Fatalf("owner follow-up = %d %q, want 202", rec.Code, rec.Body.String())
	}
	warm := serveRouted(t, resolve, routingTestRequest(active.ConfigTOML, routingTestInitialized, "replayed-session"))
	if warm.Code != cold.Code || warm.Body.String() != cold.Body.String() {
		t.Fatalf("cached handler answered the replay %d %q, cold route answered %d %q", warm.Code, warm.Body.String(), cold.Code, cold.Body.String())
	}
	if got := probe.builds.Load(); got != 1 {
		t.Fatalf("builds = %d, want 1", got)
	}
	for _, step := range []struct {
		id    int64
		value string
	}{{2, "second"}, {1, "first"}} {
		config := getter.set(step.id, step.value)
		rec := serveRouted(t, resolve, routingTestRequest(config.ConfigTOML, routingTestInitialized, session))
		if rec.Code != http.StatusNotFound || probe.builds.Load() != 1 {
			t.Fatalf("owner replay after rollover to %d = %d, builds %d; want 404 and no rebuild", step.id, rec.Code, probe.builds.Load())
		}
	}
}

func startInitialize(t *testing.T, resolve router.TenantMuxResolver, configTOML string) <-chan *httptest.ResponseRecorder {
	t.Helper()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		r := routingTestRequest(configTOML, routingTestInitialize, "")
		mux, err := resolve(r)
		if err != nil || mux == nil {
			t.Errorf("resolve() = %v, %v; want a mux", mux, err)
			done <- nil
			return
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, r)
		done <- rec
	}()
	return done
}

// startHeldInitialize waits for the build probe or reports an early response.
func startHeldInitialize(t *testing.T, resolve router.TenantMuxResolver, configTOML string, probe *routingTestProbe) (<-chan *httptest.ResponseRecorder, func()) {
	t.Helper()
	done := startInitialize(t, resolve, configTOML)
	release := sync.OnceFunc(func() { close(probe.release) })
	t.Cleanup(release)
	select {
	case <-probe.entered:
		return done, release
	case rec := <-done:
		t.Fatalf("initialize returned before module construction: %+v", rec)
		return nil, nil
	}
}

func wantRefusedInitialize(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec == nil {
		t.FailNow()
	}
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get(mcpSessionHeader) != "" {
		t.Fatalf("stale initialize = %d with session %q, want 503 and no session", rec.Code, rec.Header().Get(mcpSessionHeader))
	}
}

// An initialize whose build read a config that was replaced while it built
// gets 503 instead of a session no later request can reach, and its late
// build does not evict the newer config's handler or its sessions.
func TestDynamicTenantRoutingKeepsNewerConfigOverStaleBuild(t *testing.T) {
	t.Parallel()
	getter := &routingTestGetter{}
	first := getter.set(1, "first")
	probe := &routingTestProbe{holdFor: "first", entered: make(chan struct{}), release: make(chan struct{})}
	resolve, _ := NewDynamicTenantRouting(slogt.New(t), getter, NoopModuleInfra(), WithAdditionalModuleSpec(probe.spec()))

	stale, release := startHeldInitialize(t, resolve, first.ConfigTOML, probe)

	second := getter.set(2, "second")
	newer := startInitialize(t, resolve, second.ConfigTOML)
	var session string
	select {
	case rec := <-newer:
		if rec != nil && rec.Code == http.StatusOK {
			session = rec.Header().Get(mcpSessionHeader)
		}
	case <-time.After(5 * time.Second):
		release()
		<-stale
		<-newer
		t.Fatal("newer initialize waited for the held build")
	}

	release()
	wantRefusedInitialize(t, <-stale)
	if session == "" {
		t.Fatal("newer initialize did not establish a session before release")
	}
	if rec := serveRouted(t, resolve, routingTestRequest(second.ConfigTOML, routingTestInitialized, session)); rec.Code != http.StatusAccepted {
		t.Fatalf("newer session after stale build = %d %q, want 202", rec.Code, rec.Body.String())
	}
	if got := probe.builds.Load(); got != 2 {
		t.Fatalf("builds = %d, want 2", got)
	}
}

// A cold initialize whose config is replaced while it builds, with no request
// for the new config, gets 503 instead of a session on the replaced config.
func TestDynamicTenantRoutingRefusesInitializeWhenConfigChangesDuringBuild(t *testing.T) {
	t.Parallel()
	getter := &routingTestGetter{}
	first := getter.set(1, "first")
	probe := &routingTestProbe{holdFor: "first", entered: make(chan struct{}), release: make(chan struct{})}
	resolve, _ := NewDynamicTenantRouting(slogt.New(t), getter, NoopModuleInfra(), WithAdditionalModuleSpec(probe.spec()))

	stale, release := startHeldInitialize(t, resolve, first.ConfigTOML, probe)
	second := getter.set(2, "second")
	release()
	wantRefusedInitialize(t, <-stale)

	session := initializeSession(t, resolve, second.ConfigTOML)
	if rec := serveRouted(t, resolve, routingTestRequest(second.ConfigTOML, routingTestInitialized, session)); rec.Code != http.StatusAccepted {
		t.Fatalf("session on the active config = %d %q, want 202", rec.Code, rec.Body.String())
	}
}

func TestDynamicTenantRoutingRefusesRetiredHandlerAtSessionAdmission(t *testing.T) {
	t.Parallel()
	getter := &routingTestGetter{}
	first := getter.set(1, "first")
	cache := newDynamicMuxCache(slogt.New(t), getter, NoopModuleInfra(), WithAdditionalModuleSpec((&routingTestProbe{}).spec()))
	r := routingTestRequest(first.ConfigTOML, routingTestInitialize, "")
	entry, err := cache.entry(r.Context(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	// Roll over inside the cached handler, after dispatch but before the SDK
	// admits the session. No other request observes the replacement for us.
	handler := entry.mcp
	entry.mcp = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		getter.set(2, "second")
		handler.ServeHTTP(w, r)
	})
	wantRefusedInitialize(t, serveRouted(t, cache.resolver(), r))
}

type maintenanceTestModule struct {
	config string
	writes *[]string
}

func (m maintenanceTestModule) Doc() string { return "" }

func (m maintenanceTestModule) ToStarDict(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
	return nil
}

func (m maintenanceTestModule) SetMaintenanceMode(context.Context, bool, string) error {
	*m.writes = append(*m.writes, m.config)
	return nil
}

func maintenanceTestWriter(t *testing.T, getter *routingTestGetter, tenantName string) func(string) {
	var writes []string
	spec := NewModuleSpec("routingprobe", func(cfg *routingTestConfig, _ *ParsedTOMLConfig, _ ModuleInfra, _ *modules.Loader, _ worker.Worker) (scriptrt.Module, error) {
		return maintenanceTestModule{config: cfg.Value, writes: &writes}, nil
	})
	_, lookup := NewDynamicTenantRouting(slogt.New(t), getter, NoopModuleInfra(), WithAdditionalModuleSpec(spec))
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		TenantID:        tenantName,
		SelectedTenants: []uuid.UUID{routingTestTenantUUID},
	})
	return func(wantConfig string) {
		t.Helper()
		setter, err := lookup(ctx, tenantName)
		if err != nil || setter == nil {
			t.Fatalf("maintenance setter lookup for %q: setter present = %t, error = %v", tenantName, setter != nil, err)
		}
		writes = nil
		if err := setter(ctx, true, "operator"); err != nil {
			t.Fatal(err)
		}
		if len(writes) != 1 || writes[0] != wantConfig {
			t.Fatalf("maintenance writes reached configs %q, want only %q", writes, wantConfig)
		}
	}
}

func TestMaintenanceSetterTenantNameMatchesAnotherUUID(t *testing.T) {
	t.Parallel()
	tenantB := uuid.MustParse("bc311f08-998d-435a-aa55-2558c48db67f")
	getter := &routingTestGetter{}
	getter.set(1, "tenant-a")
	getter.setFor(tenantB.String(), 2, "tenant-b")
	write := maintenanceTestWriter(t, getter, tenantB.String())
	write("tenant-a")
}

func TestMaintenanceSetterUsesReplacedConfig(t *testing.T) {
	t.Parallel()
	getter := &routingTestGetter{}
	getter.set(1, "original")
	write := maintenanceTestWriter(t, getter, "tenant-a")
	write("original")
	getter.set(2, "replacement")
	write("replacement")
}
