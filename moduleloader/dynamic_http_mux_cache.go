// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/mcpserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// mcpSessionHeader is the Streamable HTTP session header MCP clients echo on
// every request after initialize.
const mcpSessionHeader = "Mcp-Session-Id"

type dynamicMuxCacheEntry struct {
	mux    *http.ServeMux
	mcp    http.Handler
	setter func(ctx context.Context, enabled bool, updatedBy string) error
}

// DynamicHTTPMuxBuilder resolves a tenant ID to the HTTP mux for its active config.
type DynamicHTTPMuxBuilder func(ctx context.Context, tenantID string) (*http.ServeMux, error)

// DynamicMaintenanceModeSetterLookup resolves the MaintenanceModeSetter for a tenant.
type DynamicMaintenanceModeSetterLookup func(ctx context.Context, tenantID string) (func(context.Context, bool, string) error, error)

// NewTenantMuxResolver adapts a dynamic mux builder to request-scoped tenant routing.
func NewTenantMuxResolver(builder DynamicHTTPMuxBuilder) router.TenantMuxResolver {
	return func(r *http.Request) (*http.ServeMux, error) {
		tenantID := router.TenantValueFromRequest(r)
		if tenantID == "" {
			return nil, nil
		}
		return builder(r.Context(), tenantID)
	}
}

// NewCachedDynamicHTTPMuxBuilder caches route registration by stable config identity.
// It also returns a DynamicMaintenanceModeSetterLookup for retrieving per-tenant setters.
func NewCachedDynamicHTTPMuxBuilder(logger *slog.Logger, getter DynamicConfigGetter, infra ModuleInfra, opts ...DynamicDefinitionOption) (DynamicHTTPMuxBuilder, DynamicMaintenanceModeSetterLookup) {
	c := newDynamicMuxCache(logger, getter, infra, opts...)
	return c.muxBuilder, c.setterLookup
}

// NewDynamicTenantRouting is NewTenantMuxResolver over NewCachedDynamicHTTPMuxBuilder,
// with MCP routes authorized before the tenant's mux is built, so a caller
// without mcp:read cannot make the server construct a tenant's modules.
//
// A request's tenant is the one its request context selected and authorized,
// read again by that tenant's UUID: a tenant ID may spell another tenant's
// UUID, so looking the selector up again could load the other tenant.
//
// An MCP request whose role mapping came from a config that is no longer
// active is refused with 503 before any mux is built or served for it. An MCP
// request naming a session is served only by the cached handler of the active
// config, which holds the sessions; with none cached it gets the MCP SDK's
// unknown-session response without building the tenant's modules. An
// initialize is served only by a cached handler whose config is still active
// after any build it waited for, and is refused with 503 rather than minting
// a session nothing would route to again.
func NewDynamicTenantRouting(logger *slog.Logger, getter DynamicConfigGetter, infra ModuleInfra, opts ...DynamicDefinitionOption) (router.TenantMuxResolver, DynamicMaintenanceModeSetterLookup) {
	c := newDynamicMuxCache(logger, getter, infra, opts...)
	tenantMux := NewTenantMuxResolver(c.muxBuilder)

	authorizer := infra.Authorizer
	if authorizer == nil {
		authorizer = authz.NewAllowAllAuthorizer()
	}
	// A server with no tools and no sessions answers every session ID the way
	// a tenant's MCP handler answers one it does not hold.
	unknownSession := mcpserver.NewMcpServer(nil).Handler()
	// mcpGate carries the MCP routes with the scope the tenant mux gives
	// them; its handler builds the tenant's mux only after authorization.
	mcpGate := http.NewServeMux()
	mcpserver.RegisterHandler(authz.NewAuthorizedMux(router.WithRouteTags(mcpGate), authorizer), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, tenantID := r.Context(), router.TenantValueFromRequest(r)
		version, snapshot, err := c.snapshot(ctx, tenantID)
		if err != nil {
			logger.Error("failed to resolve tenant HTTP mux", "method", r.Method, "path", r.URL.Path, "error", err)
			htmlutil.WriteInternalServerError(w, r, "tenant route unavailable")
			return
		}
		if info := tenant.FromContext(ctx).PrimaryTenant(); info == nil || info.ConfigTOML != snapshot.ConfigTOML {
			htmlutil.WriteServiceUnavailable(w, r, "tenant configuration changed; retry the request")
			return
		}
		if entry := version.entry.Load(); entry != nil {
			entry.mcp.ServeHTTP(w, r)
			return
		}
		if r.Header.Get(mcpSessionHeader) != "" {
			unknownSession.ServeHTTP(w, r)
			return
		}
		if snapshot.IsZero() {
			// An uncached handler's sessions are unreachable after this request.
			htmlutil.WriteServiceUnavailable(w, r, "tenant configuration has no stable identity; MCP is unavailable")
			return
		}
		entry, err := c.build(ctx, tenantID, version, snapshot)
		if err != nil {
			logger.Error("failed to resolve tenant HTTP mux", "method", r.Method, "path", r.URL.Path, "error", err)
			htmlutil.WriteInternalServerError(w, r, "tenant route unavailable")
			return
		}
		// Module construction runs unlocked. A config change while it ran
		// leaves this version unreachable, even if its ref later returns.
		active, _, err := c.snapshot(ctx, tenantID)
		if err != nil {
			logger.Error("failed to recheck tenant HTTP mux", "error", err)
			htmlutil.WriteInternalServerError(w, r, "tenant route unavailable")
			return
		}
		if active != version {
			htmlutil.WriteServiceUnavailable(w, r, "tenant configuration changed; retry the request")
			return
		}
		entry.mcp.ServeHTTP(w, r)
	}))

	resolver := router.TenantMuxResolver(func(r *http.Request) (*http.ServeMux, error) {
		if router.TenantValueFromRequest(r) != "" {
			if _, pattern := mcpGate.Handler(r); pattern != "" {
				return mcpGate, nil
			}
		}
		return tenantMux(r)
	})
	return resolver, c.setterLookup
}

// dynamicMuxCache builds tenant muxes from their active configs and caches
// them by config ref.
type dynamicMuxCache struct {
	logger  *slog.Logger
	getter  DynamicConfigGetter
	infra   ModuleInfra
	opts    []DynamicDefinitionOption
	skips   *skipReporter
	tenants sync.Map // selected tenant key -> *tenantMuxSlot
}

func newDynamicMuxCache(logger *slog.Logger, getter DynamicConfigGetter, infra ModuleInfra, opts ...DynamicDefinitionOption) *dynamicMuxCache {
	parsedOpts := parseDynamicDefinitionOptions(opts...)
	return &dynamicMuxCache{
		logger: logger,
		getter: getter,
		infra:  infra,
		opts:   opts,
		skips:  parsedOpts.skipReporterOrDefault(logger),
	}
}

// Each observed change starts a fresh version with its own session table.
// Only the config read is serialized per tenant; module constructors can
// re-enter the builder without holding any cache lock.
type tenantMuxSlot struct {
	mu      sync.Mutex
	current *muxVersion
}

type muxVersion struct {
	ref   tenant.ConfigRef
	entry atomic.Pointer[dynamicMuxCacheEntry]
}

func (c *dynamicMuxCache) snapshot(ctx context.Context, tenantID string) (*muxVersion, *tenant.ConfigSnapshot, error) {
	key := selectedTenantKey(ctx, tenantID)
	slot, found := c.tenants.Load(key)
	if !found {
		// Do not retain keys for unknown tenants or failed lookups. If a
		// concurrent caller installed a slot first, reread under its lock.
		snapshot, err := c.getter.GetDynamicConfigSnapshot(ctx, key)
		if err != nil {
			return nil, nil, err
		}
		version := &muxVersion{ref: snapshot.ConfigRef}
		slot, found = c.tenants.LoadOrStore(key, &tenantMuxSlot{current: version})
		if !found {
			return version, snapshot, nil
		}
	}
	state := slot.(*tenantMuxSlot)
	state.mu.Lock()
	defer state.mu.Unlock()
	snapshot, err := c.getter.GetDynamicConfigSnapshot(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	if snapshot.IsZero() || state.current.ref != snapshot.ConfigRef {
		state.current = &muxVersion{ref: snapshot.ConfigRef}
	}
	return state.current, snapshot, nil
}

func (c *dynamicMuxCache) build(ctx context.Context, tenantID string, version *muxVersion, snapshot *tenant.ConfigSnapshot) (*dynamicMuxCacheEntry, error) {
	if entry := version.entry.Load(); entry != nil {
		return entry, nil
	}
	tenantInfra := c.infra
	tenantInfra.tenantID = tenantID
	result, err := BuildHTTPMuxFromTOML(c.logger, snapshot.ConfigTOML, tenantInfra, c.opts...)
	if err != nil {
		return nil, err
	}
	entry := &dynamicMuxCacheEntry{mux: result.Mux, mcp: result.mcp, setter: result.MaintenanceModeSetter}
	if !version.entry.CompareAndSwap(nil, entry) {
		return version.entry.Load(), nil
	}
	metricTenant := tenantcontext.ResolveMetricTenant(identity.TenantIdentity{TenantID: tenantID})
	c.skips.report(ctx, metricTenant, skipSourceHTTPMux, result.skipped)
	return entry, nil
}

func (c *dynamicMuxCache) entry(ctx context.Context, tenantID string) (*dynamicMuxCacheEntry, error) {
	version, snapshot, err := c.snapshot(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return c.build(ctx, tenantID, version, snapshot)
}

func (c *dynamicMuxCache) muxBuilder(ctx context.Context, tenantID string) (*http.ServeMux, error) {
	entry, err := c.entry(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return entry.mux, nil
}

func (c *dynamicMuxCache) setterLookup(ctx context.Context, tenantID string) (func(context.Context, bool, string) error, error) {
	entry, err := c.entry(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return entry.setter, nil
}

// selectedTenantKey returns the UUID of the tenant ctx selected when tenantID
// names it, and tenantID otherwise.
func selectedTenantKey(ctx context.Context, tenantID string) string {
	tc := tenant.FromContext(ctx)
	tenantUUID := tc.PrimaryTenantUUID()
	if tenantUUID == nil {
		return tenantID
	}
	if key := tenantUUID.String(); tc.TenantID == tenantID || key == tenantID {
		return key
	}
	return tenantID
}
