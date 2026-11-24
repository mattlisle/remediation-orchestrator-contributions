// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/recidivism"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// jsonToolResult marshals v to JSON and returns an MCP CallToolResult with that text.
// Tool handlers that return a JSON-serializable result can use this instead of building CallToolResult themselves.
func jsonToolResult(v any) (*mcp.CallToolResult, any, error) {
	text, err := json.Marshal(v)
	if err != nil {
		return nil, nil, err
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(text)}},
	}, nil, nil
}

const (
	serverName    = "maestro-mcp"
	serverVersion = "0.2.0"
)

// McpServer serves the MCP endpoint over Streamable HTTP.
type McpServer struct {
	handler http.Handler
}

// ServerOption configures the MCP server (e.g. real recidivism backend).
type ServerOption func(*serverOptions)

type serverOptions struct {
	recidivismChecker  RecidivismChecker
	nodeHistoryAdapter nodeHistoryAdapter
}

// WithRecidivismChecker sets the checker for recidivist_check and recidivist_check_batch.
// When nil or not set, those tools return ErrRecidivistBackendNotConfigured when called.
func WithRecidivismChecker(c RecidivismChecker) ServerOption {
	return func(o *serverOptions) {
		o.recidivismChecker = c
	}
}

// WithNodeHistoryAdapter sets the adapter for node_history and node_history_batch.
// When nil or not set, those tools return ErrNodeHistoryBackendNotConfigured when called.
func WithNodeHistoryAdapter(a nodeHistoryAdapter) ServerOption {
	return func(o *serverOptions) {
		o.nodeHistoryAdapter = a
	}
}

// ModuleRegistry provides named module lookup for wiring MCP backends.
type ModuleRegistry interface {
	GetModule(name string) (any, bool)
}

const (
	moduleNameRecidivism = "recidivism"
	moduleNameHistory    = "history"
)

// moduleRegistryFromModules adapts *scriptrt.Modules to ModuleRegistry.
type moduleRegistryFromModules struct {
	modules *scriptrt.Modules
}

func (r moduleRegistryFromModules) GetModule(name string) (any, bool) {
	return r.modules.GetModule(name)
}

// NewModuleRegistryFromModules returns a ModuleRegistry that delegates to the given scriptrt.Modules.
func NewModuleRegistryFromModules(modules *scriptrt.Modules) ModuleRegistry {
	return moduleRegistryFromModules{modules: modules}
}

// moduleRegistryFromMap adapts the per-tenant module map produced by the
// dynamic loader to ModuleRegistry, so each tenant's MCP server wires against
// that tenant's module instances rather than the boot-time static set.
type moduleRegistryFromMap map[string]scriptrt.Module

func (r moduleRegistryFromMap) GetModule(name string) (any, bool) {
	mod, ok := r[name]
	if !ok || mod == nil {
		return nil, false
	}
	return mod, true
}

// NewModuleRegistryFromMap returns a ModuleRegistry backed by a name-to-module map.
func NewModuleRegistryFromMap(mods map[string]scriptrt.Module) ModuleRegistry {
	return moduleRegistryFromMap(mods)
}

// NewMcpServer creates an MCP server with the Streamable HTTP handler and registered tools.
// When reg is non-nil, the recidivism and history modules are looked up and wired as backends if present.
func NewMcpServer(reg ModuleRegistry) *McpServer {
	var o serverOptions
	if reg != nil {
		var recidivismMod *recidivism.Module
		if mod, ok := reg.GetModule(moduleNameRecidivism); ok {
			if rMod, ok := mod.(*recidivism.Module); ok {
				recidivismMod = rMod
				o.recidivismChecker = NewRecidivismChecker(rMod)
			}
		}
		var historyMod *history.Module
		if mod, ok := reg.GetModule(moduleNameHistory); ok {
			if hMod, ok := mod.(*history.Module); ok {
				historyMod = hMod
			}
		}
		o.nodeHistoryAdapter = NewNodeHistoryAdapter(historyMod, recidivismMod)
	}
	return &McpServer{handler: newStreamableHTTPHandler(o)}
}

// RegisterRoutes registers the MCP handler at /api/v1/mcp and /api/v1/mcp/.
// A nil receiver registers nothing: in dynamic mode main constructs no static
// server, and the per-tenant muxes carry the route instead.
func (s *McpServer) RegisterRoutes(m *authz.AuthorizedMux) {
	if s == nil {
		return
	}
	RegisterHandler(m, s.handler)
}

// Handler returns the server's MCP handler, for a caller that registers it
// with RegisterHandler. A nil receiver returns nil.
func (s *McpServer) Handler() http.Handler {
	if s == nil {
		return nil
	}
	return s.handler
}

// RegisterHandler registers h at /api/v1/mcp and /api/v1/mcp/ with the scope
// the MCP routes require.
func RegisterHandler(m *authz.AuthorizedMux, h http.Handler) {
	m.HandleScoped("/api/v1/mcp", rbac.ScopeMCPRead, h)
	m.HandleScoped("/api/v1/mcp/", rbac.ScopeMCPRead, h)
}

type admissionKey struct{}

type sessionAdmission struct {
	check  func() int
	status int
}

type admissionWriter struct {
	http.ResponseWriter
	*sessionAdmission
}

func (a *admissionWriter) WriteHeader(code int) {
	if a.status != 0 {
		// The SDK reports a nil server as 400; preserve the admission failure.
		code = a.status
	}
	a.ResponseWriter.WriteHeader(code)
}

func (a *admissionWriter) Flush() { _ = http.NewResponseController(a.ResponseWriter).Flush() }

// ServeSessionRequest checks admission when the SDK selects a server for a
// new session. check returns zero to admit or an HTTP status to refuse it.
func ServeSessionRequest(w http.ResponseWriter, r *http.Request, handler http.Handler, check func() int) {
	a := &sessionAdmission{check: check}
	handler.ServeHTTP(&admissionWriter{w, a}, r.WithContext(context.WithValue(r.Context(), admissionKey{}, a)))
}

// newStreamableHTTPHandler returns an http.Handler that serves the MCP server over Streamable HTTP (SSE/JSON-RPC).
// Each MCP tool lives in its own file (e.g. recidivist_check_tool.go) and is registered here.
// The recidivist tools are registered only with a recidivism checker and the node_history tools only with a node history adapter; tools without a backend are not registered.
func newStreamableHTTPHandler(o serverOptions) http.Handler {
	server := mcp.NewServer(&mcp.Implementation{
		Name:    serverName,
		Version: serverVersion,
	}, nil)

	// tools/list reflects the caller's module set: a tool without a backend is
	// not advertised, since assistants pick tools off the list and a listed
	// tool that can only error misleads them. On multitenant instances this
	// makes the list per tenant.
	if o.recidivismChecker != nil {
		mcp.AddTool(server, recidivistCheckTool, handleRecidivistCheck(o.recidivismChecker))
		mcp.AddTool(server, recidivistCheckBatchTool, handleRecidivistCheckBatch(o.recidivismChecker))
	}
	if o.nodeHistoryAdapter != nil {
		mcp.AddTool(server, nodeHistoryTool, handleNodeHistory(o.nodeHistoryAdapter))
		mcp.AddTool(server, nodeHistoryBatchTool, handleNodeHistoryBatch(o.nodeHistoryAdapter))
	}

	return newSessionGuard(mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		// This callback admits a new SDK session. A later retirement invalidates
		// an admitted session just like any other in-flight conversation.
		if a, _ := r.Context().Value(admissionKey{}).(*sessionAdmission); a != nil {
			a.status = a.check()
			a.check = nil // The SDK retains the request context for the session.
			if a.status != 0 {
				return nil
			}
		}
		return server
	}, &mcp.StreamableHTTPOptions{
		// Shared with the guard's binding expiry so a binding never lapses
		// before the SDK's own idle timeout closes the session.
		SessionTimeout: sessionOwnerTTL,
	}))
}

// NewStreamableHTTPHandler returns an http.Handler for the MCP server (Streamable HTTP).
// Prefer using NewMcpServer() and RegisterRoutes() so MCP follows the same pattern as other servers.
func NewStreamableHTTPHandler() http.Handler {
	return newStreamableHTTPHandler(serverOptions{})
}

// NewStreamableHTTPHandlerWithOptions returns an http.Handler with the given options (e.g. mock adapters for tests).
func NewStreamableHTTPHandlerWithOptions(opts ...ServerOption) http.Handler {
	var o serverOptions
	for _, opt := range opts {
		opt(&o)
	}
	return newStreamableHTTPHandler(o)
}
