// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package monitor

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const ModuleName = "monitor"

// nodeRegistryProvider is the subset of noderegistry.Module used by this package.
type nodeRegistryProvider interface {
	GetNodeByHostnameCtx(ctx context.Context, clusterID, hostname string) (*noderegistry.DatacenterNode, error)
}

// slurmProvider is the subset of slurm.Module used by this package.
type slurmProvider interface {
	GetNodeByKeyCtx(ctx context.Context, nodeID string) (*slurm.Node, error)
	GetSyncInterval() time.Duration
}

//go:embed templates/*
var templateFS embed.FS

// TeleportConsoleConfig enables direct Teleport web console links on the node page.
// Both fields must be set for the feature to activate.
type TeleportConsoleConfig struct {
	// ProxyAddress is the Teleport proxy address including port (e.g. "teleport.example.com:443").
	// Links appear only when identifier_key is set and the noderegistry
	// module is loaded.
	ProxyAddress string `toml:"proxy_address"`
	// IdentifierKey is the key in the node registry identifiers map that holds the Teleport node UUID
	// (e.g. "teleport"). Must match whatever key your node registry populator uses. Links appear only
	// when proxy_address is set and the noderegistry module is loaded.
	IdentifierKey string `toml:"identifier_key"`
}

// DashboardLinkConfig configures one link on the monitor overview page.
type DashboardLinkConfig struct {
	Title string `toml:"title"`
	URL   string `toml:"url"`
}

// ModuleConfig configures the monitor pages.
//
//moduleforms:title Monitor
//moduleforms:summary Node overview and node detail pages built from Slurm, node registry and breakfix history
type ModuleConfig struct {
	// JiraIssueBaseURL is the base URL that Jira issue keys in node history
	// link to, such as the tracker's browse URL.
	JiraIssueBaseURL string `toml:"jira_issue_base_url"`
	// JiraIssueProjects are the Jira project keys whose issue keys in node
	// history become links.
	JiraIssueProjects []string `toml:"jira_issue_projects"`
	// ProviderIssueBaseURL is the base URL that provider ticket IDs in node
	// history link to.
	ProviderIssueBaseURL string `toml:"provider_issue_base_url"`
	// ProviderIssuePrefix is the prefix of provider ticket IDs. Leave it blank
	// when they are numeric or UUIDs.
	ProviderIssuePrefix string `toml:"provider_issue_prefix"`
	// DashboardLinks is a list of tables, which no form field holds, so it
	// stays in raw TOML.
	DashboardLinks []DashboardLinkConfig `toml:"dashboard_links" form:"-"`
	// HostnameGroupPattern lets the overview table group nodes by hostname.
	// It is a PostgreSQL regular expression whose capture group is the group
	// key. Leave it blank to turn grouping off.
	HostnameGroupPattern string `toml:"hostname_group_pattern"`
	// HostnameGroupLabel is the name the overview table shows for the
	// hostname groups.
	HostnameGroupLabel string `toml:"hostname_group_label"`
	// TeleportConsole adds Teleport web console links to the node page.
	TeleportConsole TeleportConsoleConfig `toml:"teleport_console"`
}

// Dependencies lets onboarding reject a monitor table without history, whose
// breakfix events the node pages show.
func (ModuleConfig) Dependencies() []string {
	return []string{"history"}
}

func (mc ModuleConfig) Validate() error {
	for i, link := range mc.DashboardLinks {
		if strings.TrimSpace(link.Title) == "" {
			return fmt.Errorf("dashboard_links[%d].title must not be blank", i)
		}
		if err := validateDashboardURL(link.URL); err != nil {
			return fmt.Errorf("dashboard_links[%d].url: %w", i, err)
		}
	}
	return nil
}

func validateDashboardURL(rawURL string) error {
	if rawURL == "" {
		return errors.New("must not be blank")
	}
	if strings.IndexFunc(rawURL, unicode.IsSpace) >= 0 {
		return errors.New("must not contain whitespace")
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("must be a valid absolute HTTP(S) URL: %w", err)
	}
	if !strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https") {
		return errors.New("must use the http or https scheme")
	}
	if parsed.Hostname() == "" {
		return errors.New("must be an absolute URL with a host")
	}

	const datacenterToken = "{datacenter}"
	withoutTokens := strings.ReplaceAll(rawURL, datacenterToken, "")
	if strings.ContainsAny(withoutTokens, "{}") {
		return errors.New("only the literal {datacenter} token is supported")
	}

	tokenCount := strings.Count(rawURL, datacenterToken)
	if tokenCount == 0 {
		return nil
	}
	if strings.Count(parsed.RawQuery, datacenterToken) != tokenCount {
		return errors.New("{datacenter} is only supported in query-parameter values")
	}
	for _, field := range strings.Split(parsed.RawQuery, "&") {
		tokenIndex := strings.Index(field, datacenterToken)
		if tokenIndex < 0 {
			continue
		}
		equalsIndex := strings.IndexByte(field, '=')
		if equalsIndex < 0 || tokenIndex <= equalsIndex {
			return errors.New("{datacenter} is only supported in query-parameter values")
		}
	}
	return nil
}

// Module provides functionality for monitoring and investigating node health
type Module struct {
	datacenter            string
	logger                *slog.Logger
	history               *history.Module
	slurm                 slurmProvider
	noderegistry          nodeRegistryProvider
	ticketPrefixURLMap    map[string]ticketSettings
	temporalUIBaseURL     string
	workflowLogsBaseURL   string
	hostnameGroupPattern  string
	hostnameGroupLabel    string
	teleportClusterName   string
	teleportIdentifierKey string
	dashboardLinks        []DashboardLinkConfig
}

// NewModule creates a new Monitor module instance
func NewModule(mc *ModuleConfig, datacenter string, historyModule *history.Module, slurmModule *slurm.Module, noderegistryModule *noderegistry.Module, temporalUIBasePath string, workflowLogsBaseURL string, logger *slog.Logger) (*Module, error) {
	var slurmDep slurmProvider
	if slurmModule != nil {
		slurmDep = slurmModule
	}
	var nrProvider nodeRegistryProvider
	if noderegistryModule != nil {
		nrProvider = noderegistryModule
	}
	return newModule(mc, datacenter, historyModule, slurmDep, nrProvider, temporalUIBasePath, workflowLogsBaseURL, logger)
}

func newModule(mc *ModuleConfig, datacenter string, historyModule *history.Module, slurmModule slurmProvider, noderegistryModule nodeRegistryProvider, temporalUIBasePath string, workflowLogsBaseURL string, logger *slog.Logger) (*Module, error) {
	if err := mc.Validate(); err != nil {
		return nil, fmt.Errorf("invalid monitor config: %w", err)
	}

	teleportClusterName := mc.TeleportConsole.ProxyAddress
	if idx := strings.LastIndex(teleportClusterName, ":"); idx > 0 {
		teleportClusterName = teleportClusterName[:idx]
	}

	m := &Module{
		datacenter:            datacenter,
		logger:                logger,
		history:               historyModule,
		slurm:                 slurmModule,
		noderegistry:          noderegistryModule,
		ticketPrefixURLMap:    getTicketPrefixURLMap(mc),
		temporalUIBaseURL:     temporalUIBasePath,
		workflowLogsBaseURL:   workflowLogsBaseURL,
		hostnameGroupPattern:  mc.HostnameGroupPattern,
		hostnameGroupLabel:    mc.HostnameGroupLabel,
		teleportClusterName:   teleportClusterName,
		teleportIdentifierKey: mc.TeleportConsole.IdentifierKey,
		dashboardLinks:        append([]DashboardLinkConfig(nil), mc.DashboardLinks...),
	}

	return m, nil
}

// Doc returns documentation for the monitor module
func (m *Module) Doc() string {
	return "Monitor provides an on-call interface for cluster and node health. It does not expose Starlark functions."
}

// ToStarDict implements the scriptrt.Module interface
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{}
}

// buildTeleportConsoleURL returns the Teleport web console URL for the given node and request user.
// Returns an empty string if teleport_console is not configured, the node has no cluster ID,
// the node is not found in the registry, or the node has no identifier under the configured key.
func (m *Module) buildTeleportConsoleURL(ctx context.Context, node *Node, r *http.Request) string {
	if m.teleportClusterName == "" || m.teleportIdentifierKey == "" || m.noderegistry == nil {
		return ""
	}
	if node.ClusterID == "" {
		return ""
	}

	dcNode, err := m.noderegistry.GetNodeByHostnameCtx(ctx, node.ClusterID, node.Hostname)
	if err != nil {
		m.logger.Debug("teleport console: node registry lookup failed", "hostname", node.Hostname, "error", err)
		return ""
	}
	if dcNode == nil {
		return ""
	}

	identifier, ok := dcNode.Identifiers[m.teleportIdentifierKey]
	if !ok || identifier == nil || identifier.SystemNodeID == "" {
		return ""
	}

	username := router.UserFromRequest(r)
	if username == "" || username == store.DefaultUser {
		return ""
	}
	if idx := strings.Index(username, "@"); idx > 0 {
		username = username[:idx]
	}

	return fmt.Sprintf("https://%s/web/cluster/%s/console/node/%s/%s",
		m.teleportClusterName, m.teleportClusterName,
		url.PathEscape(identifier.SystemNodeID), url.PathEscape(username))
}

// RegisterAuthorizedRoutes registers the module's endpoints in the provided AuthorizedMux.
func (m *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	mux.HandleFunc("GET /monitor", rbac.ScopeNodeView, m.monitorOverview)
	mux.HandleFunc("GET /monitor/node", rbac.ScopeNodeView, m.monitorNode)
	mux.HandleFunc("GET /monitor/node/tab/{tabId}", rbac.ScopeNodeView, m.getNodeTabContent)
	// The config tab shows the raw tenant TOML, which the tenant config API also limits to tenant:write.
	mux.HandleFunc("GET /monitor/node/tab/config", rbac.ScopeTenantWrite, func(w http.ResponseWriter, r *http.Request) {
		r.SetPathValue("tabId", "config")
		m.getNodeTabContent(w, r)
	})
}

// monitorOverview serves the /monitor endpoint
func (m *Module) monitorOverview(w http.ResponseWriter, r *http.Request) {
	r = router.RequestWithTenantQuery(r)
	tc := tenant.FromContext(r.Context())

	datacenter := ""
	if tc != nil {
		datacenter = tc.Datacenter
	}

	op := &overviewPage{
		datacenter:           datacenter,
		history:              m.history,
		ticketPrefixURLMap:   m.ticketPrefixURLMap,
		temporalUIBasePath:   m.temporalUIBaseURL,
		workflowLogsBaseURL:  m.workflowLogsBaseURL,
		dashboardLinks:       m.dashboardLinks,
		hostnameGroupPattern: m.hostnameGroupPattern,
		hostnameGroupLabel:   m.hostnameGroupLabel,
	}

	// Create node events table
	nodesTable, err := op.getNodesTable(r)
	if err != nil {
		m.logger.Error("failed to get node events", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to get node events")
		return
	}

	// Render the table within the overview page
	pageRenderer := func(tableHTML template.HTML, r *http.Request) ([]byte, error) {
		return htmlutil.RenderTemplateBytes(r.Context(), templateFS, "templates/overview.html", htmlutil.MapPage{
			"Table":          tableHTML,
			"Title":          fmt.Sprintf("Nodes in Break/Fix - %s", strings.ToUpper(op.datacenter)),
			"Documentation":  op.getDocumentation(),
			"DashboardLinks": op.getDashboardLinks(),
		})
	}

	// Use the table's handler
	handler := nodesTable.CreateHandler(pageRenderer)
	handler(w, r)
}

// monitorNode serves the /monitor/node endpoint
func (m *Module) monitorNode(w http.ResponseWriter, r *http.Request) {
	r = router.RequestWithTenantQuery(r)
	nodeID := r.FormValue("nodeId")
	serial := r.FormValue("serial")
	if nodeID == "" && serial == "" {
		http.Error(w, "nodeId or serial query parameter is required", http.StatusBadRequest)
		return
	}
	if nodeID == "" {
		hostname, err := m.resolveSerialToHostname(r.Context(), serial)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				htmlutil.WriteNotFound(w, r, "Node not found for serial")
			} else {
				m.logger.ErrorContext(r.Context(), "failed to resolve serial to hostname", "error", err, "serial", serial)
				htmlutil.WriteInternalServerError(w, r, "Failed to resolve serial to hostname")
			}
			return
		}
		nodeID = hostname
	}

	// Get full node information
	node, err := m.getNode(r.Context(), nodeID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			htmlutil.WriteNotFound(w, r, "Node not found")
		} else {
			m.logger.ErrorContext(r.Context(), "failed to get node", "error", err, "nodeID", nodeID)
			htmlutil.WriteInternalServerError(w, r, "Failed to get node details")
		}
		return
	}

	node.TeleportConsoleConfigured = m.teleportClusterName != ""
	node.TeleportConsoleURL = m.buildTeleportConsoleURL(r.Context(), node, r)

	// Check if this is an HTMX request for the history table (pagination, filtering, sorting)
	htmxTarget := r.Header.Get("HX-Target")
	if htmxTarget == "table-content-node-history-table" {
		m.serveNodeHistoryTableContent(w, r, node)
		return
	}

	// Handle CSV export for the history table
	if r.URL.Query().Get("format") == "csv" {
		m.serveNodeHistoryTableCSV(w, r, node)
		return
	}

	// Create tabs component
	tabsID := fmt.Sprintf("node-tabs-%s", node.NodeID)
	tabItems := []htmlutil.Tab{
		{ID: "history", Label: "History"},
	}
	if rbac.Allowed(r.Context(), rbac.ScopeTenantWrite) {
		tabItems = append(tabItems, htmlutil.Tab{ID: "config", Label: "Config"})
	}
	// Add Workflow Timeline tab if workflow ID exists
	if node.WorkflowID != "" {
		tabItems = append(tabItems, htmlutil.Tab{ID: "workflow_timeline", Label: "Workflow Timeline"})
	}
	tabs, err := htmlutil.NewTabs(htmlutil.TabsOptions{
		ID:             tabsID,
		BasePath:       "/monitor/node",
		DefaultTab:     "history",
		Tabs:           tabItems,
		TabButtonAttrs: template.HTMLAttr(`hx-include="[name='nodeId']"`),
	}, nil) // provider is not needed for navigation only
	if err != nil {
		m.logger.Error("failed to create tabs", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to create tabs")
		return
	}

	tabsNavHTML, err := tabs.RenderNav(r.Context())
	if err != nil {
		m.logger.Error("failed to render tabs navigation", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to render tabs navigation")
		return
	}

	tabID := r.PathValue("tabId")
	if tabID == "" {
		tabID = "history"
	}
	tabContent, err := m.renderNodeTabContent(tabID, node, r)
	if err != nil {
		m.logger.Error("failed to render tab content", "error", err, "tabID", tabID)
		htmlutil.WriteInternalServerError(w, r, "Failed to render tab content")
		return
	}
	cfg := tenant.FromContext(r.Context())
	datacenter := cfg.Datacenter

	data := htmlutil.MapPage{
		"Node":       node,
		"TabsNav":    template.HTML(tabsNavHTML),
		"TabContent": template.HTML(tabContent),
		"Title":      fmt.Sprintf("%s - %s", node.Hostname, strings.ToUpper(datacenter)),
	}

	htmlutil.RenderTemplate(r.Context(), templateFS, "templates/node.html", w, data)
}

// serveNodeHistoryTableContent serves just the table content for HTMX updates
func (m *Module) serveNodeHistoryTableContent(w http.ResponseWriter, r *http.Request, node *Node) {
	table, err := getNodeHistoryTable(r, NodeHistoryTableConfig{
		NodeID:              node.NodeID,
		History:             m.history,
		ticketMap:           m.ticketPrefixURLMap,
		WorkflowLogsBaseURL: m.workflowLogsBaseURL,
	})
	if err != nil {
		m.logger.Error("failed to create node history table", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to create node history table")
		return
	}

	// Use ServeHTTP which properly renders table content and sets HX-Push-Url
	table.ServeHTTP(w, r)
}

// serveNodeHistoryTableCSV serves the history table as CSV export
func (m *Module) serveNodeHistoryTableCSV(w http.ResponseWriter, r *http.Request, node *Node) {
	table, err := getNodeHistoryTable(r, NodeHistoryTableConfig{
		NodeID:              node.NodeID,
		History:             m.history,
		ticketMap:           m.ticketPrefixURLMap,
		WorkflowLogsBaseURL: m.workflowLogsBaseURL,
	})
	if err != nil {
		http.Error(w, "failed to create node history table: "+err.Error(), http.StatusInternalServerError)
		return
	}

	table.ExportCSV(w, r)
}

// getNodeTabContent serves tab content for HTMX requests
func (m *Module) getNodeTabContent(w http.ResponseWriter, r *http.Request) {
	r = router.RequestWithTenantQuery(r)
	nodeID := r.FormValue("nodeId")
	serial := r.FormValue("serial")
	if nodeID == "" && serial == "" {
		http.Error(w, "nodeId or serial query parameter is required", http.StatusBadRequest)
		return
	}
	if nodeID == "" {
		hostname, err := m.resolveSerialToHostname(r.Context(), serial)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				http.Error(w, err.Error(), http.StatusNotFound)
			} else {
				m.logger.ErrorContext(r.Context(), "failed to resolve serial to hostname", "error", err, "serial", serial)
				htmlutil.WriteInternalServerError(w, r, "Failed to resolve serial to hostname")
			}
			return
		}
		nodeID = hostname
	}

	tabID := r.PathValue("tabId")
	if tabID == "" {
		http.Error(w, "tabId path parameter is required", http.StatusBadRequest)
		return
	}

	// Get the node data
	node, err := m.getNode(r.Context(), nodeID)
	if err != nil {
		m.logger.Error("failed to get node", "error", err, "nodeID", nodeID)
		htmlutil.WriteInternalServerError(w, r, "Failed to get node details")
		return
	}

	tabContent, err := m.renderNodeTabContent(tabID, node, r)
	if err != nil {
		m.logger.Error("failed to render tab content", "error", err, "tabID", tabID)
		htmlutil.WriteInternalServerError(w, r, "Failed to render tab content")
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(tabContent))
}

// renderNodeTabContent renders the content for a given tabID and node, using the provided request for context (e.g., for filters/pagination)
func (m *Module) renderNodeTabContent(tabID string, node *Node, r *http.Request) (template.HTML, error) {
	templateData, err := templateFS.ReadFile("templates/node.html")
	if err != nil {
		return "", err
	}
	tmpl, err := template.New("node").Funcs(htmlutil.Funcs(r.Context())).Parse(string(templateData))
	if err != nil {
		return "", err
	}
	var buf strings.Builder
	switch tabID {
	case "history":
		table, err := getNodeHistoryTable(r, NodeHistoryTableConfig{
			NodeID:              node.NodeID,
			History:             m.history,
			ticketMap:           m.ticketPrefixURLMap,
			WorkflowLogsBaseURL: m.workflowLogsBaseURL,
		})
		if err != nil {
			return "", err
		}
		tableHTML, err := table.RenderWithRequest(r)
		if err != nil {
			return "", err
		}
		data := struct {
			Node             *Node
			HistoryTableHTML template.HTML
			FullHistoryURL   string
		}{
			Node:             node,
			HistoryTableHTML: tableHTML,
			FullHistoryURL:   monitorURL(r, "/history", url.Values{"filter_hostname": []string{node.NodeID}}),
		}
		if err := tmpl.ExecuteTemplate(&buf, "history_tab", data); err != nil {
			return "", err
		}
	case "config":
		// Get tenant config from request context
		tc := tenant.FromContext(r.Context())
		var configData string
		if tc != nil {
			if primary := tc.PrimaryTenant(); primary != nil {
				configData = primary.ConfigTOML
			}
		}
		data := struct {
			Node       *Node
			ConfigData string
		}{
			Node:       node,
			ConfigData: configData,
		}
		if err := tmpl.ExecuteTemplate(&buf, "config_tab", data); err != nil {
			return "", err
		}
	case "workflow_timeline":
		data := struct {
			Node              *Node
			TemporalUIBaseURL string
		}{
			Node:              node,
			TemporalUIBaseURL: m.temporalUIBaseURL,
		}
		if err := tmpl.ExecuteTemplate(&buf, "workflow_timeline_tab", data); err != nil {
			return "", err
		}
	default:
		return "", fmt.Errorf("unknown tab ID: %s", tabID)
	}
	return template.HTML(buf.String()), nil
}
