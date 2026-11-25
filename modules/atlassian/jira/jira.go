// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	ModuleName = "jira"
	FormatADF  = "application/vnd.atlassian.adf+json"
	// FormatJiraJsonPrefix is the vendor-namespace prefix for Jira-specific
	// content types. Concrete subtypes append ".<name>+json" (RFC 6839
	// structured-suffix form), e.g. application/vnd.atlassian.jira.project+json.
	FormatJiraJsonPrefix = "application/vnd.atlassian.jira"
	FormatJiraWiki       = "text/vnd.atlassian.jira.wiki"
	FormatComment        = FormatJiraJsonPrefix + ".comment+json"
	FormatJiraStatus     = FormatJiraJsonPrefix + ".status+json"
	FormatJiraRemoteLink = FormatJiraJsonPrefix + ".remotelink+json"
)

const (
	MetadataKeyAttribution        = "jira.attribution"
	MetadataKeyAuthorAccountID    = "jira.author_account_id"
	MetadataKeyCommentProperties  = "jira.comment_properties"
	MetadataKeyCommentVisibility  = "jira.comment_visibility"
	MetadataKeyFieldID            = "jira.field_id"
	MetadataKeyItemHint           = "jira.item_hint"
	MetadataKeyJSDPublic          = "jira.jsd_public"
	MetadataKeyMediaIDMapping     = "jira.media_id_mapping"
	MetadataKeyRemoteLinkGlobalID = "jira.remotelink.global_id"
)

const defaultRequestQueryPollingInterval = 5 * time.Minute

type Module struct {
	store store.Store
	w     worker.Worker
	cfg   ModuleConfig

	fileSources []fileSourceRegistration

	requestQueryPoller *entrypointpoller.Poller
	caseJQLPollerReg   *signalstore.PollerRegistration
}

type fileSourceRegistration struct {
	name   string
	source scriptrt.FileSource
}

const (
	CommentVisibilityTypeRole  = "role"
	CommentVisibilityTypeGroup = "group"
)

type CommentVisibility models.CommentVisibilityScheme

func init() {
	scriptrt.RegisterDurableValueType[CommentVisibility]()
}

func NewCommentVisibility(type_, value string) (*CommentVisibility, error) {
	if type_ != CommentVisibilityTypeRole && type_ != CommentVisibilityTypeGroup {
		return nil, fmt.Errorf("jira.comment_visibility type must be %q or %q, got %q", CommentVisibilityTypeRole, CommentVisibilityTypeGroup, type_)
	}
	if value == "" {
		return nil, fmt.Errorf("jira.comment_visibility requires a non-empty value")
	}
	return &CommentVisibility{
		Type:  type_,
		Value: value,
	}, nil
}

func (v *CommentVisibility) Attrs() scriptrt.StarDict {
	// A typed-nil receiver is the "clear visibility" intent produced by
	// jira.comment_visibility(None). It carries no type or value of its
	// own; expose the fields as empty so Starlark can introspect the
	// header dict without crashing the workflow.
	var typ, val string
	if v != nil {
		typ, val = v.Type, v.Value
	}
	return scriptrt.StarDict{
		"type":  scriptrt.MakeStarValue("The Jira comment visibility type.", typ),
		"value": scriptrt.MakeStarValue("The Jira role or group name that can see the comment.", val),
	}
}

func New(store store.Store, w worker.Worker, cfg ModuleConfig, signalstoreModule *signalstore.Module, getEntrypoints entrypointpoller.GetEntrypointsFunc, executeWorkflow entrypointpoller.ExecuteWorkflowFunc) (*Module, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	clients := newJiraClientProvider(cfg.Connections)
	var fileSources []fileSourceRegistration
	for name, connCfg := range cfg.Connections {
		if connCfg.URL == "" {
			continue
		}

		fileSources = append(fileSources, fileSourceRegistration{
			name: fmt.Sprintf("%s:%s", ModuleName, name),
			source: jiraFileSource{
				clients:        clients,
				connectionName: name,
			},
		})
	}

	registerActivities(w, clients)
	registerSMActivities(w, cfg.Connections)
	registerAssetsActivities(w, cfg.Connections)

	mod := &Module{store: store, w: w, cfg: cfg, fileSources: fileSources}
	mod.requestQueryPoller = entrypointpoller.New(
		ModuleName,
		scriptrt.EntrypointTypeOnJiraRequestQuery,
		mod.startWorkflowWhenFilter,
		defaultRequestQueryPollingInterval,
		getEntrypoints,
		executeWorkflow,
		w.TaskQueue(),
	)
	w.RegisterWorkflow(mod.requestQueryPoller.WorkflowName(), mod.requestQueryPoller.Workflow())

	if signalstoreModule != nil {
		pollingInterval := defaultRequestQueryPollingInterval
		if cfg.CaseJQLPollingInterval > 0 {
			pollingInterval = cfg.CaseJQLPollingInterval
		}
		mod.registerWorkItemCaseJQLPoller(w, signalstoreModule, pollingInterval)
	}

	return mod, nil
}

func (m *Module) Doc() string {
	return "Jira module"
}

func (m *Module) FileSourceSpecs() []scriptrt.FileSourceSpec {
	specs := make([]scriptrt.FileSourceSpec, 0, len(m.fileSources))
	for _, fs := range m.fileSources {
		specs = append(specs, scriptrt.FileSourceSpec{Name: fs.name, Source: fs.source})
	}
	return specs
}

// GetConnectionConfig retrieves a connection config deterministically for use in workflows
func (m *Module) GetConnectionConfig(ctx workflow.Context, connectionName string) (*ConnectionConfig, error) {
	var cfg *ConnectionConfig
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return m.cfg.Connections[connectionName]
	})
	if err := encoded.Get(&cfg); err != nil {
		return nil, fmt.Errorf("failed to get connection config from SideEffect: %w", err)
	}
	if cfg == nil {
		return nil, fmt.Errorf("connection %q not found in module config", connectionName)
	}
	return cfg, nil
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	specs := []client.ScheduleOptions{m.requestQueryPoller.ScheduleSpec(taskQueue)}
	if m.caseJQLPollerReg != nil {
		specs = append(specs, m.caseJQLPollerReg.ScheduleOptions(taskQueue))
	}
	return specs
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"open": scriptrt.MakeStarFn("Open a Jira connection.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the connection."},
			},
			[]scriptrt.Return{
				{Name: "connection", Doc: "The connection"},
			},
			func(t *starlark.Thread, name string) (*Connection, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				return &Connection{Name: name, session: s}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"legacy": scriptrt.MakeStarValue("jirasm-compatible interface for standard Jira Cloud/on-prem. DEPRECATED: Use jira.open() for new code.", &LegacyNamespace{}),
		"sm":     scriptrt.MakeStarValue("Jira Service Management namespace.", &ServiceManagementNamespace{}),
		"property": scriptrt.MakeStarFn("Create a Jira property revision.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the property."},
				{Name: "value", Doc: "The property value."},
			},
			[]scriptrt.Return{
				{Name: "revision", Doc: "The property revision"},
			},
			func(t *starlark.Thread, name string, value any) (*messaging.Revision, error) {
				return Property(name, value), nil
			}),
		"remote_link": scriptrt.MakeStarFn("Create a Jira remote-link revision. When written to a work item it creates (or updates, when global_id is supplied) a remote link pointing at the given URL.",
			[]scriptrt.Param{
				{Name: "url", Doc: "The URL the link points to."},
				{Name: "title", Doc: "The display title for the link."},
				{Name: "global_id", Doc: "Stable identifier for idempotency. Repeated writes with the same global_id update the existing link rather than creating a duplicate. Omit to let Jira assign a new link each time.", Optional: true, Default: ""},
				{Name: "relationship", Doc: "Optional relationship text (e.g. 'blocks', 'relates to', 'causes').", Optional: true, Default: ""},
				{Name: "summary", Doc: "Optional summary/description shown beneath the title.", Optional: true, Default: ""},
				{Name: "application", Doc: "An application reference from jira.remote_link_application() or a pre-bound constant like jira.MAESTRO_REMOTE_LINK_APPLICATION. Controls which section heading the link appears under in Jira's UI. Pass None to leave the link in Jira's default \"Web links\" group.", Optional: true, Default: MaestroRemoteLinkApplication},
			},
			[]scriptrt.Return{
				{Name: "revision", Doc: "The remote-link revision"},
			},
			func(t *starlark.Thread, url, title, globalID, relationship, summary string, app *RemoteLinkApplication) (*messaging.Revision, error) {
				return RemoteLink(url, title, globalID, relationship, summary, app), nil
			}),
		"remote_link_application": scriptrt.MakeStarFn("Create a Jira remote-link application reference used with jira.remote_link. The name is the section heading shown in Jira's UI; the type is the stable reverse-DNS identifier Jira groups links by. Both are required.",
			[]scriptrt.Param{
				{Name: "name", Doc: "Display heading shown in Jira's UI (e.g. \"Remediation Orchestrator\")."},
				{Name: "type", Doc: "Stable reverse-DNS identifier (e.g. \"com.nvidia.maestro\")."},
			},
			[]scriptrt.Return{
				{Name: "application", Doc: "A remote-link application reference."},
			},
			func(t *starlark.Thread, name, typ string) (*RemoteLinkApplication, error) {
				return NewRemoteLinkApplication(name, typ)
			}),
		"MAESTRO_REMOTE_LINK_APPLICATION": scriptrt.MakeStarValue("Default remote-link application grouping for Remediation Orchestrator links. Equivalent to jira.remote_link_application(\"Maestro\", \"com.nvidia.maestro\").", MaestroRemoteLinkApplication),
		"transition": scriptrt.MakeStarFn("Create a Jira state transition revision.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the state to transition to, or the name of the a transition."},
			},
			[]scriptrt.Return{
				{Name: "revision", Doc: "The property revision"},
			},
			func(t *starlark.Thread, name string) (*messaging.Revision, error) {
				return Transition(name), nil
			}),
		"field_value": scriptrt.MakeStarFn("Get the value of a field from a set of revisions.",
			[]scriptrt.Param{
				{Name: "revisions", Doc: "The set of revisions."},
				{Name: "name", Doc: "The name of the field."},
				{Name: "format", Doc: "The format ot retrieve.", Optional: true, Default: messaging.FormatText},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The field value."},
			},
			func(t *starlark.Thread, revisions []*messaging.Revision, name, format string) (any, error) {
				return FieldValue(revisions, name, format), nil
			}),
		"comment_visibility": scriptrt.MakeStarFn("Create metadata that restricts a Jira comment to a visibility role or group, or pass None to clear an existing visibility on edit.",
			[]scriptrt.Param{
				{Name: "value", Doc: "The Jira role or group name that can see the comment, or None to clear visibility on a comment edit."},
				{Name: "type", Doc: "The Jira comment visibility type, \"role\" or \"group\". Ignored when value is None.", Optional: true, Default: CommentVisibilityTypeRole},
			},
			[]scriptrt.Return{
				{Name: "headers", Doc: "Metadata headers for messaging.comment(..., headers=...)."},
			},
			func(t *starlark.Thread, value any, type_ string) (map[string]any, error) {
				if value == nil {
					return map[string]any{MetadataKeyCommentVisibility: (*CommentVisibility)(nil)}, nil
				}
				s, ok := value.(string)
				if !ok {
					return nil, fmt.Errorf("jira.comment_visibility value must be a string or None, got %T", value)
				}
				visibility, err := NewCommentVisibility(type_, s)
				if err != nil {
					return nil, err
				}
				return map[string]any{MetadataKeyCommentVisibility: visibility}, nil
			}),
		"comment_properties": scriptrt.MakeStarFn("Create metadata that attaches custom properties to a Jira comment when written. Properties are key-value pairs stored alongside the comment, useful for tagging synced comments with their source so echo detection survives body edits.\n\nProperty values must be JSON objects (dicts), not scalars. Atlassian's comment-property validator rejects scalar values like strings, numbers, or booleans with a 400 \"not a valid JSON\" error even though the JSON spec and their own docs say they should be allowed. Wrap scalars in a dict, e.g. {\"sync_source\": {\"url\": \"...\"}} not {\"sync_source\": \"...\"}.",
			[]scriptrt.Param{
				{Name: "properties", Doc: "A dict of property name to dict value. Each value must be a JSON object — Atlassian rejects scalar values."},
			},
			[]scriptrt.Return{
				{Name: "headers", Doc: "Metadata headers for messaging.comment(..., headers=...)."},
			},
			func(t *starlark.Thread, properties map[string]any) (map[string]any, error) {
				if len(properties) == 0 {
					return map[string]any{}, nil
				}
				return map[string]any{MetadataKeyCommentProperties: properties}, nil
			}),
		"PUBLIC_COMMENT": scriptrt.MakeStarValue("Metadata that declares a Jira Service Management comment to be public.", map[string]any{MetadataKeyJSDPublic: true}),
		"ATTRIBUTION":    scriptrt.MakeStarValue("Metadata key for a comment attribution block. The value is Jira wiki markup that is prepended to the comment body as an attribution block. If the body already starts with the same attribution, it is not duplicated.", MetadataKeyAttribution),
		"connections":    scriptrt.MakeStarValue("Sorted names of all configured Jira connections. Pass one to jira.open() to obtain a connection.", slices.Collect(wfutil.DeterministicKeys(m.cfg.Connections))),
	}
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A Jira connection.", &Connection{}),
		scriptrt.MakeStarType("Server information for a Jira connection.", &ConnectionInfo{}),
		scriptrt.MakeStarType("A Jira work item.", &WorkItem{}),
		scriptrt.MakeStarType("A Jira project handle. Exposes the standard issue API (workitem / workitems / work_type). For JSM portal operations (creating customer requests with proper request-type routing), use connection.service_desk(sd_id) instead.", &Space{}),
		scriptrt.MakeStarType("A JSM service desk handle. Exposes the SM portal API (request / requests / request_type). Returned by connection.service_desk(sd_id).", &ServiceDesk{}),
		scriptrt.MakeStarType("Project metadata returned by space.info() / service_desk.info(). Includes project type and service desk id (when JSM).", &SpaceInfo{}),
		scriptrt.MakeStarType("A (project, issue type) scope built from space.work_type(name_or_id). Pure-data at construction; resolves via API on first leaf method call.", &WorkTypeScope{}),
		scriptrt.MakeStarType("Issue type metadata returned by work_type.info().", &WorkTypeInfo{}),
		scriptrt.MakeStarType("A (service desk, request type) scope built from service_desk.request_type(name_or_id). Pure-data at construction; resolves via API on first leaf method call.", &RequestTypeScope{}),
		scriptrt.MakeStarType("Request type metadata returned by request_type.info().", &RequestTypeInfo{}),
		scriptrt.MakeStarType("An event source that fires when a Jira work item matches given JQL. Use with patterns.select().", &WorkItemCaseJQLEventSource{}),
		scriptrt.MakeStarType("Jira Service Management namespace.", &ServiceManagementNamespace{}),
		scriptrt.MakeStarType("DEPRECATED: jirasm-compatible namespace for standard Jira. Use jira.open() for new code.", &LegacyNamespace{}),
		scriptrt.MakeStarType("DEPRECATED: jirasm-compatible namespace for Jira Service Management. Use jira.open() for new code.", &ServiceManagementLegacyNamespace{}),
		scriptrt.MakeStarType("DEPRECATED: jirasm-compatible connection. Use jira.Connection for new code.", &ServiceManagementLegacyConnection{}),
		scriptrt.MakeStarType("DEPRECATED: jirasm-compatible work item. Use jira.WorkItem for new code.", &LegacyRequest{}),
		scriptrt.MakeStarType("A Jira comment.", &Comment{}),
		scriptrt.MakeStarType("Jira comment visibility. Built via jira.comment_visibility(value, type=\"role\") and passed to messaging.comment(..., headers=...).", &CommentVisibility{}),
		scriptrt.MakeStarType("A Jira remote-link application grouping. Built via jira.remote_link_application(name, type) and passed to jira.remote_link.", &RemoteLinkApplication{}),
		scriptrt.MakeStarType("An Atlassian Assets workspace scope. Returned by connection.assets(workspace_id).", &AssetsWorkspace{}),
		scriptrt.MakeStarType("An Atlassian Assets object. Returned by workspace.objects(aql) and workspace.object(id).", &Asset{}),
	}
}

func Property(name string, value any, options ...messaging.Option) *messaging.Revision {
	return messaging.Metadata(name,
		append([]messaging.Option{
			messaging.SetContent(messaging.FormatJSON, value),
		}, options...)...)
}

// RemoteLinkApplication identifies the application grouping shown above a
// remote link in Jira's UI. Both fields are required together; use
// NewRemoteLinkApplication or a pre-bound constant (e.g.
// MaestroRemoteLinkApplication) to build one.
type RemoteLinkApplication struct {
	// Name is the display heading shown in Jira's UI (e.g. "Remediation Orchestrator").
	Name string
	// Type is the stable reverse-DNS identifier Jira uses as the group key
	// (e.g. "com.nvidia.maestro"). Changing this across calls will scatter
	// links across multiple UI groups with the same Name.
	Type string
}

// NewRemoteLinkApplication constructs a RemoteLinkApplication. Both name
// and type are required; Jira silently drops a half-specified application.
func NewRemoteLinkApplication(name, type_ string) (*RemoteLinkApplication, error) {
	if name == "" || type_ == "" {
		return nil, fmt.Errorf("jira.remote_link_application requires both name and type")
	}
	return &RemoteLinkApplication{Name: name, Type: type_}, nil
}

// Attrs surfaces the application's fields as Starlark attributes so the
// value can be read, reused, and logged from scripts.
func (a *RemoteLinkApplication) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name": scriptrt.MakeStarValue("The display heading shown in Jira's UI.", a.Name),
		"type": scriptrt.MakeStarValue("The stable reverse-DNS identifier Jira uses as the group key.", a.Type),
	}
}

// MaestroRemoteLinkApplication is the default application grouping for
// remote links created by Remediation Orchestrator scripts; links land under a "Maestro"
// heading in Jira's UI.
var MaestroRemoteLinkApplication = &RemoteLinkApplication{
	Name: "Maestro",
	Type: "com.nvidia.maestro",
}

// RemoteLink builds a revision that, when written to a work item, creates
// (or updates, when a globalID is supplied) a remote link pointing at url
// with the given display title. globalID, relationship, summary, and app
// are optional; pass "" or nil to omit. Additional messaging options are
// appended to the resulting revision, matching the shape of Property.
func RemoteLink(url, title, globalID, relationship, summary string, app *RemoteLinkApplication, options ...messaging.Option) *messaging.Revision {
	link := map[string]any{
		"object": map[string]any{
			"url":   url,
			"title": title,
		},
	}
	if globalID != "" {
		link["globalId"] = globalID
	}
	if relationship != "" {
		link["relationship"] = relationship
	}
	if summary != "" {
		link["object"].(map[string]any)["summary"] = summary
	}
	if app != nil {
		link["application"] = map[string]any{
			"name": app.Name,
			"type": app.Type,
		}
	}
	opts := []messaging.Option{
		messaging.SetContent(FormatJiraRemoteLink, link),
	}
	if globalID != "" {
		opts = append(opts, messaging.SetHeader(MetadataKeyRemoteLinkGlobalID, globalID))
	}
	return messaging.Link(append(opts, options...)...)
}

func Transition(name string, options ...messaging.Option) *messaging.Revision {
	return messaging.Status(
		append([]messaging.Option{
			messaging.SetContent(messaging.FormatText, name),
		}, options...)...)
}

func FieldValue(spec []*messaging.Revision, field, format string) any {
	for i := len(spec) - 1; i >= 0; i-- {
		rev := spec[i]
		if k, ok := rev.Key(); ok && strings.EqualFold(k, field) {
			if v, ok := rev.Content(format); ok {
				return v
			}
		}
		var id string
		if ok := rev.Header(MetadataKeyFieldID, &id); ok && strings.EqualFold(id, field) {
			if v, ok := rev.Content(format); ok {
				return v
			}
		}
	}
	return nil
}

type startWorkflowWhenOpts struct {
	ConnectionName string
	Query          string
}

func (m *Module) startWorkflowWhenFilter(ctx workflow.Context, args core.EntrypointFilterArgs) (*core.EntrypointFilterResult, error) {
	var results core.EntrypointFilterResult
	handleEntrypoint := func(entrypoint *scriptrt.Entrypoint) error {
		opts, err := scriptrt.GetEntrypointOpt[startWorkflowWhenOpts](entrypoint, "opts")
		if err != nil {
			return fmt.Errorf("couldn't get opts: %w", err)
		}
		if opts.Query == "" {
			return errors.New("cannot use empty query")
		}
		if opts.ConnectionName == "" {
			return errors.New("a connection name was not specified")
		}

		conn := &Connection{Name: opts.ConnectionName}
		queried, err := executeSearchWorkItems(ctx, conn, opts.Query)
		if err != nil {
			return fmt.Errorf("failed to query work items: %w", err)
		}

		if len(entrypoint.ArgTypes().GetPositionalArgs()) != 1 {
			return fmt.Errorf("incompatible callback. expected one parameter, got %d", len(entrypoint.ArgTypes().GetPositionalArgs()))
		}
		argName := entrypoint.ArgTypes().GetPositionalArgs()[0].Name

		for _, wi := range queried.WorkItems {
			wfArgs := entrypoint.Args()
			wfArgs[argName] = wi

			results.Filtered = append(results.Filtered, &core.FilteredEntrypoint{
				WorkflowID: fmt.Sprintf("jira-request-query-%s-%s", entrypoint.Name(), wi.Key),
				Entrypoint: entrypoint,
				Args:       wfArgs,
			})
		}
		return nil
	}

	var errs []error
	for _, entrypoint := range args.Entrypoints {
		if err := handleEntrypoint(entrypoint); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	return &results, nil
}

const workItemCaseJQLSignalKind = "workitem.case_jql"

// Each condition makes a serial Jira request within a one-minute activity.
const workItemCaseJQLBatchSize = 50

func (m *Module) registerWorkItemCaseJQLPoller(w worker.Worker, signalstoreModule *signalstore.Module, pollingInterval time.Duration) {
	m.caseJQLPollerReg = signalstoreModule.RegisterPollerWorkflow(w, ModuleName, workItemCaseJQLSignalKind, m.workItemCaseJQLSignalFilter, pollingInterval, &signalstore.PollerOptions{FilterBatchSize: workItemCaseJQLBatchSize})
}

func (m *Module) workItemCaseJQLSignalFilter(ctx workflow.Context, args signalstore.SignalFilterArgs) (*signalstore.SignalFilterResult, error) {
	if len(args.Signals) == 0 {
		return &signalstore.SignalFilterResult{}, nil
	}
	items := make([]workItemCaseJQLMatchItem, 0, len(args.Signals))
	for _, sig := range args.Signals {
		connName, _ := sig.Metadata["connection_name"].(string)
		key, _ := sig.Metadata["work_item_key"].(string)
		id, _ := sig.Metadata["work_item_id"].(string)
		jql, _ := sig.Metadata["jql"].(string)
		if jql == "" {
			// Backward compat: support legacy "clause" metadata.
			jql, _ = sig.Metadata["clause"].(string)
		}
		if connName == "" || id == "" || jql == "" {
			continue
		}
		items = append(items, workItemCaseJQLMatchItem{
			ConnectionName: connName,
			WorkItemKey:    key,
			WorkItemID:     id,
			JQL:            jql,
		})
	}
	if len(items) == 0 {
		return &signalstore.SignalFilterResult{}, nil
	}
	result, err := executeWorkItemCaseJQLMatch(ctx, items)
	if err != nil {
		return nil, fmt.Errorf("work item case JQL match: %w", err)
	}
	var filtered signalstore.SignalFilterResult
	for j, idx := range result.MatchingIndices {
		if idx < len(args.Signals) {
			filtered.Filtered = append(filtered.Filtered, args.Signals[idx])
			var matchVal string
			if j < len(result.MatchValues) {
				matchVal = result.MatchValues[j]
			}
			filtered.Args = append(filtered.Args, matchVal)
		}
	}
	return &filtered, nil
}
