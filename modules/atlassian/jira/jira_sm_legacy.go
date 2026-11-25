// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// createRequestSM creates a service management request via the SM API.
// Used only for jira.sm.legacy connections (serviceDeskID != 0).
func (lc *ServiceManagementLegacyConnection) createRequestSM(ctx workflow.Context, summary string, fields map[string]any) (*LegacyRequest, error) {
	merged := make(map[string]any, len(lc.defaultCreateFields)+len(fields)+1)
	for _, k := range workflow.DeterministicKeys(lc.defaultCreateFields) {
		merged[k] = lc.defaultCreateFields[k]
	}
	for _, k := range workflow.DeterministicKeys(fields) {
		merged[k] = fields[k]
	}
	fieldDefs, err := executeSMQueryFieldDefinitions(ctx, lc.conn.Name, strconv.Itoa(lc.serviceDeskID), strconv.Itoa(lc.requestTypeID))
	if err != nil {
		return nil, fmt.Errorf("failed to query SM field definitions: %w", err)
	}

	for _, f := range fieldDefs {
		if strings.ToLower(f.Name) == "summary" {
			merged["summary"] = summary
			break
		}
	}

	mergedRevisions := make([]*messaging.Revision, 0, len(merged))
	for _, k := range workflow.DeterministicKeys(merged) {
		mergedRevisions = append(mergedRevisions, messaging.Field(k, messaging.SetContent(messaging.FormatJSON, merged[k])))
	}
	fieldValues, _, err := reconcileSMFields(ctx, fieldDefs, mergedRevisions)
	if err != nil {
		return nil, fmt.Errorf("failed to reconcile SM fields: %w", err)
	}

	result, err := executeSMCreateRequest(ctx, lc.conn.Name, &models.CreateCustomerRequestPayloadScheme{
		ServiceDeskID:      strconv.Itoa(lc.serviceDeskID),
		RequestTypeID:      strconv.Itoa(lc.requestTypeID),
		RequestFieldValues: fieldValues,
	})
	if err != nil {
		return nil, err
	}

	// The newly created ticket may not be immediately searchable via JQL.
	// Retry with exponential backoff to allow Jira's index to catch up.
	var wi *WorkItem
	backoff := 2 * time.Second
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			if err = workflow.Sleep(ctx, backoff); err != nil {
				return nil, fmt.Errorf("sleep interrupted while waiting for ticket to become searchable: %w", err)
			}
			backoff *= 2
		}
		wi, err = lc.conn.EnsureWorkItem(ctx, result.IssueKey, nil)
		if err == nil {
			break
		}
		if !isNotFoundErr(err) {
			return nil, err
		}
	}
	if err != nil {
		return nil, fmt.Errorf("ticket %s not found after creation: %w", result.IssueKey, err)
	}
	return lc.legacyRequest(wi), nil
}

// ServiceManagementLegacyNamespace provides jirasm-compatible interface under jira.sm.legacy
// This namespace exists only to ease migration from jirasm to jira.
type ServiceManagementLegacyNamespace struct{}

func (ln *ServiceManagementLegacyNamespace) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"open": scriptrt.MakeStarFn(
			"Open a Jira Service Management connection with jirasm-compatible interface. DEPRECATED: Use jira.open() for new code.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The connection name configured in the jira module."},
				{Name: "service_desk_id", Doc: "JSM service desk ID. Resolved to project key via the SM API at request time."},
				{Name: "request_type_id", Doc: "JSM request type ID. Resolved to issue type ID via the SM API at request time."},
				{Name: "default_create_fields", Doc: "Additional default fields for create_request(). Merged with resolved project/issuetype; explicit fields= override these.", Optional: true, Default: map[string]any{}},
				{Name: "default_query_fields", Doc: "Additional JQL fields prepended to query_requests(). Merged with resolved project/issuetype.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "connection", Doc: "A connection with jirasm-compatible methods."},
			},
			func(t *starlark.Thread, name string, serviceDeskID, requestTypeID int, defaultCreateFields, defaultQueryFields map[string]any) (*ServiceManagementLegacyConnection, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				return &ServiceManagementLegacyConnection{
					conn:                &Connection{Name: name, session: s},
					defaultCreateFields: defaultCreateFields,
					defaultQueryFields:  defaultQueryFields,
					serviceDeskID:       serviceDeskID,
					requestTypeID:       requestTypeID,
				}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
	}
}

// ServiceManagementLegacyConnection wraps Connection with jirasm-compatible methods
type ServiceManagementLegacyConnection struct {
	conn                *Connection
	defaultCreateFields map[string]any
	defaultQueryFields  map[string]any
	// serviceDeskID and requestTypeID are set only for jira.sm.legacy connections.
	// When non-zero, project and issue type are resolved via the SM API at create/query
	// time, mirroring jirasm's getProjectIDActivity and getIssueTypeActivity lookups.
	serviceDeskID int
	requestTypeID int
}

func (lc *ServiceManagementLegacyConnection) legacyRequest(wi *WorkItem) *LegacyRequest {
	return &LegacyRequest{
		wi:                  wi,
		isServiceManagement: lc.serviceDeskID != 0,
		rt:                  lc.conn.session.Runtime(),
	}
}

// resolveCreateDefaults returns the effective create defaults for this connection.
// For jira.sm.legacy, project key, issue type, and request type are resolved from the SM API.
// For jira.legacy, they are pre-computed from the string args passed to open().
func (lc *ServiceManagementLegacyConnection) resolveCreateDefaults(ctx workflow.Context) (map[string]any, error) {
	if lc.serviceDeskID == 0 {
		return lc.defaultCreateFields, nil
	}
	sd, err := executeSMGetServiceDesk(ctx, lc.conn.Name, strconv.Itoa(lc.serviceDeskID))
	if err != nil {
		return nil, err
	}
	rt, err := executeSMGetRequestType(ctx, lc.conn.Name, strconv.Itoa(lc.serviceDeskID), strconv.Itoa(lc.requestTypeID))
	if err != nil {
		return nil, err
	}
	resolved := make(map[string]any, len(lc.defaultCreateFields)+3)
	for _, k := range workflow.DeterministicKeys(lc.defaultCreateFields) {
		resolved[k] = lc.defaultCreateFields[k]
	}
	resolved["project"] = sd.ProjectKey
	resolved["issuetype"] = rt.IssueTypeID
	resolved["Request Type"] = rt.ID
	return resolved, nil
}

// resolveQueryDefaults returns the effective query defaults for this connection.
// For jira.sm.legacy, only project is prepended (matching jira.legacy which also omits issuetype from queries).
// For jira.legacy, they are pre-computed from the string args passed to open().
func (lc *ServiceManagementLegacyConnection) resolveQueryDefaults(ctx workflow.Context) (map[string]any, error) {
	if lc.serviceDeskID == 0 {
		return lc.defaultQueryFields, nil
	}
	sd, err := executeSMGetServiceDesk(ctx, lc.conn.Name, strconv.Itoa(lc.serviceDeskID))
	if err != nil {
		return nil, err
	}
	resolved := make(map[string]any, len(lc.defaultQueryFields)+1)
	for _, k := range workflow.DeterministicKeys(lc.defaultQueryFields) {
		resolved[k] = lc.defaultQueryFields[k]
	}
	resolved["project"] = sd.ProjectKey
	return resolved, nil
}

func (lc *ServiceManagementLegacyConnection) Attrs() scriptrt.StarDict {
	// Handle nil conn for documentation generation
	name := ""
	if lc.conn != nil {
		name = lc.conn.Name
	}

	return scriptrt.StarDict{
		"name": scriptrt.MakeStarValue("The connection name.", name),

		"create_request": scriptrt.MakeStarFn(
			"Create a new work item (jirasm-compatible).",
			[]scriptrt.Param{
				{Name: "summary", Doc: "The summary/title of the work item."},
				{Name: "fields", Doc: "Dict of field name/value pairs.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "request", Doc: "The created work item."},
			},
			func(t *starlark.Thread, summary string, fields map[string]any) (*LegacyRequest, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("create_request must be called within a temporal context")
				}

				// jira.sm.legacy uses the SM API; jira.legacy uses the Issue API
				if lc.serviceDeskID != 0 {
					return lc.createRequestSM(ctx, summary, fields)
				}

				createDefaults, err := lc.resolveCreateDefaults(ctx)
				if err != nil {
					return nil, err
				}
				revisions := fieldsToRevisionsWithDefaults(summary, createDefaults, fields)
				wi, err := lc.conn.EnsureWorkItem(ctx, "", revisions)
				if err != nil {
					return nil, err
				}
				return lc.legacyRequest(wi), nil
			}),

		"get_request": scriptrt.MakeStarFn(
			"Get a work item by key or ID (jirasm-compatible).",
			[]scriptrt.Param{
				{Name: "issue_key", Doc: "The work item key or ID."},
			},
			[]scriptrt.Return{
				{Name: "request", Doc: "The work item."},
			},
			func(t *starlark.Thread, issueKey string) (*LegacyRequest, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("get_request must be called within a temporal context")
				}

				wi, err := lc.conn.EnsureWorkItem(ctx, issueKey, nil)
				if err != nil {
					return nil, err
				}
				return lc.legacyRequest(wi), nil
			}),

		"query_requests": scriptrt.MakeStarFn(
			"Query work items using JQL (jirasm-compatible).",
			[]scriptrt.Param{
				{Name: "query", Doc: "The JQL query string."},
			},
			[]scriptrt.Return{
				{Name: "requests", Doc: "List of matching work items."},
			},
			func(t *starlark.Thread, query string) ([]*LegacyRequest, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("query_requests must be called within a temporal context")
				}

				queryDefaults, err := lc.resolveQueryDefaults(ctx)
				if err != nil {
					return nil, err
				}

				wis, err := lc.conn.SearchWorkItems(ctx, buildQueryJQL(queryDefaults, query))
				if err != nil {
					return nil, err
				}

				result := make([]*LegacyRequest, len(wis))
				for i, wi := range wis {
					result[i] = lc.legacyRequest(wi)
				}
				return result, nil
			}),

		"start_workflow_when": scriptrt.MakeStarFn(
			"Register callback for JQL matches (jirasm-compatible).",
			[]scriptrt.Param{
				{Name: "callback_name", Doc: "The name of the callback to register."},
				{Name: "workflow", Doc: "The workflow to launch when a work item matches the query."},
				{Name: "query", Doc: "The JQL query to check."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, query string) error {
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call start_workflow_when from a temporal workflow")
				}
				if lc.conn.session == nil {
					return fmt.Errorf("start_workflow_when requires a script-load session")
				}
				return core.RegisterEntrypoint(lc.conn.session, wf.Spec,
					callbackName, scriptrt.EntrypointTypeOnJiraRequestQuery, nil, map[string]any{
						"opts": startWorkflowWhenOpts{
							ConnectionName: lc.conn.Name,
							Query:          query,
						},
					})
			},
			scriptrt.AllowDuringValidation(),
		),

		"transition_graph": transitionGraphFn(lc.transitionGraph),
	}
}

// transitionGraph delegates to the scope matching how the connection was
// opened: jira.sm.legacy pins a service desk and request type, jira.legacy
// pins a project key and issue type name.
func (lc *ServiceManagementLegacyConnection) transitionGraph(ctx workflow.Context) (map[string][]string, error) {
	if lc.serviceDeskID != 0 {
		scope := &RequestTypeScope{
			ConnectionName: lc.conn.Name,
			ServiceDeskID:  strconv.Itoa(lc.serviceDeskID),
			RequestTypeID:  strconv.Itoa(lc.requestTypeID),
		}
		return scope.TransitionGraph(ctx)
	}
	projectKey, _ := lc.defaultCreateFields["project"].(string)
	issueTypeName, _ := lc.defaultCreateFields["issuetype"].(string)
	scope := &WorkTypeScope{
		ConnectionName: lc.conn.Name,
		ProjectKey:     projectKey,
		IssueTypeName:  issueTypeName,
	}
	return scope.TransitionGraph(ctx)
}

// LegacyRequest wraps WorkItem with jirasm-compatible methods
type LegacyRequest struct {
	wi                  *WorkItem
	isServiceManagement bool
	rt                  *scriptrt.Runtime
}

func (lw *LegacyRequest) Attrs() scriptrt.StarDict {
	// Handle nil wi for documentation generation
	key := ""
	if lw.wi != nil {
		key = lw.wi.Key
	}

	return scriptrt.StarDict{
		"key": scriptrt.MakeStarValue("The work item key.", key),

		"attach": scriptrt.MakeStarFn(
			"Attach a file to the work item.",
			[]scriptrt.Param{
				{Name: "file", Doc: "The file to attach."},
				{Name: "comment", Doc: "Optional comment to add with attachment.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, file *scriptrt.File, comment string) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("attach must be called within a temporal context")
				}
				return attachWithComment(ctx, lw.wi, file, comment)
			}),

		"attachments": scriptrt.MakeStarFn(
			"Get all attachments of the work item.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "attachments", Doc: "List of file attachments."},
			},
			func(t *starlark.Thread) ([]*scriptrt.File, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("attachments must be called within a temporal context")
				}
				return getAttachments(ctx, lw.wi)
			}),

		"comment": scriptrt.MakeStarFn(
			"Add a comment to the work item.",
			[]scriptrt.Param{
				{Name: "comment", Doc: "The comment text."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, comment string) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("comment must be called within a temporal context")
				}
				return addComment(ctx, lw.wi, comment)
			}),

		"comments": scriptrt.MakeStarFn(
			"Get all comments on the work item.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "comments", Doc: "List of Comment objects."},
			},
			func(t *starlark.Thread) ([]*Comment, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("comments must be called within a temporal context")
				}
				return getComments(ctx, lw.wi)
			}),

		"update_custom_field": scriptrt.MakeStarFn(
			"Update a custom field on the work item.",
			[]scriptrt.Param{
				{Name: "field_name_or_id", Doc: "The field name or ID (e.g., 'Category' or 'customfield_12345')."},
				{Name: "value", Doc: "The value to set for the field."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, fieldNameOrID string, value any) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("update_custom_field must be called within a temporal context")
				}
				return updateField(ctx, lw.wi, fieldNameOrID, value)
			}),

		"status": scriptrt.MakeStarFn(
			"Get the current status of the work item.",
			[]scriptrt.Param{
				{Name: "historical", Doc: "Optional list of statuses to check in history. Returns the first match.", Optional: true, Default: []string{}},
			},
			[]scriptrt.Return{
				{Name: "status", Doc: "The current status or first historical match."},
			},
			func(t *starlark.Thread, historical []string) (string, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return "", fmt.Errorf("status must be called within a temporal context")
				}
				return getStatus(ctx, lw, historical)
			}),

		"transition": scriptrt.MakeStarFn(
			"Transition the work item to a new state.",
			[]scriptrt.Param{
				{Name: "state", Doc: "The target state name or transition name."},
				{Name: "comment", Doc: "Comment to add with the transition."},
				{Name: "fields", Doc: "Optional fields to update during transition.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, state string, comment string, fields map[string]any) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("transition must be called within a temporal context")
				}
				return transitionState(ctx, lw.wi, state, comment, fields)
			}),

		"transform": scriptrt.MakeStarFn(
			"Transform the work item data using a template.",
			[]scriptrt.Param{
				{Name: "template", Doc: "The Go template string."},
			},
			[]scriptrt.Return{
				{Name: "transformed", Doc: "The rendered template text."},
			},
			func(t *starlark.Thread, template string) (string, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return "", fmt.Errorf("transform must be called within a temporal context")
				}
				return transformWorkItem(ctx, lw.wi, template)
			}),

		"wait_for_change": scriptrt.MakeStarFn(
			"Wait for the work item to match a JQL condition.",
			[]scriptrt.Param{
				{Name: "query", Doc: "The JQL query condition (e.g., 'status = CLOSED')."},
				{Name: "timeout", Doc: "Optional timeout duration (e.g., '1h', '30m').", Optional: true, Default: ""},
				{Name: "retry_timeout_fn", Doc: "Optional function to call on timeout. Should accept the work item and return bool.", Optional: true, Default: nil},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, query string, timeout string, retryTimeoutFn *starlark.Function) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("wait_for_change must be called within a temporal context")
				}
				return waitForChange(ctx, lw, query, timeout, retryTimeoutFn, t)
			}),

		"fields": scriptrt.MakeStarFn(
			"Retrieve specific field values as a dict.",
			[]scriptrt.Param{
				{Name: "fields", Doc: "List of field names to retrieve."},
			},
			[]scriptrt.Return{
				{Name: "field_values", Doc: "Dict mapping field names to their values."},
			},
			func(t *starlark.Thread, fields []string) (map[string]any, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("fields must be called within a temporal context")
				}
				return getFields(ctx, lw.wi, fields)
			}),

		"as_workitem": scriptrt.MakeStarFn("Get the jira.open() work item handle for the same underlying Jira issue.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "workitem", Doc: "The jira.open() work item."},
			}, func(t *starlark.Thread) (*WorkItem, error) {
				return lw.wi, nil
			}),
	}
}

// Comment represents a Jira comment (for jirasm legacy compatibility)
type Comment struct {
	ID      string
	Author  string
	Body    string
	Created time.Time
	Public  bool
}

func (c *Comment) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"id":      scriptrt.MakeStarValue("The comment ID.", c.ID),
		"author":  scriptrt.MakeStarValue("The comment author.", c.Author),
		"body":    scriptrt.MakeStarValue("The comment body text.", c.Body),
		"created": scriptrt.MakeStarValue("The comment creation time.", c.Created),
		"public":  scriptrt.MakeStarValue("Whether the comment is public.", c.Public),
	}
}
