// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// LegacyNamespace provides the jira.legacy namespace for standard Jira Cloud / on-prem instances.
// Use jira.sm.legacy instead when talking to a Jira Service Management server.
type LegacyNamespace struct{}

func (ln *LegacyNamespace) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"open": scriptrt.MakeStarFn(
			"Open a standard Jira connection with jirasm-compatible interface. DEPRECATED: Use jira.open() for new code.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The connection name configured in the jira module."},
				{Name: "project_key", Doc: "Jira project key (e.g. \"DEMO\"). Prepended to all create_request and query_requests calls."},
				{Name: "issue_type_name", Doc: "Jira issue type name (e.g. \"Story\"). Prepended as a default to create_request calls only."},
				{Name: "default_create_fields", Doc: "Additional default fields for create_request(). Merged with project_key and issue_type_name; explicit fields= override these.", Optional: true, Default: map[string]any{}},
				{Name: "default_query_fields", Doc: "Additional JQL fields prepended to query_requests(). Merged with project_key only.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "connection", Doc: "A connection with jirasm-compatible methods."},
			},
			func(t *starlark.Thread, name, projectKey, issueTypeName string, defaultCreateFields, defaultQueryFields map[string]any) (*ServiceManagementLegacyConnection, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				effectiveCreate := make(map[string]any, len(defaultCreateFields)+2)
				for k, v := range defaultCreateFields {
					effectiveCreate[k] = v
				}
				effectiveCreate["project"] = projectKey
				effectiveCreate["issuetype"] = issueTypeName

				effectiveQuery := make(map[string]any, len(defaultQueryFields)+1)
				for k, v := range defaultQueryFields {
					effectiveQuery[k] = v
				}
				effectiveQuery["project"] = projectKey

				return &ServiceManagementLegacyConnection{
					conn:                &Connection{Name: name, session: s},
					defaultCreateFields: effectiveCreate,
					defaultQueryFields:  effectiveQuery,
				}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
	}
}
