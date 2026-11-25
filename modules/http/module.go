// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/url"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	startime "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/time"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// httpFileSourceName is the FileSource identifier for files streamed from an
// authenticated HTTP endpoint (see http.file / OpenFile).
const httpFileSourceName = "http"

const postResultError = "HTTP POST failed before a response was recorded"

// Response is the activity (and Starlark) result for HTTP requests.
type Response struct {
	Body       string        `json:"body"`
	StatusCode int           `json:"status_code"`
	RetryAfter time.Duration `json:"retry_after,omitempty"`
}

// RaiseForStatus returns an error unless the status code is 2xx. The error
// includes only the status code: response bodies and headers can carry
// credentials or other secrets, so they must never end up in error text.
func (r *Response) RaiseForStatus() error {
	if r.StatusCode >= 200 && r.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("HTTP status %d", r.StatusCode)
}

// pathEscape percent-encodes value for safe use as a single URL path segment.
// The thread parameter exists only to satisfy the scriptrt binding contract;
// a workflow.Context is deliberately not used so the function stays callable
// outside Temporal workflows (validation, REPL).
func pathEscape(_ *starlark.Thread, value string) (string, error) {
	return url.PathEscape(value), nil
}

// Attrs exposes Response to Starlark.
func (r *Response) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"body":        scriptrt.MakeStarValue("Response body as a string.", r.Body),
		"status_code": scriptrt.MakeStarValue("HTTP status code.", r.StatusCode),
		"retry_after": scriptrt.MakeStarValue("Positive Retry-After duration, or zero when the response did not provide one.", startime.Duration(r.RetryAfter)),
		"raise_for_status": scriptrt.MakeStarFn(
			"Fail unless the status code is 2xx. The error carries only the status code, never the response body or headers. Combine with maestro={\"use_result\": True} to branch instead of failing.",
			nil,
			nil,
			func(_ *starlark.Thread) error { return r.RaiseForStatus() },
		),
	}
}

// httpFileRef is the opaque FileSourceInternalID payload for an http-sourced File.
// It carries only the URL and an optional auth profile name -- never a token.
type httpFileRef struct {
	URL  string `json:"url"`
	Auth string `json:"auth,omitempty"`
}

// Module exposes HTTP requests (get/post/put/patch/upload) and an authenticated
// download FileSource from workflow activities (worker egress).
type Module struct {
	sa         *activities
	getFn      temporalutil.ExecuteActivityFunc[requestActivityArgs, Response]
	postFn     temporalutil.ExecuteActivityFunc[requestActivityArgs, Response]
	putFn      temporalutil.ExecuteActivityFunc[requestActivityArgs, Response]
	patchFn    temporalutil.ExecuteActivityFunc[requestActivityArgs, Response]
	uploadFn   temporalutil.ExecuteActivityFunc[requestActivityArgs, Response]
	pollJSONFn temporalutil.ExecuteActivityFunc[pollJSONActivityArgs, Response]
}

// NewModule registers http activities on the worker.
func NewModule(cfg *ModuleConfig, w worker.Worker) (*Module, error) {
	if cfg == nil {
		cfg = &ModuleConfig{}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	timeout, err := cfg.requestTimeout()
	if err != nil {
		return nil, err
	}
	sa := &activities{
		client:       newHTTPClient(timeout, cfg.ForceIPv4, cfg.DisableHTTP2),
		timeout:      timeout,
		auth:         cfg.Auth,
		disableHTTP2: cfg.DisableHTTP2,
	}
	// Re-authorize redirects against the auth profile allowlist so a redirect
	// can't forward the bearer token to a host outside it.
	sa.client.CheckRedirect = sa.checkRedirect

	t := temporalutil.Timeout{
		StartToClose:    timeout + 30*time.Second,
		ScheduleToClose: timeout + 2*time.Minute,
	}

	m := &Module{
		sa:         sa,
		getFn:      temporalutil.RegisterActivity(w, "http", "get", sa.Get, t),
		postFn:     temporalutil.RegisterActivity(w, "http", "post", sa.Post, t),
		putFn:      temporalutil.RegisterActivity(w, "http", "put", sa.Put, t),
		patchFn:    temporalutil.RegisterActivity(w, "http", "patch", sa.Patch, t),
		uploadFn:   temporalutil.RegisterActivity(w, "http", "upload", sa.Upload, t),
		pollJSONFn: temporalutil.RegisterActivity(w, "http", "poll_json", sa.PollJSON, t),
	}
	return m, nil
}

// StarTypes implements scriptrt.Module.
func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("HTTP response body and status code.", &Response{}),
		scriptrt.MakeStarType("Temporal retry policy for one HTTP activity.", &RetryPolicy{}),
	}
}

// Doc implements scriptrt.Module.
func (m *Module) Doc() string {
	return "http performs HTTP requests from the Remediation Orchestrator worker. Header `{secret:NAME}` placeholders resolve inside the activity. GET and POST accept explicit secret names for a URL base, GET query fields, and POST JSON body fields. Ordinary URL, query, and body text stays literal; poll_json supports header placeholders. Set `auth` to a configured OAuth2 client-credentials profile to attach a bearer token minted inside the activity."
}

// FileSourceSpecs implements scriptrt.fileSourceProvider so http-sourced Files can
// be opened by ticket.attach() and other File consumers.
func (m *Module) FileSourceSpecs() []scriptrt.FileSourceSpec {
	return []scriptrt.FileSourceSpec{{Name: httpFileSourceName, Source: m}}
}

// OpenFile implements scriptrt.FileSource, streaming an authenticated GET with
// the token minted at open time, so it never appears in workflow history.
func (m *Module) OpenFile(ctx context.Context, _ string, internalID string) (io.ReadCloser, error) {
	var ref httpFileRef
	if err := json.Unmarshal([]byte(internalID), &ref); err != nil {
		return nil, fmt.Errorf("http: invalid file reference: %w", err)
	}
	if ref.URL == "" {
		return nil, fmt.Errorf("http: file reference has no url")
	}

	req, err := stdhttp.NewRequestWithContext(ctx, stdhttp.MethodGet, ref.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("http: build download request: %w", err)
	}
	if m.sa.disableHTTP2 {
		req.Header.Set("Connection", "close")
	}
	req, err = m.sa.applyAuth(req, ref.Auth)
	if err != nil {
		return nil, err
	}

	resp, err := m.sa.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http: download failed: %w", err)
	}
	if resp.StatusCode != stdhttp.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("http: download failed with status %d", resp.StatusCode)
	}
	return resp.Body, nil
}

// ToStarDict implements scriptrt.Module.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"retry_policy": scriptrt.MakeStarFn(
			"Build a Temporal activity retry policy for an HTTP request. Zero values use Temporal defaults; maximum_attempts=1 disables retries. HTTP status codes are returned responses unless http.poll_json explicitly marks them retryable.",
			[]scriptrt.Param{
				{Name: "initial_interval", Doc: "Delay before the first retry.", Optional: true, Default: time.Duration(0)},
				{Name: "backoff_coefficient", Doc: "Multiplier applied to each retry delay.", Optional: true, Default: float64(0)},
				{Name: "maximum_interval", Doc: "Maximum delay between retries.", Optional: true, Default: time.Duration(0)},
				{Name: "maximum_attempts", Doc: "Maximum activity attempts; one disables retries and zero is unlimited.", Optional: true, Default: int64(0)},
				{Name: "non_retryable_error_types", Doc: "Activity error types that Temporal must not retry.", Optional: true, Default: []string{}},
			},
			[]scriptrt.Return{{Name: "policy", Doc: "Retry policy accepted by every HTTP request function."}},
			newRetryPolicy,
			scriptrt.AllowDuringValidation(),
		),
		"path_escape": scriptrt.MakeStarFn(
			"Percent-encode a string for safe use as a single URL path segment (Go net/url PathEscape).",
			[]scriptrt.Param{
				{Name: "value", Doc: "The string to encode."},
			},
			[]scriptrt.Return{{Name: "encoded", Doc: "The percent-encoded path segment."}},
			pathEscape,
		),
		"get": scriptrt.MakeStarFn(
			"HTTP GET from the worker. Header placeholders and explicit secret fields resolve inside the activity; URL and query values stay literal. Set `auth` to a configured OAuth2 profile name to attach a bearer token. Returns Response with body and status_code.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to GET."},
				{Name: "headers", Doc: "Request headers (string to string).", Optional: true, Default: map[string]string{}},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
				{Name: "query", Doc: "Optional query parameters with string, integer, float, or boolean literal values.", Optional: true, Default: map[string]any{}},
				{Name: "url_base_secret", Doc: "Secret name holding the HTTP URL base; url must be a path starting with /.", Optional: true, Default: ""},
				{Name: "query_secrets", Doc: "Query parameter names mapped to secret names.", Optional: true, Default: map[string]string{}},
				retryParam(),
			},
			[]scriptrt.Return{{Name: "response", Doc: "Response with body and status_code."}},
			func(ctx workflow.Context, url string, headers map[string]string, auth string, query map[string]any, urlBaseSecret string, querySecrets map[string]string, retry starlark.Value) (*Response, error) {
				policy, err := retryPolicyFromStar(retry)
				if err != nil {
					return nil, err
				}
				return m.request(ctx, m.getFn, requestActivityArgs{
					URL:           url,
					URLBaseSecret: urlBaseSecret,
					Query:         query,
					QuerySecrets:  querySecrets,
					Headers:       headers,
					AuthProfile:   auth,
					retryPolicy:   policy,
				})
			},
		),
		"poll_json": scriptrt.MakeStarFn(
			"Poll HTTP GET from the worker until one JSON object path equals a terminal scalar. Header values may use `{secret:NAME}` placeholders. Returns Response and an empty error on a match, an unlisted non-2xx response, or a listed non-2xx response matching the optional terminal error selector; retry exhaustion returns None and a safe error string.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to GET."},
				{Name: "path", Doc: "Non-empty list of JSON object keys leading to the scalar value to inspect."},
				{Name: "terminal_values", Doc: "Non-empty list of string, boolean, or signed 64-bit integer values that stop polling."},
				{Name: "max_duration", Doc: "Positive maximum duration for all polling attempts."},
				{Name: "headers", Doc: "Request headers (string to string).", Optional: true, Default: map[string]string{}},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
				{Name: "retryable_status_codes", Doc: "Non-2xx HTTP status codes that should continue polling.", Optional: true, Default: starlark.None},
				{Name: "terminal_error_path", Doc: "Optional JSON path inspected on otherwise retryable non-2xx responses.", Optional: true, Default: []string{}},
				{Name: "terminal_error_values", Doc: "Values that return a matching non-2xx response instead of retrying it.", Optional: true, Default: starlark.None},
				retryParam(),
			},
			[]scriptrt.Return{
				{Name: "response", Doc: "Matching Response, any non-2xx Response, or None when polling failed before either was returned."},
				{Name: "error", Doc: "Empty when response is set; otherwise a safe polling error."},
			},
			func(
				ctx workflow.Context,
				url string,
				path []string,
				terminalValues starlark.Value,
				maxDuration time.Duration,
				headers map[string]string,
				auth string,
				retryableStatusCodes starlark.Value,
				terminalErrorPath []string,
				terminalErrorValues starlark.Value,
				retry starlark.Value,
			) (*Response, string, error) {
				policy, err := retryPolicyFromStar(retry)
				if err != nil {
					return nil, "", err
				}
				return m.pollJSON(ctx, url, path, terminalValues, maxDuration, headers, auth, retryableStatusCodes, policy, terminalErrorPath, terminalErrorValues)
			},
		),
		"post": scriptrt.MakeStarFn(
			"HTTP POST from the worker. Header placeholders and explicit secret fields resolve inside the activity; URL and body text stay literal. Set `auth` to a configured OAuth2 profile name. Returns Response with body and status_code.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to POST."},
				{Name: "body", Doc: "Request body.", Optional: true, Default: ""},
				{Name: "headers", Doc: "Request headers (string to string).", Optional: true, Default: map[string]string{}},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
				{Name: "content_type", Doc: "Content-Type header for the body.", Optional: true, Default: "application/json"},
				{Name: "url_base_secret", Doc: "Secret name holding the HTTP URL base; url must be a path starting with /.", Optional: true, Default: ""},
				{Name: "body_secrets", Doc: "Top-level JSON body field names mapped to secret names; fields must not already exist.", Optional: true, Default: map[string]string{}},
				retryParam(),
			},
			[]scriptrt.Return{{Name: "response", Doc: "Response with body and status_code."}},
			func(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, urlBaseSecret string, bodySecrets map[string]string, retry starlark.Value) (*Response, error) {
				policy, err := retryPolicyFromStar(retry)
				if err != nil {
					return nil, err
				}
				return m.postRequestWithSecrets(ctx, url, body, headers, auth, contentType, policy, urlBaseSecret, bodySecrets)
			},
		),
		"post_result": scriptrt.MakeStarFn(
			"HTTP POST from the worker with explicit activity-error handling. HTTP responses of every status return normally. A non-cancellation activity failure returns None and a safe error string; workflow cancellation still propagates.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to POST."},
				{Name: "body", Doc: "Request body.", Optional: true, Default: ""},
				{Name: "headers", Doc: "Request headers (string to string).", Optional: true, Default: map[string]string{}},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
				{Name: "content_type", Doc: "Content-Type header for the body.", Optional: true, Default: "application/json"},
				{Name: "url_base_secret", Doc: "Secret name holding the HTTP URL base; url must be a path starting with /.", Optional: true, Default: ""},
				{Name: "body_secrets", Doc: "Top-level JSON body field names mapped to secret names; fields must not already exist.", Optional: true, Default: map[string]string{}},
				retryParam(),
			},
			[]scriptrt.Return{
				{Name: "response", Doc: "Response of any HTTP status, or None when the activity failed before recording one."},
				{Name: "error", Doc: "Empty when response is set; otherwise a safe ambiguous-request error."},
			},
			func(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, urlBaseSecret string, bodySecrets map[string]string, retry starlark.Value) (*Response, string, error) {
				policy, err := retryPolicyFromStar(retry)
				if err != nil {
					return nil, "", err
				}
				return m.postResultWithSecrets(ctx, url, body, headers, auth, contentType, policy, urlBaseSecret, bodySecrets)
			},
		),
		"put": scriptrt.MakeStarFn(
			"HTTP PUT from the worker. Header values may use `{secret:NAME}` placeholders. Set `auth` to a configured OAuth2 profile name. Returns Response with body and status_code.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to PUT."},
				{Name: "body", Doc: "Request body.", Optional: true, Default: ""},
				{Name: "headers", Doc: "Request headers (string to string).", Optional: true, Default: map[string]string{}},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
				{Name: "content_type", Doc: "Content-Type header for the body.", Optional: true, Default: "application/json"},
				retryParam(),
			},
			[]scriptrt.Return{{Name: "response", Doc: "Response with body and status_code."}},
			func(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, retry starlark.Value) (*Response, error) {
				policy, err := retryPolicyFromStar(retry)
				if err != nil {
					return nil, err
				}
				return m.request(ctx, m.putFn, requestActivityArgs{
					URL:         url,
					Body:        body,
					Headers:     headers,
					AuthProfile: auth,
					ContentType: contentType,
					retryPolicy: policy,
				})
			},
		),
		"patch": scriptrt.MakeStarFn(
			"HTTP PATCH from the worker. Header values may use `{secret:NAME}` placeholders. Set `auth` to a configured OAuth2 profile name. Returns Response with body and status_code.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to PATCH."},
				{Name: "body", Doc: "Request body.", Optional: true, Default: ""},
				{Name: "headers", Doc: "Request headers (string to string).", Optional: true, Default: map[string]string{}},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
				{Name: "content_type", Doc: "Content-Type header for the body.", Optional: true, Default: "application/json"},
				retryParam(),
			},
			[]scriptrt.Return{{Name: "response", Doc: "Response with body and status_code."}},
			func(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, retry starlark.Value) (*Response, error) {
				policy, err := retryPolicyFromStar(retry)
				if err != nil {
					return nil, err
				}
				return m.request(ctx, m.patchFn, requestActivityArgs{
					URL:         url,
					Body:        body,
					Headers:     headers,
					AuthProfile: auth,
					ContentType: contentType,
					retryPolicy: policy,
				})
			},
		),
		"upload": scriptrt.MakeStarFn(
			"HTTP POST of a single file as multipart/form-data. The file is opened and streamed inside the activity. Set `auth` to a configured OAuth2 profile name. Returns Response with body and status_code.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to POST the multipart body to."},
				{Name: "file", Doc: "The file to upload (scriptrt.File)."},
				{Name: "field", Doc: "The multipart form field name.", Optional: true, Default: "file"},
				{Name: "headers", Doc: "Request headers (string to string).", Optional: true, Default: map[string]string{}},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
				retryParam(),
			},
			[]scriptrt.Return{{Name: "response", Doc: "Response with body and status_code."}},
			func(ctx workflow.Context, url string, file *scriptrt.File, field string, headers map[string]string, auth string, retry starlark.Value) (*Response, error) {
				policy, err := retryPolicyFromStar(retry)
				if err != nil {
					return nil, err
				}
				return m.request(ctx, m.uploadFn, requestActivityArgs{
					URL:         url,
					Headers:     headers,
					AuthProfile: auth,
					Multipart:   []multipartPart{{Field: field, File: file}},
					retryPolicy: policy,
				})
			},
		),
		"file": scriptrt.MakeStarFn(
			"Build a File that, when attached (e.g. ticket.attach), streams an authenticated GET of `url`. The bearer token is minted at open time and never enters workflow history.",
			[]scriptrt.Param{
				{Name: "url", Doc: "Full URL to download when the file is opened."},
				{Name: "name", Doc: "File name (defaults to the last URL path segment).", Optional: true, Default: ""},
				{Name: "auth", Doc: "OAuth2 client-credentials profile name.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "file", Doc: "A File backed by the http FileSource."}},
			func(_ workflow.Context, url, name, auth string) (*scriptrt.File, error) {
				return m.File(url, name, auth)
			},
		),
	}
}

// Get performs an HTTP GET. Exported so other Go modules can reuse the http
// module's worker egress path (secrets, auth profiles); auth names a profile,
// or "" for none.
func (m *Module) Get(ctx workflow.Context, url string, headers map[string]string, auth string) (*Response, error) {
	return m.request(ctx, m.getFn, requestActivityArgs{URL: url, Headers: headers, AuthProfile: auth})
}

// Post performs an HTTP POST with the given body and content type.
func (m *Module) Post(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, retry bool) (*Response, error) {
	var retryPolicy *RetryPolicy
	if !retry {
		retryPolicy = &RetryPolicy{MaximumAttempts: 1}
	}
	return m.postRequest(ctx, url, body, headers, auth, contentType, retryPolicy)
}

// HasAuthProfile lets Go consumers reject missing profiles before scheduling
// authenticated requests. It does not mint tokens or expose credentials.
func (m *Module) HasAuthProfile(name string) bool {
	if m == nil || m.sa == nil {
		return false
	}
	_, exists := m.sa.auth[name]
	return exists
}

// ValidateAuthProfileURL checks the profile's URL policy without minting a token
// or sending a request. Activities can preflight multi-step delivery; each
// request still enforces the same policy before sending credentials.
func (m *Module) ValidateAuthProfileURL(name, rawURL string) error {
	if !m.HasAuthProfile(name) {
		return fmt.Errorf("http: unknown auth profile %q", name)
	}
	return m.sa.authorizeURL(name, rawURL)
}

func (m *Module) postRequest(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, retryPolicy *RetryPolicy) (*Response, error) {
	return m.postRequestWithSecrets(ctx, url, body, headers, auth, contentType, retryPolicy, "", nil)
}

func (m *Module) postRequestWithSecrets(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, retryPolicy *RetryPolicy, urlBaseSecret string, bodySecrets map[string]string) (*Response, error) {
	return m.request(ctx, m.postFn, requestActivityArgs{
		URL:           url,
		URLBaseSecret: urlBaseSecret,
		Body:          body,
		BodySecrets:   bodySecrets,
		Headers:       headers,
		AuthProfile:   auth,
		ContentType:   contentType,
		retryPolicy:   retryPolicy,
	})
}

func (m *Module) postResult(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, retryPolicy *RetryPolicy) (*Response, string, error) {
	return m.postResultWithSecrets(ctx, url, body, headers, auth, contentType, retryPolicy, "", nil)
}

func (m *Module) postResultWithSecrets(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string, retryPolicy *RetryPolicy, urlBaseSecret string, bodySecrets map[string]string) (*Response, string, error) {
	response, err := m.postRequestWithSecrets(ctx, url, body, headers, auth, contentType, retryPolicy, urlBaseSecret, bodySecrets)
	if err == nil {
		return response, "", nil
	}
	if temporal.IsCanceledError(err) {
		return nil, "", err
	}
	return nil, postResultError, nil
}

// Put performs an HTTP PUT with the given body and content type.
func (m *Module) Put(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string) (*Response, error) {
	return m.request(ctx, m.putFn, requestActivityArgs{URL: url, Body: body, Headers: headers, AuthProfile: auth, ContentType: contentType})
}

// Patch performs an HTTP PATCH with the given body and content type.
func (m *Module) Patch(ctx workflow.Context, url, body string, headers map[string]string, auth, contentType string) (*Response, error) {
	return m.request(ctx, m.patchFn, requestActivityArgs{URL: url, Body: body, Headers: headers, AuthProfile: auth, ContentType: contentType})
}

// Upload POSTs a single file as multipart/form-data under the given field name.
func (m *Module) Upload(ctx workflow.Context, url string, file *scriptrt.File, field string, headers map[string]string, auth string) (*Response, error) {
	return m.request(ctx, m.uploadFn, requestActivityArgs{
		URL:         url,
		Headers:     headers,
		AuthProfile: auth,
		Multipart:   []multipartPart{{Field: field, File: file}},
	})
}

// File builds a File that streams an authed GET of url when opened (e.g. by
// ticket.attach); the token is minted at open time and never enters history.
func (m *Module) File(url, name, auth string) (*scriptrt.File, error) {
	return newHTTPFile(url, name, auth)
}

// request authorizes placeholders for expansion inside the activity. The HTTP
// method is set inside the activity, so it is absent from recorded args.
func (m *Module) request(ctx workflow.Context, activityFn temporalutil.ExecuteActivityFunc[requestActivityArgs, Response], args requestActivityArgs) (*Response, error) {
	names, err := secretNamesFromRequest(args)
	if err != nil {
		return nil, err
	}
	if len(names) > 0 {
		ctx = secrets.Provide(ctx, names)
	}
	if args.retryPolicy != nil {
		return activityFn(ctx, args, temporalutil.WithActivityRetryPolicy(args.retryPolicy.temporalPolicy())).Get(ctx)
	}
	return activityFn(ctx, args).Get(ctx)
}

// newHTTPFile builds a File whose FileSourceInternalID encodes the URL and auth
// profile for the http FileSource to open later.
func newHTTPFile(url, name, auth string) (*scriptrt.File, error) {
	if url == "" {
		return nil, fmt.Errorf("http: file url is required")
	}
	if name == "" {
		name = lastPathSegment(url)
	}
	if name == "" {
		return nil, fmt.Errorf("http: cannot derive filename from url %q", url)
	}
	ref, err := json.Marshal(httpFileRef{URL: url, Auth: auth})
	if err != nil {
		return nil, fmt.Errorf("http: encode file reference: %w", err)
	}
	return scriptrt.NewFile(name, httpFileSourceName, string(ref)), nil
}

// lastPathSegment returns the final path segment of a URL, ignoring any query or
// fragment, as a fallback file name.
func lastPathSegment(rawURL string) string {
	trimmed := rawURL
	if idx := strings.IndexAny(trimmed, "?#"); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	if idx := strings.LastIndex(trimmed, "/"); idx >= 0 {
		return trimmed[idx+1:]
	}
	return trimmed
}
