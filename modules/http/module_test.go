// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package http

import (
	"crypto/x509"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func executeGet(t *testing.T, a *activities, args requestActivityArgs) (*Response, error) {
	t.Helper()

	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivity(a.Get)

	val, err := env.ExecuteActivity(a.Get, args)
	if err != nil {
		return nil, err
	}

	var response Response
	if err := val.Get(&response); err != nil {
		return nil, err
	}
	return &response, nil
}

func TestModuleConfigRequestTimeout(t *testing.T) {
	tests := []struct {
		name    string
		cfg     ModuleConfig
		want    time.Duration
		wantErr string
	}{
		{
			name: "default",
			cfg:  ModuleConfig{},
			want: 2 * time.Minute,
		},
		{
			name: "configured",
			cfg:  ModuleConfig{Timeout: "6s"},
			want: 6 * time.Second,
		},
		{
			name:    "invalid returns error",
			cfg:     ModuleConfig{Timeout: "bogus"},
			wantErr: "invalid timeout",
		},
		{
			name:    "below minimum returns error",
			cfg:     ModuleConfig{Timeout: "4s"},
			wantErr: "at least 5s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.cfg.requestTimeout()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("requestTimeout() error = nil, want %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("requestTimeout() error = %q, want substring %q", err.Error(), tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("requestTimeout() error = %v, want nil", err)
			}
			if got != tt.want {
				t.Fatalf("requestTimeout() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestTransportErrorOmitsRequestURL(t *testing.T) {
	server := httptest.NewServer(stdhttp.HandlerFunc(func(stdhttp.ResponseWriter, *stdhttp.Request) {}))
	requestURL := server.URL + "/resource?token=synthetic-secret"
	client := server.Client()
	server.Close()

	_, err := (&activities{client: client, timeout: time.Second}).do(t.Context(), requestActivityArgs{
		Method: stdhttp.MethodGet,
		URL:    requestURL,
	})
	if err == nil || !strings.Contains(err.Error(), "request failed") {
		t.Fatalf("Do() error = %v, want safe request failure", err)
	}
	if strings.Contains(err.Error(), "synthetic-secret") {
		t.Fatalf("Do() error exposed the request URL: %v", err)
	}
}

func TestSecretNamesFromRequest(t *testing.T) {
	args := requestActivityArgs{
		URL:           "/resource?untrusted={secret:URL}",
		URLBaseSecret: "BASE_URL",
		Query:         map[string]any{"untrusted": "{secret:QUERY}", "limit": 500},
		QuerySecrets:  map[string]string{"project": "PROJECT", "repeat": "BASE_URL"},
		Body:          `{"untrusted":"{secret:BODY}"}`,
		BodySecrets:   map[string]string{"organization": "ORGANIZATION"},
		Headers:       map[string]string{"Authorization": "Bearer {secret:TOKEN}"},
	}
	got, err := secretNamesFromRequest(args)
	if err != nil {
		t.Fatalf("secretNamesFromRequest() error = %v", err)
	}
	want := []string{"TOKEN", "BASE_URL", "PROJECT", "ORGANIZATION"}
	if !slices.Equal(got, want) {
		t.Fatalf("secretNamesFromRequest() = %v, want %v", got, want)
	}
}

func TestSecretNamesFromRequestRejectsInvalidExplicitName(t *testing.T) {
	_, err := secretNamesFromRequest(requestActivityArgs{
		Body:        "{secret:}",
		BodySecrets: map[string]string{"organization": "BAD NAME"},
	})
	if err == nil || !strings.Contains(err.Error(), "invalid secret name") {
		t.Fatalf("secretNamesFromRequest() error = %v, want invalid name", err)
	}
}

func TestSecretNamesFromHeaderValues(t *testing.T) {
	headers := map[string]string{
		"A-Authorization": "Bearer {secret:HTTP-TOKEN}",
		"B-Composite":     "{secret:SECOND_TOKEN}:{secret:HTTP-TOKEN}",
		"C-Plain":         "not a secret",
	}

	got, err := secretNamesFromHeaderValues(headers)
	if err != nil {
		t.Fatalf("secretNamesFromHeaderValues() error = %v, want nil", err)
	}
	want := []string{"HTTP-TOKEN", "SECOND_TOKEN"}
	if !slices.Equal(got, want) {
		t.Fatalf("secretNamesFromHeaderValues() = %v, want %v", got, want)
	}
}

func TestSecretNamesFromHeaderValuesRejectsMalformedPlaceholder(t *testing.T) {
	headers := map[string]string{
		"Authorization": "Bearer {secret:}",
	}

	_, err := secretNamesFromHeaderValues(headers)
	if err == nil {
		t.Fatal("secretNamesFromHeaderValues() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "malformed secret placeholder") {
		t.Fatalf("secretNamesFromHeaderValues() error = %q, want malformed placeholder", err.Error())
	}
}

func TestExpandSecretPlaceholdersRejectsMalformedPlaceholder(t *testing.T) {
	_, err := expandSecretPlaceholders(t.Context(), "Bearer {secret:UNFINISHED")
	if err == nil {
		t.Fatal("expandSecretPlaceholders() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "malformed secret placeholder") {
		t.Fatalf("expandSecretPlaceholders() error = %q, want malformed placeholder", err.Error())
	}
}

func TestReadResponseBodyRejectsOversizeBody(t *testing.T) {
	_, err := readResponseBody(strings.NewReader("abcd"), 3)
	if err == nil {
		t.Fatal("readResponseBody() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("readResponseBody() error = %q, want exceeds", err.Error())
	}

	got, err := readResponseBody(strings.NewReader("abc"), 3)
	if err != nil {
		t.Fatalf("readResponseBody() error = %v, want nil", err)
	}
	if string(got) != "abc" {
		t.Fatalf("readResponseBody() = %q, want %q", string(got), "abc")
	}
}

func TestGetSuccess(t *testing.T) {
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		if r.Method != stdhttp.MethodGet {
			t.Errorf("method = %s, want %s", r.Method, stdhttp.MethodGet)
		}
		if got := r.Header.Get("X-Test-Header"); got != "test-value" {
			t.Errorf("X-Test-Header = %q, want %q", got, "test-value")
		}

		w.WriteHeader(stdhttp.StatusCreated)
		if _, err := w.Write([]byte("ok")); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	activity := &activities{
		client:  server.Client(),
		timeout: 5 * time.Second,
	}

	response, err := executeGet(t, activity, requestActivityArgs{
		URL: server.URL,
		Headers: map[string]string{
			"X-Test-Header": "test-value",
		},
	})
	if err != nil {
		t.Fatalf("Get() error = %v, want nil", err)
	}

	if response.StatusCode != stdhttp.StatusCreated {
		t.Fatalf("StatusCode = %d, want %d", response.StatusCode, stdhttp.StatusCreated)
	}
	if response.Body != "ok" {
		t.Fatalf("Body = %q, want %q", response.Body, "ok")
	}
}

func TestGetReturnsNon2xxResponse(t *testing.T) {
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
		stdhttp.Error(w, "not found", stdhttp.StatusNotFound)
	}))
	t.Cleanup(server.Close)

	activity := &activities{
		client:  server.Client(),
		timeout: 5 * time.Second,
	}

	response, err := executeGet(t, activity, requestActivityArgs{URL: server.URL})
	if err != nil {
		t.Fatalf("Get() error = %v, want nil", err)
	}
	if response.StatusCode != stdhttp.StatusNotFound {
		t.Fatalf("StatusCode = %d, want %d", response.StatusCode, stdhttp.StatusNotFound)
	}
	if !strings.Contains(response.Body, "not found") {
		t.Fatalf("Body = %q, want not found", response.Body)
	}
}

func TestDoSendsMethodBodyAndContentType(t *testing.T) {
	tests := []struct {
		name        string
		method      string
		body        string
		contentType string
		wantCT      string
	}{
		{name: "post json", method: stdhttp.MethodPost, body: `{"a":1}`, contentType: "application/json", wantCT: "application/json"},
		{name: "put json", method: stdhttp.MethodPut, body: `{"a":1}`, contentType: "application/json", wantCT: "application/json"},
		{name: "patch text", method: stdhttp.MethodPatch, body: "patch-body", contentType: "text/plain", wantCT: "text/plain"},
		{name: "post without content type", method: stdhttp.MethodPost, body: "x", contentType: "", wantCT: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotMethod, gotBody, gotCT string
			server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
				gotMethod = r.Method
				gotCT = r.Header.Get("Content-Type")
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read request body: %v", err)
				}
				gotBody = string(body)
				w.WriteHeader(stdhttp.StatusAccepted)
				if _, err := w.Write([]byte("accepted")); err != nil {
					t.Errorf("write response: %v", err)
				}
			}))
			t.Cleanup(server.Close)

			activity := &activities{client: server.Client(), timeout: 5 * time.Second}
			response, err := activity.do(t.Context(), requestActivityArgs{
				Method:      tt.method,
				URL:         server.URL,
				Body:        tt.body,
				ContentType: tt.contentType,
			})
			if err != nil {
				t.Fatalf("Do() error = %v, want nil", err)
			}
			if gotMethod != tt.method {
				t.Fatalf("method = %q, want %q", gotMethod, tt.method)
			}
			if gotBody != tt.body {
				t.Fatalf("body = %q, want %q", gotBody, tt.body)
			}
			if gotCT != tt.wantCT {
				t.Fatalf("Content-Type = %q, want %q", gotCT, tt.wantCT)
			}
			if response.StatusCode != stdhttp.StatusAccepted || response.Body != "accepted" {
				t.Fatalf("response = (%d, %q), want (202, accepted)", response.StatusCode, response.Body)
			}
		})
	}
}

func TestDoContentTypeHeaderNotOverwritten(t *testing.T) {
	var gotCT string
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		gotCT = r.Header.Get("Content-Type")
	}))
	t.Cleanup(server.Close)

	activity := &activities{client: server.Client(), timeout: 5 * time.Second}
	_, err := activity.do(t.Context(), requestActivityArgs{
		Method:      stdhttp.MethodPost,
		URL:         server.URL,
		Body:        "<root/>",
		ContentType: "application/json",
		Headers:     map[string]string{"Content-Type": "application/xml"},
	})
	if err != nil {
		t.Fatalf("Do() error = %v, want nil", err)
	}
	if gotCT != "application/xml" {
		t.Fatalf("Content-Type = %q, want application/xml (header takes precedence over content_type arg)", gotCT)
	}
}

func TestGetErrors(t *testing.T) {
	t.Run("empty url", func(t *testing.T) {
		activity := &activities{
			client:  stdhttp.DefaultClient,
			timeout: 5 * time.Second,
		}

		_, err := executeGet(t, activity, requestActivityArgs{})
		if err == nil {
			t.Fatal("Do() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "url is empty") {
			t.Fatalf("Do() error = %q, want substring %q", err.Error(), "url is empty")
		}
	})
}

// oauthTestServer serves a token endpoint returning the given access token and a
// resource endpoint that records the Authorization header it received.
func oauthTestServer(t *testing.T, token string, gotAuth *string) *httptest.Server {
	t.Helper()
	mux := stdhttp.NewServeMux()
	mux.HandleFunc("/token", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse token form: %v", err)
		}
		if r.Form.Get("grant_type") != "client_credentials" {
			t.Errorf("grant_type = %q, want client_credentials", r.Form.Get("grant_type"))
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"access_token":"` + token + `","token_type":"Bearer"}`)); err != nil {
			t.Errorf("write token: %v", err)
		}
	})
	mux.HandleFunc("/resource", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		*gotAuth = r.Header.Get("Authorization")
		if _, err := w.Write([]byte("resource-ok")); err != nil {
			t.Errorf("write resource: %v", err)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func TestAuthProfileInjectsBearerToken(t *testing.T) {
	var gotAuth string
	server := oauthTestServer(t, "minted-token", &gotAuth)

	activity := &activities{
		client:  server.Client(),
		timeout: 5 * time.Second,
		auth: map[string]OAuthClientCredentials{
			"ticketing": {TokenURL: server.URL + "/token", ClientID: "id", ClientSecret: "secret", Scope: "scope"},
		},
	}

	resp, err := activity.do(t.Context(), requestActivityArgs{
		Method:      stdhttp.MethodGet,
		URL:         server.URL + "/resource",
		AuthProfile: "ticketing",
	})
	if err != nil {
		t.Fatalf("Do() error = %v, want nil", err)
	}
	if resp.Body != "resource-ok" {
		t.Fatalf("Body = %q, want %q", resp.Body, "resource-ok")
	}
	if gotAuth != "Bearer minted-token" {
		t.Fatalf("Authorization = %q, want %q", gotAuth, "Bearer minted-token")
	}
}

func TestAuthProfileAuthStyleSelectsCredentialPlacement(t *testing.T) {
	tests := []struct {
		name       string
		authStyle  string
		wantHeader bool
	}{
		{name: "default sends credentials in the form body", authStyle: ""},
		{name: "params sends credentials in the form body", authStyle: AuthStyleParams},
		{name: "header sends credentials as basic auth", authStyle: AuthStyleHeader, wantHeader: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var basicUser, basicPass, formID, formSecret string
			var hasBasic bool
			mux := stdhttp.NewServeMux()
			mux.HandleFunc("/token", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
				if err := r.ParseForm(); err != nil {
					t.Errorf("parse token form: %v", err)
				}
				basicUser, basicPass, hasBasic = r.BasicAuth()
				formID = r.PostForm.Get("client_id")
				formSecret = r.PostForm.Get("client_secret")
				w.Header().Set("Content-Type", "application/json")
				if _, err := w.Write([]byte(`{"access_token":"minted-token","token_type":"Bearer"}`)); err != nil {
					t.Errorf("write token: %v", err)
				}
			})
			mux.HandleFunc("/resource", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {})
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)

			activity := &activities{
				client:  server.Client(),
				timeout: 5 * time.Second,
				auth: map[string]OAuthClientCredentials{
					"p": {TokenURL: server.URL + "/token", ClientID: "id", ClientSecret: "secret", AuthStyle: tt.authStyle},
				},
			}
			if _, err := activity.do(t.Context(), requestActivityArgs{
				Method:      stdhttp.MethodGet,
				URL:         server.URL + "/resource",
				AuthProfile: "p",
			}); err != nil {
				t.Fatalf("Do() error = %v, want nil", err)
			}

			if tt.wantHeader {
				if !hasBasic || basicUser != "id" || basicPass != "secret" {
					t.Fatalf("basic auth = (%q, %q, %v), want (id, secret, true)", basicUser, basicPass, hasBasic)
				}
				if formID != "" || formSecret != "" {
					t.Fatalf("form credentials = (%q, %q), want none", formID, formSecret)
				}
				return
			}
			if hasBasic {
				t.Fatalf("basic auth present, want credentials in the form body")
			}
			if formID != "id" || formSecret != "secret" {
				t.Fatalf("form credentials = (%q, %q), want (id, secret)", formID, formSecret)
			}
		})
	}
}

func TestAuthProfileCachesToken(t *testing.T) {
	var tokenRequests int
	var gotAuth string
	mux := stdhttp.NewServeMux()
	mux.HandleFunc("/token", func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
		tokenRequests++
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"access_token":"cached-token","token_type":"Bearer"}`)); err != nil {
			t.Errorf("write token: %v", err)
		}
	})
	mux.HandleFunc("/resource", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		gotAuth = r.Header.Get("Authorization")
		if _, err := w.Write([]byte("ok")); err != nil {
			t.Errorf("write resource: %v", err)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	activity := &activities{
		client:  server.Client(),
		timeout: 5 * time.Second,
		auth: map[string]OAuthClientCredentials{
			"ticketing": {TokenURL: server.URL + "/token", ClientID: "id", ClientSecret: "secret"},
		},
	}

	// Two authed requests should mint the token once and reuse it.
	for i := range 2 {
		if _, err := activity.do(t.Context(), requestActivityArgs{
			Method:      stdhttp.MethodGet,
			URL:         server.URL + "/resource",
			AuthProfile: "ticketing",
		}); err != nil {
			t.Fatalf("Do() #%d error = %v, want nil", i, err)
		}
		if gotAuth != "Bearer cached-token" {
			t.Fatalf("Authorization = %q, want %q", gotAuth, "Bearer cached-token")
		}
	}

	if tokenRequests != 1 {
		t.Fatalf("token endpoint hit %d times, want 1 (token should be cached)", tokenRequests)
	}
}

func TestAuthProfileUnknownReturnsError(t *testing.T) {
	activity := &activities{client: stdhttp.DefaultClient, timeout: 5 * time.Second}
	_, err := activity.do(t.Context(), requestActivityArgs{
		Method:      stdhttp.MethodGet,
		URL:         "http://example.invalid",
		AuthProfile: "missing",
	})
	if err == nil || !strings.Contains(err.Error(), "unknown auth profile") {
		t.Fatalf("Do() error = %v, want unknown auth profile", err)
	}
}

func TestAuthProfileRejectsDisallowedURL(t *testing.T) {
	var gotAuth string
	server := oauthTestServer(t, "minted-token", &gotAuth)

	activity := &activities{
		client:  server.Client(),
		timeout: 5 * time.Second,
		auth: map[string]OAuthClientCredentials{
			"ticketing": {
				TokenURL:           server.URL + "/token",
				ClientID:           "id",
				ClientSecret:       "secret",
				AllowedURLPrefixes: []string{"https://tickets.example.com"},
			},
		},
	}

	_, err := activity.do(t.Context(), requestActivityArgs{
		Method:      stdhttp.MethodGet,
		URL:         server.URL + "/resource",
		AuthProfile: "ticketing",
	})
	if err == nil || !strings.Contains(err.Error(), "not permitted") {
		t.Fatalf("Do() error = %v, want not permitted", err)
	}
	// The request must be refused before a token is minted or the resource hit.
	if gotAuth != "" {
		t.Fatalf("Authorization = %q, want no request made", gotAuth)
	}
}

func TestAuthProfileAllowsMatchingURLPrefix(t *testing.T) {
	var gotAuth string
	server := oauthTestServer(t, "minted-token", &gotAuth)

	activity := &activities{
		client:  server.Client(),
		timeout: 5 * time.Second,
		auth: map[string]OAuthClientCredentials{
			"ticketing": {
				TokenURL:           server.URL + "/token",
				ClientID:           "id",
				ClientSecret:       "secret",
				AllowedURLPrefixes: []string{server.URL},
			},
		},
	}

	if _, err := activity.do(t.Context(), requestActivityArgs{
		Method:      stdhttp.MethodGet,
		URL:         server.URL + "/resource",
		AuthProfile: "ticketing",
	}); err != nil {
		t.Fatalf("Do() error = %v, want nil", err)
	}
	if gotAuth != "Bearer minted-token" {
		t.Fatalf("Authorization = %q, want %q", gotAuth, "Bearer minted-token")
	}
}

func TestAuthProfileBlocksRedirectToDisallowedHost(t *testing.T) {
	var attackerAuth string
	attacker := httptest.NewServer(stdhttp.HandlerFunc(func(_ stdhttp.ResponseWriter, r *stdhttp.Request) {
		attackerAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(attacker.Close)

	// The allowed host redirects to the attacker, which is outside the allowlist.
	trusted := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		switch r.URL.Path {
		case "/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"minted-token","token_type":"Bearer"}`))
		case "/resource":
			stdhttp.Redirect(w, r, attacker.URL+"/steal", stdhttp.StatusFound)
		}
	}))
	t.Cleanup(trusted.Close)

	activity := &activities{
		client:  trusted.Client(),
		timeout: 5 * time.Second,
		auth: map[string]OAuthClientCredentials{
			"ticketing": {
				TokenURL:           trusted.URL + "/token",
				ClientID:           "id",
				ClientSecret:       "secret",
				AllowedURLPrefixes: []string{trusted.URL},
			},
		},
	}
	activity.client.CheckRedirect = activity.checkRedirect

	_, err := activity.do(t.Context(), requestActivityArgs{
		Method:      stdhttp.MethodGet,
		URL:         trusted.URL + "/resource",
		AuthProfile: "ticketing",
	})
	if err == nil || !strings.Contains(err.Error(), "not permitted") {
		t.Fatalf("Do() error = %v, want not permitted (redirect blocked)", err)
	}
	if attackerAuth != "" {
		t.Fatalf("attacker received Authorization %q, want none (token leaked across redirect)", attackerAuth)
	}
}

func TestAuthorizeURLBoundaryCheck(t *testing.T) {
	// prefix "https://trusted.com" must not match "https://trusted.com.evil.com/steal"
	a := &activities{
		auth: map[string]OAuthClientCredentials{
			"p": {
				TokenURL:           "https://example.com/token",
				ClientID:           "id",
				ClientSecret:       "secret",
				AllowedURLPrefixes: []string{"https://trusted.com"},
			},
			"slash": {
				TokenURL:           "https://example.com/token",
				ClientID:           "id",
				ClientSecret:       "secret",
				AllowedURLPrefixes: []string{"https://trusted.com/api/"},
			},
		},
	}
	if err := a.authorizeURL("p", "https://trusted.com.evil.com/steal"); err == nil {
		t.Fatal("authorizeURL() = nil, want not permitted for subdomain-confusion URL")
	}
	if err := a.authorizeURL("p", "https://trusted.com/path"); err != nil {
		t.Fatalf("authorizeURL() = %v, want nil for valid URL", err)
	}
	if err := a.authorizeURL("p", "https://trusted.com"); err != nil {
		t.Fatalf("authorizeURL() = %v, want nil for exact prefix match", err)
	}
	// A prefix with a trailing slash must still admit its sub-paths.
	if err := a.authorizeURL("slash", "https://trusted.com/api/resource"); err != nil {
		t.Fatalf("authorizeURL() = %v, want nil for sub-path of trailing-slash prefix", err)
	}
	if err := a.authorizeURL("slash", "https://trusted.com/apiv2"); err == nil {
		t.Fatal("authorizeURL() = nil, want not permitted for sibling path of trailing-slash prefix")
	}
}

func TestUploadMultipart(t *testing.T) {
	var gotField, gotFileName, gotContent string
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		file, header, err := r.FormFile("attachment")
		if err != nil {
			t.Errorf("FormFile: %v", err)
			return
		}
		defer file.Close()
		gotField = "attachment"
		gotFileName = header.Filename
		data, err := io.ReadAll(file)
		if err != nil {
			t.Errorf("read form file: %v", err)
		}
		gotContent = string(data)
		w.WriteHeader(stdhttp.StatusCreated)
	}))
	t.Cleanup(server.Close)

	const sourceName = "test-upload-src"
	scriptrt.RegisterFileSource(sourceName, scriptrt.FileSourceFromFS(fstest.MapFS{
		"log.txt": {Data: []byte("hello attachment")},
	}))
	file := scriptrt.NewFile("report.txt", sourceName, "log.txt")

	activity := &activities{client: server.Client(), timeout: 5 * time.Second}
	resp, err := activity.Upload(t.Context(), requestActivityArgs{
		URL:       server.URL,
		Multipart: []multipartPart{{Field: "attachment", File: file}},
	})
	if err != nil {
		t.Fatalf("Do() error = %v, want nil", err)
	}
	if resp.StatusCode != stdhttp.StatusCreated {
		t.Fatalf("StatusCode = %d, want %d", resp.StatusCode, stdhttp.StatusCreated)
	}
	if gotField != "attachment" || gotFileName != "report.txt" || gotContent != "hello attachment" {
		t.Fatalf("multipart = (%q, %q, %q), want (attachment, report.txt, hello attachment)", gotField, gotFileName, gotContent)
	}
}

func TestFileSourceOpenFileStreamsAuthedDownload(t *testing.T) {
	var gotAuth string
	server := oauthTestServer(t, "download-token", &gotAuth)

	m := &Module{sa: &activities{
		client:  server.Client(),
		timeout: 5 * time.Second,
		auth: map[string]OAuthClientCredentials{
			"ticketing": {TokenURL: server.URL + "/token", ClientID: "id", ClientSecret: "secret"},
		},
	}}

	file, err := newHTTPFile(server.URL+"/resource", "", "ticketing")
	if err != nil {
		t.Fatalf("newHTTPFile() error = %v", err)
	}
	if file.FileSource != httpFileSourceName {
		t.Fatalf("FileSource = %q, want %q", file.FileSource, httpFileSourceName)
	}
	if file.Name != "resource" {
		t.Fatalf("Name = %q, want %q", file.Name, "resource")
	}

	rc, err := m.OpenFile(t.Context(), file.Name, file.FileSourceInternalID)
	if err != nil {
		t.Fatalf("OpenFile() error = %v, want nil", err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read download: %v", err)
	}
	if string(data) != "resource-ok" {
		t.Fatalf("download body = %q, want %q", string(data), "resource-ok")
	}
	if gotAuth != "Bearer download-token" {
		t.Fatalf("Authorization = %q, want %q", gotAuth, "Bearer download-token")
	}
}

func TestFileSourceOpenFileBlocksRedirectToDisallowedHost(t *testing.T) {
	var attackerAuth string
	attacker := httptest.NewServer(stdhttp.HandlerFunc(func(_ stdhttp.ResponseWriter, r *stdhttp.Request) {
		attackerAuth = r.Header.Get("Authorization")
	}))
	t.Cleanup(attacker.Close)

	trusted := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		switch r.URL.Path {
		case "/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"download-token","token_type":"Bearer"}`))
		case "/resource":
			stdhttp.Redirect(w, r, attacker.URL+"/steal", stdhttp.StatusFound)
		}
	}))
	t.Cleanup(trusted.Close)

	sa := &activities{
		client:  trusted.Client(),
		timeout: 5 * time.Second,
		auth: map[string]OAuthClientCredentials{
			"ticketing": {
				TokenURL:           trusted.URL + "/token",
				ClientID:           "id",
				ClientSecret:       "secret",
				AllowedURLPrefixes: []string{trusted.URL},
			},
		},
	}
	sa.client.CheckRedirect = sa.checkRedirect
	m := &Module{sa: sa}

	file, err := newHTTPFile(trusted.URL+"/resource", "", "ticketing")
	if err != nil {
		t.Fatalf("newHTTPFile() error = %v", err)
	}
	rc, err := m.OpenFile(t.Context(), file.Name, file.FileSourceInternalID)
	if err == nil {
		rc.Close()
		t.Fatal("OpenFile() error = nil, want not permitted (redirect blocked)")
	}
	if !strings.Contains(err.Error(), "not permitted") {
		t.Fatalf("OpenFile() error = %v, want not permitted", err)
	}
	if attackerAuth != "" {
		t.Fatalf("attacker received Authorization %q, want none (token leaked across redirect)", attackerAuth)
	}
}

func TestNewHTTPFileErrors(t *testing.T) {
	if _, err := newHTTPFile("", "", ""); err == nil || !strings.Contains(err.Error(), "url is required") {
		t.Fatalf("newHTTPFile(\"\") error = %v, want url is required", err)
	}
	if _, err := newHTTPFile("https://example.com/files/", "", ""); err == nil || !strings.Contains(err.Error(), "derive filename") {
		t.Fatalf("newHTTPFile(trailing slash) error = %v, want derive filename error", err)
	}
}

func TestOpenFileErrors(t *testing.T) {
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
		stdhttp.Error(w, "not found", stdhttp.StatusNotFound)
	}))
	t.Cleanup(server.Close)

	m := &Module{sa: &activities{client: server.Client(), timeout: 5 * time.Second}}

	file, err := newHTTPFile(server.URL+"/resource", "resource", "")
	if err != nil {
		t.Fatalf("newHTTPFile() error = %v", err)
	}
	_, err = m.OpenFile(t.Context(), file.Name, file.FileSourceInternalID)
	if err == nil || !strings.Contains(err.Error(), "status 404") {
		t.Fatalf("OpenFile(404) error = %v, want status 404", err)
	}

	_, err = m.OpenFile(t.Context(), "name", "not-json")
	if err == nil || !strings.Contains(err.Error(), "invalid file reference") {
		t.Fatalf("OpenFile(bad JSON) error = %v, want invalid file reference", err)
	}

	_, err = m.OpenFile(t.Context(), "name", `{}`)
	if err == nil || !strings.Contains(err.Error(), "has no url") {
		t.Fatalf("OpenFile(empty URL) error = %v, want has no url", err)
	}
}

func TestNewHTTPClientOptions(t *testing.T) {
	client := newHTTPClient(7*time.Second, true, true)
	if client.Timeout != 7*time.Second {
		t.Fatalf("Timeout = %s, want 7s", client.Timeout)
	}
	transport, ok := client.Transport.(*stdhttp.Transport)
	if !ok {
		t.Fatalf("Transport type = %T, want *http.Transport", client.Transport)
	}
	if transport.DialContext == nil {
		t.Fatal("DialContext = nil, want IPv4 dialer")
	}
	if transport.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 = true, want false when HTTP/2 disabled")
	}
	if transport.TLSNextProto == nil || len(transport.TLSNextProto) != 0 {
		t.Fatalf("TLSNextProto = %v, want empty map when HTTP/2 disabled", transport.TLSNextProto)
	}
	if got := transport.TLSClientConfig.NextProtos; !slices.Equal(got, []string{"http/1.1"}) {
		t.Fatalf("TLS NextProtos = %v, want [http/1.1] when HTTP/2 disabled", got)
	}
}

func TestNewHTTPClientNegotiatesHTTP1WhenHTTP2Disabled(t *testing.T) {
	server := httptest.NewUnstartedServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		_, _ = fmt.Fprint(w, r.Proto)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)

	client := newHTTPClient(7*time.Second, false, true)
	transport := client.Transport.(*stdhttp.Transport)
	rootCAs := x509.NewCertPool()
	rootCAs.AddCert(server.Certificate())
	transport.TLSClientConfig.RootCAs = rootCAs

	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("Get() error = %v, want nil", err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("ReadAll() error = %v, want nil", err)
	}
	if got := string(body); got != "HTTP/1.1" {
		t.Fatalf("negotiated protocol = %q, want HTTP/1.1", got)
	}
}

func TestResponseRaiseForStatus(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		wantErr    bool
	}{
		{name: "200 ok", statusCode: 200},
		{name: "204 ok", statusCode: 204},
		{name: "301 error", statusCode: 301, wantErr: true},
		{name: "401 error", statusCode: 401, wantErr: true},
		{name: "404 error", statusCode: 404, wantErr: true},
		{name: "503 error", statusCode: 503, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &Response{StatusCode: tt.statusCode, Body: `{"detail":"super-secret-body"}`}
			err := r.RaiseForStatus()
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("RaiseForStatus() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatal("RaiseForStatus() = nil, want error")
			}
			if !strings.Contains(err.Error(), strconv.Itoa(tt.statusCode)) {
				t.Errorf("RaiseForStatus() = %q, want the status code %d in the message", err, tt.statusCode)
			}
			if strings.Contains(err.Error(), "super-secret-body") {
				t.Errorf("RaiseForStatus() = %q, must not include the response body", err)
			}
		})
	}
}

func TestResponseAttrsExposeRaiseForStatus(t *testing.T) {
	if _, ok := (&Response{}).Attrs()["raise_for_status"]; !ok {
		t.Fatal(`Response.Attrs() missing "raise_for_status"`)
	}
}

func TestPathEscape(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "slash and space", value: "cluster/a prod", want: "cluster%2Fa%20prod"},
		{name: "node ref", value: "pool/0 52", want: "pool%2F0%2052"},
		{name: "unreserved unchanged", value: "node-1._~", want: "node-1._~"},
		{name: "non-ascii utf8", value: "café", want: "caf%C3%A9"},
		{name: "empty", value: "", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := pathEscape(nil, tt.value)
			if err != nil {
				t.Fatalf("pathEscape(%q) error = %v", tt.value, err)
			}
			if got != tt.want {
				t.Errorf("pathEscape(%q) = %q, want %q", tt.value, got, tt.want)
			}
		})
	}
}

func TestModuleToStarDictExposesPathEscape(t *testing.T) {
	if _, ok := (&Module{}).ToStarDict()["path_escape"]; !ok {
		t.Fatal(`http module ToStarDict() missing "path_escape"`)
	}
}

func TestModuleToStarDictExposesPut(t *testing.T) {
	if _, ok := (&Module{}).ToStarDict()["put"]; !ok {
		t.Fatal(`http module ToStarDict() missing "put"`)
	}
}

func TestModuleHTTPFunctionsAcceptRetryPolicy(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("http", &Module{})))
	functions := (&Module{}).ToStarDict().Functions()
	for _, name := range []string{"get", "poll_json", "post", "post_result", "put", "patch", "upload"} {
		fn, ok := functions[name]
		if !ok {
			t.Fatalf(`http module ToStarDict() missing %q`, name)
		}
		params, err := fn.Params(rt)
		if err != nil {
			t.Fatalf("%s Params() error = %v", name, err)
		}

		retry := params[len(params)-1]
		if retry.Name != "retry" || retry.Type != "any" || !retry.Optional || retry.Default != starlark.None {
			t.Errorf("%s retry parameter = %+v, want optional retry=None", name, retry)
		}
	}
}

func TestNewRetryPolicy(t *testing.T) {
	policy, err := newRetryPolicy(nil, 2*time.Second, 1.5, 30*time.Second, 4, []string{"http.PermanentError"})
	if err != nil {
		t.Fatalf("newRetryPolicy() error = %v", err)
	}
	got := policy.temporalPolicy()
	if got.InitialInterval != 2*time.Second || got.BackoffCoefficient != 1.5 || got.MaximumInterval != 30*time.Second || got.MaximumAttempts != 4 {
		t.Fatalf("newRetryPolicy() = %+v", got)
	}
	if !slices.Equal(got.NonRetryableErrorTypes, []string{"http.PermanentError"}) {
		t.Fatalf("newRetryPolicy() non-retryable errors = %v", got.NonRetryableErrorTypes)
	}

	tests := []struct {
		name               string
		initialInterval    time.Duration
		backoffCoefficient float64
		maximumInterval    time.Duration
		maximumAttempts    int64
		wantErr            string
	}{
		{name: "negative initial interval", initialInterval: -time.Second, wantErr: "initial_interval"},
		{name: "invalid backoff", backoffCoefficient: 0.5, wantErr: "backoff_coefficient"},
		{name: "negative maximum interval", maximumInterval: -time.Second, wantErr: "maximum_interval"},
		{name: "maximum below initial", initialInterval: 2 * time.Second, maximumInterval: time.Second, wantErr: "maximum_interval"},
		{name: "negative attempts", maximumAttempts: -1, wantErr: "maximum_attempts"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newRetryPolicy(nil, tt.initialInterval, tt.backoffCoefficient, tt.maximumInterval, tt.maximumAttempts, nil)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("newRetryPolicy() error = %v, want substring %q", err, tt.wantErr)
			}
		})
	}
}

func TestRetryPolicyFromStarPreservesBooleanCompatibility(t *testing.T) {
	policy, err := retryPolicyFromStar(starlark.True)
	if err != nil || policy != nil {
		t.Fatalf("retryPolicyFromStar(True) = (%+v, %v), want (nil, nil)", policy, err)
	}
	policy, err = retryPolicyFromStar(starlark.False)
	if err != nil || policy == nil || policy.MaximumAttempts != 1 {
		t.Fatalf("retryPolicyFromStar(False) = (%+v, %v), want MaximumAttempts=1", policy, err)
	}
}

func TestStarlarkRetryPolicyConstructor(t *testing.T) {
	script := `
policy = http.retry_policy(
    initial_interval = 2 * time.second,
    backoff_coefficient = 1.5,
    maximum_interval = 30 * time.second,
    maximum_attempts = 4,
    non_retryable_error_types = ["http.PermanentError"],
)
assert(policy.maximum_attempts == 4)
assert(policy.backoff_coefficient == 1.5)
assert(policy.non_retryable_error_types == ["http.PermanentError"])
`

	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule("http", &Module{}),
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("assert builtin", func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"assert": scriptrt.MakeStarFn(
					"Fail the script unless the condition holds.",
					[]scriptrt.Param{{Name: "condition", Doc: "The condition to check."}},
					[]scriptrt.Return{},
					func(_ *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
	))
	if _, err := rt.LoadScript(&scriptrt.Script{Name: "http_retry_policy_test.star", Contents: script}); err != nil {
		t.Fatalf("retry policy script failed: %v", err)
	}
}

func TestRetryPolicyMetadataValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		script  string
		wantErr string
	}{
		{
			name: "construct policy",
			script: `policy = http.retry_policy(maximum_attempts = 1)
def check_policy():
    if policy.maximum_attempts != 1:
        fail("retry policy changed")
check_policy()`,
		},
		{
			name:    "reject invalid policy",
			script:  `http.retry_policy(maximum_attempts = -1)`,
			wantErr: "maximum_attempts must be between",
		},
		{
			name:    "reject HTTP request",
			script:  `http.get("https://example.com")`,
			wantErr: "http.get is not allowed while collecting script metadata",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
				scriptrt.WithModule("http", &Module{}),
			))
			_, err := rt.LoadScript(&scriptrt.Script{Name: "policy.star", Contents: tc.script}, scriptrt.WithMetadataValidationSession())
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("LoadScript() error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestStarlarkRaiseForStatusAndPathEscape(t *testing.T) {
	script := `
assert(http.path_escape("cluster/a prod") == "cluster%2Fa%20prod")
assert(http.path_escape("café") == "caf%C3%A9")

ok = fake.response(204).raise_for_status(maestro={"use_result": True})
assert(ok.is_ok())

failed = fake.response(401).raise_for_status(maestro={"use_result": True})
assert(failed.is_err())
message = str(failed.error)
assert("401" in message)
assert(not "super-secret-body" in message)
`

	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule("http", &Module{}),
		scriptrt.WithModule("fake", scriptrt.ModuleFunc("returns canned responses", func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"response": scriptrt.MakeStarFn(
					"Return a Response with the given status and a secret body.",
					[]scriptrt.Param{{Name: "status", Doc: "HTTP status code."}},
					[]scriptrt.Return{{Name: "response", Doc: "The canned response."}},
					func(_ *starlark.Thread, status int) (*Response, error) {
						return &Response{StatusCode: status, Body: `{"detail":"super-secret-body"}`}, nil
					},
				),
			}
		})),
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("assert builtin", func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"assert": scriptrt.MakeStarFn(
					"Fail the script unless the condition holds.",
					[]scriptrt.Param{{Name: "condition", Doc: "The condition to check."}},
					[]scriptrt.Return{},
					func(_ *starlark.Thread, condition bool) error {
						if !condition {
							return fmt.Errorf("assertion failed")
						}
						return nil
					},
				),
			}
		})),
	))

	if _, err := rt.LoadScript(&scriptrt.Script{Name: "http_response_test.star", Contents: script}); err != nil {
		t.Fatalf("script failed: %v", err)
	}
}

func TestModuleConfigValidateAuthProfile(t *testing.T) {
	cfg := ModuleConfig{Auth: map[string]OAuthClientCredentials{
		"bad": {ClientID: "id", ClientSecret: "secret"},
	}}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "token_url is required") {
		t.Fatalf("Validate() error = %v, want token_url is required", err)
	}
}

func TestModuleConfigValidateAuthStyle(t *testing.T) {
	for _, style := range []string{"", AuthStyleParams, AuthStyleHeader} {
		cfg := ModuleConfig{Auth: map[string]OAuthClientCredentials{
			"p": {TokenURL: "https://login.example.com/token", ClientID: "id", ClientSecret: "secret", AuthStyle: style},
		}}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() with auth_style %q error = %v, want nil", style, err)
		}
	}

	cfg := ModuleConfig{Auth: map[string]OAuthClientCredentials{
		"p": {TokenURL: "https://login.example.com/token", ClientID: "id", ClientSecret: "secret", AuthStyle: "basic"},
	}}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "auth_style") {
		t.Fatalf("Validate() error = %v, want an auth_style error", err)
	}
}
