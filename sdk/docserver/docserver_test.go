// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docserver

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestAPIDocsRoutes(t *testing.T) {
	mux := http.NewServeMux()
	NewDocServer(nil).RegisterRoutes(authz.NewAuthorizedMux(mux, nil))

	for _, tt := range []struct {
		path string
		want string
	}{
		{"/swagger/", "<nve-page-header"},
		{"/swagger/index.html", "<nve-page-header"},
		{"/swagger/explorer/index.html", "SwaggerUIBundle"},
		{"/swagger/explorer/swagger-ui.css", ".swagger-ui"},
		{"/swagger/doc.json", `"swagger"`},
	} {
		t.Run(tt.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tt.path, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tt.want) {
				t.Errorf("response does not contain %q", tt.want)
			}
		})
	}
}

func TestDocsRoutesRejectPost(t *testing.T) {
	mux := http.NewServeMux()
	NewDocServer(nil).RegisterRoutes(authz.NewAuthorizedMux(mux, nil))

	for _, path := range []string{
		"/swagger/", "/swagger/index.html", "/swagger/explorer/index.html",
		"/swagger/explorer/swagger-ui.css", "/swagger/doc.json", "/docs", "/api/v1/docs/starlark",
	} {
		t.Run(path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, nil))
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("expected 405, got %d: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestServeStarlarkDocsJSON(t *testing.T) {
	rt := scriptrt.NewRuntime(slogt.New(t))
	rt.LoadModules(scriptrt.NewModules(
		scriptrt.WithModule("testmod", scriptrt.ModuleFunc("test module", func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"do_thing": scriptrt.MakeStarFn("Does a thing.", []scriptrt.Param{}, []scriptrt.Return{}, func(t *starlark.Thread) error {
					return nil
				}),
			}
		})),
	))

	ds := NewDocServer(func(*http.Request) (*scriptrt.Runtime, error) {
		return rt, nil
	})

	req := httptest.NewRequest("GET", "/api/v1/docs/starlark", nil)
	rec := httptest.NewRecorder()

	ds.serveStarlarkDocsJSON(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("expected application/json, got %s", ct)
	}

	var docs []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &docs); err != nil {
		t.Fatalf("response is not valid JSON: %v", err)
	}

	if len(docs) == 0 {
		t.Fatal("expected non-empty docs array")
	}

	// Find testmod and verify it has location data
	var found bool
	for _, mod := range docs {
		if mod["name"] == "testmod" {
			found = true
			fns, ok := mod["functions"].([]any)
			if !ok || len(fns) == 0 {
				t.Fatal("expected functions in testmod")
			}
			fn := fns[0].(map[string]any)
			loc, ok := fn["location"].(map[string]any)
			if !ok {
				t.Fatal("expected location field on function")
			}
			if loc["file"] == nil || loc["file"] == "" {
				t.Error("expected non-empty file in location")
			}
			if loc["line"] == nil || loc["line"].(float64) == 0 {
				t.Error("expected non-zero line in location")
			}
			break
		}
	}
	if !found {
		t.Error("testmod not found in docs response")
	}
}

func TestServeStarlarkDocsJSONReturnsRuntimeBuilderError(t *testing.T) {
	ds := NewDocServer(func(*http.Request) (*scriptrt.Runtime, error) {
		return nil, errors.New("invalid tenant module config")
	})

	req := httptest.NewRequest("GET", "/api/v1/docs/starlark", nil)
	rec := httptest.NewRecorder()

	ds.serveStarlarkDocsJSON(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "invalid tenant module config") {
		t.Fatalf("response body = %q, want runtime construction error", rec.Body.String())
	}
}
