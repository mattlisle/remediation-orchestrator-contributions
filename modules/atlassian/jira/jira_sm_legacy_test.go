// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestFieldsToRevisions(t *testing.T) {
	tests := []struct {
		name     string
		summary  string
		fields   map[string]any
		wantLen  int
		checkKey func(t *testing.T, revisions []*messaging.Revision)
	}{
		{
			name:    "summary only",
			summary: "Test Summary",
			fields:  map[string]any{},
			wantLen: 1,
			checkKey: func(t *testing.T, revisions []*messaging.Revision) {
				if key, ok := revisions[0].Key(); !ok || key != "summary" {
					t.Errorf("expected key 'summary', got %q", key)
				}
				if val, ok := revisions[0].Content(messaging.FormatText); !ok || val != "Test Summary" {
					t.Errorf("expected value 'Test Summary', got %v", val)
				}
			},
		},
		{
			name:    "summary and fields",
			summary: "Test Summary",
			fields: map[string]any{
				"Asset Name":     "asset-0001",
				"Service Region": "region-alpha",
			},
			wantLen: 3,
			checkKey: func(t *testing.T, revisions []*messaging.Revision) {
				// First should be summary
				if key, ok := revisions[0].Key(); !ok || key != "summary" {
					t.Errorf("expected first key 'summary', got %q", key)
				}
				// Should have both fictional custom fields.
				foundAssetName := false
				foundServiceRegion := false
				for _, rev := range revisions[1:] {
					if key, ok := rev.Key(); ok {
						if key == "Asset Name" {
							foundAssetName = true
							if val, ok := rev.Content(messaging.FormatText); !ok || val != "asset-0001" {
								t.Errorf("expected Asset Name value 'asset-0001', got %v", val)
							}
						}
						if key == "Service Region" {
							foundServiceRegion = true
							if val, ok := rev.Content(messaging.FormatText); !ok || val != "region-alpha" {
								t.Errorf("expected Service Region value 'region-alpha', got %v", val)
							}
						}
					}
				}
				if !foundAssetName {
					t.Error("Asset Name field not found in revisions")
				}
				if !foundServiceRegion {
					t.Error("Service Region field not found in revisions")
				}
			},
		},
		{
			name:    "fields only, no summary",
			summary: "",
			fields: map[string]any{
				"Status": "Open",
			},
			wantLen: 1,
			checkKey: func(t *testing.T, revisions []*messaging.Revision) {
				if key, ok := revisions[0].Key(); !ok || key != "Status" {
					t.Errorf("expected key 'Status', got %q", key)
				}
			},
		},
		{
			name:    "empty input",
			summary: "",
			fields:  map[string]any{},
			wantLen: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			revisions := fieldsToRevisions(tt.summary, tt.fields)
			if len(revisions) != tt.wantLen {
				t.Errorf("fieldsToRevisions() returned %d revisions, want %d", len(revisions), tt.wantLen)
			}
			if tt.checkKey != nil && len(revisions) > 0 {
				tt.checkKey(t, revisions)
			}
		})
	}
}

func TestWaitForChangeLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name, callback, wantError string
	}{
		{"timeout", "", "timeout waiting for JQL"},
		{"false", "def retry():\n    return False\n", "retry function returned false"},
		{"error", "def retry():\n    return 1 // 0\n", "retry function failed"},
		{"type", "def retry():\n    return 1\n", "retry function must return bool"},
		{"arity", "def retry(a, b):\n    return True\n", "retry function must accept 0 or 1"},
		{"cancel", "def retry():\n    return True\n", "canceled"},
		{"create failure", "", "failed to create signal"},
		{"cleanup failure", "", ""},
		{"legacy", "def retry():\n    return True\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var retry *starlark.Function
			if tc.callback != "" {
				rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
				session, err := rt.LoadScript(&scriptrt.Script{Name: "retry.star", Contents: tc.callback})
				if err != nil {
					t.Fatal(err)
				}
				value, err := session.GetGlobal("retry")
				if err != nil {
					t.Fatal(err)
				}
				retry = value.(*starlark.Function)
			}
			if tc.name == "legacy" {
				env.OnGetVersion("jira-wait-for-change-single-registration", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
			}
			created := 0
			var removed []string
			env.RegisterActivityWithOptions(func(context.Context, map[string]any) (*signalstore.CreateSignalResult, error) {
				created++
				if tc.name == "create failure" {
					return nil, temporal.NewNonRetryableApplicationError("create failed", "test", nil)
				}
				return &signalstore.CreateSignalResult{SignalName: fmt.Sprintf("wait-%d", created)}, nil
			}, activity.RegisterOptions{Name: "signalstore/create_signal"})
			env.RegisterActivityWithOptions(func(ctx context.Context, args signalstore.RemoveSignalArgs) (*signalstore.RemoveSignalResult, error) {
				if ctx.Err() != nil {
					t.Errorf("cleanup context canceled: %v", ctx.Err())
				}
				removed = append(removed, args.SignalName)
				if tc.name == "cleanup failure" {
					return nil, temporal.NewNonRetryableApplicationError("remove failed", "test", nil)
				}
				return &signalstore.RemoveSignalResult{}, nil
			}, activity.RegisterOptions{Name: "signalstore/remove_signal"})
			switch tc.name {
			case "cancel":
				env.RegisterDelayedCallback(env.CancelWorkflow, 500*time.Millisecond)
			case "cleanup failure":
				env.RegisterDelayedCallback(func() { env.SignalWorkflow("wait-1", nil) }, 500*time.Millisecond)
			case "legacy":
				env.RegisterDelayedCallback(func() { env.SignalWorkflow("wait-3", nil) }, 2500*time.Millisecond)
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				request := &LegacyRequest{wi: &WorkItem{ConnectionName: "example", Key: "TEST-1", ID: "1"}}
				return waitForChange(ctx, request, "status = Done", "1s", retry, &starlark.Thread{Name: "retry"})
			})
			err := env.GetWorkflowError()
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("error = %v, want %q", err, tc.wantError)
			}
			wantRemoved := []string{"wait-1"}
			wantCreated := 1
			switch tc.name {
			case "create failure":
				wantRemoved = nil
			case "legacy":
				wantCreated = 3
				wantRemoved = []string{"wait-3", "wait-2", "wait-1"}
			}
			if created != wantCreated || !slices.Equal(removed, wantRemoved) {
				t.Fatalf("created=%d removed=%v; want %d %v", created, removed, wantCreated, wantRemoved)
			}
		})
	}
}

func TestCreateFieldRevision(t *testing.T) {
	tests := []struct {
		name          string
		fieldNameOrID string
		value         any
		wantKey       string
		wantValue     any
	}{
		{
			name:          "string field",
			fieldNameOrID: "Asset Name",
			value:         "asset-0001",
			wantKey:       "Asset Name",
			wantValue:     "asset-0001",
		},
		{
			name:          "numeric field",
			fieldNameOrID: "Priority",
			value:         1,
			wantKey:       "Priority",
			wantValue:     1,
		},
		{
			name:          "custom field ID",
			fieldNameOrID: "customfield_12345",
			value:         "custom value",
			wantKey:       "customfield_12345",
			wantValue:     "custom value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rev := createFieldRevision(tt.fieldNameOrID, tt.value)
			if rev == nil {
				t.Fatal("createFieldRevision() returned nil")
			}

			// Check key
			if key, ok := rev.Key(); !ok || key != tt.wantKey {
				t.Errorf("expected key %q, got %q (ok=%v)", tt.wantKey, key, ok)
			}

			// Check value
			if val, ok := rev.Content(messaging.FormatText); !ok || val != tt.wantValue {
				t.Errorf("expected value %v, got %v (ok=%v)", tt.wantValue, val, ok)
			}

			// Check metadata field ID
			var fieldID string
			if ok := rev.Header(MetadataKeyFieldID, &fieldID); !ok || fieldID != tt.fieldNameOrID {
				t.Errorf("expected metadata field_id %q, got %q (ok=%v)", tt.fieldNameOrID, fieldID, ok)
			}
		})
	}
}

func TestExtractStatus(t *testing.T) {
	tests := []struct {
		name      string
		revisions []*messaging.Revision
		filters   []string
		want      string
	}{
		{
			name: "get current status",
			revisions: []*messaging.Revision{
				messaging.Status(
					messaging.SetContent(messaging.FormatText, "Open")),
			},
			filters: []string{},
			want:    "Open",
		},
		{
			name: "match historical status",
			revisions: []*messaging.Revision{
				messaging.Status(
					messaging.SetContent(messaging.FormatText, "Closed")),
				messaging.Status(
					messaging.SetContent(messaging.FormatText, "In Progress")),
				messaging.Status(
					messaging.SetContent(messaging.FormatText, "Open")),
			},
			filters: []string{"In Progress", "Done"},
			want:    "In Progress",
		},
		{
			name: "case insensitive match",
			revisions: []*messaging.Revision{
				messaging.Status(
					messaging.SetContent(messaging.FormatText, "OPEN")),
			},
			filters: []string{"open"},
			want:    "OPEN",
		},
		{
			name: "no match returns empty",
			revisions: []*messaging.Revision{
				messaging.Status(
					messaging.SetContent(messaging.FormatText, "Open")),
			},
			filters: []string{"Closed", "Done"},
			want:    "",
		},
		{
			name:      "empty revisions",
			revisions: []*messaging.Revision{},
			filters:   []string{},
			want:      "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := extractStatus(tt.revisions, tt.filters)
			if got != tt.want {
				t.Errorf("extractStatus() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFileFromAttachmentData(t *testing.T) {
	tests := []struct {
		name     string
		data     map[string]any
		wantName string
		wantSize int64
	}{
		{
			name: "complete attachment data",
			data: map[string]any{
				"filename": "test.txt",
				"content":  "https://jira.example.com/attachment/123",
				"size":     float64(1024),
			},
			wantName: "test.txt",
			wantSize: 1024,
		},
		{
			name: "attachment with int size",
			data: map[string]any{
				"filename": "document.pdf",
				"content":  "https://jira.example.com/attachment/456",
				"size":     int64(2048),
			},
			wantName: "document.pdf",
			wantSize: 2048,
		},
		{
			name: "nil data returns nil",
			data: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file := fileFromAttachmentData(tt.data)
			if tt.data == nil {
				if file != nil {
					t.Error("fileFromAttachmentData(nil) should return nil")
				}
				return
			}

			if file == nil {
				t.Fatal("fileFromAttachmentData() returned nil")
			}

			if file.Name != tt.wantName {
				t.Errorf("file.Name = %q, want %q", file.Name, tt.wantName)
			}

			if file.Size != tt.wantSize {
				t.Errorf("file.Size = %d, want %d", file.Size, tt.wantSize)
			}

			if file.FileSource != ModuleName+":attachment" {
				t.Errorf("file.FileSource = %q, want %q", file.FileSource, ModuleName+":attachment")
			}
		})
	}
}

func TestCommentRevisionToLegacy(t *testing.T) {
	created := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)
	selfURL := "https://jira.example.com/rest/api/3/issue/TEST-1/comment/10042"

	adfHelloWorld := map[string]any{
		"body": map[string]any{
			"type":    "doc",
			"version": 1,
			"content": []any{
				map[string]any{
					"type": "paragraph",
					"content": []any{
						map[string]any{"type": "text", "text": "Hello world"},
					},
				},
			},
		},
	}

	tests := []struct {
		name        string
		opts        []messaging.Option
		wantID      string
		wantBody    string
		wantAuthor  string
		wantCreated time.Time
		wantPublic  bool
	}{
		{
			name: "ADF body becomes wiki markup",
			opts: []messaging.Option{
				messaging.SetHeader(MetadataKeyItemHint, selfURL),
				messaging.SetHeader("author", "alice@example.com"),
				messaging.Timestamp(created),
				messaging.SetContent(FormatComment, adfHelloWorld),
			},
			wantID:      "10042",
			wantBody:    "Hello world",
			wantAuthor:  "alice@example.com",
			wantCreated: created,
			wantPublic:  true,
		},
		{
			name: "no ADF falls back to FormatText",
			opts: []messaging.Option{
				messaging.SetHeader(MetadataKeyItemHint, selfURL),
				messaging.Timestamp(created),
				messaging.SetContent(messaging.FormatText, "fallback text"),
			},
			wantID:      "10042",
			wantBody:    "fallback text",
			wantCreated: created,
			wantPublic:  true,
		},
		{
			name: "JSDPublic false marks not public",
			opts: []messaging.Option{
				messaging.SetHeader(MetadataKeyItemHint, selfURL),
				messaging.SetHeader(MetadataKeyJSDPublic, false),
				messaging.SetContent(messaging.FormatText, "internal note"),
			},
			wantID:     "10042",
			wantBody:   "internal note",
			wantPublic: false,
		},
		{
			name: "visibility restriction marks not public",
			opts: []messaging.Option{
				messaging.SetHeader(MetadataKeyItemHint, selfURL),
				messaging.SetHeader(MetadataKeyCommentVisibility, &CommentVisibility{Type: "role", Value: "Developers"}),
				messaging.SetContent(messaging.FormatText, "role-restricted"),
			},
			wantID:     "10042",
			wantBody:   "role-restricted",
			wantPublic: false,
		},
		{
			name: "missing item_hint leaves ID empty",
			opts: []messaging.Option{
				messaging.SetContent(messaging.FormatText, "no hint"),
			},
			wantBody:   "no hint",
			wantPublic: true,
		},
		{
			name: "non-canonical self URL leaves ID empty",
			opts: []messaging.Option{
				messaging.SetHeader(MetadataKeyItemHint, "https://jira.example.com/random/path"),
				messaging.SetContent(messaging.FormatText, "weird url"),
			},
			wantBody:   "weird url",
			wantPublic: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rev := messaging.Comment(tt.opts...)
			c := commentRevisionToLegacy(rev)
			if c.ID != tt.wantID {
				t.Errorf("ID = %q, want %q", c.ID, tt.wantID)
			}
			if c.Body != tt.wantBody {
				t.Errorf("Body = %q, want %q", c.Body, tt.wantBody)
			}
			if c.Author != tt.wantAuthor {
				t.Errorf("Author = %q, want %q", c.Author, tt.wantAuthor)
			}
			if !c.Created.Equal(tt.wantCreated) {
				t.Errorf("Created = %v, want %v", c.Created, tt.wantCreated)
			}
			if c.Public != tt.wantPublic {
				t.Errorf("Public = %v, want %v", c.Public, tt.wantPublic)
			}
		})
	}
}

func TestWaitForChangeRetryReceivesOriginalRequest(t *testing.T) {
	var captured *LegacyRequest
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(scriptrt.ModuleFunc(
			"Test callback capture.",
			func() scriptrt.StarDict {
				return scriptrt.StarDict{
					"capture_request": scriptrt.MakeStarFn(
						"Capture a request.",
						[]scriptrt.Param{{Name: "request", Doc: "The request passed to the retry callback."}},
						[]scriptrt.Return{{Name: "retry"}},
						func(_ *starlark.Thread, value starlark.Value) (bool, error) {
							goValue, err := scriptrt.FromStarValue(value)
							if err != nil {
								return false, err
							}
							var ok bool
							captured, ok = goValue.(*LegacyRequest)
							if !ok {
								return false, fmt.Errorf("callback argument type = %T, want *LegacyRequest", goValue)
							}
							return false, nil
						},
					),
				}
			},
			(&Module{}).StarTypes()...,
		)),
	))
	session, err := rt.LoadScript(&scriptrt.Script{
		Name: "retry.star",
		Contents: `
def retry(request):
    return capture_request(request)
`,
	})
	if err != nil {
		t.Fatalf("loading retry callback: %v", err)
	}
	retryValue, err := session.GetGlobal("retry")
	if err != nil {
		t.Fatalf("getting retry callback: %v", err)
	}
	retry, ok := retryValue.(*starlark.Function)
	if !ok {
		t.Fatalf("retry callback type = %T, want *starlark.Function", retryValue)
	}

	request := (&ServiceManagementLegacyConnection{
		conn:          &Connection{session: session},
		serviceDeskID: 1,
	}).legacyRequest(&WorkItem{ConnectionName: "test", Key: "DEMO-1", ID: "10001"})
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(
		func(context.Context, map[string]any) (*signalstore.CreateSignalResult, error) {
			return &signalstore.CreateSignalResult{SignalName: "jira-status-signal"}, nil
		},
		activity.RegisterOptions{Name: signalstore.ModuleName + "/" + signalstore.ActivityNameCreateSignal},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, signalstore.RemoveSignalArgs) (*signalstore.RemoveSignalResult, error) {
			return &signalstore.RemoveSignalResult{}, nil
		},
		activity.RegisterOptions{Name: signalstore.ModuleName + "/" + signalstore.ActivityNameRemoveSignal},
	)

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return waitForChange(ctx, request, "key = PARITY-IMPOSSIBLE", "1ms", retry, &starlark.Thread{Name: "retry"})
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "retry function returned false") {
		t.Fatalf("waitForChange error = %v", err)
	}
	if captured != request {
		t.Fatalf("retry callback request = %p, want original %p", captured, request)
	}
	if !captured.isServiceManagement {
		t.Fatal("retry callback request lost service management ownership")
	}
	if captured.rt != rt {
		t.Fatal("retry callback request lost its script runtime")
	}
}

func TestWaitForChangeReusesRegistration(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	created, removed := 0, 0
	callbacks := 0
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithBuiltin(scriptrt.ModuleFunc(
		"Test retry callback.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"retry_pause": scriptrt.MakeStarFn("Allow a signal during the retry callback.", nil, []scriptrt.Return{{Name: "retry"}}, func(ctx workflow.Context) (bool, error) {
				callbacks++
				if callbacks == 2 {
					env.RegisterDelayedCallback(func() {
						env.SignalWorkflow(fmt.Sprintf("wait-%d", created), nil)
						env.SignalWorkflow("retry-finished", nil)
					}, 0)
					workflow.GetSignalChannel(ctx, "retry-finished").Receive(ctx, nil)
				}
				return true, nil
			})}
		},
	))))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "retry.star", Contents: "def retry():\n    return retry_pause()\n"})
	if err != nil {
		t.Fatal(err)
	}
	value, err := session.GetGlobal("retry")
	if err != nil {
		t.Fatal(err)
	}
	request := &LegacyRequest{wi: &WorkItem{ConnectionName: "example", Key: "TEST-1", ID: "1"}}
	env.RegisterActivityWithOptions(func(context.Context, map[string]any) (*signalstore.CreateSignalResult, error) {
		created++
		return &signalstore.CreateSignalResult{SignalName: fmt.Sprintf("wait-%d", created)}, nil
	}, activity.RegisterOptions{Name: "signalstore/create_signal"})
	env.RegisterActivityWithOptions(func(_ context.Context, args signalstore.RemoveSignalArgs) (*signalstore.RemoveSignalResult, error) {
		removed++
		if args.SignalName != "wait-1" {
			t.Errorf("removed %q, want the original registration", args.SignalName)
		}
		return &signalstore.RemoveSignalResult{}, nil
	}, activity.RegisterOptions{Name: "signalstore/remove_signal"})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		thread := &starlark.Thread{Name: "retry"}
		scriptrt.WithTemporalThreadModifier(ctx)(thread)
		return waitForChange(ctx, request, "status = Done", "1s", value.(*starlark.Function), thread)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if created != 1 || removed != 1 || callbacks != 2 {
		t.Fatalf("created=%d removed=%d callbacks=%d, want one registration, one cleanup, and two callbacks", created, removed, callbacks)
	}
}
