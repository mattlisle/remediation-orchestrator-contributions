// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package filetransfer

import (
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type fakeWritePresignedPostCreator struct {
	post             *objectstore.PresignedPost
	err              error
	path             string
	duration         time.Duration
	immutableRequest *objectstore.PresignedRequest
	verifiedObject   *objectstore.VerifiedObject
	verifyCalls      int
	verifiedSHA256   string
	verifiedSize     int64
}

func (f *fakeWritePresignedPostCreator) CreateWritePresignedPost(_ workflow.Context, path string, duration time.Duration) (*objectstore.PresignedPost, error) {
	f.path = path
	f.duration = duration
	return f.post, f.err
}

func (f *fakeWritePresignedPostCreator) CreateImmutableWritePresignedURL(_ workflow.Context, path string, duration time.Duration) (*objectstore.PresignedRequest, error) {
	f.path = path
	f.duration = duration
	if f.err != nil {
		return nil, f.err
	}
	if f.immutableRequest == nil {
		return &objectstore.PresignedRequest{
			URL:          "https://uploads.example.test/immutable",
			Method:       "PUT",
			SignedHeader: map[string][]string{"x-goog-if-generation-match": {"0"}},
		}, nil
	}
	return f.immutableRequest, nil
}

func (f *fakeWritePresignedPostCreator) VerifyObject(_ workflow.Context, path, expectedSHA256 string, expectedSize int64) (*objectstore.VerifiedObject, error) {
	f.path = path
	f.verifyCalls++
	f.verifiedSHA256 = expectedSHA256
	f.verifiedSize = expectedSize
	if f.err != nil {
		return nil, f.err
	}
	if f.verifiedObject != nil {
		return f.verifiedObject, nil
	}
	return &objectstore.VerifiedObject{ObjectPath: path, SHA256: expectedSHA256, Size: expectedSize}, nil
}

type recordingCommandExecutor struct {
	calls     []command.ExecuteCommandArgs
	results   []*command.ExecuteCommandResult
	errors    []error
	nextReply int
}

func (e *recordingCommandExecutor) ExecuteCommand(_ workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	e.calls = append(e.calls, args)
	if e.nextReply >= len(e.results) && e.nextReply >= len(e.errors) {
		return &command.ExecuteCommandResult{}, nil
	}

	var result *command.ExecuteCommandResult
	if e.nextReply < len(e.results) {
		result = e.results[e.nextReply]
	}
	var err error
	if e.nextReply < len(e.errors) {
		err = e.errors[e.nextReply]
	}
	e.nextReply++
	return result, err
}

func decodeBase64(t *testing.T, value string) string {
	t.Helper()
	decoded, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		t.Fatalf("DecodeString(%q): %v", value, err)
	}
	return string(decoded)
}

func TestUploadDirectoryUsesProviderKeyAndEncodedDeterministicEnvironment(t *testing.T) {
	t.Parallel()

	presigner := &fakeWritePresignedPostCreator{
		post: &objectstore.PresignedPost{
			URL: "https://uploads.example.test/path?$token=`literal`",
			Fields: map[string]string{
				"x-signature": "signed $value `literal`",
				"policy":      "policy value 'with quotes'",
				"key":         "tenant-id/uploads/diagnostics/",
			},
		},
	}
	executor := &recordingCommandExecutor{results: []*command.ExecuteCommandResult{{ExitCode: 0}}}
	m := &Module{command: executor, objectstore: presigner}

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.OnSideEffect().Panic("unexpected SideEffect").Maybe()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return m.UploadDirectory(ctx, UploadDirectoryArgs{
			NodeID:    "node-1",
			Directory: "/var/log/diagnostics \n",
			Prefix:    "//uploads//./stale/../diagnostics \n/",
		})
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("UploadDirectory() error = %v", err)
	}

	if presigner.path != "uploads/diagnostics \n/" {
		t.Errorf("CreateWritePresignedPost() path = %q, want %q", presigner.path, "uploads/diagnostics \n/")
	}
	if presigner.duration != time.Hour {
		t.Errorf("CreateWritePresignedPost() duration = %v, want %v", presigner.duration, time.Hour)
	}
	if len(executor.calls) != 1 {
		t.Fatalf("ExecuteCommand() call count = %d, want 1", len(executor.calls))
	}

	call := executor.calls[0]
	if call.NodeID != "node-1" {
		t.Errorf("ExecuteCommand() NodeID = %q, want %q", call.NodeID, "node-1")
	}
	if call.Timeout != 30*time.Minute {
		t.Errorf("ExecuteCommand() Timeout = %v, want %v", call.Timeout, 30*time.Minute)
	}
	wantEnvironment := map[string]string{
		"MAESTRO_UPLOAD_DIRECTORY_B64":     base64.StdEncoding.EncodeToString([]byte("/var/log/diagnostics \n")),
		"MAESTRO_UPLOAD_FIELD_0_NAME_B64":  base64.StdEncoding.EncodeToString([]byte("policy")),
		"MAESTRO_UPLOAD_FIELD_0_VALUE_B64": base64.StdEncoding.EncodeToString([]byte("policy value 'with quotes'")),
		"MAESTRO_UPLOAD_FIELD_1_NAME_B64":  base64.StdEncoding.EncodeToString([]byte("x-signature")),
		"MAESTRO_UPLOAD_FIELD_1_VALUE_B64": base64.StdEncoding.EncodeToString([]byte("signed $value `literal`")),
		"MAESTRO_UPLOAD_FIELD_COUNT":       "2",
		"MAESTRO_UPLOAD_PREFIX_B64":        base64.StdEncoding.EncodeToString([]byte("tenant-id/uploads/diagnostics")),
		"MAESTRO_UPLOAD_URL_B64":           base64.StdEncoding.EncodeToString([]byte("https://uploads.example.test/path?$token=`literal`")),
	}
	if !reflect.DeepEqual(call.Environment, wantEnvironment) {
		t.Errorf("ExecuteCommand() Environment = %#v, want %#v", call.Environment, wantEnvironment)
	}
	for name, value := range call.Environment {
		if name == "MAESTRO_UPLOAD_FIELD_COUNT" {
			continue
		}
		if strings.ContainsAny(value, "$`' \t\n") {
			t.Errorf("encoded environment %s contains shell-active bytes: %q", name, value)
		}
	}
	if strings.Contains(call.Command, "signed $value") || strings.Contains(call.Command, "uploads.example.test") {
		t.Errorf("ExecuteCommand() Command contains presigned credentials: %q", call.Command)
	}
	if got := decodeBase64(t, call.Environment["MAESTRO_UPLOAD_PREFIX_B64"]); got != "tenant-id/uploads/diagnostics" {
		t.Errorf("decoded upload prefix = %q", got)
	}
}

func TestUploadDirectoryOnlyClearsAfterSuccessfulUpload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		results       []*command.ExecuteCommandResult
		errors        []error
		wantErr       string
		wantCallCount int
	}{
		{
			name:          "upload failure skips clear",
			results:       []*command.ExecuteCommandResult{{ExitCode: 7, Stderr: "upload rejected"}},
			wantErr:       "exit code 7",
			wantCallCount: 1,
		},
		{
			name:          "clear failure does not change upload result",
			results:       []*command.ExecuteCommandResult{{ExitCode: 0}, {ExitCode: 1, Stderr: "permission denied"}},
			wantCallCount: 2,
		},
		{
			name:          "clear transport failure does not change upload result",
			results:       []*command.ExecuteCommandResult{{ExitCode: 0}, nil},
			errors:        []error{nil, errors.New("connection lost")},
			wantCallCount: 2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			presigner := &fakeWritePresignedPostCreator{post: &objectstore.PresignedPost{
				URL: "https://uploads.example.test", Fields: map[string]string{"key": "logs/"},
			}}
			executor := &recordingCommandExecutor{results: test.results, errors: test.errors}
			m := &Module{command: executor, objectstore: presigner}

			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				return m.UploadDirectory(ctx, UploadDirectoryArgs{
					NodeID: "node-1", Directory: "/var/log/diagnostics", Prefix: "logs", ClearAfterSuccess: true,
				})
			})

			err := env.GetWorkflowError()
			if test.wantErr == "" && err != nil {
				t.Fatalf("UploadDirectory() error = %v", err)
			}
			if test.wantErr != "" && (err == nil || !strings.Contains(err.Error(), test.wantErr)) {
				t.Fatalf("UploadDirectory() error = %v, want containing %q", err, test.wantErr)
			}
			if len(executor.calls) != test.wantCallCount {
				t.Errorf("ExecuteCommand() call count = %d, want %d", len(executor.calls), test.wantCallCount)
			}
			if len(executor.calls) == 2 {
				if got := decodeBase64(t, executor.calls[1].Environment["MAESTRO_UPLOAD_DIRECTORY_B64"]); got != "/var/log/diagnostics" {
					t.Errorf("decoded cleanup directory = %q", got)
				}
			}
		})
	}
}

func TestUploadDirectoryPreservesDependencyErrors(t *testing.T) {
	t.Parallel()

	presignErr := errors.New("presign unavailable")
	commandErr := errors.New("command unavailable")
	tests := []struct {
		name      string
		presigner *fakeWritePresignedPostCreator
		executor  *recordingCommandExecutor
		wantErr   error
	}{
		{
			name:      "presign error",
			presigner: &fakeWritePresignedPostCreator{err: presignErr},
			executor:  &recordingCommandExecutor{},
			wantErr:   presignErr,
		},
		{
			name: "command error",
			presigner: &fakeWritePresignedPostCreator{post: &objectstore.PresignedPost{
				URL: "https://uploads.example.test", Fields: map[string]string{"key": "logs/"},
			}},
			executor: &recordingCommandExecutor{errors: []error{commandErr}},
			wantErr:  commandErr,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m := &Module{command: test.executor, objectstore: test.presigner}
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				err := m.UploadDirectory(ctx, UploadDirectoryArgs{
					NodeID: "node-1", Directory: "/var/log/diagnostics", Prefix: "logs",
				})
				if !errors.Is(err, test.wantErr) {
					return fmt.Errorf("UploadDirectory() error = %v, want wrapped %v", err, test.wantErr)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestUploadDirectoryRejectsInvalidArgumentsAndResponses(t *testing.T) {
	t.Parallel()

	validPost := &objectstore.PresignedPost{URL: "https://uploads.example.test", Fields: map[string]string{"key": "runs/test/"}}
	tests := []struct {
		name    string
		module  *Module
		args    UploadDirectoryArgs
		wantErr string
	}{
		{name: "missing command", module: &Module{objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/logs", Prefix: "runs/test"}, wantErr: "command module is not configured"},
		{name: "missing objectstore", module: &Module{command: &recordingCommandExecutor{}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/logs", Prefix: "runs/test"}, wantErr: "objectstore module is not configured"},
		{name: "missing node", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{Directory: "/logs", Prefix: "runs/test"}, wantErr: "node ID is required"},
		{name: "relative directory", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "../logs", Prefix: "runs/test"}, wantErr: "directory must be absolute"},
		{name: "root directory", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/", Prefix: "runs/test"}, wantErr: "root directory"},
		{name: "unsafe top-level clear directory", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/var", Prefix: "runs/test", ClearAfterSuccess: true}, wantErr: "too broad to clear"},
		{name: "missing prefix", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/logs", Prefix: "/"}, wantErr: "prefix is required"},
		{name: "prefix traversal", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/logs", Prefix: "../../private"}, wantErr: "prefix must not traverse"},
		{name: "empty post URL", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: &objectstore.PresignedPost{Fields: map[string]string{"key": "runs/test/"}}}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/logs", Prefix: "runs/test"}, wantErr: "presigned post URL is empty"},
		{name: "missing provider key", module: &Module{command: &recordingCommandExecutor{}, objectstore: &fakeWritePresignedPostCreator{post: &objectstore.PresignedPost{URL: "https://uploads.example.test", Fields: map[string]string{}}}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/logs", Prefix: "runs/test"}, wantErr: "presigned post key is empty"},
		{name: "nil command result", module: &Module{command: &recordingCommandExecutor{results: []*command.ExecuteCommandResult{nil}}, objectstore: &fakeWritePresignedPostCreator{post: validPost}}, args: UploadDirectoryArgs{NodeID: "node-1", Directory: "/logs", Prefix: "runs/test"}, wantErr: "command returned no result"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error { return test.module.UploadDirectory(ctx, test.args) })
			err := env.GetWorkflowError()
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("UploadDirectory() error = %v, want containing %q", err, test.wantErr)
			}
			if strings.Contains(err.Error(), "uploads.example.test") || strings.Contains(err.Error(), "runs/test/") {
				t.Errorf("UploadDirectory() error exposes signed material: %v", err)
			}
		})
	}
}

func TestNewModuleRequiresDependencies(t *testing.T) {
	t.Parallel()

	config := &ModuleConfig{ObjectStoreModule: "objectstore"}
	presigner := &fakeWritePresignedPostCreator{}
	executor := &recordingCommandExecutor{}
	if _, err := NewModule(config, executor, presigner); err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	if _, err := NewModule(nil, executor, presigner); err == nil || !strings.Contains(err.Error(), "config") {
		t.Fatalf("NewModule(nil) error = %v", err)
	}
	if _, err := NewModule(config, nil, presigner); err == nil || !strings.Contains(err.Error(), "command") {
		t.Fatalf("NewModule(nil command) error = %v", err)
	}
	if _, err := NewModule(config, executor, nil); err == nil || !strings.Contains(err.Error(), "objectstore") {
		t.Fatalf("NewModule(nil objectstore) error = %v", err)
	}
}

func TestModuleConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  ModuleConfig
		wantErr string
	}{
		{name: "default objectstore module"},
		{name: "base objectstore module", config: ModuleConfig{ObjectStoreModule: "objectstore"}},
		{name: "named objectstore module", config: ModuleConfig{ObjectStoreModule: "objectstore_repairlogs"}},
		{name: "invalid module name", config: ModuleConfig{ObjectStoreModule: "repairlogs"}, wantErr: "must be objectstore or start with objectstore_"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.config.Validate()
			if test.wantErr == "" && err != nil {
				t.Fatalf("Validate() error = %v", err)
			}
			if test.wantErr != "" && (err == nil || !strings.Contains(err.Error(), test.wantErr)) {
				t.Fatalf("Validate() error = %v, want containing %q", err, test.wantErr)
			}
		})
	}
}

func TestUploadDirectoryPublicAPIs(t *testing.T) {
	t.Parallel()

	argsType := reflect.TypeOf(UploadDirectoryArgs{})
	wantFields := []struct {
		name   string
		typeOf reflect.Type
	}{
		{name: "NodeID", typeOf: reflect.TypeOf("")},
		{name: "Directory", typeOf: reflect.TypeOf("")},
		{name: "Prefix", typeOf: reflect.TypeOf("")},
		{name: "ClearAfterSuccess", typeOf: reflect.TypeOf(false)},
	}
	if argsType.NumField() != len(wantFields) {
		t.Fatalf("UploadDirectoryArgs field count = %d, want %d", argsType.NumField(), len(wantFields))
	}
	for i, want := range wantFields {
		field := argsType.Field(i)
		if field.Name != want.name || field.Type != want.typeOf {
			t.Errorf("UploadDirectoryArgs field %d = %s %v, want %s %v", i, field.Name, field.Type, want.name, want.typeOf)
		}
	}

	presigner := &fakeWritePresignedPostCreator{post: &objectstore.PresignedPost{
		URL:    "https://uploads.example.test",
		Fields: map[string]string{"key": "physical/uploads/"},
	}}
	executor := &recordingCommandExecutor{results: []*command.ExecuteCommandResult{{ExitCode: 0}}}
	module, err := NewModule(&ModuleConfig{ObjectStoreModule: "objectstore"}, executor, presigner)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}

	dict := module.ToStarDict()
	if len(dict) != 2 {
		t.Fatalf("ToStarDict() function count = %d, want 2", len(dict))
	}
	for _, name := range []string{"upload_directory", "upload_verified_gzip"} {
		fn, ok := dict[name]
		if !ok {
			t.Fatalf("ToStarDict() is missing %s", name)
		}
		if !strings.Contains(fn.Doc(), "Example:") {
			t.Errorf("%s documentation is missing an example: %q", name, fn.Doc())
		}
	}

	modules := scriptrt.NewModules(scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(
		module.Doc(),
		func() scriptrt.StarDict {
			return module.ToStarDict()
		},
	)))
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    return filetransfer.upload_directory("node-1", "/logs", "logical/uploads")
`})
	if err != nil {
		t.Fatalf("LoadScript() error = %v", err)
	}

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return fmt.Errorf("main has type %T, want *starlark.Function", mainValue)
		}
		handle, executeErr := scriptrt.ExecuteFn(ctx, runtime, mainFn, nil)
		if executeErr != nil {
			return executeErr
		}
		if handle.Value() != nil {
			return fmt.Errorf("upload_directory returned %v, want None", handle.Value())
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("filetransfer.upload_directory() error = %v", err)
	}
	if len(executor.calls) != 1 {
		t.Fatalf("ExecuteCommand() call count = %d, want 1 when clear_after_success defaults to False", len(executor.calls))
	}
}
