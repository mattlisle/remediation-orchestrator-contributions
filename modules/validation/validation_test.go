// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package validation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/validation/testdata"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

type MockFileSource struct {
	Content    string
	ShouldFail bool
}

func (m *MockFileSource) OpenFile(ctx context.Context, name, internalID string) (io.ReadCloser, error) {
	if m.ShouldFail {
		return nil, errors.New("simulated file error")
	}
	return io.NopCloser(strings.NewReader(m.Content)), nil
}

type MockObjectStore struct {
	CreateFileFunc func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error)
	calls          []struct {
		ctx    context.Context
		path   string
		reader io.ReadCloser
	}
}

func (m *MockObjectStore) CreateFile(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
	m.calls = append(m.calls, struct {
		ctx    context.Context
		path   string
		reader io.ReadCloser
	}{ctx, path, reader})
	if m.CreateFileFunc != nil {
		return m.CreateFileFunc(ctx, path, reader)
	}
	return nil, errors.New("not implemented")
}

func init() {
	passResult := &Result{
		Result:  "PASS",
		Message: "test passed",
		WfRun:   WfRun{Start: "2024-05-01T12:00:00Z"},
	}
	passContent, _ := json.Marshal(passResult)

	failResult := &Result{
		Result:  "FAIL",
		Message: "test failed",
		WfRun:   WfRun{Start: "2024-05-02T12:00:00Z"},
	}
	failContent, _ := json.Marshal(failResult)

	scriptrt.RegisterFileSource("refused_ext_source", &MockFileSource{Content: refusedExtendedResults})
	scriptrt.RegisterFileSource("mixed_ext_source", &MockFileSource{Content: mixedExtendedResults})
	scriptrt.RegisterFileSource("crashed_ext_source", &MockFileSource{Content: crashedExtendedResults})
	scriptrt.RegisterFileSource("pass_source", &MockFileSource{Content: string(passContent)})
	scriptrt.RegisterFileSource("fail_source", &MockFileSource{Content: string(failContent)})
	scriptrt.RegisterFileSource("failing_source", &MockFileSource{Content: "", ShouldFail: true})
}

func TestNewModule(t *testing.T) {
	tests := []struct {
		name      string
		w         worker.Worker
		objstore  *objectstore.Module
		wantError bool
	}{
		{
			name:      "nil dependencies",
			w:         nil,
			objstore:  nil,
			wantError: true,
		},
		{
			name:      "valid dependencies",
			w:         worker.NewMockWorker(),
			objstore:  &objectstore.Module{},
			wantError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			module, err := NewModule(&ModuleConfig{}, tt.w, tt.objstore, slogt.New(t))
			if tt.wantError {
				if err == nil {
					t.Error("expected error but got nil")
				}
				if module != nil {
					t.Error("expected nil module but got non-nil")
				}
			} else {
				if err != nil {
					t.Errorf("expected no error but got: %v", err)
				}
				if module == nil {
					t.Error("expected non-nil module but got nil")
				}
			}
		})
	}
}

func TestModule_AggregateResultsToFile(t *testing.T) {
	module, err := NewModule(&ModuleConfig{}, worker.NewMockWorker(), &objectstore.Module{}, slogt.New(t))
	if err != nil {
		t.Errorf("expected no error but got: %v", err)
	}
	if module == nil {
		t.Fatal("expected non-nil module but got nil")
	}

	// Verify the module exposes the expected functions
	starDict := module.ToStarDict()
	if _, ok := starDict[aggregateResultsToFileMethodName]; !ok {
		t.Errorf("expected starDict to contain %s", aggregateResultsToFileMethodName)
	}
}

func TestModuleConfig_Validate(t *testing.T) {
	mc := ModuleConfig{}
	if err := mc.Validate(); err != nil {
		t.Errorf("expected no error from Validate(), got: %v", err)
	}
}

func TestModule_Doc(t *testing.T) {
	module := &Module{}
	expected := "This module provides utilities for interacting with node validation workflows and results."
	if doc := module.Doc(); doc != expected {
		t.Errorf("Doc() = %q, want %q", doc, expected)
	}
}

func TestModule_aggregateResultsToFile(t *testing.T) {
	const testResultsPath = "validation/results/test-dir/test-id/1714564800/combined_results.json"
	mockWorker := worker.NewMockWorker()
	mockObjectStore := &MockObjectStore{}

	module, err := NewModule(&ModuleConfig{}, mockWorker, &objectstore.Module{}, slogt.New(t))
	if err != nil {
		t.Fatalf("failed to create module: %v", err)
	}

	tests := []struct {
		name    string
		setup   func(*MockObjectStore) []*scriptrt.File
		dir     string
		members []string // optional; default used in test loop if nil
		wantErr bool
		verify  func(*testing.T, *AggregatedResults, error)
	}{
		{
			name: "empty dir",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				return nil
			},
			dir:     "",
			wantErr: true,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err == nil {
					t.Error("expected error but got nil")
				}
				if !strings.Contains(err.Error(), "results directory is required") {
					t.Errorf("expected error to contain 'results directory is required', got: %v", err)
				}
			},
		},
		{
			name: "successful aggregation with passing results",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				file := scriptrt.NewFileWithSize("test/results.json", "pass_source", "test-id", 49)
				m.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					if path == testResultsPath {
						return &scriptrt.File{
							Name:                 testResultsPath,
							FileSourceInternalID: "s3://configured-results/" + testResultsPath,
						}, nil
					}
					return nil, nil
				}
				return []*scriptrt.File{file}
			},
			dir:     "test-dir",
			wantErr: false,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err != nil {
					t.Errorf("expected no error but got: %v", err)
				}
				if results == nil {
					t.Fatal("expected non-nil results")
				}
				if !results.Passed {
					t.Error("expected results to be passed")
				}
				if results.ResultsFile == nil || results.ResultsFile.Name != testResultsPath {
					t.Errorf("expected ResultsFile to retain key %q, got %v", testResultsPath, results.ResultsFile)
				}
				wantInternalID := "s3://configured-results/" + testResultsPath
				if results.ResultsFile.FileSourceInternalID != wantInternalID {
					t.Errorf("ResultsFile internal ID = %q, want %q", results.ResultsFile.FileSourceInternalID, wantInternalID)
				}
				if results.DateTime != 1714564800 {
					t.Errorf("expected DateTime to be 1714564800, got %d", results.DateTime)
				}
				if results.SchemaVersion != SchemaVersion {
					t.Errorf("expected SchemaVersion to be %s, got %s", SchemaVersion, results.SchemaVersion)
				}
			},
		},
		{
			name: "failing results",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				file := scriptrt.NewFileWithSize("test/results.json", "fail_source", "test-id", 49)
				m.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					return file, nil
				}
				return []*scriptrt.File{file}
			},
			dir:     "test-dir",
			wantErr: false,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err != nil {
					t.Errorf("expected no error but got: %v", err)
				}
				if results == nil {
					t.Fatal("expected non-nil results")
				}
				if results.Passed {
					t.Error("expected results to be failed")
				}
				// Total failure with no per-node data: we add "All members failed" and fill FailedMembers.
				if len(results.FailedMembers) != 1 || results.FailedMembers[0] != "test-member" {
					t.Errorf("expected FailedMembers [test-member], got %v", results.FailedMembers)
				}
				var hasTestFailed, hasAllFailed bool
				for _, m := range results.Messages {
					if m == "test failed" {
						hasTestFailed = true
					}
					if m == "All members failed (no per-member failure data)" {
						hasAllFailed = true
					}
				}
				if !hasTestFailed {
					t.Errorf("expected Messages to contain 'test failed', got %v", results.Messages)
				}
				if !hasAllFailed {
					t.Errorf("expected Messages to contain 'All members failed (no per-member failure data)', got %v", results.Messages)
				}
				if results.DateTime != 1714651200 {
					t.Errorf("expected DateTime to be 1714651200, got %d", results.DateTime)
				}
			},
		},
		{
			name: "file open error",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				file := scriptrt.NewFileWithSize("test/results.json", "failing_source", "test-id", 10)
				return []*scriptrt.File{file}
			},
			dir:     "test-dir",
			wantErr: true,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err == nil {
					t.Error("expected error but got nil")
				}
				if !strings.Contains(err.Error(), "simulated file error") {
					t.Errorf("expected error to contain 'simulated file error', got: %v", err)
				}
			},
		},
		{
			name: "empty file",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				file := scriptrt.NewFileWithSize("test/results.json", "pass_source", "test-id", 0)
				return []*scriptrt.File{file}
			},
			dir:     "test-dir",
			wantErr: false,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err != nil {
					t.Errorf("expected no error but got: %v", err)
				}
				if results == nil {
					t.Fatal("expected non-nil results")
				}
				// Empty results.json is skipped (never processed), so nothing is counted and Passed is false
				if results.Passed {
					t.Error("expected results not passed when no results.json was processed (empty file skipped)")
				}
			},
		},
		{
			name: "file read error",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				file := scriptrt.NewFileWithSize("test/results.json", "failing_source", "test-id", 10)
				m.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					return nil, errors.New("simulated file error")
				}
				return []*scriptrt.File{file}
			},
			dir:     "test-dir",
			wantErr: true,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err == nil {
					t.Error("expected error but got nil")
				}
				if !strings.Contains(err.Error(), "simulated file error") {
					t.Errorf("expected error to contain 'simulated file error', got: %v", err)
				}
				if results != nil {
					t.Error("expected nil results")
				}
			},
		},
		{
			name: "invalid json",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				invalidJSON := `{"invalid": true, "malformed": }` // Invalid JSON syntax
				file := scriptrt.NewFileWithSize("test/results.json", "invalid_json", "test-id", int64(len(invalidJSON)))
				scriptrt.RegisterFileSource("invalid_json", &MockFileSource{Content: invalidJSON})
				m.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					return nil, nil
				}
				return []*scriptrt.File{file}
			},
			dir:     "test-dir",
			wantErr: false,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err != nil {
					t.Errorf("expected no error but got: %v", err)
				}
				if results == nil {
					t.Fatal("expected non-nil results")
				}
				if len(results.ExtendedResults) != 0 {
					t.Errorf("expected 0 extended results for invalid JSON, got %d", len(results.ExtendedResults))
				}
				// Invalid results.json is skipped (never processed), so nothing is counted and Passed is false
				if results.Passed {
					t.Error("expected results not passed when no results.json was processed (invalid JSON skipped)")
				}
			},
		},
		{
			name: "objectstore create error",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				file := scriptrt.NewFileWithSize("test/results.json", "pass_source", "test-id", 49)
				m.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					return nil, fmt.Errorf("storage error")
				}
				return []*scriptrt.File{file}
			},
			dir:     "test-dir-create-error",
			wantErr: true,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err == nil {
					t.Error("expected error but got nil")
					return
				}
				if !strings.Contains(err.Error(), "failed to upload results file: storage error") {
					t.Errorf("expected error to contain 'failed to upload results file: storage error', got: %v", err)
				}
				if results != nil {
					t.Error("expected nil results for storage error")
				}
			},
		},
		{
			name: "epoch calculation with multiple files",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				file1 := scriptrt.NewFileWithSize("test/first/results.json", "pass_source", "test-id", 49)
				file2 := scriptrt.NewFileWithSize("test/second/results.json", "fail_source", "test-id", 49)
				m.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					return file1, nil
				}
				return []*scriptrt.File{file1, file2}
			},
			dir:     "test-dir",
			wantErr: false,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err != nil {
					t.Errorf("expected no error but got: %v", err)
				}
				if results == nil {
					t.Fatal("expected non-nil results")
				}
				if results.DateTime != 1714564800 {
					t.Errorf("expected DateTime to be 1714564800, got %d", results.DateTime)
				}
			},
		},
		{
			name: "no result files with members - all members marked failed",
			setup: func(m *MockObjectStore) []*scriptrt.File {
				m.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					return &scriptrt.File{Name: path}, nil
				}
				return nil
			},
			dir:     "test-dir",
			members: []string{"node1.cluster", "node2.cluster"},
			wantErr: false,
			verify: func(t *testing.T, results *AggregatedResults, err error) {
				if err != nil {
					t.Errorf("expected no error but got: %v", err)
				}
				if results == nil {
					t.Fatal("expected non-nil results")
				}
				if results.Passed {
					t.Error("expected results to be failed when no result files")
				}
				if len(results.FailedMembers) != 2 {
					t.Errorf("expected FailedMembers len 2, got %d: %v", len(results.FailedMembers), results.FailedMembers)
				}
				wantMsg := "No results produced (test may have crashed before any node ran)"
				var found bool
				for _, m := range results.Messages {
					if m == wantMsg {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("expected Messages to contain %q, got %v", wantMsg, results.Messages)
				}
			},
		},
	}

	s := testsuite.WorkflowTestSuite{}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := s.NewTestWorkflowEnvironment()
			files := tt.setup(mockObjectStore)

			// Register the activity with proper error handling
			activities := &validationActivities{objectstore: mockObjectStore}
			env.RegisterActivityWithOptions(activities.aggregateResultsToFile, activity.RegisterOptions{
				Name: "validation/aggregate_results_to_file",
			})

			var results *AggregatedResults
			var err error

			members := []string{"test-member"}
			if tt.members != nil {
				members = tt.members
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				activityOptions := workflow.ActivityOptions{
					RetryPolicy: &temporal.RetryPolicy{
						MaximumAttempts: 1,
					},
				}
				ctx = workflow.WithActivityOptions(ctx, activityOptions)
				results, err = module.aggregateResultsToFile(ctx, files, tt.dir, "test-workflow", "test-id", members)
				if err != nil {
					return err
				}
				return nil
			})

			if tt.wantErr {
				if env.GetWorkflowError() == nil {
					t.Error("expected workflow error but got nil")
				}
			} else {
				if env.GetWorkflowError() != nil {
					t.Errorf("expected no workflow error but got: %v", env.GetWorkflowError())
				}
			}

			tt.verify(t, results, env.GetWorkflowError())
		})
	}
}

func TestAggregateResultsToFilePersistsLegacyBodyAtConfiguredKey(t *testing.T) {
	const sourceJSON = `{"result":"PASS","category":"SCREEN_TEST","message":"Example validation passed","shoreline":{"node_id":"example-node","cluster_name":"example-cluster","notebook_id":"example-notebook","notebook_run_id":"example-run"},"wfrun":{"name":"example-test","image":"example.invalid/screen-test:1","command":"/opt/bin/wrappers/example-test","version":"1","start":"2023-11-14T22:13:20Z","end":"2023-11-14T22:14:20Z","timings":[],"trace":"example-trace"},"raw_result":{"provider_context":"preserved"}}`
	const wantKey = "validation/results/example-results/00000000-0000-4000-8000-000000000001/1700000000/combined_results.json"

	const sourceName = "legacy_body_source"
	scriptrt.RegisterFileSource(sourceName, &MockFileSource{Content: sourceJSON})
	sourceFile := scriptrt.NewFileWithSize("artifacts/example/results.json", sourceName, "example-source", int64(len(sourceJSON)))

	var gotKeys []string
	var gotBodies [][]byte
	store := &MockObjectStore{}
	store.CreateFileFunc = func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
		body, err := io.ReadAll(reader)
		if err != nil {
			return nil, err
		}
		gotKeys = append(gotKeys, path)
		gotBodies = append(gotBodies, body)
		return &scriptrt.File{
			Name:                 path,
			FileSourceInternalID: "s3://configured-results/" + path,
		}, nil
	}

	activities := &validationActivities{objectstore: store}
	args := aggregateResultsToFileArgs{
		ResultsDir: "example-results",
		Workflow:   "example-workflow",
		SrcFiles:   []*scriptrt.File{sourceFile},
		Target:     "00000000-0000-4000-8000-000000000001",
		Members:    []string{"example-node"},
	}

	for attempt := 0; attempt < 2; attempt++ {
		got, err := activities.aggregateResultsToFile(t.Context(), args)
		if err != nil {
			t.Fatalf("aggregateResultsToFile() attempt %d: %v", attempt+1, err)
		}
		if got.AggregatedResults.ResultsFile.Name != wantKey {
			t.Errorf("ResultsFile.Name = %q, want %q", got.AggregatedResults.ResultsFile.Name, wantKey)
		}
		wantInternalID := "s3://configured-results/" + wantKey
		if got.AggregatedResults.ResultsFile.FileSourceInternalID != wantInternalID {
			t.Errorf("ResultsFile internal ID = %q, want configured bucket identity %q", got.AggregatedResults.ResultsFile.FileSourceInternalID, wantInternalID)
		}
		if got.AggregatedResults.Results != nil {
			t.Error("Temporal result retained persisted results")
		}
		if len(got.AggregatedResults.ExtendedResults) != 0 {
			t.Errorf("Temporal result ExtendedResults = %v, want empty", got.AggregatedResults.ExtendedResults)
		}
	}

	if len(gotKeys) != 2 || gotKeys[0] != wantKey || gotKeys[1] != wantKey {
		t.Fatalf("CreateFile() keys = %v, want retry-stable scheme-less key %q", gotKeys, wantKey)
	}
	for i, body := range gotBodies {
		if string(body) != testdata.LegacyCombinedResults {
			t.Errorf("persisted body attempt %d changed legacy 1.0.2 bytes:\ngot:\n%s\nwant:\n%s", i+1, body, testdata.LegacyCombinedResults)
		}
	}
}

func TestAnalyzeNodeFailures(t *testing.T) {
	tests := []struct {
		name           string
		extResults     *ExtendedResults
		expectedCounts map[string]int
	}{
		{
			name: "all passing tests",
			extResults: &ExtendedResults{
				Nodes: []string{"node1", "node2", "node3"},
				TestSuites: []TestSuite{
					{Nodes: []string{"node1", "node2"}, Passed: true},
					{Nodes: []string{"node1", "node3"}, Passed: true},
					{Nodes: []string{"node2", "node3"}, Passed: true},
				},
			},
			expectedCounts: map[string]int{
				"node1": 0,
				"node2": 0,
				"node3": 0,
			},
		},
		{
			name: "one failing node",
			extResults: &ExtendedResults{
				Nodes: []string{"node1", "node2", "node3"},
				TestSuites: []TestSuite{
					{Nodes: []string{"node1", "node2"}, Passed: false},
					{Nodes: []string{"node1", "node3"}, Passed: false},
					{Nodes: []string{"node2", "node3"}, Passed: true},
				},
			},
			expectedCounts: map[string]int{
				"node1": 2,
				"node2": 1,
				"node3": 1,
			},
		},
		{
			name: "multiple failing nodes",
			extResults: &ExtendedResults{
				Nodes: []string{"node1", "node2", "node3", "node4"},
				TestSuites: []TestSuite{
					{Nodes: []string{"node1", "node2"}, Passed: false},
					{Nodes: []string{"node1", "node3"}, Passed: false},
					{Nodes: []string{"node1", "node4"}, Passed: true},
					{Nodes: []string{"node2", "node3"}, Passed: false},
					{Nodes: []string{"node2", "node4"}, Passed: true},
					{Nodes: []string{"node3", "node4"}, Passed: true},
				},
			},
			expectedCounts: map[string]int{
				"node1": 2,
				"node2": 2,
				"node3": 2,
				"node4": 0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			analysis := AnalyzeNodeFailures(tt.extResults)

			if len(analysis) != len(tt.extResults.Nodes) {
				t.Errorf("expected %d analysis results, got %d", len(tt.extResults.Nodes), len(analysis))
			}

			for _, a := range analysis {
				expectedCount, ok := tt.expectedCounts[a.Node]
				if !ok {
					t.Errorf("unexpected node in analysis: %s", a.Node)
					continue
				}
				if a.FailureCount != expectedCount {
					t.Errorf("node %s: expected failure count %d, got %d", a.Node, expectedCount, a.FailureCount)
				}
				if a.TotalTestCount > 0 {
					expectedRate := float64(expectedCount) / float64(a.TotalTestCount)
					if a.FailureRate != expectedRate {
						t.Errorf("node %s: expected failure rate %f, got %f", a.Node, expectedRate, a.FailureRate)
					}
				}
			}
		})
	}
}

func TestAnalyzeExtendedResults(t *testing.T) {
	extResultsJSON := `{
		"nodes": ["node1", "node2", "node3"],
		"name": "Test Suite",
		"description": "Test description",
		"command": ["test"],
		"tests": [],
		"test_suites": [
			{
				"nodes": ["node1", "node2"],
				"name": "test1",
				"command": "test",
				"tests": [],
				"test_suites": [],
				"passed": false
			},
			{
				"nodes": ["node1", "node3"],
				"name": "test2",
				"command": "test",
				"tests": [],
				"test_suites": [],
				"passed": false
			},
			{
				"nodes": ["node2", "node3"],
				"name": "test3",
				"command": "test",
				"tests": [],
				"test_suites": [],
				"passed": true
			}
		]
	}`

	extResults, analysis, err := AnalyzeExtendedResults(json.RawMessage(extResultsJSON))
	if err != nil {
		t.Fatalf("AnalyzeExtendedResults failed: %v", err)
	}

	if extResults == nil {
		t.Fatal("expected non-nil extResults")
	}

	if len(extResults.Nodes) != 3 {
		t.Errorf("expected 3 nodes, got %d", len(extResults.Nodes))
	}

	if len(analysis) != 3 {
		t.Errorf("expected 3 analysis results, got %d", len(analysis))
	}

	// node1 should have highest failure rate (2/2 = 1.0)
	if analysis[0].Node != "node1" {
		t.Errorf("expected first result to be node1, got %s", analysis[0].Node)
	}
	if analysis[0].FailureCount != 2 {
		t.Errorf("expected node1 failure count 2, got %d", analysis[0].FailureCount)
	}
	if analysis[0].FailureRate != 1.0 {
		t.Errorf("expected node1 failure rate 1.0, got %f", analysis[0].FailureRate)
	}
}

func TestGetFailingNodes(t *testing.T) {
	analysis := []NodeFailureAnalysis{
		{Node: "node1", FailureCount: 10, TotalTestCount: 10, FailureRate: 1.0},
		{Node: "node2", FailureCount: 5, TotalTestCount: 10, FailureRate: 0.5},
		{Node: "node3", FailureCount: 0, TotalTestCount: 10, FailureRate: 0.0},
	}

	tests := []struct {
		name      string
		threshold float64
		expected  int
	}{
		{
			name:      "threshold 1.0",
			threshold: 1.0,
			expected:  0, // With strict >, 1.0 > 1.0 is false, so no nodes match
		},
		{
			name:      "threshold 0.5",
			threshold: 0.5,
			expected:  1, // Only node1 (1.0) is > 0.5; node2 (0.5) is not included with strict >
		},
		{
			name:      "threshold 0.0",
			threshold: 0.0,
			expected:  2, // With strict >, only node1 (1.0) and node2 (0.5) are > 0.0; node3 (0.0) is not included
		},
		{
			name:      "threshold 0.75",
			threshold: 0.75,
			expected:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			failing := GetFailingNodes(analysis, tt.threshold)
			if len(failing) != tt.expected {
				t.Errorf("expected %d failing nodes, got %d", tt.expected, len(failing))
			}
		})
	}
}

// Shaped as the NCCL harness writes them, one srun per suite.
const (
	refusedSuite      = `{"nodes": ["*"], "name": "%s", "tests": [], "test_suites": [], "raw_data": {"stdout": "", "stderr": "srun: Required node not available (down, drained or reserved)\nsrun: job 1001 queued and waiting for resources\nsrun: error: Unable to allocate resources: Requested nodes are busy\n", "return code": 1}, "values": {}, "passed": false}`
	ranAndFailedSuite = `{"nodes": ["*"], "name": "all_reduce_perf_mpi", "tests": [{"name": "oop_busbw", "passed": false, "reason": "590Gb/s < 600Gb/s"}], "test_suites": [], "raw_data": {"stdout": "", "stderr": "", "return code": 1}, "passed": false}`
	crashedSuite      = `{"nodes": ["*"], "name": "all_reduce_perf_mpi", "tests": [], "test_suites": [], "raw_data": {"stdout": "", "stderr": "srun: error: node-a: task 0: Exited with exit code 139\n", "return code": 139}, "passed": false}`
)

var (
	refusedExtendedResults = fmt.Sprintf(`{"nodes": ["node-a", "node-b"], "name": "nvlink", "tests": [], "test_suites": [%s, %s]}`,
		fmt.Sprintf(refusedSuite, "all_reduce_perf_mpi"), fmt.Sprintf(refusedSuite, "all_gather_perf_mpi"))
	mixedExtendedResults = fmt.Sprintf(`{"nodes": ["node-a", "node-b"], "name": "nvlink", "tests": [], "test_suites": [%s, %s]}`,
		ranAndFailedSuite, fmt.Sprintf(refusedSuite, "all_gather_perf_mpi"))
	crashedExtendedResults = fmt.Sprintf(`{"nodes": ["node-a", "node-b"], "name": "nvlink", "tests": [], "test_suites": [%s]}`, crashedSuite)
)

// TestAggregateResultsToFileNotRun pins that a run Slurm never started gives no verdict:
// not_run is set and no member is marked failed on its account, while any suite that
// started and failed keeps the run a failure.
func TestAggregateResultsToFileNotRun(t *testing.T) {
	t.Parallel()

	members := []string{"node-a.cluster", "node-b.cluster"}
	result := func(dir, source string) *scriptrt.File {
		return scriptrt.NewFileWithSize(dir+"/results.json", source, "test-id", 49)
	}
	extended := func(dir, source string) *scriptrt.File {
		return scriptrt.NewFileWithSize(dir+"/extended_results.json", source, "test-id", 49)
	}

	tests := []struct {
		name            string
		files           []*scriptrt.File
		wantNotRun      bool
		wantFailedCount int
	}{
		{
			name:       "every suite was refused",
			files:      []*scriptrt.File{result("nvl", "fail_source"), extended("nvl", "refused_ext_source")},
			wantNotRun: true,
		},
		{
			name: "one test passed and the other was refused",
			files: []*scriptrt.File{
				result("iperf", "pass_source"),
				result("nvl", "fail_source"), extended("nvl", "refused_ext_source"),
			},
			wantNotRun: true,
		},
		{
			name:            "a suite that started and failed beside a refused one is a failure",
			files:           []*scriptrt.File{result("nvl", "fail_source"), extended("nvl", "mixed_ext_source")},
			wantFailedCount: len(members),
		},
		{
			name:            "a suite that crashed is a failure",
			files:           []*scriptrt.File{result("nvl", "fail_source"), extended("nvl", "crashed_ext_source")},
			wantFailedCount: len(members),
		},
		{
			name: "another test that failed without extended results is a failure",
			files: []*scriptrt.File{
				result("nvl", "fail_source"), extended("nvl", "refused_ext_source"),
				result("megatron", "fail_source"),
			},
			wantFailedCount: len(members),
		},
		{
			name:            "refused suites in another test's directory say nothing about this failure",
			files:           []*scriptrt.File{result("megatron", "fail_source"), extended("nvl", "refused_ext_source")},
			wantFailedCount: len(members),
		},
		{
			name:  "a pass is not a run that never started",
			files: []*scriptrt.File{result("iperf", "pass_source")},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			activities := &validationActivities{objectstore: &MockObjectStore{
				CreateFileFunc: func(ctx context.Context, path string, reader io.ReadCloser) (*scriptrt.File, error) {
					return &scriptrt.File{Name: path}, nil
				},
			}}
			got, err := activities.aggregateResultsToFile(context.Background(), aggregateResultsToFileArgs{
				ResultsDir: "mnst",
				Workflow:   "test-workflow",
				SrcFiles:   tt.files,
				Target:     "test-id",
				Members:    members,
			})
			if err != nil {
				t.Fatalf("aggregateResultsToFile: %v", err)
			}
			res := got.AggregatedResults
			if res.NotRun != tt.wantNotRun {
				t.Errorf("NotRun = %v, want %v", res.NotRun, tt.wantNotRun)
			}
			if len(res.FailedMembers) != tt.wantFailedCount {
				t.Errorf("FailedMembers = %v, want %d members", res.FailedMembers, tt.wantFailedCount)
			}
			if tt.wantNotRun {
				if res.Passed {
					t.Error("Passed = true, want false: a test that never started is not a pass")
				}
				for _, m := range res.Messages {
					if m == "All members failed (no per-member failure data)" {
						t.Errorf("Messages = %v, want no all-members-failed inference", res.Messages)
					}
				}
			}
		})
	}
}

func TestAggregateResultsWithFailedMembers(t *testing.T) {
	extResultsWithFailures := `{
		"nodes": ["node1", "node2", "node3"],
		"name": "Network Test",
		"description": "Test description",
		"command": ["test"],
		"tests": [],
		"test_suites": [
			{
				"nodes": ["node1", "node2"],
				"name": "test1",
				"command": "test",
				"tests": [],
				"test_suites": [],
				"passed": false
			},
			{
				"nodes": ["node1", "node3"],
				"name": "test2",
				"command": "test",
				"tests": [],
				"test_suites": [],
				"passed": false
			},
			{
				"nodes": ["node2", "node3"],
				"name": "test3",
				"command": "test",
				"tests": [],
				"test_suites": [],
				"passed": true
			}
		]
	}`

	var messages []string
	failingMembersSet := make(map[string]struct{})
	extendedResults := make(map[string]json.RawMessage)

	_, err := processExtendedResultsJSON([]byte(extResultsWithFailures), "test/extended_results.json", extendedResults, &messages, failingMembersSet)
	if err != nil {
		t.Fatalf("processExtendedResultsJSON failed: %v", err)
	}

	if len(failingMembersSet) != 1 {
		t.Errorf("expected 1 failing member, got %d", len(failingMembersSet))
	}

	// With >50% threshold (strictly greater than), only node1 should be included:
	// node1: 100% failure rate (2/2 tests failed) > 50% ✓
	// node2: 50% failure rate (1/2 tests failed) = 50% ✗ (ambiguous, could be failing or just paired with node1)
	// node3: 50% failure rate (1/2 tests failed) = 50% ✗ (ambiguous, could be failing or just paired with node1)
	if _, exists := failingMembersSet["node1"]; !exists {
		t.Error("expected node1 to be in failing members set")
	}
	if _, exists := failingMembersSet["node2"]; exists {
		t.Error("node2 should not be in failing members set (exactly 50% failure rate is ambiguous)")
	}
	if _, exists := failingMembersSet["node3"]; exists {
		t.Error("node3 should not be in failing members set (exactly 50% failure rate is ambiguous)")
	}

	if len(messages) == 0 {
		t.Error("expected messages about failing nodes")
	}
}

func TestProcessExtendedResultsJSON_NCCLFailureReasons(t *testing.T) {
	// NCCL multinode extended_results: nested test_suites with tests that have constraint reasons
	nccStyle := `{
		"nodes": "example-node-1,example-node-2",
		"name": "Network | E/W | multinccl",
		"description": "nccl-tests",
		"command": [],
		"tests": [],
		"test_suites": [
			{
				"nodes": ["*"],
				"name": "all_reduce_perf_mpi",
				"tests": [],
				"test_suites": [
					{
						"nodes": ["*"],
						"name": "1,073,741,824b buffer size",
						"tests": [
							{"name": "oop_busbw", "passed": false, "reason": "636.44Gb/s < 675Gb/s"}
						],
						"test_suites": [],
						"passed": false
					},
					{
						"nodes": ["*"],
						"name": "2,147,483,648b buffer size",
						"tests": [
							{"name": "oop_busbw", "passed": false, "reason": "659.56Gb/s < 675Gb/s"}
						],
						"test_suites": [],
						"passed": false
					},
					{
						"nodes": ["*"],
						"name": "4,294,967,296b buffer size",
						"tests": [
							{"name": "oop_busbw", "passed": true, "reason": "694.43Gb/s >= 675Gb/s"}
						],
						"test_suites": [],
						"passed": true
					}
				],
				"passed": false
			}
		],
		"passed": false
	}`
	var messages []string
	failingMembersSet := make(map[string]struct{})
	extendedResults := make(map[string]json.RawMessage)

	_, err := processExtendedResultsJSON([]byte(nccStyle), "logs-multinode_network_nvl/extended_results.json", extendedResults, &messages, failingMembersSet)
	if err != nil {
		t.Fatalf("processExtendedResultsJSON: %v", err)
	}
	// Should have two failure reason messages (NCCL constraint failures), no n^2 node analysis (nodes are "*")
	var hasSmall, hasLarge bool
	for _, m := range messages {
		if strings.Contains(m, "636.44Gb/s < 675Gb/s") {
			hasSmall = true
		}
		if strings.Contains(m, "659.56Gb/s < 675Gb/s") {
			hasLarge = true
		}
	}
	if !hasSmall {
		t.Errorf("expected message containing 636.44Gb/s < 675Gb/s; got %q", messages)
	}
	if !hasLarge {
		t.Errorf("expected message containing 659.56Gb/s < 675Gb/s; got %q", messages)
	}
}

func TestExtendedResultsUnmarshalJSON(t *testing.T) {
	tests := []struct {
		name          string
		json          string
		expectedNodes []string
		wantErr       bool
	}{
		{
			name: "nodes as array",
			json: `{
				"nodes": ["node1", "node2", "node3"],
				"name": "Test",
				"description": "Test description",
				"command": ["test"],
				"tests": [],
				"test_suites": []
			}`,
			expectedNodes: []string{"node1", "node2", "node3"},
			wantErr:       false,
		},
		{
			name: "nodes as comma-separated string",
			json: `{
				"nodes": "node1,node2,node3",
				"name": "Test",
				"description": "Test description",
				"command": ["test"],
				"tests": [],
				"test_suites": []
			}`,
			expectedNodes: []string{"node1", "node2", "node3"},
			wantErr:       false,
		},
		{
			name: "nodes as string with spaces",
			json: `{
				"nodes": "node1, node2 , node3",
				"name": "Test",
				"description": "Test description",
				"command": ["test"],
				"tests": [],
				"test_suites": []
			}`,
			expectedNodes: []string{"node1", "node2", "node3"},
			wantErr:       false,
		},
		{
			name: "nodes as empty string",
			json: `{
				"nodes": "",
				"name": "Test",
				"description": "Test description",
				"command": ["test"],
				"tests": [],
				"test_suites": []
			}`,
			expectedNodes: []string{},
			wantErr:       false,
		},
		{
			name: "nodes as empty array",
			json: `{
				"nodes": [],
				"name": "Test",
				"description": "Test description",
				"command": ["test"],
				"tests": [],
				"test_suites": []
			}`,
			expectedNodes: []string{},
			wantErr:       false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var extResults ExtendedResults
			err := json.Unmarshal([]byte(tt.json), &extResults)
			if (err != nil) != tt.wantErr {
				t.Errorf("UnmarshalJSON() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr {
				if len(extResults.Nodes) != len(tt.expectedNodes) {
					t.Errorf("expected %d nodes, got %d", len(tt.expectedNodes), len(extResults.Nodes))
					return
				}
				for i, node := range extResults.Nodes {
					if node != tt.expectedNodes[i] {
						t.Errorf("expected node[%d] = %s, got %s", i, tt.expectedNodes[i], node)
					}
				}
			}
		})
	}
}
