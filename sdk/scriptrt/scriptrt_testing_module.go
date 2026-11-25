// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// TestingModuleConfig is the configuration for the testing module
type TestingModuleConfig struct {
	RegisterMemoryFileSource bool `toml:"register_memory_file_source"`
	RegisterDiskFileSource   bool `toml:"register_disk_file_source"`
}

type testingModule struct {
	Module
	starTypes   []StarType
	fileSources []FileSourceSpec
}

func (m *testingModule) StarTypes() []StarType {
	return m.starTypes
}

func (m *testingModule) FileSourceSpecs() []FileSourceSpec {
	return m.fileSources
}

// Validate ensures the configuration is valid
func (tmc TestingModuleConfig) Validate() error {
	return nil
}

// inMemoryFileSource implements FileSource for in-memory files
type inMemoryFileSource struct {
	files map[string][]byte
	mu    sync.RWMutex // Protect map access
}

// Singleton instance of our file source
var memoryFileSource = &inMemoryFileSource{
	files: make(map[string][]byte),
}

// repeatingPatternFileSource generates file content lazily by repeating a pattern
type repeatingPatternFileSource struct {
	patterns map[string]patternSpec // key: filename -> pattern spec
	mu       sync.RWMutex
}

type patternSpec struct {
	pattern string
	size    int
}

var patternFileSource = &repeatingPatternFileSource{
	patterns: make(map[string]patternSpec),
}

// OpenFile implements the FileSource interface
func (fs *repeatingPatternFileSource) OpenFile(ctx context.Context, name, internalID string) (io.ReadCloser, error) {
	fs.mu.RLock()
	spec, exists := fs.patterns[internalID]
	fs.mu.RUnlock()

	if !exists {
		return nil, io.EOF
	}

	// Generate content lazily
	content := strings.Repeat(spec.pattern, spec.size/len(spec.pattern))
	if len(content) < spec.size {
		content += spec.pattern[:spec.size-len(content)]
	}

	return io.NopCloser(strings.NewReader(content)), nil
}

// OpenFile implements the FileSource interface
func (fs *inMemoryFileSource) OpenFile(ctx context.Context, name, internalID string) (io.ReadCloser, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	// force trigger temporal's non-deterministic behavior checker if we sleep randomly
	// in a workflow
	time.Sleep(1100 * time.Millisecond)

	// Use either name or internalID as the key, depending on which has content
	path := internalID
	if _, exists := fs.files[name]; exists {
		path = name
	}

	// Check if file exists in our map
	content, exists := fs.files[path]
	if !exists {
		return nil, io.EOF
	}

	// Return the file content as a ReadCloser
	return io.NopCloser(strings.NewReader(string(content))), nil
}

// tempDirFileSource serves files by absolute path from the temp directory,
// where tests write them. os.Root refuses a path that leaves it through ".."
// or a symlink, so a script cannot read outside the temp directory.
type tempDirFileSource struct{}

func (tempDirFileSource) OpenFile(_ context.Context, _, internalID string) (io.ReadCloser, error) {
	dir := os.TempDir()
	// readFileActivity strips the leading slash from the absolute path.
	rel, err := filepath.Rel(dir, "/"+internalID)
	if err != nil {
		return nil, err
	}
	file, err := os.OpenInRoot(dir, rel)
	if err != nil {
		return nil, err
	}

	return file, nil
}

func NewTestingModule() Module {
	return ModuleFunc("This module provides utilities for testing.",
		func() StarDict {
			return StarDict{
				"assert": MakeStarFn(
					"Asserts.",
					[]Param{
						{Name: "val1", Doc: "The first value to compare."},
						{Name: "val2", Doc: "The second value to compare."},
					},
					[]Return{},
					func(_ *starlark.Thread, val1 any, val2 any) error {
						if !reflect.DeepEqual(val1, val2) {
							return fmt.Errorf("assertion failed: expected (%T)%v, got (%T)%v", val1, val1, val2, val2)
						}
						return nil
					},
				),
				"valueRecorder": MakeStarFn(
					"Returns a value recorder.",
					[]Param{},
					[]Return{
						{Name: "recorder", Doc: "The value recorder."},
					},
					func(_ *starlark.Thread) (*valueRecorder, error) {
						return &valueRecorder{values: map[string]struct{}{}}, nil
					},
				),
				"cancel": MakeStarFn(
					"Cancels execution of Starlark code.",
					[]Param{},
					[]Return{},
					func(t *starlark.Thread) error {
						t.Cancel("canceled")
						return nil
					},
				),
				"inc_count": MakeStarFn(
					"Increments a count for a given key.",
					[]Param{
						{Name: "key", Doc: "The key to increment."},
					},
					[]Return{},
					func(_ *starlark.Thread, key string) error {
						val, _ := countMap.LoadOrStore(key, 0)
						countMap.Store(key, val.(int)+1)
						return nil
					},
				),
				"get_count": MakeStarFn(
					"Gets the count for a given key.",
					[]Param{
						{Name: "key", Doc: "The key to get the count for."},
					},
					[]Return{
						{Name: "count", Doc: "The count for the given key."},
					},
					func(_ *starlark.Thread, key string) (int, error) {
						value, ok := countMap.Load(key)
						if ok {
							if intValue, ok := value.(int); ok {
								return intValue, nil
							}
						}
						return 0, nil
					},
				),
			}
		},
		MakeStarType("A value recorder.", &valueRecorder{}),
	)
}

// readFileActivity is a temporal activity that reads a file from a source
func readFileActivity(ctx context.Context, source, path string) (*File, error) {
	fs := getFileSource(source)
	if fs == nil {
		return nil, fmt.Errorf("file source %q not found", source)
	}

	// io.FS does not support absolute paths, so we need to convert them to relative
	path = strings.TrimPrefix(path, "/")

	rc, err := fs.OpenFile(ctx, path, path)
	if err != nil {
		return nil, err
	}
	err = rc.Close()
	if err != nil {
		return nil, err
	}

	return &File{
		Name:                 filepath.Base(path),
		FileSource:           source,
		FileSourceInternalID: path,
	}, nil
}

func readFileContentActivity(ctx context.Context, f *File) (string, error) {
	content, err := f.Open(ctx)
	if err != nil {
		return "", err
	}
	defer content.Close()

	contentBytes, err := io.ReadAll(content)
	if err != nil {
		return "", err
	}

	return string(contentBytes), nil
}

// createLargeFileActivity creates a large file by storing a pattern spec for lazy generation
func createLargeFileActivity(ctx context.Context, name, pattern string, size int) (*File, error) {
	// Store pattern spec for lazy generation when file is opened
	patternFileSource.mu.Lock()
	patternFileSource.patterns[name] = patternSpec{
		pattern: pattern,
		size:    size,
	}
	patternFileSource.mu.Unlock()

	return NewFileWithSize(name, "test_files_pattern", name, int64(size)), nil
}

// NewTestingModuleWithConfig provides an extended version of the testing module with memory file capabilities
func NewTestingModuleWithConfig(w worker.Worker, config *TestingModuleConfig) Module {
	if w != nil {
		w.RegisterActivity("read_file", readFileActivity)
		w.RegisterActivity("read_file_content", readFileContentActivity)
		w.RegisterActivity("create_large_file", createLargeFileActivity)
	}

	// The loaders register the file sources from FileSourceSpecs: the static
	// one process-wide, a tenant build in that tenant's registry. Registering
	// them here as well would put a tenant's sources in the process registry.
	var fileSources []FileSourceSpec
	if config != nil && config.RegisterMemoryFileSource {
		fileSources = append(fileSources,
			FileSourceSpec{Name: "test_files", Source: memoryFileSource},
			FileSourceSpec{Name: "test_files_pattern", Source: patternFileSource},
		)
	}

	if config != nil && config.RegisterDiskFileSource {
		fileSources = append(fileSources, FileSourceSpec{Name: "test_files_disk", Source: tempDirFileSource{}})
	}

	baseModule := NewTestingModule()
	starTypes := baseModule.(HasStarTypes).StarTypes()

	module := ModuleFunc("This module provides utilities for testing.",
		func() StarDict {
			baseDict := baseModule.ToStarDict()

			if config != nil && (config.RegisterMemoryFileSource || config.RegisterDiskFileSource) {
				baseDict["create_file"] = MakeStarFn(
					"Creates a file.",
					[]Param{
						{Name: "path", Doc: "The path to the file."},
						{Name: "content", Doc: "The content of the file."},
					},
					[]Return{
						{Name: "file", Doc: "The created file."},
					},
					func(_ *starlark.Thread, path string, content string) (*File, error) {
						// Store the file content in the memory file source
						memoryFileSource.mu.Lock()
						memoryFileSource.files[path] = []byte(content)
						memoryFileSource.mu.Unlock()

						// Create and return a File object pointing to this content
						return NewFileWithSize(path, "test_files", path, int64(len(content))), nil
					},
				)

				// The three bindings below dispatch Temporal activities, so they
				// only exist when a worker registered them. Under the dynamic
				// loader there is none, and a call to one fails as an undefined
				// attribute when it runs (at load only if it sits at the top
				// level of the script) instead of dispatching to an activity
				// nobody serves.
				if w == nil {
					return baseDict
				}

				baseDict["read_file"] = MakeStarFn(
					"Reads a file.",
					[]Param{
						{Name: "source", Doc: "The source of the file."},
						{Name: "path", Doc: "The path to the file."},
					},
					[]Return{
						{Name: "file", Doc: "The read file."},
					},
					func(t *starlark.Thread, source, path string) (*File, error) {
						// Get workflow context from thread
						ctx, ok := TemporalWorkflowContextFromThread(t)
						if !ok {
							return nil, errors.New("not in a workflow")
						}

						activityOptions := workflow.ActivityOptions{
							StartToCloseTimeout: 5 * time.Second,
							RetryPolicy: &temporal.RetryPolicy{
								MaximumAttempts: 3,
							},
						}
						activityCtx := workflow.WithActivityOptions(ctx, activityOptions)

						var result *File
						err := workflow.ExecuteActivity(activityCtx, "read_file", source, path).Get(ctx, &result)
						return result, err
					},
				)

				baseDict["read_file_content"] = MakeStarFn(
					"Reads the content of a file.",
					[]Param{
						{Name: "file", Doc: "The file to read."},
					},
					[]Return{
						{Name: "content", Doc: "The content of the file."},
					},
					func(t *starlark.Thread, f *File) (string, error) {
						// Get workflow context from thread
						ctx, ok := TemporalWorkflowContextFromThread(t)
						if !ok {
							return "", errors.New("not in a workflow")
						}

						activityOptions := workflow.ActivityOptions{
							StartToCloseTimeout: 5 * time.Second,
							RetryPolicy: &temporal.RetryPolicy{
								MaximumAttempts: 3,
							},
						}
						activityCtx := workflow.WithActivityOptions(ctx, activityOptions)

						var result string
						err := workflow.ExecuteActivity(activityCtx, "read_file_content", f).Get(ctx, &result)
						return result, err
					},
				)

				baseDict["create_large_file"] = MakeStarFn(
					"Creates a large file by repeating a pattern. Runs as an activity to avoid blocking the workflow.",
					[]Param{
						{Name: "name", Doc: "The filename for the created file."},
						{Name: "pattern", Doc: "The pattern to repeat (e.g., 'x')."},
						{Name: "size", Doc: "The desired file size in bytes."},
					},
					[]Return{
						{Name: "file", Doc: "The created File object."},
					},
					func(t *starlark.Thread, name, pattern string, size int) (*File, error) {
						// Get workflow context from thread
						ctx, ok := TemporalWorkflowContextFromThread(t)
						if !ok {
							return nil, errors.New("not in a workflow")
						}

						activityOptions := workflow.ActivityOptions{
							StartToCloseTimeout: 10 * time.Second,
							RetryPolicy: &temporal.RetryPolicy{
								MaximumAttempts: 3,
							},
						}
						activityCtx := workflow.WithActivityOptions(ctx, activityOptions)

						var result *File
						err := workflow.ExecuteActivity(activityCtx, "create_large_file", name, pattern, size).Get(ctx, &result)
						return result, err
					},
				)
			}

			return baseDict
		},
		starTypes...,
	)
	return &testingModule{Module: module, starTypes: starTypes, fileSources: fileSources}
}

// `convert` package doesn't currently work if the type was defined more simply:
// type valueRecorder map[string]struct{}

type valueRecorder struct {
	values map[string]struct{}
}

func (vr *valueRecorder) Attrs() StarDict {
	return StarDict{
		"Record": MakeStarFn(
			"Records a value.",
			[]Param{
				{Name: "value", Doc: "The value to record."},
			},
			[]Return{},
			func(t *starlark.Thread, s string) error {
				if _, ok := vr.values[s]; ok {
					return fmt.Errorf("value has already been recorded: %q", s)
				}
				vr.values[s] = struct{}{}
				return nil
			},
		),
	}
}

var countMap sync.Map

func (vr valueRecorder) Record(s string) error {
	if _, ok := vr.values[s]; ok {
		return fmt.Errorf("value has already been recorded: %q", s)
	}
	vr.values[s] = struct{}{}
	return nil
}

func (vr valueRecorder) Assert(want ...string) error {
	for _, s := range want {
		if _, ok := vr.values[s]; !ok {
			return fmt.Errorf("expected %s to be recorded, but it wasn't", s)
		}
		delete(vr.values, s)
	}
	if len(vr.values) != 0 {
		leftoverValues := []string{}
		leftoverValues = append(leftoverValues, want...)
		return fmt.Errorf("leftover values were recorded: %s", strings.Join(leftoverValues, ", "))
	}
	return nil
}
