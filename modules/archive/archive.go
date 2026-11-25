// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package archive

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	// ArchiveCreatorSourceName is the name of the archive creator file source
	ArchiveCreatorSourceName = "archive_creator"

	// ArchiveExtractorSourceName is the name of the archive extractor file source
	ArchiveExtractorSourceName = "archive_extractor"
)

// Module holds the state for the archive module
type Module struct {
	listFilesInTarballFn   temporalutil.ExecuteActivityFunc[scriptrt.File, ListFilesInTarballActivityResult]
	extractFileFn          temporalutil.ExecuteActivityFunc[extractFileInput, scriptrt.File]
	getFileSizeInArchiveFn temporalutil.ExecuteActivityFunc[extractFileInput, GetFileSizeInArchiveActivityResult]
}

type ListFilesInTarballActivityResult struct {
	Files []string `json:"files"`
}

type GetFileSizeInArchiveActivityResult struct {
	Size int64 `json:"size"`
}

type extractFileInput struct {
	ArchiveFile   *scriptrt.File
	PathInArchive string
}

// findSizeInArchive is a helper function to get the size of a file in an archive
func findSizeInArchive(ctx context.Context, extractInfo extractFileInput) (int64, error) {
	// Open the archive file directly
	rc, err := extractInfo.ArchiveFile.Open(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to open archive file: %w", err)
	}
	defer rc.Close()

	// Create gzip reader with retry logic
	var gr *gzip.Reader
	for retries := 0; retries < 3; retries++ {
		// Create a new reader from the beginning for each retry attempt
		if retries > 0 {
			rc.Close()
			rc, err = extractInfo.ArchiveFile.Open(ctx)
			if err != nil {
				return 0, fmt.Errorf("failed to reopen archive file on retry %d: %w", retries, err)
			}
		}

		gr, err = gzip.NewReader(rc)
		if err == nil {
			break
		}

		// Add a small delay between retries
		time.Sleep(time.Duration(50*(retries+1)) * time.Millisecond)
	}

	if err != nil {
		return 0, fmt.Errorf("failed to create gzip reader after retries: %w", err)
	}
	defer gr.Close()

	// Create tar reader
	tr := tar.NewReader(gr)

	// Scan through the archive for the requested file
	for {
		header, err := tr.Next()
		if err == io.EOF {
			return 0, fmt.Errorf("file not found in archive: %s", extractInfo.PathInArchive)
		}
		if err != nil {
			return 0, fmt.Errorf("error reading tar header: %w", err)
		}

		if header.Name == extractInfo.PathInArchive {
			// Found the file, return its size
			return header.Size, nil
		}
	}
}

// listFilesInTarballActivity is a temporal activity that lists files in an archive
func listFilesInTarballActivity(ctx context.Context, archiveFile scriptrt.File) (*ListFilesInTarballActivityResult, error) {
	// Open archive file directly
	rc, err := archiveFile.Open(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open archive file: %w", err)
	}
	defer rc.Close()

	// Create gzip reader with retry logic
	var gr *gzip.Reader
	for retries := 0; retries < 3; retries++ {
		// Create a new reader from the beginning for each retry attempt
		if retries > 0 {
			rc.Close()
			rc, err = archiveFile.Open(ctx)
			if err != nil {
				return nil, fmt.Errorf("failed to reopen archive file on retry %d: %w", retries, err)
			}
		}

		gr, err = gzip.NewReader(rc)
		if err == nil {
			break
		}

		// Add a small delay between retries
		time.Sleep(time.Duration(50*(retries+1)) * time.Millisecond)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create gzip reader after retries: %w", err)
	}
	defer gr.Close()

	// Create tar reader
	tr := tar.NewReader(gr)

	var fileList []string

	// Scan through the archive to build the file list
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("error reading tar header: %w", err)
		}

		if header.Typeflag != tar.TypeDir {
			fileList = append(fileList, header.Name)
		}
	}

	// Sort the file list for consistency
	sort.Strings(fileList)

	return &ListFilesInTarballActivityResult{
		Files: fileList,
	}, nil
}

// extractFileActivity is a temporal activity that extracts a file from an archive
func extractFileActivity(ctx context.Context, extractInfo extractFileInput) (*scriptrt.File, error) {
	// Get the file size from the archive first - using our own implementation
	size, err := findSizeInArchive(ctx, extractInfo)
	if err != nil {
		return nil, err
	}

	// If we found the size, include it in the file reference
	extractorInfo := ArchiveExtractorID{
		ArchiveFile:   extractInfo.ArchiveFile,
		PathInArchive: extractInfo.PathInArchive,
	}

	// JSON encode the extraction info to use as the internal ID
	internalID, err := json.Marshal(extractorInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to encode extraction info: %w", err)
	}

	// Return a scriptrt.File with the size information
	return scriptrt.NewFileWithSize(filepath.Base(extractInfo.PathInArchive), ArchiveExtractorSourceName, string(internalID), size), nil
}

// getFileSizeInArchiveActivity is a separate activity to get just the file size
func getFileSizeInArchiveActivity(ctx context.Context, extractInfo extractFileInput) (*GetFileSizeInArchiveActivityResult, error) {
	size, err := findSizeInArchive(ctx, extractInfo)
	if err != nil {
		return nil, err
	}
	return &GetFileSizeInArchiveActivityResult{
		Size: size,
	}, nil
}

func (*Module) FileSourceSpecs() []scriptrt.FileSourceSpec {
	return []scriptrt.FileSourceSpec{
		{Name: ArchiveCreatorSourceName, Source: &ArchiveCreatorSource{}},
		{Name: ArchiveExtractorSourceName, Source: &ArchiveExtractorSource{}},
	}
}

// NewModule creates a new archive module
func NewModule(w worker.Worker) *Module {
	m := &Module{
		listFilesInTarballFn:   temporalutil.RegisterActivity(w, "archive", "list_files_in_tarball", listFilesInTarballActivity, temporalutil.DefaultSlowTimeout),
		extractFileFn:          temporalutil.RegisterActivity(w, "archive", "extract_file", extractFileActivity, temporalutil.DefaultSlowTimeout),
		getFileSizeInArchiveFn: temporalutil.RegisterActivity(w, "archive", "get_file_size_in_archive", getFileSizeInArchiveActivity, temporalutil.DefaultFastTimeout),
	}

	return m
}

func (m *Module) Doc() string {
	return "This module provides functionality for creating and extracting file archives."
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A file archive creator.", &archiveCreator{}),
		scriptrt.MakeStarType("A file archive reader and extractor.", &archiveReader{}),
	}
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"new": scriptrt.MakeStarFn(
			"Create a new archive creator.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name for the archive.", Optional: true, Default: "archive.tar.gz"},
			},
			[]scriptrt.Return{
				{Name: "archive", Doc: "The archive creator."},
			},
			func(ctx workflow.Context, name string) (*archiveCreator, error) {
				return &archiveCreator{
					files: make(map[string]*scriptrt.File),
					name:  name,
				}, nil
			},
		),
		"open": scriptrt.MakeStarFn(
			"Open an archive for reading.",
			[]scriptrt.Param{
				{Name: "archive", Doc: "The archive reference to open."},
			},
			[]scriptrt.Return{
				{Name: "reader", Doc: "The archive reader."},
			},
			func(ctx workflow.Context, archiveFile *scriptrt.File) (*archiveReader, error) {
				return &archiveReader{
					listFilesInTarballFn:   m.listFilesInTarballFn,
					extractFileFn:          m.extractFileFn,
					getFileSizeInArchiveFn: m.getFileSizeInArchiveFn,
					archiveFile:            archiveFile,
				}, nil
			},
		),
	}
}

// ArchiveFileInfo represents a file in an archive
type ArchiveFileInfo struct {
	Path string         `json:"path"`
	File *scriptrt.File `json:"file"`
}

// ArchiveCreatorID represents the JSON structure for archive creator internal ID
type ArchiveCreatorID struct {
	Files []*ArchiveFileInfo `json:"files"`
	Name  string             `json:"name"`
}

// ArchiveExtractorID represents the JSON structure for archive extractor internal ID
type ArchiveExtractorID struct {
	ArchiveFile   *scriptrt.File `json:"archive_file"`
	PathInArchive string         `json:"path_in_archive"`
}

// ArchiveCreatorSource is a FileSource that creates a tar.gz archive on-the-fly
// It has no state - all information is encoded in the internal ID
type ArchiveCreatorSource struct{}

// OpenFile implements scriptrt.FileSource
// The internalID is a JSON-encoded ArchiveCreatorID
func (acs *ArchiveCreatorSource) OpenFile(ctx context.Context, name string, internalID string) (io.ReadCloser, error) {
	// Parse the internal ID
	var archiveInfo ArchiveCreatorID
	if err := json.Unmarshal([]byte(internalID), &archiveInfo); err != nil {
		return nil, fmt.Errorf("invalid archive internal ID format: %w", err)
	}

	// Create a pipe for streaming the archive
	pr, pw := io.Pipe()

	// Generate the archive asynchronously
	errCh := make(chan error, 1)
	go func() {
		defer func() {
			// Always close the writer
			if r := recover(); r != nil {
				err := fmt.Errorf("panic in archive creation: %v", r)
				pw.CloseWithError(err)
				errCh <- err
			}
		}()

		err := acs.createArchiveStream(ctx, archiveInfo, pw)
		if err != nil {
			// Close the writer with error to signal the reader
			pw.CloseWithError(err)
			// Also send to error channel for debugging
			errCh <- err
		} else {
			// Normal close for EOF
			pw.Close()
			errCh <- nil
		}
	}()

	// Return a reader that will capture and report errors more clearly
	return &safeReadCloser{
		ReadCloser: pr,
		errCh:      errCh,
		identifier: "archive:" + name,
	}, nil
}

// safeReadCloser wraps a ReadCloser to provide better error reporting
type safeReadCloser struct {
	io.ReadCloser
	errCh      chan error
	identifier string
	closed     bool
}

func (s *safeReadCloser) Read(p []byte) (n int, err error) {
	// Try to read, but be prepared for errors
	n, err = s.ReadCloser.Read(p)

	// If we hit an error, check if there's a more specific error from the producer
	if err != nil && err != io.EOF {
		select {
		case producerErr := <-s.errCh:
			if producerErr != nil {
				// Producer reported a specific error, use it
				return n, fmt.Errorf("error reading %s: %w", s.identifier, producerErr)
			}
		default:
			// No producer error available, use the reader error
		}
	}

	return n, err
}

func (s *safeReadCloser) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.ReadCloser.Close()
}

// createArchiveStream creates the tar.gz archive and writes it to the provided writer
func (acs *ArchiveCreatorSource) createArchiveStream(ctx context.Context, archiveInfo ArchiveCreatorID, writer io.Writer) error {
	// Create gzip and tar writers
	gw := gzip.NewWriter(writer)
	defer gw.Close()

	tw := tar.NewWriter(gw)
	defer tw.Close()

	// Track directories we've already added to avoid duplicates
	addedDirs := make(map[string]bool)

	// Sort files by path for consistent ordering
	filePaths := make([]string, 0, len(archiveInfo.Files))
	fileMap := make(map[string]*scriptrt.File, len(archiveInfo.Files))

	for _, fileInfo := range archiveInfo.Files {
		filePaths = append(filePaths, fileInfo.Path)
		fileMap[fileInfo.Path] = fileInfo.File
	}

	// Sort the paths to ensure consistent processing order
	sort.Strings(filePaths)

	// First pass: collect all required directories
	allDirs := make([]string, 0)
	for _, path := range filePaths {
		dir := filepath.Dir(path)
		for dir != "." && dir != "/" {
			if !addedDirs[dir] {
				allDirs = append(allDirs, dir)
				addedDirs[dir] = true
			}
			dir = filepath.Dir(dir)
		}
	}

	// Second pass: create all directories in sorted order (from root to leaf)
	sort.Strings(allDirs)
	for _, dir := range allDirs {
		dirHeader := &tar.Header{
			Name:     dir + "/", // Add trailing slash to indicate directory
			Mode:     0o755,
			Typeflag: tar.TypeDir,
			ModTime:  time.Now(),
		}
		if err := tw.WriteHeader(dirHeader); err != nil {
			return fmt.Errorf("failed to write directory header for %s: %w", dir, err)
		}
	}

	// Third pass: add all files in sorted order with retry logic
	for _, path := range filePaths {
		if err := acs.streamFileToTarWithRetry(ctx, tw, path, fileMap[path]); err != nil {
			return fmt.Errorf("failed to add file %s to archive: %w", path, err)
		}
	}

	// Ensure everything is flushed before returning
	if err := tw.Flush(); err != nil {
		return fmt.Errorf("failed to flush tar writer: %w", err)
	}
	if err := gw.Flush(); err != nil {
		return fmt.Errorf("failed to flush gzip writer: %w", err)
	}

	return nil
}

// streamFileToTarWithRetry attempts to add a file to the tar with retry logic for transient errors
func (acs *ArchiveCreatorSource) streamFileToTarWithRetry(ctx context.Context, tw *tar.Writer, path string, file *scriptrt.File) error {
	const maxRetries = 3
	var lastErr error

	for attempt := 0; attempt < maxRetries; attempt++ {
		// Add a small delay between retries to allow for any timing issues to resolve
		if attempt > 0 {
			time.Sleep(time.Duration(50*attempt) * time.Millisecond)
		}

		err := acs.streamFileToTar(ctx, tw, path, file)
		if err == nil {
			return nil
		}

		lastErr = err
		// Only retry on certain errors that could be transient
		if errors.Is(err, io.ErrUnexpectedEOF) || strings.Contains(err.Error(), "missed writing") {
			continue
		}
		// Don't retry on other errors
		return err
	}

	return fmt.Errorf("failed after %d attempts: %w", maxRetries, lastErr)
}

// streamFileToTar writes a file to the tar writer
func (acs *ArchiveCreatorSource) streamFileToTar(ctx context.Context, tw *tar.Writer, path string, file *scriptrt.File) error {
	// Determine file size if not already known
	size := file.Size
	if size <= 0 {
		var err error
		size, err = scriptrt.DetermineSize(ctx, file)
		if err != nil {
			return fmt.Errorf("failed to determine file size: %w", err)
		}
	}

	// Open the file
	rc, err := file.Open(ctx)
	if err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer rc.Close()

	// Create the tar header
	header := &tar.Header{
		Name:    path,
		Mode:    0o644,
		Size:    size,
		ModTime: time.Now(),
	}

	// Write the header
	if err = tw.WriteHeader(header); err != nil {
		return fmt.Errorf("failed to write tar header: %w", err)
	}

	// Stream the file contents directly to the tar with size verification
	written, err := io.Copy(tw, rc)
	if err != nil {
		return fmt.Errorf("failed to write file to tar: %w", err)
	}

	// Verify we wrote the expected amount
	if written != size {
		return fmt.Errorf("size mismatch: wrote %d bytes but expected %d bytes", written, size)
	}

	return nil
}

// ArchiveExtractorSource is a FileSource that extracts files from a tar.gz archive on-the-fly
// It has no state - all information is encoded in the internal ID
type ArchiveExtractorSource struct{}

// OpenFile implements scriptrt.FileSource
// The internalID is a JSON-encoded ArchiveExtractorID
func (aes *ArchiveExtractorSource) OpenFile(ctx context.Context, name string, internalID string) (io.ReadCloser, error) {
	// Parse the internal ID
	var extractInfo ArchiveExtractorID
	if err := json.Unmarshal([]byte(internalID), &extractInfo); err != nil {
		return nil, fmt.Errorf("invalid extract internal ID format: %w", err)
	}

	if extractInfo.ArchiveFile == nil {
		return nil, fmt.Errorf("archive file cannot be nil")
	}

	// Create a pipe for streaming the extracted file
	pr, pw := io.Pipe()

	// Extract the file asynchronously
	errCh := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				err := fmt.Errorf("panic in file extraction: %v", r)
				pw.CloseWithError(err)
				errCh <- err
			}
		}()

		err := aes.extractFileStream(ctx, extractInfo, pw)
		if err != nil {
			pw.CloseWithError(err)
			errCh <- err
		} else {
			pw.Close()
			errCh <- nil
		}
	}()

	return &safeReadCloser{
		ReadCloser: pr,
		errCh:      errCh,
		identifier: "extract:" + name,
	}, nil
}

// extractFileStream extracts a file from the archive and writes it to the provided writer
func (aes *ArchiveExtractorSource) extractFileStream(ctx context.Context, extractInfo ArchiveExtractorID, writer io.Writer) error {
	// Open archive file directly
	rc, err := extractInfo.ArchiveFile.Open(ctx)
	if err != nil {
		return fmt.Errorf("failed to open archive file: %w", err)
	}
	defer rc.Close()

	// Create gzip reader with retry logic
	var gr *gzip.Reader
	for retries := 0; retries < 3; retries++ {
		// Create a new reader from the beginning for each retry attempt
		if retries > 0 {
			rc.Close()
			rc, err = extractInfo.ArchiveFile.Open(ctx)
			if err != nil {
				return fmt.Errorf("failed to reopen archive file on retry %d: %w", retries, err)
			}
		}

		gr, err = gzip.NewReader(rc)
		if err == nil {
			break
		}

		// Add a small delay between retries
		time.Sleep(time.Duration(50*(retries+1)) * time.Millisecond)
	}

	if err != nil {
		return fmt.Errorf("failed to create gzip reader after retries: %w", err)
	}
	defer gr.Close()

	// Create tar reader
	tr := tar.NewReader(gr)

	// Scan through the archive for the requested file
	for {
		header, err := tr.Next()
		if err == io.EOF {
			return fmt.Errorf("file not found in archive: %s", extractInfo.PathInArchive)
		}
		if err != nil {
			return fmt.Errorf("error reading tar header: %w", err)
		}

		if header.Name == extractInfo.PathInArchive {
			// Found the file, stream it directly to the writer
			if _, err := io.Copy(writer, tr); err != nil {
				return fmt.Errorf("error streaming file from archive: %w", err)
			}
			return nil
		}
	}
}

// archiveCreator represents an archive creator with deferred computation
type archiveCreator struct {
	files map[string]*scriptrt.File // Map from path in archive to file
	name  string                    // Name of the archive file
}

func (ac *archiveCreator) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"add": scriptrt.MakeStarFn(
			"Add a file to the archive.",
			[]scriptrt.Param{
				{Name: "file", Doc: "The file to add to the archive."},
				{Name: "path", Doc: "The file path in the archive. Defaults to the file name.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			ac.addFile,
		),
		"to_file": scriptrt.MakeStarFn(
			"Create a reference to the archive.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "file", Doc: "A reference to the archive."},
			},
			ac.toFile,
		),
	}
}

func (ac *archiveCreator) addFile(_ *starlark.Thread, file *scriptrt.File, pathInArchive string) error {
	if file == nil {
		return errors.New("file cannot be nil")
	}

	if pathInArchive == "" {
		pathInArchive = file.Name
	}

	// Normalize path for consistency
	pathInArchive = filepath.ToSlash(pathInArchive)

	ac.files[pathInArchive] = file

	return nil
}

func (ac *archiveCreator) toFile(_ *starlark.Thread) (*scriptrt.File, error) {
	if len(ac.files) == 0 {
		return nil, errors.New("no files added to archive")
	}

	// Create the archive info structure
	archiveInfo := ArchiveCreatorID{
		Name:  ac.name,
		Files: make([]*ArchiveFileInfo, 0, len(ac.files)),
	}

	// Add each file to the archive info
	for path, file := range ac.files {
		archiveInfo.Files = append(archiveInfo.Files, &ArchiveFileInfo{
			Path: path,
			File: file,
		})
	}

	// JSON encode the archive info to use as the internal ID
	internalID, err := json.Marshal(archiveInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to encode archive info: %w", err)
	}

	// Return a scriptrt.File that will create the archive on-the-fly when read
	// We don't know the size in advance, so we don't set it
	return scriptrt.NewFile(ac.name, ArchiveCreatorSourceName, string(internalID)), nil
}

// archiveReader represents an archive reader with deferred extraction
type archiveReader struct {
	listFilesInTarballFn   temporalutil.ExecuteActivityFunc[scriptrt.File, ListFilesInTarballActivityResult]
	extractFileFn          temporalutil.ExecuteActivityFunc[extractFileInput, scriptrt.File]
	getFileSizeInArchiveFn temporalutil.ExecuteActivityFunc[extractFileInput, GetFileSizeInArchiveActivityResult]

	archiveFile *scriptrt.File
}

func (ar *archiveReader) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"list_files": scriptrt.MakeStarFn(
			"List all file names in the archive.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "files", Doc: "A list of file names in the archive."},
			},
			func(t *starlark.Thread) ([]string, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("failed to get workflow context")
				}

				future := ar.listFilesInTarballFn(ctx, *ar.archiveFile)
				result, err := future.Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to list files in archive: %w", err)
				}

				return result.Files, nil
			},
		),
		"extract_file": scriptrt.MakeStarFn(
			"Extract a file from the archive.",
			[]scriptrt.Param{
				{Name: "path", Doc: "The file path in the archive."},
			},
			[]scriptrt.Return{
				{Name: "file", Doc: "The extracted file."},
			},
			func(t *starlark.Thread, path string) (*scriptrt.File, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("failed to get workflow context")
				}

				extractInfo := extractFileInput{
					ArchiveFile:   ar.archiveFile,
					PathInArchive: path,
				}

				// Call the extract file activity
				future := ar.extractFileFn(ctx, extractInfo)
				result, err := future.Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to extract file: %w", err)
				}

				return result, nil
			},
		),
		"extract_files": scriptrt.MakeStarFn(
			"Extract all files from the archive.",
			[]scriptrt.Param{
				{Name: "pattern", Doc: "The pattern to match against the file names."},
			},
			[]scriptrt.Return{
				{Name: "files", Doc: "A list of extracted files."},
			},
			func(t *starlark.Thread, pattern string) ([]*scriptrt.File, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("failed to get workflow context")
				}

				// Get the list of files in the archive using the workflow context
				future := ar.listFilesInTarballFn(ctx, *ar.archiveFile)
				result, err := future.Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to list files in archive: %w", err)
				}

				var extractedFiles []*scriptrt.File

				// Extract each file that matches the pattern
				for _, filePath := range result.Files {
					matched, err := filepath.Match(pattern, filePath)
					if err != nil {
						return nil, fmt.Errorf("invalid pattern %s: %w", pattern, err)
					}

					if matched {
						extractInfo := extractFileInput{
							ArchiveFile:   ar.archiveFile,
							PathInArchive: filePath,
						}

						// Call the extract file activity
						future := ar.extractFileFn(ctx, extractInfo)
						extractedFile, err := future.Get(ctx)
						if err != nil {
							return nil, err
						}

						extractedFiles = append(extractedFiles, extractedFile)
					}
				}

				return extractedFiles, nil
			},
		),
	}
}
