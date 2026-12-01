// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sharedresultstore

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/temporal"

	httpmodule "github.com/dsx-ai-factory/remediation-orchestrator/modules/http"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const maxPublicationEnvelopeBytes = 4_000_000

type envelopePublicationAdapter struct{}

func (envelopePublicationAdapter) Prepare(ctx context.Context, document *scriptrt.File, metadata publicationMetadata) (context.Context, *scriptrt.File) {
	registry := scriptrt.NewFileSourceRegistry()
	registry.Register("publication-envelope", publicationEnvelopeFileSource{registry: scriptrt.FileSourceRegistryFromContext(ctx), document: document, metadata: metadata, publishedAt: time.Now().UnixMilli()})
	return scriptrt.WithFileSourceRegistry(ctx, registry), scriptrt.NewFile("document.json", "publication-envelope", "document")
}

func (envelopePublicationAdapter) Accepted(response *httpmodule.Response) bool {
	return response.StatusCode == http.StatusCreated && confirmedEnvelopeReceipt(response.Body)
}

type publicationEnvelope struct {
	Kind          string `json:"s_document_kind"`
	DocumentID    string `json:"s_document_id"`
	CorrelationID string `json:"s_correlation_id"`
	SchemaVersion string `json:"s_schema_version"`
	ContentHash   string `json:"s_content_hash,omitempty"`
	PublishedAt   int64  `json:"ts_published"`
	Payload       string `json:"ni_payload"`
}

type publicationEnvelopeFileSource struct {
	registry    *scriptrt.FileSourceRegistry
	document    *scriptrt.File
	metadata    publicationMetadata
	publishedAt int64
}

func (s publicationEnvelopeFileSource) OpenFile(ctx context.Context, _, _ string) (io.ReadCloser, error) {
	// Resolve the original file in its own registry while retaining this read's cancellation and values.
	reader, err := s.document.Open(scriptrt.WithFileSourceRegistry(ctx, s.registry))
	if err != nil {
		return nil, err
	}
	// Collapse whitespace runs while reading, preserving token boundaries for JSON validation.
	// A compact document of N bytes has at most N+1 runs, so this budget cannot
	// exclude a document that would fit the final envelope.
	const normalizedLimit = 2*maxPublicationEnvelopeBytes + 1
	body, readErr := io.ReadAll(io.LimitReader(&publicationJSONReader{ctx: ctx, reader: reader}, normalizedLimit+1))
	closeErr := reader.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if len(body) > normalizedLimit {
		return nil, temporal.NewNonRetryableApplicationError("HTTP export document exceeds the compacted envelope limit", "InvalidExportDocument", nil)
	}

	documentID, err := s.metadata.documentID(body)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("HTTP export document: "+err.Error(), "InvalidExportDocument", nil)
	}
	envelope, err := encodePublicationEnvelope(body, s.metadata.Kind, documentID, s.publishedAt)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("HTTP export document: "+err.Error(), "InvalidExportDocument", nil)
	}
	return io.NopCloser(bytes.NewReader(envelope)), nil
}

// Collapsing whitespace runs bounds buffering independently of input formatting.
// Keep one separator so malformed tokens such as "1 2" cannot become valid JSON.
type publicationJSONReader struct {
	ctx          context.Context
	reader       io.Reader
	inString     bool
	escaped      bool
	inWhitespace bool
}

func (r *publicationJSONReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
		n, err := r.reader.Read(p)
		written := 0
		for _, b := range p[:n] {
			if r.inString {
				if r.escaped {
					r.escaped = false
				} else if b == '\\' {
					r.escaped = true
				} else if b == '"' {
					r.inString = false
				}
			} else if b == ' ' || b == '\t' || b == '\r' || b == '\n' {
				if r.inWhitespace {
					continue
				}
				r.inWhitespace = true
			} else {
				r.inWhitespace = false
				r.inString = b == '"'
			}
			p[written] = b
			written++
		}
		if written > 0 || err != nil || n == 0 {
			return written, err
		}
	}
}

func encodePublicationEnvelope(body []byte, kind, documentID string, publishedAt int64) ([]byte, error) {
	// encoding/json replaces invalid UTF-8, which would violate lossless delivery.
	if !utf8.Valid(body) {
		return nil, fmt.Errorf("document must be valid UTF-8")
	}
	var identity struct {
		CorrelationID string `json:"correlation_id"`
		SchemaVersion string `json:"schema_version"`
		ContentHash   string `json:"content_hash"`
	}
	if err := jsonv2.Unmarshal(body, &identity); err != nil {
		return nil, fmt.Errorf("read document identity: %w", err)
	}
	// Compact without decoding and re-encoding values, preserving number and string representations.
	var compact bytes.Buffer
	if err := json.Compact(&compact, body); err != nil {
		return nil, fmt.Errorf("compact document: %w", err)
	}
	envelope := publicationEnvelope{
		Kind:          kind,
		DocumentID:    documentID,
		CorrelationID: identity.CorrelationID,
		SchemaVersion: identity.SchemaVersion,
		ContentHash:   identity.ContentHash,
		PublishedAt:   publishedAt,
		Payload:       compact.String(),
	}
	if envelope.Kind == "" || envelope.DocumentID == "" || envelope.CorrelationID == "" || envelope.SchemaVersion == "" {
		return nil, fmt.Errorf("document kind, identity, correlation_id, and schema_version are required")
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return nil, err
	}
	// JSON string escaping can push an otherwise small document over the limit.
	if len(encoded) > maxPublicationEnvelopeBytes {
		return nil, fmt.Errorf("envelope exceeds the %d-byte limit", maxPublicationEnvelopeBytes)
	}
	return encoded, nil
}

func confirmedEnvelopeReceipt(body string) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(body), &fields) != nil {
		return false
	}
	var status string
	return json.Unmarshal(fields["status"], &status) == nil && status == "Created"
}
