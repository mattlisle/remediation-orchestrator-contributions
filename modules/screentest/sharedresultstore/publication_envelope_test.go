// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sharedresultstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	httpmodule "github.com/dsx-ai-factory/remediation-orchestrator/modules/http"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestPublicationEnvelopeCompactsPayloadAndPreservesValuesAndIdentity(t *testing.T) {
	for _, test := range []struct {
		kind, idField, hash string
	}{
		{kind: "dispatch", idField: "message_id"},
		{kind: "result", idField: "record_id", hash: receiptContentHash},
		{kind: "artifact", idField: "artifact_id"},
	} {
		t.Run(test.kind, func(t *testing.T) {
			body := "{\n  \"" + test.idField + "\": \"document-1\",\n  \"correlation_id\": \"run-1\",\n  \"schema_version\": \"4.2.0\",\n"
			if test.hash != "" {
				body += "  \"content_hash\": \"" + test.hash + "\",\n"
			}
			// Case variants are extensions, so they must not replace the indexed identity.
			body += `  "MESSAGE_ID": "other-message",
  "RECORD_ID": "other-record",
  "CORRELATION_ID": "other-run",
  "SCHEMA_VERSION": "0.0.0",
  "CONTENT_HASH": "other-hash",
`
			body += "  \"framework_config\": {\"gate.posture\": \"strict\", \"value\": 1.00, \"label\": \"café <&>  words\"}\n}\n"
			const publishedAt = int64(1794247200123)
			encoded, err := encodePublicationEnvelope([]byte(body), test.kind, "caller-document", publishedAt)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(encoded, &fields); err != nil {
				t.Fatal(err)
			}
			hashField := ""
			if test.hash != "" {
				hashField = `"content_hash":"` + test.hash + `",`
			}
			wantPayload := `{"` + test.idField + `":"document-1","correlation_id":"run-1","schema_version":"4.2.0",` + hashField +
				`"MESSAGE_ID":"other-message","RECORD_ID":"other-record","CORRELATION_ID":"other-run","SCHEMA_VERSION":"0.0.0","CONTENT_HASH":"other-hash","framework_config":{"gate.posture":"strict","value":1.00,"label":"café <&>  words"}}`
			want := map[string]string{
				"s_document_kind": test.kind, "s_document_id": "caller-document",
				"s_correlation_id": "run-1", "s_schema_version": "4.2.0", "ni_payload": wantPayload,
			}
			if test.hash != "" {
				want["s_content_hash"] = test.hash
			}
			if len(fields) != len(want)+1 {
				t.Fatalf("envelope contains missing or extra fields: %s", encoded)
			}
			for key, value := range want {
				var got string
				if err := json.Unmarshal(fields[key], &got); err != nil || got != value {
					t.Fatalf("%s = %q, error=%v; want %q", key, got, err, value)
				}
			}
			var timestamp int64
			if err := json.Unmarshal(fields["ts_published"], &timestamp); err != nil || timestamp != publishedAt {
				t.Fatalf("timestamp=%d, error=%v; want epoch milliseconds %d", timestamp, err, publishedAt)
			}
		})
	}
}

func TestPublicationEnvelopeRejectsUnusableDocuments(t *testing.T) {
	const valid = `{"record_id":"record-1","correlation_id":"run-1","schema_version":"3.0.0"}`
	for _, test := range []struct {
		name, body             string
		missingKind, missingID bool
	}{
		{name: "invalid JSON", body: "{"},
		{name: "invalid UTF-8", body: valid[:len(valid)-1] + ",\"value\":\"\xff\"}"},
		{name: "missing identity", body: valid, missingID: true},
		{name: "missing correlation", body: `{"record_id":"record-1","schema_version":"3.0.0"}`},
		{name: "uppercase correlation", body: `{"record_id":"record-1","CORRELATION_ID":"run-1","schema_version":"3.0.0"}`},
		{name: "missing version", body: `{"record_id":"record-1","correlation_id":"run-1"}`},
		{name: "uppercase version", body: `{"record_id":"record-1","correlation_id":"run-1","SCHEMA_VERSION":"3.0.0"}`},
		{name: "missing kind", body: valid, missingKind: true},
		{name: "oversized compact document", body: valid[:len(valid)-1] + `,"value":"` + strings.Repeat("x", maxPublicationEnvelopeBytes) + `"}`},
		{name: "escaping exceeds envelope limit", body: valid[:len(valid)-1] + `,"value":"` + strings.Repeat(`\n`, maxPublicationEnvelopeBytes/3) + `"}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			kind, id := "result", "record-1"
			if test.missingKind {
				kind = ""
			}
			if test.missingID {
				id = ""
			}
			if _, err := encodePublicationEnvelope([]byte(test.body), kind, id, 1794247200123); err == nil {
				t.Fatal("unusable envelope was accepted")
			}
		})
	}
}

func TestPublicationEnvelopeSizeIncludesMetadataAndEscaping(t *testing.T) {
	const prefix = `{"record_id":"record-1","correlation_id":"run-1","schema_version":"3.0.0","value":"`
	const suffix = `"}`
	base, err := encodePublicationEnvelope([]byte(prefix+suffix), "result", "record-1", 1794247200123)
	if err != nil {
		t.Fatal(err)
	}
	largeResult := prefix + strings.Repeat("x", 3_100_000) + suffix
	if _, encodeErr := encodePublicationEnvelope([]byte(largeResult), "result", "record-1", 1794247200123); encodeErr != nil {
		t.Fatalf("encode multi-node result: %v", encodeErr)
	}
	padding := strings.Repeat("x", maxPublicationEnvelopeBytes-len(base))
	body := prefix + padding + suffix
	encoded, err := encodePublicationEnvelope([]byte(body), "result", "record-1", 1794247200123)
	if err != nil || len(encoded) != maxPublicationEnvelopeBytes {
		t.Fatalf("boundary envelope size=%d, error=%v", len(encoded), err)
	}
	if _, err := encodePublicationEnvelope([]byte(prefix+padding+"x"+suffix), "result", "record-1", 1794247200123); err == nil {
		t.Fatal("envelope over the encoded limit was accepted")
	}
}

func TestOversizedPublicationEnvelopeClosesOriginalAndFailsWithoutRetryOrFailover(t *testing.T) {
	config := validConfig()
	config.BaseURL = "https://ingest.example.com/posting"
	client := &fakeFilePoster{readFileBodies: true, responses: []httpmodule.Response{{StatusCode: 201, Body: `{"status":"Created"}`}}}
	publisher, env := newTestPublisher(t, &config, client)
	source := &observedFileSource{body: strings.Repeat("x", 2*maxPublicationEnvelopeBytes+2)}
	registry := scriptrt.NewFileSourceRegistry()
	registry.Register("original", source)
	env.SetWorkerOptions(temporalworker.Options{BackgroundActivityContext: scriptrt.WithFileSourceRegistry(t.Context(), registry)})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return publisher.PublishRecord(ctx, scriptrt.NewFile("record.json", "original", "record"))
	})
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("oversized export was accepted")
	}
	assertNonRetryable(t, err)
	if len(client.calls) != 1 || client.calls[0].endpoint != config.BaseURL || source.opens.Load() != 1 || source.closes.Load() != 1 || len(client.bodies) != 0 {
		t.Fatalf("oversized publication retried, failed over, or leaked its input: calls=%v opens=%d closes=%d bodies=%d", client.calls, source.opens.Load(), source.closes.Load(), len(client.bodies))
	}
}

func TestPublicationEnvelopeUsesReadContext(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		name := "values"
		if canceled {
			name = "cancellation"
		}
		t.Run(name, func(t *testing.T) {
			type requestKey struct{}
			const body = `{"record_id":"record-1","correlation_id":"run-1","schema_version":"3.0.0"}`
			observed := 0
			source := &observedFileSource{body: strings.Repeat(" ", 17_000_000) + body, onOpen: func(ctx context.Context) error {
				observed++
				if got := ctx.Value(requestKey{}); got != "read" {
					t.Errorf("original source received context value %v, want read", got)
				}
				return ctx.Err()
			}}
			registry := scriptrt.NewFileSourceRegistry()
			registry.Register("original", source)
			prepareCtx := scriptrt.WithFileSourceRegistry(context.WithValue(t.Context(), requestKey{}, "prepare"), registry)
			preparedCtx, document := (envelopePublicationAdapter{}).Prepare(prepareCtx, scriptrt.NewFile("record.json", "original", "record"), publicationMetadata{Kind: "result", DocumentID: "record-1"})
			readCtx := context.WithValue(preparedCtx, requestKey{}, "read")
			if canceled {
				var cancel context.CancelFunc
				readCtx, cancel = context.WithCancel(readCtx)
				cancel()
			}
			reader, err := document.Open(readCtx)
			if observed != 1 {
				t.Fatalf("original source reads=%d, want one", observed)
			}
			if canceled {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("open error=%v, want the read context cancellation", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			encoded, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			var envelope publicationEnvelope
			if err := json.Unmarshal(encoded, &envelope); err != nil || envelope.Payload != body {
				t.Fatalf("envelope changed the original document: body=%s error=%v", encoded, err)
			}
		})
	}
}

func TestPublicationMetadataResolvesDeclaredIDField(t *testing.T) {
	for _, field := range []string{"message_id", "record_id"} {
		for _, test := range []struct {
			name, body string
			wantErr    bool
		}{
			{name: "exact field with case variant", body: `{"` + field + `":"document-1","` + strings.ToUpper(field) + `":"other-document"}`},
			{name: "uppercase only", body: `{"` + strings.ToUpper(field) + `":"document-1"}`, wantErr: true},
			{name: "missing field", body: `{}`, wantErr: true},
			{name: "wrong type", body: `{"` + field + `":42}`, wantErr: true},
		} {
			t.Run(field+"/"+test.name, func(t *testing.T) {
				id, err := (publicationMetadata{IDField: field}).documentID([]byte(test.body))
				if (err != nil) != test.wantErr || !test.wantErr && id != "document-1" {
					t.Fatalf("documentID=%q error=%v wantErr=%t", id, err, test.wantErr)
				}
			})
		}
	}
}

func TestPublicationJSONReaderPreservesTokensAndStringRepresentations(t *testing.T) {
	for _, body := range []string{
		" \n { \t \"text\": \"a  b\\n\\\" c\\\\\", \n \"number\": 1.00, \"unicode\": \"café<&>\" } \r\n ",
		`{"value":1 2}`, `{"value":tr ue}`, `{"value":- 1}`,
		`{"value":"unterminated}`, `{"value":1} {"value":2}`,
		`{"value":"invalid` + string([]byte{0xff}) + `"}`,
	} {
		t.Run(body, func(t *testing.T) {
			reader := &publicationJSONReader{ctx: t.Context(), reader: iotest.OneByteReader(strings.NewReader(body))}
			normalized, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			var want, got bytes.Buffer
			wantErr := json.Compact(&want, []byte(body))
			gotErr := json.Compact(&got, normalized)
			if (wantErr != nil) != (gotErr != nil) || want.String() != got.String() {
				t.Fatalf("streaming changed JSON: got=%q err=%v want=%q err=%v", got.String(), gotErr, want.String(), wantErr)
			}
		})
	}
}

func TestPublicationJSONReaderCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reader := &publicationJSONReader{ctx: ctx, reader: strings.NewReader(" ")}
	if _, err := io.ReadAll(reader); !errors.Is(err, context.Canceled) {
		t.Fatalf("read error=%v, want cancellation", err)
	}
}
