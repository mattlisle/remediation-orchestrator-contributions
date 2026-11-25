// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package messaging

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	ElementAttachment = "attachment"
	ElementComment    = "comment"
	ElementMessage    = "message"
	ElementStatus     = "status"
	ElementAssignment = "assignment"
	ElementMention    = "mention"
	ElementField      = "field"
	ElementLink       = "link"
	ElementTags       = "tags"
	ElementMetadata   = "metadata"
)

const (
	FormatText      = "text/plain"
	FormatHTML      = "text/html"
	FormatJSON      = "application/json"
	FormatToken     = "text/x-token"
	FormatTokenList = "text/x-token-list"
	FormatTime      = "application/x-time"
	FormatNumber    = "text/x-number"
	FormatBoolean   = "text/x-boolean"
	FormatEmail     = "text/x-email"
	FormatEmailList = "text/x-email-list"
	FormatURL       = "text/uri-list"
	FormatFile      = "application/vnd.maestro.fileref+json"
)

type Module struct{}

func New() *Module {
	return &Module{}
}

func (m *Module) Doc() string {
	return "messaging module"
}

// starValueOpts converts a value to content options using the standard type-switch.
// A string maps to text/plain, a []string to text/x-token-list, a number to text/x-number,
// a map[string]any to explicit multi-format content, and anything else to application/json.
func starValueOpts(value any) []Option {
	switch v := value.(type) {
	case string:
		return []Option{SetContent(FormatText, v)}
	case []string:
		return []Option{SetContent(FormatTokenList, v)}
	case int, int8, int16, int32, int64, float32, float64:
		return []Option{SetContent(FormatNumber, v)}
	case map[string]any:
		var opts []Option
		for f, val := range wfutil.Iterate(v) {
			opts = append(opts, SetContent(f, val))
		}
		return opts
	default:
		return []Option{SetContent(FormatJSON, v)}
	}
}

// elementFn builds a Starlark function for a fixed element type with signature (value, headers={}).
func elementFn(doc string, fn func(...Option) *Revision) scriptrt.StarValue {
	return scriptrt.MakeStarFn(doc,
		[]scriptrt.Param{
			{Name: "value", Doc: "The element value. A string becomes text/plain; a list of strings becomes text/x-token-list; a dict of content-type to value sets multiple representations."},
			{Name: "headers", Doc: "A dict of additional header values for the revision.", Optional: true, Default: map[string]any{}},
		},
		[]scriptrt.Return{
			{Name: "revision", Doc: "A revision describing what part and how the message is changed."},
		},
		func(t *starlark.Thread, value any, headers map[string]any) (*Revision, error) {
			opts := starValueOpts(value)
			for k, v := range wfutil.Iterate(headers) {
				opts = append(opts, SetHeader(k, v))
			}
			return fn(opts...), nil
		})
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"field": scriptrt.MakeStarFn("Create a field revision.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the field."},
				{Name: "value", Doc: `The field value. You may specify multiple content representations by providing a dict of content-type to value, e.g.,

				messaging.field("fieldname", { "text/html": "<span>this is html</span>" })
				`},
				{Name: "headers", Doc: "A dict of header values for the revision.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "revision", Doc: "A revision describing what part and how the message is changed."},
			},
			func(t *starlark.Thread, name string, value any, headers map[string]any) (*Revision, error) {
				opts := starValueOpts(value)
				for k, v := range wfutil.Iterate(headers) {
					opts = append(opts, SetHeader(k, v))
				}
				return Field(name, opts...), nil
			}),
		"metadata": scriptrt.MakeStarFn("Create a metadata revision.",
			[]scriptrt.Param{
				{Name: "name", Doc: "The metadata key."},
				{Name: "value", Doc: "The metadata value. You may specify multiple content representations by providing a dict of content-type to value."},
				{Name: "headers", Doc: "A dict of header values for the revision.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "revision", Doc: "A revision describing what part and how the message is changed."},
			},
			func(t *starlark.Thread, name string, value any, headers map[string]any) (*Revision, error) {
				opts := starValueOpts(value)
				for k, v := range wfutil.Iterate(headers) {
					opts = append(opts, SetHeader(k, v))
				}
				return Metadata(name, opts...), nil
			}),
		"message":    elementFn("Create a message body revision.", Message),
		"comment":    elementFn("Create a comment revision.", Comment),
		"attachment": elementFn("Create an attachment revision.", Attachment),
		"link":       elementFn("Create a link revision.", Link),
		"mention":    elementFn("Create a mention revision.", Mention),
		"status":     elementFn("Create a status revision.", Status),
		"assignment": elementFn("Create an assignment revision.", Assignment),
		"tags":       elementFn("Create a tags revision.", Tags),
		"revision": scriptrt.MakeStarFn("Create a messaging revision.",
			[]scriptrt.Param{
				{Name: "headers", Doc: "A dict of header values (metadata) for the revision.", Optional: true, Default: map[string]any{}},
				{Name: "content", Doc: "A dict of content-type to value body representations.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "revision", Doc: "A revision describing what part and how the message is changed."},
			},
			func(t *starlark.Thread, headers, content map[string]any) (*Revision, error) {
				var opts []Option
				for k, v := range wfutil.Iterate(headers) {
					if k == HeaderElement {
						if s, ok := v.(string); ok {
							element, params := ParseElement(s)
							opts = append(opts, SetHeader(HeaderElement, element))
							for pk, pv := range wfutil.Iterate(params) {
								opts = append(opts, SetHeaderParam(HeaderElement, pk, pv))
							}
							continue
						}
					}
					opts = append(opts, SetHeader(k, v))
				}
				for ct, v := range wfutil.Iterate(content) {
					opts = append(opts, SetContent(ct, v))
				}
				rev := NewRevision(opts...)
				if rev.Element() == "" {
					rev.headers[HeaderElement] = headerEntry{value: ElementMessage}
				}
				return rev, nil
			}),
		"format":   scriptrt.MakeStarValue("MIME content-type constants for use in revision content.", &formatConstants{}),
		"elements": scriptrt.MakeStarValue("Element type constants for use in revision headers.", &elementConstants{}),
	}
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A message revision.", &Revision{}),
		scriptrt.MakeStarType("MIME content-type constants.", &formatConstants{}),
		scriptrt.MakeStarType("Element type constants.", &elementConstants{}),
		scriptrt.MakeStarType("A comment author — display name and email address. Carried as the \"author\" header on comment revisions.", &Author{}),
	}
}

// formatConstants exposes MIME content-type constants to Starlark.
type formatConstants struct{}

func (f *formatConstants) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"TEXT":       scriptrt.MakeStarValue("text/plain", FormatText),
		"HTML":       scriptrt.MakeStarValue("text/html", FormatHTML),
		"JSON":       scriptrt.MakeStarValue("application/json", FormatJSON),
		"URL":        scriptrt.MakeStarValue("text/uri-list", FormatURL),
		"FILE":       scriptrt.MakeStarValue("application/vnd.maestro.fileref+json", FormatFile),
		"EMAIL":      scriptrt.MakeStarValue("text/x-email", FormatEmail),
		"TOKEN":      scriptrt.MakeStarValue("text/x-token", FormatToken),
		"TOKEN_LIST": scriptrt.MakeStarValue("text/x-token-list", FormatTokenList),
		"BOOLEAN":    scriptrt.MakeStarValue("text/x-boolean", FormatBoolean),
		"NUMBER":     scriptrt.MakeStarValue("text/x-number", FormatNumber),
	}
}

// elementConstants exposes element type constants to Starlark.
type elementConstants struct{}

func (e *elementConstants) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"FIELD":      scriptrt.MakeStarValue("field element", ElementField),
		"COMMENT":    scriptrt.MakeStarValue("comment element", ElementComment),
		"ATTACHMENT": scriptrt.MakeStarValue("attachment element", ElementAttachment),
		"STATUS":     scriptrt.MakeStarValue("status element", ElementStatus),
		"ASSIGNMENT": scriptrt.MakeStarValue("assignment element", ElementAssignment),
		"MENTION":    scriptrt.MakeStarValue("mention element", ElementMention),
		"MESSAGE":    scriptrt.MakeStarValue("message element", ElementMessage),
		"LINK":       scriptrt.MakeStarValue("link element", ElementLink),
		"TAGS":       scriptrt.MakeStarValue("tags element", ElementTags),
		"METADATA":   scriptrt.MakeStarValue("metadata element", ElementMetadata),
	}
}
