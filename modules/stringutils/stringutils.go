// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package stringutils

import (
	"encoding/base64"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func NewModule() *stringUtilsModule {
	return &stringUtilsModule{}
}

type stringUtilsModule struct{}

func (em *stringUtilsModule) Doc() string {
	return "This module provides utilities for string manipulation."
}

func (em *stringUtilsModule) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"to_title": scriptrt.MakeStarFn(
			"Convert a string to title case.",
			[]scriptrt.Param{
				{Name: "param", Doc: "The string to convert."},
				{Name: "lang", Doc: "The language to use for the conversion.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The converted string."},
			},
			func(t *starlark.Thread, param string, langCode string) (string, error) {
				langTag := parseLanguage(langCode)
				caser := cases.Title(langTag)
				titleCased := caser.String(param)

				return titleCased, nil
			},
		),
		"to_lower": scriptrt.MakeStarFn(
			"Convert a string to lower case.",
			[]scriptrt.Param{
				{Name: "param", Doc: "The string to convert."},
				{Name: "lang", Doc: "The language to use for the conversion.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The converted string."},
			},
			func(t *starlark.Thread, param string, langCode string) (string, error) {
				langTag := parseLanguage(langCode)
				caser := cases.Lower(langTag)
				lowerCased := caser.String(param)

				return lowerCased, nil
			},
		),
		"url_encode": scriptrt.MakeStarFn(
			"URL-encode a string.",
			[]scriptrt.Param{
				{Name: "param", Doc: "The string to encode."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The encoded string."},
			},
			func(t *starlark.Thread, input string) (string, error) {
				return url.PathEscape(input), nil
			},
		),
		"base64_encode": scriptrt.MakeStarFn(
			"Base64-encode a string.",
			[]scriptrt.Param{
				{Name: "param", Doc: "The string to encode."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The encoded string."},
			},
			func(t *starlark.Thread, input string) (string, error) {
				return base64.StdEncoding.EncodeToString([]byte(input)), nil
			},
		),
		"base64_decode": scriptrt.MakeStarFn(
			"Base64-decode a string.",
			[]scriptrt.Param{
				{Name: "param", Doc: "The string to decode."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The decoded string."},
			},
			func(t *starlark.Thread, input string) (string, error) {
				decoded, err := base64.StdEncoding.DecodeString(input)
				if err != nil {
					return "", fmt.Errorf("failed to decode base64: %w", err)
				}
				return string(decoded), nil
			},
		),
		"regex_match": scriptrt.MakeStarFn(
			"Check if a string matches a regex pattern.",
			[]scriptrt.Param{
				{Name: "pattern", Doc: "The regex pattern to match."},
				{Name: "input", Doc: "The string to match."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "True if the string matches the pattern, false otherwise."},
			},
			func(t *starlark.Thread, pattern string, input string) (bool, error) {
				re, err := regexp.Compile(pattern)
				if err != nil {
					return false, fmt.Errorf("failed to compile regex: %w", err)
				}
				return re.MatchString(input), nil
			},
		),
	}
}

func formatArg(arg starlark.Value) interface{} {
	switch v := arg.(type) {
	case starlark.Tuple:
		return stringifyTuple(v)
	case starlark.String:
		return v.GoString()
	default:
		return v
	}
}

func stringifyTuple(tuple starlark.Tuple) string {
	var elements []string
	for _, elem := range tuple {
		switch v := elem.(type) {
		case starlark.Tuple:
			elements = append(elements, stringifyTuple(v))
		case starlark.String:
			elements = append(elements, string(v))
		default:
			elements = append(elements, fmt.Sprint(v))
		}
	}
	return fmt.Sprintf("(%s)", strings.Join(elements, ", "))
}

func parseLanguage(langCode string) language.Tag {
	if langCode == "" {
		return language.English
	}

	parsedLangTag, err := language.Parse(langCode)
	if err != nil {
		return language.English
	}
	return parsedLangTag
}
