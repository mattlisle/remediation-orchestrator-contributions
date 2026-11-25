// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package causalgraph

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/llm"
)

func TestCharacterizeModuleConfigDefaults(t *testing.T) {
	if defaultLLMCapability != "standard" || defaultCallPathDepth != 3 || defaultRoleCacheMinHits != 3 {
		t.Fatalf("defaults = %q/%d/%d, want standard/3/3", defaultLLMCapability, defaultCallPathDepth, defaultRoleCacheMinHits)
	}

	cases := []struct {
		name string
		in   ModuleConfig
		want ModuleConfig
	}{
		{
			name: "unset keys resolve to the package defaults",
			want: ModuleConfig{LLMCapability: "standard", CallPathDepth: 3, RoleCacheMinHits: 3},
		},
		{
			name: "empty and non-positive values normalize rather than error",
			in:   ModuleConfig{LLMCapability: "", CallPathDepth: -4, RoleCacheMinHits: 0},
			want: ModuleConfig{LLMCapability: "standard", CallPathDepth: 3, RoleCacheMinHits: 3},
		},
		{
			name: "configured values are preserved",
			in:   ModuleConfig{LLMCapability: "advanced", CallPathDepth: 5, RoleCacheMinHits: 9},
			want: ModuleConfig{LLMCapability: "advanced", CallPathDepth: 5, RoleCacheMinHits: 9},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// ModuleConfig contains pruning slices, so its defaults need a deep
			// comparison even when this case only populates scalar fields.
			if got := tc.in.WithDefaults(); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("WithDefaults() = %+v, want %+v", got, tc.want)
			}
			if err := tc.in.Validate(); err != nil {
				t.Errorf("Validate() = %v, want nil", err)
			}
			if err := tc.in.WithDefaults().Validate(); err != nil {
				t.Errorf("WithDefaults().Validate() = %v, want nil", err)
			}
		})
	}
}

func TestCharacterizeHostFacingSurface(t *testing.T) {
	module := &Module{}
	if got := module.Doc(); got != "Build semantic causal graphs for workflow runs." {
		t.Errorf("Doc() = %q", got)
	}
	if got := module.ToStarDict(); len(got) != 0 {
		t.Errorf("ToStarDict() = %v, want no Starlark bindings", got)
	}

	if _, err := NewModule(ModuleConfig{}, nil, nil, nil); err == nil || err.Error() != "llm module is not configured" {
		t.Errorf("NewModule(nil llm) error = %v, want the llm module error", err)
	}
}

func TestCharacterizeNilAndEmptyPaths(t *testing.T) {
	ctx := t.Context()

	t.Run("nil builder", func(t *testing.T) {
		_, err := (*Builder)(nil).Build(ctx, 1)
		assertErrorString(t, err, "causal graph store is not configured")
	})

	t.Run("nil classifier", func(t *testing.T) {
		_, err := newBuilder(nil, nil).buildFromEventsWithRoleCache(ctx, characterizationEvents(), map[roleIdentity]string{}, false)
		assertErrorString(t, err, "causal graph classifier is not configured")
	})

	t.Run("nil store with no supplied role cache", func(t *testing.T) {
		classifier := newTestClassifier(func(context.Context, llm.ChatArgs) (*llm.ChatResult, error) {
			t.Fatal("the model must not be reached before the role cache loads")
			return nil, nil
		})
		_, err := newBuilder(nil, classifier).buildFromEventsWithRoleCache(ctx, characterizationEvents(), nil, false)
		assertErrorString(t, err, "causal graph store is not configured")
	})

	t.Run("no llm and uncached targets", func(t *testing.T) {
		_, err := newClassifier(nil, "standard").classifyTargets(ctx, []*CallTreeNode{
			{FunctionName: "beta_check", CallSeqID: 1},
		}, nil)
		assertErrorString(t, err, "llm not configured and 1 uncached targets remain")
	})

	t.Run("empty event list", func(t *testing.T) {
		graph, err := newBuilder(nil, nil).buildFromEventsWithRoleCache(ctx, nil, map[roleIdentity]string{}, false)
		if err != nil {
			t.Fatalf("buildFromEventsWithRoleCache(no events) returned error: %v", err)
		}
		if len(graph.Nodes) != 0 || len(graph.Edges) != 0 {
			t.Errorf("graph = %+v, want empty", graph)
		}
	})

	t.Run("empty target slice", func(t *testing.T) {
		nodes, err := newClassifier(nil, "standard").classifyTargets(ctx, nil, nil)
		if err != nil || nodes != nil {
			t.Errorf("classifyTargets(no targets) = %+v, %v, want nil, nil", nodes, err)
		}
	})
}

func TestCharacterizeClassificationErrorStrings(t *testing.T) {
	targets := []*CallTreeNode{
		{FunctionName: "beta_check", CallSeqID: 1},
		{FunctionName: "gamma_repair", CallSeqID: 2},
	}

	t.Run("response validation", func(t *testing.T) {
		cases := []struct {
			name       string
			err        error
			wantExact  string
			wantPrefix string
		}{
			{
				name:      "invalid role",
				err:       errFrom(parseClassifyResponse(`{"calls":[{"seq":7,"role":"NOPE"}]}`)),
				wantExact: `llm classification response seq 7 has invalid role "NOPE"`,
			},
			{
				name:       "malformed json",
				err:        errFrom(parseClassifyResponse(`{"calls":[`)),
				wantPrefix: "failed to parse response: ",
			},
			{
				name:      "unexpected seq",
				err:       errFrom(indexClassifyResponse([]classifyItem{{Seq: 1}, {Seq: 2}, {Seq: 9}}, targets)),
				wantExact: "llm classification response included unexpected seq 9",
			},
			{
				name:      "duplicate seq",
				err:       errFrom(indexClassifyResponse([]classifyItem{{Seq: 1}, {Seq: 1}}, targets)),
				wantExact: "llm classification response included duplicate seq 1",
			},
			{
				name:      "missing seq",
				err:       errFrom(indexClassifyResponse([]classifyItem{{Seq: 1}}, targets)),
				wantExact: "llm classification response missing seq 2",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if tc.err == nil {
					t.Fatal("expected an error")
				}
				if tc.wantExact != "" {
					assertErrorString(t, tc.err, tc.wantExact)
					return
				}
				if !strings.HasPrefix(tc.err.Error(), tc.wantPrefix) {
					t.Fatalf("error = %q, want prefix %q", tc.err, tc.wantPrefix)
				}
			})
		}
	})

	t.Run("transport failure is wrapped without a repair attempt", func(t *testing.T) {
		calls := 0
		classifier := newTestClassifier(func(context.Context, llm.ChatArgs) (*llm.ChatResult, error) {
			calls++
			return nil, errors.New("chat transport failed")
		})
		_, err := classifier.classifyTargets(t.Context(), targets[:1], nil)
		assertErrorString(t, err, "llm classification call: chat transport failed")
		if calls != 1 {
			t.Errorf("model was called %d times, want 1; a transport failure must not be repaired", calls)
		}
	})

	t.Run("repair fires once and reports the repair transport failure", func(t *testing.T) {
		calls := 0
		classifier := newTestClassifier(func(context.Context, llm.ChatArgs) (*llm.ChatResult, error) {
			calls++
			if calls == 1 {
				return &llm.ChatResult{Response: `{"calls":[`}, nil
			}
			return nil, errors.New("repair transport failed")
		})
		_, err := classifier.classifyTargets(t.Context(), targets[:1], nil)
		if err == nil {
			t.Fatal("expected an error")
		}
		const prefix = `llm classification repair call after parse/validation error "failed to parse response: `
		if !strings.HasPrefix(err.Error(), prefix) || !strings.HasSuffix(err.Error(), `": repair transport failed`) {
			t.Fatalf("error = %q, want the compound repair-call message", err)
		}
		if calls != 2 {
			t.Errorf("model was called %d times, want exactly one repair attempt", calls)
		}
	})

	t.Run("repair fires once and reports both parse failures", func(t *testing.T) {
		calls := 0
		classifier := newTestClassifier(func(context.Context, llm.ChatArgs) (*llm.ChatResult, error) {
			calls++
			return &llm.ChatResult{Response: `{"calls":[`}, nil
		})
		_, err := classifier.classifyTargets(t.Context(), targets[:1], nil)
		if err == nil {
			t.Fatal("expected an error")
		}
		if !strings.HasPrefix(err.Error(), "parse llm classification response: failed to parse response: ") ||
			!strings.Contains(err.Error(), "; repair retry failed: failed to parse response: ") {
			t.Fatalf("error = %q, want the compound parse-and-repair message", err)
		}
		if calls != 2 {
			t.Errorf("model was called %d times, want exactly one repair attempt", calls)
		}
	})
}

func assertErrorString(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want %q", want)
	}
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
}

func errFrom[T any](_ T, err error) error { return err }
