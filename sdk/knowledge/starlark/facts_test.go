// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package knowledgestar

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestFactCatalogValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(map[string]*knowledge.Fact)
		want   string
	}{
		{"valid", func(map[string]*knowledge.Fact) {}, ""},
		{"empty name", func(f map[string]*knowledge.Fact) { f[" "] = f["ready"] }, "name must not be empty"},
		{"nil fact", func(f map[string]*knowledge.Fact) { f["ready"] = nil }, "selector is required"},
		{"empty system", func(f map[string]*knowledge.Fact) { f["ready"].System = " " }, "system must not be empty"},
		{"property name", func(f map[string]*knowledge.Fact) { f["ready"].Properties[0].Type = " " }, "property name must not be empty"},
		{"observation ID", func(f map[string]*knowledge.Fact) { f["ready"].ID = 1 }, "observation identity"},
		{"tenant", func(f map[string]*knowledge.Fact) { f["ready"].TenantUUID = uuid.New() }, "observation identity"},
		{"system key", func(f map[string]*knowledge.Fact) { f["ready"].SystemKey = "node-001" }, "observation identity"},
		{"valid from", func(f map[string]*knowledge.Fact) { f["ready"].ValidFrom = time.Now() }, "observation identity"},
		{"valid to", func(f map[string]*knowledge.Fact) { now := time.Now(); f["ready"].ValidTo = &now }, "observation identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			facts := map[string]*knowledge.Fact{"ready": {
				System:     "inventory",
				Properties: []knowledge.Property{{Type: "state", Value: ""}},
			}}
			tc.change(facts)
			_, err := NewFactCatalog(facts)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewFactCatalog() error = %v, want containing %q", err, tc.want)
			}
		})
	}
}

func TestFactCatalogStarlark(t *testing.T) {
	for _, metadata := range []bool{false, true} {
		fact := &knowledge.Fact{
			System: "inventory",
			Properties: []knowledge.Property{
				{Type: "state", Value: "ready"},
				{Type: "state", Value: "available"},
			},
		}
		facts := map[string]*knowledge.Fact{"node_health": fact, "all_nodes": {System: "inventory"}}
		catalog, err := NewFactCatalog(facts)
		if err != nil {
			t.Fatal(err)
		}
		// Provider mutations after publication must not change the catalog.
		fact.System = "changed"
		fact.Properties[0].Value = "changed"
		delete(facts, "node_health")
		selected := false
		rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("inventory", scriptrt.ModuleFunc(
			"Provider selector test.",
			func() scriptrt.StarDict {
				return scriptrt.StarDict{
					"facts": scriptrt.MakeStarValue("Published selectors.", catalog),
					"select_fact": scriptrt.MakeStarFn("Select a provider fact.", []scriptrt.Param{{Name: "fact", Doc: "Selected selector."}}, nil,
						func(_ *starlark.Thread, value starlark.Value) error {
							name, recovered, selectErr := FactFromStarValue(value)
							if selectErr != nil {
								return selectErr
							}
							selected = name == "node_health" && recovered.System == "inventory" && len(recovered.Properties) == 2 && recovered.Properties[0].Value == "ready"
							return nil
						}, scriptrt.AllowDuringValidation()),
				}
			},
			StarTypes()...,
		))))
		var options []scriptrt.SessionOption
		if metadata {
			options = append(options, scriptrt.WithMetadataValidationSession())
		}
		_, err = rt.LoadScript(&scriptrt.Script{Name: "fact_selector.star", Contents: `
def check():
    fact = inventory.facts.node_health
    if (fact.system, fact.name) != ("inventory", "node_health"):
        fail("unexpected fact identity")
    if fact.properties != {"state": ["ready", "available"]}:
        fail("fixed property values were lost")
    fact.properties["state"][0] = "script mutation"
    inventory.select_fact(fact)
    if inventory.facts.all_nodes.properties != {}:
        fail("system-only selector gained implicit property filters")

check()
`}, options...)
		if err != nil {
			t.Fatalf("LoadScript(metadata=%v): %v", metadata, err)
		}
		if !selected {
			t.Fatalf("graph selector was not preserved (metadata=%v)", metadata)
		}
	}
}
