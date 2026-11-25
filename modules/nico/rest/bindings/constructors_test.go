// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest/bindings"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type constructorModule struct {
	catalog *bindings.Catalog
}

func (m *constructorModule) Attrs() scriptrt.StarDict { return m.catalog.Constructors() }

func TestConstructorsPreserveTypesAndNulls(t *testing.T) {
	rt := newBindingsRuntime(t)
	repl := scriptrt.NewREPLSession(rt, nil)
	_, _, err := repl.Execute(`machine = nico.rest.Machine(id="machine-1", labels={"rack": "rack-1"})
request = nico.rest.UpdateMachineRequest(machineId=machine.id, body=nico.rest.MachineUpdateRequest(maintenanceMessage=None, labels=machine.labels))`)
	if err != nil {
		t.Fatal(err)
	}
	value, _, err := repl.Execute(`request`)
	if err != nil {
		t.Fatal(err)
	}
	converted, err := scriptrt.FromStarValue(value)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(converted)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"maintenanceMessage":null`) || strings.Contains(string(data), `"setMaintenanceMode"`) {
		t.Fatalf("JSON loses omitted/null distinction: %s", data)
	}
	value, _, err = repl.Execute(`request.body.maintenanceMessage == None and machine.labels["rack"] == "rack-1"`)
	if err != nil || value != starlark.True {
		t.Fatalf("typed nested attributes = %v, %v", value, err)
	}
}

func TestPaginationRequestFieldsAndOmission(t *testing.T) {
	runtime := newBindingsRuntime(t)
	repl := scriptrt.NewREPLSession(runtime, nil)

	for _, tc := range []struct {
		name, constructor, wantJSON string
	}{
		{
			name:        "omitted fields",
			constructor: `nico.rest.GetAllMachineRequest()`,
			wantJSON:    `{}`,
		},
		{
			name:        "native names and values",
			constructor: `nico.rest.GetAllMachineRequest(pageNumber=3, pageSize=20, orderBy="ID_DESC")`,
			wantJSON:    `{"orderBy":"ID_DESC","pageNumber":3,"pageSize":20}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, _, err := repl.Execute(tc.constructor)
			if err != nil {
				t.Fatal(err)
			}
			request, err := scriptrt.FromStarValue(value)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			if string(encoded) != tc.wantJSON {
				t.Errorf("request=%s, want %s", encoded, tc.wantJSON)
			}
		})
	}
}

func TestConstructorsValidateOneOfAlternatives(t *testing.T) {
	runtime := newBindingsRuntime(t)
	const requiredFields = `issuer="https://issuer.example.test", defaultAudience="test", tokenTtlSeconds=3600`

	for _, tc := range []struct {
		name, arguments string
		wantError       bool
	}{
		{name: "rotation omitted", arguments: requiredFields},
		{name: "rotation disabled", arguments: requiredFields + `, rotateKey=False`},
		{name: "rotation enabled", arguments: requiredFields + `, rotateKey=True, signingKeyOverlapSeconds=3600`},
		{name: "missing rotation overlap", arguments: requiredFields + `, rotateKey=True`, wantError: true},
		{name: "invalid rotation overlap", arguments: requiredFields + `, rotateKey=True, signingKeyOverlapSeconds=0`, wantError: true},
		{name: "invalid rotation type", arguments: requiredFields + `, rotateKey="false"`, wantError: true},
		{name: "missing required field", arguments: `issuer="https://issuer.example.test", tokenTtlSeconds=3600, rotateKey=False`, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := "nico.rest.TenantIdentityConfigCreateOrUpdateRequest(" + tc.arguments + ")"
			_, _, err := scriptrt.NewREPLSession(runtime, nil).Execute(script)
			if tc.wantError {
				if err == nil {
					t.Fatal("constructor accepted an invalid request")
				}
				return
			}
			if err != nil {
				t.Fatalf("constructor rejected a valid alternative: %v", err)
			}
		})
	}
}

func TestConstructorsRejectInvalidFields(t *testing.T) {
	runtime := newBindingsRuntime(t)
	for _, tc := range []struct{ script, want string }{
		{`nico.rest.GetAllMachineRequest(pageNumber=0)`, "outside the allowed range"},
		{`nico.rest.GetAllMachineRequest(pageNumber=21474837)`, "outside the allowed range"},
		{`nico.rest.GetAllMachineRequest(pageSize=0)`, "outside the allowed range"},
		{`nico.rest.GetAllMachineRequest(pageSize=101)`, "outside the allowed range"},
		{`nico.rest.GetAllMachineRequest(orderBy="INVALID")`, "expected one of"},
		{`nico.rest.GetMachineRequest()`, "missing argument"},
		{`nico.rest.GetAllMachineRequest(unknown=True)`, "unexpected keyword"},
		{`nico.rest.GetAllMachineRequest(includeMetadata="true")`, "expected a bool"},
	} {
		t.Run(tc.script, func(t *testing.T) {
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "constructor.star", Contents: tc.script})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("constructor error = %v, want %q", err, tc.want)
			}
		})
	}
}

func newBindingsRuntime(t *testing.T) *scriptrt.Runtime {
	t.Helper()
	catalog, err := bindings.NewCatalog()
	if err != nil {
		t.Fatal(err)
	}
	module := &constructorModule{catalog: catalog}
	types := append([]scriptrt.StarType{scriptrt.MakeStarTypeWithName("NICo REST constructors.", module, "nico.rest")}, catalog.StarTypes()...)
	return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", scriptrt.ModuleFunc(
		"Constructor test namespace.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"rest": scriptrt.MakeStarValue("", module)}
		}, types...,
	))))
}
