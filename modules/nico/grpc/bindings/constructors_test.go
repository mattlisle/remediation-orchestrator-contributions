// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings_test

import (
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/bindings"
	gen "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type constructorModule struct {
	catalog *bindings.Catalog
}

func (m *constructorModule) Attrs() scriptrt.StarDict { return m.catalog.Constructors() }

func TestMessageConstructors(t *testing.T) {
	runtime := newBindingsRuntime(t)
	tests := []struct {
		name   string
		script string
	}{
		{
			name: "protobuf defaults",
			script: `
request = nico.grpc.MachineSearchConfig()
result = (request.include_dpus == False and request.rack_id == None and request.instance_type_id == None)
`,
		},
		{
			name: "typed nested message",
			script: `
request = nico.grpc.MachineSearchConfig(include_dpus=True, rack_id=nico.grpc.RackId(id="rack-1"))
result = (request.include_dpus and request.rack_id.id == "rack-1" and type(request) == "nico.grpc.MachineSearchConfig")
`,
		},
		{
			name: "repeated messages",
			script: `
request = nico.grpc.MachinesByIdsRequest(machine_ids=[nico.grpc.MachineId(id="machine-1")])
result = (request.machine_ids[0].id == "machine-1")
`,
		},
		{
			name: "response model",
			script: `
response = nico.grpc.MachineList(machines=[nico.grpc.Machine(id=nico.grpc.MachineId(id="machine-1"))])
result = (response.machines[0].id.id == "machine-1")
`,
		},
		{
			name: "oneof selected",
			script: `
request = nico.grpc.FindBmcIpsRequest(mac_address="aa:bb:cc:dd:ee:ff")
result = (request.mac_address == "aa:bb:cc:dd:ee:ff" and request.serial == None)
`,
		},
		{
			name: "oneof explicit empty value",
			script: `
request = nico.grpc.FindBmcIpsRequest(mac_address="", serial=None)
result = (request.mac_address == "" and request.serial == None)
`,
		},
		{
			name: "oneof unset",
			script: `
request = nico.grpc.FindBmcIpsRequest()
result = (request.mac_address == None and request.serial == None)
`,
		},
		{
			name: "message-valued oneof",
			script: `
device = nico.grpc.DeviceId(machine_id=nico.grpc.MachineId(id="machine-1"))
result = (device.machine_id.id == "machine-1" and device.switch_id == None)
`,
		},
		{
			name: "optional empty string",
			script: `
request = nico.grpc.MachineSearchConfig(instance_type_id="")
result = (request.instance_type_id == "")
`,
		},
		{
			name: "optional false",
			script: `
request = nico.grpc.InstanceReleaseRequest(is_repair_tenant=False)
result = (request.is_repair_tenant == False and nico.grpc.InstanceReleaseRequest().is_repair_tenant == None)
`,
		},
		{
			name: "optional zero",
			script: `
request = nico.grpc.ReWrapSecretsRequest(batch_size=0)
result = (request.batch_size == 0 and nico.grpc.ReWrapSecretsRequest().batch_size == None)
`,
		},
		{
			name: "unsigned 64-bit integer",
			script: `
response = nico.grpc.ReWrapSecretsResponse(re_wrapped=18446744073709551615)
result = (response.re_wrapped == 18446744073709551615)
`,
		},
		{
			name: "enum",
			script: `
issue = nico.grpc.Issue(category="HARDWARE")
result = (issue.category == "HARDWARE")
`,
		},
		{
			name: "bytes",
			script: `
certificate = nico.grpc.TpmCaCert(ca_cert=b"certificate")
result = (certificate.ca_cert == b"certificate")
`,
		},
		{
			name: "empty protobuf message",
			script: `
result = (type(nico.grpc.Empty()) == "nico.grpc.Empty")
`,
		},
		{
			name: "map of nested messages",
			script: `
response = nico.grpc.MachineStateHistories(histories={"machine-1": nico.grpc.MachineStateHistoryRecords()})
result = (response.histories["machine-1"].records == [])
`,
		},
		{
			name: "timestamp",
			script: `
request = nico.grpc.MachineHealthHistoriesRequest(start_time=nico.grpc.Timestamp(seconds=1, nanos=123))
result = (request.start_time.seconds == 1 and request.start_time.nanos == 123)
`,
		},
		{
			name: "duration",
			script: `
duration = nico.grpc.Duration(seconds=1, nanos=123)
result = (duration.seconds == 1 and duration.nanos == 123)
`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session, err := runtime.LoadScript(&scriptrt.Script{Name: "messages.star", Contents: test.script})
			if err != nil {
				t.Fatalf("LoadScript() error = %v", err)
			}
			result, err := session.GetGlobal("result")
			if err != nil || result != starlark.True {
				t.Errorf("result = %v, %v; expected True", result, err)
			}
		})
	}
}

func TestMessageConstructorsRejectInvalidFields(t *testing.T) {
	runtime := newBindingsRuntime(t)
	tests := []struct {
		name    string
		script  string
		wantErr string
	}{
		{"unknown field", `nico.grpc.MachineSearchConfig(unknown=True)`, "unexpected keyword"},
		{"wrong scalar", `nico.grpc.MachineSearchConfig(include_dpus="yes")`, "expected protobuf bool"},
		{"wrong nested type", `nico.grpc.MachineSearchConfig(rack_id=nico.grpc.MachineId(id="machine-1"))`, "expected common.RackId"},
		{"nested dictionary", `nico.grpc.MachineSearchConfig(rack_id={"id":"rack-1"})`, "expected common.RackId"},
		{"wrong list item", `nico.grpc.MachinesByIdsRequest(machine_ids=[nico.grpc.RackId(id="rack-1")])`, "item 0: expected common.MachineId"},
		{"oneof conflict", `nico.grpc.FindBmcIpsRequest(mac_address="a", serial="b")`, "oneof"},
		{"oneof empty values conflict", `nico.grpc.FindBmcIpsRequest(mac_address="", serial="")`, "oneof"},
		{"message oneof conflict", `nico.grpc.DeviceId(machine_id=nico.grpc.MachineId(), switch_id=nico.grpc.SwitchId())`, "oneof"},
		{"duplicate field", `nico.grpc.FindBmcIpsRequest("a", mac_address="b")`, "multiple values"},
		{"negative unsigned integer", `nico.grpc.RouteTarget(asn=-1)`, "invalid value for uint32"},
		{"integer overflow", `nico.grpc.RouteTarget(asn=4294967296)`, "invalid value for uint32"},
		{"fractional integer", `nico.grpc.RouteTarget(asn=1.5)`, "expected protobuf uint32"},
		{"invalid timestamp", `nico.grpc.Timestamp(nanos=1000000000)`, "nanos out of range"},
		{"unknown enum", `nico.grpc.Issue(category="NOT_A_CATEGORY")`, "invalid value for enum"},
		{"immutable list", `nico.grpc.MachinesByIdsRequest().machine_ids.append(nico.grpc.MachineId())`, "frozen list"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := runtime.LoadScript(&scriptrt.Script{Name: "invalid-message.star", Contents: test.script})
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Errorf("LoadScript() error = %v; expected %q", err, test.wantErr)
			}
		})
	}
}

func TestMessageConstructorDocumentation(t *testing.T) {
	runtime := newBindingsRuntime(t)
	docs, err := scriptrt.GenerateModuleDocs(runtime, scriptrt.MarkdownDocGenerator())
	if err != nil {
		t.Fatalf("GenerateModuleDocs() error = %v", err)
	}
	for _, expected := range []string{"nico.grpc.MachineSearchConfig", "nico.grpc.RackId", "include_dpus", "All fields are optional", "oneof"} {
		if !strings.Contains(docs, expected) {
			t.Errorf("generated documentation is missing %q", expected)
		}
	}
	for _, test := range []struct {
		name     string
		expected []string
	}{
		{"nico.grpc.MachineSearchConfig", []string{"include_dpus (bool)", "rack_id (nico.grpc.RackId)", "(optional)", "nico.grpc.MachineSearchConfig"}},
	} {
		help, helpErr := starlark.Call(
			&starlark.Thread{Name: "help"}, scriptrt.MakeHelpBuiltin(runtime),
			starlark.Tuple{starlark.String(test.name)}, nil,
		)
		if helpErr != nil {
			t.Fatalf("help(%s) error = %v", test.name, helpErr)
		}
		for _, expected := range test.expected {
			if !strings.Contains(help.String(), expected) {
				t.Errorf("help(%s) is missing %q: %s", test.name, expected, help.String())
			}
		}
	}
	typeInfo, err := runtime.GetStarType("nico.grpc.MachineSearchConfig")
	if err != nil {
		t.Fatalf("GetStarType() error = %v", err)
	}
	field := typeInfo.Attrs()["rack_id"]
	if field == nil {
		t.Fatal("registered message metadata is missing rack_id")
	}
	if fieldType, fieldTypeErr := field.StarType(runtime); fieldTypeErr != nil || fieldType != "nico.grpc.RackId" {
		t.Errorf("rack_id type = %q, %v; expected nico.grpc.RackId", fieldType, fieldTypeErr)
	}
	constructor := runtime.StarModules()["nico"].Types["nico.grpc"].Attrs()["MachineSearchConfig"].(scriptrt.StarFn)
	params, err := constructor.Params(runtime)
	if err != nil {
		t.Fatalf("Params() error = %v", err)
	}
	if len(params) != len(typeInfo.Attrs()) {
		t.Errorf("constructor documents %d parameters, expected %d fields", len(params), len(typeInfo.Attrs()))
	}
	for _, param := range params {
		if param.Doc == "" || !param.Optional || param.Default != starlark.None {
			t.Errorf("constructor parameter lacks documentation or optional None default: %+v", param)
		}
	}
	returns, err := constructor.Returns(runtime)
	if err != nil {
		t.Fatalf("Returns() error = %v", err)
	}
	if len(returns) != 1 || returns[0].Type != "nico.grpc.MachineSearchConfig" || returns[0].Doc == "" {
		t.Errorf("constructor return metadata = %v; expected documented MachineSearchConfig", returns)
	}
}

func newBindingsRuntime(t *testing.T) *scriptrt.Runtime {
	t.Helper()
	catalog := bindings.NewCatalog(gen.MethodSpecs())
	module := &constructorModule{catalog: catalog}
	types := append([]scriptrt.StarType{scriptrt.MakeStarTypeWithName("NICo gRPC constructors.", module, "nico.grpc")}, catalog.StarTypes()...)
	return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", scriptrt.ModuleFunc(
		"Constructor test namespace.", func() scriptrt.StarDict {
			return scriptrt.StarDict{"grpc": scriptrt.MakeStarValue("", module)}
		}, types...,
	))))
}
