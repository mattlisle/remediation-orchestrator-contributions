// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/patterns"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const bmcDurablePackage = "maestro/modules/runbooks"

// Persisted envelopes must remain compatible in both directions so that
// an older binary can read new output on rollback.
func TestHostBMCPowerResultIdentity(t *testing.T) {
	t.Parallel()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("runbooks", scriptrt.ModuleFunc("", (&Module{}).ToStarDict, (&Module{}).StarTypes()...))))
	bindings := (&Module{}).ToStarDict()
	for _, tc := range []struct {
		name, binding, payload string
		result                 scriptrt.HasAttrs
		attrs                  map[string]starlark.Value
	}{
		{"GetPowerStateResult", "get_power_state", `{"State":"On"}`, &GetPowerStateResult{State: "On"}, map[string]starlark.Value{"state": starlark.String("On")}},
		{"GetPowerStateResult", "get_power_state", `{"State":""}`, &GetPowerStateResult{}, map[string]starlark.Value{"state": starlark.String("")}},
		{"SetPowerStateResult", "set_power_state", `{"StateSet":true}`, &SetPowerStateResult{StateSet: true}, map[string]starlark.Value{"state_set": starlark.Bool(true)}},
		{"SetPowerStateResult", "set_power_state", `{"StateSet":false}`, &SetPowerStateResult{}, map[string]starlark.Value{"state_set": starlark.Bool(false)}},
		{"VerifyBmcOfflineResult", "verify_bmc_offline", `{"Offline":true}`, &VerifyBmcOfflineResult{Offline: true}, map[string]starlark.Value{"offline": starlark.Bool(true)}},
		{"VerifyBmcOfflineResult", "verify_bmc_offline", `{"Offline":false}`, &VerifyBmcOfflineResult{}, map[string]starlark.Value{"offline": starlark.Bool(false)}},
		{"VerifyBmcOnlineResult", "verify_bmc_online", `{"Online":true}`, &VerifyBmcOnlineResult{Online: true}, map[string]starlark.Value{"online": starlark.Bool(true)}},
		{"VerifyBmcOnlineResult", "verify_bmc_online", `{"Online":false}`, &VerifyBmcOnlineResult{}, map[string]starlark.Value{"online": starlark.Bool(false)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := reflect.TypeOf(tc.result)
			if typ.Elem().PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" || typ.Elem().Name() != tc.name {
				t.Fatalf("type identity changed: %v", typ)
			}
			value := reflect.ValueOf(tc.result).Elem().Interface()
			pointerEnvelope := `{"type":"*` + bmcDurablePackage + `.` + tc.name + `","value":` + tc.payload + `}`
			valueEnvelope := `{"type":"` + bmcDurablePackage + `.` + tc.name + `","value":` + tc.payload + `}`
			t.Run("plain JSON", func(t *testing.T) {
				got, err := json.Marshal(tc.result)
				if err != nil || string(got) != tc.payload {
					t.Fatalf("plain JSON = %s, %v; want %s", got, err, tc.payload)
				}
			})
			for _, form := range []struct {
				name, envelope string
				value          any
			}{
				{"pointer", pointerEnvelope, tc.result},
				{"value", valueEnvelope, value},
				{"nil pointer", `{"type":"*` + bmcDurablePackage + `.` + tc.name + `","value":null}`, reflect.Zero(typ).Interface()},
				{"nested", `{"type":"map[string]interface {}","value":{"results":{"type":"[]interface {}","value":[` + pointerEnvelope + `,` + valueEnvelope + `]}}}`, map[string]any{"results": []any{tc.result, value}}},
			} {
				t.Run(form.name, func(t *testing.T) {
					t.Run("old reads new", func(t *testing.T) {
						got, err := json.Marshal(&scriptrt.DurableValue{Value: form.value})
						if err != nil || string(got) != form.envelope {
							t.Fatalf("durable output = %s, %v; want old envelope %s", got, err, form.envelope)
						}
					})
					t.Run("new reads old", func(t *testing.T) {
						var got scriptrt.DurableValue
						if err := json.Unmarshal([]byte(form.envelope), &got); err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(got.Value, form.value) {
							t.Fatalf("decoded (%T) %#v; want (%T) %#v", got.Value, got.Value, form.value, form.value)
						}
					})
				})
			}
			t.Run("messaging", func(t *testing.T) {
				stored := `{"headers":{"result":` + valueEnvelope + `},"content":{"result":` + pointerEnvelope + `}}`
				var revision messaging.Revision
				if err := json.Unmarshal([]byte(stored), &revision); err != nil {
					t.Fatal(err)
				}
				got, err := json.Marshal(&revision)
				if err != nil || string(got) != stored {
					t.Fatalf("revision = %s, %v; want %s", got, err, stored)
				}
			})
			t.Run("pattern metadata", func(t *testing.T) {
				stored := `[{"key":` + valueEnvelope + `,"value":` + pointerEnvelope + `}]`
				var metadata patterns.Metadata
				if err := json.Unmarshal([]byte(stored), &metadata); err != nil {
					t.Fatal(err)
				}
				if got := metadata.Value(value); !reflect.DeepEqual(got, tc.result) {
					t.Fatalf("metadata = %#v; want %#v", got, tc.result)
				}
				got, err := json.Marshal(&metadata)
				if err != nil || string(got) != stored {
					t.Fatalf("metadata = %s, %v; want %s", got, err, stored)
				}
			})
			t.Run("Starlark", func(t *testing.T) {
				name := "runbooks." + tc.name
				if _, err := rt.GetStarType(name); err != nil {
					t.Error(err)
				}
				star, err := scriptrt.MakeStarValue("", tc.result).ToStarValue(rt, "result")
				if err != nil {
					t.Fatal(err)
				}
				if star.Type() != name || star.String() != name {
					t.Errorf("type/string = %q/%q; want %q", star.Type(), star.String(), name)
				}
				attrs := star.(starlark.HasAttrs)
				if len(attrs.AttrNames()) != len(tc.attrs) {
					t.Fatalf("attributes = %v; want %v", attrs.AttrNames(), tc.attrs)
				}
				for name, want := range tc.attrs {
					got, attrErr := attrs.Attr(name)
					if attrErr != nil || !reflect.DeepEqual(got, want) {
						t.Errorf("attribute %s = %v, %v; want %v", name, got, attrErr, want)
					}
				}
				returns, err := bindings[tc.binding].(scriptrt.StarFn).Returns(rt)
				if err != nil {
					t.Fatal(err)
				}
				if len(returns) != 1 || returns[0].Type != name {
					t.Errorf("documented return = %+v; want %s", returns, name)
				}
			})
		})
	}
}

// Workflow results need stable type names and JSON payloads for replay.
func TestHostBMCPowerInternalIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, payload string
		result        any
	}{
		{"PollRebootResult", `{"Reachable":true,"RebootConfirmed":true}`, &PollRebootResult{Reachable: true, RebootConfirmed: true}},
		{"PollRebootResult", `{"Reachable":true,"RebootConfirmed":false}`, &PollRebootResult{Reachable: true}},
		{"PowerCycleNodeResult", `{"Success":true}`, &PowerCycleNodeResult{Success: true}},
		{"PowerResetNodeResult", `{"Success":true}`, &PowerResetNodeResult{Success: true}},
		{"BmcResetResult", `{}`, &BmcResetResult{}},
		{"bmcPasswordResetResult", `{}`, &bmcPasswordResetResult{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := reflect.TypeOf(tc.result).Elem()
			if typ.PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" || typ.Name() != tc.name {
				t.Errorf("type = %s.%s; want runbooks.%s", typ.PkgPath(), typ.Name(), tc.name)
			}
			got, err := json.Marshal(tc.result)
			if err != nil || string(got) != tc.payload {
				t.Fatalf("JSON = %s, %v; want %s", got, err, tc.payload)
			}
			for _, value := range []any{tc.result, reflect.New(typ).Interface(), reflect.Zero(reflect.PointerTo(typ)).Interface()} {
				encoded, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				decoded := reflect.New(reflect.PointerTo(typ))
				if err := json.Unmarshal(encoded, decoded.Interface()); err != nil || !reflect.DeepEqual(value, decoded.Elem().Interface()) {
					t.Fatalf("roundtrip %s: %v", encoded, err)
				}
			}
			for _, registered := range (&Module{}).StarTypes() {
				if registered.ReflectType() == typ {
					t.Errorf("internal type %s must not acquire a Starlark registration", tc.name)
				}
			}
		})
	}
}
