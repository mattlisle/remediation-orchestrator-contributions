// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"reflect"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Registered by the task-run registrar but not site-routed.
var taskRunValueConstructors = map[string]struct{}{
	"firmware_operation":      {},
	"phase_policy_percentage": {},
	"phase_policy_count":      {},
	"phase_policy_equal":      {},
	"failure_count_gate":      {},
	"failure_rate_gate":       {},
}

// siteRoutedBindings derives the family from registration, not from which
// functions declare site_id: a binding that forgot site_id must still appear.
func siteRoutedBindings(t *testing.T) map[string]struct{} {
	t.Helper()

	module := &Module{}
	dict := scriptrt.StarDict{}
	module.addRackBindings(dict)
	module.addTrayBindings(dict)
	module.addTaskRunBindings(dict)

	bindings := make(map[string]struct{}, len(dict.Functions()))
	for name := range dict.Functions() {
		if _, isConstructor := taskRunValueConstructors[name]; isConstructor {
			continue
		}
		bindings[name] = struct{}{}
	}
	return bindings
}

func assertSiteRoutedBindingSet[V any](t *testing.T, bindings map[string]V) {
	t.Helper()
	keys := make(map[string]struct{}, len(bindings))
	for name := range bindings {
		keys[name] = struct{}{}
	}
	if want := siteRoutedBindings(t); !reflect.DeepEqual(keys, want) {
		t.Fatalf("binding keys = %#v, want %#v", keys, want)
	}
}

// A bare Module has nil activity functions, so a binding missing its guard
// panics instead of returning the site_id error.
func TestEmptySiteIDBindingsRejectBeforeActivityStart(t *testing.T) {
	bindings := map[string]string{
		"list_racks":            "def main():\n    return nico.list_racks(\"dh1\", \"\")\n",
		"get_rack":              "def main():\n    return nico.get_rack(\"dh1\", \"rack-1\", \"\")\n",
		"validate_racks":        "def main():\n    return nico.validate_racks(\"dh1\", \"\")\n",
		"validate_rack":         "def main():\n    return nico.validate_rack(\"dh1\", \"rack-1\", \"\")\n",
		"firmware_update_rack":  "def main():\n    return nico.firmware_update_rack(\"dh1\", \"rack-1\", \"\")\n",
		"firmware_update_racks": "def main():\n    return nico.firmware_update_racks(\"dh1\", [], \"\")\n",
		"power_cycle_rack":      "def main():\n    return nico.power_cycle_rack(\"dh1\", \"rack-1\", \"\")\n",
		"power_cycle_racks":     "def main():\n    return nico.power_cycle_racks(\"dh1\", [], \"\")\n",
		"list_rack_tasks":       "def main():\n    return nico.list_rack_tasks(\"dh1\", \"rack-1\", \"\")\n",
		"get_task":              "def main():\n    return nico.get_task(\"dh1\", \"task-1\", \"\")\n",
		"wait_for_task":         "def main():\n    return nico.wait_for_task(\"dh1\", \"task-1\", \"\")\n",
		"wait_for_tasks":        "def main():\n    return nico.wait_for_tasks(\"dh1\", [\"task-1\"], \"\")\n",
		"list_trays":            "def main():\n    return nico.list_trays(\"dh1\", \"\")\n",
		"get_tray":              "def main():\n    return nico.get_tray(\"dh1\", \"tray-1\", \"\")\n",
		"validate_trays":        "def main():\n    return nico.validate_trays(\"dh1\", \"\")\n",
		"validate_tray":         "def main():\n    return nico.validate_tray(\"dh1\", \"tray-1\", \"\")\n",
		"firmware_update_tray":  "def main():\n    return nico.firmware_update_tray(\"dh1\", \"tray-1\", \"\")\n",
		"firmware_update_trays": "def main():\n    return nico.firmware_update_trays(\"dh1\", \"\")\n",
		"power_cycle_tray":      "def main():\n    return nico.power_cycle_tray(\"dh1\", \"tray-1\", \"\")\n",
		"power_cycle_trays":     "def main():\n    return nico.power_cycle_trays(\"dh1\", \"\")\n",
		"list_task_runs":        "def main():\n    return nico.list_task_runs(\"dh1\", \"\")\n",
		"get_task_run":          "def main():\n    return nico.get_task_run(\"dh1\", \"run-1\", \"\")\n",
		"create_task_run":       "def main():\n    return nico.create_task_run(\"dh1\", \"run\", \"\", None, 1)\n",
		"pause_task_run":        "def main():\n    return nico.pause_task_run(\"dh1\", \"run-1\", \"\")\n",
		"resume_task_run":       "def main():\n    return nico.resume_task_run(\"dh1\", \"run-1\", \"\")\n",
		"advance_task_run":      "def main():\n    return nico.advance_task_run(\"dh1\", \"run-1\", \"\")\n",
		"cancel_task_run":       "def main():\n    return nico.cancel_task_run(\"dh1\", \"run-1\", \"\")\n",
		"wait_for_task_run":     "def main():\n    return nico.wait_for_task_run(\"dh1\", \"run-1\", \"\")\n",
		"list_task_run_targets": "def main():\n    return nico.list_task_run_targets(\"dh1\", \"run-1\", \"\")\n",
	}
	assertSiteRoutedBindingSet(t, bindings)

	for name, script := range bindings {
		t.Run(name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()

			_, err := executeRackBinding(t, env, &Module{}, script)
			if err == nil || !strings.Contains(err.Error(), "site_id is required") {
				t.Fatalf("error = %v, want site_id rejection", err)
			}
		})
	}
}

func TestSiteRoutedBindingSignaturesLeadWithDataHallAndKeepNativeReturns(t *testing.T) {
	module := &Module{}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico", module)))
	functions := module.ToStarDict().Functions()
	wantParams := map[string][]string{
		"list_racks":            {"data_hall", "site_id", "include_components", "name", "manufacturer", "page_number", "page_size"},
		"get_rack":              {"data_hall", "rack_id", "site_id", "include_components"},
		"validate_racks":        {"data_hall", "site_id", "name", "manufacturer"},
		"validate_rack":         {"data_hall", "rack_id", "site_id"},
		"list_trays":            {"data_hall", "site_id", "rack_id", "rack_name", "type", "component_ids", "ids", "slot_id", "page_number", "page_size"},
		"get_tray":              {"data_hall", "tray_id", "site_id"},
		"validate_trays":        {"data_hall", "site_id", "rack_id", "rack_name", "name", "manufacturer", "type", "component_ids", "slot_id"},
		"validate_tray":         {"data_hall", "tray_id", "site_id"},
		"list_rack_tasks":       {"data_hall", "rack_id", "site_id", "active_only", "include_report", "page_number", "page_size"},
		"get_task":              {"data_hall", "task_id", "site_id"},
		"wait_for_task":         {"data_hall", "task_id", "site_id", "timeout", "poll_interval"},
		"wait_for_tasks":        {"data_hall", "task_ids", "site_id", "timeout", "poll_interval"},
		"firmware_update_rack":  {"data_hall", "rack_id", "site_id", "version", "targets", "rule_id", "override_version_check", "override_readiness_check"},
		"firmware_update_racks": {"data_hall", "rack_names", "site_id", "version", "rule_id", "override_version_check", "override_readiness_check"},
		"power_cycle_rack":      {"data_hall", "rack_id", "site_id", "state", "rule_id", "override_readiness_check"},
		"power_cycle_racks":     {"data_hall", "rack_names", "site_id", "state", "rule_id", "override_readiness_check"},
		"firmware_update_tray":  {"data_hall", "tray_id", "site_id", "version", "targets", "authentication_data", "rule_id", "override_version_check", "override_readiness_check"},
		"firmware_update_trays": {"data_hall", "site_id", "rack_id", "rack_name", "type", "component_ids", "ids", "slot_id", "version", "targets", "authentication_data", "rule_id", "override_version_check", "override_readiness_check"},
		"power_cycle_tray":      {"data_hall", "tray_id", "site_id", "state", "rule_id", "override_readiness_check"},
		"power_cycle_trays":     {"data_hall", "site_id", "state", "rack_id", "rack_name", "type", "component_ids", "ids", "slot_id", "rule_id", "override_readiness_check"},
		"wait_for_task_run":     {"data_hall", "run_id", "site_id", "timeout", "poll_interval"},
		"create_task_run":       {"data_hall", "name", "site_id", "operation", "max_concurrent_targets", "description", "phase_policy", "safety_gates", "retry_timeout", "initial_retry_delay", "max_retry_delay", "ordering_seed", "selector_percent", "selector_seed", "exclude_run_ids"},
		"list_task_runs":        {"data_hall", "site_id", "status", "operation_type", "page_number", "page_size"},
		"get_task_run":          {"data_hall", "run_id", "site_id", "include_stats"},
		"list_task_run_targets": {"data_hall", "run_id", "site_id", "status", "phase_scope", "page_number", "page_size"},
		"pause_task_run":        {"data_hall", "run_id", "site_id"},
		"resume_task_run":       {"data_hall", "run_id", "site_id"},
		"advance_task_run":      {"data_hall", "run_id", "site_id", "expected_phase_index"},
		"cancel_task_run":       {"data_hall", "run_id", "site_id", "reason"},
	}
	wantReturns := map[string]reflect.Type{
		"list_racks": reflect.TypeFor[[]*Rack](), "get_rack": reflect.TypeFor[*Rack](),
		"validate_racks": reflect.TypeFor[*RackValidationResult](), "validate_rack": reflect.TypeFor[*RackValidationResult](),
		"list_trays": reflect.TypeFor[[]*Tray](), "get_tray": reflect.TypeFor[*Tray](),
		"validate_trays": reflect.TypeFor[*RackValidationResult](), "validate_tray": reflect.TypeFor[*RackValidationResult](),
		"list_rack_tasks": reflect.TypeFor[[]*Task](),
		"get_task":        reflect.TypeFor[*Task](), "wait_for_task": reflect.TypeFor[*Task](),
		"wait_for_tasks":       reflect.TypeFor[[]*Task](),
		"firmware_update_rack": reflect.TypeFor[string](), "firmware_update_racks": reflect.TypeFor[[]string](),
		"power_cycle_rack": reflect.TypeFor[string](), "power_cycle_racks": reflect.TypeFor[[]string](),
		"firmware_update_tray": reflect.TypeFor[string](), "firmware_update_trays": reflect.TypeFor[[]string](),
		"power_cycle_tray": reflect.TypeFor[string](), "power_cycle_trays": reflect.TypeFor[[]string](),
		"wait_for_task_run": reflect.TypeFor[*TaskRun](), "create_task_run": reflect.TypeFor[*TaskRun](),
		"list_task_runs": reflect.TypeFor[[]*TaskRun](), "get_task_run": reflect.TypeFor[*TaskRun](),
		"list_task_run_targets": reflect.TypeFor[[]*TaskRunTarget](), "pause_task_run": reflect.TypeFor[*TaskRun](),
		"resume_task_run": reflect.TypeFor[*TaskRun](), "advance_task_run": reflect.TypeFor[*TaskRun](),
		"cancel_task_run": reflect.TypeFor[*TaskRun](),
	}
	assertSiteRoutedBindingSet(t, wantParams)
	if got := functions["wait_for_tasks"].ReflectType().In(2); got != reflect.TypeFor[[]string]() {
		t.Fatalf("wait_for_tasks task_ids type = %s, want []string", got)
	}

	for name, want := range wantParams {
		params, err := functions[name].Params(rt)
		if err != nil {
			t.Fatalf("%s Params: %v", name, err)
		}
		if len(params) != len(want) {
			t.Fatalf("%s params = %#v, want %v", name, params, want)
		}
		for i, param := range params {
			if param.Name != want[i] {
				t.Fatalf("%s parameter %d = %q, want %q", name, i, param.Name, want[i])
			}
			if param.Name == "data_hall" && (i != 0 || param.Optional) {
				t.Fatalf("%s data_hall must be the first, required parameter: %#v", name, param)
			}
			if param.Name == "site_id" && param.Optional {
				t.Fatalf("%s site_id is optional", name)
			}
			if param.Name == "override_version_check" && (!param.Optional || param.Default != false) {
				t.Fatalf("%s override_version_check must be optional and default to false: %#v", name, param)
			}
		}
		if got := functions[name].ReflectType().Out(0); got != wantReturns[name] {
			t.Fatalf("%s return type = %s, want %s", name, got, wantReturns[name])
		}
	}
}
