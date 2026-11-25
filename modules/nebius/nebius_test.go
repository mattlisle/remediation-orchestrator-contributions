// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"crypto/tls"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
)

func validModuleConfig() ModuleConfig {
	return ModuleConfig{
		PrivateKey:       "private-key",
		PublicKeyId:      "public-key-id",
		ServiceAccountId: "service-account-id",
		Domain:           "test-domain",
		TenantID:         "project-id",
	}
}

func TestModuleConfigValidateRejectsConfiguredTransportBypass(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*ModuleConfig)
		wantError bool
	}{
		{
			name:      "legacy controls omitted",
			configure: func(*ModuleConfig) {},
		},
		{
			name: "legacy controls use safe values",
			configure: func(config *ModuleConfig) {
				config.Insecure = false
				config.EndpointOverride = ""
			},
		},
		{
			name: "insecure without override",
			configure: func(config *ModuleConfig) {
				config.Insecure = true
			},
			wantError: true,
		},
		{
			name: "endpoint override without insecure",
			configure: func(config *ModuleConfig) {
				config.EndpointOverride = "configured-override"
			},
			wantError: true,
		},
		{
			name: "both unsafe controls configured",
			configure: func(config *ModuleConfig) {
				config.Insecure = true
				config.EndpointOverride = "configured-override"
			},
			wantError: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := validModuleConfig()
			test.configure(&config)

			err := config.Validate()
			if test.wantError && err == nil {
				t.Fatal("Validate() returned nil, want an error")
			}
			if !test.wantError && err != nil {
				t.Fatalf("Validate() returned error: %v", err)
			}
		})
	}
}

func TestLegacyTransportControlsRemainTOMLDecodableAtSafeValues(t *testing.T) {
	var decoded struct {
		Nebius ModuleConfig `toml:"nebius"`
	}
	_, err := toml.Decode(`
[nebius]
PrivateKey = "private-key"
PublicKeyId = "public-key-id"
ServiceAccountId = "service-account-id"
Domain = "test-domain"
TenantID = "project-id"
Insecure = false
EndpointOverride = ""
`, &decoded)
	if err != nil {
		t.Fatalf("toml.Decode() returned error: %v", err)
	}
	if err := decoded.Nebius.Validate(); err != nil {
		t.Fatalf("Validate() returned error for safe legacy values: %v", err)
	}
}

func TestSimulatorTransportRequiresLoopback(t *testing.T) {
	config := validModuleConfig()
	if err := WithSimulatorTransportForTest("192.0.2.1:443", &tls.Config{})(&config); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("WithSimulatorTransportForTest() error = %v, want loopback error", err)
	}
	if err := WithSimulatorTransportForTest("127.0.0.1:443", &tls.Config{})(&config); err != nil {
		t.Fatalf("WithSimulatorTransportForTest() returned error for loopback: %v", err)
	}
}

func TestToStarDictExportsSupportedRuntimeAPIOnly(t *testing.T) {
	dict := (&module{}).ToStarDict()
	wantExports := []string{
		"get_instance_by_id",
		"get_instance_by_name",
		"list_instances",
		"on_maintenance_event",
		"reset_instance",
		"set_instance_unhealthy",
		"start_instance",
		"stop_instance",
		"wait_for_maintenance_event",
	}
	if len(dict) != len(wantExports) {
		t.Fatalf("ToStarDict() returned %d exports, want %d", len(dict), len(wantExports))
	}
	for _, name := range wantExports {
		if _, ok := dict[name]; !ok {
			t.Errorf("ToStarDict() is missing supported export %q", name)
		}
	}
	for _, name := range []string{"set_maintenance_event", "unset_maintenance_event"} {
		if _, ok := dict[name]; ok {
			t.Errorf("ToStarDict() unexpectedly exposes %q", name)
		}
	}
}
