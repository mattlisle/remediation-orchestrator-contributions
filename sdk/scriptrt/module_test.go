// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"testing"
)

func TestModules_GetModule(t *testing.T) {
	mod := ModuleFunc("test module", func() StarDict {
		return StarDict{}
	})
	modules := NewModules(WithModule("mymod", mod))

	got, ok := modules.GetModule("mymod")
	if !ok {
		t.Fatal("GetModule(\"mymod\"): want ok=true, got false")
	}
	if got != mod {
		t.Errorf("GetModule(\"mymod\"): want same module instance, got %p", got)
	}

	_, ok = modules.GetModule("nonexistent")
	if ok {
		t.Error("GetModule(\"nonexistent\"): want ok=false, got true")
	}
}
