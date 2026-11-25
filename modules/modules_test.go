// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type moduleBase struct{}

func (moduleBase) Doc() string { return "test module" }

func (moduleBase) ToStarDict() scriptrt.StarDict {
	return nil
}

type depTestModule struct {
	moduleBase
}

type rootRequiredModule struct {
	moduleBase
	dep *depTestModule
}

type rootOptionalModule struct {
	moduleBase
	dep    *depTestModule
	hasDep bool
}

type cycleAModule struct {
	moduleBase
}

type cycleBModule struct {
	moduleBase
}

func unconfiguredSpec(name string) ModuleSpec {
	return ModuleSpec{
		Name: name,
		Load: func(*Loader) (ModuleFeatures, error) {
			return ModuleFeatures{}, ErrDependencyNotConfigured
		},
	}
}

func depSpec() ModuleSpec {
	return ModuleSpec{
		Name: "dep",
		Load: func(l *Loader) (ModuleFeatures, error) {
			m := &depTestModule{}
			return ModuleFeatures{Name: "dep", Module: m}, nil
		},
	}
}

func rootRequiredSpec() ModuleSpec {
	return ModuleSpec{
		Name: "root",
		Load: func(l *Loader) (ModuleFeatures, error) {
			depFeatures, err := l.LoadByName("dep")
			if err != nil {
				return ModuleFeatures{}, err
			}
			dep := depFeatures.Module.(*depTestModule)
			m := &rootRequiredModule{dep: dep}
			return ModuleFeatures{Name: "root", Module: m}, nil
		},
	}
}

func rootOptionalSpec() ModuleSpec {
	return ModuleSpec{
		Name: "root",
		Load: func(l *Loader) (ModuleFeatures, error) {
			depFeatures, _, err := l.ensureLoaded("missing", false)
			if err != nil {
				return ModuleFeatures{}, err
			}
			m := &rootOptionalModule{}
			if depFeatures.Module != nil {
				m.dep = depFeatures.Module.(*depTestModule)
				m.hasDep = true
			}
			return ModuleFeatures{Name: "root", Module: m}, nil
		},
	}
}

func cycleASpec() ModuleSpec {
	return ModuleSpec{
		Name: "a",
		Load: func(l *Loader) (ModuleFeatures, error) {
			if _, err := l.LoadByName("b"); err != nil {
				return ModuleFeatures{}, err
			}
			return ModuleFeatures{Name: "a", Module: &cycleAModule{}}, nil
		},
	}
}

func cycleBSpec() ModuleSpec {
	return ModuleSpec{
		Name: "b",
		Load: func(l *Loader) (ModuleFeatures, error) {
			if _, err := l.LoadByName("a"); err != nil {
				return ModuleFeatures{}, err
			}
			return ModuleFeatures{Name: "b", Module: &cycleBModule{}}, nil
		},
	}
}

func TestLoaderGetDependencyLazyLoad(t *testing.T) {
	l := NewLoader(
		rootRequiredSpec(),
		depSpec(),
	)

	loaded, err := l.LoadByName("root")
	if err != nil {
		t.Fatalf("LoadByName(root) returned error: %v", err)
	}

	root, ok := loaded.Module.(*rootRequiredModule)
	if !ok {
		t.Fatalf("loaded module has unexpected type %T", loaded.Module)
	}
	if root.dep == nil {
		t.Fatalf("expected root dependency to be loaded")
	}
	if _, ok := l.loaded["dep"]; !ok {
		t.Fatalf("expected dep module to be loaded")
	}
}

func TestGetOptionalDependencyNotConfiguredReturnsNotFound(t *testing.T) {
	l := NewLoader(
		rootOptionalSpec(),
		unconfiguredSpec("missing"),
	)

	loaded, err := l.LoadByName("root")
	if err != nil {
		t.Fatalf("LoadByName(root) returned error: %v", err)
	}

	root, ok := loaded.Module.(*rootOptionalModule)
	if !ok {
		t.Fatalf("loaded module has unexpected type %T", loaded.Module)
	}
	if root.hasDep {
		t.Fatalf("expected optional dependency to be absent")
	}
	if root.dep != nil {
		t.Fatalf("expected optional dependency pointer to be nil")
	}
}

func TestLoaderDependencyCycle(t *testing.T) {
	l := NewLoader(
		cycleASpec(),
		cycleBSpec(),
	)

	_, err := l.LoadByName("a")
	if err == nil {
		t.Fatalf("expected error for cycle, got nil")
	}
	if !strings.Contains(err.Error(), "module dependency cycle detected") {
		t.Fatalf("expected cycle error, got %v", err)
	}
}

// A spec that fails loads once. Dependents asking again get the memoized
// error, so a constructor that already registered on a real worker does not
// run a second time and panic on the duplicate, hiding the first error.
func TestLoaderMemoizesFailures(t *testing.T) {
	t.Parallel()
	calls := 0
	broken := ModuleSpec{Name: "broken", Load: func(*Loader) (ModuleFeatures, error) {
		calls++
		return ModuleFeatures{}, errors.New("boom")
	}}
	dependent := func(name string) ModuleSpec {
		return ModuleSpec{Name: name, Load: func(l *Loader) (ModuleFeatures, error) {
			if _, err := LoadDependency[stubModule](l, "broken"); err != nil {
				return ModuleFeatures{}, err
			}
			return ModuleFeatures{Name: name}, nil
		}}
	}
	l := NewLoader(broken, dependent("a"), dependent("b"))
	if _, err := l.LoadAll(); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("LoadAll = %v, want boom", err)
	}
	if calls != 1 {
		t.Fatalf("broken constructor ran %d times, want 1", calls)
	}

	// The skip sentinel is memoized the same way and still reads as a skip.
	skips := 0
	l = NewLoader(ModuleSpec{Name: "off", Load: func(*Loader) (ModuleFeatures, error) {
		skips++
		return ModuleFeatures{}, ErrDependencyNotConfigured
	}}, ModuleSpec{Name: "c", Load: func(l *Loader) (ModuleFeatures, error) {
		_, _, err := LoadOptionalDependency[stubModule](l, "off")
		return ModuleFeatures{Name: "c"}, err
	}})
	if _, err := l.LoadAll(); err != nil {
		t.Fatalf("LoadAll with a skipped dependency = %v", err)
	}
	if skips != 1 {
		t.Fatalf("skipped constructor ran %d times, want 1", skips)
	}
}

// A configured provider is a hard dependency, so its load error reaches the
// dependent. An absent one is never loaded, whatever its spec would do.
func TestLoadIfConfiguredIsHardOnlyWhenConfigured(t *testing.T) {
	t.Parallel()
	brokenLoads := 0
	broken := ModuleSpec{Name: "broken", Configured: true, Load: func(*Loader) (ModuleFeatures, error) {
		brokenLoads++
		return ModuleFeatures{}, ErrDependencyNotConfigured
	}}
	working := depSpec()
	working.Configured = true
	absentLoads := 0
	absent := ModuleSpec{Name: "absent", Load: func(*Loader) (ModuleFeatures, error) {
		absentLoads++
		return ModuleFeatures{Name: "absent", Module: &depTestModule{}}, nil
	}}
	l := NewLoader(broken, working, absent)

	if _, loaded, err := LoadIfConfigured[*depTestModule](l, "broken"); !errors.Is(err, ErrDependencyNotConfigured) || loaded || brokenLoads != 1 {
		t.Fatalf("configured but broken: loaded=%t err=%v loads=%d, want the load error surfaced", loaded, err, brokenLoads)
	}
	mod, loaded, err := LoadIfConfigured[*depTestModule](l, "dep")
	if err != nil || !loaded || mod == nil {
		t.Fatalf("configured and working: mod=%v loaded=%t err=%v, want it loaded", mod, loaded, err)
	}
	mod, loaded, err = LoadIfConfigured[*depTestModule](l, "absent")
	if err != nil || loaded || mod != nil || absentLoads != 0 {
		t.Fatalf("absent table: mod=%v loaded=%t err=%v loads=%d, want zero, false, nil and no load", mod, loaded, err, absentLoads)
	}
	if mod, loaded, err := LoadIfConfigured[*depTestModule](l, "unknown"); err != nil || loaded || mod != nil {
		t.Fatalf("no spec: mod=%v loaded=%t err=%v, want absent", mod, loaded, err)
	}
}

func TestActivitiesNamesListsEveryRegisteredActivity(t *testing.T) {
	t.Parallel()
	got := NewActivities(map[string]any{"get": nil, "put": nil}).Names()
	slices.Sort(got)
	if !slices.Equal(got, []string{"get", "put"}) {
		t.Fatalf("Names() = %q, want [get put]", got)
	}
	if empty := NewActivities(nil).Names(); len(empty) != 0 {
		t.Fatalf("Names() with no activities = %q, want none", empty)
	}
}
