// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type plainConfig struct {
	Name string `json:"name" toml:"name"`
}

func (plainConfig) Validate() error { return nil }

type autoBuiltinConfig struct{}

func (autoBuiltinConfig) Validate() error      { return nil }
func (autoBuiltinConfig) AutoLoad() bool       { return true }
func (autoBuiltinConfig) Builtin() bool        { return true }
func (autoBuiltinConfig) ProcessRuntime() bool { return true }

type childConfig struct{}

func (childConfig) Validate() error      { return nil }
func (childConfig) ParentModule() string { return "parent" }

type pagesConfig struct{}

func (pagesConfig) Validate() error               { return nil }
func (pagesConfig) LegacyWorkflowNames() []string { return []string{"bare_workflow"} }
func (pagesConfig) PagePrefix() string            { return "/pages" }
func (pagesConfig) PageName() string              { return "Pages" }
func (pagesConfig) SingleTenantOnly() bool        { return true }

type stubModule struct{ scriptrt.Module }

func (stubModule) ToStarDict() scriptrt.StarDict { return nil }

// registerConstructForTest registers and removes the whole entry afterwards,
// so tests do not leak constructors into the package-level registry that the
// loaders read.
func registerConstructForTest[T any, PT interface {
	*T
	ModuleConfig
}](t *testing.T, name string, construct func(cfg PT, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error)) {
	t.Helper()
	RegisterConstruct(name, construct)
	t.Cleanup(func() {
		delete(moduleRegistry, name)
		if idx := slices.Index(moduleOrder, name); idx >= 0 {
			moduleOrder = slices.Delete(moduleOrder, idx, idx+1)
		}
	})
}

func TestRegisterConstructRoundTripsTheConfigType(t *testing.T) {
	var got *plainConfig
	registerConstructForTest(t, "plain", func(cfg *plainConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		got = cfg
		return stubModule{}, nil
	})

	r, ok := LookupConstruct("plain")
	if !ok {
		t.Fatal("LookupConstruct(plain) = false after RegisterConstruct")
	}
	if r.AutoLoad || r.Builtin || r.Parent != "" {
		t.Fatalf("plain config reported shape auto=%t builtin=%t parent=%q; it implements none of the interfaces", r.AutoLoad, r.Builtin, r.Parent)
	}

	// A loader decodes each tenant's table into its own NewConfig value.
	cfg := r.NewConfig()
	if cfg == r.NewConfig() {
		t.Fatal("NewConfig returned the same config twice, so two tenants would decode into one value")
	}
	if _, err := toml.Decode(`name = "x"`, cfg); err != nil {
		t.Fatalf("decode into NewConfig: %v", err)
	}
	if _, err := r.Construct(cfg, nil, Infra{}, nil); err != nil {
		t.Fatalf("Construct: %v", err)
	}
	if got == nil || got.Name != "x" {
		t.Fatalf("constructor received %+v, want the decoded *plainConfig", got)
	}
}

// formConfig has toml tags only and carries a generated-style form, so a
// derived parser can decode into it and the registry can list its form.
type formConfig struct {
	Host    string        `toml:"host"`
	Timeout time.Duration `toml:"timeout"`
}

func (formConfig) Validate() error        { return nil }
func (formConfig) Dependencies() []string { return []string{"signalstore"} }
func (formConfig) ConfigDescriptor() ModuleConfigDescriptor {
	return ModuleConfigDescriptor{DisplayName: "Form"}
}

func noopFormConstructor(_ *formConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
	return stubModule{}, nil
}

// Only RegisterModuleDescriptor opts a module into onboarding, so a module
// that registered just a constructor stays unknown to a tenant create
// request, even when its config has a form.
func TestRegisterConstructAloneIsUnknownToOnboarding(t *testing.T) {
	registerConstructForTest(t, "constructor_only", noopFormConstructor)

	const want = "unknown module: constructor_only"
	if _, err := ParseModuleInput("constructor_only", json.RawMessage(`{}`)); err == nil || err.Error() != want {
		t.Fatalf("ParseModuleInput err = %v, want %q", err, want)
	}
	if _, err := ParseModuleTOMLInput("constructor_only", ""); err == nil || err.Error() != want {
		t.Fatalf("ParseModuleTOMLInput err = %v, want %q", err, want)
	}
	if _, ok := GetModuleConfigDescriptor("constructor_only"); ok {
		t.Fatal("GetModuleConfigDescriptor listed a module that never called RegisterModuleDescriptor")
	}
}

func TestRegisterModuleDescriptorWithoutAParserDecodesIntoTheConstructorsConfig(t *testing.T) {
	for _, order := range []string{"constructor first", "descriptor first"} {
		t.Run(order, func(t *testing.T) {
			if order == "constructor first" {
				registerConstructForTest(t, "derived", noopFormConstructor)
				RegisterModuleDescriptor("derived", ModuleRegistration{})
			} else {
				registerTestModule(t, "derived", ModuleRegistration{})
				RegisterConstruct("derived", noopFormConstructor)
			}

			got, err := ParseModuleInput("derived", json.RawMessage(`{"host": "db1", "timeout": "30s"}`))
			if err != nil {
				t.Fatalf("ParseModuleInput: %v", err)
			}
			if cfg, ok := got.(*formConfig); !ok || cfg.Host != "db1" || cfg.Timeout != 30*time.Second {
				t.Fatalf("ParseModuleInput = %#v, want *formConfig{db1, 30s}", got)
			}
			if got, err := ParseModuleTOMLInput("derived", `host = "db2"`); err != nil || got.(*formConfig).Host != "db2" {
				t.Fatalf("ParseModuleTOMLInput = %#v, %v; want host db2", got, err)
			}
			desc, ok := GetModuleConfigDescriptor("derived")
			if !ok || desc.DisplayName != "Form" || !slices.Equal(desc.Dependencies, []string{"signalstore"}) {
				t.Fatalf("descriptor = %+v, %t; want the config's form and dependencies", desc, ok)
			}
		})
	}
}

func TestExplicitParserWinsOverTheDerivedOne(t *testing.T) {
	registerConstructForTest(t, "explicit", noopFormConstructor)
	RegisterModuleDescriptor("explicit", ModuleRegistration{
		ParseConfig: func(json.RawMessage) (ModuleConfig, error) { return &formConfig{Host: "from-parser"}, nil },
	})

	got, err := ParseModuleInput("explicit", json.RawMessage(`{"host": "from-input"}`))
	if err != nil || got.(*formConfig).Host != "from-parser" {
		t.Fatalf("ParseModuleInput = %#v, %v; want the explicit parser's config", got, err)
	}
}

// The constructor can register after a hand-written form, so the check runs
// on that side too.
func TestRegisterConstructPanicsOnAFormInBothPlaces(t *testing.T) {
	registerTestModule(t, "twoforms_late", ModuleRegistration{ConfigDescriptor: &ModuleConfigDescriptor{DisplayName: "Hand-written"}})
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), `"twoforms_late" sets ConfigDescriptor`) {
			t.Fatalf("recover() = %v, want a panic naming twoforms_late", r)
		}
	}()
	RegisterConstruct("twoforms_late", noopFormConstructor)
}

func TestRegisterConstructRejectsTheWrongConfigType(t *testing.T) {
	registerConstructForTest(t, "typed", func(_ *plainConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	})
	r, _ := LookupConstruct("typed")
	_, err := r.Construct(&childConfig{}, nil, Infra{}, nil)
	if err == nil || !strings.Contains(err.Error(), "*modules.childConfig") {
		t.Fatalf("Construct with the wrong type: err = %v, want a type mismatch naming *modules.childConfig", err)
	}
}

func TestRegisterConstructPanicsOnASecondRegistration(t *testing.T) {
	noop := func(_ *plainConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	}
	registerConstructForTest(t, "twice", noop)
	defer func() {
		if r := recover(); r == nil || !strings.Contains(r.(string), "twice") {
			t.Fatalf("second RegisterConstruct did not panic naming the module; got %v", r)
		}
	}()
	RegisterConstruct("twice", noop)
}

func TestRegisterConstructKeepsAnExistingDescriptor(t *testing.T) {
	registerTestModule(t, "described", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			var c plainConfig
			return &c, json.Unmarshal(raw, &c)
		},
		ConfigDescriptor: &ModuleConfigDescriptor{DisplayName: "Described"},
	})
	RegisterConstruct("described", func(_ *plainConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	})

	desc, ok := GetModuleConfigDescriptor("described")
	if !ok || desc.DisplayName != "Described" {
		t.Fatalf("descriptor after RegisterConstruct = %+v, %t; want the one registered first", desc, ok)
	}
	if _, ok := LookupConstruct("described"); !ok {
		t.Fatal("constructor missing after registering onto an existing descriptor")
	}
}

func TestRegisteredReadsTheLoadingShape(t *testing.T) {
	registerConstructForTest(t, "shape-auto", func(_ *autoBuiltinConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	})
	registerConstructForTest(t, "shape-child", func(_ *childConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	})

	auto, _ := LookupConstruct("shape-auto")
	if !auto.AutoLoad || !auto.Builtin || !auto.ProcessRuntime || auto.Parent != "" {
		t.Fatalf("shape-auto = %+v, want AutoLoad, Builtin and ProcessRuntime", auto)
	}
	child, _ := LookupConstruct("shape-child")
	if child.AutoLoad || child.Builtin || child.ProcessRuntime || child.Parent != "parent" || child.LegacyWorkflowNames != nil || child.PagePrefix != "" {
		t.Fatalf("shape-child = %+v, want Parent=parent only", child)
	}
	registerConstructForTest(t, "shape-pages", func(_ *pagesConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	})
	pages, _ := LookupConstruct("shape-pages")
	if !slices.Equal(pages.LegacyWorkflowNames, []string{"bare_workflow"}) || pages.PagePrefix != "/pages" || pages.PageName != "Pages" || !pages.SingleTenantOnly {
		t.Fatalf("shape-pages = %+v, want its legacy workflow names, page and SingleTenantOnly", pages)
	}
	if auto.SingleTenantOnly || child.SingleTenantOnly {
		t.Fatalf("SingleTenantOnly set without the marker: shape-auto = %t, shape-child = %t", auto.SingleTenantOnly, child.SingleTenantOnly)
	}

	var names []string
	for _, r := range RegisteredConstructs() {
		names = append(names, r.Name)
	}
	if a, c := slices.Index(names, "shape-auto"), slices.Index(names, "shape-child"); a < 0 || c < 0 || a > c {
		t.Fatalf("RegisteredConstructs order = %v, want shape-auto before shape-child", names)
	}
}

// A module can register its constructor before its descriptor. The later
// call must not drop the constructor, or the module silently vanishes from
// both loaders.
func TestRegisterModuleDescriptorKeepsAnExistingConstructor(t *testing.T) {
	registerConstructForTest(t, "ordered", func(_ *plainConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	})
	RegisterModuleDescriptor("ordered", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			var c plainConfig
			return &c, json.Unmarshal(raw, &c)
		},
		ConfigDescriptor: &ModuleConfigDescriptor{DisplayName: "Ordered"},
	})

	if _, ok := LookupConstruct("ordered"); !ok {
		t.Fatal("RegisterModuleDescriptor after RegisterConstruct dropped the constructor")
	}
	if desc, ok := GetModuleConfigDescriptor("ordered"); !ok || desc.DisplayName != "Ordered" {
		t.Fatalf("descriptor = %+v, %t; want the one just registered", desc, ok)
	}
}

func TestRegisteredNamesDoesNotConstructConfigsOrModules(t *testing.T) {
	name := "documentation_inventory_test"
	t.Cleanup(func() {
		delete(moduleRegistry, name)
		if idx := slices.Index(moduleOrder, name); idx >= 0 {
			moduleOrder = slices.Delete(moduleOrder, idx, idx+1)
		}
	})
	moduleRegistry[name] = ModuleRegistration{
		newConfig: func() ModuleConfig { t.Fatal("inventory constructed config"); return nil },
		construct: func(ModuleConfig, *Loader, Infra, worker.Worker) (scriptrt.Module, error) {
			t.Fatal("inventory constructed module")
			return nil, nil
		},
	}
	moduleOrder = append(moduleOrder, name)
	if !slices.Contains(RegisteredNames(), name) {
		t.Fatal("inventory omitted registered constructor")
	}
}
