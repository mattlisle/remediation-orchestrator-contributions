// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tenantmanager

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

// mockTenantStore is a simple mock implementation for testing.
type mockTenantStore struct {
	tenants        map[uuid.UUID]*tenantstore.Tenant
	configs        map[uuid.UUID]*tenantstore.TenantConfig
	getByIDCalls   int
	getByUUIDCalls int
}

func newMockTenantStore() *mockTenantStore {
	return &mockTenantStore{
		tenants: make(map[uuid.UUID]*tenantstore.Tenant),
		configs: make(map[uuid.UUID]*tenantstore.TenantConfig),
	}
}

func moduleNamesWithoutCore(reg *tenant.UIRegistry) []string {
	coreModuleName := tenant.CoreUI().ModuleName
	return slices.DeleteFunc(reg.ModuleNames(), func(name string) bool {
		return name == coreModuleName
	})
}

func hasTopNavItem(items []tenant.NavItem, id string) bool {
	return slices.ContainsFunc(items, func(item tenant.NavItem) bool {
		return item.ID == id
	})
}

func (m *mockTenantStore) Create(ctx context.Context, tnt *tenantstore.Tenant) (*tenantstore.Tenant, error) {
	if tnt.UUID == uuid.Nil {
		tnt.UUID = uuid.New()
	}
	m.tenants[tnt.UUID] = tnt
	return tnt, nil
}

func (m *mockTenantStore) GetByUUID(ctx context.Context, tenantUUID uuid.UUID) (*tenantstore.Tenant, error) {
	m.getByUUIDCalls++
	tnt, ok := m.tenants[tenantUUID]
	if !ok {
		return nil, tenantstore.ErrTenantNotFound
	}
	return tnt, nil
}

func (m *mockTenantStore) GetByID(ctx context.Context, id string) (*tenantstore.Tenant, error) {
	m.getByIDCalls++
	for _, t := range m.tenants {
		if t.ID != nil && *t.ID == id {
			return t, nil
		}
	}
	return nil, tenantstore.ErrTenantNotFound
}

func (m *mockTenantStore) List(ctx context.Context, filter *tenantstore.TenantFilter) ([]*tenantstore.Tenant, error) {
	var result []*tenantstore.Tenant
	for _, t := range m.tenants {
		if filter != nil {
			if filter.Status != nil && t.Status != *filter.Status {
				continue
			}
		}
		result = append(result, t)
	}
	return result, nil
}

func (m *mockTenantStore) Update(ctx context.Context, tnt *tenantstore.Tenant) error {
	if _, ok := m.tenants[tnt.UUID]; !ok {
		return tenantstore.ErrTenantNotFound
	}
	m.tenants[tnt.UUID] = tnt
	return nil
}

func (m *mockTenantStore) UpdateIfStatus(ctx context.Context, tnt *tenantstore.Tenant, expectedStatus tenantstore.TenantStatus) error {
	existing, ok := m.tenants[tnt.UUID]
	if !ok {
		return tenantstore.ErrTenantNotFound
	}
	if existing.Status != expectedStatus {
		return tenantstore.ErrTenantStatusChanged
	}
	m.tenants[tnt.UUID] = tnt
	return nil
}

func (m *mockTenantStore) UpdateStatus(ctx context.Context, tenantUUID uuid.UUID, status tenantstore.TenantStatus) error {
	tnt, ok := m.tenants[tenantUUID]
	if !ok {
		return tenantstore.ErrTenantNotFound
	}
	tnt.Status = status
	return nil
}

func (m *mockTenantStore) Delete(ctx context.Context, tenantUUID uuid.UUID) error {
	if _, ok := m.tenants[tenantUUID]; !ok {
		return tenantstore.ErrTenantNotFound
	}
	delete(m.tenants, tenantUUID)
	return nil
}

func (m *mockTenantStore) DeleteIfStatus(ctx context.Context, tenantUUID uuid.UUID, expectedStatus tenantstore.TenantStatus) error {
	existing, ok := m.tenants[tenantUUID]
	if !ok {
		return tenantstore.ErrTenantNotFound
	}
	if existing.Status != expectedStatus {
		return tenantstore.ErrTenantStatusChanged
	}
	delete(m.tenants, tenantUUID)
	return nil
}

func (m *mockTenantStore) CreateConfig(ctx context.Context, tenantUUID uuid.UUID, configTOML, createdBy string, changeReason *string) (*tenantstore.TenantConfig, error) {
	config := &tenantstore.TenantConfig{
		ID:         int64(len(m.configs) + 1),
		TenantUUID: tenantUUID,
		ConfigTOML: configTOML,
		Version:    1,
	}
	m.configs[tenantUUID] = config
	return config, nil
}

func (m *mockTenantStore) CreateConfigIfStatus(ctx context.Context, tenantUUID uuid.UUID, configTOML, createdBy string, changeReason *string, expectedStatus tenantstore.TenantStatus) (*tenantstore.TenantConfig, error) {
	tnt, ok := m.tenants[tenantUUID]
	if !ok {
		return nil, tenantstore.ErrTenantNotFound
	}
	if tnt.Status != expectedStatus {
		return nil, tenantstore.ErrTenantStatusChanged
	}
	return m.CreateConfig(ctx, tenantUUID, configTOML, createdBy, changeReason)
}

func (m *mockTenantStore) GetActiveConfig(ctx context.Context, tenantUUID uuid.UUID) (*tenantstore.TenantConfig, error) {
	config, ok := m.configs[tenantUUID]
	if !ok {
		return nil, tenantstore.ErrConfigNotFound
	}
	return config, nil
}

func (m *mockTenantStore) GetConfigByID(ctx context.Context, tenantUUID uuid.UUID, configID int64) (*tenantstore.TenantConfig, error) {
	config, ok := m.configs[tenantUUID]
	if !ok || config.ID != configID {
		return nil, tenantstore.ErrConfigNotFound
	}
	return config, nil
}

func (m *mockTenantStore) ListConfigs(ctx context.Context, tenantUUID uuid.UUID) ([]*tenantstore.TenantConfig, error) {
	config, ok := m.configs[tenantUUID]
	if !ok {
		return nil, nil
	}
	return []*tenantstore.TenantConfig{config}, nil
}

func (m *mockTenantStore) SetActiveConfig(ctx context.Context, tenantUUID uuid.UUID, configID int64) error {
	return nil
}

func (m *mockTenantStore) FinalizeLatestConfig(ctx context.Context, tenantUUID uuid.UUID) (*tenantstore.TenantConfig, error) {
	tnt, ok := m.tenants[tenantUUID]
	if !ok {
		return nil, tenantstore.ErrTenantNotFound
	}
	if tnt.Status != tenantstore.TenantStatusConfiguring {
		return nil, tenantstore.ErrTenantStatusChanged
	}
	config, ok := m.configs[tenantUUID]
	if !ok {
		return nil, tenantstore.ErrConfigNotFound
	}
	switch config.ValidationStatus {
	case tenantstore.ConfigValidationValidated, tenantstore.ConfigValidationActive, tenantstore.ConfigValidationPassed:
	default:
		return nil, tenantstore.ErrConfigNotFinalizable
	}
	tnt.ActiveConfigID = &config.ID
	tnt.Status = tenantstore.TenantStatusActive
	config.ValidationStatus = tenantstore.ConfigValidationActive
	return config, nil
}

func (m *mockTenantStore) UpsertDefaultTenant(ctx context.Context, tenantUUID uuid.UUID, tenantID string, configTOML string) error {
	tnt := &tenantstore.Tenant{
		UUID:   tenantUUID,
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	}
	m.tenants[tenantUUID] = tnt
	m.configs[tenantUUID] = &tenantstore.TenantConfig{
		ID:         1,
		TenantUUID: tenantUUID,
		ConfigTOML: configTOML,
		Version:    1,
	}
	return nil
}

func (m *mockTenantStore) ListStatusHistory(ctx context.Context, tenantUUID uuid.UUID) ([]*tenantstore.TenantStatusChange, error) {
	return nil, nil
}

func (m *mockTenantStore) UpdateConfigValidation(ctx context.Context, configID int64, status tenantstore.ConfigValidationStatus, errorMsg *string) error {
	return nil
}

// fakeUIModule implements scriptrt.Module and tenant.UIRegistrar. It exists so
// tests can exercise the real moduleloader.BuildUIRegistryFromTOML path without
// pulling in a full production module with its own infra requirements.
type fakeUIModule struct {
	name  string
	navID string
}

func (m *fakeUIModule) Doc() string { return "" }

func (m *fakeUIModule) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{}
}

func (m *fakeUIModule) RegisterUI() *tenant.ModuleUI {
	return &tenant.ModuleUI{
		ModuleName: m.name,
		NavItems:   []tenant.NavItem{{ID: m.navID, Label: m.navID}},
	}
}

// fakeUIModuleSpec returns a ModuleSpecConstructor that loads a fakeUIModule
// when the named module section is present in the parsed TOML.
func fakeUIModuleSpec(name, navID string) moduleloader.ModuleSpecConstructor {
	return func(parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra) modules.ModuleSpec {
		return modules.ModuleSpec{
			Name: name,
			Load: func(l *modules.Loader) (modules.ModuleFeatures, error) {
				if !slices.Contains(parsed.GetModuleNames(), name) {
					return modules.ModuleFeatures{}, modules.ErrDependencyNotConfigured
				}
				return modules.ModuleFeatures{
					Name:   name,
					Module: &fakeUIModule{name: name, navID: navID},
				}, nil
			},
		}
	}
}

func TestTenantManager_GetTenant(t *testing.T) {
	ctx := context.Background()
	store := newMockTenantStore()
	manager := NewTenantManager(store)

	tenantID := "test-tenant"
	tnt := &tenantstore.Tenant{
		UUID:   uuid.New(),
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	}
	store.tenants[tnt.UUID] = tnt
	store.configs[tnt.UUID] = &tenantstore.TenantConfig{
		TenantUUID: tnt.UUID,
		ConfigTOML: `datacenter = "test"`,
		Version:    1,
	}

	t.Run("loads tenant from store", func(t *testing.T) {
		info, err := manager.GetTenant(ctx, tnt.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.Tenant.UUID != tnt.UUID {
			t.Errorf("got UUID %v, want %v", info.Tenant.UUID, tnt.UUID)
		}
		if info.ConfigTOML != `datacenter = "test"` {
			t.Errorf("got ConfigTOML %q, want %q", info.ConfigTOML, `datacenter = "test"`)
		}
	})

	t.Run("reloads active config on second call", func(t *testing.T) {
		_, err := manager.GetTenant(ctx, tnt.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		store.configs[tnt.UUID].ConfigTOML = "modified"

		info, err := manager.GetTenant(ctx, tnt.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.ConfigTOML != "modified" {
			t.Errorf("got ConfigTOML %q, want %q", info.ConfigTOML, "modified")
		}
	})

	t.Run("returns error for non-existent tenant", func(t *testing.T) {
		_, err := manager.GetTenant(ctx, uuid.New())
		if err != tenantstore.ErrTenantNotFound {
			t.Errorf("got error %v, want ErrTenantNotFound", err)
		}
	})

	t.Run("handles tenant without config", func(t *testing.T) {
		noConfigTenant := &tenantstore.Tenant{
			UUID:   uuid.New(),
			Status: tenantstore.TenantStatusPending,
		}
		store.tenants[noConfigTenant.UUID] = noConfigTenant

		info, err := manager.GetTenant(ctx, noConfigTenant.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.ConfigTOML != "" {
			t.Errorf("got ConfigTOML %q, want empty", info.ConfigTOML)
		}
	})
}

func TestTenantManager_GetTenants(t *testing.T) {
	ctx := context.Background()
	store := newMockTenantStore()
	manager := NewTenantManager(store)

	tenant1 := &tenantstore.Tenant{UUID: uuid.New(), Status: tenantstore.TenantStatusActive}
	tenant2 := &tenantstore.Tenant{UUID: uuid.New(), Status: tenantstore.TenantStatusActive}
	suspended := &tenantstore.Tenant{UUID: uuid.New(), Status: tenantstore.TenantStatusSuspended}
	store.tenants[tenant1.UUID] = tenant1
	store.tenants[tenant2.UUID] = tenant2
	store.tenants[suspended.UUID] = suspended

	t.Run("loads multiple tenants", func(t *testing.T) {
		infos, err := manager.GetTenants(ctx, []uuid.UUID{tenant1.UUID, tenant2.UUID})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(infos) != 2 {
			t.Errorf("got %d tenants, want 2", len(infos))
		}
	})

	t.Run("skips non-existent tenants", func(t *testing.T) {
		nonExistent := uuid.New()
		infos, err := manager.GetTenants(ctx, []uuid.UUID{tenant1.UUID, nonExistent})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(infos) != 1 {
			t.Errorf("got %d tenants, want 1", len(infos))
		}
		if _, ok := infos[tenant1.UUID]; !ok {
			t.Error("expected tenant1 in results")
		}
	})

	t.Run("skips suspended tenants", func(t *testing.T) {
		infos, err := manager.GetTenants(ctx, []uuid.UUID{tenant1.UUID, suspended.UUID})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(infos) != 1 {
			t.Errorf("got %d tenants, want 1", len(infos))
		}
		if _, ok := infos[suspended.UUID]; ok {
			t.Error("suspended tenant must not be returned")
		}
	})
}

func TestTenantManager_ListTenantOptions(t *testing.T) {
	ctx := context.Background()
	store := newMockTenantStore()
	manager := NewTenantManager(store)

	tenantAID := "z-prod"
	tenantADisplayName := "Zeta Prod"
	tenantA := &tenantstore.Tenant{
		UUID:        uuid.New(),
		ID:          &tenantAID,
		DisplayName: &tenantADisplayName,
		Status:      tenantstore.TenantStatusActive,
	}
	tenantBID := "a-prod"
	tenantBDisplayName := "Alpha Prod"
	tenantB := &tenantstore.Tenant{
		UUID:        uuid.New(),
		ID:          &tenantBID,
		DisplayName: &tenantBDisplayName,
		Status:      tenantstore.TenantStatusActive,
	}
	configuringID := "draft"
	store.tenants[tenantA.UUID] = tenantA
	store.tenants[tenantB.UUID] = tenantB
	configuringUUID := uuid.New()
	store.tenants[configuringUUID] = &tenantstore.Tenant{
		UUID:   configuringUUID,
		ID:     &configuringID,
		Status: tenantstore.TenantStatusConfiguring,
	}

	options, err := manager.ListTenantOptions(ctx)
	if err != nil {
		t.Fatalf("ListTenantOptions: %v", err)
	}
	if len(options) != 2 {
		t.Fatalf("got %d options, want 2: %+v", len(options), options)
	}
	if options[0].Label != "a-prod - Alpha Prod" {
		t.Errorf("first option label = %q", options[0].Label)
	}
	if options[0].QueryValue != tenantBID {
		t.Errorf("first option query value = %q", options[0].QueryValue)
	}
	if options[1].Label != "z-prod - Zeta Prod" {
		t.Errorf("second option label = %q", options[1].Label)
	}
}

func TestTenantManager_GetTenantReloadsActiveConfig(t *testing.T) {
	ctx := context.Background()
	store := newMockTenantStore()
	manager := NewTenantManager(store)

	tnt := &tenantstore.Tenant{UUID: uuid.New(), Status: tenantstore.TenantStatusActive}
	store.tenants[tnt.UUID] = tnt
	store.configs[tnt.UUID] = &tenantstore.TenantConfig{
		TenantUUID: tnt.UUID,
		ConfigTOML: "original",
		Version:    1,
	}

	_, err := manager.GetTenant(ctx, tnt.UUID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	store.configs[tnt.UUID].ConfigTOML = "modified"

	info, err := manager.GetTenant(ctx, tnt.UUID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if info.ConfigTOML != "modified" {
		t.Errorf("got ConfigTOML %q, want %q", info.ConfigTOML, "modified")
	}
}

func TestTenantManager_ResolveTenant(t *testing.T) {
	store := newMockTenantStore()
	manager := NewTenantManager(store)

	tenantID := "pdx-prod"
	tnt := &tenantstore.Tenant{
		UUID:   uuid.New(),
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	}
	store.tenants[tnt.UUID] = tnt

	t.Run("resolves by UUID string", func(t *testing.T) {
		info, err := manager.ResolveTenant(context.Background(), tnt.UUID.String())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.Tenant.UUID != tnt.UUID {
			t.Errorf("got UUID %v, want %v", info.Tenant.UUID, tnt.UUID)
		}
	})

	t.Run("resolves by human-readable ID", func(t *testing.T) {
		info, err := manager.ResolveTenant(context.Background(), "pdx-prod")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.Tenant.UUID != tnt.UUID {
			t.Errorf("got UUID %v, want %v", info.Tenant.UUID, tnt.UUID)
		}
	})

	t.Run("returns error for non-existent identifier", func(t *testing.T) {
		_, err := manager.ResolveTenant(context.Background(), "no-such-tenant")
		if err == nil {
			t.Fatal("expected error for non-existent tenant")
		}
	})

	t.Run("returns error for non-existent UUID", func(t *testing.T) {
		_, err := manager.ResolveTenant(context.Background(), uuid.New().String())
		if err == nil {
			t.Fatal("expected error for non-existent UUID")
		}
	})

	for _, status := range []tenantstore.TenantStatus{
		tenantstore.TenantStatusSuspended,
		tenantstore.TenantStatusConfiguring,
		tenantstore.TenantStatusDeleted,
	} {
		t.Run("rejects "+string(status)+" tenant", func(t *testing.T) {
			inactiveID := "inactive-" + string(status)
			inactive := &tenantstore.Tenant{
				UUID:   uuid.New(),
				ID:     &inactiveID,
				Status: status,
			}
			store.tenants[inactive.UUID] = inactive

			for _, identifier := range []string{inactive.UUID.String(), inactiveID} {
				_, err := manager.ResolveTenant(t.Context(), identifier)
				if !errors.Is(err, tenantstore.ErrTenantNotFound) {
					t.Errorf("ResolveTenant(%q) error = %v, want ErrTenantNotFound", identifier, err)
				}
			}
		})
	}

	t.Run("rejects soft-deleted active tenant", func(t *testing.T) {
		deletedAt := time.Now()
		deletedID := "soft-deleted"
		deleted := &tenantstore.Tenant{
			UUID:      uuid.New(),
			ID:        &deletedID,
			Status:    tenantstore.TenantStatusActive,
			DeletedAt: &deletedAt,
		}
		store.tenants[deleted.UUID] = deleted

		_, err := manager.ResolveTenant(t.Context(), deletedID)
		if !errors.Is(err, tenantstore.ErrTenantNotFound) {
			t.Fatalf("ResolveTenant() error = %v, want ErrTenantNotFound", err)
		}
	})
}

func TestTenantManager_GetTenantByID(t *testing.T) {
	store := newMockTenantStore()
	manager := NewTenantManager(store)

	tenantID := "pdx-prod"
	tnt := &tenantstore.Tenant{
		UUID:   uuid.New(),
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	}
	store.tenants[tnt.UUID] = tnt
	store.configs[tnt.UUID] = &tenantstore.TenantConfig{
		TenantUUID: tnt.UUID,
		ConfigTOML: "datacenter = \"pdx\"",
	}

	t.Run("loads tenant by ID", func(t *testing.T) {
		info, err := manager.GetTenantByID(context.Background(), "pdx-prod")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.Tenant.UUID != tnt.UUID {
			t.Errorf("got UUID %v, want %v", info.Tenant.UUID, tnt.UUID)
		}
		if info.ConfigTOML != "datacenter = \"pdx\"" {
			t.Errorf("got ConfigTOML %q, want %q", info.ConfigTOML, "datacenter = \"pdx\"")
		}
	})

	t.Run("reloads by ID on second call", func(t *testing.T) {
		store.getByIDCalls = 0

		_, err := manager.GetTenantByID(context.Background(), "pdx-prod")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if store.getByIDCalls != 1 {
			t.Fatalf("expected 1 GetByID call, got %d", store.getByIDCalls)
		}

		info, err := manager.GetTenantByID(context.Background(), "pdx-prod")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.ConfigTOML != "datacenter = \"pdx\"" {
			t.Errorf("got ConfigTOML %q, want %q", info.ConfigTOML, "datacenter = \"pdx\"")
		}
		if store.getByIDCalls != 2 {
			t.Errorf("expected 2 GetByID calls, got %d", store.getByIDCalls)
		}
	})

	t.Run("returns error for non-existent ID", func(t *testing.T) {
		_, err := manager.GetTenantByID(context.Background(), "no-such-id")
		if err == nil {
			t.Fatal("expected error for non-existent ID")
		}
	})
}

func TestTenantManager_DynamicUIBuilder(t *testing.T) {
	ctx := context.Background()
	store := newMockTenantStore()

	manager := NewTenantManager(store, WithDynamicUIBuilder(
		moduleloader.WithAdditionalModuleSpec(fakeUIModuleSpec("dynamic-mod", "dynamic")),
	))

	tenantID := "test-tenant"
	tnt := &tenantstore.Tenant{
		UUID:   uuid.New(),
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	}
	store.tenants[tnt.UUID] = tnt
	store.configs[tnt.UUID] = &tenantstore.TenantConfig{
		TenantUUID: tnt.UUID,
		ConfigTOML: `[modules.dynamic-mod]`,
		Version:    1,
	}

	t.Run("builds UIRegistry from TOML during loadTenantConfig", func(t *testing.T) {
		info, err := manager.GetTenant(ctx, tnt.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.UIRegistry == nil {
			t.Fatal("expected UIRegistry to be set on TenantInfo")
		}
		items := info.UIRegistry.GetNavItems(nil)
		if !slices.ContainsFunc(items, func(item tenant.NavItem) bool {
			return item.ID == "dynamic"
		}) {
			t.Errorf("got items %v, want dynamic nav item", items)
		}
	})

	t.Run("skips builder when no config", func(t *testing.T) {
		noConfigTenant := &tenantstore.Tenant{
			UUID:   uuid.New(),
			Status: tenantstore.TenantStatusPending,
		}
		store.tenants[noConfigTenant.UUID] = noConfigTenant

		info, err := manager.GetTenant(ctx, noConfigTenant.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.UIRegistry == nil {
			t.Fatal("expected non-nil UIRegistry")
		}
		if names := moduleNamesWithoutCore(info.UIRegistry); len(names) != 0 {
			t.Errorf("expected no tenant module UI, got module names %v", names)
		}
	})

	t.Run("skips fake module when section is absent", func(t *testing.T) {
		otherConfigTenantID := "other-config"
		otherConfigTenant := &tenantstore.Tenant{
			UUID:   uuid.New(),
			ID:     &otherConfigTenantID,
			Status: tenantstore.TenantStatusActive,
		}
		store.tenants[otherConfigTenant.UUID] = otherConfigTenant
		store.configs[otherConfigTenant.UUID] = &tenantstore.TenantConfig{
			TenantUUID: otherConfigTenant.UUID,
			ConfigTOML: `datacenter = "pdx"`,
			Version:    1,
		}

		info, err := manager.GetTenant(ctx, otherConfigTenant.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if slices.Contains(info.UIRegistry.ModuleNames(), "dynamic-mod") {
			t.Fatal("dynamic-mod UI should not load without [modules.dynamic-mod]")
		}
	})

	t.Run("returns core-only registry when builder not enabled", func(t *testing.T) {
		managerNoBuilder := NewTenantManager(store)

		info, err := managerNoBuilder.GetTenant(ctx, tnt.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.UIRegistry == nil {
			t.Fatal("expected non-nil UIRegistry")
		}
		if names := moduleNamesWithoutCore(info.UIRegistry); len(names) != 0 {
			t.Errorf("expected no tenant module UI, got module names %v", names)
		}
	})
}

func TestTenantManager_StaticUIRegistry(t *testing.T) {
	ctx := context.Background()

	staticReg := tenant.NewUIRegistry()
	staticReg.Register(&tenant.ModuleUI{
		ModuleName: "static-mod",
		NavItems:   []tenant.NavItem{{ID: "static", Label: "Static"}},
	})

	newManager := func(store *mockTenantStore) *TenantManager {
		return NewTenantManager(store,
			WithStaticModules(staticReg),
			WithDynamicUIBuilder(
				moduleloader.WithAdditionalModuleSpec(fakeUIModuleSpec("dynamic-mod", "dynamic")),
			),
		)
	}

	t.Run("named tenant gets dynamic only", func(t *testing.T) {
		store := newMockTenantStore()
		manager := newManager(store)

		namedID := "pdx-prod"
		tnt := &tenantstore.Tenant{
			UUID:   uuid.New(),
			ID:     &namedID,
			Status: tenantstore.TenantStatusActive,
		}
		store.tenants[tnt.UUID] = tnt
		store.configs[tnt.UUID] = &tenantstore.TenantConfig{
			TenantUUID: tnt.UUID,
			ConfigTOML: `[modules.dynamic-mod]`,
			Version:    1,
		}

		info, err := manager.GetTenant(ctx, tnt.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		names := moduleNamesWithoutCore(info.UIRegistry)
		slices.Sort(names)
		// featureflags and noderegistry load on every tenant.
		wantNames := []string{"dynamic-mod", "featureflags", "noderegistry"}
		if !slices.Equal(names, wantNames) {
			t.Errorf("got module names %v, want %v", names, wantNames)
		}

		if items := info.UIRegistry.GetNavItems(nil); !hasTopNavItem(items, "dynamic") || hasTopNavItem(items, "static") {
			t.Errorf("got nav items %v, want dynamic only", items)
		}
	})

	t.Run("default tenant without config still gets static", func(t *testing.T) {
		store := newMockTenantStore()
		manager := newManager(store)

		defaultID := tenant.DefaultTenantID
		tnt := &tenantstore.Tenant{
			UUID:   uuid.New(),
			ID:     &defaultID,
			Status: tenantstore.TenantStatusActive,
		}
		store.tenants[tnt.UUID] = tnt

		info, err := manager.GetTenant(ctx, tnt.UUID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if items := info.UIRegistry.GetNavItems(nil); !hasTopNavItem(items, "static") || hasTopNavItem(items, "dynamic") {
			t.Errorf("got nav items %v, want static only", items)
		}
	})
}

func TestTenantManager_GetTenantAlwaysReloadsConfig(t *testing.T) {
	ctx := context.Background()
	store := newMockTenantStore()
	manager := NewTenantManager(store)

	tenant1 := &tenantstore.Tenant{UUID: uuid.New(), Status: tenantstore.TenantStatusActive}
	store.tenants[tenant1.UUID] = tenant1
	store.configs[tenant1.UUID] = &tenantstore.TenantConfig{
		TenantUUID: tenant1.UUID,
		ConfigTOML: "original",
		Version:    1,
	}

	info1, _ := manager.GetTenant(ctx, tenant1.UUID)
	if info1.ConfigTOML != "original" {
		t.Errorf("got ConfigTOML %q, want %q", info1.ConfigTOML, "original")
	}

	store.configs[tenant1.UUID].ConfigTOML = "modified"

	info2, _ := manager.GetTenant(ctx, tenant1.UUID)
	if info2.ConfigTOML != "modified" {
		t.Errorf("got ConfigTOML %q, want %q", info2.ConfigTOML, "modified")
	}
}

func TestTenantManager_GetDynamicConfigSnapshot(t *testing.T) {
	t.Parallel()

	store := newMockTenantStore()
	tenantID := "tenant-a"
	tnt := &tenantstore.Tenant{
		UUID:   uuid.New(),
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	}
	store.tenants[tnt.UUID] = tnt
	store.configs[tnt.UUID] = &tenantstore.TenantConfig{
		ID:         42,
		TenantUUID: tnt.UUID,
		ConfigTOML: "[modules.slurm]",
		ConfigSHA:  "sha-42",
		Version:    1,
	}

	manager := NewTenantManager(store)

	snapshot, err := manager.GetDynamicConfigSnapshot(t.Context(), tenantID)
	if err != nil {
		t.Fatalf("GetDynamicConfigSnapshot() error = %v", err)
	}
	if snapshot.ConfigTOML != "[modules.slurm]" {
		t.Errorf("ConfigTOML = %q, want [modules.slurm]", snapshot.ConfigTOML)
	}
	if snapshot.ConfigID != 42 {
		t.Errorf("ConfigID = %d, want 42", snapshot.ConfigID)
	}
	if snapshot.ConfigSHA != "sha-42" {
		t.Errorf("ConfigSHA = %q, want sha-42", snapshot.ConfigSHA)
	}

	tnt.Status = tenantstore.TenantStatusSuspended
	_, err = manager.GetDynamicConfigSnapshot(t.Context(), tenantID)
	if !errors.Is(err, tenantstore.ErrTenantNotFound) {
		t.Fatalf("suspended tenant error = %v, want ErrTenantNotFound", err)
	}
}

func TestTenantManager_GetDynamicConfigSnapshotByRef(t *testing.T) {
	t.Parallel()

	store := newMockTenantStore()
	tenantID := "tenant-a"
	tnt := &tenantstore.Tenant{
		UUID:   uuid.New(),
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	}
	store.tenants[tnt.UUID] = tnt
	store.configs[tnt.UUID] = &tenantstore.TenantConfig{
		ID:         42,
		TenantUUID: tnt.UUID,
		ConfigTOML: "[modules.slurm]",
		ConfigSHA:  "sha-42",
		Version:    1,
	}

	manager := NewTenantManager(store)
	snapshot, err := manager.GetDynamicConfigSnapshotByRef(t.Context(), tenantID, tenant.ConfigRef{
		ConfigID:  42,
		ConfigSHA: "sha-42",
	})
	if err != nil {
		t.Fatalf("GetDynamicConfigSnapshotByRef() error = %v", err)
	}
	if snapshot.ConfigTOML != "[modules.slurm]" {
		t.Errorf("ConfigTOML = %q, want [modules.slurm]", snapshot.ConfigTOML)
	}
	if snapshot.ConfigID != 42 {
		t.Errorf("ConfigID = %d, want 42", snapshot.ConfigID)
	}
	if snapshot.ConfigSHA != "sha-42" {
		t.Errorf("ConfigSHA = %q, want sha-42", snapshot.ConfigSHA)
	}

	t.Run("requires config ID", func(t *testing.T) {
		_, err := manager.GetDynamicConfigSnapshotByRef(t.Context(), tenantID, tenant.ConfigRef{})
		if err == nil || !strings.Contains(err.Error(), "config ID is required") {
			t.Fatalf("GetDynamicConfigSnapshotByRef() error = %v, want config ID required", err)
		}
	})

	t.Run("rejects SHA mismatch", func(t *testing.T) {
		_, err := manager.GetDynamicConfigSnapshotByRef(t.Context(), tenantID, tenant.ConfigRef{
			ConfigID:  42,
			ConfigSHA: "wrong-sha",
		})
		if err == nil || !strings.Contains(err.Error(), "config SHA mismatch") {
			t.Fatalf("GetDynamicConfigSnapshotByRef() error = %v, want SHA mismatch", err)
		}
	})

	t.Run("wraps missing config", func(t *testing.T) {
		_, err := manager.GetDynamicConfigSnapshotByRef(t.Context(), tenantID, tenant.ConfigRef{
			ConfigID: 99,
		})
		if !errors.Is(err, tenantstore.ErrConfigNotFound) {
			t.Fatalf("GetDynamicConfigSnapshotByRef() error = %v, want ErrConfigNotFound", err)
		}
		if !strings.Contains(err.Error(), `failed to get config 99 for tenant "tenant-a"`) {
			t.Fatalf("GetDynamicConfigSnapshotByRef() error = %v, want wrapped config lookup context", err)
		}
	})

	t.Run("allows configuring tenant smoke-test config", func(t *testing.T) {
		configuringID := "tenant-configuring"
		configuring := &tenantstore.Tenant{
			UUID:   uuid.New(),
			ID:     &configuringID,
			Status: tenantstore.TenantStatusConfiguring,
		}
		store.tenants[configuring.UUID] = configuring
		store.configs[configuring.UUID] = &tenantstore.TenantConfig{
			ID:         43,
			TenantUUID: configuring.UUID,
			ConfigTOML: "[modules.history]",
			ConfigSHA:  "sha-43",
		}

		got, err := manager.GetDynamicConfigSnapshotByRef(t.Context(), configuringID, tenant.ConfigRef{
			ConfigID:  43,
			ConfigSHA: "sha-43",
		})
		if err != nil {
			t.Fatalf("GetDynamicConfigSnapshotByRef() error = %v", err)
		}
		if got.ConfigID != 43 {
			t.Errorf("ConfigID = %d, want 43", got.ConfigID)
		}
	})

	t.Run("rejects suspended tenant config", func(t *testing.T) {
		suspendedID := "tenant-suspended"
		suspended := &tenantstore.Tenant{
			UUID:   uuid.New(),
			ID:     &suspendedID,
			Status: tenantstore.TenantStatusSuspended,
		}
		store.tenants[suspended.UUID] = suspended
		store.configs[suspended.UUID] = &tenantstore.TenantConfig{
			ID:         44,
			TenantUUID: suspended.UUID,
			ConfigTOML: "[modules.history]",
			ConfigSHA:  "sha-44",
		}

		_, err := manager.GetDynamicConfigSnapshotByRef(t.Context(), suspendedID, tenant.ConfigRef{
			ConfigID:  44,
			ConfigSHA: "sha-44",
		})
		if !errors.Is(err, tenantstore.ErrTenantNotFound) {
			t.Fatalf("GetDynamicConfigSnapshotByRef() error = %v, want ErrTenantNotFound", err)
		}
	})
}

func TestTenantManager_DeactivateTenant(t *testing.T) {
	tenantID := "tenant-a"
	tnt := &tenantstore.Tenant{UUID: uuid.New(), ID: &tenantID, Status: tenantstore.TenantStatusActive}
	store := newMockTenantStore()
	store.tenants[tnt.UUID] = tnt
	manager := NewTenantManager(store)

	for attempt := 0; attempt < 2; attempt++ {
		if err := manager.DeactivateTenant(t.Context(), tnt.UUID); err != nil {
			t.Fatalf("attempt %d DeactivateTenant() error = %v", attempt+1, err)
		}
	}

	if tnt.Status != tenantstore.TenantStatusSuspended {
		t.Errorf("tenant status = %q, want %q", tnt.Status, tenantstore.TenantStatusSuspended)
	}
}
