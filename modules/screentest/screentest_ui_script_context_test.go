// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type screenTestCancelDependencyStore struct {
	store.Store
	cancel context.CancelFunc
}

func (s *screenTestCancelDependencyStore) GetLatestVersionOfScript(ctx context.Context, name string) (*scriptrt.Script, error) {
	if name == "repair.star" {
		s.cancel()
	}
	return s.Store.GetLatestVersionOfScript(ctx, name)
}

func TestHandleScreenTestFormPreservesScriptContext(t *testing.T) {
	logger := slogt.New(t)
	registrationModule := &Module{config: &ModuleConfig{}}
	runtime := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(registrationModule.Doc(), func() scriptrt.StarDict {
			return registrationModule.ToStarDict()
		}, registrationModule.StarTypes()...)),
	))
	pool := dbtest.NewMaestroTestDB(t)
	db, cleanup, err := pgxstore.NewPGXStore(t.Context(), pool.Config().ConnString(), runtime, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	db.SetTenantRuntimeBuilder(func(context.Context, string) (*scriptrt.Runtime, error) {
		return runtime, nil
	})

	activeTenant, otherTenant := uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{activeTenant, tenant.DefaultTenantUUID, otherTenant} {
		if _, insertErr := pool.Exec(t.Context(), `INSERT INTO tenants (uuid, id, status)
			VALUES (@uuid, @id, 'active') ON CONFLICT (uuid) DO NOTHING`,
			pgx.NamedArgs{"uuid": id, "id": "test-" + id.String()}); insertErr != nil {
			t.Fatal(insertErr)
		}
	}
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), activeTenant.String())
	addScript := func(name, contents string) *scriptrt.Script {
		t.Helper()
		script, addErr := db.AddNewScript(ctx, name, contents, store.DefaultUser)
		if addErr != nil {
			t.Fatal(addErr)
		}
		return script
	}
	repair := addScript("repair.star", "def latest_verification():\n    return True\n")
	verification := addScript("verification.star", "load(\"repair.star\", \"latest_verification\")\ndef verify():\n    return latest_verification()\n")
	root := addScript("screen.star", "load(\"verification.star\", \"verify\")\ndef tenant_screen():\n    return verify()\nscreentest.validator(register_workflow(tenant_screen))\n")
	for _, edge := range []struct {
		dependent  *scriptrt.Script
		dependency *scriptrt.Script
	}{{root, verification}, {verification, repair}} {
		if dependencyErr := db.InsertScriptDependencies(ctx, edge.dependent.ID, []scriptrt.DependencyEdge{{
			Name: edge.dependency.Name, DependencyScriptID: edge.dependency.ID,
		}}, store.DefaultUser); dependencyErr != nil {
			t.Fatal(dependencyErr)
		}
	}
	session, err := scriptrt.LoadScriptWithPinnedDependencies(ctx, runtime, db, root)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.PersistEntrypoints(ctx, db, session); err != nil {
		t.Fatal(err)
	}

	for _, conflictTenant := range []uuid.UUID{tenant.DefaultTenantUUID, otherTenant} {
		conflictCtx := tenantcontext.WithTenantUUIDInContext(t.Context(), conflictTenant.String())
		if _, err := db.AddNewScript(conflictCtx, repair.Name, "old_value = True\n", store.DefaultUser); err != nil {
			t.Fatal(err)
		}
		for _, cancelDependency := range []bool{false, true} {
			name := conflictTenant.String()
			if cancelDependency {
				name += "/canceled"
			}
			t.Run(name, func(t *testing.T) {
				requestCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				var mainStore store.Store = db
				if cancelDependency {
					mainStore = &screenTestCancelDependencyStore{Store: db, cancel: cancel}
				}
				retries := 1
				module := &Module{
					logger:  logger,
					config:  &ModuleConfig{MaxParallelTests: 10, RetryAttempts: &retries},
					Runtime: runtime, mainStore: mainStore,
				}
				request := httptest.NewRequest(http.MethodGet, "/screen-test/new", nil).WithContext(requestCtx)
				response := httptest.NewRecorder()
				module.handleScreenTestForm(response, request)
				if cancelDependency {
					if requestCtx.Err() != context.Canceled {
						t.Fatal("nested dependency lookup did not cancel the request")
					}
					body := response.Body.String()
					if response.Code != http.StatusInternalServerError || !strings.Contains(body, "Failed to fetch available entrypoints") {
						t.Fatalf("response = (%d, %q), want 500 with generic entrypoints error", response.Code, body)
					}
					if strings.Contains(body, context.Canceled.Error()) {
						t.Fatalf("response exposes internal error: %q", body)
					}
					return
				}
				if response.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200: %s", response.Code, response.Body.String())
				}
				if !strings.Contains(response.Body.String(), `data-available-entrypoints=`) || !strings.Contains(response.Body.String(), "screen.star:screen_test_tenant_screen") {
					t.Fatalf("form does not contain the tenant entrypoint: %s", response.Body.String())
				}
			})
		}
	}
}
