// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptbundleplan

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptruntimedigest"
)

type fakeStateReader struct {
	snapshot scriptbundle.Snapshot
	err      error
}

func (f fakeStateReader) ReadBundleSnapshot(context.Context, uuid.UUID) (scriptbundle.Snapshot, error) {
	return f.snapshot, f.err
}

func TestPlannerReturnsDeterministicDiff(t *testing.T) {
	payload := testPayload([]string{"needed"})
	aHash := scriptrt.ContentsToHash("a = 1\n")
	bHash := scriptrt.ContentsToHash("load(\"a.star\", \"a\")\nb = a\n")
	state := fakeStateReader{snapshot: scriptbundle.Snapshot{
		Generation: 9,
		ConfigTOML: stringPointer(""),
		Scripts: []scriptbundle.CurrentScript{
			{Name: "remote.star", ContentsSHA256: scriptrt.ContentsToHash("remote = 1\n")},
			{Name: "b.star", ContentsSHA256: bHash, Dependencies: map[string]string{
				"a.star": scriptrt.ContentsToHash("old a = 1\n"),
			}},
			{Name: "a.star", ContentsSHA256: aHash},
		},
	}}
	runtime := scriptrt.NewRuntimeWithModules(
		slogt.New(t),
		scriptrt.NewModules(scriptrt.WithModule("needed", emptyModule())),
	)
	tenantUUID := uuid.New()
	var builtTenantUUID uuid.UUID
	var builtConfigTOML string
	planner := New(state, func(_ context.Context, selectedTenantUUID uuid.UUID, configTOML string) (*scriptrt.Runtime, error) {
		builtTenantUUID = selectedTenantUUID
		builtConfigTOML = configTOML
		return runtime, nil
	})

	plan, err := planner.Plan(t.Context(), Target{TenantUUID: tenantUUID, TenantID: "edge"}, payload)
	if err != nil {
		t.Fatal(err)
	}
	if builtTenantUUID != tenantUUID || builtConfigTOML != *state.snapshot.ConfigTOML {
		t.Fatalf("runtime builder inputs = (%v, %q), want (%v, %q)",
			builtTenantUUID, builtConfigTOML, tenantUUID, *state.snapshot.ConfigTOML)
	}
	if !plan.Valid || plan.BaseGeneration != 9 || plan.TenantID != "edge" {
		t.Fatalf("plan header = %+v", plan)
	}
	if !slices.Equal(plan.Create, []string{"new.star"}) {
		t.Fatalf("create = %v", plan.Create)
	}
	if !slices.Equal(plan.Update, []string{"b.star"}) {
		t.Fatalf("update = %v", plan.Update)
	}
	if !slices.Equal(plan.Unchanged, []string{"a.star"}) {
		t.Fatalf("unchanged = %v", plan.Unchanged)
	}
	if !slices.Equal(plan.Remove, []string{"remote.star"}) {
		t.Fatalf("remove = %v", plan.Remove)
	}
	validatedBundle, err := scriptbundle.Validate(t.Context(), payload)
	if err != nil {
		t.Fatal(err)
	}
	runtimeDigest, err := scriptruntimedigest.Compute(*state.snapshot.ConfigTOML)
	if err != nil {
		t.Fatal(err)
	}
	wantIdentity := scriptbundle.ReleaseIdentity{
		BundleDigest:        validatedBundle.Digest,
		ScriptRuntimeDigest: scriptbundle.Digest(fmt.Sprintf("%x", runtimeDigest)),
	}
	if plan.ReleaseIdentity != wantIdentity {
		t.Fatalf("release identity = %+v, want %+v", plan.ReleaseIdentity, wantIdentity)
	}
}

func TestPlanUploadPreservesOmissionsWithoutChangingExactPlanning(t *testing.T) {
	library := "value = 1\n"
	manual := "load(\"library.star\", \"value\")\nresult = value\n"
	notes := "note = 1\n\n"
	state := fakeStateReader{snapshot: scriptbundle.Snapshot{
		Generation: 4, ConfigTOML: stringPointer(""),
		Scripts: []scriptbundle.CurrentScript{
			{Name: "library.star", Content: library, ContentsSHA256: scriptrt.ContentsToHash(library)},
			{Name: "manual.star", Content: manual, ContentsSHA256: scriptrt.ContentsToHash(manual), Dependencies: map[string]string{"library.star": scriptrt.ContentsToHash(library)}},
			{Name: "notes.star", Content: notes, ContentsSHA256: scriptrt.ContentsToHash(notes)},
		},
	}}
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest:      scriptbundle.ScriptBundleManifest{SchemaVersion: scriptbundle.ManifestSchemaVersion},
		Files:         []scriptbundle.ScriptBundleFile{{Path: "scripts/library.star", Content: "value = 2\n"}},
	}
	planner := New(state, func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
		return scriptrt.NewRuntime(slogt.New(t)), nil
	})
	target := Target{TenantUUID: uuid.New()}
	exact, err := planner.Plan(t.Context(), target, payload)
	if err != nil || !slices.Equal(exact.Remove, []string{"manual.star", "notes.star"}) {
		t.Fatalf("exact plan = %+v, error = %v", exact, err)
	}
	upload, err := planner.PlanUpload(t.Context(), target, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !upload.Valid || upload.Remove == nil || len(upload.Remove) != 0 ||
		!slices.Equal(upload.Update, []string{"library.star", "manual.star"}) ||
		!slices.Equal(upload.Unchanged, []string{"notes.star"}) || upload.BaseGeneration != 4 {
		t.Fatalf("upload plan = %+v", upload)
	}
	if upload.ReleaseIdentity == exact.ReleaseIdentity {
		t.Fatal("upload plan identity does not include retained scripts")
	}
	payload.Files[0].Content = "other_value = 2\n"
	broken, err := planner.PlanUpload(t.Context(), target, payload)
	if err != nil {
		t.Fatal(err)
	}
	if broken.Valid || len(broken.Diagnostics) == 0 || !strings.Contains(broken.Diagnostics[0].Message, "manual.star") {
		t.Fatalf("plan failed to validate the retained dependent: %+v", broken)
	}
}

func TestPlanUploadRemovesOmissionsWhenTenantEnablesIt(t *testing.T) {
	library := "value = 1\n"
	notes := "note = 1\n"
	state := fakeStateReader{snapshot: scriptbundle.Snapshot{
		Generation: 4, ConfigTOML: stringPointer("uploads_remove_omitted_scripts = true\n"),
		Scripts: []scriptbundle.CurrentScript{
			{Name: "library.star", Content: library, ContentsSHA256: scriptrt.ContentsToHash(library)},
			{Name: "notes.star", Content: notes, ContentsSHA256: scriptrt.ContentsToHash(notes)},
		},
	}}
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest:      scriptbundle.ScriptBundleManifest{SchemaVersion: scriptbundle.ManifestSchemaVersion},
		Files:         []scriptbundle.ScriptBundleFile{{Path: "scripts/library.star", Content: "value = 2\n"}},
	}
	planner := New(state, func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
		return scriptrt.NewRuntime(slogt.New(t)), nil
	})
	target := Target{TenantUUID: uuid.New()}
	exact, err := planner.Plan(t.Context(), target, payload)
	if err != nil {
		t.Fatal(err)
	}
	upload, err := planner.PlanUpload(t.Context(), target, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !upload.Valid || !slices.Equal(upload.Remove, []string{"notes.star"}) ||
		!slices.Equal(upload.Update, []string{"library.star"}) || upload.ReleaseIdentity != exact.ReleaseIdentity {
		t.Fatalf("upload plan = %+v, exact plan = %+v", upload, exact)
	}
}

func TestPlannerReportsMissingRequiredModule(t *testing.T) {
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{ConfigTOML: stringPointer("")}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	plan, err := planner.Plan(t.Context(), Target{TenantUUID: uuid.New()}, testPayload([]string{"needed"}))
	if err != nil {
		t.Fatal(err)
	}
	if plan.Valid || len(plan.Diagnostics) != 1 || plan.Diagnostics[0].Code != "required_module_missing" {
		t.Fatalf("plan compatibility = %+v", plan)
	}
}

func TestPlannerCollectsIndependentFailuresAndSkipsFailedDependencies(t *testing.T) {
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
		},
		Files: []scriptbundle.ScriptBundleFile{
			{Path: "scripts/broken.star", Content: "value = missing_module.call()\n"},
			{Path: "scripts/dependent.star", Content: "load(\"broken.star\", \"value\")\n"},
			{Path: "scripts/healthy.star", Content: "value = 1\n"},
			{Path: "scripts/other.star", Content: "value = another_missing_module.call()\n"},
			{Path: "scripts/transitive.star", Content: "load(\"dependent.star\", \"value\")\n"},
		},
	}
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{
			ConfigTOML: stringPointer(""),
			Scripts:    []scriptbundle.CurrentScript{{Name: "removed.star", HasTrafficPolicy: true}},
		}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	plan, err := planner.Plan(t.Context(), Target{TenantUUID: uuid.New()}, payload)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Valid || len(plan.Diagnostics) != 5 {
		t.Fatalf("plan = %+v", plan)
	}
	wantMessages := []string{
		`script "broken.star" failed validation:`,
		`script "dependent.star" was not validated because dependencies failed: broken.star`,
		`script "other.star" failed validation:`,
		`script "transitive.star" was not validated because dependencies failed: dependent.star`,
	}
	for i, want := range wantMessages {
		diagnostic := plan.Diagnostics[i]
		if diagnostic.Code != "script_validation_failed" || !strings.HasPrefix(diagnostic.Message, want) {
			t.Fatalf("diagnostic %d = %+v, want %q", i, diagnostic, want)
		}
	}
	if plan.Diagnostics[4].Code != "traffic_policy_on_removed_script" {
		t.Fatalf("removal diagnostic = %+v", plan.Diagnostics[4])
	}
	if !slices.Equal(plan.Create, []string{"broken.star", "dependent.star", "healthy.star", "other.star", "transitive.star"}) {
		t.Fatalf("create = %v", plan.Create)
	}
}

func TestPlannerSkipsScriptLoadingWithoutRequiredModules(t *testing.T) {
	payload := testPayload([]string{"needed"})
	payload.Files = append(payload.Files, scriptbundle.ScriptBundleFile{
		Path:    "scripts/broken.star",
		Content: "value = needed.call()\n",
	})
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{ConfigTOML: stringPointer("")}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	plan, err := planner.Plan(t.Context(), Target{TenantUUID: uuid.New()}, payload)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Valid || len(plan.Diagnostics) != 1 || plan.Diagnostics[0].Code != "required_module_missing" {
		t.Fatalf("plan diagnostics = %+v", plan.Diagnostics)
	}
}

func TestPlannerPreservesRuntimeBuilderCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{ConfigTOML: stringPointer("")}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			cancel()
			return nil, errors.New("runtime build stopped")
		},
	)

	_, err := planner.Plan(ctx, Target{TenantUUID: uuid.New()}, testPayload(nil))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Plan() error = %v, want context.Canceled", err)
	}
}

func TestPlannerPropagatesTransitiveDependencyChanges(t *testing.T) {
	library := "library = 2\n"
	helper := "load(\"library.star\", \"library\")\nhelper = library\n"
	root := "load(\"helper.star\", \"helper\")\nroot = helper\n"
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
		},
		Files: []scriptbundle.ScriptBundleFile{
			{Path: "scripts/root.star", Content: root},
			{Path: "scripts/helper.star", Content: helper},
			{Path: "scripts/library.star", Content: library},
		},
	}
	state := fakeStateReader{snapshot: scriptbundle.Snapshot{ConfigTOML: stringPointer(""), Scripts: []scriptbundle.CurrentScript{
		{Name: "library.star", ContentsSHA256: scriptrt.ContentsToHash("library = 1\n")},
		{Name: "helper.star", ContentsSHA256: scriptrt.ContentsToHash(helper), Dependencies: map[string]string{
			"library.star": scriptrt.ContentsToHash("library = 1\n"),
		}},
		{Name: "root.star", ContentsSHA256: scriptrt.ContentsToHash(root), Dependencies: map[string]string{
			"helper.star": scriptrt.ContentsToHash(helper),
		}},
	}}}
	planner := New(state, func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
		return scriptrt.NewRuntime(slogt.New(t)), nil
	})

	plan, err := planner.Plan(t.Context(), Target{TenantUUID: uuid.New()}, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(plan.Update, []string{"helper.star", "library.star", "root.star"}) {
		t.Fatalf("update = %v", plan.Update)
	}
	if len(plan.Create) != 0 || len(plan.Unchanged) != 0 || len(plan.Remove) != 0 {
		t.Fatalf("unexpected plan = %+v", plan)
	}
}

func TestPlannerReportsUnchangedExistingScripts(t *testing.T) {
	payload := scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
		},
		Files: []scriptbundle.ScriptBundleFile{{Path: "scripts/a.star", Content: "a = 1\n"}},
	}
	bundle, err := scriptbundle.Validate(t.Context(), payload)
	if err != nil {
		t.Fatal(err)
	}
	tenantUUID := uuid.New()
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{
			Generation: 4,
			ConfigTOML: stringPointer(""),
			Scripts: []scriptbundle.CurrentScript{{
				Name:           "a.star",
				ContentsSHA256: scriptrt.ContentsToHash("a = 1\n"),
			}},
		}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	plan, err := planner.Plan(t.Context(), Target{TenantUUID: tenantUUID}, payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Remove) != 0 {
		t.Fatalf("remove = %v, want empty", plan.Remove)
	}
	if !plan.Valid || plan.BaseGeneration != 4 || plan.ReleaseIdentity.BundleDigest != bundle.Digest ||
		!slices.Equal(plan.Unchanged, []string{"a.star"}) || len(plan.Create) != 0 || len(plan.Update) != 0 {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestPlannerReportsUnpinnedStableDependencies(t *testing.T) {
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{
			ConfigTOML: stringPointer(""),
			StableScriptsWithUnpinnedDependencies: []string{
				"b.star",
				"a.star",
			},
		}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	plan, err := planner.Plan(
		t.Context(),
		Target{TenantUUID: uuid.New()},
		testPayload(nil),
	)
	if err != nil {
		t.Fatal(err)
	}
	want := []Diagnostic{
		{
			Code: "unpinned_dependency_on_stable_script",
			Message: "stable script \"a.star\" has an unpinned dependency; " +
				"clear its traffic policy or select a stable version with pinned dependencies before deploying",
		},
		{
			Code: "unpinned_dependency_on_stable_script",
			Message: "stable script \"b.star\" has an unpinned dependency; " +
				"clear its traffic policy or select a stable version with pinned dependencies before deploying",
		},
	}
	if plan.Valid || !slices.Equal(plan.Diagnostics, want) {
		t.Fatalf("plan diagnostics = %+v, want %+v", plan.Diagnostics, want)
	}
}

func TestPlannerReportsTrafficPolicyOnRemovedScript(t *testing.T) {
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{
			ConfigTOML: stringPointer(""),
			StableScriptsWithUnpinnedDependencies: []string{
				"remote.star",
			},
			Scripts: []scriptbundle.CurrentScript{{
				Name:             "remote.star",
				HasTrafficPolicy: true,
			}},
		}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	plan, err := planner.Plan(
		t.Context(),
		Target{TenantUUID: uuid.New()},
		testPayload(nil),
	)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Valid || !slices.Equal(plan.Remove, []string{"remote.star"}) ||
		len(plan.Diagnostics) != 1 ||
		plan.Diagnostics[0].Code != "traffic_policy_on_removed_script" {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestPlannerClassifiesInvalidInput(t *testing.T) {
	planner := New(
		fakeStateReader{},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) { return nil, errors.New("broken") },
	)

	_, err := planner.Plan(t.Context(), Target{}, scriptbundle.ScriptBundlePayload{})
	if !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("error = %v, want ErrInvalidBundle", err)
	}
}

func TestPlannerRejectsMissingActiveRuntime(t *testing.T) {
	planner := New(
		fakeStateReader{snapshot: scriptbundle.Snapshot{}},
		func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
			t.Fatal("runtime builder called without an active configuration")
			return nil, nil
		},
	)

	_, err := planner.Plan(t.Context(), Target{TenantUUID: uuid.New()}, testPayload(nil))
	if !errors.Is(err, ErrInvalidRuntime) {
		t.Fatalf("Plan() error = %v, want ErrInvalidRuntime", err)
	}
}

func testPayload(requiredModules []string) scriptbundle.ScriptBundlePayload {
	return scriptbundle.ScriptBundlePayload{
		SchemaVersion: scriptbundle.PayloadSchemaVersion,
		Manifest: scriptbundle.ScriptBundleManifest{
			SchemaVersion: scriptbundle.ManifestSchemaVersion,
			Scripts:       scriptbundle.ScriptSelection{Root: "scripts"},
			Compatibility: scriptbundle.ScriptBundleCompatibility{RequiredModules: requiredModules},
		},
		Files: []scriptbundle.ScriptBundleFile{
			{Path: "scripts/new.star", Content: "new = 1\n"},
			{Path: "scripts/b.star", Content: "load(\"a.star\", \"a\")\nb = a\n"},
			{Path: "scripts/a.star", Content: "a = 1\n"},
		},
	}
}

func emptyModule() scriptrt.Module {
	return scriptrt.ModuleFunc("", func() scriptrt.StarDict {
		return scriptrt.StarDict{}
	})
}

func stringPointer(value string) *string {
	return &value
}
