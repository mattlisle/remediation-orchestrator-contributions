// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/hostinventory"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/mcpserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// DynamicConfigGetter fetches dynamic module configuration for a tenant.
type DynamicConfigGetter interface {
	GetDynamicConfigSnapshot(ctx context.Context, tenantID string) (*tenant.ConfigSnapshot, error)
	GetDynamicConfigSnapshotByRef(ctx context.Context, tenantID string, ref tenant.ConfigRef) (*tenant.ConfigSnapshot, error)
}

// ModuleSpecConstructor returns a modules.ModuleSpec given a configuration and
// infrastructure. The resulting modules.ModuleSpec can then be passed into a
// modules.Loader to actually construct the desired module(s).
type ModuleSpecConstructor func(*ParsedTOMLConfig, ModuleInfra) modules.ModuleSpec

// ModuleInfra is modules.Infra plus what stays private to the loader. That is
// the authorizer, the tenant a build is for and the construction options
// tests inject. A new platform service goes on modules.Infra, and a singleton
// one module owns stays in that module's package. A field here needs a reason
// a module must not see it.
type ModuleInfra struct {
	modules.Infra
	// Authorizer wraps each tenant mux into its AuthorizedMux. Modules never
	// see it, since their routes carry scopes through RegisterAuthorizedRoutes.
	Authorizer authz.Authorizer
	// tenantID names the tenant a build is for and labels the loader's own
	// warnings. Activity dispatch and the HTTP mux cache set it on their
	// per-build copy, and the static loader leaves it empty. A module must not
	// see it. A module takes the tenant from each call's context, which carries
	// the identity the caller was authorized as.
	tenantID string
	// Construction-only dependencies tests inject; see ModuleLoadOption.
	constructors map[string]modules.Constructor
}

// NoopModuleInfra returns a ModuleInfra with safe defaults for fields that are
// unavailable inside a workflow context. Modules constructed with this infra
// produce valid starlark bindings; actual work is dispatched via activities to
// the Temporal worker where real infra is available.
func NoopModuleInfra() ModuleInfra {
	infra := ModuleInfra{Infra: modules.NoopInfra()}
	infra.MetadataOnly = true
	return infra
}

type DynamicDefinitionOption func(*dynamicDefinitionOptions)

type dynamicDefinitionOptions struct {
	additionalSpecs []ModuleSpecConstructor
	// skipReporter replaces the reporter of configured modules a tenant build
	// skipped, so a test can read what was reported.
	skipReporter *skipReporter
}

func withSkipReporter(r *skipReporter) DynamicDefinitionOption {
	return func(o *dynamicDefinitionOptions) {
		o.skipReporter = r
	}
}

// skipReporterOrDefault returns the reporter the options name, or one that
// logs to logger and counts on the module loader's meter.
func (o *dynamicDefinitionOptions) skipReporterOrDefault(logger *slog.Logger) *skipReporter {
	if o.skipReporter != nil {
		return o.skipReporter
	}
	return newSkipReporter(logger, otel.Meter(meterScopeModuleLoader))
}

// WithAdditionalModuleSpec adds a dynamic module spec that receives the parsed
// TOML config and infrastructure dependencies.
func WithAdditionalModuleSpec(specFn ModuleSpecConstructor) DynamicDefinitionOption {
	return func(o *dynamicDefinitionOptions) {
		o.additionalSpecs = append(o.additionalSpecs, specFn)
	}
}

// legacyWorkflowNames maps each bare workflow name a registered module
// declares to its "module/func" form. Modules that register bare names, and
// in-flight executions whose history froze a bare type name, are rewritten
// through this map before splitting so they route under the dynamic
// dispatcher. Names that already contain a slash miss the map and dispatch
// unchanged.
//
// A bare name declared by two modules would route to whichever came last, so
// it panics instead: this runs once at startup, and failing the process beats
// a mis-routed workflow in production.
func legacyWorkflowNames(regs []modules.Registered) map[string]string {
	names := map[string]string{}
	for _, r := range regs {
		for _, bare := range r.LegacyWorkflowNames {
			prefixed := r.Name + "/" + bare
			if existing, ok := names[bare]; ok && existing != prefixed {
				panic(fmt.Sprintf("bare workflow name %q maps to both %q and %q", bare, existing, prefixed))
			}
			names[bare] = prefixed
		}
	}
	return names
}

func parseDynamicDefinitionOptions(opts ...DynamicDefinitionOption) dynamicDefinitionOptions {
	var parsedOpts dynamicDefinitionOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&parsedOpts)
		}
	}
	return parsedOpts
}

// moduleSpecs returns the specs for one config: one per registered
// constructor, one per additional spec, and one per configured table of a
// registered family that has no exact spec.
func moduleSpecs(
	parsed *ParsedTOMLConfig,
	infra ModuleInfra,
	additionalModuleSpecConstructors ...ModuleSpecConstructor,
) []modules.ModuleSpec {
	processHostname := infra.Config.MaestroHostname
	if processHostname != "" {
		parsed.SetMaestroHostname(processHostname)
	}

	infra.WarnUnresolvedName = infra.unresolvedNameWarning(parsed)

	specs := registrySpecs(parsed, infra)
	registered := len(specs)
	specIndexByName := make(map[string]int, len(specs)+len(additionalModuleSpecConstructors))
	for i, spec := range specs {
		specIndexByName[spec.Name] = i
	}
	// The loader keeps one spec per name, so a name defined twice fails its
	// load instead of letting either copy win.
	for _, msc := range additionalModuleSpecConstructors {
		spec := msc(parsed, infra)
		if i, defined := specIndexByName[spec.Name]; defined {
			reason := "names another additional spec"
			if i < registered {
				reason = "shadows a registered module"
			}
			specs[i] = definedTwiceSpec(spec.Name, reason)
			continue
		}
		specIndexByName[spec.Name] = len(specs)
		specs = append(specs, spec)
	}
	return append(specs, registeredFamilySpecs(parsed, infra, specIndexByName)...)
}

// definedTwiceSpec fails the load of an additional spec whose name is already
// taken. The error does not wrap ErrDependencyNotConfigured, so LoadAll
// reports it instead of skipping it.
func definedTwiceSpec(name, reason string) modules.ModuleSpec {
	return modules.ModuleSpec{Name: name, Load: func(*modules.Loader) (modules.ModuleFeatures, error) {
		return modules.ModuleFeatures{}, fmt.Errorf("additional spec %q %s; pick a name no other module uses", name, reason)
	}}
}

// NewModuleSpecNoConfig requires the module to be present in the TOML config
// before loading. Returns ErrDependencyNotConfigured if absent.
func NewModuleSpecNoConfig(
	name string,
	construct func(parsed *ParsedTOMLConfig, infra ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error),
) ModuleSpecConstructor {
	return newModuleSpec(name, false, false, func(parsed *ParsedTOMLConfig, infra ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		if _, ok := parsed.modules[name]; !ok {
			return nil, fmt.Errorf("%w: %q", modules.ErrDependencyNotConfigured, name)
		}
		return construct(parsed, infra, l, w)
	})
}

func newModuleSpec(
	name string,
	isBuiltin bool,
	autoLoaded bool,
	construct func(parsed *ParsedTOMLConfig, infra ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error),
) ModuleSpecConstructor {
	return func(parsed *ParsedTOMLConfig, infra ModuleInfra) modules.ModuleSpec {
		_, configured := parsed.modules[name]
		return modules.ModuleSpec{
			Name:       name,
			Configured: configured,
			Load: func(l *modules.Loader) (modules.ModuleFeatures, error) {
				if infra.Core != nil {
					// Static path: registrations go straight to the process worker,
					// so there is nothing to capture or route.
					mod, err := construct(parsed, infra, l, infra.Core.Worker)
					if err != nil {
						return modules.ModuleFeatures{}, configuredButUnloadable(parsed, name, err)
					}
					return modules.ModuleFeatures{Name: name, Module: mod, IsBuiltin: isBuiltin, AutoLoaded: autoLoaded}, nil
				}
				cw := newCapturingWorker()
				// Dynamic workflows are reflect-invoked by the dispatcher, so
				// captured workflow registrations must use its supported shapes.
				mod, err := construct(parsed, infra, l, cw)
				if err != nil {
					return modules.ModuleFeatures{}, fmt.Errorf("module %q: %w", name, err)
				}
				// A registration outside this spec's namespace is unreachable
				// through the router, and TrimPrefix below would hide that.
				if err := cw.checkPrefixes(name); err != nil {
					return modules.ModuleFeatures{}, err
				}

				return modules.ModuleFeatures{
					Name:       name,
					Module:     mod,
					Activities: modules.NewActivities(cw.StrippedActivities(name)),
					Workflows:  modules.NewWorkflows(cw.StrippedWorkflows(name)),
					IsBuiltin:  isBuiltin,
					AutoLoaded: autoLoaded,
				}, nil
			},
		}
	}
}

// configuredButUnloadable keeps the static loader's contract: a module whose
// table is present and which still cannot load fails the load, instead of
// reading as not configured, which LoadAll would skip. The %v is deliberate:
// it drops the sentinel from the chain. The dynamic loader keeps the skip so
// one tenant's unloadable module does not take down the rest of that
// tenant's runtime.
func configuredButUnloadable(parsed *ParsedTOMLConfig, name string, err error) error {
	if _, configured := parsed.modules[name]; configured && errors.Is(err, modules.ErrDependencyNotConfigured) {
		return fmt.Errorf("module %q is configured but cannot load: %v", name, err)
	}
	return fmt.Errorf("module %q: %w", name, err)
}

// unresolvedNameWarning is the modules.Infra.WarnUnresolvedName hook for a
// build. Only builds that run modules log: metadata-only builds mostly hold a
// discard logger and would use up the one warning.
func (infra ModuleInfra) unresolvedNameWarning(parsed *ParsedTOMLConfig) func(setting, name string) {
	if infra.MetadataOnly {
		return nil
	}
	return func(setting, name string) {
		warnUnresolvedName(infra.Logger, infra.tenantID, parsed.moduleConfig.Datacenter, setting, name)
	}
}

const unresolvedNameMessage = "configured module name loads no module; continuing without it"

type unresolvedName struct{ tenantID, setting, name string }

// warnedUnresolvedNames keeps the warning to once per tenant: activity
// dispatch rebuilds a tenant's modules for each config version it sees, which
// would otherwise repeat it on each rebuild. It is keyed by tenant because
// tenants can share a datacenter or leave it blank.
var warnedUnresolvedNames sync.Map

func warnUnresolvedName(logger *slog.Logger, tenantID, datacenter, setting, name string) {
	if _, warned := warnedUnresolvedNames.LoadOrStore(unresolvedName{tenantID, setting, name}, struct{}{}); warned {
		return
	}
	logger.Warn(unresolvedNameMessage, "setting", setting, "configured_module", name, "tenant", tenantID, "datacenter", datacenter)
}

// loadHostInventoryProvider loads the named hostinventory providers and
// returns the one that is configured, or nil when none is. Two configured
// providers are an error because host determination reads one inventory.
func loadHostInventoryProvider(l *modules.Loader, names []string) (hostinventory.Provider, error) {
	var provider hostinventory.Provider
	var loaded []string
	for _, name := range names {
		mod, ok, err := modules.LoadOptionalNamed[scriptrt.Module](l, name)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		p, isProvider := mod.(hostinventory.Provider)
		if !isProvider {
			return nil, fmt.Errorf("module %q is registered as a host inventory provider but %T does not implement it", name, mod)
		}
		provider = p
		loaded = append(loaded, name)
	}
	if len(loaded) > 1 {
		return nil, fmt.Errorf("modules %s all implement hostinventory.Provider; load only one", strings.Join(loaded, ", "))
	}
	return provider, nil
}

// NewModuleSpec builds a module that does not register itself, from its
// decoded [modules.<name>] table. Tests pass it through WithAdditionalModuleSpec
// to add a module without putting it in the process-wide registry.
func NewModuleSpec[MC modules.ModuleConfig](
	name string,
	construct func(cfg *MC, parsed *ParsedTOMLConfig, infra ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error),
) ModuleSpecConstructor {
	return NewModuleSpecNoConfig(name, func(parsed *ParsedTOMLConfig, infra ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		cfg, err := getConfig[MC](parsed, name)
		if err != nil {
			return nil, err
		}
		return construct(cfg, parsed, infra, l, w)
	})
}

// ConstructRuntimeFromTOML constructs a *scriptrt.Runtime with all of a
// tenant's modules loaded from the given TOML config. This resolves external
// placeholders that may read host state or materialize secret files, so callers
// must not use it from workflow context. Workflow-context callers should use
// NewConfigFromTOMLForWorkflow instead.
func ConstructRuntimeFromTOML(logger *slog.Logger, configTOML string, tenantWorkflowExecutor *workflowexec.TenantExecutor, opts ...DynamicDefinitionOption) (*scriptrt.Runtime, error) {
	if tenantWorkflowExecutor == nil {
		return nil, fmt.Errorf("tenant workflow executor is required")
	}
	parsed, err := NewConfigFromTOML(configTOML)
	if err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}

	parsedOpts := parseDynamicDefinitionOptions(opts...)
	infra := NoopModuleInfra()
	infra.TenantWorkflowExecutor = tenantWorkflowExecutor
	rt, _, err := constructRuntimeFromParsedTOML(logger, parsed, infra, parsedOpts.additionalSpecs...)
	if err != nil {
		return nil, err
	}
	return rt, nil
}

// ConstructDocsRuntimeFromTOML constructs a runtime for metadata-only docs generation.
// It skips external placeholder resolution so static docs builds never read env vars,
// files, or materialize secrets.
func ConstructDocsRuntimeFromTOML(logger *slog.Logger, configTOML string, opts ...DynamicDefinitionOption) (*scriptrt.Runtime, map[string]modules.ModuleFeatures, error) {
	parsed, err := NewConfigFromTOML(configTOML, WithoutExternalPlaceholderResolution())
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse config: %w", err)
	}

	parsedOpts := parseDynamicDefinitionOptions(opts...)
	rt, featuresByName, err := constructRuntimeFromParsedTOML(logger, parsed, NoopModuleInfra(), parsedOpts.additionalSpecs...)
	if err != nil {
		return nil, nil, err
	}
	return rt, featuresByName, nil
}

// DynamicMuxResult holds the per-tenant HTTP mux and auxiliary setters built from a TOML config.
type DynamicMuxResult struct {
	Mux                   *http.ServeMux
	MaintenanceModeSetter func(ctx context.Context, enabled bool, updatedBy string) error
	// skipped are the tables in the tenant's config whose module the build did
	// not load, for the mux cache to report against the tenant it built for.
	skipped []skippedModule
	// mcp is the MCP handler registered on Mux, for routing that authorizes
	// MCP requests before the tenant's mux is built.
	mcp http.Handler
}

// BuildHTTPMuxFromTOML constructs tenant HTTP routes from TOML without changing
// global startup registration or dynamic workflow/activity handlers.
func BuildHTTPMuxFromTOML(logger *slog.Logger, configTOML string, infra ModuleInfra, opts ...DynamicDefinitionOption) (*DynamicMuxResult, error) {
	parsed, err := NewConfigFromTOML(configTOML)
	if err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}

	httpMux := http.NewServeMux()
	if infra.Logger == nil {
		infra.Logger = logger
	}

	parsedOpts := parseDynamicDefinitionOptions(opts...)
	tenantRuntime, err := constructTenantRuntime(logger, parsed, infra, parsedOpts.additionalSpecs...)
	if err != nil {
		return nil, err
	}
	authorizer := infra.Authorizer
	if authorizer == nil {
		authorizer = authz.NewAllowAllAuthorizer()
	}
	authMux := authz.NewAuthorizedMux(router.WithRouteTags(httpMux), authorizer)
	mods := moduleMapFromFeatures(tenantRuntime.Features)
	registerModuleRoutes(authMux, mods)
	registerDisabledModulePages(authMux, mods)

	// Each tenant mux carries its own MCP handler wired to that tenant's
	// module instances. Tool backends then track module presence per tenant,
	// and MCP sessions are isolated per tenant by construction, since the
	// session table lives inside the handler. The static registration in main
	// is skipped in dynamic mode so this route is not shadowed.
	mcpServer := mcpserver.NewMcpServer(mcpserver.NewModuleRegistryFromMap(mods))
	mcpServer.RegisterRoutes(authMux)

	setter, err := findMaintenanceModeSetter(slices.Collect(maps.Values(tenantRuntime.Features)))
	if err != nil {
		return nil, err
	}
	return &DynamicMuxResult{Mux: httpMux, skipped: tenantRuntime.Skipped, mcp: mcpServer.Handler(), MaintenanceModeSetter: setter}, nil
}

func moduleMapFromFeatures(featuresByName map[string]modules.ModuleFeatures) map[string]scriptrt.Module {
	mods := make(map[string]scriptrt.Module, len(featuresByName))
	for name, features := range featuresByName {
		if features.Module == nil {
			continue
		}
		mods[name] = features.Module
	}
	return mods
}

// constructRuntimeFromParsedTOML is constructTenantRuntime for the callers
// that do not report skips.
func constructRuntimeFromParsedTOML(
	logger *slog.Logger,
	parsed *ParsedTOMLConfig,
	infra ModuleInfra,
	additionalModuleSpecConstructors ...ModuleSpecConstructor,
) (*scriptrt.Runtime, map[string]modules.ModuleFeatures, error) {
	tenantRuntime, err := constructTenantRuntime(logger, parsed, infra, additionalModuleSpecConstructors...)
	return tenantRuntime.Runtime, tenantRuntime.Features, err
}

// tenantRuntimeResult is what a tenant runtime build produced.
type tenantRuntimeResult struct {
	Runtime *scriptrt.Runtime
	// Features are the modules the build loaded, by name.
	Features map[string]modules.ModuleFeatures
	// Skipped are the tables in the tenant's config whose module the build
	// did not load.
	Skipped []skippedModule
}

// constructTenantRuntime builds a tenant's runtime from parsed and finds the
// tables in parsed whose module the build did not load.
func constructTenantRuntime(
	logger *slog.Logger,
	parsed *ParsedTOMLConfig,
	infra ModuleInfra,
	additionalModuleSpecConstructors ...ModuleSpecConstructor,
) (tenantRuntimeResult, error) {
	rt := scriptrt.NewRuntime(logger)
	infra.Runtime = rt

	l := modules.NewLoader(moduleSpecs(parsed, infra, additionalModuleSpecConstructors...)...)
	loaded, err := l.LoadAll()
	if err != nil {
		return tenantRuntimeResult{}, err
	}

	featuresByName := map[string]modules.ModuleFeatures{}
	var moduleOpts []scriptrt.ModuleOptions
	for _, features := range loaded {
		featuresByName[features.Name] = features
		if features.Module == nil {
			continue
		}
		if features.IsBuiltin {
			moduleOpts = append(moduleOpts, scriptrt.WithBuiltin(features.Module))
		} else {
			moduleOpts = append(moduleOpts, scriptrt.WithModule(features.Name, features.Module))
		}
	}
	rt.LoadModules(scriptrt.NewModules(moduleOpts...))
	return tenantRuntimeResult{Runtime: rt, Features: featuresByName, Skipped: configuredButSkipped(l, parsed, loaded)}, nil
}

// BuildUIRegistryFromTOML constructs modules from TOML purely for UI metadata extraction.
// It leaves external placeholders unresolved because UI metadata does not need
// secret values or materialized secret files.
func BuildUIRegistryFromTOML(configTOML string, opts ...DynamicDefinitionOption) (*tenant.UIRegistry, error) {
	parsed, err := NewConfigFromTOML(configTOML, WithoutExternalPlaceholderResolution())
	if err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}

	parsedOpts := parseDynamicDefinitionOptions(opts...)
	l := modules.NewLoader(moduleSpecs(parsed, NoopModuleInfra(), parsedOpts.additionalSpecs...)...)
	loaded, err := l.LoadAll()
	if err != nil {
		return nil, err
	}

	reg := tenant.NewUIRegistry()
	for _, features := range loaded {
		if registrar, ok := features.Module.(tenant.UIRegistrar); ok {
			reg.Register(registrar.RegisterUI())
		}
	}
	return reg, nil
}

type moduleFunctionName struct {
	moduleName   string
	functionName string
}

func parseModuleFunctionName(fullName string) (moduleFunctionName, error) {
	moduleName, functionName, foundSlash := strings.Cut(fullName, "/")
	if !foundSlash {
		return moduleFunctionName{}, fmt.Errorf("expected slash in full name name %q", fullName)
	}

	return moduleFunctionName{
		moduleName:   moduleName,
		functionName: functionName,
	}, nil
}

// remap returns aliases[name] if present, otherwise name unchanged. Pure map
// lookup with fallback; carries no domain semantics of its own.
func remap(name string, aliases map[string]string) string {
	if mapped, ok := aliases[name]; ok {
		return mapped
	}
	return name
}

// DynamicActivityDefinition returns a dynamic activity handler that routes
// activity calls to the appropriate module based on the activity name.
const (
	// meterScopeModuleLoader is the OTEL meter scope for moduleloader instruments.
	meterScopeModuleLoader = "maestro-moduleloader"
	// dynamicWorkflowTenantContextVersion preserves the legacy config-fetch
	// command for workflow histories created before tenant checks.
	dynamicWorkflowTenantContextVersion = "moduleloader_dynamic_workflow_tenant_context"
	// metricDynamicActivityDefaultTenantFallbackTotal counts single-mode
	// compatibility dispatches that resolve missing context to the default tenant.
	metricDynamicActivityDefaultTenantFallbackTotal = "maestro_dynamic_activity_default_tenant_fallback_total"
)

// activityDispatchInfra is the infra activity dispatch builds modules with.
// Activities execute module I/O, so construction must reject missing process
// dependencies even when infra originated from NoopModuleInfra.
func activityDispatchInfra(infra ModuleInfra) ModuleInfra {
	infra.MetadataOnly = false
	return infra
}

func DynamicActivityDefinition(
	getter DynamicConfigGetter,
	infra ModuleInfra,
	opts ...DynamicDefinitionOption,
) func(context.Context, converter.EncodedValues) (any, error) {
	infra = activityDispatchInfra(infra)
	parsedOpts := parseDynamicDefinitionOptions(opts...)
	tenantWorkflowExecutor := workflowexec.MustTenantExecutor(infra.TenantWorkflowExecutor)
	cache := newConfigRefCache[*dynamicActivityBuild]()

	// Single mode preserves the legacy implicit-default behavior and counts it.
	// Multi mode rejects missing identity before this counter is incremented.
	defaultTenantFallbackCounter, meterErr := otel.Meter(meterScopeModuleLoader).Int64Counter(
		metricDynamicActivityDefaultTenantFallbackTotal,
		metric.WithDescription("Dynamic activities dispatched with no tenant in context, falling back to the default tenant."),
	)
	if meterErr != nil {
		logger := infra.Logger
		if logger == nil {
			logger = slog.Default()
		}
		logger.Warn("failed to register dynamic activity default-tenant fallback counter", "error", meterErr)
	}

	return func(ctx context.Context, encodedValues converter.EncodedValues) (result any, retErr error) {
		// By introducing this recover() to catch panics and then returning a non-retryable
		// error, we make panics that occur during integration tests much easier to catch.
		// Without this, panics result in infinite retries which is harder to debug.
		defer func() {
			if r := recover(); r != nil {
				retErr = newDynamicPanicError("activity", "DynamicActivityPanic", r)
			}
		}()

		fullName := activity.GetInfo(ctx).ActivityType.Name
		name, err := parseModuleFunctionName(fullName)
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to parse activity name %q: %v", fullName, err), "DynamicActivityRouting", err,
			)
		}

		tenantIdentity, err := tenantWorkflowExecutor.ResolveIdentity(ctx)
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to resolve tenant context: %v", err), "DynamicActivityTenantContext", err,
			)
		}
		propagatedTenantUUID := tenantcontext.FromActivityContext(ctx)
		tenantConfigID := tenantIdentity.TenantUUID
		if propagatedTenantUUID == "" {
			if tenantIdentity.TenantID == tenant.DefaultTenantID {
				defaultTenantFallbackCounter.Add(ctx, 1)
				if infra.Logger != nil {
					infra.Logger.Debug("dynamic activity dispatched without a tenant in context; using the default tenant", "activity", fullName)
				}
			} else if infra.Logger != nil {
				infra.Logger.Debug("dynamic activity dispatched without a tenant in context; using the resolved tenant identity", "activity", fullName, "tenant", tenantIdentity.TenantID)
			}
		}

		ctx = tenant.WithActivityTenantInfo(ctx, tenant.ActivityTenantInfo{
			TenantID: tenantIdentity.TenantID,
		})

		// A pinned config ref (onboarding smoke tests) resolves the draft config
		// the workflow is validating; otherwise modules build from the tenant's
		// active config.
		var snapshot *tenant.ConfigSnapshot
		if configRef := tenantcontext.ConfigRefFromActivityContext(ctx); !configRef.IsZero() {
			snapshot, err = getter.GetDynamicConfigSnapshotByRef(ctx, tenantConfigID, configRef)
		} else {
			snapshot, err = getter.GetDynamicConfigSnapshot(ctx, tenantConfigID)
		}
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to resolve tenant %q: %v", tenantConfigID, err), "DynamicActivityTenantFetch", err,
			)
		}

		tenantInfra := infra
		tenantInfra.tenantID = tenantIdentity.TenantID
		build, _, err := cache.get(tenantConfigID, snapshot.ConfigRef, func() (*dynamicActivityBuild, error) {
			return buildDynamicActivity(tenantConfigID, snapshot.ConfigTOML, tenantInfra, parsedOpts.additionalSpecs...)
		})
		if err != nil {
			return nil, err
		}

		activities, ok := build.activities[name.moduleName]
		if !ok {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("no module %q found", name.moduleName), "DynamicActivityRouting", nil,
			)
		}

		activityFn, ok := activities.Get(name.functionName)
		if !ok {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("no activity %q found in module %q", name.functionName, name.moduleName), "DynamicActivityRouting", nil,
			)
		}

		ctx = secrets.WithActivityValues(ctx, build.secrets)
		ctx = scriptrt.WithFileSourceRegistry(ctx, build.fileSources)

		return invokeNamedRegisteredFunction("activity", fullName, activityFn, encodedValues, reflect.ValueOf(ctx), validateActivityFuncType)
	}
}

// dynamicActivityBuild is cached per config ref, so every activity on that ref
// reuses the same module instances, secrets and file sources instead of
// constructing each module again.
type dynamicActivityBuild struct {
	activities  map[string]modules.Activities
	secrets     map[string]string
	fileSources *scriptrt.FileSourceRegistry
}

// buildDynamicActivity constructs a tenant config's modules once for activity
// dispatch. File sources come from the same module instances that serve the
// activities, so both see the same resolved config and placeholders.
func buildDynamicActivity(tenantConfigID, configTOML string, infra ModuleInfra, additionalSpecs ...ModuleSpecConstructor) (*dynamicActivityBuild, error) {
	parsed, err := NewConfigFromTOML(configTOML)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("failed to parse dynamic config for tenant %q: %v", tenantConfigID, err), "DynamicActivityConfigParse", err,
		)
	}

	_, featuresByName, err := constructRuntimeFromParsedTOML(infra.Logger, parsed, infra, additionalSpecs...)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("failed to get activities for tenant %q: %v", tenantConfigID, err), "DynamicActivityLoading", err,
		)
	}

	activities := map[string]modules.Activities{}
	moduleMap := map[string]scriptrt.Module{}
	for _, features := range featuresByName {
		activities[features.Name] = features.Activities
		if features.Module != nil {
			moduleMap[features.Name] = features.Module
		}
	}
	fileSources := scriptrt.NewFileSourceRegistry()
	registerFileSourceSpecs(moduleMap, fileSources.Register)

	return &dynamicActivityBuild{
		activities:  activities,
		secrets:     parsed.Secrets(),
		fileSources: fileSources,
	}, nil
}

func invokeNamedRegisteredFunction(
	kind string,
	fullName string,
	fn any,
	encodedValues converter.EncodedValues,
	ctxValue reflect.Value,
	validate func(reflect.Type) error,
) (any, error) {
	fnType := reflect.TypeOf(fn)
	if err := validate(fnType); err != nil {
		return nil, fmt.Errorf("failed to invoke %s %q: invalid function shape: %w", kind, fullName, err)
	}

	inputStruct, err := decodeFunctionInput(encodedValues, fnType)
	if err != nil {
		return nil, fmt.Errorf("failed to invoke %s %q: failed to decode function input: %w", kind, fullName, err)
	}

	resultValues := reflect.ValueOf(fn).Call([]reflect.Value{ctxValue, inputStruct})
	result := resultValues[0].Interface()

	var resultErr error
	if !resultValues[1].IsNil() {
		resultErr = resultValues[1].Interface().(error)
	}

	return result, resultErr
}

func decodeFunctionInput(encodedValues converter.EncodedValues, fnType reflect.Type) (reflect.Value, error) {
	argType := fnType.In(1)
	inputPtr := reflect.New(argType).Interface()
	if err := encodedValues.Get(inputPtr); err != nil {
		return reflect.Value{}, err
	}
	return reflect.ValueOf(inputPtr).Elem(), nil
}

type dynamicConfigActivityArgs struct {
	TenantID string
}

type dynamicConfigActivityResult struct {
	tenant.ConfigRef
	ConfigTOML string
}

// DynamicConfigActivityName is the fully qualified activity name that must be
// registered on the worker for DynamicWorkflowDefinition to function. Use
// DynamicConfigActivity to get the activity implementation.
const DynamicConfigActivityName = "__maestro__/get_dynamic_config"

// DynamicConfigActivity returns an activity function that fetches dynamic
// module configuration for a given tenant. The caller is responsible for
// registering this on the worker under DynamicConfigActivityName.
func DynamicConfigActivity(dcg DynamicConfigGetter) func(context.Context, dynamicConfigActivityArgs) (*dynamicConfigActivityResult, error) {
	return func(ctx context.Context, args dynamicConfigActivityArgs) (*dynamicConfigActivityResult, error) {
		snapshot, err := dcg.GetDynamicConfigSnapshot(ctx, args.TenantID)
		if err != nil {
			return nil, err
		}
		return &dynamicConfigActivityResult{
			ConfigRef:  snapshot.ConfigRef,
			ConfigTOML: snapshot.ConfigTOML,
		}, nil
	}
}

// DynamicWorkflowDefinition returns a dynamic workflow handler that routes
// workflow calls to the appropriate module based on the workflow name.
//
// The workflow first fetches dynamic config through an activity for determinism,
// then loads only the requested module (plus dependencies), and finally invokes
// the requested workflow function.
//
// The caller must register the activity returned by DynamicConfigActivity on
// the worker under DynamicConfigActivityName.
func DynamicWorkflowDefinition(infra ModuleInfra, opts ...DynamicDefinitionOption) func(workflow.Context, converter.EncodedValues) (any, error) {
	parsedOpts := parseDynamicDefinitionOptions(opts...)
	legacyNames := legacyWorkflowNames(modules.RegisteredConstructs())
	tenantWorkflowExecutor := workflowexec.MustTenantExecutor(infra.TenantWorkflowExecutor)

	return func(ctx workflow.Context, encodedValues converter.EncodedValues) (result any, retErr error) {
		// Catch panics and return non-retryable errors so workflow tasks fail
		// fast instead of looping forever. Without this, a programming error
		// inside the dispatcher (e.g. nil pointer in a module constructor)
		// produces infinite Temporal retries that look like a hang.
		defer func() {
			if r := recover(); r != nil {
				retErr = newDynamicPanicError("workflow", "DynamicWorkflowPanic", r)
			}
		}()

		fullName := workflow.GetInfo(ctx).WorkflowType.Name
		name, err := parseModuleFunctionName(remap(fullName, legacyNames))
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to parse workflow name %q: %v", fullName, err), "DynamicWorkflowRouting", err,
			)
		}

		var tenantConfigID, tenantID string
		if workflow.GetVersion(ctx, dynamicWorkflowTenantContextVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
			// Existing histories must schedule the same first activity with the
			// same input that was recorded before tenant checks were added.
			tenantConfigID = tenantcontext.FromWorkflowContext(ctx)
			if tenantConfigID == "" {
				tenantConfigID = tenant.DefaultTenantID
			}
			tenantID = tenantcontext.TenantIDFromWorkflowContext(ctx)
			if tenantID == "" {
				tenantID = tenantConfigID
			}
		} else {
			tenantIdentity, resolveErr := tenantWorkflowExecutor.ResolveIdentityInWorkflow(ctx)
			if resolveErr != nil {
				return nil, temporal.NewNonRetryableApplicationError(
					fmt.Sprintf("failed to resolve tenant context: %v", resolveErr), "DynamicWorkflowTenantContext", resolveErr,
				)
			}
			tenantConfigID = tenantIdentity.TenantUUID
			tenantID = tenantIdentity.TenantID
			if tenantcontext.FromWorkflowContext(ctx) == "" {
				// Log only: emitting a metric from workflow code is non-deterministic
				// and would break replay. workflow.GetLogger is replay-safe.
				if tenantIdentity.TenantID == tenant.DefaultTenantID {
					workflow.GetLogger(ctx).Debug("dynamic workflow dispatched without a tenant in context; using the default tenant", "workflow", fullName)
				} else {
					workflow.GetLogger(ctx).Debug("dynamic workflow dispatched without a tenant in context; using the resolved tenant identity", "workflow", fullName, "tenant", tenantIdentity.TenantID)
				}
			}
		}

		activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout:    temporalutil.DefaultFastTimeout.StartToClose,
			ScheduleToCloseTimeout: temporalutil.DefaultFastTimeout.ScheduleToClose,
			RetryPolicy:            temporalutil.DefaultRetryPolicy,
		})

		var cfgResult dynamicConfigActivityResult
		if execErr := workflow.ExecuteActivity(
			activityCtx,
			DynamicConfigActivityName,
			dynamicConfigActivityArgs{TenantID: tenantConfigID},
		).Get(activityCtx, &cfgResult); execErr != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to fetch dynamic config for tenant %q: %v", tenantConfigID, execErr), "DynamicWorkflowConfigFetch", execErr,
			)
		}

		ctx = tenant.WithWorkflowTenantInfo(ctx, tenant.WorkflowTenantInfo{
			TenantID:   tenantID,
			ConfigRef:  cfgResult.ConfigRef,
			ConfigTOML: cfgResult.ConfigTOML,
		})

		parsed, err := NewConfigFromTOMLForWorkflow(cfgResult.ConfigTOML)
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to parse dynamic config for tenant %q: %v", tenantConfigID, err), "DynamicWorkflowConfigParse", err,
			)
		}

		_, featuresByName, err := constructRuntimeFromParsedTOML(infra.Logger, parsed, infra, parsedOpts.additionalSpecs...)
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("failed to load modules for tenant %q: %v", tenantID, err), "DynamicWorkflowModuleLoad", err,
			)
		}

		moduleFeatures, ok := featuresByName[name.moduleName]
		if !ok {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("no module %q found", name.moduleName), "DynamicWorkflowRouting", nil,
			)
		}

		workflowFn, ok := moduleFeatures.Workflows.Get(name.functionName)
		if !ok {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("no workflow %q found in module %q", name.functionName, name.moduleName), "DynamicWorkflowRouting", nil,
			)
		}

		workflowFnType := reflect.TypeOf(workflowFn)
		if err := validateNoInputWorkflowFuncType(workflowFnType); err == nil {
			resultValues := reflect.ValueOf(workflowFn).Call([]reflect.Value{reflect.ValueOf(ctx)})
			if len(resultValues) == 1 {
				if !resultValues[0].IsNil() {
					return nil, resultValues[0].Interface().(error)
				}
				return nil, nil
			}

			if !resultValues[1].IsNil() {
				return nil, resultValues[1].Interface().(error)
			}
			if resultValues[0].IsNil() {
				return nil, nil
			}
			return resultValues[0].Interface(), nil
		}

		return invokeNamedRegisteredFunction("workflow", fullName, workflowFn, encodedValues, reflect.ValueOf(ctx), validateWorkflowFuncType)
	}
}

func newDynamicPanicError(kind, errorType string, recovered any) error {
	return temporal.NewNonRetryableApplicationError(
		fmt.Sprintf("dynamic %s panicked: %v\n%s", kind, recovered, debug.Stack()), errorType, nil,
	)
}

func validateRegisteredFunctionType(fnType reflect.Type, expectedContextType reflect.Type, expectedContextName string) error {
	if fnType == nil || fnType.Kind() != reflect.Func {
		return fmt.Errorf("expected a function")
	}
	if fnType.NumIn() != 2 {
		return fmt.Errorf("expected two arguments")
	}
	if fnType.NumOut() != 2 {
		return fmt.Errorf("expected two return values")
	}
	if fnType.In(0) != expectedContextType {
		return fmt.Errorf("expected first argument to be %s", expectedContextName)
	}
	if fnType.In(1).Kind() != reflect.Struct {
		return fmt.Errorf("expected second argument to be a struct")
	}
	if err := validatePointerToStructReturn(fnType, 0, "first"); err != nil {
		return err
	}
	if err := validateErrorReturn(fnType, 1, "second"); err != nil {
		return err
	}
	return nil
}

func validateActivityFuncType(activityFnType reflect.Type) error {
	return validateRegisteredFunctionType(activityFnType, reflect.TypeFor[context.Context](), "context.Context")
}

func validateWorkflowFuncType(activityFnType reflect.Type) error {
	return validateRegisteredFunctionType(activityFnType, reflect.TypeFor[workflow.Context](), "workflow.Context")
}

func validateNoInputWorkflowFuncType(workflowFnType reflect.Type) error {
	if workflowFnType == nil || workflowFnType.Kind() != reflect.Func {
		return fmt.Errorf("expected a function")
	}
	if workflowFnType.NumIn() != 1 {
		return fmt.Errorf("expected one argument")
	}
	if workflowFnType.In(0) != reflect.TypeFor[workflow.Context]() {
		return fmt.Errorf("expected first argument to be workflow.Context")
	}
	switch workflowFnType.NumOut() {
	case 1:
		return validateErrorReturn(workflowFnType, 0, "only")
	case 2:
		if err := validatePointerToStructReturn(workflowFnType, 0, "first"); err != nil {
			return err
		}
		return validateErrorReturn(workflowFnType, 1, "second")
	default:
		return fmt.Errorf("expected one or two return values")
	}
}

func validatePointerToStructReturn(fnType reflect.Type, index int, ordinal string) error {
	if fnType.Out(index).Kind() != reflect.Pointer {
		return fmt.Errorf("expected %s return value to be a pointer", ordinal)
	}
	if fnType.Out(index).Elem().Kind() != reflect.Struct {
		return fmt.Errorf("expected %s return value to be a pointer to a struct", ordinal)
	}
	return nil
}

func validateErrorReturn(fnType reflect.Type, index int, ordinal string) error {
	if fnType.Out(index) != reflect.TypeFor[error]() {
		return fmt.Errorf("expected %s return value to be error", ordinal)
	}
	return nil
}
