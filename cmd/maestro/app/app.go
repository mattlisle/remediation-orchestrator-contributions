// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/google/uuid"
	"github.com/klauspost/compress/gzhttp"
	"github.com/lmittmann/tint"
	"github.com/oklog/run"
	"github.com/peterbourgon/ff/v3/ffcli"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/contrib/sysinfo"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/log"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"

	"github.com/dsx-ai-factory/remediation-orchestrator/config"
	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmseed"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/schema"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	authprofile "github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/profile"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/session"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/debug"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/docserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/loglevels"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/mcpserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/onboarding"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/replserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundleapi"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundleplan"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptbundlerelease"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptindexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smokescripts"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smoketeststore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/staticfiles"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/statusserver"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalindexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalstorage"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantmanager"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantreaper"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/toposort"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/userpreference"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowserver"
)

const (
	maestroMigrateCommand = "migrate"
	pprofListenAddress    = "127.0.0.1:6060"
)

// Matches the long prefix of the trace spans emitted by the temporal gRPC
// client. This gets shortened to "temporal" to make the traces easier to scan.
var temporalPkgPrefix = regexp.MustCompile(`^/temporal\.api\.[^.]+\.v\d+\.`)

func newBundleRuntimeBuilder(
	logger *slog.Logger,
	staticRuntime *scriptrt.Runtime,
	staticConfigTOML string,
) func(context.Context, uuid.UUID, string) (*scriptrt.Runtime, error) {
	return func(ctx context.Context, tenantUUID uuid.UUID, configTOML string) (*scriptrt.Runtime, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if tenantUUID == tenant.DefaultTenantUUID {
			if configTOML != staticConfigTOML {
				return nil, errors.New("default tenant runtime configuration has changed since startup")
			}
			return staticRuntime, nil
		}
		runtime, _, err := moduleloader.ConstructDocsRuntimeFromTOML(logger, configTOML)
		if err != nil {
			return nil, err
		}
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		return runtime, nil
	}
}

func temporalCloudOptions(apiKey string) (client.Credentials, *tls.Config) {
	if apiKey == "" {
		return nil, nil
	}

	return client.NewAPIKeyStaticCredentials(apiKey), &tls.Config{}
}

// temporalGrpcCompression leaves compression to the payload codec when it is on.
// The frontend answers in the request's encoding, so gzip would deflate every
// codec-compressed payload again on both sides of each call.
func temporalGrpcCompression(payloadCompression bool) client.GrpcCompression {
	if payloadCompression {
		return &client.GrpcCompressionNone{}
	}
	return &client.GrpcCompressionGzip{}
}

func temporalMTLSConfig(certFile, keyFile, caFile, serverName string) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		ServerName: serverName,
		GetClientCertificate: func(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(certFile, keyFile)
			if err != nil {
				return nil, fmt.Errorf("load temporal client cert/key: %w", err)
			}
			return &cert, nil
		},
	}

	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read temporal CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no valid certificates found in %s", caFile)
		}
		tlsCfg.RootCAs = pool
	}

	return tlsCfg, nil
}

// buildTemporalConnectionOptions returns the credentials and TLS config for the
// Temporal client. mTLS and API key are mutually exclusive: when
// TemporalTLSEnabled is true the mTLS path is taken regardless of TemporalAPIKey.
func buildTemporalConnectionOptions(cfg *config.Config) (client.Credentials, *tls.Config, error) {
	switch {
	case cfg.TemporalTLSEnabled:
		if cfg.TemporalTLSCertFile == "" || cfg.TemporalTLSKeyFile == "" {
			return nil, nil, fmt.Errorf("MAESTRO_TEMPORAL_TLS_CERT_FILE and MAESTRO_TEMPORAL_TLS_KEY_FILE are required when MAESTRO_TEMPORAL_TLS_ENABLED is true")
		}
		tlsCfg, err := temporalMTLSConfig(cfg.TemporalTLSCertFile, cfg.TemporalTLSKeyFile, cfg.TemporalTLSCAFile, cfg.TemporalTLSServerName)
		if err != nil {
			return nil, nil, fmt.Errorf("temporal mTLS config: %w", err)
		}
		return nil, tlsCfg, nil
	default:
		creds, tlsCfg := temporalCloudOptions(cfg.TemporalAPIKey)
		return creds, tlsCfg, nil
	}
}

// Run runs the Maestro command line from os.Args and exits the process on failure.
func Run() {
	// When running via `bazel run`, default to dev mode if port isn't explicitly configured.
	// BUILD_WORKSPACE_DIRECTORY is only set by Bazel during `bazel run`.
	if os.Getenv("BUILD_WORKSPACE_DIRECTORY") != "" && os.Getenv("MAESTRO_FRONTEND_DEV_SERVER_PORT") == "" {
		os.Setenv("MAESTRO_FRONTEND_DEV_SERVER_PORT", "5173")
	}

	rootFlags := flag.NewFlagSet("maestro", flag.ExitOnError)
	maestroConfig := config.NewConfigFromFlagSet(rootFlags)
	if err := runMaestroCommand(context.Background(), os.Args[1:], rootFlags, maestroConfig); err != nil {
		os.Exit(1)
	}
}

func newMaestroLogger(maestroConfig *config.Config) (*slog.Logger, *loglevels.Handler) {
	var baseHandler slog.Handler
	if maestroConfig.UseStructuredLogging {
		baseHandler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level:     slog.LevelDebug,
			AddSource: true,
		})
	} else {
		baseHandler = tint.NewHandler(os.Stdout, &tint.Options{
			Level:     slog.LevelDebug,
			AddSource: true,
		})
	}
	// Construct with no overrides so long-lived components (scriptrt.Runtime,
	// pgxstore.PGXStore) can capture the logger before [loglevels] is parsed;
	// realMain installs both override kinds once the config is available.
	logHandler := loglevels.NewHandler(baseHandler, loglevels.Levels{})
	logger := slog.New(logHandler)
	return logger, logHandler
}

func setGoMemoryLimit(logger *slog.Logger, maestroConfig *config.Config) error {
	if !(maestroConfig.GoMemoryLimitRatio >= 0 && maestroConfig.GoMemoryLimitRatio <= 1) {
		return fmt.Errorf("go memory limit ratio must be in the range [0, 1], got %v", maestroConfig.GoMemoryLimitRatio)
	}
	if maestroConfig.GoMemoryLimitRefreshInterval < 0 {
		return fmt.Errorf("go memory limit refresh interval must not be negative, got %s", maestroConfig.GoMemoryLimitRefreshInterval)
	}
	if maestroConfig.GoMemoryLimitRatio == 0 {
		return nil
	}

	_, err := memlimit.SetGoMemLimitWithOpts(
		memlimit.WithLogger(logger),
		memlimit.WithRatio(maestroConfig.GoMemoryLimitRatio),
		memlimit.WithRefreshInterval(maestroConfig.GoMemoryLimitRefreshInterval),
	)
	if err != nil {
		return fmt.Errorf("set Go memory limit: %w", err)
	}
	return nil
}

func authConfigFromMaestro(maestroConfig *config.Config) auth.Config {
	return auth.Config{
		DexIssuerURL:            maestroConfig.DexIssuerURL,
		DexBackendURL:           maestroConfig.DexBackendURL,
		DexClientID:             maestroConfig.DexClientID,
		DexClientSecret:         maestroConfig.DexClientSecret,
		DexGRPCAddr:             maestroConfig.DexGRPCAddr,
		DisableNVProxy:          maestroConfig.DisableNVProxyAuth,
		EnableOIDC:              maestroConfig.EnableOIDCAuth,
		EnableTeleport:          maestroConfig.EnableTeleportAuth,
		EnableKubernetes:        maestroConfig.EnableKubernetesAuth,
		KubernetesIssuer:        maestroConfig.KubernetesAuthIssuer,
		KubernetesAudience:      maestroConfig.KubernetesAuthAudience,
		KubernetesReviewTimeout: maestroConfig.KubernetesAuthReviewTimeout,
		TeleportIssuer:          maestroConfig.TeleportIssuer,
		TeleportAudience:        maestroConfig.TeleportAudience,
		TeleportJWKSURL:         maestroConfig.TeleportJWKSURL,
		TrustedJWTIssuers:       maestroConfig.TrustedJWTIssuers,
		RedirectURL:             maestroConfig.AuthRedirectURL,
		RequireUIAuth:           maestroConfig.RequireUIAuth,
	}
}

func runMaestroCommand(ctx context.Context, args []string, rootFlags *flag.FlagSet, maestroConfig *config.Config) error {
	var logger *slog.Logger
	var logHandler *loglevels.Handler
	cmd := &ffcli.Command{
		FlagSet:    rootFlags,
		Name:       "maestro",
		ShortUsage: "maestro [migrate]",
		Subcommands: []*ffcli.Command{
			{
				Name:       maestroMigrateCommand,
				ShortUsage: "maestro migrate",
				Exec: func(ctx context.Context, args []string) error {
					if len(args) > 0 {
						command := strings.Join(append([]string{maestroMigrateCommand}, args...), " ")
						return fmt.Errorf("unknown maestro command %q; expected no command or %q", command, maestroMigrateCommand)
					}
					logger.Info("running schema migrations")
					if err := schema.MigrateStrict(ctx, logger, maestroConfig.DBConnectionString); err != nil {
						return fmt.Errorf("failed to run migrations: %w", err)
					}
					logger.Info("successfully ran schema migrations")
					return nil
				},
			},
		},
		Exec: func(ctx context.Context, args []string) error {
			if len(args) > 0 {
				command := strings.Join(args, " ")
				return fmt.Errorf("unknown maestro command %q; expected no command or %q", command, maestroMigrateCommand)
			}
			return realMain(ctx, logger, logHandler, maestroConfig)
		},
	}

	parseErr := cmd.Parse(args)
	configErr := config.FinalizeConfigFromFlagsAndEnv(maestroConfig, rootFlags)
	logger, logHandler = newMaestroLogger(maestroConfig)

	if parseErr != nil {
		logger.Error("Encountered error while running Maestro", slog.Any("error", parseErr))
		return parseErr
	}
	if configErr != nil {
		logger.Error("Encountered error while running Maestro", slog.Any("error", configErr))
		return configErr
	}
	if err := setGoMemoryLimit(logger, maestroConfig); err != nil {
		logger.Error("Encountered error while running Maestro", slog.Any("error", err))
		return err
	}
	if err := cmd.Run(ctx); err != nil {
		logger.Error("Encountered error while running Maestro", slog.Any("error", err))
		return err
	}
	return nil
}

func realMain(ctx context.Context, logger *slog.Logger, logHandler *loglevels.Handler, maestroConfig *config.Config) error {
	// Instruments bind to the meter provider when they are created, and a
	// Teleport dependency installs a no-op provider in its init(), so this must
	// run before anything that creates instruments.
	//
	// The environment ID comes from deployment configuration rather than tenant data,
	// so it remains stable as tenants are onboarded or updated.
	telemetry.SetupOTelSDK(context.Background(), telemetry.OTelConfig{
		MetricsEndpoint:   maestroConfig.OpenTelemetryMetricsDestination,
		TracesEndpoint:    maestroConfig.OpenTelemetryTracesDestination,
		EnvironmentID:     maestroConfig.EnvironmentID,
		ContextAttributes: tenantcontext.MetricAttributesFromContext,
	})

	tenantWorkflowExecutor := workflowexec.NewTenantExecutor(workflowexec.ModeForDynamicLoading(maestroConfig.EnableDynamicModules))

	// Log startup settings
	logger.Info("Startup settings",
		slog.String("platform", runtime.GOOS),
		slog.String("architecture", runtime.GOARCH),
		slog.String("go_version", runtime.Version()),
		slog.Int("system_cpus", runtime.NumCPU()),
		slog.Int("gomaxprocs", runtime.GOMAXPROCS(0)), // this does not change the current setting
	)

	workspaceDir := os.Getenv("BUILD_WORKSPACE_DIRECTORY")
	if workspaceDir != "" {
		logger.Info("changing working directory to workspace directory (you're using bazel run)", slog.String("workspace_dir", workspaceDir))
		// Change working directory to workspace directory
		if chdirErr := os.Chdir(workspaceDir); chdirErr != nil {
			logger.Error("failed to change working directory to workspace directory", slog.String("workspace_dir", workspaceDir), slog.Any("error", chdirErr))
			os.Exit(1)
		}
	}

	// Check if config file exists (for backward compatibility - will be uploaded to DB)
	var fileConfigTOML string
	absConfigFile, err := filepath.Abs(maestroConfig.ConfigFile)
	if err != nil {
		return fmt.Errorf("cannot construct full config path: %w", err)
	}
	if _, err = os.Stat(absConfigFile); err == nil {
		// Read file config for later upload to database
		var buf []byte
		buf, err = os.ReadFile(absConfigFile)
		if err != nil {
			return fmt.Errorf("cannot read config file: %w", err)
		}
		fileConfigTOML = string(buf)
		logger.Info("found config file, will upload to database for backward compatibility",
			slog.String("config_file", absConfigFile))
	} else {
		logger.Info("no config file found, will use existing database config if available",
			slog.String("config_file", absConfigFile))
	}

	if maestroConfig.DisableStartupSchemaMigrations {
		if err = schema.CheckVersion(ctx, maestroConfig.DBConnectionString); err != nil {
			return fmt.Errorf("failed to verify database schema: %w", err)
		}
		logger.Info("skipping startup schema migrations")
	} else if err = schema.Migrate(ctx, logger, maestroConfig.DBConnectionString); err != nil {
		return fmt.Errorf("failed to run migrations: %w", err)
	}

	rt := scriptrt.NewRuntime(logger)

	pgxStore, stopStore, err := pgxstore.NewPGXStore(
		ctx,
		maestroConfig.DBConnectionString,
		rt,
		logger,
		pgxstore.WithMaxConnections(maestroConfig.DBPoolMaxConnections),
	)
	if err != nil {
		return fmt.Errorf("failed to create store: %w", err)
	}
	defer stopStore()

	// Create TenantStore for default tenant management
	tenantStore := tenantstore.NewPgxTenantStore(pgxStore.Pool())

	// Always ensure default tenant exists (includes file config for backward compatibility)
	err = tenantStore.UpsertDefaultTenant(ctx, tenant.DefaultTenantUUID, tenant.DefaultTenantID, fileConfigTOML)
	if err != nil {
		return fmt.Errorf("failed to upsert default tenant: %w", err)
	}

	// Load config from database - this is now the single source of truth
	dbConfig, err := tenantStore.GetActiveConfig(ctx, tenant.DefaultTenantUUID)
	if err != nil {
		return fmt.Errorf("failed to get active config from database: %w", err)
	}

	parsedTOMLConfig, err := moduleloader.NewConfigFromTOML(dbConfig.ConfigTOML)
	if err != nil {
		return fmt.Errorf("cannot parse TOML config: %w", err)
	}
	parsedTOMLConfig.SetMaestroHostname(maestroConfig.MaestroHostname)
	parsedTOMLConfig.SetRequireUIAuth(maestroConfig.RequireUIAuth)

	cfg := parsedTOMLConfig.Config()
	modulesConfig := &cfg

	// Set datacenter/csp tags, defaulting to "multitenancy" if not configured
	datacenterTag := modulesConfig.Datacenter
	if datacenterTag == "" {
		datacenterTag = "multitenancy"
	}
	cspTag := modulesConfig.CSP
	if cspTag == "" {
		cspTag = "multitenancy"
	}
	tenantcontext.ConfigureMetricTenant(modulesConfig.DefaultTenantMetricLabel, modulesConfig.CSP, modulesConfig.Datacenter)

	levels, err := loglevels.ParseLevels(
		parsedTOMLConfig.LogPathLevelOverrides(),
		parsedTOMLConfig.LogFunctionLevelOverrides(),
	)
	if err != nil {
		return fmt.Errorf("invalid log level overrides: %w", err)
	}
	logHandler.SetLevels(levels)
	logger = logger.With("datacenter", datacenterTag, "csp", cspTag)
	slog.SetDefault(logger)

	logger.Info("loaded config from database",
		slog.Int("config_version", dbConfig.Version),
		slog.String("config_sha", dbConfig.ConfigSHA))

	defaultTenantMetricLabel := tenant.DefaultTenantID
	if !maestroConfig.EnableDynamicModules {
		defaultTenantMetricLabel = tenantcontext.ResolveMetricTenant(identity.TenantIdentity{TenantID: tenant.DefaultTenantID})
	}
	tenantInfoMetric, err := telemetry.NewTenantInfoMetric(otel.GetMeterProvider(), telemetry.TenantInfoMetricConfig{
		Logger:                 logger,
		Store:                  tenantStore,
		Multitenant:            maestroConfig.EnableDynamicModules,
		DefaultTenantID:        defaultTenantMetricLabel,
		SingleTenantDatacenter: datacenterTag,
		SingleTenantCSP:        cspTag,
	})
	if err != nil {
		return fmt.Errorf("failed to initialize tenant info metric: %w", err)
	}
	tenantInfoMetric.Start(ctx)
	defer tenantInfoMetric.Shutdown()

	logger.Info("connecting to temporal", slog.Any("uri", maestroConfig.TemporalURI))

	// Create secrets manager
	secretsManager := secrets.NewManager(parsedTOMLConfig.Secrets(), logger)
	secretsContextPropagator := secretsManager.NewContextPropagator()
	tenantContextPropagator := tenantcontext.NewPropagator()
	identityContextPropagator := identity.NewPropagator()

	// Create client
	tracingInterceptor, err := opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{
		SpanStarter: telemetry.TemporalSpanStarter,
	})
	if err != nil {
		return err
	}

	scriptworkflow.SetDefaultTemporalNamespace(maestroConfig.TemporalNamespace)

	// Build Temporal client options — mTLS and API key are mutually exclusive.
	credentials, tlsConfig, err := buildTemporalConnectionOptions(maestroConfig)
	if err != nil {
		return err
	}
	if metricsErr := temporalcodec.RecordCompressionEnabled(ctx, maestroConfig.TemporalPayloadCompression); metricsErr != nil {
		return fmt.Errorf("initialize Temporal codec metrics: %w", metricsErr)
	}
	clientOptions := client.Options{
		DataConverter:      temporalcodec.NewDataConverter(maestroConfig.TemporalPayloadCompression),
		HostPort:           maestroConfig.TemporalURI,
		Namespace:          maestroConfig.TemporalNamespace,
		Logger:             log.NewStructuredLogger(logger),
		Credentials:        credentials,
		MetricsHandler:     opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{}),
		Interceptors:       []interceptor.ClientInterceptor{tracingInterceptor},
		ContextPropagators: []workflow.ContextPropagator{secretsContextPropagator, tenantContextPropagator, identityContextPropagator},
		ConnectionOptions: client.ConnectionOptions{
			TLS:             tlsConfig,
			GrpcCompression: temporalGrpcCompression(maestroConfig.TemporalPayloadCompression),
			DialOptions: []grpc.DialOption{
				// Emit OTEL trace spans for Temporal client calls, but only
				// when we already have an active trace context, such as in an
				// HTTP handler or Temporal activity. Otherwise, we'd get
				// flooded with root spans where we're just polling the task
				// queue.
				grpc.WithStatsHandler(
					telemetry.NewChildSpanOnlyHandler(
						otelgrpc.NewClientHandler(),
						func(method string) string {
							// Shorten long span display names to keep Grafana readable.
							return temporalPkgPrefix.ReplaceAllLiteralString(method, "temporal.")
						},
					)),
			},
		},
	}

	externalStorage, err := temporalstorage.New(ctx, maestroConfig.TemporalExternalStorage)
	if err != nil {
		return err
	}
	temporalstorage.ConfigureClient(&clientOptions, externalStorage)
	historyContext := temporalstorage.WithHistoryStorage(ctx, externalStorage)

	// Create a context with timeout for the Temporal client connection
	dialCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	c, err := client.DialContext(dialCtx, clientOptions)
	if err != nil {
		return fmt.Errorf("failed to create Temporal client: %w", err)
	}
	defer func() {
		c.Close()
	}()

	// Using a worker tuner allows the Temporal worker to more dynamically decide on how many tasks
	// to process at a time. Specifically, using a resource-based tuner allows the Temporal worker
	// to optimize towards a certain target memory and CPU usage. This optimizes the Temporal worker
	// to fully use the pod's resources.
	resourceBasedWorkerTuner, err := temporalworker.NewResourceBasedTuner(temporalworker.ResourceBasedTunerOptions{
		TargetMem:            maestroConfig.TemporalResourceTunerTargetMemory,
		TargetCpu:            maestroConfig.TemporalResourceTunerTargetCPU,
		ActivityRampThrottle: maestroConfig.TemporalResourceTunerActivityRampThrottle,
		InfoSupplier:         sysinfo.SysInfoProvider(),
	})
	if err != nil {
		return fmt.Errorf("failed to create resource based worker tuner: %w", err)
	}

	if maestroConfig.TemporalStickyWorkflowCacheSize > 0 {
		temporalworker.SetStickyWorkflowCacheSize(maestroConfig.TemporalStickyWorkflowCacheSize)
	}

	temporalWorker := worker.NewTemporalWorker(
		c,
		core.ScriptWorkflowName,
		worker.WithInterceptors(
			telemetry.NewMetricTagsInterceptor(
				tenantcontext.MetricAttributesFromWorkflowContext,
				tenantcontext.MetricAttributesFromContext),
		),
		worker.WithTuner(resourceBasedWorkerTuner),
		worker.WithMaxConcurrentTaskPollers(maestroConfig.TemporalTaskPollerCount),
		worker.WithEnableSessions(),
		worker.WithBackgroundActivityContext(historyContext),
	)

	// setup mux for the application
	originalMux := http.NewServeMux()
	mux := router.WithRouteTags(originalMux)
	publicMux := http.NewServeMux()
	publicRoutes := router.WithRouteTags(publicMux)
	authorizer, err := newAuthorizer(maestroConfig, logger)
	if err != nil {
		return fmt.Errorf("failed to create authorizer: %w", err)
	}
	authMux := authz.NewAuthorizedMux(mux, authorizer)

	// Smoke-test scripts ship embedded in the binary and resolve from there
	// rather than the script-store DB, so the script-execution engine reads
	// through an overlay. Non-smoke reads and all writes fall through to pgx.
	maestroStore, err := smokescripts.NewStore(pgxStore)
	if err != nil {
		return fmt.Errorf("failed to build embedded smoke-test script store: %w", err)
	}
	maestro := core.New(maestroStore, rt, temporalWorker, c, tenantWorkflowExecutor)

	var callHomeServer *maestroCallHomeServer
	if maestroConfig.EnableAgentCallHome {
		callHomeListenAddress := net.JoinHostPort(maestroConfig.AgentCallHomeListenAddress, strconv.Itoa(maestroConfig.AgentCallHomeListenPort))
		var callHomeListener net.Listener
		callHomeListener, err = net.Listen("tcp", callHomeListenAddress)
		if err != nil {
			return fmt.Errorf("listen for Agent call-home traffic on %s: %w", callHomeListenAddress, err)
		}
		callHomeServer, err = newMaestroCallHomeServer(maestroConfig, pgxStore.Pool(), callHomeListener, logger)
		if err != nil {
			_ = callHomeListener.Close()
			return fmt.Errorf("initialize Agent call-home runtime: %w", err)
		}
		defer func() {
			if closeErr := callHomeServer.Close(); closeErr != nil {
				logger.Warn("failed to close Agent call-home runtime", slog.Any("error", closeErr))
			}
		}()
		nico.SetCallHomeDispatcher(callHomeServer.runtime)
	}

	moduleloader.DynamicLoading = maestroConfig.EnableDynamicModules
	staticModuleLoadResult, err := moduleloader.NewModulesFromParsedTOMLConfig(
		ctx,
		parsedTOMLConfig,
		authMux,
		pgxStore.Pool(),
		logger,
		maestro,
	)
	if err != nil {
		return err
	}

	// Create TenantManager with global config values
	var dynamicModuleInfra moduleloader.ModuleInfra
	tmOpts := []tenantmanager.TenantManagerOption{
		tenantmanager.WithEnvironments(modulesConfig.Environments),
		tenantmanager.WithStaticModules(staticModuleLoadResult.UIRegistry),
	}
	if maestroConfig.EnableDynamicModules {
		// Use NoopModuleInfra for dynamic module construction to avoid side
		// effects from modules already loaded by the static path.
		dynamicModuleInfra = moduleloader.NoopModuleInfra()
		dynamicModuleInfra.Store = pgxStore
		dynamicModuleInfra.Pool = pgxStore.Pool()
		dynamicModuleInfra.Logger = logger
		dynamicModuleInfra.Authorizer = authorizer
		dynamicModuleInfra.TenantWorkflowExecutor = tenantWorkflowExecutor
		dynamicModuleInfra.Config.MaestroHostname = maestroConfig.MaestroHostname
		tmOpts = append(tmOpts, tenantmanager.WithDynamicUIBuilder())
	}
	tenantManager := tenantmanager.NewTenantManager(tenantStore, tmOpts...)

	tenantRuntimeBuilder := func(ctx context.Context, tenantID string) (*scriptrt.Runtime, error) {
		cfg, fetchErr := tenantManager.GetDynamicConfig(ctx, tenantID)
		if fetchErr != nil {
			return nil, fetchErr
		}
		return moduleloader.ConstructRuntimeFromTOML(logger, cfg, tenantWorkflowExecutor)
	}
	maestro.SetTenantRuntimeBuilder(tenantRuntimeBuilder)
	pgxStore.SetTenantRuntimeBuilder(tenantRuntimeBuilder)

	bundleRuntimeBuilder := newBundleRuntimeBuilder(logger, rt, dbConfig.ConfigTOML)
	bundlePlanner := scriptbundleplan.New(
		pgxStore,
		bundleRuntimeBuilder,
	)
	bundleReleaseEngine := scriptbundlerelease.New(
		pgxStore,
		bundleRuntimeBuilder,
	)
	bundleServer := scriptbundleapi.NewServer(
		logger,
		tenantManager,
		bundlePlanner,
		bundleReleaseEngine,
		pgxStore,
		authorizer,
	)
	bundleServer.RegisterRoutes(mux)

	// Onboarding smoke tests validate a draft config before it is activated, so
	// the dispatch-time runtime must be built from that specific config version
	// rather than the tenant's active config (which may not exist yet).
	maestro.SetConfigRefRuntimeBuilder(func(ctx context.Context, tenantID string, ref tenant.ConfigRef) (*scriptrt.Runtime, error) {
		snap, fetchErr := tenantManager.GetDynamicConfigSnapshotByRef(ctx, tenantID, ref)
		if fetchErr != nil {
			return nil, fetchErr
		}
		tenantRT, constructErr := moduleloader.ConstructRuntimeFromTOML(logger, snap.ConfigTOML, tenantWorkflowExecutor)
		if constructErr != nil {
			return nil, fmt.Errorf("%w: %w", core.ErrRequestedConfigVersionCannotLoadScript, constructErr)
		}
		return tenantRT, nil
	})

	// dynamicConfigFetcher resolves the worker-side runtime config: a pinned
	// ConfigRef (smoke tests) loads that exact draft config; otherwise the
	// tenant's active config.
	dynamicConfigFetcher := func(ctx context.Context, tenantID string, ref tenant.ConfigRef) (string, error) {
		if !ref.IsZero() {
			snap, fetchErr := tenantManager.GetDynamicConfigSnapshotByRef(ctx, tenantID, ref)
			if fetchErr != nil {
				return "", fetchErr
			}
			return snap.ConfigTOML, nil
		}
		return tenantManager.GetDynamicConfig(ctx, tenantID)
	}

	if maestroConfig.EnableDynamicModules {
		temporalWorker.RegisterDynamicActivity(moduleloader.DynamicActivityDefinition(
			tenantManager,
			dynamicModuleInfra,
		))
		temporalWorker.RegisterActivity(moduleloader.DynamicConfigActivityName, moduleloader.DynamicConfigActivity(tenantManager))
		temporalWorker.RegisterDynamicWorkflow(moduleloader.DynamicWorkflowDefinition(dynamicModuleInfra))
	}

	rt.LoadModules(staticModuleLoadResult.Modules)

	// Register the module schedule reconciler.
	msw := moduleloader.RegisterModuleScheduleSync(
		temporalWorker,
		logger,
		tenantStore,
		tenantManager,
		pgxStore,
		rt,
		staticModuleLoadResult.Modules,
		tenantWorkflowExecutor,
		maestro.MaterializedViewManager,
		maestroConfig.EnableDynamicModules,
	)
	if schedErr := workflowexec.Global().CreateOrUpdateSchedule(ctx, c, msw.ScheduleRequest(temporalWorker.TaskQueue())); schedErr != nil {
		return fmt.Errorf("failed to create module schedule sync bootstrap schedule: %w", schedErr)
	}

	// Register the onboarding cleanup task: reap tenants left in configuring
	// with no updates past the staleness window.
	staleAfter := time.Duration(maestroConfig.TenantReaperStaleAfterDays) * 24 * time.Hour
	reaperInterval := time.Duration(maestroConfig.TenantReaperIntervalHours) * time.Hour
	reaper := tenantreaper.Register(temporalWorker, tenantStore, logger, staleAfter, reaperInterval)
	if schedErr := workflowexec.Global().CreateOrUpdateSchedule(ctx, c, reaper.ScheduleRequest(temporalWorker.TaskQueue())); schedErr != nil {
		return fmt.Errorf("failed to create tenant reaper schedule: %w", schedErr)
	}

	// Remove the legacy temporal-module bootstrap schedule; moduleloader now owns schedule reconciliation.
	if delErr := temporalutil.DeleteSchedule(ctx, c, "temporal_module_sync_schedules"); delErr != nil {
		var notFoundErr *serviceerror.NotFound
		if !errors.As(delErr, &notFoundErr) {
			return fmt.Errorf("failed to delete old temporal schedule sync: %w", delErr)
		}
	}

	if maestroConfig.FrontendDevServerPort > 0 {
		htmlutil.FrontendDevServerURL = fmt.Sprintf("http://%s:%d", maestroConfig.FrontendDevServerHost, maestroConfig.FrontendDevServerPort)
		logger.Info("dev mode enabled", "url", htmlutil.FrontendDevServerURL)
	} else {
		staticfiles.StaticDir = maestroConfig.StaticDir
		logger.Info("static dir configured", "path", maestroConfig.StaticDir)
	}

	// check docs
	if _, err = scriptrt.GenerateModuleDocs(rt, scriptrt.MarkdownDocGenerator()); err != nil {
		return fmt.Errorf("failed to generate module docs: %w", err)
	}

	scriptRuntimeBuilder := func(cfg string) (*scriptrt.Runtime, error) {
		return moduleloader.ConstructRuntimeFromTOML(logger, cfg, tenantWorkflowExecutor)
	}
	scriptServer, err := scriptserver.NewScriptServer(
		logger,
		modulesConfig.WorkflowLogsBaseURL,
		modulesConfig.TemporalUIBaseURL,
		maestro,
		dynamicConfigFetcher,
		scriptRuntimeBuilder,
	)
	if err != nil {
		return err
	}

	// Initialize script indexer (always enabled)
	scriptindexer.New(ctx, pgxStore, pgxStore.Pool(), c, rt, logger, scriptindexer.DefaultConfig(), temporalWorker, authMux, tenantWorkflowExecutor, scriptRuntimeBuilder)

	// Initialize temporal workflow indexer
	err = temporalindexer.SetupTemporalWorkflowIndexer(ctx, pgxStore, pgxStore.Pool(), c, temporalindexer.DefaultConfig(),
		temporalindexer.TemporalWorkflowTypesToIndex,
		temporalWorker, authMux, modulesConfig.WorkflowLogsBaseURL, tenantWorkflowExecutor)
	if err != nil {
		return fmt.Errorf("failed to setup temporal workflow indexer: %w", err)
	}

	replServer := replserver.NewREPLServer(temporalWorker, rt, maestroConfig.RequireUIAuth, pgxStore, func(c string) (*scriptrt.Runtime, error) {
		return moduleloader.ConstructRuntimeFromTOML(logger, c, tenantWorkflowExecutor)
	}, tenantWorkflowExecutor)
	docsRuntimeBuilder := newDocsRuntimeBuilder(
		maestroConfig.EnableDynamicModules,
		rt,
		dynamicConfigFetcher,
		func(configTOML string) (*scriptrt.Runtime, error) {
			docsRuntime, _, buildErr := moduleloader.ConstructDocsRuntimeFromTOML(logger, configTOML)
			return docsRuntime, buildErr
		},
	)
	ds := docserver.NewDocServer(docsRuntimeBuilder)
	debugServer := debug.NewDebugServer(logger)

	// In dynamic mode each tenant mux registers its own MCP handler wired to
	// that tenant's modules (BuildHTTPMuxFromTOML); registering the boot-time
	// static server here would shadow every tenant, since WithTenantRouting
	// serves the static mux first for any path it knows.
	var mcpServer *mcpserver.McpServer
	if !maestroConfig.EnableDynamicModules {
		mcpServer = mcpserver.NewMcpServer(mcpserver.NewModuleRegistryFromModules(staticModuleLoadResult.Modules))
	}

	statusServer := statusserver.New(logger, pgxStore.Pool(), c, statusserver.DefaultConfig())
	defer statusServer.Close()

	// Redirect root to monitor overview or workflow runs depending on loaded modules
	if ok := staticModuleLoadResult.Modules.ModuleLoaded("monitor"); ok {
		mux.Handle("GET /{$}", router.TenantRedirectHandler("/monitor"))
	} else {
		mux.Handle("GET /{$}", router.TenantRedirectHandler("/indexer/workflow_runs?dir=desc&filter_status=RUNNING&page=1&page_size=25&sort=started_at"))
	}

	authMux.HandlePublicFunc("GET /auth/profile", authprofile.Handler(logger, authorizer))
	authMux.HandlePublicFunc("GET /static/{file...}", staticfiles.Serve)
	authMux.HandlePublic("GET /metrics", promhttp.Handler())
	authz.RegisterTemporalWebAuthorization(authMux)
	if routeErr := temporalcodec.RegisterRoutes(authMux, maestroConfig.TemporalPayloadCompression, externalStorage); routeErr != nil {
		return fmt.Errorf("initialize Temporal payload endpoint: %w", routeErr)
	}
	preferenceStore, err := userpreference.NewStore(pgxStore.Pool())
	if err != nil {
		return fmt.Errorf("create user preference store: %w", err)
	}
	preferenceServer, err := userpreference.NewServer(preferenceStore)
	if err != nil {
		return fmt.Errorf("create user preference server: %w", err)
	}
	preferenceServer.RegisterRoutes(authMux)
	scriptServer.RegisterRoutes(authMux)
	replServer.RegisterRoutes(authMux)
	// Public routes bypass login enforcement and tenant middleware entirely.
	debugServer.RegisterRoutes(publicRoutes)
	statusServer.RegisterRoutes(publicRoutes) // /status is probed by external monitors
	mcpServer.RegisterRoutes(authMux)
	ds.RegisterRoutes(authMux)
	onboardingServer := onboarding.NewServer(
		logger,
		tenantStore,
		onboarding.WithTenantConfigDefaults(onboarding.TenantConfigDefaults{
			EnvColor:            modulesConfig.EnvColor,
			TemporalUIBaseURL:   modulesConfig.TemporalUIBaseURL,
			WorkflowLogsBaseURL: modulesConfig.WorkflowLogsBaseURL,
		}),
		onboarding.WithSmokeTestStore(smoketeststore.NewPGX(pgxStore.Pool())),
		onboarding.WithSmokeTestDispatcher(onboarding.NewTemporalSmokeTestDispatcher(temporalWorker.TaskQueue(), maestro)),
	)
	htmlutil.EnableOnboardingUI = maestroConfig.EnableOnboardingUI
	onboardingServer.RegisterRoutes(authMux, maestroConfig.EnableOnboardingUI)
	if maestroConfig.EnableOnboardingUI {
		tenantmanager.NewLifecycleServer(logger, tenantManager).RegisterRoutes(authMux)
	}

	// Legacy startup loading is limited to the default tenant.
	defaultTenantScriptCtx := tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String())
	if maestroConfig.LoadScriptsFromFolder != "" {
		logger.Info("loading scripts from folder", "script-folder", maestroConfig.LoadScriptsFromFolder)
		var absScriptsFolder string
		absScriptsFolder, err = filepath.Abs(maestroConfig.LoadScriptsFromFolder)
		if err != nil {
			return fmt.Errorf("failed to build absolute path for %s: %w", maestroConfig.LoadScriptsFromFolder, err)
		}
		err = loadScriptsIntoStore(defaultTenantScriptCtx, rt, logger, os.DirFS(absScriptsFolder), pgxStore)
		if err != nil {
			if errors.Is(err, store.ErrScriptsManaged) {
				logger.Info("skipping legacy startup scripts for a release-managed tenant")
			} else {
				return fmt.Errorf("failed to load scripts into store: %w", err)
			}
		}
	}

	// Module-registered smoke-test scripts are not seeded into the DB: they are
	// served from the binary's embedded files via the smokescripts overlay on
	// Remediation Orchestrator's store (see core.New above).

	if maestroConfig.LoadLatestScriptsAtStartup != "" {
		go loadLatestScripts(defaultTenantScriptCtx, rt, logger, pgxStore)
	}

	// Resolve seed type and node counts
	slurmNVL72 := maestroConfig.PopulateSeedType == "nvl72"
	historyNVL72 := maestroConfig.PopulateSeedType == "nvl72"
	slurmNodeCount := maestroConfig.SlurmTestNodeCount
	historyNodeCount := maestroConfig.HistoryTestNodeCount
	if maestroConfig.PopulateNodeCount > 0 {
		if maestroConfig.PopulateSlurmDB {
			slurmNodeCount = maestroConfig.PopulateNodeCount
		}
		if maestroConfig.PopulateHistoryDB {
			historyNodeCount = maestroConfig.PopulateNodeCount
		}
	}

	// Check if we should populate the Slurm database with test data
	if maestroConfig.PopulateSlurmDB {
		logger.Info("populating Slurm database with test data",
			slog.Int("node_count", slurmNodeCount),
			slog.Bool("nvl72_racks", slurmNVL72),
			slog.Int("partition_count", 5),
			slog.Int("reservation_count", 10))

		var nodeCount int
		nodeCount, err = slurm.PrepopulateConfiguredTenantDBs(ctx, pgxStore.Pool(), tenantStore, slurmNodeCount, 5, 10, slurmNVL72, maestroConfig.SyncSlurmDBToNodeRegistry, false)
		if err != nil {
			return fmt.Errorf("failed to populate Slurm database: %w", err)
		}
		logger.Info("successfully populated Slurm database", slog.Int("created_nodes", nodeCount))
	}

	// Check if we should populate the node history database with test data
	if maestroConfig.PopulateHistoryDB {
		logger.Info("populating node history database with test data",
			slog.Int("node_count", historyNodeCount),
			slog.Bool("nvl72_racks", historyNVL72))

		slurmseed.RegisterStubBreakfixWorkflow(temporalWorker)

		// Call the history.PrepopulateDB function directly
		var historyEntryCount int
		historyEntryCount, err = history.PrepopulateDB(ctx, pgxStore.Pool(), 1, historyNodeCount, historyNVL72)
		if err != nil {
			return fmt.Errorf("failed to populate node history database: %w", err)
		}
		var stubWorkflowCount int
		stubWorkflowCount, err = slurmseed.SeedStubWorkflowsForActiveHistory(ctx, pgxStore.Pool(), c, temporalWorker.TaskQueue(), tenantWorkflowExecutor)
		if err != nil {
			return fmt.Errorf("failed to seed Slurm breakfix stub workflows: %w", err)
		}
		logger.Info("successfully populated node history database",
			slog.Int("created_entries", historyEntryCount),
			slog.Int("stub_workflows", stubWorkflowCount))
	}

	// Check if we should populate the node registry database with test data
	if maestroConfig.PopulateNodeRegistryDB {
		logger.Info("populating node registry database with test data",
			slog.Int("node_count", maestroConfig.NodeRegistryTestNodeCount))

		// Call the noderegistry.SeedDB function directly
		var nodeCount int
		nodeCount, err = noderegistry.SeedDB(ctx, pgxStore.Pool(), maestroConfig.NodeRegistryTestNodeCount, true)
		if err != nil {
			return fmt.Errorf("failed to populate node registry database: %w", err)
		}
		logger.Info("successfully populated node registry database",
			slog.Int("created_nodes", nodeCount))
	}

	// Set up auth (provider chain, optional browser login routes, session cleanup).
	authSys, authErr := auth.Setup(ctx, authConfigFromMaestro(maestroConfig), session.NewPgStore(pgxStore.Pool()), originalMux, logger)
	if authErr != nil {
		return authErr
	}
	htmlutil.LogoutEnabled = maestroConfig.DexBackendURL != ""
	htmlutil.AmplitudeAPIKey = maestroConfig.AmplitudeAPIKey

	hashLookup := staticfiles.GetHashLookup()
	staticProvider := staticfiles.GetManifestProvider()

	// Middleware stack (execution order, outermost runs first):
	// 1. WithTemporalRuntimeMiddleware - injects Temporal client and task queue into request context
	// 2. auth.Middleware - extracts claims from token/session into context
	// 3. RequireLoginMiddleware - redirects unauthenticated browser requests (needs claims from step 2)
	// 4. WithRequestLogger - creates request-scoped logger with tenant tags
	// 5. WithRequestContext - injects static URLs, theme, tenant selection + enrichment
	// 6. WithPageRecoveryHandler - needs step 5's context to resolve error-page assets
	// 7. WithAuthorizer - scope checker + role resolution (must run after tenant context from step 5)
	// 8. WithTenantRouting - serves static routes first, then tenant dynamic routes
	var tenantMuxResolver router.TenantMuxResolver
	var dynamicSetterLookup moduleloader.DynamicMaintenanceModeSetterLookup
	if maestroConfig.EnableDynamicModules {
		tenantMuxResolver, dynamicSetterLookup = moduleloader.NewDynamicTenantRouting(logger, tenantManager, moduleloader.ModuleInfra{
			Infra: modules.Infra{
				Store:                  pgxStore,
				Pool:                   pgxStore.Pool(),
				Logger:                 logger,
				TenantWorkflowExecutor: tenantWorkflowExecutor,
			},
			Authorizer: authorizer,
		})
	}

	// maintenanceModeSetter is constructed here, after dynamicSetterLookup is fully assigned,
	// so the closure receives an immutable snapshot of the lookup rather than a late-assigned reference.
	maintenanceModeSetter := workflowserver.MaintenanceModeSetter(func(ctx context.Context, enabled bool, updatedBy string) error {
		if dynamicSetterLookup != nil {
			if tc := tenant.FromContext(ctx); tc != nil {
				tenantKey := tc.TenantID
				if tenantKey == "" {
					if u := tc.PrimaryTenantUUID(); u != nil {
						tenantKey = u.String()
					}
				}
				if tenantKey != "" {
					setter, setterErr := dynamicSetterLookup(ctx, tenantKey)
					if setterErr != nil {
						return fmt.Errorf("failed to resolve maintenance mode setter for tenant %q: %w", tenantKey, setterErr)
					}
					if setter != nil {
						return setter(ctx, enabled, updatedBy)
					}
				}
			}
		}
		if staticModuleLoadResult.MaintenanceModeSetter == nil {
			return fmt.Errorf("maintenance_mode feature flag is not configured")
		}
		return workflowserver.MaintenanceModeSetter(staticModuleLoadResult.MaintenanceModeSetter)(ctx, enabled, updatedBy)
	})
	workflowServer := workflowserver.NewServer(pgxStore, maestro, logger, maintenanceModeSetter)
	workflowServer.RegisterRoutes(authMux)

	tenantRoutedMux := router.WithTenantRouting(originalMux, tenantMuxResolver)
	handlerWithAuthorizer := authz.WithAuthorizer(authorizer, tenantRoutedMux)
	handlerWithRecovery := router.WithPageRecoveryHandler(logger, handlerWithAuthorizer)
	handlerWithContext := router.WithRequestContext(tenantManager, hashLookup, handlerWithRecovery, staticProvider)
	handlerWithPreferences, err := userpreference.WithStore(handlerWithContext, preferenceStore)
	if err != nil {
		return fmt.Errorf("configure user preference middleware: %w", err)
	}
	handlerWithLogger := router.WithRequestLogger(logger, handlerWithPreferences)
	handlerWithRequireLogin := authSys.RequireLoginMiddleware()(handlerWithLogger)
	handlerWithAuth := authSys.Middleware()(handlerWithRequireLogin)
	protectedHandler := temporalutil.WithTemporalRuntimeMiddleware(c, temporalWorker.TaskQueue(), maestroConfig.TemporalNamespace, handlerWithAuth)
	handler := router.WithPublicRouting(publicMux, protectedHandler)

	// Create and start tasks
	var g run.Group
	if callHomeServer != nil {
		g.Add(callHomeServer.Run, func(error) {
			if closeErr := callHomeServer.Close(); closeErr != nil {
				logger.Warn("failed to stop Agent call-home runtime", slog.Any("error", closeErr))
			}
		})
	}
	{
		// run temporal worker
		interruptCh := make(chan any)
		g.Add(func() error {
			err := temporalWorker.Run(interruptCh)
			if err != nil {
				return fmt.Errorf("error while running temporal worker: %w", err)
			}
			return nil
		}, func(err error) {
			close(interruptCh)
		})
	}
	g.Add(authSys.RunCleanup, authSys.StopCleanup)
	if maestroConfig.EnablePprof {
		pprofMux := http.NewServeMux()
		pprofMux.HandleFunc("GET /debug/pprof/", pprof.Index)
		pprofMux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		pprofMux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		pprofMux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		pprofMux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

		var pprofListener net.Listener
		g.Add(func() error {
			var err error
			pprofListener, err = net.Listen("tcp", pprofListenAddress)
			if err != nil {
				return fmt.Errorf("failed to listen for runtime profiling on %s: %w", pprofListenAddress, err)
			}

			logger.Info("runtime profiling enabled", slog.String("address", pprofListenAddress))
			if err := http.Serve(pprofListener, pprofMux); err != nil {
				return fmt.Errorf("failed to serve runtime profiles: %w", err)
			}
			return nil
		}, func(err error) {
			if pprofListener != nil {
				pprofListener.Close()
			}
		})
	}
	{
		var httpListener net.Listener
		g.Add(func() error {
			var err error
			listenPort := maestroConfig.MaestroListenPort
			listenAddress := maestroHTTPListenAddress(maestroConfig)
			httpListener, err = net.Listen("tcp", listenAddress)
			if err != nil {
				return fmt.Errorf("error listening on %s: %w", listenAddress, err)
			}

			logger.Info("listening on port %d", slog.Int("port", listenPort))

			telemetryHandler := otelhttp.NewHandler(handler, "server")
			compressedHandler := gzhttp.GzipHandler(telemetryHandler)
			httpServer := &http.Server{
				BaseContext: func(net.Listener) context.Context { return historyContext },
				Handler: router.WithErrorLoggingHandler(logger,
					router.WithRecoveryHandler(logger, compressedHandler)),
			}

			err = httpServer.Serve(httpListener)
			if err != nil {
				return fmt.Errorf("error while serving http server: %w", err)
			}
			return nil
		}, func(err error) {
			statusServer.Close()
			if httpListener != nil {
				httpListener.Close()
			}
		})
	}

	g.Add(run.SignalHandler(ctx, syscall.SIGINT, syscall.SIGTERM))
	return g.Run()
}

func newDocsRuntimeBuilder(
	dynamicModulesEnabled bool,
	staticRuntime *scriptrt.Runtime,
	configFetcher func(context.Context, string, tenant.ConfigRef) (string, error),
	runtimeConstructor func(string) (*scriptrt.Runtime, error),
) docserver.DocsRuntimeBuilder {
	if !dynamicModulesEnabled {
		return func(*http.Request) (*scriptrt.Runtime, error) {
			return staticRuntime, nil
		}
	}

	return func(r *http.Request) (*scriptrt.Runtime, error) {
		configTOML, err := configFetcher(r.Context(), router.TenantValueFromRequest(r), tenant.ConfigRef{})
		if err != nil {
			return nil, fmt.Errorf("failed to fetch tenant docs config: %w", err)
		}

		docsRuntime, err := runtimeConstructor(configTOML)
		if err != nil {
			return nil, fmt.Errorf("failed to construct tenant docs runtime: %w", err)
		}
		return docsRuntime, nil
	}
}

func maestroHTTPListenAddress(maestroConfig *config.Config) string {
	return net.JoinHostPort(maestroConfig.MaestroListenAddress, strconv.Itoa(maestroConfig.MaestroListenPort))
}

func loadScriptsIntoStore(ctx context.Context, rt *scriptrt.Runtime, l *slog.Logger, scriptsFolder fs.FS, st store.Store) error {
	entries, err := fs.ReadDir(scriptsFolder, ".")
	if err != nil {
		return fmt.Errorf("could not read entries in folder: %w", err)
	}

	contentsByName := map[string]string{}
	depsByName := map[string][]string{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".star") {
			continue
		}
		var raw []byte
		raw, err = fs.ReadFile(scriptsFolder, entry.Name())
		if err != nil {
			return fmt.Errorf("could not read script %s: %w", entry.Name(), err)
		}
		contentsByName[entry.Name()] = string(raw)
		var depNames []string
		depNames, err = scriptrt.ExtractLoadScriptNames(entry.Name(), string(raw))
		if err != nil {
			return fmt.Errorf("failed to extract load() names for script %s: %w", entry.Name(), err)
		}
		depsByName[entry.Name()] = depNames
	}

	order, err := toposort.Sort(depsByName)
	if err != nil {
		return fmt.Errorf("failed to topo-sort scripts in folder: %w", err)
	}

	for _, scriptToMaybeAdd := range order {
		contents := contentsByName[scriptToMaybeAdd]
		contentsHash := scriptrt.ContentsToHash(contents)

		edges := make([]scriptrt.DependencyEdge, len(depsByName[scriptToMaybeAdd]))
		for i, depName := range depsByName[scriptToMaybeAdd] {
			var latestDep *scriptrt.Script
			latestDep, err = st.GetLatestVersionOfScript(ctx, depName)
			if err != nil {
				return fmt.Errorf("script %s: failed to resolve dependency %s: %w", scriptToMaybeAdd, depName, err)
			}
			edges[i] = scriptrt.DependencyEdge{Name: depName, DependencyScriptID: latestDep.ID}
		}

		storedScript, err := st.GetLatestVersionOfScript(ctx, scriptToMaybeAdd)
		if err != nil {
			if !errors.Is(err, store.ErrRowNotFound) {
				return fmt.Errorf("error encountered while getting script %s from DB: %w", scriptToMaybeAdd, err)
			}
		} else {
			var currentEdges []scriptrt.DependencyEdge
			currentEdges, err = st.GetScriptDependencies(ctx, storedScript.ID)
			if err != nil {
				return fmt.Errorf("script %s: failed to get current dependencies: %w", scriptToMaybeAdd, err)
			}
			if storedScript.ContentsSHA256 == contentsHash && scriptrt.DependencyEdgesEqual(currentEdges, edges) {
				continue
			}
		}

		persisted, err := st.WriteScriptsAtomically(ctx, []store.ScriptWrite{{
			ScriptName:      scriptToMaybeAdd,
			ScriptContents:  contents,
			DependencyEdges: edges,
		}}, "-load-scripts-from-folder")
		if err != nil {
			return fmt.Errorf("failed to add new script %s: %w", scriptToMaybeAdd, err)
		}
		script := persisted[0]

		session, err := scriptrt.LoadScriptWithPinnedDependencies(ctx, rt, st, script)
		if err != nil {
			// Script is already persisted; only entrypoint registration is skipped.
			// This happens when a script references a module not configured in this
			// deployment (e.g. a kubernetes script on a machine without k8s configured).
			l.Warn("skipping entrypoint registration for script", "script", scriptToMaybeAdd, "error", err)
			continue
		}
		if err := core.PersistEntrypoints(ctx, st, session); err != nil {
			return fmt.Errorf("couldn't persist entrypoints for script %s: %w", scriptToMaybeAdd, err)
		}
	}
	return nil
}

func loadLatestScripts(ctx context.Context, rt *scriptrt.Runtime, l *slog.Logger, st store.Store) {
	scriptNames, err := st.GetAllScriptNames(ctx)
	if err != nil {
		l.Error("failed to get all script names", slog.Any("error", err))
		return
	}

	for _, scriptName := range scriptNames {
		script, err := st.GetLatestVersionOfScript(ctx, scriptName)
		if err != nil {
			l.Error("failed to get latest version of script", slog.String("script_name", scriptName), slog.Any("error", err))
			continue
		}

		session, err := scriptrt.LoadScriptWithPinnedDependencies(ctx, rt, st, script)
		if err != nil {
			l.Error("failed to load script", slog.String("script_name", scriptName), slog.Any("error", err))
			continue
		}
		if err := core.PersistEntrypoints(ctx, st, session); err != nil {
			if errors.Is(err, store.ErrScriptsManaged) {
				l.Info("skipping legacy entrypoint refresh for a release-managed tenant")
				return
			}
			l.Error("failed to persist entrypoints", slog.String("script_name", scriptName), slog.Any("error", err))
			continue
		}
	}
}

// unsupportedAuthorizationProviderError reports a provider that newAuthorizer cannot build.
type unsupportedAuthorizationProviderError struct {
	Provider string
}

func (e *unsupportedAuthorizationProviderError) Error() string {
	return fmt.Sprintf("unsupported authorization provider %q", e.Provider)
}

func newAuthorizer(cfg *config.Config, logger *slog.Logger) (authz.Authorizer, error) {
	switch cfg.AuthorizationProvider {
	case config.AuthorizationProviderRBAC:
		logger.Info("using RBAC authorization provider")
		authorizer := authz.NewRBACAuthorizer(strings.Split(cfg.SiteAdminGroups, ",")...)
		if strings.TrimSpace(strings.ReplaceAll(cfg.SiteAdminGroups, ",", "")) == "" {
			logger.Warn("MAESTRO_SITE_ADMIN_GROUPS is empty while MAESTRO_AUTHORIZATION_PROVIDER=rbac; site:admin routes will deny all users")
		}
		return authorizer.WithSiteRoleMapping(cfg.SiteRoleMapping), nil
	case "", config.AuthorizationProviderNone:
		logger.Info("authorization disabled (allow-all)")
		return authz.NewAllowAllAuthorizer(), nil
	default:
		return nil, &unsupportedAuthorizationProviderError{Provider: cfg.AuthorizationProvider}
	}
}
