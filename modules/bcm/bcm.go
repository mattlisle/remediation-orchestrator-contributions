// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package bcm interacts with BCM (Base Command Manager), which is used to build and manage ML clusters.
// In systems supported by Remediation Orchestrator, this is most commonly used along with Slurm (BCM/Slurm) to provide the
// infrastructure necessary to expose the GPU-hardware to users to execute ML workloads.
//
// More info about BCM can be found in the BCM Developer Manual: https://docs.nvidia.com/base-command-manager/manuals/11/developer-manual.pdf.
//
// BCM module mostly exposes and interacts with the BCM API.  This is needed to perform direct operations
// on nodes in contexts where Remediation Orchestrator needs lower-level access in order for its scripted flows to succeed.
package bcm

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	ocicore "github.com/oracle/oci-go-sdk/v65/core"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci/ocicompute"
	sshmod "github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/cspdiscovereddomainsstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/entrypointpoller"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ratelimiter"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// OciComputeProvider is the interface BCM requires for interacting with OCI compute resources.
type OciComputeProvider interface {
	TenancyOCID(ctx workflow.Context) (string, error)
	ListGpuMemoryFabrics(ctx workflow.Context) ([]*ocicompute.OciGpuMemoryFabricSummary, error)
	ListComputeHosts(ctx workflow.Context, computeGpuMemoryFabricOCID, lifecycleState, health string) ([]*ocicompute.OciComputeHost, error)
}

// InventoryProvider is the small BCM inventory/sysinfo surface CSP modules use
// when they need host-level data their cloud APIs do not expose.
type InventoryProvider interface {
	FetchNodesWithCloudSettings(ctx context.Context) ([]NodeWithCloudSettings, error)
	FetchSysInfo(ctx context.Context, uuids []string) ([]SysInfoCollector, error)
}

// AppendSysInfoTopologyProperties appends BCM sysinfo fields as topology
// properties. CSP providers reuse this so GPU serial capture stays consistent.
func AppendSysInfoTopologyProperties(props []knowledge.Property, collector SysInfoCollector) []knowledge.Property {
	appendProperty := func(propType, value string) {
		if strings.TrimSpace(value) != "" {
			props = append(props, knowledge.Property{Type: propType, Value: value})
		}
	}

	appendProperty("bcm_ref_device_uuid", collector.UUID)
	appendProperty("bcm_vendorTag", strings.TrimSpace(collector.VendorTag))
	serials := make([]string, 0, len(collector.GPUs))
	for _, gpu := range collector.GPUs {
		appendProperty("bcm_driver", gpu.DriverVersion)
		appendProperty("bcm_vBios", gpu.BiosVersion)
		appendProperty("bcm_serial", gpu.SerialNumber)
		serials = append(serials, gpu.SerialNumber)
	}
	appendProperty("gpu_serial_hash", calcGPUSerialsHash(serials))
	return props
}

const (
	DefaultRetryInitialSleepDuration                = 5 * time.Minute
	DefaultRetryMaxSleepDuration                    = 1 * time.Hour
	DefaultActivityMaxDuration                      = 30 * 24 * time.Hour
	DefaultMaxAvailableOciNodesToDeferToRackScaleup = 14

	// FeatureFlagBcmUseStatusChangeDetection enables the new workflow version that uses
	// status change detection instead of only relying on uptime comparison
	FeatureFlagBcmUseStatusChangeDetection = "bcm_use_status_change_detection"

	// FeatureFlagBcmRateLimiter enables the Temporal rate limiter for BCM requests.
	// When enabled, rate-limited BCM operations (e.g. get_server_status) wait for
	// permission from the BCM rate limiter workflow before calling the activity.
	FeatureFlagBcmRateLimiter = "bcm_rate_limiter"

	defaultBcmRequestsPerSecond = 2.0

	// Keep a no-op SideEffect for backward compatibility with existing workflow histories.
	bcmDuplicateVendorTagMetricSideEffectVersion = "bcm_duplicate_vendor_tag_metric_sideeffect"

	bcmSysinfoCompactActivitiesVersion = "bcm_sysinfo_compact_activities"

	bcmNodeReadinessVersion = "bcm_node_readiness_wait_for_success"

	// Histories from builds that rejected an empty compartment ID end get_oci_node before get_oci_gpu_memory_cluster.
	bcmOciNodeOptionalCompartmentVersion = "bcm_oci_node_optional_compartment"

	// Histories from builds that checked DOWN once run get_node_status before remove_device instead of wait_for_node_status.
	bcmRemoveDeviceWaitForDownVersion = "bcm_remove_device_wait_for_down"

	nodeReadinessPollInterval = 30 * time.Second
	nodeReadinessMaxDuration  = 10 * time.Minute
)

type Module struct {
	name                           string
	slurmClusterID                 string
	waitForNodeUptimeSleepDuration time.Duration
	initialPollingDelay            time.Duration

	store              store.Store
	rt                 *scriptrt.Runtime
	ociComputeModule   OciComputeProvider // Optional OCI compute module for health checks
	featureFlagsModule FeatureFlagGetter  // Feature flags module for workflow versioning
	commandExecutor    *command.Module    // command executor for uptime verification
	config             *ModuleConfig
	metrics            *metrics
	poller             *entrypointpoller.Poller // Created when PollOciNodesInterval is set
	activities         *bcmActivities
	rateLimit          float64

	getNodeFn                        temporalutil.ExecuteActivityFunc[getNodeArgs, getNodeResult]
	getNodeWithCloudSettingsFn       temporalutil.ExecuteActivityFunc[getNodeWithCloudSettingsArgs, getNodeWithCloudSettingsResult]
	getNodesFn                       temporalutil.ExecuteActivityFunc[getNodesArgs, getNodesResult]
	resetNodeFn                      temporalutil.ExecuteActivityFunc[resetNodeArgs, bcmResetNodeResult]
	restartNodeFn                    temporalutil.ExecuteActivityFunc[restartNodeArgs, restartNodeResult]
	terminateNodeFn                  temporalutil.ExecuteActivityFunc[terminateNodeArgs, terminateNodeResult]
	closeNodeFn                      temporalutil.ExecuteActivityFunc[closeNodeArgs, closeNodeResult]
	waitForNodeTerminatedFn          temporalutil.ExecuteActivityFunc[waitForNodeTerminatedArgs, waitForNodeTerminatedResult]
	powerOnNodeFn                    temporalutil.ExecuteActivityFunc[powerOnNodeArgs, powerOnNodeResult]
	powerOffNodeFn                   temporalutil.ExecuteActivityFunc[powerOffNodeArgs, powerOffNodeResult]
	bulkRecreateFn                   temporalutil.ExecuteActivityFunc[bulkRecreateArgs, bulkRecreateResult]
	getNodeStatusFn                  temporalutil.ExecuteActivityFunc[getNodeStatusArgs, getNodeStatusResult]
	getNodeStatusListFn              temporalutil.ExecuteActivityFunc[getNodeStatusListArgs, getNodeStatusListResult]
	getNodeStatusesByHostnameFn      temporalutil.ExecuteActivityFunc[getNodeStatusesByHostnameArgs, getNodeStatusesByHostnameResult]
	waitForNodeStatusFn              temporalutil.ExecuteActivityFunc[waitForNodeStatusArgs, waitForNodeStatusResult]
	waitForNodeStatusChangedFn       temporalutil.ExecuteActivityFunc[waitForNodeStatusChangedArgs, waitForNodeStatusChangedResult]
	getOciCloudNodeFn                temporalutil.ExecuteActivityFunc[getOciCloudNodeArgs, getOciCloudNodeResult]
	getNodeForCloudComputeInstanceFn temporalutil.ExecuteActivityFunc[getNodeForCloudComputeInstanceArgs, getNodeForCloudComputeInstanceResult]
	getOciGpuMemoryClusterFn         temporalutil.ExecuteActivityFunc[getOciGpuMemoryClusterArgs, getOciGpuMemoryClusterResult]
	getAvailableOciNodesFn           temporalutil.ExecuteActivityFunc[getAvailableOciNodesArgs, getOciNodesResult]
	getOciNodesFn                    temporalutil.ExecuteActivityFunc[getOciNodesArgs, getOciNodesResult]
	// Keep the full sysinfo collector activity registered so existing histories can replay.
	legacyGetSysInfoCollectorsFn temporalutil.ExecuteActivityFunc[getSysInfoCollectorsArgs, getSysInfoCollectorsResult]
	getVendorTagsFn              temporalutil.ExecuteActivityFunc[getSysInfoCollectorsArgs, getVendorTagsResult]
	getSysinfoFn                 temporalutil.ExecuteActivityFunc[getSysInfoCollectorsArgs, getSysinfoResult]
	getSysinfoGPUsHashFn         temporalutil.ExecuteActivityFunc[getSysInfoCollectorsArgs, getSysinfoGPUsHashResult]
	isAvailableFn                temporalutil.ExecuteActivityFunc[isAvailableArgs, availableResult]
	getServerStatusFn            temporalutil.ExecuteActivityFunc[getServerStatusArgs, getServerStatusResult]
	isSlurmConfigFrozenFn        temporalutil.ExecuteActivityFunc[isSlurmConfigFrozenArgs, isSlurmConfigFrozenResult]
	removeDeviceFn               temporalutil.ExecuteActivityFunc[removeDeviceArgs, removeDeviceResult]
	getCategoriesFn              temporalutil.ExecuteActivityFunc[getCategoriesArgs, getCategoriesResult]

	discoverOciFabricsScheduleEnabled bool
	discoverOciFabricsInterval        time.Duration
	insertOciCSPDomainSnapshotFn      temporalutil.ExecuteActivityFunc[insertOciCSPDomainSnapshotArgs, struct{}]
	upsertOciCSPDiscoveredDomainsFn   temporalutil.ExecuteActivityFunc[upsertOciCSPDiscoveredDomainsArgs, struct{}]
}

// FeatureFlagGetter is an interface for checking feature flags
type FeatureFlagGetter interface {
	IsEnabled(ctx workflow.Context, flagName string) (bool, error)
}

// ModuleConfig configures one BCM head node.
//
//moduleforms:title BCM
//moduleforms:summary Reads and controls nodes through Base Command Manager
type ModuleConfig struct {
	// URL is the URL to the BCM service running on the BCM head node, as accessible to the Remediation Orchestrator service installed in the same data center.
	URL string `toml:"url" form:"required"`
	// SlurmClusterID is the cluster ID of the associated Slurm cluster. The
	// form leaves it out; existing configs keep it through TOML.
	// TODO: remove once cluster IDs give way to tenant scoping.
	SlurmClusterID string `toml:"slurm_cluster_id" form:"-"`
	// CertFile is the path to the certificate file for the BCM service.
	CertFile string `toml:"cert_file"`
	// CertKeyFile is the path to the key file for the BCM service.
	CertKeyFile string `toml:"cert_key_file"`
	// DisableSSLVerification is a flag to disable SSL verification for the BCM service.
	DisableSSLVerification bool `toml:"disable_ssl_verification"`
	// UseSSHTunnel routes BCM RPC traffic through an SSH tunnel. The ssh
	// module must be configured too.
	UseSSHTunnel bool `toml:"use_ssh_tunnel"`
	// SSHTunnelHost is the host to tunnel through when use_ssh_tunnel is enabled.
	// If empty, the SSH module's configured jumpbox is used for backward compatibility.
	SSHTunnelHost string `toml:"ssh_tunnel_host"`
	// SSHTunnelHostClusterID is used to look up the tunnel host's cached
	// Teleport node ID. The form leaves it out; existing configs keep it
	// through TOML.
	// TODO: remove once cluster IDs give way to tenant scoping.
	SSHTunnelHostClusterID string `toml:"ssh_tunnel_host_cluster_id" form:"-"`
	// WaitForNodeUptimeSleepDurationOverride overrides all wait for node uptime sleep durations.
	// This is typically used with integration testing.
	WaitForNodeUptimeSleepDurationOverride time.Duration `toml:"wait_for_node_uptime_sleep_duration_override" form:"-"`
	// InitialPollingDelayOverride overrides the initial delay before polling for node status.
	// This is typically used with integration testing. Default is 5 minutes.
	InitialPollingDelayOverride time.Duration `toml:"initial_polling_delay_override" form:"-"`
	// PollOciNodesInterval is how often to poll for OCI nodes, as a duration
	// such as 10m. Leave it blank to turn the poller off.
	PollOciNodesInterval string `toml:"poll_oci_nodes_interval" form:"duration,label=Poll OCI Nodes Interval"`
	// EnableOciBCM enables integration with the OCI compute module for health checks.
	// When enabled, the BCM module will use OCI compute module to filter nodes based on compute host health.
	EnableOciBCM bool `toml:"enable_oci_compute_integration" form:"label=Enable OCI Compute Integration"`
	// MaxAvailableOciNodesToDeferToRackScaleup is the maximum number of available OCI nodes that can be processed
	// before deferring to rack scaleup. Racks with more than this number of healthy and available compute hosts
	// will be ignored as they'll be scaled up by SRE through rack scaleup. The default is 14.
	MaxAvailableOciNodesToDeferToRackScaleup int `toml:"max_available_oci_nodes_to_defer_to_rack_scaleup" form:"label=Max Available OCI Nodes To Defer To Rack Scaleup"`
	// RequestsPerSecond is the rate limit for BCM requests when the bcm_rate_limiter
	// feature flag is enabled. Applies to rate-limited BCM operations (e.g. get_server_status).
	// Default is 2.0. Set to 0 to use the default.
	RequestsPerSecond float64 `toml:"requests_per_second"`
	// EnableOciFabricDiscoverySchedule enables the scheduled workflow that discovers
	// unregistered OCI GPU memory fabrics and persists them to the CSP discovered domains store.
	// Requires enable_oci_compute_integration to be set.
	EnableOciFabricDiscoverySchedule bool `toml:"enable_oci_fabric_discovery_schedule" form:"label=Enable OCI Fabric Discovery Schedule"`
	// OciFabricDiscoveryInterval is the interval between discovery runs (e.g. "15m", "1h").
	// Required when enable_oci_fabric_discovery_schedule is set.
	OciFabricDiscoveryInterval string `toml:"oci_fabric_discovery_interval" form:"duration,label=OCI Fabric Discovery Interval"`
	// SlurmConfigFrozen reports slurm.conf as frozen without asking BCM, for clusters
	// that freeze it in a way BCM's file write status does not show.
	SlurmConfigFrozen bool `toml:"slurm_config_frozen"`
}

// Dependencies lets onboarding reject a bcm table without the modules its
// settings need: ssh when use_ssh_tunnel is set, and ocicompute when
// enable_oci_fabric_discovery_schedule or enable_oci_compute_integration is
// set. Without ocicompute the first fails NewModule and the second silently
// skips the health filter.
func (bcmc ModuleConfig) Dependencies() []string {
	var deps []string
	if bcmc.UseSSHTunnel {
		deps = append(deps, "ssh")
	}
	if bcmc.EnableOciFabricDiscoverySchedule || bcmc.EnableOciBCM {
		deps = append(deps, "ocicompute")
	}
	return deps
}

func (bcmc ModuleConfig) Validate() error {
	if bcmc.URL == "" {
		return fmt.Errorf("BCM config must have url")
	}

	if bcmc.PollOciNodesInterval != "" {
		if _, err := time.ParseDuration(bcmc.PollOciNodesInterval); err != nil {
			return fmt.Errorf("invalid poll oci nodes interval: %w", err)
		}
	}

	if bcmc.MaxAvailableOciNodesToDeferToRackScaleup < 0 {
		return fmt.Errorf("max_available_oci_nodes_to_defer_to_rack_scaleup must be non-negative")
	}

	if bcmc.RequestsPerSecond < 0 {
		return fmt.Errorf("requests_per_second must be non-negative")
	}

	if bcmc.EnableOciFabricDiscoverySchedule {
		if !bcmc.EnableOciBCM {
			return fmt.Errorf("enable_oci_compute_integration must be set when enable_oci_fabric_discovery_schedule is set")
		}
		if bcmc.OciFabricDiscoveryInterval == "" {
			return fmt.Errorf("oci_fabric_discovery_interval must be set when enable_oci_fabric_discovery_schedule is set")
		}
		if d, err := time.ParseDuration(bcmc.OciFabricDiscoveryInterval); err != nil {
			return fmt.Errorf("invalid oci_fabric_discovery_interval: %w", err)
		} else if d <= 0 {
			return fmt.Errorf("oci_fabric_discovery_interval must be > 0")
		}
	}

	return nil
}

func (bcmc *ModuleConfig) GetMaxAvailableOciNodesToDeferToRackScaleup(ctx workflow.Context) (int, error) {
	var maxNodes int
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return bcmc.MaxAvailableOciNodesToDeferToRackScaleup
	})
	err := encoded.Get(&maxNodes)
	if err != nil {
		return 0, fmt.Errorf("failed to get max_available_oci_nodes_to_defer_to_rack_scaleup from SideEffect: %w", err)
	}
	return maxNodes, nil
}

func NewModule(name string, bcmc *ModuleConfig, w worker.Worker, store store.Store, rt *scriptrt.Runtime, getEntrypoints entrypointpoller.GetEntrypointsFunc, executeWorkflow entrypointpoller.ExecuteWorkflowFunc, ociComputeModule OciComputeProvider, featureFlagsModule FeatureFlagGetter, commandExecutor *command.Module, sshModule *sshmod.Module, datacenter string, cspStore cspdiscovereddomainsstore.CSPDiscoveredDomainsStore, kg knowledge.Graph) (*Module, error) {
	if bcmc == nil {
		return nil, nil
	}

	if name == "" {
		return nil, fmt.Errorf("bcm module name is required")
	}

	// Set default value if not provided
	if bcmc.MaxAvailableOciNodesToDeferToRackScaleup == 0 {
		bcmc.MaxAvailableOciNodesToDeferToRackScaleup = DefaultMaxAvailableOciNodesToDeferToRackScaleup
	}
	var createTunnel bcmTunnelCreator
	if bcmc.UseSSHTunnel {
		if sshModule == nil {
			return nil, fmt.Errorf("bcm module %s has use_ssh_tunnel enabled but ssh module is not configured", name)
		}
		createTunnel = func(ctx context.Context, targetHost string, targetPort int) (*sshmod.Tunnel, error) {
			return sshModule.CreateTunnel(ctx, sshmod.TunnelArgs{
				TunnelHost:          bcmc.SSHTunnelHost,
				TunnelHostClusterID: bcmc.SSHTunnelHostClusterID,
				Target:              targetHost,
				TargetPort:          targetPort,
			})
		}
	}
	bcma := &bcmActivities{
		baseURL:       bcmc.URL,
		config:        *bcmc,
		newHTTPClient: newBCMHTTPClient,
		createTunnel:  createTunnel,
	}

	// Initialize metrics for BCM module
	bcmMetrics := newMetrics(datacenter, bcmc.SlurmClusterID)
	rateLimit := bcmc.RequestsPerSecond
	if rateLimit == 0 {
		rateLimit = defaultBcmRequestsPerSecond
	}

	m := &Module{
		name:                           name,
		slurmClusterID:                 bcmc.SlurmClusterID,
		waitForNodeUptimeSleepDuration: time.Minute,
		initialPollingDelay:            5 * time.Minute,
		store:                          store,
		rt:                             rt,
		ociComputeModule:               ociComputeModule,
		featureFlagsModule:             featureFlagsModule,
		commandExecutor:                commandExecutor,
		config:                         bcmc,
		metrics:                        bcmMetrics,
		activities:                     bcma,
		rateLimit:                      rateLimit,
	}
	if bcmc.WaitForNodeUptimeSleepDurationOverride > 0 {
		m.waitForNodeUptimeSleepDuration = bcmc.WaitForNodeUptimeSleepDurationOverride
	}
	if bcmc.InitialPollingDelayOverride > 0 {
		m.initialPollingDelay = bcmc.InitialPollingDelayOverride
	}

	m.getNodeFn = temporalutil.RegisterActivity(w, name, "get_node", withBCMActivitySession(bcma, bcma.getNode), temporalutil.DefaultFastTimeout)
	m.getNodeWithCloudSettingsFn = temporalutil.RegisterActivity(w, name, "get_node_with_cloudsettings", withBCMActivitySession(bcma, bcma.getNodeWithCloudSettings), temporalutil.DefaultFastTimeout)
	m.getNodesFn = temporalutil.RegisterActivity(w, name, "get_nodes", withBCMActivitySession(bcma, bcma.getNodes), temporalutil.DefaultFastTimeout)
	m.resetNodeFn = temporalutil.RegisterActivity(w, name, "reset_node", withBCMActivitySession(bcma, bcma.resetNode), temporalutil.DefaultSlowTimeout)
	m.restartNodeFn = temporalutil.RegisterActivity(w, name, "restart_node", withBCMActivitySession(bcma, bcma.restartNode), temporalutil.DefaultSlowTimeout)
	m.terminateNodeFn = temporalutil.RegisterActivity(w, name, "terminate_node", withBCMActivitySession(bcma, bcma.terminateNode), temporalutil.DefaultFastTimeout)
	m.closeNodeFn = temporalutil.RegisterActivity(w, name, "close_node", withBCMActivitySession(bcma, bcma.closeNode), temporalutil.DefaultFastTimeout)
	m.waitForNodeTerminatedFn = temporalutil.RegisterActivity(w, name, "wait_for_node_terminated", withBCMActivitySession(bcma, bcma.waitForNodeTerminated), temporalutil.DefaultFastTimeout)
	m.powerOnNodeFn = temporalutil.RegisterActivity(w, name, "power_on_node", withBCMActivitySession(bcma, bcma.powerOnNode), temporalutil.DefaultFastTimeout)
	m.powerOffNodeFn = temporalutil.RegisterActivity(w, name, "power_off_node", withBCMActivitySession(bcma, bcma.powerOffNode), temporalutil.DefaultFastTimeout)
	m.bulkRecreateFn = temporalutil.RegisterActivity(w, name, "bulk_recreate", withBCMActivitySession(bcma, bcma.bulkRecreate), temporalutil.DefaultSlowTimeout)
	m.getNodeStatusFn = temporalutil.RegisterActivity(w, name, "get_node_status", withBCMActivitySession(bcma, bcma.getNodeStatus), temporalutil.DefaultFastTimeout)
	m.getNodeStatusListFn = temporalutil.RegisterActivity(w, name, "get_node_status_list", withBCMActivitySession(bcma, bcma.getNodeStatusList), temporalutil.DefaultFastTimeout)
	m.getNodeStatusesByHostnameFn = temporalutil.RegisterActivity(w, name, "get_node_statuses_by_hostname", withBCMActivitySession(bcma, bcma.getNodeStatusesByHostname), temporalutil.DefaultFastTimeout)
	m.waitForNodeStatusFn = temporalutil.RegisterActivity(w, name, "wait_for_node_status", withBCMActivitySession(bcma, bcma.waitForNodeStatus),
		temporalutil.Timeout{
			StartToClose:    5 * time.Minute,
			ScheduleToClose: 90 * time.Minute,
		},
		temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
			InitialInterval:    10 * time.Second,
			BackoffCoefficient: 1.3,
			MaximumInterval:    2 * time.Minute,
		}))
	m.waitForNodeStatusChangedFn = temporalutil.RegisterActivity(w, name, "wait_for_node_status_changed", withBCMActivitySession(bcma, bcma.waitForNodeStatusChanged), temporalutil.DefaultFastTimeout)
	m.getOciGpuMemoryClusterFn = temporalutil.RegisterActivity(w, name, "get_oci_gpu_memory_cluster", withBCMActivitySession(bcma, bcma.getOciGpuMemoryCluster), temporalutil.DefaultSlowTimeout)
	m.getOciCloudNodeFn = temporalutil.RegisterActivity(w, name, "get_oci_cloud_node", withBCMActivitySession(bcma, bcma.getOciCloudNode), temporalutil.DefaultSlowTimeout)
	m.getNodeForCloudComputeInstanceFn = temporalutil.RegisterActivity(w, name, "get_node_for_cloud_compute_instance", withBCMActivitySession(bcma, bcma.getNodeForCloudComputeInstance), temporalutil.DefaultFastTimeout)
	m.getAvailableOciNodesFn = temporalutil.RegisterActivity(w, name, "get_available_oci_nodes", withBCMActivitySession(bcma, bcma.getAvailableOciNodes), temporalutil.DefaultFastTimeout)
	m.getOciNodesFn = temporalutil.RegisterActivity(w, name, "get_oci_nodes", withBCMActivitySession(bcma, bcma.getOciNodes), temporalutil.DefaultFastTimeout)
	m.legacyGetSysInfoCollectorsFn = temporalutil.RegisterActivity(w, name, "get_sys_info_collectors", withBCMActivitySession(bcma, bcma.getSysInfoCollectors), temporalutil.DefaultFastTimeout)
	m.getVendorTagsFn = temporalutil.RegisterActivity(w, name, "get_vendor_tags", withBCMActivitySession(bcma, bcma.getVendorTags), temporalutil.DefaultFastTimeout)
	m.getSysinfoFn = temporalutil.RegisterActivity(w, name, "get_sysinfo", withBCMActivitySession(bcma, bcma.getSysinfo), temporalutil.DefaultFastTimeout)
	m.getSysinfoGPUsHashFn = temporalutil.RegisterActivity(w, name, "get_sysinfo_gpus_hash", withBCMActivitySession(bcma, bcma.getSysinfoGPUsHash), temporalutil.DefaultFastTimeout)
	m.isAvailableFn = temporalutil.RegisterActivity(w, name, "is_available", withBCMActivitySession(bcma, bcma.isAvailable),
		temporalutil.DefaultFastTimeout,
	)

	m.getServerStatusFn = temporalutil.RegisterActivity(w, name, "get_server_status", withBCMActivitySession(bcma, bcma.getServerStatus),
		temporalutil.DefaultFastTimeout,
	)
	m.removeDeviceFn = temporalutil.RegisterActivity(w, name, "remove_device", withBCMActivitySession(bcma, bcma.removeDevice), temporalutil.DefaultFastTimeout)
	m.isSlurmConfigFrozenFn = temporalutil.RegisterActivity(w, name, "is_slurm_config_frozen", withBCMActivitySession(bcma, bcma.isSlurmConfigFrozen), temporalutil.DefaultFastTimeout)
	m.getCategoriesFn = temporalutil.RegisterActivity(w, name, "get_categories", withBCMActivitySession(bcma, bcma.getCategories), temporalutil.DefaultFastTimeout)

	if bcmc.PollOciNodesInterval != "" && getEntrypoints != nil && executeWorkflow != nil && rt != nil {
		pollInterval, err := time.ParseDuration(bcmc.PollOciNodesInterval)
		if err != nil {
			return nil, fmt.Errorf("invalid poll oci nodes interval: %w", err)
		}
		m.poller = entrypointpoller.New(
			name,
			OnAvailableOciNode,
			m.onAvailableOciNodeEntrypointFilter,
			pollInterval,
			getEntrypoints,
			executeWorkflow,
			w.TaskQueue(),
		)
		w.RegisterWorkflow(m.poller.WorkflowName(), m.poller.Workflow())
	}

	if bcmc.EnableOciFabricDiscoverySchedule {
		if ociComputeModule == nil {
			return nil, fmt.Errorf("enable_oci_fabric_discovery_schedule requires ocicompute module to be configured")
		}
		if cspStore == nil {
			return nil, fmt.Errorf("enable_oci_fabric_discovery_schedule requires a CSP store")
		}
		ociCSPActivities := &ociCSPDiscoveryActivities{store: cspStore, kg: kg, inventoryProvider: m}
		m.insertOciCSPDomainSnapshotFn = temporalutil.RegisterActivity(w, name, "insert_oci_csp_domain_snapshot", ociCSPActivities.insertOciCSPDomainSnapshot, temporalutil.DefaultFastTimeout)
		m.upsertOciCSPDiscoveredDomainsFn = temporalutil.RegisterActivity(w, name, "upsert_oci_csp_discovered_domains", ociCSPActivities.upsertOciCSPDiscoveredDomains, temporalutil.DefaultFastTimeout)
		m.discoverOciFabricsScheduleEnabled = true
		discoverInterval, err := time.ParseDuration(bcmc.OciFabricDiscoveryInterval)
		if err != nil {
			return nil, fmt.Errorf("invalid oci_fabric_discovery_interval: %w", err)
		}
		m.discoverOciFabricsInterval = discoverInterval
		w.RegisterWorkflow(DiscoverOciGpuMemoryFabricsWorkflowName, m.discoverOciGpuMemoryFabrics)
	}

	return m, nil
}

func (m *Module) PersistentWorkflowSpecs() []temporalutil.PersistentWorkflowSpec {
	return []temporalutil.PersistentWorkflowSpec{
		ratelimiter.PersistentWorkflowSpec(m.name, m.rateLimit),
	}
}

// checkAndReportDuplicateVendorTags detects duplicate vendor tags (serial numbers) across nodes
// and emits metrics for monitoring and alerting purposes.
//
// vendorTags is a map of node UUID -> vendor tag (serial number from dmidecode).
// When multiple nodes share the same vendor tag, a warning is logged and a metric is emitted.
func (m *Module) checkAndReportDuplicateVendorTags(ctx workflow.Context, vendorTags map[string]string) {
	l := workflow.GetLogger(ctx)

	// Build a reverse map: vendor_tag -> list of node UUIDs
	// Use wfutil.Iterate for deterministic iteration over maps in workflow context
	tagToNodes := make(map[string][]string)
	for nodeUUID, tag := range wfutil.Iterate(vendorTags) {
		// Skip empty vendor tags
		if tag == "" {
			continue
		}
		tagToNodes[tag] = append(tagToNodes[tag], nodeUUID)
	}

	// Find and report duplicates using deterministic iteration
	var duplicateCount int64
	for tag, nodeUUIDs := range wfutil.Iterate(tagToNodes) {
		if len(nodeUUIDs) > 1 {
			l.Warn("duplicate vendor tag (serial) detected",
				"vendor_tag", tag,
				"node_uuids", nodeUUIDs,
				"duplicate_count", len(nodeUUIDs),
			)
			duplicateCount++
		}
	}

	// Keep a no-op SideEffect for workflows already on the old history path.
	if workflow.GetVersion(ctx, bcmDuplicateVendorTagMetricSideEffectVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} { return nil })
	}

	// Emit metric through the workflow-native metrics handler.
	// The specific vendor_tag and node_uuids are logged above to avoid metric cardinality issues.
	m.metrics.RecordDuplicateVendorTagCountFromWorkflow(ctx, duplicateCount)
}

func calcGPUSerialsHash(serials []string) string {
	cleaned := make([]string, 0, len(serials))
	for _, serial := range serials {
		serial = strings.TrimSpace(serial)
		if serial != "" {
			cleaned = append(cleaned, serial)
		}
	}
	if len(cleaned) == 0 {
		return ""
	}
	sort.Strings(cleaned)
	var builder strings.Builder
	for _, serial := range cleaned {
		builder.WriteString(serial)
	}

	hash := sha256.Sum256([]byte(builder.String()))
	encoded := strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(hash[:]))
	return encoded[:18]
}

func sysInfoCollectorsVendorTags(sysInfoCollectors []SysInfoCollector) map[string]string {
	vendorTags := make(map[string]string, len(sysInfoCollectors))
	for _, sysInfoCollector := range sysInfoCollectors {
		vendorTags[sysInfoCollector.UUID] = strings.TrimSpace(sysInfoCollector.VendorTag)
	}
	return vendorTags
}

func sysInfoCollectorsMap(sysInfoCollectors []SysInfoCollector) map[string]map[string]string {
	sysinfo := make(map[string]map[string]string, len(sysInfoCollectors))
	for _, sysInfoCollector := range sysInfoCollectors {
		val := make(map[string]string, 1+2+len(sysInfoCollector.GPUs))
		val["vendor_tag"] = sysInfoCollector.VendorTag
		if len(sysInfoCollector.GPUs) > 0 {
			// BCM reports driver and BIOS consistently across GPUs for a node.
			val["driver_version"] = sysInfoCollector.GPUs[0].DriverVersion
			val["bios_version"] = sysInfoCollector.GPUs[0].BiosVersion
		}
		for i, gpu := range sysInfoCollector.GPUs {
			val[fmt.Sprintf("gpu%d", i)] = gpu.SerialNumber
		}
		sysinfo[sysInfoCollector.UUID] = val
	}
	return sysinfo
}

func sysInfoCollectorsGPUSerialHashes(sysInfoCollectors []SysInfoCollector) map[string]string {
	sysinfo := make(map[string]string, len(sysInfoCollectors))
	for _, sysInfoCollector := range sysInfoCollectors {
		serials := make([]string, len(sysInfoCollector.GPUs))
		for i, gpu := range sysInfoCollector.GPUs {
			serials[i] = gpu.SerialNumber
		}
		sysinfo[sysInfoCollector.UUID] = calcGPUSerialsHash(serials)
	}
	return sysinfo
}

// FetchNodesWithCloudSettings calls the BCM getNodes RPC directly (no Temporal activity boundary)
// and returns all nodes with their CloudSettings. This is intended for use inside another module's
// activity where the caller wants to avoid persisting the large payload in Temporal workflow history.
func (m *Module) FetchNodesWithCloudSettings(ctx context.Context) ([]NodeWithCloudSettings, error) {
	sessionCtx, closeSession := m.activities.sessionContext(ctx)
	defer closeSession()

	resp, err := m.activities.invokeRPC(sessionCtx, BcmDeviceService, BcmDeviceServiceGetNodesCall, []interface{}{})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, err2 := io.ReadAll(resp.Body)
		if err2 != nil {
			return nil, temporal.NewApplicationError(
				fmt.Sprintf("FetchNodesWithCloudSettings RPC failed with status code: %d", resp.StatusCode),
				errorBcmResponse,
				fmt.Errorf("failed to read response body: %w", err2),
			)
		}
		return nil, temporal.NewApplicationError(
			fmt.Sprintf("FetchNodesWithCloudSettings RPC failed with status code: %d", resp.StatusCode),
			errorBcmResponse,
			fmt.Errorf("error response body contents: %s", string(bodyBytes)),
		)
	}

	var nodes []NodeWithCloudSettings
	if err = json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
		bodyBytes, err2 := io.ReadAll(resp.Body)
		if err2 != nil {
			return nil, temporal.NewApplicationError(
				"could not read FetchNodesWithCloudSettings RPC response body",
				errorBcmResponse,
				err2,
			)
		}
		return nil, temporal.NewApplicationError(
			fmt.Sprintf("could not decode FetchNodesWithCloudSettings RPC response: %s", string(bodyBytes)),
			errorBcmResponse,
			err,
		)
	}
	return nodes, nil
}

// FetchSysInfo exposes BCM's existing sysinfo collector RPC to Go modules.
// AWS topology uses it to capture raw GPU serials without adding script changes
// or a new workflow.
func (m *Module) FetchSysInfo(ctx context.Context, uuids []string) ([]SysInfoCollector, error) {
	if len(uuids) == 0 {
		return nil, nil
	}
	sessionCtx, closeSession := m.activities.sessionContext(ctx)
	defer closeSession()
	return m.activities.invokeGetSysInfoCollectorsRPC(sessionCtx, uuids)
}

func useCompactSysinfoActivities(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, bcmSysinfoCompactActivitiesVersion, workflow.DefaultVersion, 1) != workflow.DefaultVersion
}

func (m *Module) getVendorTags(ctx workflow.Context, uuids []string) (map[string]string, error) {
	var vendorTags map[string]string
	if !useCompactSysinfoActivities(ctx) {
		getSysInfoCollectorsResult, err := m.legacyGetSysInfoCollectorsFn(ctx,
			getSysInfoCollectorsArgs{NodeUUIDs: uuids}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get vendor tags: %w", err)
		}
		vendorTags = sysInfoCollectorsVendorTags(getSysInfoCollectorsResult.SysInfoCollectors)
	} else {
		getVendorTagsResult, err := m.getVendorTagsFn(ctx,
			getSysInfoCollectorsArgs{NodeUUIDs: uuids}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get vendor tags: %w", err)
		}
		vendorTags = getVendorTagsResult.VendorTags
	}

	m.checkAndReportDuplicateVendorTags(ctx, vendorTags)

	return vendorTags, nil
}

func (m *Module) getSysinfo(ctx workflow.Context, uuids []string) (map[string]map[string]string, error) {
	if !useCompactSysinfoActivities(ctx) {
		getSysInfoCollectorsResult, err := m.legacyGetSysInfoCollectorsFn(ctx,
			getSysInfoCollectorsArgs{NodeUUIDs: uuids}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get sysinfo tags: %w", err)
		}
		return sysInfoCollectorsMap(getSysInfoCollectorsResult.SysInfoCollectors), nil
	}
	getSysinfoResult, err := m.getSysinfoFn(ctx,
		getSysInfoCollectorsArgs{NodeUUIDs: uuids}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get sysinfo tags: %w", err)
	}
	return getSysinfoResult.Sysinfo, nil
}

func (m *Module) getSysinfoGPUsHash(ctx workflow.Context, uuids []string) (map[string]string, error) {
	if !useCompactSysinfoActivities(ctx) {
		getSysInfoCollectorsResult, err := m.legacyGetSysInfoCollectorsFn(ctx,
			getSysInfoCollectorsArgs{NodeUUIDs: uuids}).Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get sysinfo tags: %w", err)
		}
		return sysInfoCollectorsGPUSerialHashes(getSysInfoCollectorsResult.SysInfoCollectors), nil
	}
	getSysinfoGPUsHashResult, err := m.getSysinfoGPUsHashFn(ctx,
		getSysInfoCollectorsArgs{NodeUUIDs: uuids}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get sysinfo tags: %w", err)
	}
	return getSysinfoGPUsHashResult.GPUSerialHashes, nil
}

func (m *Module) removeDeviceWhenDown(ctx workflow.Context, node string) (bool, error) {
	if node == "" {
		return false, fmt.Errorf("node is required")
	}

	// Lookup node UUID
	getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to get node: %w", err)
	}

	nodeUUID := getNodeResult.NodeUUID

	// Remove will fail if the node is not DOWN. BCM can still report a node it has just terminated as UP,
	// so wait for DOWN instead of checking once.
	if workflow.GetVersion(ctx, bcmRemoveDeviceWaitForDownVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		getNodeStatusResult, statusErr := m.getNodeStatusFn(ctx, getNodeStatusArgs{NodeUUID: nodeUUID}).Get(ctx)
		if statusErr != nil {
			return false, fmt.Errorf("failed to get node status: %w", statusErr)
		}

		if getNodeStatusResult.NodeStatus.Status.Status != BcmNodeStatusDown {
			return false, fmt.Errorf("node is not in a DOWN state. Current status: %s", getNodeStatusResult.NodeStatus.Status.Status)
		}
	} else {
		_, err = m.waitForNodeStatusFn(ctx, waitForNodeStatusArgs{NodeUUID: nodeUUID, Status: BcmNodeStatusDown}).Get(ctx)
		if err != nil {
			return false, fmt.Errorf("node did not reach DOWN state: %w", err)
		}
	}

	// Proceed with removal
	result, err := m.removeDeviceFn(ctx, removeDeviceArgs{NodeUUID: nodeUUID}).Get(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to remove device from BCM: %w", err)
	}
	return result.Success, nil
}

func (m *Module) Doc() string {
	return "This module interacts with BCM (Base Command Manager), which is used to build and manage ML clusters."
}

// ScheduleSpecs returns the Temporal schedule options for this module.
func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	var specs []client.ScheduleOptions
	if m.poller != nil {
		specs = append(specs, m.poller.ScheduleSpec(taskQueue))
	}
	if m.discoverOciFabricsScheduleEnabled {
		specs = append(specs, client.ScheduleOptions{
			ID: DiscoverOciGpuMemoryFabricsScheduleID,
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: m.discoverOciFabricsInterval}},
			},
			Action: &client.ScheduleWorkflowAction{
				ID:       DiscoverOciGpuMemoryFabricsScheduleID,
				Workflow: DiscoverOciGpuMemoryFabricsWorkflowName,
				RetryPolicy: &temporal.RetryPolicy{
					MaximumAttempts:    3,
					InitialInterval:    5 * time.Second,
					BackoffCoefficient: 2,
				},
				TaskQueue: taskQueue,
			},
		})
	}
	return specs
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	fns := scriptrt.StarDict{
		"reset_node": scriptrt.MakeStarFn(
			"Reset a node. (use BMC or CSP APIs to reset the machine hardware, colloquially 'power reset')",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to reset."},
				{Name: "fail_on_lost_node", Doc: "If true, the activity will fail if the node doesn't come back from the reset.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result of the reset node operation."},
			},
			func(ctx workflow.Context, t *starlark.Thread, node string, failOnLostNode bool) (*ResetNodeResult, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				return m.ResetNode(ctx, l, node, failOnLostNode)
			},
		),
		"restart_node": scriptrt.MakeStarFn(
			"Restart a node (using 'restart' on the machine, colloquially 'power cycle').",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to restart."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, node string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				if node == "" {
					return fmt.Errorf("node is required")
				}

				logger := l.With("node", node)

				getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to get node: %w", err)
				}

				// intentionally capturing timestamp here as it's possible for the restartNode activity
				// to be executed multiple times but we want to know the timestamp of the very first
				// restart attempt so that when we see the node uptime < now - resetTimestamp, we know
				// that the node has been restarted at least once.
				restartTimestamp := uint64(workflow.Now(ctx).Unix())
				_, err = m.restartNodeFn(ctx, restartNodeArgs{NodeUUID: getNodeResult.NodeUUID}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to restart node: %w", err)
				}

				// Note that we've chosen to wait for the node to return at the Starlark level here.
				// This makes the policy decision of whether we need to wait independent of the mechanism of
				// determining whether the underlying call was successful.
				err = m.waitForNodeUptimeRefresh(ctx, logger, getNodeResult.NodeUUID, node, restartTimestamp, "restarted")
				if err != nil {
					return err
				}

				logger.Info("Successfully restarted node.")
				return nil
			},
		),
		"terminate_node": scriptrt.MakeStarFn(
			"Terminate a node.",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to terminate."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, node string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				if node == "" {
					return fmt.Errorf("node is required")
				}

				logger := l.With("node", node)

				getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to get node: %w", err)
				}

				_, err = m.terminateNodeFn(ctx, terminateNodeArgs{NodeUUID: getNodeResult.NodeUUID}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to terminate node: %w", err)
				}

				// wait for node terminated function will only succeed if the node is terminated
				_, err = m.waitForNodeTerminatedFn(ctx, waitForNodeTerminatedArgs{Node: node}).Get(ctx)
				if err != nil {
					return fmt.Errorf("node did not terminate: %w", err)
				}

				logger.Info("Successfully terminated node.")
				return nil
			},
		),
		"close_node": scriptrt.MakeStarFn(
			"Close a device in BCM.",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to close."},
				{Name: "message", Doc: "Information to display in the BCM device status.", Optional: true, Default: ""},
				{Name: "update_message", Doc: "The BCM CMStatus.close updateMessage option.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "success", Doc: "Whether BCM closed the device successfully."},
			},
			func(ctx workflow.Context, node, message string, updateMessage bool) (bool, error) {
				if node == "" {
					return false, fmt.Errorf("node is required")
				}

				getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
				if err != nil {
					return false, fmt.Errorf("failed to get node: %w", err)
				}

				result, err := m.closeNodeFn(ctx, closeNodeArgs{
					NodeUUID:      getNodeResult.NodeUUID,
					UserMessage:   message,
					UpdateMessage: updateMessage,
				}).Get(ctx)
				if err != nil {
					return false, fmt.Errorf("failed to close device in BCM: %w", err)
				}

				return result.Success, nil
			},
		),
		"remove_device": scriptrt.MakeStarFn(
			"Remove a device from BCM entirely. Waits for the node to reach a DOWN state before removing it.",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to remove from BCM."},
			},
			[]scriptrt.Return{
				{Name: "success", Doc: "Whether the device was removed from BCM successfully."},
			},
			func(ctx workflow.Context, t *starlark.Thread, node string) (bool, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return false, err
				}
				l := s.Logger()
				success, err := m.removeDeviceWhenDown(ctx, node)
				if err != nil {
					return false, err
				}

				l.With("node", node).Info("Successfully removed device from BCM.")
				return success, nil
			},
		),
		"power_on_node": scriptrt.MakeStarFn(
			"Power on a node.",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to power on."},
			},
			[]scriptrt.Return{
				{Name: "success", Doc: "Whether the node was powered on successfully."},
			},
			func(ctx workflow.Context, t *starlark.Thread, node string) (bool, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return false, err
				}
				l := s.Logger()
				if node == "" {
					return false, fmt.Errorf("node is required")
				}

				logger := l.With("node", node)

				getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
				if err != nil {
					return false, fmt.Errorf("failed to get node: %w", err)
				}

				nodeUUID := getNodeResult.NodeUUID

				// fetch node status to check if node is already powered on
				getNodeStatusResult, err := m.getNodeStatusFn(ctx, getNodeStatusArgs{NodeUUID: nodeUUID}).Get(ctx)
				if err != nil {
					logger.Error("failed to get node status", "error", err)
					return false, nil
				}

				// if node is already powered on, do nothing
				if getNodeStatusResult.NodeStatus.Status.Status == BcmNodeStatusUp {
					logger.Info("Node is already powered on")
					return true, nil
				}

				logger.Info(fmt.Sprintf("Node is in state: %s, powering on node", getNodeStatusResult.NodeStatus.Status.Status))

				// power on node
				_, err = m.powerOnNodeFn(ctx, powerOnNodeArgs{NodeUUID: nodeUUID}).Get(ctx)
				if err != nil {
					logger.Error("failed to power on node", "error", err)
					return false, nil
				}

				_, err = m.waitForNodeStatusFn(ctx, waitForNodeStatusArgs{NodeUUID: nodeUUID, Status: BcmNodeStatusUp}).Get(ctx)
				if err != nil {
					logger.Error("node did not come back up", "error", err)
					return false, nil
				}

				logger.Info("Powered on node successfully")
				return true, nil
			},
		),
		"power_off_node": scriptrt.MakeStarFn(
			"Power off a node.",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to power off."},
			},
			[]scriptrt.Return{
				{Name: "success", Doc: "Whether the node was powered off successfully."},
			},
			func(ctx workflow.Context, t *starlark.Thread, node string) (bool, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return false, err
				}
				l := s.Logger()
				if node == "" {
					return false, fmt.Errorf("node is required")
				}

				logger := l.With("node", node)

				getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
				if err != nil {
					return false, fmt.Errorf("failed to get node: %w", err)
				}

				nodeUUID := getNodeResult.NodeUUID

				// fetch node status to check if node is already powered off
				getNodeStatusResult, err := m.getNodeStatusFn(ctx, getNodeStatusArgs{NodeUUID: nodeUUID}).Get(ctx)
				if err != nil {
					logger.Error("failed to get node status", "error", err)
					return false, nil
				}

				// if node is already powered off, do nothing
				if getNodeStatusResult.NodeStatus.Status.Status == BcmNodeStatusDown {
					logger.Info("Node is already powered off")
					return true, nil
				}

				logger.Info(fmt.Sprintf("Node is in state: %s, powering off node", getNodeStatusResult.NodeStatus.Status.Status))

				// power off node
				_, err = m.powerOffNodeFn(ctx, powerOffNodeArgs{NodeUUID: nodeUUID}).Get(ctx)
				if err != nil {
					logger.Error("failed to power off node", "error", err)
					return false, nil
				}

				_, err = m.waitForNodeStatusFn(ctx, waitForNodeStatusArgs{NodeUUID: nodeUUID, Status: BcmNodeStatusDown}).Get(ctx)
				if err != nil {
					logger.Error("node did not power off", "error", err)
					return false, nil
				}

				logger.Info("Powered off node successfully")
				return true, nil
			},
		),
		"bulk_recreate": scriptrt.MakeStarFn(
			"Bulk recreate nodes.",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "The names of the nodes to recreate."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, t *starlark.Thread, nodes []string) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				logger := l.With("nodes", nodes)

				_, err = m.bulkRecreateFn(ctx, bulkRecreateArgs{Nodes: nodes}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to recreate nodes: %w", err)
				}

				// Note that we've chosen to wait for the nodes to return at the Starlark level here.
				// This makes the policy decision of whether we need to wait, and if so, how many nodes need
				// to come back to make this call a success independent of the mechanism of
				// determining whether the underlying call(s) were successful.
				for _, node := range nodes {
					_, err = m.waitForNodeStatusFn(ctx, waitForNodeStatusArgs{NodeUUID: node, Status: BcmNodeStatusUp}).Get(ctx)
					if err != nil {
						return fmt.Errorf("Node %s did not come back up: %w", node, err)
					}
				}

				logger.Info("Successfully shutdown and powered back on nodes.")
				return nil
			},
		),
		"get_node_uuid": scriptrt.MakeStarFn(
			"Get a node's UUID from BCM.",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to get."},
			},
			[]scriptrt.Return{
				{Name: "uuid", Doc: "The UUID of the node."},
			},
			func(ctx workflow.Context, node string) (string, error) {
				if node == "" {
					return "", fmt.Errorf("node is required")
				}

				getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
				if err != nil {
					return "", fmt.Errorf("failed to get node: %w", err)
				}

				return getNodeResult.NodeUUID, nil
			},
		),
		"get_node_with_cloud_settings": scriptrt.MakeStarFn(
			"Get a single BCM node with cloud settings.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "The hostname/node ID of the node to get."},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "BCM node details as a dictionary with cloud settings included."},
			},
			func(ctx workflow.Context, nodeID string) (*NodeWithCloudSettingsResult, error) {
				if nodeID == "" {
					return nil, fmt.Errorf("node_id is required")
				}

				node_response, err := m.getNodeWithCloudSettingsFn(ctx,
					getNodeWithCloudSettingsArgs{Node: nodeID}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get node with cloud settings: %w", err)
				}

				return node_response.Node.ToResult(), nil
			},
		),
		"get_node_status": scriptrt.MakeStarFn(
			"Get the status of a node.",
			[]scriptrt.Param{
				{Name: "node", Doc: "The name of the node to get the status of."},
			},
			[]scriptrt.Return{
				{Name: "status", Doc: "The status of the node."},
			},
			func(ctx workflow.Context, node string) (*NodeStatus, error) {
				if node == "" {
					return nil, fmt.Errorf("node is required")
				}

				getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get node: %w", err)
				}

				getNodeStatusResult, err := m.getNodeStatusFn(ctx, getNodeStatusArgs{NodeUUID: getNodeResult.NodeUUID}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get node status: %w", err)
				}

				return &NodeStatus{
					NodeID:         getNodeStatusResult.NodeStatus.NodeID,
					Status:         getNodeStatusResult.NodeStatus.Status.Status,
					Uptime:         getNodeStatusResult.NodeStatus.Uptime,
					ReportedStatus: getNodeStatusResult.NodeStatus.Status.ReportedStatus,
				}, nil
			},
		),
		"get_node_status_list": scriptrt.MakeStarFn(
			"Get the statuses of a list of nodes.",
			[]scriptrt.Param{
				{Name: "node_uuids", Doc: "The list of nodes (UUIDs) to get the status of."},
			},
			[]scriptrt.Return{
				{Name: "status_list", Doc: "Map of node UUIDs to their statuses."},
			},
			func(ctx workflow.Context, node_uuids []string) (map[string]string, error) {
				if len(node_uuids) == 0 {
					return nil, fmt.Errorf("node UUIDs are required")
				}

				getNodeStatusListResult, err := m.getNodeStatusListFn(ctx, getNodeStatusListArgs{NodeUUIDs: node_uuids}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get node status list: %w", err)
				}

				return nodeStatusesByUUID(*getNodeStatusListResult.NodeStatusList), nil
			},
		),
		"get_node_statuses_by_hostname": scriptrt.MakeStarFn(
			"Get terse BCM statuses and lookup errors for hostnames in one activity.",
			[]scriptrt.Param{
				{Name: "hostnames", Doc: "The hostnames to resolve and query."},
			},
			[]scriptrt.Return{
				{Name: "statuses", Doc: "Map of requested hostnames to BCM statuses."},
				{Name: "errors", Doc: "Map of requested hostnames to lookup errors."},
			},
			func(ctx workflow.Context, hostnames []string) (map[string]string, map[string]string, error) {
				if len(hostnames) == 0 {
					return nil, nil, fmt.Errorf("hostnames are required")
				}

				result, err := m.getNodeStatusesByHostnameFn(ctx, getNodeStatusesByHostnameArgs{Hostnames: hostnames}).Get(ctx)
				if err != nil {
					return nil, nil, fmt.Errorf("failed to get node statuses by hostname: %w", err)
				}

				return result.Statuses, result.Errors, nil
			},
		),
		"get_available_oci_nodes": scriptrt.MakeStarFn(
			"Get new avaiable nodes that are not yet powered on",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "The list of OCI nodes"},
			},
			func(ctx workflow.Context) ([]*OciCloudNode, error) {
				resp, err := m.getAvailableOciNodesFn(ctx, getAvailableOciNodesArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("getting avaialable oci nodes: %w", err)
				}
				ret := make([]*OciCloudNode, len(resp.Nodes))
				for i, node := range resp.Nodes {
					ret[i] = &OciCloudNode{
						Node:                        node.Hostname,
						CompartmentOCID:             node.CloudSettings.CompartmentID,
						InstanceOCID:                node.CloudSettings.InstanceID,
						ComputeGpuMemoryClusterOCID: node.CloudSettings.GpuMemoryCluster,
						ComputeGpuMemoryFabricOCID:  "",
					}
				}

				return ret, nil
			},
		),
		"get_oci_gpu_memory_fabrics": scriptrt.MakeStarFn(
			"Get the list of unique GPU Memory Fabric IDs for the cluster.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "fabric_ids", Doc: "The list of unique GPU Memory Fabric IDs."},
			},
			m.getOciGpuMemoryFabrics,
		),
		"get_oci_node": scriptrt.MakeStarFn(
			"Get OCI resource details associated with the BCM node.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "The node ID of the node."},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "The OCI resource details of the BCM node."},
			},
			func(ctx workflow.Context, nodeID string) (*OciCloudNode, error) {
				if nodeID == "" {
					return nil, fmt.Errorf("nodeID is required")
				}

				cn, err := m.getOciCloudNodeFn(ctx, getOciCloudNodeArgs{Node: nodeID}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get OCI node info: %w", err)
				}

				if cn.Node == nil {
					return nil, temporal.NewNonRetryableApplicationError("missing bcm node info", "BCMError", nil)
				}
				if cn.Node.CloudSettings == nil {
					return nil, temporal.NewNonRetryableApplicationError("missing cloud settings from bcm node info", "BCMError", nil)
				}
				if cn.Node.CloudSettings.CompartmentID == "" && workflow.GetVersion(ctx, bcmOciNodeOptionalCompartmentVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
					return nil, temporal.NewNonRetryableApplicationError("missing compartment ID from bcm node info", "BCMError", nil)
				}
				if cn.Node.CloudSettings.GpuMemoryCluster == "" {
					return nil, temporal.NewNonRetryableApplicationError("missing gpu memory cluster from bcm node info", "BCMError", nil)
				}
				if cn.Node.CloudSettings.Provider == "" {
					return nil, temporal.NewNonRetryableApplicationError("missing provider from bcm node info", "BCMError", nil)
				}

				gmc, err := m.getOciGpuMemoryClusterFn(ctx, getOciGpuMemoryClusterArgs{
					Provider:         cn.Node.CloudSettings.Provider,
					GpuMemoryCluster: cn.Node.CloudSettings.GpuMemoryCluster,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get OCI GPU memory cluster info: %w", err)
				}
				if gmc.Cluster == nil {
					return nil, temporal.NewNonRetryableApplicationError("missing gpu memory cluster from bcm node info", "BCMError", nil)
				}

				return &OciCloudNode{
					Node:                        nodeID,
					CompartmentOCID:             cn.Node.CloudSettings.CompartmentID,
					InstanceOCID:                cn.Node.CloudSettings.InstanceID,
					ComputeGpuMemoryClusterOCID: gmc.Cluster.GpuMemoryClusterID,
					ComputeGpuMemoryFabricOCID:  gmc.Cluster.GpuMemoryFabricID,
				}, nil
			},
		),
		"get_node_for_oci_instance": scriptrt.MakeStarFn(
			"Get BCM node associated with the OCI instance.",
			[]scriptrt.Param{
				{Name: "instanceOCID", Doc: "The OCID of the OCI instance."},
			},
			[]scriptrt.Return{
				{Name: "node", Doc: "The BCM node associated with the OCI instance."},
			},
			func(ctx workflow.Context, instanceOCID string) (string, error) {
				getNodeForCloudComputeInstanceResult, err := m.getNodeForCloudComputeInstanceFn(ctx,
					getNodeForCloudComputeInstanceArgs{InstanceID: instanceOCID}).Get(ctx)
				if err != nil {
					return "", fmt.Errorf("failed to get node for OCI instance: %w", err)
				}
				return getNodeForCloudComputeInstanceResult.Node.Hostname, nil
			},
		),
		"get_nodes": scriptrt.MakeStarFn(
			"Get all BCM nodes in the cluster.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "nodes", Doc: "BCM nodes in a dictionary/map, UUID as key."},
			},
			func(ctx workflow.Context) (map[string]map[string]interface{}, error) {
				node_response, err := m.getNodesFn(ctx,
					getNodesArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get nodes: %w", err)
				}

				nodes := make(map[string]map[string]interface{})
				for _, node := range node_response.Nodes {
					node_uuid := node.UUID
					nodeData := map[string]interface{}{
						"hostname":      node.Hostname,
						"child_type":    node.ChildType,
						"category_uuid": node.CategoryUUID,
					}
					// Only add IP if interfaces exist, have at least one entry, and IP is not "0.0.0.0"
					if len(node.Interfaces) > 0 && node.Interfaces[0].IP != "0.0.0.0" {
						nodeData["ip"] = node.Interfaces[0].IP
					}
					nodes[node_uuid] = nodeData
				}
				return nodes, nil
			},
		),
		"get_categories": scriptrt.MakeStarFn(
			"Get all BCM categories.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "categories", Doc: "Dictionary/map of category UUID to name."},
			},
			func(ctx workflow.Context) (map[string]string, error) {
				result, err := m.getCategoriesFn(ctx, getCategoriesArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get categories: %w", err)
				}
				categories := make(map[string]string, len(result.Categories))
				for _, c := range result.Categories {
					categories[c.UUID] = c.Name
				}
				return categories, nil
			},
		),
		"get_vendor_tags": scriptrt.MakeStarFn(
			"Get vendor tags of BCM nodes. A vendor tag is a deployment-defined hardware or inventory identifier reported by dmidecode. Deployments can use it as the datacenter node identifier.",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "The list of nodes (in UUIDs) to get the vendor tags of."},
			},
			[]scriptrt.Return{
				{Name: "vendor_tags", Doc: "Dictionary/map of UUID to vendor tag."},
			},
			func(ctx workflow.Context, uuids []string) (map[string]string, error) {
				return m.getVendorTags(ctx, uuids)
			},
		),
		"get_sysinfo": scriptrt.MakeStarFn(
			"Get sysinfo tags of BCM nodes. The vendor_tag is the output of `dmidecode`. It also includes the driver and bios version of the GPU.",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "The list of nodes (in UUIDs) to get the vendor tags of."},
			},
			[]scriptrt.Return{
				{Name: "sysinfo", Doc: "Dictionary/map of UUID to sysinfo values."},
			},
			func(ctx workflow.Context, uuids []string) (map[string]map[string]string, error) {
				return m.getSysinfo(ctx, uuids)
			},
		),
		"get_sysinfo_gpus_hash": scriptrt.MakeStarFn(
			"Get the hash of the GPUs of the nodes via sysinfo",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "The list of nodes (in UUIDs) to get the GPU hashes of."},
			},
			[]scriptrt.Return{
				{Name: "sysinfo", Doc: "Dictionary/map of UUID to sysinfo values."},
			},
			func(ctx workflow.Context, uuids []string) (map[string]string, error) {
				return m.getSysinfoGPUsHash(ctx, uuids)
			},
		),
		"on_available_oci_node": scriptrt.MakeStarFn(
			"Trigger workflow when there is an available OCI node not powered on.",
			[]scriptrt.Param{
				{Name: "name", Doc: "A name for this on_available_oci_node entrypoint. This will be used in the workflow ID."},
				{Name: "workflow", Doc: "The workflow object."},
				{Name: "exclude_node_fn", Doc: "A function to determine if a node should be excluded.", Optional: true, Default: nil},
				{Name: "args", Doc: "The arguments to pass to the workflow.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, name string, wf *workflows.Workflow, excludeNodeFn *starlark.Function, args map[string]any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return fmt.Errorf("cannot call on_available_oci_node in a temporal workflow")
				}

				opts := map[string]any{
					"opts": onAvailableOciNodeOpts{
						ExcludeNodeFn: excludeNodeFn,
					},
				}

				return core.RegisterEntrypoint(s, wf.Spec, name, OnAvailableOciNode, args, opts)
			},
			scriptrt.AllowDuringValidation(),
		),
		"is_available": scriptrt.MakeStarFn(
			"Check if a BCM service is available and responding.",
			[]scriptrt.Param{
				{Name: "service", Doc: "The BCM service name to check (e.g., 'cmdevice', 'cmcloud', 'cmgui'). If not provided, defaults to 'cmdevice'.", Optional: true, Default: BcmDeviceService},
			},
			[]scriptrt.Return{
				{Name: "available", Doc: "Boolean indicating whether the service is available."},
			},
			func(ctx workflow.Context, service string) (bool, error) {
				if service == "" {
					service = BcmDeviceService
				}

				result, err := m.isAvailableFn(ctx, isAvailableArgs{Service: service}).Get(ctx)
				if err != nil {
					return false, fmt.Errorf("failed to check service availability: %w", err)
				}

				return result.Available, nil
			},
		),
		"is_slurm_config_frozen": scriptrt.MakeStarFn(
			"Return true when the module config sets slurm_config_frozen. Otherwise check whether BCM has frozen slurm.conf on the primary Slurm controller. Requires exactly one Slurm workload manager. Fails if its file status is missing or ambiguous. Example: bcm.is_slurm_config_frozen().",
			[]scriptrt.Param{},
			[]scriptrt.Return{{Name: "frozen", Doc: "True if slurm_config_frozen is set or BCM reports slurm.conf as frozen, false if BCM reports the file as managed."}},
			func(ctx workflow.Context) (bool, error) {
				result, err := m.isSlurmConfigFrozenFn(ctx, isSlurmConfigFrozenArgs{}).Get(ctx)
				if err != nil {
					return false, fmt.Errorf("failed to check whether BCM Slurm configuration is frozen: %w", err)
				}
				return result.Frozen, nil
			},
		),
		"get_server_status": scriptrt.MakeStarFn(
			"Get the status of the BCM daemon server including version, hostname, uptime, and running state.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "status", Doc: "ServerStatus object containing server information."},
			},
			func(ctx workflow.Context) (*ServerStatus, error) {
				enabled, err := m.featureFlagsModule.IsEnabled(ctx, FeatureFlagBcmRateLimiter)
				if err != nil {
					return nil, fmt.Errorf("failed to check BCM rate limiter feature flag: %w", err)
				}
				if enabled {
					ratelimiter.WaitForPermission(ctx, ratelimiter.WaitForPermissionOptions{
						Identifier: m.name,
						WorkflowID: ratelimiter.GetWorkflowName(m.name),
					})
				}
				result, err := m.getServerStatusFn(ctx, getServerStatusArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get BCM server status: %w", err)
				}

				return &ServerStatus{
					BaseType:               result.BaseType,
					ChildType:              result.ChildType,
					Version:                result.Version,
					State:                  result.State,
					MyTime:                 result.MyTime,
					StartTime:              result.StartTime,
					Uptime:                 result.Uptime,
					Utime:                  result.Utime,
					Stime:                  result.Stime,
					Memused:                result.Memused,
					SessionCount:           result.SessionCount,
					ActiveSessionCount:     result.ActiveSessionCount,
					HttpdNumWorkers:        result.HttpdNumWorkers,
					HttpdNumFreeWorkers:    result.HttpdNumFreeWorkers,
					HttpdConnectionCounter: result.HttpdConnectionCounter,
					HttpdRequestCounter:    result.HttpdRequestCounter,
					HttpdBytesRead:         result.HttpdBytesRead,
					HttpdBytesWritten:      result.HttpdBytesWritten,
				}, nil
			},
		),
	}

	if m.ociComputeModule != nil {
		fns["list_oci_gpu_memory_fabric_registration_statuses"] = scriptrt.MakeStarFn(
			"List OCI GPU memory fabrics with their BCM registration and availability status.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "domains", Doc: "All fabrics as fabric_summary records with host_count, healthy_host_count, host_state_counts, host_health_counts, fabric_health, lifecycle_state, and registration status."},
			},
			m.listOciGpuMemoryFabricRegistrationStatuses,
		)
	}

	return fns
}

// GetNodeStatusesByHostname reports terse BCM statuses and per-hostname
// lookup errors in one activity — the same read the Starlark binding
// exposes, for Go consumers that cannot cross the Starlark seam
func (m *Module) GetNodeStatusesByHostname(ctx workflow.Context, hostnames []string) (map[string]string, map[string]string, error) {
	result, err := m.getNodeStatusesByHostnameFn(ctx, getNodeStatusesByHostnameArgs{Hostnames: hostnames}).Get(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get node statuses by hostname: %w", err)
	}
	return result.Statuses, result.Errors, nil
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("The result of a reset node operation.", &ResetNodeResult{}),
		scriptrt.MakeStarType("A BCM Cloud Node object backed by OCI resources.", &OciCloudNode{}),
		scriptrt.MakeStarType("The status of a node.", &NodeStatus{}),
		scriptrt.MakeStarType("A BCM node with cloud settings.", &NodeWithCloudSettingsResult{}),
		scriptrt.MakeStarType("The status of the BCM daemon server.", &ServerStatus{}),
		scriptrt.MakeStarType("The BCM registration and host availability status of an OCI GPU memory fabric.", &ociFabricRegistrationStatus{}),
	}
}

const OnAvailableOciNode scriptrt.EntrypointType = "on_available_oci_node"

type onAvailableOciNodeOpts struct {
	ExcludeNodeFn *starlark.Function
}

func GetOnAvailableOciNodeWorkflowID(scriptName, name, node string) string {
	prefix := fmt.Sprintf("%s_%s", OnAvailableOciNode, strings.TrimSuffix(scriptName, ".star"))
	return fmt.Sprintf("%s_%s_%s", prefix, name, node)
}

func (m *Module) getOciGpuMemoryFabrics(ctx workflow.Context) ([]string, error) {
	fabricIDs, _, err := m.getOciGpuMemoryFabricIDsByCluster(ctx)
	if err != nil {
		return nil, err
	}
	return fabricIDs, nil
}

// getOciGpuMemoryFabricIDsByCluster resolves BCM GPU memory clusters to OCI
// fabric IDs. The returned map is the OCI join key topology uses later.
func (m *Module) getOciGpuMemoryFabricIDsByCluster(ctx workflow.Context) ([]string, map[string]string, error) {
	l := workflow.GetLogger(ctx)

	resp, err := m.getOciNodesFn(ctx, getOciNodesArgs{}).Get(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("getting all oci nodes: %w", err)
	}

	// All nodes in a cluster must belong to the same provider.
	var provider string
	seen := make(map[string]struct{})
	var gmcs []string
	for _, node := range resp.Nodes {
		if provider == "" {
			provider = node.CloudSettings.Provider
		} else if node.CloudSettings.Provider != provider {
			return nil, nil, fmt.Errorf("nodes have mismatched providers: %s and %s. This is sanity check and should not happen.", provider, node.CloudSettings.Provider)
		}
		gmc := strings.TrimSpace(node.CloudSettings.GpuMemoryCluster)
		if gmcUUID, err := uuid.Parse(gmc); err != nil || gmcUUID == uuid.Nil {
			continue
		}
		if _, ok := seen[gmc]; !ok {
			seen[gmc] = struct{}{}
			gmcs = append(gmcs, gmc)
		}
	}

	// Resolve each GMC to its fabric ID
	fabricSet := make(map[string]struct{})
	fabricIDsByGMC := make(map[string]string, len(gmcs))
	var fabricIDs []string
	for _, gmc := range gmcs {
		if err := workflow.Sleep(ctx, 10*time.Millisecond); err != nil {
			return nil, nil, fmt.Errorf("failed to sleep between GPU memory cluster calls: %w", err)
		}
		gmcResult, err := m.getOciGpuMemoryClusterFn(ctx, getOciGpuMemoryClusterArgs{
			Provider:         provider,
			GpuMemoryCluster: gmc,
		}).Get(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("getting GPU memory cluster info for %s: %w", gmc, err)
		}
		if gmcResult.Cluster == nil || gmcResult.Cluster.GpuMemoryFabricID == "" {
			l.Warn("GPU memory cluster has no fabric ID", "gmc", gmc)
			continue
		}
		fid := gmcResult.Cluster.GpuMemoryFabricID
		fabricIDsByGMC[gmc] = fid
		if _, ok := fabricSet[fid]; !ok {
			fabricSet[fid] = struct{}{}
			fabricIDs = append(fabricIDs, fid)
		}
	}

	return fabricIDs, fabricIDsByGMC, nil
}

func (m *Module) filterAvailableOciNodes(ctx workflow.Context, allNodes []OCICloudNode) []OCICloudNode {
	l := workflow.GetLogger(ctx)
	// Group nodes by GPU memory cluster for OCI health checks
	nodeGroups := make(map[string][]OCICloudNode)
	for _, node := range allNodes {
		gmc := node.CloudSettings.GpuMemoryCluster
		if gmcUUID, err := uuid.Parse(gmc); err != nil || gmcUUID == uuid.Nil {
			// Skip nodes without valid GPU memory cluster
			l.Warn("node has invalid GPU memory cluster, skipping OCI health check", "node", node.Hostname, "gmc", gmc)
			continue
		}
		nodeGroups[gmc] = append(nodeGroups[gmc], node)
	}
	availableNodes := []OCICloudNode{}
	gaugeLifecycleState := make(map[string]int)
	gaugeHealth := make(map[string]int)
	for gmc, nodes := range wfutil.Iterate(nodeGroups) {
		if len(nodes) == 0 {
			continue
		}

		// Get GPU memory fabric OCID for this cluster
		gmcResult, err := m.getOciGpuMemoryClusterFn(ctx, getOciGpuMemoryClusterArgs{
			Provider:         nodes[0].CloudSettings.Provider,
			GpuMemoryCluster: gmc,
		}).Get(ctx)
		if err != nil {
			l.Warn("failed to get GPU memory cluster info, skipping OCI health check", "error", err, "gmc", gmc, "provider", nodes[0].CloudSettings.Provider)
			continue
		}

		if gmcResult.Cluster == nil || gmcResult.Cluster.GpuMemoryFabricID == "" {
			l.Warn("GPU memory cluster has no fabric ID, skipping OCI health check", "gmc", gmc)
			continue
		}

		// Check if there are healthy compute hosts available for this fabric
		ociComputeHosts, err := m.ociComputeModule.ListComputeHosts(ctx, gmcResult.Cluster.GpuMemoryFabricID, "", "")
		if err != nil {
			l.Warn("failed to list available compute hosts", "error", err, "gmc", gmc)
			continue
		}
		availableAndHealthy := 0
		availableNodesCount := 0
		for _, host := range ociComputeHosts {
			if host.Health == string(ocicore.ComputeHostHealthHealthy) && host.LifecycleState == string(ocicore.ComputeHostLifecycleStateAvailable) {
				availableAndHealthy++
			}
			if host.LifecycleState == string(ocicore.ComputeHostLifecycleStateAvailable) {
				availableNodesCount++
			}
			gaugeLifecycleState[host.LifecycleState]++
			gaugeHealth[host.Health]++
		}

		maxNodes, err := m.config.GetMaxAvailableOciNodesToDeferToRackScaleup(ctx)
		if err != nil {
			l.Warn("failed to get max available OCI nodes to defer to rack scaleup", "error", err)
			continue
		}
		if availableNodesCount > maxNodes {
			// Ignore rack that has more than the configured number of healthy and available compute hosts, as they'll be scaled up by SRE through rack scaleup
			continue
		}

		// we can only pick up to the number of healthy and available compute hosts
		selectedHealthyAndAvailableCount := min(len(nodes), availableAndHealthy)
		l.Info(fmt.Sprintf("selectedHealthyAndAvailableCount %d", selectedHealthyAndAvailableCount),
			"availableAndHealthy", availableAndHealthy, "bmcAvailableNodes", len(nodes),
			"gmf", gmcResult.Cluster.GpuMemoryFabricID, "gmc", gmcResult.Cluster.GpuMemoryClusterID)

		for availableToPowerOnIdx := range selectedHealthyAndAvailableCount {
			availableNodes = append(availableNodes, nodes[availableToPowerOnIdx])
		}
	}

	return availableNodes
}

func (m *Module) onAvailableOciNodeEntrypointFilter(ctx workflow.Context, args core.EntrypointFilterArgs) (*core.EntrypointFilterResult, error) {
	l := workflow.GetLogger(ctx)

	res, err := m.getAvailableOciNodesFn(ctx, getAvailableOciNodesArgs{}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get available OCI nodes: %w", err)
	}

	filtered := make([]*core.FilteredEntrypoint, 0)
	// Check OCI compute host health for each GPU memory cluster if integration is enabled
	availableNodes := res.Nodes
	if m.ociComputeModule != nil {
		availableNodes = m.filterAvailableOciNodes(ctx, res.Nodes)
	}

	for _, e := range args.Entrypoints {
		opts, err := scriptrt.GetEntrypointOpt[onAvailableOciNodeOpts](e, "opts")
		if err != nil {
			l.Error("failed to get entrypoint opts", "error", err)
			continue
		}

		for _, node := range availableNodes {
			if opts.ExcludeNodeFn != nil {
				var handle *scriptrt.ExecuteHandle
				handle, err = scriptrt.ExecuteFn(ctx, m.rt, opts.ExcludeNodeFn, map[string]any{"hostname": node.Hostname, "cluster_id": m.slurmClusterID})
				if err != nil {
					l.Error("failed to execute exclude node fn", "error", err, "node", node)
					continue
				}
				if handle.Value() == true {
					continue
				}
			}

			wfID := GetOnAvailableOciNodeWorkflowID(e.ScriptName(), e.Name(), node.Hostname)
			wfArgs := e.Args()
			wfArgs["hostname"] = node.Hostname

			filtered = append(filtered, &core.FilteredEntrypoint{
				Entrypoint: e,
				WorkflowID: wfID,
				Hostname:   node.Hostname,
				Args:       wfArgs,
				ClusterID:  m.slurmClusterID,
			})
		}
	}

	return &core.EntrypointFilterResult{
		Filtered: filtered,
	}, nil
}

type ResetNodeResult struct {
	Success bool `json:"success"`
}

func (e *ResetNodeResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"success": scriptrt.MakeStarValue("Whether the node was reset successfully.", e.Success),
	}
}

// waitForNodeUptimeRefresh waits for a node to come back up after a reset/restart operation
// and verifies that the uptime has been refreshed (i.e., the node has actually rebooted).
//
// Workflow versioning:
// - Version 2: Uses feature flag to choose between V1 (uptime-only) and V2 (status-change detection)
// - Version 3+: Always uses V2 with 5-minute initial delay before polling
func (m *Module) waitForNodeUptimeRefresh(ctx workflow.Context, logger *slog.Logger, nodeUUID string, hostname string, operationTimestamp uint64, operationName string) error {
	version := workflow.GetVersion(ctx, "waitForNodeUptimeRefresh_status_change_detection", 2, 3)

	// Version 3+: Add initial delay before polling to allow node time to power cycle
	if version >= 3 {
		logger.Info("Waiting before polling for node status", "hostname", hostname, "delay", m.initialPollingDelay)
		workflow.Sleep(ctx, m.initialPollingDelay)
		return m.waitForNodeUptimeRefreshV2(ctx, logger, nodeUUID, hostname, operationTimestamp, operationName)
	}

	// Version 2: Check feature flag to determine implementation (for in-flight workflows)
	useStatusChangeDetection := false
	if m.featureFlagsModule != nil {
		enabled, err := m.featureFlagsModule.IsEnabled(ctx, FeatureFlagBcmUseStatusChangeDetection)
		if err != nil {
			logger.Warn("Failed to check feature flag, falling back to V1 implementation", "error", err)
		} else {
			useStatusChangeDetection = enabled
		}
	}

	if useStatusChangeDetection {
		logger.Info("Feature flag enabled, using V2 (status-change detection)")
		return m.waitForNodeUptimeRefreshV2(ctx, logger, nodeUUID, hostname, operationTimestamp, operationName)
	}
	logger.Info("Feature flag disabled, using V1 (uptime-only)")
	return m.waitForNodeUptimeRefreshV1(ctx, logger, nodeUUID, operationTimestamp, operationName)
}

// waitForNodeUptimeRefreshV1 is the original implementation that polls for UP status
// and verifies uptime has changed. Kept for in-flight version 2 workflows with feature flag disabled.
func (m *Module) waitForNodeUptimeRefreshV1(ctx workflow.Context, logger *slog.Logger, nodeUUID string, operationTimestamp uint64, operationName string) error {
	for {
		waitForNodeStatusResult, err := m.waitForNodeStatusFn(ctx, waitForNodeStatusArgs{NodeUUID: nodeUUID, Status: BcmNodeStatusUp}).Get(ctx)
		if err != nil {
			return fmt.Errorf("node did not come back up: %w", err)
		}

		timeSinceOperation := uint64(workflow.Now(ctx).Unix()) - operationTimestamp
		if waitForNodeStatusResult.NodeStatus.Uptime < timeSinceOperation {
			return nil
		}
		logger.Info(
			fmt.Sprintf("node is up but doesn't seem to have been %s recently", operationName),
			"Uptime", waitForNodeStatusResult.NodeStatus.Uptime,
			"TimeSinceOperation", timeSinceOperation,
		)
		workflow.Sleep(ctx, m.waitForNodeUptimeSleepDuration)
	}
}

// waitForNodeUptimeRefreshV2 uses status change detection to more reliably detect when a node has rebooted.
// This handles the possibility that BCM ignores the operation we request and node status is not changed.
func (m *Module) waitForNodeUptimeRefreshV2(ctx workflow.Context, logger *slog.Logger, nodeUUID string, hostname string, operationTimestamp uint64, operationName string) error {
	logger.Info("Waiting for node uptime refresh", "hostname", hostname)

	// Step 1: Get the current node status before we expect the change
	// It may have changed from the original status before we initiate the BCM command, but we want to get the latest state
	// - This may return UP if BCM ignore the operation we asks, and node is already UP
	// - This may return UP if BCM hasn't started the operation yet, and node is currently UP
	// - This may return UP if the activity execution was delayed due to Temporal scheduling, and BCM has finished the operation
	// - Any non UP status is fine.
	getNodeStatusResult, err := m.getNodeStatusFn(
		ctx, getNodeStatusArgs{NodeUUID: nodeUUID},
		func(options *workflow.ActivityOptions) {
			options.StartToCloseTimeout = 5 * time.Second
			options.ScheduleToCloseTimeout = 1 * time.Minute
			options.RetryPolicy = &temporal.RetryPolicy{
				InitialInterval:    500 * time.Millisecond,
				BackoffCoefficient: 2,
				MaximumInterval:    10 * time.Second,
			}
		},
	).Get(ctx)
	if err != nil {
		logger.Warn("Failed to get initial node status, falling back to V1 implementation", "error", err)
		return m.waitForNodeUptimeRefreshV1(ctx, logger, nodeUUID, operationTimestamp, operationName)
	}
	originalStatus := getNodeStatusResult.NodeStatus.Status.Status
	logger.Info("Captured original node status", "originalStatus", originalStatus)

	// Step 2: Wait for node status to change from the original status
	// This indicates the BCM made progress on the operation we asks.
	// - It may timeout if we entered this step with status UP, and BCM has finished the operation or not started the operation yet and node status stays UP
	// - Any status that is not UP is fine.
	// Assumptions: 10 minutes is enough for the status to change.
	_, err = m.waitForNodeStatusChangedFn(ctx,
		waitForNodeStatusChangedArgs{
			NodeUUID:       nodeUUID,
			OriginalStatus: originalStatus,
		},
		func(options *workflow.ActivityOptions) {
			options.StartToCloseTimeout = 1 * time.Minute
			// maximum time until the status changed from original state.
			options.ScheduleToCloseTimeout = 10 * time.Minute
			options.RetryPolicy = &temporal.RetryPolicy{
				InitialInterval:    500 * time.Millisecond,
				BackoffCoefficient: 2,
				MaximumInterval:    10 * time.Second,
			}
		}).Get(ctx)
	if err != nil {
		// Ignore the error
		// There is also possibility BCM ignore the operation we asks, and node status is not changed, in that case we depends on the node uptime
		// There is also case for some reason the activity was delayed on the execution and we failed to get the transitioned state
		logger.Warn("Node status has not changed from original status.", "originalStatus", originalStatus, "error", err)
	} else {
		logger.Info("Node status has changed from original status", "originalStatus", originalStatus)
	}

	// Step 3: Wait for node to come back UP in 3 hours (default timeout for BCM waitForNodeStatusFn)
	// This may immediately return if the node is already UP and it's fine because in step 2:
	// - we already waited for the status to change, or
	// - the status is already changed from original status
	_, err = m.waitForNodeStatusFn(ctx, waitForNodeStatusArgs{NodeUUID: nodeUUID, Status: BcmNodeStatusUp}).Get(ctx)
	if err != nil {
		return fmt.Errorf("node did not come back up: %w", err)
	}
	logger.Info("Node is now UP")

	logger.Info("Verifying node reboot via /proc/uptime", "hostname", hostname)
	// Execute 'cat /proc/uptime' to get system uptime in seconds
	// /proc/uptime returns two numbers: uptime and idle time (both in seconds)
	// We only need the first number (system uptime)
	// We use this instead of `uptime -s` to avoid timezone issues.
	if m.commandExecutor == nil {
		logger.Warn("Command executor not available, skipping uptime verification")
		return nil
	}
	var result *command.ExecuteCommandResult
	if workflow.GetVersion(ctx, bcmNodeReadinessVersion, workflow.DefaultVersion, 1) >= 1 {
		waitResult, waitErr := m.commandExecutor.WaitForSuccess(ctx, command.WaitForSuccessArgs{
			Command:      "cat /proc/uptime",
			Hostname:     hostname,
			PollInterval: nodeReadinessPollInterval,
			MaxDuration:  nodeReadinessMaxDuration,
		})
		if waitErr != nil {
			return fmt.Errorf("failed to wait for node %s readiness after reset: %w", hostname, waitErr)
		}
		if !waitResult.Success {
			return fmt.Errorf("node %s did not become ready after reset within %s after %d attempts: %s",
				hostname, nodeReadinessMaxDuration, waitResult.Attempts, waitResult.LastError)
		}
		if waitResult.Result == nil {
			return fmt.Errorf("node %s became ready after reset but returned no command result", hostname)
		}
		result = waitResult.Result
		logger.Info("Node is ready for uptime verification", "hostname", hostname)
	} else {
		result, err = m.commandExecutor.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			Command:  "cat",
			Args:     []string{"/proc/uptime"},
			Hostname: hostname,
		})
		if err != nil {
			return fmt.Errorf("failed to execute cat /proc/uptime on %s: %w", hostname, err)
		}
	}

	if result.ExitCode != 0 {
		return fmt.Errorf("cat /proc/uptime failed on %s with exit code %d: %s", hostname, result.ExitCode, result.Stderr)
	}

	// Parse the uptime (first number in the output)
	// Output format: "12345.67 98765.43" (uptime and idle time in seconds)
	fields := strings.Fields(strings.TrimSpace(result.Stdout))
	if len(fields) < 1 {
		return fmt.Errorf("invalid /proc/uptime output on %s: '%s'", hostname, result.Stdout)
	}

	uptimeSeconds, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return fmt.Errorf("failed to parse uptime from /proc/uptime output '%s': %w", result.Stdout, err)
	}

	// Calculate boot time by subtracting uptime from current time
	now := workflow.Now(ctx)
	bootTime := now.Add(-time.Duration(uptimeSeconds * float64(time.Second)))
	operationTime := time.Unix(int64(operationTimestamp), 0)

	// If boot time is after the operation timestamp, the node has successfully rebooted
	if bootTime.After(operationTime) {
		logger.Info("Node uptime confirmed via /proc/uptime - node has successfully rebooted",
			"bootTime", bootTime,
			"operationTime", operationTime,
			"uptimeSeconds", uptimeSeconds,
			"hostname", hostname)
		return nil
	}

	return fmt.Errorf("node %s has not rebooted: boot time %v is before operation time %v (uptime: %.2f seconds)",
		hostname, bootTime, operationTime, uptimeSeconds)
}

func (m *Module) ResetNode(ctx workflow.Context, l *slog.Logger, node string, failOnLostNode bool) (*ResetNodeResult, error) {
	if node == "" {
		return nil, fmt.Errorf("node is required")
	}

	logger := l.With("node", node)

	getNodeResult, err := m.getNodeFn(ctx, getNodeArgs{Node: node}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get node: %w", err)
	}

	// intentionally capturing timestamp here as it's possible for the resetNode activity
	// to be executed multiple times but we want to know the timestamp of the very first
	// restart attempt so that when we see the node uptime < now - resetTimestamp, we know
	// that the node has been restarted at least once.
	resetTimestamp := uint64(workflow.Now(ctx).Unix())
	_, err = m.resetNodeFn(ctx, resetNodeArgs{NodeUUID: getNodeResult.NodeUUID}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to reset node: %w", err)
	}

	// Note that we've chosen to wait for the node to return at the Starlark level here.
	// This makes the policy decision of whether we need to wait independent of the mechanism of
	// determining whether the underlying call was successful.
	err = m.waitForNodeUptimeRefresh(ctx, logger, getNodeResult.NodeUUID, node, resetTimestamp, "reset")
	if err != nil {
		if failOnLostNode {
			return nil, err
		} else {
			logger.Info("Node did not come back from reset")
			return &ResetNodeResult{Success: false}, nil
		}
	}

	logger.Info("Successfully reset node.")
	return &ResetNodeResult{Success: true}, nil
}

type OciCloudNode struct {
	Node                        string
	CompartmentOCID             string
	InstanceOCID                string
	ComputeGpuMemoryClusterOCID string
	ComputeGpuMemoryFabricOCID  string
}

func (n *OciCloudNode) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"node":                    scriptrt.MakeStarValue("The node name.", n.Node),
		"instance_compartment_id": scriptrt.MakeStarValue("The compartment ID of the OCI instance.", n.CompartmentOCID),
		"instance_id":             scriptrt.MakeStarValue("The ID of the OCI instance.", n.InstanceOCID),
		"compute_gpu_memory_cluster_compartment_id": scriptrt.MakeStarValue("The compartment ID of the OCI Compute GPU Memory Cluster.", n.CompartmentOCID),
		"compute_gpu_memory_cluster_id":             scriptrt.MakeStarValue("The ID of the OCI Compute GPU Memory Cluster.", n.ComputeGpuMemoryClusterOCID),
		"compute_gpu_memory_fabric_compartment_id":  scriptrt.MakeStarValue("The compartment ID of the OCI Compute GPU Memory Fabric.", n.CompartmentOCID),
		"compute_gpu_memory_fabric_id":              scriptrt.MakeStarValue("The ID of the OCI Compute GPU Memory Fabric.", n.ComputeGpuMemoryFabricOCID),
	}
}

type NodeWithCloudSettingsResult struct {
	Hostname              string  `json:"hostname"`
	UUID                  string  `json:"uuid"`
	IP                    *string `json:"ip,omitempty"`
	CompartmentID         string  `json:"compartment_id,omitempty"`
	InstanceID            string  `json:"instance_id,omitempty"`
	GpuMemoryCluster      string  `json:"gpu_memory_cluster,omitempty"`
	Provider              string  `json:"provider,omitempty"`
	CapacityReservationID string  `json:"capacity_reservation_id,omitempty"`
}

func (n *NodeWithCloudSettingsResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"hostname":                scriptrt.MakeStarValue("The node name.", n.Hostname),
		"uuid":                    scriptrt.MakeStarValue("The node UUID.", n.UUID),
		"ip":                      scriptrt.MakeStarValue("The node interfaces.", n.IP),
		"compartment_id":          scriptrt.MakeStarValue("The compartment ID of the OCI instance.", n.CompartmentID),
		"instance_id":             scriptrt.MakeStarValue("The ID of the OCI instance.", n.InstanceID),
		"gpu_memory_cluster":      scriptrt.MakeStarValue("The ID of the OCI Compute GPU Memory Cluster.", n.GpuMemoryCluster),
		"provider":                scriptrt.MakeStarValue("The provider of the OCI instance.", n.Provider),
		"capacity_reservation_id": scriptrt.MakeStarValue("The capacity reservation ID of the OCI instance.", n.CapacityReservationID),
	}
}

func (n *NodeWithCloudSettings) ToResult() *NodeWithCloudSettingsResult {
	result := &NodeWithCloudSettingsResult{
		Hostname: n.Hostname,
		UUID:     n.UUID,
	}

	// Conditionally add IP
	if len(n.Interfaces) > 0 && n.Interfaces[0].IP != "0.0.0.0" {
		ip := n.Interfaces[0].IP
		result.IP = &ip
	}

	// Conditionally add cloud settings
	if n.CloudSettings != nil {
		result.CompartmentID = n.CloudSettings.CompartmentID
		result.InstanceID = n.CloudSettings.InstanceID
		result.GpuMemoryCluster = n.CloudSettings.GpuMemoryCluster
		result.Provider = n.CloudSettings.Provider
		result.CapacityReservationID = n.CloudSettings.CapacityReservationID
	}
	return result
}

type NodeStatus struct {
	NodeID         string
	Status         string
	Uptime         uint64
	ReportedStatus string
}

func (n *NodeStatus) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"node_id":         scriptrt.MakeStarValue("The ID of the node.", n.NodeID),
		"status":          scriptrt.MakeStarValue("The status of the node.", n.Status),
		"uptime":          scriptrt.MakeStarValue("The uptime of the node.", n.Uptime),
		"reported_status": scriptrt.MakeStarValue("The reported status of the node.", n.ReportedStatus),
	}
}

type ServerStatus struct {
	BaseType               string
	ChildType              string
	Version                string
	State                  string
	MyTime                 int64
	StartTime              int64
	Uptime                 uint64
	Utime                  float64
	Stime                  float64
	Memused                uint64
	SessionCount           uint64
	ActiveSessionCount     uint64
	HttpdNumWorkers        uint32
	HttpdNumFreeWorkers    uint32
	HttpdConnectionCounter uint64
	HttpdRequestCounter    uint64
	HttpdBytesRead         uint64
	HttpdBytesWritten      uint64
}

func (s *ServerStatus) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"base_type":                scriptrt.MakeStarValue("The base type, always 'CMDaemonStatus'.", s.BaseType),
		"child_type":               scriptrt.MakeStarValue("The child type, typically empty.", s.ChildType),
		"version":                  scriptrt.MakeStarValue("The version of the CM daemon.", s.Version),
		"state":                    scriptrt.MakeStarValue("The state of the daemon (e.g., 'running', 'stopped').", s.State),
		"my_time":                  scriptrt.MakeStarValue("The current time on the daemon server (Unix timestamp).", s.MyTime),
		"start_time":               scriptrt.MakeStarValue("When the daemon was started (Unix timestamp).", s.StartTime),
		"uptime":                   scriptrt.MakeStarValue("The daemon uptime in seconds.", s.Uptime),
		"utime":                    scriptrt.MakeStarValue("The user CPU time used by the daemon in seconds.", s.Utime),
		"stime":                    scriptrt.MakeStarValue("The system CPU time used by the daemon in seconds.", s.Stime),
		"memused":                  scriptrt.MakeStarValue("The memory used by the daemon in bytes.", s.Memused),
		"session_count":            scriptrt.MakeStarValue("The total number of sessions.", s.SessionCount),
		"active_session_count":     scriptrt.MakeStarValue("The number of active sessions.", s.ActiveSessionCount),
		"httpd_num_workers":        scriptrt.MakeStarValue("The number of httpd worker threads.", s.HttpdNumWorkers),
		"httpd_num_free_workers":   scriptrt.MakeStarValue("The number of free httpd worker threads.", s.HttpdNumFreeWorkers),
		"httpd_connection_counter": scriptrt.MakeStarValue("The total number of httpd connections.", s.HttpdConnectionCounter),
		"httpd_request_counter":    scriptrt.MakeStarValue("The total number of httpd requests.", s.HttpdRequestCounter),
		"httpd_bytes_read":         scriptrt.MakeStarValue("The total bytes read by httpd.", s.HttpdBytesRead),
		"httpd_bytes_written":      scriptrt.MakeStarValue("The total bytes written by httpd.", s.HttpdBytesWritten),
	}
}

type ociFabricRegistrationStatus struct {
	FabricID         string
	CompartmentID    string
	FabricHealth     string
	LifecycleState   string
	IsRegistered     bool
	HostCount        int
	HealthyHostCount int
	HostStateCounts  map[string]int
	HostHealthCounts map[string]int
}

func (f *ociFabricRegistrationStatus) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"fabric_id":          scriptrt.MakeStarValue("The OCID of the GPU memory fabric.", f.FabricID),
		"compartment_id":     scriptrt.MakeStarValue("The OCID of the compartment containing this fabric.", f.CompartmentID),
		"fabric_health":      scriptrt.MakeStarValue("The health status of the fabric.", f.FabricHealth),
		"lifecycle_state":    scriptrt.MakeStarValue("The lifecycle state of the fabric.", f.LifecycleState),
		"registered":         scriptrt.MakeStarValue("Whether this fabric is registered in BCM.", f.IsRegistered),
		"host_count":         scriptrt.MakeStarValue("Total compute hosts on this fabric.", f.HostCount),
		"healthy_host_count": scriptrt.MakeStarValue("Compute hosts on this fabric that OCI reports as HEALTHY.", f.HealthyHostCount),
		"host_state_counts":  scriptrt.MakeStarValue("Compute host counts by lifecycle state.", f.HostStateCounts),
		"host_health_counts": scriptrt.MakeStarValue("Compute host counts by health.", f.HostHealthCounts),
	}
}

func (m *Module) listOciGpuMemoryFabricRegistrationStatuses(ctx workflow.Context) ([]*ociFabricRegistrationStatus, error) {
	statuses, _, err := m.listOciGpuMemoryFabricRegistrationStatusesWithFabricMap(ctx)
	return statuses, err
}

// listOciGpuMemoryFabricRegistrationStatusesWithFabricMap returns the existing
// fabric domain status plus the GMC-to-fabric map needed for topology.
func (m *Module) listOciGpuMemoryFabricRegistrationStatusesWithFabricMap(ctx workflow.Context) ([]*ociFabricRegistrationStatus, map[string]string, error) {
	logger := workflow.GetLogger(ctx)

	registeredIDs, fabricIDsByGMC, err := m.getOciGpuMemoryFabricIDsByCluster(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("getting registered fabric IDs from BCM: %w", err)
	}
	registeredSet := make(map[string]struct{}, len(registeredIDs))
	for _, id := range registeredIDs {
		registeredSet[id] = struct{}{}
	}
	ociFabrics, err := m.ociComputeModule.ListGpuMemoryFabrics(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("listing GPU memory fabrics from OCI: %w", err)
	}

	domains := make([]*ociFabricRegistrationStatus, 0, len(ociFabrics))
	for _, fabric := range ociFabrics {
		if fabric.Fabric == nil || fabric.Fabric.Id == nil {
			logger.Warn("OCI fabric has nil Fabric or Id, skipping", "fabric", fabric)
			continue
		}
		fabricID := *fabric.Fabric.Id
		_, isRegistered := registeredSet[fabricID]

		compartmentID := ""
		if fabric.Fabric.CompartmentId != nil {
			compartmentID = *fabric.Fabric.CompartmentId
		}

		if err := workflow.Sleep(ctx, 10*time.Millisecond); err != nil {
			return nil, nil, fmt.Errorf("failed to sleep between compute host calls: %w", err)
		}
		hosts, err := m.ociComputeModule.ListComputeHosts(ctx, fabricID, "", "")
		if err != nil {
			return nil, nil, fmt.Errorf("listing compute hosts for fabric %s: %w", fabricID, err)
		}

		hostStateCounts := make(map[string]int)
		hostHealthCounts := make(map[string]int)
		healthyHostCount := 0
		for _, h := range hosts {
			hostStateCounts[h.LifecycleState]++
			hostHealthCounts[h.Health]++
			if h.Health == string(ocicore.ComputeHostHealthHealthy) {
				healthyHostCount++
			}
		}
		if healthyHostCount != len(hosts) {
			logger.Info("fabric has compute hosts OCI does not report as healthy",
				"fabric_id", fabricID,
				"host_count", len(hosts),
				"healthy_host_count", healthyHostCount,
				"host_health_counts", hostHealthCounts)
		}

		domains = append(domains, &ociFabricRegistrationStatus{
			FabricID:         fabricID,
			CompartmentID:    compartmentID,
			FabricHealth:     string(fabric.Fabric.FabricHealth),
			LifecycleState:   string(fabric.Fabric.LifecycleState),
			IsRegistered:     isRegistered,
			HostCount:        len(hosts),
			HealthyHostCount: healthyHostCount,
			HostStateCounts:  hostStateCounts,
			HostHealthCounts: hostHealthCounts,
		})
	}

	return domains, fabricIDsByGMC, nil
}
