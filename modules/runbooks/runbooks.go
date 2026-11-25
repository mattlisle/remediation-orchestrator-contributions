// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/filetransfer"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type ModuleConfig struct {
	HealthCheckScriptPath       string `toml:"healthcheck_script_path"`
	WfrunResourceBaseURL        string `toml:"wfrun_resource_base_url"`
	GPUFieldDiagSource          string `toml:"gpu_field_diag_source"`
	NVSSVTProfile               string `toml:"nvssvt_profile"`
	SnstPrologScript            string `toml:"snst_prolog_script"`
	SnstLlmbNemotronScript      string `toml:"snst_llmb_nemotron_script"`
	RegistryCredentialsTemplate string `toml:"registry_credentials_template"`

	MaestroGroup string            `toml:"maestro_group"`
	MNSTConfig   MNSTConfig        `toml:"multinode_screen_test"`
	Secrets      map[string]string `toml:"secrets,omitempty"`
}

const (
	SecretNameArtifactoryToken    = "ARTIFACTORY_TOKEN"
	SecretNameNewArtifactoryToken = "NEW_ARTIFACTORY_TOKEN"

	SecretNameNVCRToken                            = "NVCR_TOKEN"
	SecretNameRedfishPassword                      = "REDFISH_PASSWORD"
	SecretNameWfrunAWSAccessKeyID                  = "WFRUN_AWS_ACCESS_KEY_ID"
	SecretNameWfrunAWSS3Endpoint                   = "WFRUN_AWS_S3_ENDPOINT"
	SecretNameWfrunAWSSecretAccessKey              = "WFRUN_AWS_SECRET_ACCESS_KEY"
	SecretNameWfrunAzureAppClientSecret            = "WFRUN_AZURE_APP_CLIENT_SECRET"
	SecretNameWfrunBucketName                      = "WFRUN_BUCKET_NAME"
	SecretNameWfrunBucketRegion                    = "WFRUN_BUCKET_REGION"
	SecretNameWfrunOtelExporterOtlpMetricsEndpoint = "WFRUN_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"
	SecretNameWfrunOtelExporterOtlpTracesEndpoint  = "WFRUN_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	SecretNameWfrunSlackWebhook                    = "WFRUN_SLACK_WEBHOOK"
)

func (mc ModuleConfig) Validate() error {
	return nil
}

// Each runbook will be defined in its own file for simplicity in automatic
// generation. This can be refactored after terraform is no longer needed.
// Some runbooks are also activities.  In that case, define an activity wrapper
// and add it to the runbookActivities struct.
type runbookActivities struct {
	objectstore dcgmResultWriter
}

type Module struct {
	healthCheckScriptPath       string
	wfrunResourceBaseURL        string
	gpuFieldDiagSource          string
	nvssvtProfile               string
	snstPrologScript            string
	snstLlmbNemotronScript      string
	registryCredentialsTemplate string

	command             command.CommandExecutor
	nodeRegistry        noderegistry.NodeRegistry
	featureFlags        featureflags.FeatureFlagGetter
	objectstore         *objectstore.Module // optional; required for hobbits SNST presigned posts and publish_eud_results
	filetransfer        directoryUploader
	ssh                 command.CommandExecutor // optional; required for direct-SSH runbooks
	datacenter          string
	maestroGroup        string
	publishDCGMResultFn temporalutil.ExecuteActivityFunc[dcgmPublicationArgs, dcgmPublicationResult]

	createDirectoryImpl           func(workflow.Context, *Module, *CreateDirectoryArgs) (*CreateDirectoryResult, error)
	bmcResetImpl                  func(workflow.Context, *Module, *BmcResetArgs) (*BmcResetResult, error)
	bmcPasswordResetImpl          func(workflow.Context, *Module, *bmcPasswordResetArgs) (*bmcPasswordResetResult, error)
	fieldDiagsGpuImpl             func(workflow.Context, *Module, *fieldDiagsGpuArgs) (*fieldDiagsGpuResult, error)
	fieldDiagsHgxImpl             func(workflow.Context, *Module, *fieldDiagsHgxArgs) (*fieldDiagsHgxResult, error)
	fieldDiagsIstImpl             func(workflow.Context, *Module, *fieldDiagsIstArgs) (*fieldDiagsIstResult, error)
	collectNodeDiagnosticsImpl    func(workflow.Context, *Module, *NodeDiagnosticsArgs) (*NodeDiagnosticsResult, error)
	dcgmValidationImpl            func(workflow.Context, *Module, *DcgmValidationArgs) (*DcgmValidationResult, error)
	wfrunExecImpl                 func(workflow.Context, *Module, *wfrunExecArgs) (*wfrunExecResult, error)
	healthCheckImpl               func(workflow.Context, *Module, *HealthCheckArgs) (*HealthCheckResult, error)
	initializeLogDirectoryImpl    func(workflow.Context, *Module, *initializeLogDirectoryArgs) (*initializeLogDirectoryResult, error)
	nvssvtTestImpl                func(workflow.Context, *Module, *NvssvtTestArgs) (*NvssvtTestResult, error)
	nvssvtValidationImpl          func(workflow.Context, *Module, *NvssvtValidationArgs) (*NvssvtValidationResult, error)
	powerCycleNodeImpl            func(workflow.Context, *Module, *PowerCycleNodeArgs) (*PowerCycleNodeResult, error)
	powerResetNodeImpl            func(workflow.Context, *Module, *PowerResetNodeArgs) (*PowerResetNodeResult, error)
	prepareTestRunnerImpl         func(workflow.Context, *Module, *prepareTestRunnerArgs) (*prepareTestRunnerResult, error)
	gpuResetImpl                  func(workflow.Context, *Module, *GPUResetArgs) (*GPUResetResult, error)
	singleNodeValidationImpl      func(workflow.Context, *Module, *SingleNodeValidationArgs) (*SingleNodeValidationResult, error)
	testSuiteFieldDiagsImpl       func(workflow.Context, *Module, *TestSuiteFieldDiagsArgs) (*TestSuiteFieldDiagsResult, error)
	testSuiteHealthValidationImpl func(workflow.Context, *Module, *TestSuiteHealthValidationArgs) (*TestSuiteHealthValidationResult, error)
	testSuiteGb200Impl            func(workflow.Context, *Module, *TestSuiteGb200Args) (*TestSuiteGb200Result, error)
	triageAttemptHealthcheckImpl  func(workflow.Context, *Module, *TriageAttemptHealthcheckArgs) (*TriageAttemptHealthcheckResult, error)
	triageAttemptPowerCycleImpl   func(workflow.Context, *Module, *TriageAttemptPowerCycleArgs) (*TriageAttemptPowerCycleResult, error)
	triageBmcResetImpl            func(workflow.Context, *Module, *TriageBmcResetArgs) (*TriageBmcResetResult, error)
	triageDefaultImpl             func(workflow.Context, *Module, *TriageDefaultArgs) (*TriageDefaultResult, error)
	triageGpuTempHistoryImpl      func(workflow.Context, *Module, *TriageGpuTempHistoryArgs) (*TriageGpuTempHistoryResult, error)
	triageIbInterfaceImpl         func(workflow.Context, *Module, *TriageIbInterfaceArgs) (*TriageIbInterfaceResult, error)
	triageKillTaskImpl            func(workflow.Context, *Module, *TriageKillTaskArgs) (*TriageKillTaskResult, error)
	triageMlxFwResetImpl          func(workflow.Context, *Module, *TriageMlxFwResetArgs) (*TriageMlxFwResetResult, error)
	validateHostPresentImpl       func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error)
	getControlHostImpl            func(workflow.Context, *Module, *getControlHostArgs) (*getControlHostResult, error)
	lockGPUServicesImpl           func(workflow.Context, *Module, *lockGPUServicesArgs) (*lockGPUServicesResult, error)
	unlockGPUServicesImpl         func(workflow.Context, *Module, *unlockGPUServicesArgs) (*unlockGPUServicesResult, error)

	// Power state and boot verification function pointers
	getPowerStateImpl      func(workflow.Context, *Module, *GetPowerStateArgs) (*GetPowerStateResult, error)
	setPowerStateImpl      func(workflow.Context, *Module, *SetPowerStateArgs) (*SetPowerStateResult, error)
	getPostCodeImpl        func(workflow.Context, *Module, *GetPostCodeArgs) (*GetPostCodeResult, error)
	verifyBmcOfflineImpl   func(workflow.Context, *Module, *VerifyBmcOfflineArgs) (*VerifyBmcOfflineResult, error)
	verifyBmcOnlineImpl    func(workflow.Context, *Module, *VerifyBmcOnlineArgs) (*VerifyBmcOnlineResult, error)
	gracefulShutdownImpl   func(workflow.Context, *Module, *GracefulShutdownArgs) (*GracefulShutdownResult, error)
	waitBootImpl           func(workflow.Context, *Module, *WaitBootArgs) (*WaitBootResult, error)
	ensureBootImpl         func(workflow.Context, *Module, *EnsureBootArgs) (*EnsureBootResult, error)
	waitForLoginImpl       func(workflow.Context, *Module, *WaitForLoginArgs) (*WaitForLoginResult, error)
	enhancedPowerCycleImpl func(workflow.Context, *Module, *EnhancedPowerCycleArgs) (*EnhancedPowerCycleResult, error)

	// SNST
	snstTestImpl       func(workflow.Context, *Module, *SnstTestArgs) (*SnstTestResult, error)
	snstValidationImpl func(workflow.Context, *Module, *SnstValidationArgs) (*SnstValidationResult, error)

	// MNST
	mnstConfig           *MNSTConfig
	mnstIperfTestImpl    func(workflow.Context, *Module, *MNSTIperfArgs, *MNSTIperfConfig) (*report.Report, error)
	mnstNVLinkTestImpl   func(workflow.Context, *Module, *MNSTNVLinkArgs, *MNSTNVLinkConfig) (*report.Report, error)
	mnstMegatronTestImpl func(workflow.Context, *Module, *MNSTMegatronArgs, *MNSTMegatronConfig) (*report.Report, error)
}

func NewModule(mc *ModuleConfig, commandModule command.CommandExecutor, nodeRegistry noderegistry.NodeRegistry, featureFlags featureflags.FeatureFlagGetter, objectstoreModule *objectstore.Module, filetransferModule *filetransfer.Module, sshModule *ssh.Module, datacenter string, w worker.Worker) (*Module, error) {
	if commandModule == nil {
		return nil, fmt.Errorf("command module is required")
	}
	if nodeRegistry == nil {
		return nil, fmt.Errorf("node registry is required")
	}
	if featureFlags == nil {
		return nil, fmt.Errorf("featureFlags module is required")
	}
	var sshExecutor command.CommandExecutor
	if sshModule != nil {
		sshExecutor = sshModule
	}

	m := &Module{
		command:      commandModule,
		nodeRegistry: nodeRegistry,
		featureFlags: featureFlags,
		objectstore:  objectstoreModule,
		ssh:          sshExecutor,
		datacenter:   datacenter,
		mnstConfig:   &mc.MNSTConfig,
	}
	m.healthCheckScriptPath = mc.HealthCheckScriptPath
	if m.healthCheckScriptPath == "" {
		// Historical tenant configurations omit this field. Workers and replayers
		// must receive the same stable operator default before reconstructing them.
		m.healthCheckScriptPath = os.Getenv("RUNBOOKS_HEALTH_CHECK_SCRIPT_PATH")
	}
	// Capture operator defaults once, including when historical tenant TOML omits them.
	m.wfrunResourceBaseURL = mc.WfrunResourceBaseURL
	if m.wfrunResourceBaseURL == "" {
		m.wfrunResourceBaseURL = os.Getenv("RUNBOOKS_WFRUN_RESOURCE_BASE_URL")
	}
	m.gpuFieldDiagSource = mc.GPUFieldDiagSource
	if m.gpuFieldDiagSource == "" {
		m.gpuFieldDiagSource = os.Getenv("RUNBOOKS_GPU_FIELD_DIAG_SOURCE")
	}
	m.nvssvtProfile = mc.NVSSVTProfile
	if m.nvssvtProfile == "" {
		m.nvssvtProfile = os.Getenv("RUNBOOKS_NVSSVT_PROFILE")
	}
	m.snstPrologScript = mc.SnstPrologScript
	if m.snstPrologScript == "" {
		m.snstPrologScript = os.Getenv("RUNBOOKS_SNST_PROLOG_SCRIPT")
	}
	m.snstLlmbNemotronScript = mc.SnstLlmbNemotronScript
	if m.snstLlmbNemotronScript == "" {
		m.snstLlmbNemotronScript = os.Getenv("RUNBOOKS_SNST_LLMB_NEMOTRON_SCRIPT")
	}
	m.registryCredentialsTemplate = mc.RegistryCredentialsTemplate
	if m.registryCredentialsTemplate == "" {
		m.registryCredentialsTemplate = os.Getenv("RUNBOOKS_REGISTRY_CREDENTIALS_TEMPLATE")
	}
	if filetransferModule != nil {
		m.filetransfer = filetransferModule
	}
	activities := &runbookActivities{}
	if objectstoreModule != nil {
		activities.objectstore = objectstoreModule
	}
	m.publishDCGMResultFn = temporalutil.RegisterActivity(w, "runbooks", "publish_dcgm_result",
		activities.publishDCGMResult, dcgmPublicationTimeout,
		temporalutil.WithActivityRetryPolicy(dcgmPublicationRetryPolicy()))
	if mc.MaestroGroup != "" {
		m.maestroGroup = mc.MaestroGroup
	} else {
		m.maestroGroup = "maestro-svc-users"
	}

	m.bmcPasswordResetImpl = bmcPasswordResetProdRunbook
	m.bmcResetImpl = bmcResetImpl
	m.createDirectoryImpl = CreateDirectoryProdRunbook
	m.collectNodeDiagnosticsImpl = collectNodeDiagnostics
	m.dcgmValidationImpl = dcgmValidationImpl
	m.fieldDiagsGpuImpl = fieldDiagsGpuProdRunbook
	m.fieldDiagsHgxImpl = fieldDiagsHgxProdRunbook
	m.fieldDiagsIstImpl = fieldDiagsIstProdRunbook
	m.getControlHostImpl = getControlHostImpl
	m.healthCheckImpl = healthCheckProdRunbook
	m.initializeLogDirectoryImpl = initializeLogDirectoryImpl
	m.nvssvtTestImpl = nvssvtTest
	m.nvssvtValidationImpl = nvssvtValidationImpl
	m.powerCycleNodeImpl = powerCycleNodeImpl
	m.powerResetNodeImpl = powerResetNode
	m.prepareTestRunnerImpl = prepareTestRunnerProdRunbook
	m.singleNodeValidationImpl = singleNodeValidationImpl
	m.testSuiteFieldDiagsImpl = testSuiteFieldDiags
	m.testSuiteHealthValidationImpl = testSuiteHealthValidationImpl
	m.triageAttemptHealthcheckImpl = triageAttemptHealthcheckProdRunbook
	m.testSuiteGb200Impl = testSuiteGb200Impl
	m.triageAttemptPowerCycleImpl = triageAttemptPowerCycle
	m.triageBmcResetImpl = triageBmcResetProdRunbook
	m.snstTestImpl = snstTest
	m.snstValidationImpl = snstValidationImpl
	m.mnstIperfTestImpl = MNSTIperfTestImpl
	m.mnstNVLinkTestImpl = MNSTNVLinkTestImpl
	m.mnstMegatronTestImpl = MNSTMegatronTestImpl
	m.triageDefaultImpl = triageDefaultProdRunbook
	m.triageIbInterfaceImpl = triageIbInterface
	m.triageKillTaskImpl = triageKillTask
	m.triageMlxFwResetImpl = triageMlxFwResetProdRunbook

	m.wfrunExecImpl = WfrunExec
	m.validateHostPresentImpl = validateHostPresentImpl
	m.triageGpuTempHistoryImpl = triageGpuTempHistoryProdRunbook
	m.gpuResetImpl = GPUResetImpl
	m.lockGPUServicesImpl = lockGPUServicesImpl
	m.unlockGPUServicesImpl = unlockGPUServicesImpl
	m.snstTestImpl = snstTest
	m.snstValidationImpl = snstValidationImpl

	// Power state and boot verification implementations
	m.getPowerStateImpl = getPowerStateImpl
	m.setPowerStateImpl = setPowerStateImpl
	m.getPostCodeImpl = getPostCodeImpl
	m.verifyBmcOfflineImpl = verifyBmcOfflineImpl
	m.verifyBmcOnlineImpl = verifyBmcOnlineImpl
	m.gracefulShutdownImpl = gracefulShutdownImpl
	m.waitBootImpl = waitBootImpl
	m.ensureBootImpl = ensureBootImpl
	m.waitForLoginImpl = waitForLoginImpl
	m.enhancedPowerCycleImpl = enhancedPowerCycleImpl

	return m, nil
}

func (m *Module) Doc() string {
	return "Host remediation and diagnostic suites using operator-installed tools. Functions accept a cluster_config describing the selected operation and return its diagnostic or remediation results."
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("This struct represents the results of running field diagnostics.", &TestSuiteFieldDiagsStarlarkResult{}),
		scriptrt.MakeStarType("This struct represents the results of running GB200 test suite.", &TestSuiteGb200Result{}),
		scriptrt.MakeStarType("This struct represents cluster configuration settings.", &ClusterConfig{}),
		scriptrt.MakeStarType("This struct represents container image configuration.", &ImageConfig{}),
		scriptrt.MakeStarType("This struct represents the results report from an operation.", &ResultsReport{}),
		scriptrt.MakeStarType("This struct represents the test output from a test tool.", &TestOutput{}),
		scriptrt.MakeStarType("This string represents the type of test output.", TestOutputType("")),
		scriptrt.MakeStarType("This struct represents acceptance test results.", &Results{}),
		scriptrt.MakeStarType("This struct represents the outcome of non-test operations.", &OperationResult{}),
		scriptrt.MakeStarType("This struct represents a noderegistry node.", &noderegistry.DatacenterNode{}), // Required as some tests do not instantiate all 'required' modules, like the noderegistry
		scriptrt.MakeStarType("This string represents a Slurm node ID.", SlurmNodeID("")),
		scriptrt.MakeStarType("This string represents a cluster ID.", ClusterID("")),
		scriptrt.MakeStarType("This string represents a node hostname.", NodeHostname("")),
		scriptrt.MakeStarType("This string represents a node ID.", NodeID("")),
		scriptrt.MakeStarType("This string represents a test ID.", TestID("")),
		// Power state and boot verification result types
		scriptrt.MakeStarType("This struct represents the result of a power state query.", &GetPowerStateResult{}),
		scriptrt.MakeStarType("This struct represents the result of setting power state.", &SetPowerStateResult{}),
		scriptrt.MakeStarType("This struct represents the result of a POST code query.", &GetPostCodeResult{}),
		scriptrt.MakeStarType("This struct represents the result of verifying BMC is offline.", &VerifyBmcOfflineResult{}),
		scriptrt.MakeStarType("This struct represents the result of verifying BMC is online.", &VerifyBmcOnlineResult{}),
		scriptrt.MakeStarType("This struct represents the result of a graceful shutdown attempt.", &GracefulShutdownResult{}),
		scriptrt.MakeStarType("This struct represents the result of waiting for boot.", &WaitBootResult{}),
		scriptrt.MakeStarType("This struct represents the result of ensuring boot completes.", &EnsureBootResult{}),
		scriptrt.MakeStarType("This struct represents the comprehensive result of an enhanced power cycle.", &EnhancedPowerCycleResult{}),
	}
}

//workflowcheck:ignore ToStarDict is not a workflow function
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"bmc_reset": scriptrt.MakeStarFn(
			"Reset BMC on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node whose BMC to reset."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The operation result."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*OperationResult, error) {
				_, err := m.bmcResetImpl(ctx, m, &BmcResetArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})

				operationResult := &OperationResult{
					Success: err == nil,
					Message: "",
				}

				if err != nil {
					operationResult.Message = err.Error()
				}

				return operationResult, nil
			},
		),
		"cluster_config": scriptrt.MakeStarFn(
			"Construct a cluster configuration.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "The cluster ID."},
				{Name: "artifactory_user", Doc: "The legacy Artifactory user.", Optional: true, Default: ""},
				{Name: "new_artifactory_user", Doc: "The current Artifactory user.", Optional: true, Default: ""},
				{Name: "bmc_redfish_user", Doc: "The BMC Redfish user.", Optional: true, Default: ""},
				{Name: "bmc_network", Doc: "The BMC network.", Optional: true, Default: ""},
				{Name: "bmc_route", Doc: "The BMC route.", Optional: true, Default: ""},
				{Name: "hardware_model", Doc: "The hardware model.", Optional: true, Default: ""},
				{Name: "datacenter", Doc: "The datacenter name.", Optional: true, Default: ""},
				{Name: "dcgm_eud_restrictions", Doc: "DCGM EUD test restrictions for cloud/virtualized environments (e.g., 'run_tests=compute,high_vf,memory,misc').", Optional: true, Default: ""},
				{Name: "mellanox_visible_devices", Doc: "The Mellanox visible devices.", Optional: true, Default: ""},
				{Name: "wfrun_artifact_name", Doc: "The WFRUN artifact name.", Optional: true, Default: ""},
				{Name: "wfrun_artifact_version", Doc: "The WFRUN artifact version.", Optional: true, Default: ""},
				{Name: "wfrun_output_path", Doc: "The WFRUN output path.", Optional: true, Default: ""},
				{Name: "wfrun_image_download_timeout", Doc: "The WFRUN image download timeout.", Optional: true, Default: ""},
				{Name: "feature_flags", Doc: "The feature flags.", Optional: true, Default: []string{}},
				{Name: "provider_log_url", Doc: "The provider log URL.", Optional: true, Default: ""},
				{Name: "log_output_base_path", Doc: "The log output base path.", Optional: true, Default: ""},
				{Name: "safe_host_slurm_reservations", Doc: "The safe host Slurm reservations.", Optional: true, Default: []string{}},
				{Name: "safe_host_slurm_states", Doc: "The safe host Slurm states.", Optional: true, Default: []string{}},
				{Name: "safe_host_slurm_partitions", Doc: "The safe host Slurm partitions.", Optional: true, Default: []string{}},
				{Name: "dca_host_slurm_reservations", Doc: "The DCA host Slurm reservations.", Optional: true, Default: []string{}},
				{Name: "control_hostnames", Doc: "The control hostnames.", Optional: true, Default: []NodeHostname{}},
				{Name: "nvssvt_profile", Doc: "The NVSSVT profile to use.", Optional: true, Default: ""},
				{Name: "nvssvt_tests", Doc: "List of NVSSVT tests to run (e.g., ['nccl', 'fma']). If empty, runs all tests.", Optional: true, Default: []string{}},
				{Name: "ist_tar", Doc: "The IST tarball name.", Optional: true, Default: ""},
				{Name: "fieldiag_src", Doc: "The source path for field diagnostics.", Optional: true, Default: ""},
				{Name: "gpus_per_node", Doc: "The number of GPUs per node.", Optional: true, Default: "0"},

				// Sleep duration configurations
				{Name: "bmc_recovery_wait", Doc: "Time to wait after BMC reset for devices to come online (e.g., '10m').", Optional: true, Default: ""},
				{Name: "bmc_operation_wait", Doc: "Time to wait between BMC operations like power off/on (e.g., '5m').", Optional: true, Default: ""},
				{Name: "gpu_driver_unload_wait", Doc: "Time to wait between GPU driver unload attempts (e.g., '100ms').", Optional: true, Default: ""},
				{Name: "reboot_poll_interval", Doc: "Time to wait between reboot polling attempts (e.g., '1m').", Optional: true, Default: ""},
				{Name: "reboot_poll_count", Doc: "Number of polling attempts before timing out (default: 60).", Optional: true, Default: 0},
				{Name: "eud_cleanup_wait", Doc: "Time to wait after EUD cleanup and GPU stabilization (default: '120s').", Optional: true, Default: ""},

				// Image configurations
				{Name: "health_image", Doc: "The health image.", Optional: true, Default: (*ImageConfig)(nil)},
				{Name: "screen_test_image", Doc: "The screen test image.", Optional: true, Default: (*ImageConfig)(nil)},
				{Name: "dcgm_image", Doc: "The DCGM validation image.", Optional: true, Default: (*ImageConfig)(nil)},

				// SNST test-specific images
				{Name: "snst_nccl_loopback_image", Doc: "The SNST NCCL loopback test image (overrides screen_test_image).", Optional: true, Default: (*ImageConfig)(nil)},
				{Name: "snst_nccl_image", Doc: "The SNST NCCL test image (overrides screen_test_image).", Optional: true, Default: (*ImageConfig)(nil)},
				{Name: "snst_nemotron_image", Doc: "The SNST Nemotron test image (overrides screen_test_image).", Optional: true, Default: (*ImageConfig)(nil)},

				// SNST migration: Configuration file for SNST tests
				{Name: "snst_config_file", Doc: "The SNST configuration file.", Optional: true, Default: ""},

				// DCGM validation configuration
				{Name: "dcgm_run_level", Doc: "The DCGM validation run level (default: 4).", Optional: true, Default: 4},

				// Wfrun retry configuration
				{Name: "wfrun_retry_max_attempts", Doc: "Maximum retry attempts for infra errors (default: 3).", Optional: true, Default: 0},
				{Name: "wfrun_retry_initial_delay", Doc: "Initial delay between retries e.g. '15m', '30s' (default: '15m').", Optional: true, Default: ""},
				{Name: "wfrun_retry_backoff_factor", Doc: "Backoff multiplier for exponential delay (default: 2.0).", Optional: true, Default: 0.0},

				// Hobbits-based SNST tests (run on scontrol node when a hobbits SNST feature flag is in feature_flags)
				{Name: "scontrol_node_id", Doc: "Datacenter node ID of the scontrol node for hobbits-based SNST tests (required when a hobbits SNST feature flag is in feature_flags).", Optional: true, Default: ""},
				{Name: "sdl_test_duration_seconds", Doc: "SDL test duration in seconds (default: 900).", Optional: true, Default: 900},
				{Name: "hobbits_path", Doc: "Path to hobbits repo on scontrol node (required when a hobbits SNST feature flag is in feature_flags).", Optional: true, Default: ""},
				{Name: "snst_slurm_reservation", Doc: "Slurm reservation for hobbits SNST tests (passed as --slurm-reservation).", Optional: true, Default: ""},
				{Name: "healthcheck_script_path", Doc: "Path to healthcheck.py on the node; empty uses the configured module default.", Optional: true, Default: ""},
				{Name: "hobbits_slurm_account", Doc: "Slurm account for hobbits SNST tests (passed as --slurm-account when set).", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "cluster_config", Doc: "The cluster configuration."},
			},
			func(
				thread *starlark.Thread,
				clusterID string,
				artifactoryUser string,
				newArtifactoryUser string,
				bmcRedfishUser string,
				bmcNetwork string,
				bmcRoute string,
				hardwareModel string,
				datacenter string,
				dcgmEUDRestrictions string,
				mellanoxVisibleDevices string,
				wfrunArtifactName string,
				wfrunArtifactVersion string,
				wfrunOutputPath string,
				wfrunImageDownloadTimeout string,
				featureFlags []string,
				providerLogURL string,
				logOutputBasePath string,
				safeHostSlurmReservations []string,
				safeHostSlurmStates []string,
				safeHostSlurmPartitions []string,
				dcaHostSlurmReservations []string,
				controlHostnames []NodeHostname,
				nvssvtProfile string,
				nvssvtTests []string,
				istTar string,
				fieldiagSrc string,
				gpusPerNode string,
				bmcRecoveryWait string,
				bmcOperationWait string,
				gpuDriverUnloadWait string,
				rebootPollInterval string,
				rebootPollCount int,
				eudCleanupWait string,
				healthImage *ImageConfig,
				screenTestImage *ImageConfig,
				dcgmImage *ImageConfig,
				snstNcclLoopbackImage *ImageConfig,
				snstNcclImage *ImageConfig,
				snstNemotronImage *ImageConfig,
				snstConfigFile string,
				dcgmRunLevel int,
				wfrunRetryMaxAttempts int,
				wfrunRetryInitialDelay string,
				wfrunRetryBackoffFactor float64,
				scontrolNodeID string,
				sdlTestDurationSeconds int,
				hobbitsPath string,
				snstSlurmReservation string,
				healthCheckScriptPath string,
				hobbitsSlurmAccount string,
			) (*ClusterConfig, error) {
				return &ClusterConfig{
					ClusterID:                 clusterID,
					ArtifactoryUser:           artifactoryUser,
					NewArtifactoryUser:        newArtifactoryUser,
					BmcRedfishUser:            bmcRedfishUser,
					BmcNetwork:                bmcNetwork,
					BmcRoute:                  bmcRoute,
					HardwareModel:             hardwareModel,
					Datacenter:                datacenter,
					DCGMEUDRestrictions:       dcgmEUDRestrictions,
					MellanoxVisibleDevices:    mellanoxVisibleDevices,
					WfrunArtifactName:         wfrunArtifactName,
					WfrunArtifactVersion:      wfrunArtifactVersion,
					WfrunOutputPath:           wfrunOutputPath,
					WfrunImageDownloadTimeout: wfrunImageDownloadTimeout,
					FeatureFlags:              featureFlags,
					ProviderLogURL:            providerLogURL,
					LogOutputBasePath:         logOutputBasePath,
					SafeHostSlurmReservations: safeHostSlurmReservations,
					SafeHostSlurmStates:       safeHostSlurmStates,
					SafeHostSlurmPartitions:   safeHostSlurmPartitions,
					DcaHostSlurmReservations:  dcaHostSlurmReservations,
					ControlHostnames:          controlHostnames,
					NvssvtProfile:             nvssvtProfile,
					NvssvtTests:               nvssvtTests,
					IstTar:                    istTar,
					FieldiagSrc:               fieldiagSrc,
					BmcRecoveryWait:           bmcRecoveryWait,
					BmcOperationWait:          bmcOperationWait,
					GpuDriverUnloadWait:       gpuDriverUnloadWait,
					RebootPollInterval:        rebootPollInterval,
					RebootPollCount:           rebootPollCount,
					EudCleanupWait:            eudCleanupWait,
					HealthImage:               healthImage,
					ScreenTestImage:           screenTestImage,
					DcgmImage:                 dcgmImage,
					SnstNcclLoopbackImage:     snstNcclLoopbackImage,
					SnstNcclImage:             snstNcclImage,
					SnstNemotronImage:         snstNemotronImage,
					GPUsPerNode:               gpusPerNode,
					SnstConfigFile:            snstConfigFile,
					DCGMRunLevel:              dcgmRunLevel,
					WfrunRetryMaxAttempts:     wfrunRetryMaxAttempts,
					WfrunRetryInitialDelay:    wfrunRetryInitialDelay,
					WfrunRetryBackoffFactor:   wfrunRetryBackoffFactor,
					ScontrolNodeID:            scontrolNodeID,
					SdlTestDurationSeconds:    sdlTestDurationSeconds,
					HobbitsPath:               hobbitsPath,
					SnstSlurmReservation:      snstSlurmReservation,
					HealthCheckScriptPath:     healthCheckScriptPath,
					HobbitsSlurmAccount:       hobbitsSlurmAccount,
				}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"collect_node_diagnostics": scriptrt.MakeStarFn(
			"Collect diagnostic logs from a node, written to return nodes to OCI.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "Dictionary of cluster configuration values including feature_flags."},
				{Name: "node_hostname", Doc: "The hostname of the node to collect diagnostics from."},
			},
			[]scriptrt.Return{
				{Name: "storage_prefix", Doc: "A prefix for the object store path to which the results were written"},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeHostname string) (string, error) {
				result, err := m.collectNodeDiagnosticsImpl(ctx, m, &NodeDiagnosticsArgs{
					Config:       clusterConfig,
					NodeHostname: nodeHostname,
				})
				if err != nil {
					return "", err
				}
				return result.StoragePrefix, err
			},
		),
		"health_check": scriptrt.MakeStarFn(
			"Run health check on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to health check."},
				{Name: "direct_ssh", Doc: "Deprecated: Whether to use the direct ssh connection to run the health check. Healthcheck always runs via SSH.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "results", Doc: "The health check results report."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, directSSH bool) (*ResultsReport, error) {
				healthCheck, err := m.healthCheckImpl(ctx, m, &HealthCheckArgs{
					config:    clusterConfig,
					nodeID:    nodeID,
					directSSH: directSSH,
				})
				if err != nil {
					return nil, err
				}
				return healthCheck.Results, nil
			},
		),
		"image_config": scriptrt.MakeStarFn(
			"Construct an image configuration.",
			[]scriptrt.Param{
				{Name: "host", Doc: "The container registry host."},
				{Name: "org", Doc: "The organization in the container registry."},
				{Name: "team", Doc: "The team in the container registry."},
				{Name: "name", Doc: "The name of the container image."},
				{Name: "tag", Doc: "The tag of the container image."},
			},
			[]scriptrt.Return{
				{Name: "image_config", Doc: "The image configuration."},
			},
			func(
				thread *starlark.Thread,
				host string,
				org string,
				team string,
				name string,
				tag string,
			) (*ImageConfig, error) {
				if host == "" {
					return nil, fmt.Errorf("host is required")
				}
				if org == "" {
					return nil, fmt.Errorf("org is required")
				}
				if team == "" {
					return nil, fmt.Errorf("team is required")
				}
				if name == "" {
					return nil, fmt.Errorf("name is required")
				}
				if tag == "" {
					return nil, fmt.Errorf("tag is required")
				}
				return &ImageConfig{
					Host: host,
					Org:  org,
					Team: team,
					Name: name,
					Tag:  tag,
				}, nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"make_test_output": scriptrt.MakeStarFn(
			"Create a test output for testing purposes. This is a helper function for creating fake test outputs.",
			[]scriptrt.Param{
				{Name: "result_type", Doc: "The type of test output (e.g., 'health_check')."},
				{Name: "result_json", Doc: "The result data as a JSON string."},
			},
			[]scriptrt.Return{
				{Name: "test_output", Doc: "The created test output."},
			},
			func(thread *starlark.Thread, resultType string, resultJSON string) (*TestOutput, error) {
				return &TestOutput{
					ResultType: TestOutputType(resultType),
					Result:     json.RawMessage(resultJSON),
				}, nil
			},
		),
		"mnst_iperf": scriptrt.MakeStarFn(
			"Multi-node screen test for N/S IP network throughput via iperf",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "hosts", Doc: "List of DatacenterNodes participating in the test."},

				// MakeStarFn can't handle blank strings as default values, and default values are required when optional is set.
				{Name: "orchestrator_hostname", Doc: "The hostname of the orchestrator node.", Optional: true, Default: defaultPlaceholder},
				{Name: "orchestrator_image", Doc: "The image URI containing multiperf.", Optional: true, Default: defaultPlaceholder},
				{Name: "iperf_image", Doc: "The image URI containing an iperf binary.", Optional: true, Default: defaultPlaceholder},

				{Name: "tests", Doc: "The tests to run.", Optional: true, Default: defaultPlaceholder},
				{Name: "wfrun_timeout", Doc: "Timeout for Wfrun.", Optional: true, Default: defaultPlaceholder},
			},
			[]scriptrt.Return{
				{Name: "results", Doc: "The results of the test."},
			},
			func(ctx workflow.Context,
				cluster_config *ClusterConfig,
				hosts []*noderegistry.DatacenterNode,
				orchestrator_hostname string,
				orchestrator_image string,
				iperf_image string,
				tests string,
				wfrun_timeout string,
			) (*Results, error) {
				ctx, testID := withTestID(ctx, "screen_tests_multinode_network_ns_iperf")
				result, err := m.mnstIperfTestImpl(
					ctx,
					m,
					&MNSTIperfArgs{
						ClusterConfig: cluster_config,
						Hosts:         hosts,
					},
					&MNSTIperfConfig{
						OrchestratorNode:  orchestrator_hostname,
						OrchestratorImage: orchestrator_image,
						IperfImage:        iperf_image,
						Tests:             tests,
						WfrunTimeout:      wfrun_timeout,
					},
				)
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Result == "success",
					TestID:  testID,
				}, nil
			},
		),
		"mnst_nvlink": scriptrt.MakeStarFn(
			"Multi-node network test for NVLink connectivity via nccl-tests.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "hosts", Doc: "List of DatacenterNodes participating in the test."},

				// MakeStarFn can't handle blank strings as default values, and default values are required when optional is set.
				{Name: "orchestrator_hostname", Doc: "The hostname of the orchestrator node.", Optional: true, Default: defaultPlaceholder},
				{Name: "orchestrator_image", Doc: "The image URI containing multiperf.", Optional: true, Default: defaultPlaceholder},
				{Name: "pytorch_image", Doc: "The image URI containing an iperf binary.", Optional: true, Default: defaultPlaceholder},

				{Name: "nccl_tests", Doc: "The NCCL tests to run.", Optional: true, Default: defaultPlaceholder},
				{Name: "nccl_tests_args", Doc: "Arguments for the NCCL tests.", Optional: true, Default: defaultPlaceholder},
				{Name: "constraints", Doc: "Constraints for the tests.", Optional: true, Default: defaultPlaceholder},
				{Name: "slurm_reservation", Doc: "Slurm reservation to run the tests within.", Optional: true, Default: defaultPlaceholder},
				{Name: "slurm_timeout", Doc: "Timeout for Slurm.", Optional: true, Default: defaultPlaceholder},
				{Name: "wfrun_timeout", Doc: "Timeout for Wfrun.", Optional: true, Default: defaultPlaceholder},
			},
			[]scriptrt.Return{
				{Name: "results", Doc: "The results of the test."},
			},
			func(ctx workflow.Context,
				cluster_config *ClusterConfig,
				hosts []*noderegistry.DatacenterNode,
				orchestrator_hostname string,
				orchestrator_image string,
				pytorch_image string,
				nccl_tests string,
				nccl_tests_args string,
				constraints string,
				slurm_reservation string,
				slurm_timeout string,
				wfrun_timeout string,
			) (*Results, error) {
				ctx, testID := withTestID(ctx, "screen_tests_multinode_network_nvl")
				result, err := m.mnstNVLinkTestImpl(
					ctx,
					m,
					&MNSTNVLinkArgs{
						ClusterConfig: cluster_config,
						Hosts:         hosts,
					},
					&MNSTNVLinkConfig{
						OrchestratorNode:  orchestrator_hostname,
						OrchestratorImage: orchestrator_image,
						PytorchImage:      pytorch_image,
						NCCLTests:         nccl_tests,
						NCCLTestsArgs:     nccl_tests_args,
						Constraints:       constraints,
						SlurmReservation:  slurm_reservation,
						SlurmTimeout:      slurm_timeout,
						WfrunTimeout:      wfrun_timeout,
					},
				)
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Result == "success",
					TestID:  testID,
				}, nil
			},
		),
		"mnst_megatron": scriptrt.MakeStarFn(
			"Generic wrapper around arbitrary megatron-lm pretrain_gpt.py tests.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "hosts", Doc: "List of DatacenterNodes participating in the test."},

				// MakeStarFn can't handle blank strings as default values, and default values are required when optional is set.
				{Name: "orchestrator_hostname", Doc: "The hostname of the orchestrator node.", Optional: true, Default: defaultPlaceholder},
				{Name: "orchestrator_image", Doc: "The image URI containing multimegatron.", Optional: true, Default: defaultPlaceholder},
				{Name: "pytorch_image", Doc: "The image URI containing the necessary CUDA drivers to run megatron-lm.", Optional: true, Default: defaultPlaceholder},

				{Name: "megatron_args", Doc: "Arguments to pass to `pretrain_gpt.py`.", Optional: true, Default: defaultPlaceholder},
				{Name: "pretrain_gpt", Doc: "Path to pretrain_gpt.py, inclusive, from megatron-lm within a shared filesystem accessible to all nodes.", Optional: true, Default: defaultPlaceholder},
				{Name: "throughput", Doc: "Average TFLOP/s that must be reached by each GPU to be considered passing. This is checked for every evaluation interval.", Optional: true, Default: defaultPlaceholder},
				{Name: "slurm_reservation", Doc: "Slurm reservation to run the tests within.", Optional: true, Default: defaultPlaceholder},
				{Name: "slurm_timeout", Doc: "Timeout for Slurm.", Optional: true, Default: defaultPlaceholder},
				{Name: "wfrun_timeout", Doc: "Timeout for Wfrun.", Optional: true, Default: defaultPlaceholder},
			},
			[]scriptrt.Return{
				{Name: "results", Doc: "The results of the test."},
			},
			func(ctx workflow.Context,
				cluster_config *ClusterConfig,
				hosts []*noderegistry.DatacenterNode,
				orchestrator_hostname string,
				orchestrator_image string,
				pytorch_image string,
				megatron_args string,
				pretrain_gpt string,
				throughput string,
				slurm_reservation string,
				slurm_timeout string,
				wfrun_timeout string,
			) (*Results, error) {
				ctx, testID := withTestID(ctx, "screen_tests_multinode_megatron")
				result, err := m.mnstMegatronTestImpl(
					ctx,
					m,
					&MNSTMegatronArgs{
						ClusterConfig: cluster_config,
						Hosts:         hosts,
					},
					&MNSTMegatronConfig{
						OrchestratorNode:  orchestrator_hostname,
						OrchestratorImage: orchestrator_image,
						PytorchImage:      pytorch_image,
						MegatronArgs:      megatron_args,
						PretrainGPT:       pretrain_gpt,
						Throughput:        throughput,
						SlurmReservation:  slurm_reservation,
						SlurmTimeout:      slurm_timeout,
						WfrunTimeout:      wfrun_timeout,
					},
				)
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Result == "success",
					TestID:  testID,
				}, nil
			},
		),
		"power_cycle_node": scriptrt.MakeStarFn(
			"Power cycle a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to power cycle."},
				{Name: "fail_on_error", Doc: "Whether to treat underlying errors as fatal (default true). When false, returns Success=false and message.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "operation_result", Doc: "Whether the node was successfully power cycled."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failOnError bool) (*OperationResult, error) {
				result, err := m.powerCycleNodeImpl(ctx, m, &PowerCycleNodeArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					if failOnError {
						return nil, err
					}
					// Non-fatal error: surface outcome to Starlark without failing the workflow. Callers decide next steps.
					return &OperationResult{Success: false, Message: err.Error()}, nil
				}
				return &OperationResult{
					Success: result.Success,
					Message: "",
				}, nil
			},
		),
		"power_reset_node": scriptrt.MakeStarFn(
			"Power reset a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to power reset."},
				{Name: "fail_on_error", Doc: "Whether to treat underlying errors as fatal (default true). When false, returns Success=false and message.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "operation_result", Doc: "Whether the node was successfully power reset."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failOnError bool) (*OperationResult, error) {
				result, err := m.powerResetNodeImpl(ctx, m, &PowerResetNodeArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					if failOnError {
						return nil, err
					}
					// Non-fatal error: surface outcome to Starlark without failing the workflow. Callers decide next steps.
					return &OperationResult{Success: false, Message: err.Error()}, nil
				}
				return &OperationResult{
					Success: result.Success,
					Message: "",
				}, nil
			},
		),
		"gpu_reset": scriptrt.MakeStarFn(
			"Reset GPUs on a node after safely quiescing GPU services. Example: result = runbooks.gpu_reset(config, node_id, fail_on_error=False, additional_services=['provider-collector']).",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node whose GPUs to reset."},
				{Name: "fail_on_error", Doc: "Whether to treat underlying errors as fatal (default true). When false, returns success=false with message and category.", Optional: true, Default: true},
				{Name: "additional_services", Doc: "Provider-specific services to quiesce in addition to the default GPU services.", Optional: true, Default: []string{}},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result of the GPU reset operation."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failOnError bool, additionalServices []string) (*OperationResult, error) {
				_, err := m.gpuResetImpl(ctx, m, &GPUResetArgs{
					config:             clusterConfig,
					nodeID:             nodeID,
					additionalServices: additionalServices,
				})
				if err != nil {
					if failOnError {
						return nil, err
					}
					category := string(GPUResetFailureUnknown)
					var resetErr *GPUResetError
					if errors.As(err, &resetErr) {
						category = string(resetErr.Category)
					}
					workflow.GetLogger(ctx).Warn("GPU reset failed without failing the workflow",
						"node_id", nodeID,
						"category", category,
						"error", err,
					)
					// Non-fatal error: surface outcome to Starlark so callers can record it and run an explicit fallback.
					return &OperationResult{Success: false, Message: err.Error(), Category: category}, nil
				}
				return &OperationResult{
					Success: true,
					Message: "",
				}, nil
			},
		),
		"single_node_validation": scriptrt.MakeStarFn(
			"Run validation tests on a single node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to validate."},
				{Name: "fail_fast", Doc: "Whether to fail on the first failure.", Optional: true, Default: true},
				{Name: "perform_snst", Doc: "Whether to run SNST tests (when feature flag enabled).", Optional: true, Default: true},
				{Name: "publish_eud_results", Doc: "Require a durable direct-SSH EUD report for artifact-based reporting. Allows at most one eud feature per invocation. Requires objectstore; publication failures return an infrastructure error even when fail_fast is false. Legacy wfrun execution is unchanged.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Single node validation results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failFast bool, performSnst bool, publishEUDResults bool) (*Results, error) {
				ctx, testID := withTestID(ctx, "single_node_validation")
				result, err := m.singleNodeValidationImpl(ctx, m, &SingleNodeValidationArgs{
					config:            clusterConfig,
					nodeID:            nodeID,
					failFast:          failFast,
					performSnst:       performSnst,
					publishEUDResults: publishEUDResults,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success:     result.Healthy,
					TestOutputs: result.TestOutputs,
					TestID:      testID,
				}, nil
			},
		),
		"test_suite_field_diags": scriptrt.MakeStarFn(
			"Run field diagnostics on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to run diagnostics on."},
				{Name: "fail_fast", Doc: "Whether to fail on the first failure.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "healthy", Doc: "Whether the node is healthy."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failFast bool) (*TestSuiteFieldDiagsStarlarkResult, error) {
				ctx, testID := withTestID(ctx, "test_suite_field_diags")
				result, err := m.testSuiteFieldDiagsImpl(ctx, m, &TestSuiteFieldDiagsArgs{
					config:   clusterConfig,
					nodeID:   nodeID,
					failFast: failFast,
				})
				if err != nil {
					return nil, err
				}
				return &TestSuiteFieldDiagsStarlarkResult{
					Healthy: result.Healthy,
					TestID:  testID,
				}, nil
			},
		),
		"test_suite_health_validation": scriptrt.MakeStarFn(
			"Validate health of test suite for a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to validate."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) error {
				_, err := m.testSuiteHealthValidationImpl(ctx, m, &TestSuiteHealthValidationArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				return err
			},
		),
		"test_suite_gb200": scriptrt.MakeStarFn(
			"Run the GB200 test suite on a node. Deprecated: Use test_suite_nccl_eud instead for consistent return type.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to run the GB200 test suite on."},
				{Name: "fail_fast", Doc: "Whether to fail on the first failure. To do a screen test, set this to false.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "healthy", Doc: "Whether the node is healthy."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failFast bool) (*TestSuiteGb200Result, error) {
				result, err := m.testSuiteGb200Impl(ctx, m, &TestSuiteGb200Args{
					config:   clusterConfig,
					nodeID:   nodeID,
					failFast: failFast,
				})
				if err != nil {
					return nil, err
				}
				return &TestSuiteGb200Result{
					Healthy:     result.Healthy,
					TestOutputs: result.TestOutputs,
				}, nil
			},
		),
		"test_suite_nccl_eud": scriptrt.MakeStarFn(
			"Run the GB200 test suite on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to run the GB200 test suite on."},
				{Name: "fail_fast", Doc: "Whether to fail on the first failure. To do a screen test, set this to false.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Single node validation results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failFast bool) (*Results, error) {
				ctx, testID := withTestID(ctx, "test_suite_nccl_eud")
				result, err := m.testSuiteGb200Impl(ctx, m, &TestSuiteGb200Args{
					config:   clusterConfig,
					nodeID:   nodeID,
					failFast: failFast,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success:     result.Healthy,
					TestOutputs: result.TestOutputs,
					TestID:      testID,
				}, nil
			},
		),
		"dcgm_validation": scriptrt.MakeStarFn(
			"Run DCGM validation on a node. Calls dcgmi diag directly without any wrapper test suites.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration. Replayed legacy workflows require dcgm_image."},
				{Name: "node_id", Doc: "The ID of the node to validate."},
				{Name: "run_level", Doc: "DCGM diagnostic run level (1=quick, 2=medium, 3=extended, 4=full). Defaults to cluster config value or 4.", Optional: true, Default: 0},
			},
			[]scriptrt.Return{
				{Name: "results", Doc: "The DCGM validation results report."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, runLevel int) (*ResultsReport, error) {
				if runLevel <= 0 {
					runLevel = clusterConfig.GetDCGMRunLevel()
				}
				dcgmResult, err := m.dcgmValidationImpl(ctx, m, &DcgmValidationArgs{
					config:     clusterConfig,
					nodeID:     nodeID,
					screenTest: false,
					runLevel:   runLevel,
				})
				if err != nil {
					return nil, err
				}
				r := dcgmResult.Results
				return &ResultsReport{
					Result:    r.Result,
					Category:  r.Category,
					Message:   r.Message,
					ExitCode:  r.ExitCode,
					Retryable: r.Retryable,
				}, nil
			},
		),
		"triage_attempt_healthcheck": scriptrt.MakeStarFn(
			"Attempt to run a healthcheck for triage on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to run healthcheck on."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_attempt_healthcheck")
				result, err := m.triageAttemptHealthcheckImpl(ctx, m, &TriageAttemptHealthcheckArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success:     result.Success,
					TestOutputs: result.TestOutputs,
					TestID:      testID,
				}, nil
			},
		),
		"triage_attempt_power_cycle": scriptrt.MakeStarFn(
			"Attempt to power cycle a node as part of triage.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to power cycle."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_attempt_power_cycle")
				result, err := m.triageAttemptPowerCycleImpl(ctx, m, &TriageAttemptPowerCycleArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Success,
					TestID:  testID,
				}, nil
			},
		),
		"triage_bmc_reset": scriptrt.MakeStarFn(
			"Reset the BMC of a node as part of triage.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node whose BMC to reset."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_bmc_reset")
				result, err := m.triageBmcResetImpl(ctx, m, &TriageBmcResetArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Success,
					TestID:  testID,
				}, nil
			},
		),
		"triage_default": scriptrt.MakeStarFn(
			"Run default triage operations on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to run default triage on."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_default")
				result, err := m.triageDefaultImpl(ctx, m, &TriageDefaultArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Success,
					TestID:  testID,
				}, nil
			},
		),
		"triage_gpu_temp_history": scriptrt.MakeStarFn(
			"Check GPU temperature history on a node as part of triage.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to check GPU temperature history on."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_gpu_temp_history")
				result, err := m.triageGpuTempHistoryImpl(ctx, m, &TriageGpuTempHistoryArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Success,
					TestID:  testID,
				}, nil
			},
		),
		"triage_ib_interface": scriptrt.MakeStarFn(
			"Run IB interface triage on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to run IB interface triage on."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_ib_interface")
				result, err := m.triageIbInterfaceImpl(ctx, m, &TriageIbInterfaceArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Success,
					TestID:  testID,
				}, nil
			},
		),
		"triage_kill_task": scriptrt.MakeStarFn(
			"Check whether a node drained with 'Kill task failed' is safe to return, without changing it.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to run kill task triage on."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results. Success means the node has no stuck processes, no GPU holders, enough disk space and a passing health check."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_kill_task")
				result, err := m.triageKillTaskImpl(ctx, m, &TriageKillTaskArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Healthy,
					TestID:  testID,
				}, nil
			},
		),
		"triage_mlx_fw_reset": scriptrt.MakeStarFn(
			"Reset Mellanox firmware on a node as part of triage.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to reset MLX firmware on."},
			},
			[]scriptrt.Return{
				{Name: "test_results", Doc: "Triage results."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*Results, error) {
				ctx, testID := withTestID(ctx, "triage_mlx_fw_reset")
				result, err := m.triageMlxFwResetImpl(ctx, m, &TriageMlxFwResetArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					return nil, err
				}
				return &Results{
					Success: result.Success,
					TestID:  testID,
				}, nil
			},
		),
		"validate_host_present": scriptrt.MakeStarFn(
			"Validate that a host is present.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to validate."},
				{Name: "fail_on_error", Doc: "Whether to fail on error.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result of the validation."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, failOnError bool) (*OperationResult, error) {
				_, err := m.validateHostPresentImpl(ctx, m, &validateHostPresentArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
				if err != nil {
					if failOnError {
						return nil, err
					}
					return &OperationResult{
						Success: false,
					}, nil
				}
				return &OperationResult{
					Success: true,
				}, nil
			},
		),
		"get_power_state": scriptrt.MakeStarFn(
			"Get the current chassis power state of a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to query."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The power state result containing the current state (On/Off)."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*GetPowerStateResult, error) {
				return m.getPowerStateImpl(ctx, m, &GetPowerStateArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
			},
		),
		"set_power_state": scriptrt.MakeStarFn(
			"Set the chassis power state of a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to control."},
				{Name: "state", Doc: "The desired power state: On, Off, ForceOff, GracefulShutdown, or ForceRestart."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result indicating if the state was set."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, state string) (*SetPowerStateResult, error) {
				return m.setPowerStateImpl(ctx, m, &SetPowerStateArgs{
					config: clusterConfig,
					nodeID: nodeID,
					State:  state,
				})
			},
		),
		"get_post_code": scriptrt.MakeStarFn(
			"Get the current BIOS POST code of a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to query."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The POST code result. Code 'e3' indicates OS is loading."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*GetPostCodeResult, error) {
				return m.getPostCodeImpl(ctx, m, &GetPostCodeArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
			},
		),
		"verify_bmc_offline": scriptrt.MakeStarFn(
			"Verify that a node's BMC is offline (not responding).",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to check."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result indicating if BMC is offline."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*VerifyBmcOfflineResult, error) {
				return m.verifyBmcOfflineImpl(ctx, m, &VerifyBmcOfflineArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
			},
		),
		"verify_bmc_online": scriptrt.MakeStarFn(
			"Verify that a node's BMC is online (responding).",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to check."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result indicating if BMC is online."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*VerifyBmcOnlineResult, error) {
				return m.verifyBmcOnlineImpl(ctx, m, &VerifyBmcOnlineArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
			},
		),
		"graceful_shutdown": scriptrt.MakeStarFn(
			"Attempt a graceful OS-level shutdown on a node.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to shut down."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result indicating if shutdown was initiated."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*GracefulShutdownResult, error) {
				return m.gracefulShutdownImpl(ctx, m, &GracefulShutdownArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
			},
		),
		"wait_boot": scriptrt.MakeStarFn(
			"Wait for a node to boot by monitoring POST codes.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to monitor."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result containing boot status and POST code."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*WaitBootResult, error) {
				return m.waitBootImpl(ctx, m, &WaitBootArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
			},
		),
		"ensure_boot": scriptrt.MakeStarFn(
			"Ensure a node boots successfully, retrying with ForceRestart if stuck.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to boot."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result containing boot status and attempt count."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID) (*EnsureBootResult, error) {
				return m.ensureBootImpl(ctx, m, &EnsureBootArgs{
					config: clusterConfig,
					nodeID: nodeID,
				})
			},
		),
		"enhanced_power_cycle": scriptrt.MakeStarFn(
			"Perform a complete power cycle with comprehensive status reporting. Returns detailed outcome for agent decision-making.",
			[]scriptrt.Param{
				{Name: "cluster_config", Doc: "The cluster configuration."},
				{Name: "node_id", Doc: "The ID of the node to power cycle."},
				{Name: "wait_for_login", Doc: "Whether to wait for SSH login availability after boot.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Comprehensive result with outcome, failure_reason, and observable state."},
			},
			func(ctx workflow.Context, clusterConfig *ClusterConfig, nodeID NodeID, waitForLogin bool) (*EnhancedPowerCycleResult, error) {
				return m.enhancedPowerCycleImpl(ctx, m, &EnhancedPowerCycleArgs{
					config:       clusterConfig,
					nodeID:       nodeID,
					waitForLogin: waitForLogin,
				})
			},
		),
	}
}

type TestSuiteFieldDiagsStarlarkResult struct {
	Healthy bool
	TestID  TestID
}

func (p *TestSuiteFieldDiagsStarlarkResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"healthy": scriptrt.MakeStarValue("Whether the node is healthy.", p.Healthy),
		"test_id": scriptrt.MakeStarValue("The ID of the test.", p.TestID),
	}
}

func (p *TestSuiteGb200Result) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"healthy":      scriptrt.MakeStarValue("Whether the node is healthy.", p.Healthy),
		"test_outputs": scriptrt.MakeStarValue("The test outputs from the GB200 test suite.", p.TestOutputs),
	}
}
