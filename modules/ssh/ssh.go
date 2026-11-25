// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gravitational/teleport/api/client"
	"github.com/gravitational/teleport/api/client/proxy"
	"github.com/gravitational/teleport/api/types"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/secrets"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/sshexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	connectionRetryWaitDurationMin            = 5 * time.Second
	connectionRetryWaitDurationMax            = 30 * time.Second
	cancellationCleanupStartToCloseTimeout    = 90 * time.Second
	cancellationCleanupScheduleToCloseTimeout = 3 * time.Minute
)

const (
	executeCommandCancellationVersion = "ssh-execute-command-cancellation-v1"
	starlarkBashCancellationVersion   = "ssh-starlark-bash-cancellation-v1"
)

const (
	retryableErrorTypeSSHCommandStillRunning = "SSHCommandStillRunningError"

	nonretryableErrorTypeSSHConnectTimeout  = "SSHConnectTimeoutError"
	nonretryableErrorTypeSSHNodeUnreachable = "SSHNodeUnreachableError"
	nonretryableErrorTypeSSHInvalidConfig   = "SSHInvalidConfigError"
	nonretryableErrorTypeSSHCommandFailed   = "SSHCommandFailedError"
	nonretryableErrorTypeSSHUserTimeout     = "SSHUserTimeoutError"
	nonretryableErrorTypeSSHSFTPUnavailable = "SSHSFTPUnavailableError"
	nonretryableErrorTypeSSHSecretNotFound  = "SSHSecretNotFoundError"
	nonretryableErrorTypeSSHCleanupFailed   = "SSHCancellationCleanupError"
)

// nodeUnreachableSignals are error substrings that indicate the target node's Teleport
// agent is offline or deregistered. These are not transient connection failures -- retrying
// will not help until the node's agent reconnects. Failing fast avoids wasting ~3 minutes
// of retry budget on a host that cannot be reached regardless of retry cadence.
var nodeUnreachableSignals = []string{
	"no tunnel connection found",
	"no node reverse tunnel for",
	"no nodes found matching labels",
	"unable to locate node",
}

const (
	errorCategoryNodeUnreachable = "node_unreachable"
	errorCategoryTimeout         = "timeout"
	errorCategoryAuthFailure     = "auth_failure"
	errorCategoryUnknown         = "unknown"
)

// classifyConnectionError categorizes an SSH connection error for structured logging.
// Categories: "node_unreachable" (Teleport agent offline), "timeout" (deadline/context),
// "auth_failure" (credentials), or "unknown".
func classifyConnectionError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	for _, signal := range nodeUnreachableSignals {
		if strings.Contains(msg, signal) {
			return errorCategoryNodeUnreachable
		}
	}
	if strings.Contains(msg, "timeout") || errors.Is(err, context.DeadlineExceeded) {
		return errorCategoryTimeout
	}
	if strings.Contains(msg, "unable to authenticate") || strings.Contains(msg, "ssh: handshake failed") {
		return errorCategoryAuthFailure
	}
	return errorCategoryUnknown
}

const (
	FeatureFlagSSHUseTeleport         = "ssh_use_teleport"
	FeatureFlagSSHUseTeleportDirect   = "ssh_use_teleport_direct"
	FeatureFlagSSHTunnelUseTeleport   = "ssh_tunnel_use_teleport"
	FeatureFlagSSHTeleportSkipJumpbox = "ssh_teleport_skip_jumpbox"
)

const (
	StarlarkConnectionStrategyNative   = "native"
	StarlarkConnectionStrategyTeleport = "teleport"
)

// sshActivities contains the actual logic for performing SSH operations.
type sshActivities struct {
	config       ModuleConfig
	metrics      *metrics
	nodeRegistry *noderegistry.Module
	featureFlags featureflags.FeatureFlagGetter
}

func (sa *sshActivities) sshUserForClientOptions(clientOptionsName string) string {
	if clientOptionsName == "" {
		clientOptionsName = clientOptionsNameDefault
	}
	if co, ok := sa.config.ClientOptions[clientOptionsName]; ok && co.User != "" {
		return co.User
	}
	return sa.config.User
}

func (sa *sshActivities) targetSSHUser(clientOptionsName string, useTeleport bool) string {
	if !useTeleport && sa.config.Jumpbox != "" && sa.config.JumpboxToWorkerOptions != "" {
		clientOptionsName = sa.config.JumpboxToWorkerOptions
	}
	return sa.sshUserForClientOptions(clientOptionsName)
}

func sshLogFields(ctx context.Context, fields ...any) []any {
	id := identity.FromContext(ctx)
	if !id.Valid() {
		return fields
	}
	fields = append(fields, "actor_type", string(id.Type), "actor_id", id.ActorID)
	if id.SessionID != "" {
		fields = append(fields, "identity_session_id", id.SessionID)
	}
	if id.TenantUUID != "" {
		fields = append(fields, "tenant_uuid", id.TenantUUID)
	}
	if id.TenantID != "" {
		fields = append(fields, "tenant_id", id.TenantID)
	}
	return fields
}

// executeActivityArgs defines arguments for the execute SSH activity.
type executeActivityArgs struct {
	Host              string            `json:"host"` // Hostname or IP address of the SSH server.
	Command           string            `json:"command"`
	Env               map[string]string `json:"env"`
	Stdin             string            `json:"stdin,omitempty"`               // Optional: content for stdin
	ClientOptionsName string            `json:"client_options_name,omitempty"` // Name of the client options to use for the SSH connection.
	UseTeleport       bool              `json:"use_teleport"`                  // Whether to use Teleport for the SSH connection.
	TeleportNodeID    string            `json:"teleport_node_id,omitempty"`    // Cached Teleport node UUID from noderegistry.
}

// executeActivityResult defines results from the execute SSH activity.
type executeActivityResult struct {
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exit_code"`
}

// bashActivityArgs defines arguments for the Bash activity.
type bashActivityArgs struct {
	Host   string            `json:"host"`
	Script string            `json:"script"`
	Env    map[string]string `json:"env"`
	// Timeout here is the "user timeout", which is explicitly passed in by the user.
	// The command, once launched, is cancelled (terminated) upon expiration of user timeout.
	// NOTE: User timeout is NOT the same as activity timeout, connection timeout or heartbeat timeout.
	Timeout time.Duration `json:"timeout"`
	// CancellationGracePeriod is the interval between SIGTERM and SIGKILL.
	// Zero preserves the default grace period for existing callers.
	CancellationGracePeriod time.Duration `json:"cancellation_grace_period,omitempty"`
	// KeepDescendantsAlive controls whether user-spawned processes survive timeout
	// termination. When false (default), `kill -- -PGID` terminates the entire
	// process group: sg, the -c shell, bash -s, the user command, and all
	// descendants. When true, `kill PGID` (as a plain PID) sends SIGTERM only to
	// the session leader (sg). The -c shell and bash -s survive (reparented to
	// init, protected from SIGHUP by nohup), so `echo $? > cmd.exit` still
	// executes and the exit code is preserved. User-spawned background processes
	// also survive.
	KeepDescendantsAlive bool `json:"keep_descendants_alive"`
	// ClientOptionsName is the name of the client options to use for the SSH connection.
	ClientOptionsName string `json:"client_options_name,omitempty"`
	// Whether to use Teleport Proxy for the SSH connection.
	UseTeleport bool `json:"use_teleport"`
	// TeleportNodeID is the cached Teleport node UUID from noderegistry, if available.
	// When set, this is used directly for Teleport connections instead of API lookup.
	TeleportNodeID string `json:"teleport_node_id,omitempty"`
	// ExecutionHandle identifies one command independently of its Temporal activity
	// attempt. It is omitted for histories created before cancellation hardening.
	ExecutionHandle string `json:"execution_handle,omitempty"`
}

// bashActivityResult defines results from the Bash activity.
type bashActivityResult struct {
	Stdout    string                           `json:"stdout"`
	Stderr    string                           `json:"stderr"`
	ExitCode  int                              `json:"exit_code"`
	Artifacts *command.ExecuteCommandArtifacts `json:"artifacts,omitempty"`
}

func newBashActivityResult(result *sshexec.Result, managementDirectory string) *bashActivityResult {
	paths := sshexec.Paths(managementDirectory)
	return &bashActivityResult{
		ExitCode:  result.ExitCode,
		Stdout:    result.Stdout,
		Stderr:    result.Stderr,
		Artifacts: &paths,
	}
}

type cancelBashActivityArgs struct {
	Host                    string        `json:"host"`
	ExecutionHandle         string        `json:"execution_handle"`
	KeepDescendantsAlive    bool          `json:"keep_descendants_alive"`
	CancellationGracePeriod time.Duration `json:"cancellation_grace_period,omitempty"`
	ClientOptionsName       string        `json:"client_options_name,omitempty"`
	UseTeleport             bool          `json:"use_teleport"`
	TeleportNodeID          string        `json:"teleport_node_id,omitempty"`
}

type cancelBashActivityResult struct {
	Outcome string `json:"outcome"`
}

type cancellationCleanupFailureDetails struct {
	ExecutionHandle       string `json:"execution_handle"`
	FailureType           string `json:"failure_type"`
	CancellationRequested bool   `json:"cancellation_requested"`
}

// writeFileActivityArgs defines arguments for the SFTP write file activity.
type writeFileActivityArgs struct {
	Host              string         `json:"host"`                          // Hostname or IP address of the SSH server.
	RemotePath        string         `json:"remote_path"`                   // Destination path on the remote host.
	File              *scriptrt.File `json:"file"`                          // File to transfer.
	ClientOptionsName string         `json:"client_options_name,omitempty"` // Name of the client options to use for the SSH connection.
	UseTeleport       bool           `json:"use_teleport"`                  // Whether to use Teleport for the SSH connection.
	TeleportNodeID    string         `json:"teleport_node_id,omitempty"`    // Cached Teleport node UUID from noderegistry.
}

// writeFileActivityResult defines results from the SFTP write file activity.
type writeFileActivityResult struct {
	BytesWritten int64 `json:"bytes_written"` // Number of bytes written to the remote file.
}

func loadTeleportCreds(ctx context.Context, path string) (client.Credentials, error) {
	// If identity file path is provided, use it for dynamic reloading of credentials
	if path != "" {
		creds, err := client.NewDynamicIdentityFileCreds(path)
		if err != nil {
			return nil, fmt.Errorf("loading identity file: %w", err)
		}
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Minute):
					slog.Info("Refreshing identity file credentials")
					if err := creds.Reload(); err != nil {
						slog.Error("Failed to reload identity file credentials", "error", err)
					}
				}
			}
		}()
		return creds, nil
	}

	// If not, fall back to profile-based credentials
	slog.Info("No identity file provided, using Teleport profile")
	return client.LoadProfile("", ""), nil
}

func (sa *sshActivities) getSSHClientConfigAndPort(logger log.Logger, clientOptionsName string) (*ssh.ClientConfig, int, error) {
	authMethods := []ssh.AuthMethod{}
	if clientOptionsName == "" {
		clientOptionsName = clientOptionsNameDefault
	}

	if sa.config.UseSSHAgent {
		sshAgentSock := os.Getenv("SSH_AUTH_SOCK")
		if sshAgentSock != "" {
			agentDialTimeout := sa.config.AgentDialTimeout
			if agentDialTimeout == 0 {
				agentDialTimeout = defaultAgentDialTimeout
			}
			conn, err := net.DialTimeout("unix", sshAgentSock, agentDialTimeout)
			if err != nil {
				logger.Warn("Failed to connect to SSH agent socket", "socket", sshAgentSock, "error", err)
				// Do not return error here; allow fallback to other auth methods.
			} else {
				agentClient := agent.NewClient(conn) // Takes ownership of conn
				signers, err := agentClient.Signers()
				if err != nil {
					conn.Close() // Close conn as agentClient.Signers() failed
					logger.Warn("Failed to get signers from SSH agent", "error", err)
					// Do not return error here; allow fallback.
				} else if len(signers) > 0 {
					authMethods = append(authMethods, ssh.PublicKeys(signers...))
					logger.Info("Using SSH agent for authentication")
				} else {
					conn.Close() // No signers, close the connection
					logger.Info("SSH agent found but reported no keys")
				}
			}
		} else {
			logger.Info("SSH_AUTH_SOCK not set, skipping agent authentication")
		}
	}

	co, ok := sa.config.ClientOptions[clientOptionsName]
	if !ok {
		return nil, 0, errors.New("ssh config: client_options." + clientOptionsName + " not declared")
	}

	if co.CertificateFile != "" && co.IdentityFile == "" {
		return nil, 0, errors.New("ssh config: client_options." + clientOptionsName + ".certificate_file requires identity_file")
	}

	if co.IdentityFile != "" {
		var signer ssh.Signer
		key, err := os.ReadFile(co.IdentityFile)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to read private key from %s: %w", co.IdentityFile, err)
		}

		signer, err = ssh.ParsePrivateKey(key)
		if err != nil {
			if _, ok := err.(*ssh.PassphraseMissingError); ok && co.Password != "" {
				signer, err = ssh.ParsePrivateKeyWithPassphrase(key, []byte(co.Password))
				if err != nil {
					return nil, 0, fmt.Errorf("failed to parse private key %s with provided password: %w", co.IdentityFile, err)
				}
			} else {
				return nil, 0, fmt.Errorf("failed to parse private key from %s: %w", co.IdentityFile, err)
			}
		}

		if co.CertificateFile != "" {
			certBytes, err := os.ReadFile(co.CertificateFile)
			if err != nil {
				return nil, 0, fmt.Errorf("failed to read SSH certificate from %s: %w", co.CertificateFile, err)
			}

			pub, _, _, _, err := ssh.ParseAuthorizedKey(certBytes)
			if err != nil {
				return nil, 0, fmt.Errorf("failed to parse SSH certificate from %s: %w", co.CertificateFile, err)
			}

			cert, ok := pub.(*ssh.Certificate)
			if !ok {
				return nil, 0, fmt.Errorf("failed to parse SSH certificate from %s: parsed key is not a certificate", co.CertificateFile)
			}

			certSigner, err := ssh.NewCertSigner(cert, signer)
			if err != nil {
				return nil, 0, fmt.Errorf("failed to create certificate signer from %s: %w", co.CertificateFile, err)
			}
			signer = certSigner
		}

		authMethods = append(authMethods, ssh.PublicKeys(signer))
	} else if co.Password != "" {
		authMethods = append(authMethods, ssh.Password(co.Password))
	}

	if len(authMethods) == 0 {
		return nil, 0, errors.New("no suitable SSH authentication method configured (identity_file or password)")
	}

	var hostKeyCallback ssh.HostKeyCallback
	if co == nil || *co.KnownHostsFile == "" {
		hostKeyCallback = ssh.InsecureIgnoreHostKey()
	} else {
		callback, err := knownhosts.New(*co.KnownHostsFile)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to create known_hosts callback from file %s: %w", *co.KnownHostsFile, err)
		}
		hostKeyCallback = callback
	}

	return &ssh.ClientConfig{
		User:            sa.sshUserForClientOptions(clientOptionsName),
		Auth:            authMethods,
		HostKeyCallback: hostKeyCallback,
		Timeout:         sa.config.ConnectTimeout,
	}, co.Port, nil
}

func ensureHostWithPort(originalHost string, originalPort int) string {
	host, port, err := net.SplitHostPort(originalHost)
	if err != nil {
		host = originalHost
		port = strconv.Itoa(originalPort)
	}
	return fmt.Sprintf("%s:%s", host, port)
}

func (sa *sshActivities) executeCommandOnHost(ctx context.Context, host, clientOptionsName, command string, env map[string]string, stdinContent string, useTeleport bool, teleportNodeID string) (*executeActivityResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("Executing command via SSH", sshLogFields(ctx,
		"host", host,
		"command_preview", command[:min(len(command), 50)],
		"ssh_user", sa.targetSSHUser(clientOptionsName, useTeleport),
		"teleport", useTeleport,
	)...)

	client, closeClient, err := sa.makeClientToHost(ctx, host, clientOptionsName, useTeleport, teleportNodeID)
	if err != nil {
		return nil, fmt.Errorf("failed to make SSH client: %w", err)
	}
	defer closeClient()

	session, err := client.NewSession()
	if err != nil {
		return nil, fmt.Errorf("failed to create SSH session: %w", err)
	}
	defer session.Close()

	for k, v := range env {
		if err = session.Setenv(k, v); err != nil {
			return nil, fmt.Errorf("failed to set env var '%s'='%s': %w", k, v, err)
		}
	}

	// Handle stdin using an explicit pipe for better EOF control
	if stdinContent != "" {
		var stdinPipe io.WriteCloser
		stdinPipe, err = session.StdinPipe()
		if err != nil {
			return nil, fmt.Errorf("failed to create stdin pipe: %w", err)
		}
		go func() {
			defer func() {
				err = stdinPipe.Close()
				if err != nil {
					logger.Error("Failed to close stdin pipe", "error", err)
				}
			}()
			logger.Info("Starting stdin pipe copy", "command_preview", command[:min(len(command), 50)], "stdin_length", len(stdinContent))
			_, err = io.Copy(stdinPipe, strings.NewReader(stdinContent))
			if err != nil {
				// Log error, but don't necessarily fail the activity, as the main command might still succeed or fail separately.
				logger.Error("Error writing to stdin pipe", "error", err)
			}
			logger.Info("Finished stdin pipe copy")
		}()
	}

	var stdoutBuf, stderrBuf strings.Builder
	session.Stdout = &stdoutBuf
	session.Stderr = &stderrBuf

	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()

	go func() {
		ticker := time.NewTicker(1 * time.Minute) // Heartbeat interval should be less than HeartbeatTimeout
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				activity.RecordHeartbeat(ctx, nil)
			case <-heartbeatCtx.Done():
				return
			case <-ctx.Done():
				logger.Info("Main activity context cancelled, stopping heartbeats.")
				return
			}
		}
	}()

	err = session.Run(command)
	exitCode := 0

	if err != nil {
		if exitErr, ok := err.(*ssh.ExitError); ok {
			exitCode = exitErr.ExitStatus()
			logger.Info("Command finished with non-zero exit code", "exit_code", exitCode)
			err = nil
		} else {
			// This is an error in SSH communication or setup, not just a non-zero exit code.
			return nil, fmt.Errorf("failed to run command '%s' over SSH: %w", command, err)
		}
	}

	return &executeActivityResult{
		Stdout:   stdoutBuf.String(),
		Stderr:   stderrBuf.String(),
		ExitCode: exitCode,
	}, err // err will be nil if command ran (even with non-zero exit code) or the original SSH system error.
}

// Prefer hostname labels so an existing match cannot be displaced by a real-hostname match.
// If multiple registrations match the winning tier, pick the latest expiry.
//
// The expiry is reliable as a liveness signal because Teleport agents continuously send
// KeepAlive messages (types.KeepAlive.Expires) to the auth server, which writes each new
// value back to the node's Metadata.Expiry. A stale registration receives no further
// keepalives after reboot, so its expiry stays fixed while the live node's keeps advancing.
// See: https://github.com/gravitational/teleport/blob/ec865a7ad8346ec25fe75826dab848de6fe8b78d/api/types/server.go#L277
func selectNodeByHostname(nodes []types.Server, targetHost string, configuredLabels map[string]string) (string, int, error) {
	var hostnameLabelMatches []types.Server
	var teleportSpecHostnameMatches []types.Server
	for _, node := range nodes {
		if !types.MatchLabels(node, configuredLabels) {
			continue
		}
		if hostname, ok := node.GetLabel("hostname"); ok && hostname == targetHost {
			hostnameLabelMatches = append(hostnameLabelMatches, node)
		}
		if node.GetHostname() == targetHost {
			teleportSpecHostnameMatches = append(teleportSpecHostnameMatches, node)
		}
	}

	matches := hostnameLabelMatches
	if len(matches) == 0 {
		matches = teleportSpecHostnameMatches
	}
	if len(matches) == 0 {
		return "", 0, fmt.Errorf("no nodes found matching labels: %v; target hostname: %q", configuredLabels, targetHost)
	}

	if len(matches) == 1 {
		return matches[0].GetName(), 1, nil
	}

	best := matches[0]
	for _, node := range matches[1:] {
		if node.Expiry().After(best.Expiry()) {
			best = node
		}
	}
	return best.GetName(), len(matches), nil
}

func resolveTeleportNameByHostname(ctx context.Context, teleportCreds client.Credentials, targetHost string, configuredLabels map[string]string, proxyAddress string) (string, error) {
	logger := activity.GetLogger(ctx)
	logger.Debug("Creating auth client", "proxy_address", proxyAddress)
	authClient, err := client.New(ctx, client.Config{
		Credentials: []client.Credentials{teleportCreds},
		Addrs:       []string{proxyAddress},
	})
	if err != nil {
		return "", fmt.Errorf("failed to create auth client: %w", err)
	}
	defer authClient.Close()

	nodes, err := authClient.GetNodes(ctx, "default")
	if err != nil {
		return "", fmt.Errorf("failed to get Teleport nodes: %w", err)
	}

	name, matchCount, err := selectNodeByHostname(nodes, targetHost, configuredLabels)
	if err != nil {
		return "", err
	}
	if matchCount > 1 {
		logger.Warn("Multiple nodes found matching hostname and labels, selecting node with latest expiry",
			"target_host", targetHost,
			"label_filters", configuredLabels,
			"match_count", matchCount,
			"selected_node_id", name,
		)
	}
	return name, nil
}

// resolveTeleportAddress returns a Teleport dial address with port 0 so the proxy client
// allocates an available local port. A cached Teleport node ID skips API lookup.
func resolveTeleportAddress(ctx context.Context, teleportCreds client.Credentials, targetHost string, teleportCfg TeleportConfig, m *metrics, teleportNodeID string) (string, error) {
	logger := activity.GetLogger(ctx)
	// If we have a cached Teleport node ID from noderegistry, use it directly
	if teleportNodeID != "" {
		logger.Debug("Using cached Teleport node ID from noderegistry", "teleport_node_id", teleportNodeID)
		return teleportNodeID + ":0", nil
	}
	if host, _, splitErr := net.SplitHostPort(targetHost); splitErr == nil {
		targetHost = host
	}
	if len(teleportCfg.Labels) > 0 {
		resolveStart := time.Now()
		teleportName, err := resolveTeleportNameByHostname(ctx, teleportCreds, targetHost, teleportCfg.Labels, teleportCfg.ProxyAddress)
		resolveDuration := time.Since(resolveStart)
		logger.Debug("Teleport name resolution attempt complete", "success", err == nil, "duration", resolveDuration)
		if m != nil {
			m.RecordLabelResolutionDuration(ctx, recordLabelResolutionDurationArgs{
				DurationSeconds: resolveDuration.Seconds(),
				Success:         err == nil,
				ProxyAddress:    teleportCfg.ProxyAddress,
			})
		}

		if err != nil {
			return "", fmt.Errorf("failed to resolve Teleport resource name by hostname within configured labels: %w", err)
		}
		logger.Debug("Resolved Teleport resource name by hostname within configured labels", "teleport_name", teleportName)
		return teleportName + ":0", nil
	}

	logger.Debug("No label filters provided, skipping Teleport name resolution", "target_host", targetHost)
	return targetHost + ":0", nil
}

func teleportJumpboxHostname(config ModuleConfig, skipJumpbox bool) string {
	if skipJumpbox {
		return ""
	}
	if config.Teleport.Jumpbox != "" {
		return config.Teleport.Jumpbox
	}
	if config.Jumpbox == "" {
		return ""
	}
	return strings.Split(config.Jumpbox, ".")[0]
}

func (sa *sshActivities) makeClientToHostViaTeleport(ctx context.Context, clientOptionsName string, targetHost string, teleportNodeID string) (targetClient *ssh.Client, closeClient func(), err error) {
	logger := activity.GetLogger(ctx)

	teleportCreds, err := loadTeleportCreds(ctx, sa.config.Teleport.IdentityPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load Teleport credentials: %w", err)
	}

	// Set SSH client config
	sshConfig, err := teleportCreds.SSHClientConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get SSH client config: %w", err)
	}
	skipJumpbox := false
	if sa.config.TeleportSkipJumpbox != nil {
		skipJumpbox = *sa.config.TeleportSkipJumpbox
	} else if sa.featureFlags != nil {
		enabled, ffErr := sa.featureFlags.IsEnabledGlobally(ctx, FeatureFlagSSHTeleportSkipJumpbox)
		if ffErr != nil {
			logger.Warn("failed to check Teleport direct-to-target feature flag, defaulting to Teleport jumpbox flow", "error", ffErr)
		} else {
			skipJumpbox = enabled
		}
	}
	jumpboxHostname := teleportJumpboxHostname(sa.config, skipJumpbox)
	useTeleportJumpbox := jumpboxHostname != ""
	if useTeleportJumpbox {
		sshConfig.User = sa.config.User
	} else {
		sshConfig.User = sa.targetSSHUser(clientOptionsName, true)
	}

	// Set Teleport Proxy client config
	proxyClientCfg := proxy.ClientConfig{
		ProxyAddress:      sa.config.Teleport.ProxyAddress,
		TLSRoutingEnabled: true,
		SSHConfig:         sshConfig,
		TLSConfigFunc: func(cluster string) (*tls.Config, error) {
			tlsConfig, credsErr := teleportCreds.TLSConfig()
			if credsErr != nil {
				return nil, fmt.Errorf("failed to get TLS config from Teleport credentials: %w", credsErr)
			}
			// Set the server name to the target host for SNI.
			tlsConfig.ServerName = cluster
			tlsConfig.NextProtos = nil
			return tlsConfig, nil
		},
	}

	logger.Debug("Creating proxy client (connecting to Teleport Proxy)",
		"proxy_address", proxyClientCfg.ProxyAddress,
		"tls_routing_enabled", proxyClientCfg.TLSRoutingEnabled,
		"ssh_user", sshConfig.User,
		"use_teleport_jumpbox", useTeleportJumpbox,
	)
	proxyClient, err := proxy.NewClient(ctx, proxyClientCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create proxy client: %w", err)
	}
	allClientsReady := false
	defer func() {
		if !allClientsReady {
			proxyClient.Close()
		}
	}()

	if !skipJumpbox {
		// << -------------------------------- JUMPBOX PATH START -------------------------------- >>
		// The jumpbox path is a full alternative flow vs. direct connection.
		// Remediation Orchestrator (SCP) dials the jumpbox via Teleport Proxy, then connects from the jumpbox to the target host via native SSH.
		// Thus, the Teleport connection is only established between the orchestrator and the jumpbox.
		// This is to enable certain environments where Teleport agents are not installed on compute nodes, and only on management nodes.
		// In other environments where Teleport agents are installed on compute nodes, we should use the direct connection path.
		if useTeleportJumpbox {
			nativeSSHConfig, nativeSSHPort, configErr := sa.getSSHClientConfigAndPort(logger, clientOptionsName)
			if configErr != nil {
				return nil, nil, fmt.Errorf("failed to get native SSH client config: %w", configErr)
			}

			// When using jumpbox, the teleport connection is to the jumpbox, not the target.
			// Look up jumpbox teleport node ID if cluster ID is configured.
			jumpboxTeleportNodeID := ""
			if sa.config.JumpboxClusterID != "" && sa.nodeRegistry != nil {
				node, lookupErr := sa.nodeRegistry.GetNodeByHostnameCtx(ctx, sa.config.JumpboxClusterID, jumpboxHostname)
				if lookupErr != nil {
					logger.Warn("failed to get jumpbox node, will fall back to teleport API lookup", "host", jumpboxHostname, "clusterID", sa.config.JumpboxClusterID, "error", lookupErr)
				} else if node != nil && node.Identifiers != nil {
					if teleportIdentifier, exists := node.Identifiers["teleport"]; exists && teleportIdentifier != nil {
						jumpboxTeleportNodeID = teleportIdentifier.SystemNodeID
						logger.Info("using cached teleport node ID for jumpbox", "teleportNodeID", jumpboxTeleportNodeID)
					}
				}
			}

			teleportJumpboxAddr, resolveErr := resolveTeleportAddress(ctx, teleportCreds, jumpboxHostname, sa.config.Teleport, sa.metrics, jumpboxTeleportNodeID)
			if resolveErr != nil {
				return nil, nil, resolveErr
			}

			logger.Debug("Dialing jumpbox (via Teleport Proxy client)", "host", jumpboxHostname, "teleport_addr", teleportJumpboxAddr, "user", sshConfig.User)
			jumpboxDialStart := time.Now()
			jumpboxDialCtx, jumpboxDialCancel := context.WithCancel(ctx)
			cancelJumpboxDial := true
			defer func() {
				if cancelJumpboxDial {
					jumpboxDialCancel()
				}
			}()

			jumpboxDialTimer := time.NewTimer(sshConfig.Timeout)
			defer jumpboxDialTimer.Stop()

			type dialResultTeleportJumpbox struct {
				client *ssh.Client
				err    error
			}
			jumpboxDialCh := make(chan dialResultTeleportJumpbox, 1)
			go func() {
				proxyConn, _, dialErr := proxyClient.DialHost(
					jumpboxDialCtx,
					teleportJumpboxAddr,
					sa.config.Teleport.ClusterName(),
					nil,
				)
				if dialErr != nil {
					jumpboxDialCh <- dialResultTeleportJumpbox{client: nil, err: dialErr}
					return
				}
				sshConn, newCh, newReq, sshConnErr := ssh.NewClientConn(
					proxyConn, teleportJumpboxAddr, sshConfig,
				)
				if sshConnErr != nil {
					proxyConn.Close()
					jumpboxDialCh <- dialResultTeleportJumpbox{client: nil, err: sshConnErr}
					return
				}
				jumpboxClient := ssh.NewClient(sshConn, newCh, newReq)
				jumpboxDialCh <- dialResultTeleportJumpbox{client: jumpboxClient, err: nil}
			}()

			var jumpboxClient *ssh.Client
			var jumpboxDialErr error
			select {
			case result := <-jumpboxDialCh:
				if result.err != nil {
					jumpboxDialErr = fmt.Errorf("failed to dial jumpbox %s (via Teleport proxy): %w", teleportJumpboxAddr, result.err)
				} else {
					if !jumpboxDialTimer.Stop() {
						<-jumpboxDialTimer.C
					}
					cancelJumpboxDial = false
					jumpboxClient = result.client
				}
			case <-jumpboxDialTimer.C:
				jumpboxDialErr = fmt.Errorf("timeout while dialing jumpbox %s (via Teleport proxy): %w", teleportJumpboxAddr, context.DeadlineExceeded)
			case <-ctx.Done():
				jumpboxDialErr = fmt.Errorf("context canceled while dialing jumpbox %s (via Teleport proxy): %w", teleportJumpboxAddr, ctx.Err())
			}

			jumpboxDialDuration := time.Since(jumpboxDialStart)
			logger.Debug("Teleport jumpbox connection attempt completed", "target_host", jumpboxHostname, "success", jumpboxDialErr == nil, "duration", jumpboxDialDuration)
			if sa.metrics != nil {
				sa.metrics.RecordDialDuration(ctx, recordDialDurationArgs{
					DurationSeconds: jumpboxDialDuration.Seconds(),
					Success:         jumpboxDialErr == nil,
					ProxyAddress:    sa.config.Teleport.ProxyAddress,
					ErrorCategory:   classifyConnectionError(jumpboxDialErr),
				})
			}

			if jumpboxDialErr != nil {
				jumpboxDialCancel()
				select {
				case result := <-jumpboxDialCh:
					if result.client != nil {
						result.client.Close()
					}
				default:
				}
				return nil, nil, jumpboxDialErr
			}

			// Jumpbox connection was successful.
			// Now dial the target host through jumpbox
			targetAddr := ensureHostWithPort(targetHost, nativeSSHPort)
			logger.Debug("Dialing target host through jumpbox", "address", targetAddr, "user", nativeSSHConfig.User)

			// Measure time to dial target host from jumpbox
			targetDialStart := time.Now()
			// Context-based timeout for native SSH connection attempt from jumpbox to target host
			targetDialCtx, targetCancel := context.WithTimeout(ctx, nativeSSHConfig.Timeout)
			defer targetCancel()

			type dialResultJumpboxTarget struct {
				conn net.Conn
				err  error
			}
			targetDialCh := make(chan dialResultJumpboxTarget, 1)
			go func() {
				conn, dialErr := jumpboxClient.Dial("tcp", targetAddr)
				targetDialCh <- dialResultJumpboxTarget{conn: conn, err: dialErr}
			}()

			var conn net.Conn
			var targetDialErr error
			select {
			case result := <-targetDialCh:
				if result.err != nil {
					targetDialErr = fmt.Errorf("failed to dial target host %s (jumpbox): %w", targetAddr, result.err)
				} else {
					conn = result.conn
				}
			case <-targetDialCtx.Done():
				targetDialErr = fmt.Errorf("timeout while dialing target host %s (jumpbox): %w", targetAddr, targetDialCtx.Err())
			}

			targetDialDuration := time.Since(targetDialStart)
			logger.Debug("Target host connection through jumpbox completed", "address", targetAddr, "success", targetDialErr == nil, "duration", targetDialDuration)
			if sa.metrics != nil {
				sa.metrics.RecordNativeDialDuration(ctx, recordNativeDialDurationArgs{
					DurationSeconds: targetDialDuration.Seconds(),
					Success:         targetDialErr == nil,
					JumpboxHost:     jumpboxHostname,
					ErrorCategory:   classifyConnectionError(targetDialErr),
				})
			}

			if targetDialErr != nil {
				// Close potential connections to prevent leaks
				select {
				case result := <-targetDialCh:
					if result.conn != nil {
						result.conn.Close()
					}
				default:
				}
				jumpboxClient.Close()
				return nil, nil, targetDialErr
			}

			// Target host connection through jumpbox was successful.
			// Now create an SSH connection to target host
			ncc, chans, reqs, nccErr := ssh.NewClientConn(conn, targetAddr, nativeSSHConfig)
			if nccErr != nil {
				conn.Close()
				jumpboxClient.Close()
				return nil, nil, fmt.Errorf("failed to create SSH connection to target host %s (jumpbox): %w", targetAddr, nccErr)
			}
			targetClient = ssh.NewClient(ncc, chans, reqs)

			// Final SSH connection to target host was successful.
			allClientsReady = true
			// Record SSH connection opened via Teleport + jumpbox
			if sa.metrics != nil {
				sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
					ConnectionEvent: "open",
					Attributes: map[string]string{
						"connection_event": "teleport_jumpbox",
					},
				})
			}
			return targetClient, func() {
				targetClient.Close()
				jumpboxClient.Close()
				proxyClient.Close()
				if sa.metrics != nil {
					sa.metrics.RecordSSHConnection(detachedTenantContext(ctx), recordSSHConnectionMetricsArgs{
						ConnectionEvent: "close",
						Attributes: map[string]string{
							"connection_event": "teleport_jumpbox",
						},
					})
				}
			}, nil
		}
		// << -------------------------------- JUMPBOX PATH END -------------------------------- >>
	}

	// << -------------------------------- DIRECT CONNECTION PATH START -------------------------------- >>
	teleportAddr, err := resolveTeleportAddress(ctx, teleportCreds, targetHost, sa.config.Teleport, sa.metrics, teleportNodeID)
	if err != nil {
		return nil, nil, err
	}

	logger.Debug("Dialing target host (via Teleport Proxy client)", "host", targetHost, "teleport_addr", teleportAddr)

	// Measure time to dial host
	dialStart := time.Now()

	// New context to let us cancel connection attempts early locally, while still bound to the activity context
	dialCtx, cancel := context.WithCancel(ctx)
	cancelDial := true
	defer func() {
		// Cancel the dial context only if we failed to dial the target host.
		// This keeps the Teleport stream alive after we return the client to the parent caller.
		if cancelDial {
			cancel()
		}
	}()
	// Set timeout for dialing the target host
	dialTimer := time.NewTimer(sshConfig.Timeout)
	defer dialTimer.Stop()

	// Use a channel to handle the connection attempt with timeout
	type dialResultTeleport struct {
		client *ssh.Client
		err    error
	}
	dialCh := make(chan dialResultTeleport, 1)
	go func() {
		proxyConn, _, dialErr := proxyClient.DialHost(
			dialCtx,
			teleportAddr,
			sa.config.Teleport.ClusterName(),
			nil,
		)
		if dialErr != nil {
			dialCh <- dialResultTeleport{client: nil, err: dialErr}
			return
		}
		sshConn, newCh, newReq, sshConnErr := ssh.NewClientConn(
			proxyConn, teleportAddr, sshConfig,
		)
		if sshConnErr != nil {
			proxyConn.Close()
			dialCh <- dialResultTeleport{client: nil, err: sshConnErr}
			return
		}
		sshClient := ssh.NewClient(sshConn, newCh, newReq)
		dialCh <- dialResultTeleport{client: sshClient, err: nil}
	}()

	// Race between SSH connection attempt vs. timeout vs. cancel
	var dialErr error
	select {
	// Case: We got results from connection attempt within timeout
	case result := <-dialCh:
		if result.err != nil {
			dialErr = fmt.Errorf("failed to dial target host %s (via Teleport proxy): %w", teleportAddr, result.err)
		} else {
			if !dialTimer.Stop() {
				<-dialTimer.C
			}
			cancelDial = false
			targetClient = result.client
		}
	// Case: We didn't get results from connection attempt within timeout
	case <-dialTimer.C:
		dialErr = fmt.Errorf("timeout while dialing target host %s (via Teleport proxy): %w", teleportAddr, context.DeadlineExceeded)
	// Case: Cancelled from activity context
	case <-ctx.Done():
		dialErr = fmt.Errorf("context canceled while dialing target host %s (via Teleport proxy): %w", teleportAddr, ctx.Err())
	}

	// Record dial duration metrics
	dialDuration := time.Since(dialStart)
	if sa.metrics != nil {
		sa.metrics.RecordDialDuration(ctx, recordDialDurationArgs{
			DurationSeconds: dialDuration.Seconds(),
			Success:         dialErr == nil,
			ProxyAddress:    sa.config.Teleport.ProxyAddress,
			ErrorCategory:   classifyConnectionError(dialErr),
		})
	}
	logger.Info("Teleport dial completed", "target_host", targetHost, "duration", dialDuration, "success", dialErr == nil)

	if dialErr != nil {
		cancel()
		select {
		case result := <-dialCh:
			if result.client != nil {
				result.client.Close()
			}
		default:
		}
		return nil, nil, dialErr
	}

	// Connection was successful
	allClientsReady = true
	// Record SSH connection opened via Teleport
	if sa.metrics != nil {
		sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
			ConnectionEvent: "open",
			Attributes: map[string]string{
				"connection_event": "teleport_direct",
			},
		})
	}
	return targetClient, func() {
		targetClient.Close()
		proxyClient.Close()
		// Record SSH connection closed via Teleport
		if sa.metrics != nil {
			sa.metrics.RecordSSHConnection(detachedTenantContext(ctx), recordSSHConnectionMetricsArgs{
				ConnectionEvent: "close",
				Attributes: map[string]string{
					"connection_event": "teleport_direct",
				},
			})
		}
	}, nil
	// << -------------------------------- DIRECT CONNECTION PATH END -------------------------------- >>
}

func (sa *sshActivities) makeClientToHost(ctx context.Context, targetHost string, clientOptionsName string, useTeleport bool, teleportNodeID string) (targetClient *ssh.Client, closeClient func(), err error) {
	logger := activity.GetLogger(ctx)

	if useTeleport {
		client, close, teleportErr := sa.makeClientToHostViaTeleport(ctx, clientOptionsName, targetHost, teleportNodeID)
		if teleportErr != nil && teleportNodeID != "" && classifyConnectionError(teleportErr) == errorCategoryNodeUnreachable {
			logger.Warn("Cached Teleport node ID may be stale, retrying with fresh API lookup",
				"host", targetHost, "cached_node_id", teleportNodeID, "error", teleportErr)
			return sa.makeClientToHostViaTeleport(ctx, clientOptionsName, targetHost, "")
		}
		return client, close, teleportErr
	}

	clientConfig, clientPort, err := sa.getSSHClientConfigAndPort(logger, clientOptionsName)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get SSH client config: %w", err)
	}

	targetAddr := ensureHostWithPort(targetHost, clientPort)

	// If no jumpbox is configured, dial the target host directly.
	if sa.config.Jumpbox == "" {
		if sa.config.DialAddress != "" {
			targetAddr = sa.config.DialAddress
		}
		logger.Debug("Dialing SSH server (direct)", "address", targetAddr, "user", clientConfig.User)

		// Create a context with timeout for the target host connection
		dialCtx, cancel := context.WithTimeout(ctx, clientConfig.Timeout)
		defer cancel()

		// Use a channel to handle the dial operation with timeout
		type dialResultDirect struct {
			client *ssh.Client
			err    error
		}
		dialCh := make(chan dialResultDirect, 1)

		go func() {
			client, dialErr := ssh.Dial("tcp", targetAddr, clientConfig)
			dialCh <- dialResultDirect{client: client, err: dialErr}
		}()

		select {
		// We got results from dial attempt within timeout
		case result := <-dialCh:
			if result.err != nil {
				return nil, nil, fmt.Errorf("failed to dial target host %s (direct): %w", targetAddr, result.err)
			}
			targetClient = result.client
		// We didn't get results from dial attempt within timeout
		case <-dialCtx.Done():
			return nil, nil, fmt.Errorf("timeout while dialing target host %s (direct): %w", targetAddr, dialCtx.Err())
		}

		// Connection was successful
		sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
			ConnectionEvent: "open",
			Attributes: map[string]string{
				"connection_event": "direct",
			},
		})
		return targetClient, func() {
			targetClient.Close()
			sa.metrics.RecordSSHConnection(detachedTenantContext(ctx), recordSSHConnectionMetricsArgs{
				ConnectionEvent: "close",
				Attributes: map[string]string{
					"connection_event": "direct",
				},
			})
		}, nil
	}

	// If a jumpbox is configured, dial the jumpbox and then the target host through the jumpbox.
	// The jumpbox uses the caller-supplied client options (default). The worker hop uses
	// jumpbox_to_worker_options if configured, otherwise falls back to the same profile.
	jumpboxConfig, jumpboxPort, err := sa.getSSHClientConfigAndPort(logger, clientOptionsName)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get jumpbox SSH client config: %w", err)
	}
	jumpboxAddr := ensureHostWithPort(sa.config.Jumpbox, jumpboxPort)
	logger.Debug("Dialing jumpbox server", "address", jumpboxAddr, "user", jumpboxConfig.User)
	jumpboxClient, err := ssh.Dial("tcp", jumpboxAddr, jumpboxConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to dial jumpbox %s: %w", jumpboxAddr, err)
	}
	sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
		ConnectionEvent: "open",
		Attributes: map[string]string{
			"connection_event": "jumpbox",
		},
	})

	// Use jumpbox_to_worker_options for the target hop if configured.
	if sa.config.JumpboxToWorkerOptions != "" {
		clientConfig, clientPort, err = sa.getSSHClientConfigAndPort(logger, sa.config.JumpboxToWorkerOptions)
		if err != nil {
			jumpboxClient.Close()
			return nil, nil, fmt.Errorf("failed to get worker SSH client config: %w", err)
		}
		targetAddr = ensureHostWithPort(targetHost, clientPort)
	}

	// Connect to the target host through the jumpbox with proper timeout.
	logger.Debug("Dialing target host through jumpbox", "address", targetAddr, "user", clientConfig.User)

	// Create a context with timeout for the target host connection
	dialCtx, cancel := context.WithTimeout(ctx, clientConfig.Timeout)
	defer cancel()

	// Use a channel to handle the dial operation with timeout
	type dialResultJumpbox struct {
		conn net.Conn
		err  error
	}
	dialCh := make(chan dialResultJumpbox, 1)

	go func() {
		conn, dialErr := jumpboxClient.Dial("tcp", targetAddr)
		dialCh <- dialResultJumpbox{conn: conn, err: dialErr}
	}()

	var conn net.Conn
	select {
	case result := <-dialCh:
		if result.err != nil {
			jumpboxClient.Close()
			sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
				ConnectionEvent: "close",
				Attributes: map[string]string{
					"connection_event": "jumpbox",
				},
			})
			return nil, nil, fmt.Errorf("failed to dial target host %s (jumpbox): %w", targetAddr, result.err)
		}
		conn = result.conn
	case <-dialCtx.Done():
		jumpboxClient.Close()
		sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
			ConnectionEvent: "close",
			Attributes: map[string]string{
				"connection_event": "jumpbox",
			},
		})
		return nil, nil, fmt.Errorf("timeout while dialing target host %s (jumpbox): %w", targetAddr, dialCtx.Err())
	}

	// Create SSH connection to the target host through the jumpbox with timeout.
	// ssh.NewClientConn can hang indefinitely during the SSH handshake if the target
	// accepts TCP connections but doesn't respond to SSH protocol messages.
	type sshConnResult struct {
		ncc   ssh.Conn
		chans <-chan ssh.NewChannel
		reqs  <-chan *ssh.Request
		err   error
	}
	sshConnCh := make(chan sshConnResult, 1)

	go func() {
		ncc, chans, reqs, err := ssh.NewClientConn(conn, targetAddr, clientConfig)
		sshConnCh <- sshConnResult{ncc: ncc, chans: chans, reqs: reqs, err: err}
	}()

	// Reuse the dial context timeout for SSH handshake
	sshHandshakeCtx, sshHandshakeCancel := context.WithTimeout(ctx, clientConfig.Timeout)
	defer sshHandshakeCancel()

	var ncc ssh.Conn
	var chans <-chan ssh.NewChannel
	var reqs <-chan *ssh.Request

	select {
	case result := <-sshConnCh:
		if result.err != nil {
			conn.Close()
			jumpboxClient.Close()
			sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
				ConnectionEvent: "close",
				Attributes: map[string]string{
					"connection_event": "jumpbox",
				},
			})
			return nil, nil, fmt.Errorf("failed to create SSH connection to target host %s (jumpbox): %w", targetAddr, result.err)
		}
		ncc = result.ncc
		chans = result.chans
		reqs = result.reqs
	case <-sshHandshakeCtx.Done():
		// SSH handshake timed out - close the underlying connection to unblock the goroutine
		conn.Close()
		jumpboxClient.Close()
		sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
			ConnectionEvent: "close",
			Attributes: map[string]string{
				"connection_event": "jumpbox",
			},
		})
		logger.Warn("SSH handshake timed out", "target", targetAddr, "timeout", clientConfig.Timeout)
		return nil, nil, fmt.Errorf("SSH handshake timeout while connecting to target host %s (jumpbox): %w", targetAddr, sshHandshakeCtx.Err())
	}

	targetClient = ssh.NewClient(ncc, chans, reqs)
	sa.metrics.RecordSSHConnection(ctx, recordSSHConnectionMetricsArgs{
		ConnectionEvent: "open",
		Attributes: map[string]string{
			"connection_event": "jumpbox_target",
		},
	})
	return targetClient, func() {
		targetClient.Close()
		sa.metrics.RecordSSHConnection(detachedTenantContext(ctx), recordSSHConnectionMetricsArgs{
			ConnectionEvent: "close",
			Attributes: map[string]string{
				"connection_event": "jumpbox_target",
			},
		})
		jumpboxClient.Close()
		sa.metrics.RecordSSHConnection(detachedTenantContext(ctx), recordSSHConnectionMetricsArgs{
			ConnectionEvent: "close",
			Attributes: map[string]string{
				"connection_event": "jumpbox",
			},
		})
	}, nil
}

// createTunnelListener creates a listener for the tunnel without port allocation
func createTunnelListener() (net.Listener, error) {
	// Create a listener on localhost:0 to let the OS assign an available port
	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		return nil, fmt.Errorf("failed to create tunnel listener: %w", err)
	}
	return listener, nil
}

func tunnelTargetWithPort(target string, port int) string {
	if _, _, err := net.SplitHostPort(target); err == nil {
		return target
	}
	if strings.HasPrefix(target, "[") && strings.HasSuffix(target, "]") {
		target = strings.TrimPrefix(strings.TrimSuffix(target, "]"), "[")
	}
	if port == 0 {
		port = 443
	}
	return net.JoinHostPort(target, strconv.Itoa(port))
}

// Tunnel represents an established SSH tunnel
type Tunnel struct {
	Client   *ssh.Client
	Listener net.Listener
	Cancel   context.CancelFunc
}

// Attrs makes Tunnel usable as a Starlark value.
func (t *Tunnel) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"listener": scriptrt.MakeStarValue("The net.Listener that accepts connections for the tunnel.", t.Listener),
	}
}

// TunnelArgs defines the arguments for creating an SSH tunnel to a tunnel host.
type TunnelArgs struct {
	TunnelHost          string // remote host to tunnel through.
	Target              string // remote address to forward to, e.g. "example.com:80"
	TargetPort          int    // remote port to forward to when Target does not include one. Defaults to 443.
	ClientOptionsName   string // name of the client options to use for the tunnel
	UseTeleport         bool   // whether to use Teleport connection for the tunnel
	TeleportNodeID      string // Cached Teleport node UUID from noderegistry.
	TunnelHostClusterID string // Cluster ID for looking up tunnel host's cached Teleport node ID.
}

// MakeTunnel establishes an SSH tunnel to the tunnel host that other processes can connect through.
func (sa *sshActivities) MakeTunnel(ctx context.Context, args TunnelArgs) (*Tunnel, error) {
	logger := activity.GetLogger(ctx)

	if args.TunnelHost == "" {
		return nil, fmt.Errorf("no tunnel host provided for tunnel")
	}
	tunnelHost := args.TunnelHost
	// Workaround to strip the shorthand tunnel host name from the full qualified domain name when using Teleport.
	if args.UseTeleport {
		tunnelHost = strings.Split(tunnelHost, ".")[0]
	}
	if args.Target == "" {
		return nil, fmt.Errorf("no target address provided for tunnel")
	}

	client, closeClient, err := sa.makeClientToHost(ctx, tunnelHost, args.ClientOptionsName, args.UseTeleport, args.TeleportNodeID)
	if err != nil {
		return nil, fmt.Errorf("failed to create tunnel host client: %w", err)
	}

	// Use a detached context so the tunnel stays alive after the activity
	// returns while still carrying the tenant for the connection metrics the
	// tunnel goroutines record.
	tunnelCtx, cancel := context.WithCancel(detachedTenantContext(ctx))
	listener, err := createTunnelListener()
	if err != nil {
		cancel()
		closeClient()
		return nil, fmt.Errorf("failed to create local listener: %w", err)
	}

	tunnel := &Tunnel{
		Client:   client,
		Listener: listener,
		Cancel:   cancel,
	}

	go func() {
		defer func() {
			listener.Close()
			closeClient()
		}()

		logger.Info("Tunnel listening for connections", "local_port", listener.Addr().(*net.TCPAddr).Port, "tunnel_host", tunnelHost, "target", args.Target)

		for {
			select {
			case <-tunnelCtx.Done():
				logger.Debug("Tunnel context cancelled, stopping listener")
				return
			default:
			}

			if err := listener.(*net.TCPListener).SetDeadline(time.Now().Add(1 * time.Second)); err != nil {
				logger.Error("Failed to set deadline on listener", "error", err)
				return
			}

			localConn, err := listener.Accept()
			if err != nil {
				// Check if the error is due to timeout or context cancellation
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					continue
				}
				logger.Error("Failed to accept connection", "error", err)
				continue
			}
			sa.metrics.RecordSSHConnection(tunnelCtx, recordSSHConnectionMetricsArgs{
				ConnectionEvent: "open",
				Attributes: map[string]string{
					"connection_event": "tunnel_host_local_conn",
				},
			})

			// Handle the connection in another goroutine
			go func() {
				// Check if tunnel is being closed before attempting to dial
				select {
				case <-tunnelCtx.Done():
					logger.Debug("Tunnel context cancelled, closing connection without dialing")
					localConn.Close()
					sa.metrics.RecordSSHConnection(tunnelCtx, recordSSHConnectionMetricsArgs{
						ConnectionEvent: "close",
						Attributes: map[string]string{
							"connection_event": "tunnel_host_local_conn",
						},
					})
					return
				default:
				}

				// Connect from the bastion to the target
				targetWithPort := tunnelTargetWithPort(args.Target, args.TargetPort)
				remoteConn, err := client.Dial("tcp", targetWithPort)
				if err != nil {
					logger.Error("Failed to connect to target", "target", targetWithPort, "error", err)
					localConn.Close()
					sa.metrics.RecordSSHConnection(tunnelCtx, recordSSHConnectionMetricsArgs{
						ConnectionEvent: "close",
						Attributes: map[string]string{
							"connection_event": "tunnel_host_local_conn",
						},
					})
					return
				}
				sa.metrics.RecordSSHConnection(tunnelCtx, recordSSHConnectionMetricsArgs{
					ConnectionEvent: "open",
					Attributes: map[string]string{
						"connection_event": "tunnel_host_remote_conn",
					},
				})

				defer func() {
					remoteConn.Close()
					sa.metrics.RecordSSHConnection(tunnelCtx, recordSSHConnectionMetricsArgs{
						ConnectionEvent: "close",
						Attributes: map[string]string{
							"connection_event": "tunnel_host_remote_conn",
						},
					})
					localConn.Close()
					sa.metrics.RecordSSHConnection(tunnelCtx, recordSSHConnectionMetricsArgs{
						ConnectionEvent: "close",
						Attributes: map[string]string{
							"connection_event": "tunnel_host_local_conn",
						},
					})
				}()

				// Start bidirectional copying
				go func() {
					_, err = io.Copy(remoteConn, localConn)
					if err != nil && !strings.Contains(err.Error(), "use of closed network connection") {
						logger.Error("Error copying local->remote", "error", err)
					}
				}()

				_, err = io.Copy(localConn, remoteConn)
				if err != nil && !strings.Contains(err.Error(), "use of closed network connection") {
					logger.Error("Error copying remote->local", "error", err)
				}
			}()
		}
	}()

	logger.Info("Successfully established tunnel to tunnel host", "local_port", listener.Addr().(*net.TCPAddr).Port, "tunnel_host", tunnelHost, "target", args.Target)
	return tunnel, nil
}

func (sa *sshActivities) executeActivity(ctx context.Context, args executeActivityArgs) (*executeActivityResult, error) {
	if sa.metrics != nil {
		sa.metrics.RecordActivityStart(ctx)
		defer sa.metrics.RecordActivityEnd(ctx)
	}
	return sa.executeCommandOnHost(ctx, args.Host, args.ClientOptionsName, args.Command, args.Env, args.Stdin, args.UseTeleport, args.TeleportNodeID)
}

func waitForContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (sa *sshActivities) bashActivity(ctx context.Context, args bashActivityArgs) (*bashActivityResult, error) {
	if sa.metrics != nil {
		sa.metrics.RecordActivityStart(ctx)
		defer sa.metrics.RecordActivityEnd(ctx)
	}

	hostname := args.Host
	command := args.Script
	env, err := secrets.ResolveEnvironment(ctx, args.Env, secrets.Get)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("secret not authorized or loaded", nonretryableErrorTypeSSHSecretNotFound, err)
	}

	logger := activity.GetLogger(ctx)
	logger.Info("Executing Bash script via SSH", sshLogFields(ctx,
		"hostname", hostname,
		"command_preview", command[:min(len(command), 50)],
		"ssh_user", sa.targetSSHUser(args.ClientOptionsName, args.UseTeleport),
		"teleport", args.UseTeleport,
	)...)
	activityInfo := activity.GetInfo(ctx)

	if args.Timeout > activityInfo.ScheduleToCloseTimeout {
		logger.Warn("User timeout is longer than activity (schedule-to-close) timeout - command will time out by activity timeout instead", "user_timeout", args.Timeout, "schedule_to_close_timeout", activityInfo.ScheduleToCloseTimeout)
		args.Timeout = activityInfo.ScheduleToCloseTimeout
	}

	// Early check: on retry attempts, if the user timeout has already expired,
	// fail immediately without spending time on SSH connection.
	// Skipped on the first attempt (Attempt == 1) to always give the command a chance to run.
	if activityInfo.Attempt > 1 && args.Timeout > 0 && time.Since(activityInfo.ScheduledTime) > args.Timeout {
		elapsed := time.Since(activityInfo.ScheduledTime).Truncate(time.Second)
		logger.Warn("User timeout already expired, failing immediately", "hostname", hostname, "command_preview", command[:min(len(command), 50)], "timeout", args.Timeout, "elapsed", elapsed)
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("user timeout of %s expired (elapsed %s) for command on host %s", args.Timeout, elapsed, hostname),
			nonretryableErrorTypeSSHUserTimeout,
			fmt.Errorf("command on host %s exceeded user timeout of %s (elapsed %s)", hostname, args.Timeout, elapsed),
		)
	}

	// Repeatedly try to connect to the host within the configured ConnectTimeout.
	var client *ssh.Client
	var closeClient func()
	connectionStartTime := time.Now()
	connectionAttempt := 0
	for connectionAttempt = 1; time.Since(activityInfo.StartedTime) < activityInfo.HeartbeatTimeout-connectionRetryWaitDurationMax; connectionAttempt++ {
		// Send heartbeat before each connection attempt to prevent activity heartbeat timeout triggering prematurely.
		// This prevents conflict between Temporal's heartbeat timeout and our own context-based timeout.
		activity.RecordHeartbeat(ctx, nil)
		logger.Info("Attempting to connect to host", "connection_attempt", connectionAttempt, "hostname", hostname)
		client, closeClient, err = sa.makeClientToHost(ctx, hostname, args.ClientOptionsName, args.UseTeleport, args.TeleportNodeID)
		if err == nil {
			logger.Info(fmt.Sprintf("Successfully connected to host after %d attempt(s)", connectionAttempt),
				"hostname", hostname, "connection_attempt", connectionAttempt,
				"connection_elapsed", time.Since(connectionStartTime).Truncate(time.Millisecond))
			break
		}
		errorCategory := classifyConnectionError(err)
		if sa.metrics != nil {
			sa.metrics.RecordConnectionFailure(ctx, errorCategory)
		}
		if errorCategory == errorCategoryNodeUnreachable {
			logger.Warn("Node's Teleport agent is offline or deregistered, failing immediately without further retries",
				"connection_attempt", connectionAttempt, "hostname", hostname,
				"error_category", errorCategory, "error", err)
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("node %s is unreachable: Teleport agent is offline or deregistered", hostname),
				nonretryableErrorTypeSSHNodeUnreachable, err)
		}
		// Wait to retry, with jitter added to avoid bursty retries.
		retryWaitDuration := connectionRetryWaitDurationMin + rand.N(connectionRetryWaitDurationMax-connectionRetryWaitDurationMin)
		logger.Warn("Failed to connect to host, retrying",
			"connection_attempt", connectionAttempt, "hostname", hostname,
			"error_category", errorCategory,
			"retry_wait_duration", retryWaitDuration, "error", err)
		if waitErr := waitForContext(ctx, retryWaitDuration); waitErr != nil {
			return nil, waitErr
		}
	}
	if err != nil {
		errorCategory := classifyConnectionError(err)
		if sa.metrics != nil {
			sa.metrics.RecordConnectionTimeout(ctx, errorCategory, args.UseTeleport)
		}
		logger.Warn("SSH connection failed after exhausting retry budget",
			"hostname", hostname, "total_attempts", connectionAttempt,
			"elapsed", time.Since(connectionStartTime).Truncate(time.Second),
			"error_category", errorCategory, "error", err)
		return nil, temporal.NewNonRetryableApplicationError("failed to connect to host within the heartbeat timeout", nonretryableErrorTypeSSHConnectTimeout, err)
	}
	defer closeClient()

	executor := &sshexec.Executor{Client: client, Logger: logger, RetryWait: sa.config.CommandRetryWait}
	managementDirectory, err := sshexec.ManagementDirectory(
		sa.config.ExecutionManagementDirectory,
		activityInfo.WorkflowExecution.RunID,
		activityInfo.ActivityID,
		args.ExecutionHandle,
	)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			"invalid SSH execution handle",
			nonretryableErrorTypeSSHInvalidConfig,
			err,
		)
	}

	// If the user timeout has expired on a retry attempt, terminate the remote command and
	// fail with a non-retryable error so Temporal does not keep retrying until ScheduleToClose (72h).
	// ActivityInfo.ScheduledTime is the time of the activity scheduled by the workflow (i.e. first attempt).
	// ActivityInfo.StartedTime, on the other hand, is the time of the current attempt to execute the activity.
	// Skipped on the first attempt (Attempt == 1) to always give the command a chance to run;
	// small timeouts (e.g. 1ms in tests) would otherwise trip on normal scheduling overhead.
	if activityInfo.Attempt > 1 && args.Timeout > 0 && time.Since(activityInfo.ScheduledTime) > args.Timeout {
		elapsed := time.Since(activityInfo.ScheduledTime).Truncate(time.Second)
		logger.Warn("User timeout expired, terminating command", "hostname", hostname, "command_preview", command[:min(len(command), 50)], "timeout", args.Timeout, "elapsed", elapsed)

		if _, killErr := executor.ExecuteDirectly(ctx, sshexec.KillCommand(managementDirectory, args.KeepDescendantsAlive)); killErr != nil {
			logger.Warn("Best-effort kill of remote command failed after user timeout", "hostname", hostname, "error", killErr)
		}

		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("user timeout of %s expired (elapsed %s) for command on host %s", args.Timeout, elapsed, hostname),
			nonretryableErrorTypeSSHUserTimeout,
			fmt.Errorf("command on host %s exceeded user timeout of %s (elapsed %s)", hostname, args.Timeout, elapsed),
		)
	}

	// Bound execution to complete within the heartbeat timeout so that the
	// nohup-based heartbeat mechanism (Temporal retry) can function properly.
	// Without this, session.Run() could block indefinitely if the remote shell
	// is slow to open (e.g., 3.5 minutes between SSH auth and shell availability),
	// exceeding the heartbeat timeout and causing Temporal to cancel the activity
	// with no opportunity to retry cleanly.
	execDeadline := activityInfo.StartedTime.Add(activityInfo.HeartbeatTimeout - 30*time.Second)
	execCtx, execCancel := context.WithDeadline(ctx, execDeadline)
	defer execCancel()

	commandExecutionStartTime := time.Now()
	result, err := executor.ExecuteIdempotently(execCtx, sshexec.Config{
		ManagementDirectory: managementDirectory,
		GroupName:           sa.config.GroupName,
		Command:             command,
		Env:                 env,
		InitialWaitSeconds:  5,
	})
	commandExecutionDuration := time.Since(commandExecutionStartTime)

	if err != nil {
		switch {
		case errors.Is(err, context.Canceled), errors.Is(execCtx.Err(), context.Canceled):
			return nil, context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			// The execution deadline fired before session.Run() completed.
			// This can happen for several reasons: slow shell opening, the
			// command execution itself hanging, or I/O issues writing process
			// management files. Return a retryable error so Temporal retries
			// the activity, which is the nohup-based heartbeat mechanism.
			logger.Warn("SSH command execution exceeded deadline",
				"hostname", hostname,
				"duration", commandExecutionDuration,
				"heartbeat_timeout", activityInfo.HeartbeatTimeout,
			)
			return nil, temporal.NewApplicationError(
				fmt.Sprintf("SSH command execution on host %s exceeded deadline (took %s, heartbeat timeout %s)", hostname, commandExecutionDuration.Truncate(time.Second), activityInfo.HeartbeatTimeout),
				retryableErrorTypeSSHCommandStillRunning,
				err,
			)
		case errors.Is(err, sshexec.ErrCommandStillRunning):
			return nil, temporal.NewApplicationError("command is still running", retryableErrorTypeSSHCommandStillRunning, err)
		case errors.Is(err, sshexec.ErrInvalidConfiguration):
			return nil, temporal.NewNonRetryableApplicationError("invalid SSH command configuration", nonretryableErrorTypeSSHInvalidConfig, err)
		case errors.Is(err, sshexec.ErrUserNotInGroup):
			return nil, temporal.NewNonRetryableApplicationError("user not in group", nonretryableErrorTypeSSHInvalidConfig, err)
		case errors.Is(err, sshexec.ErrManagementDirectoryAlreadyExists):
			return nil, temporal.NewNonRetryableApplicationError("management directory already exists", nonretryableErrorTypeSSHInvalidConfig, err)
		case errors.Is(err, sshexec.ErrManagementDirectoryCreationFailed):
			return nil, temporal.NewNonRetryableApplicationError("management directory creation failed", nonretryableErrorTypeSSHInvalidConfig, err)
		case errors.Is(err, sshexec.ErrParentDirectoryNotWritable):
			return nil, temporal.NewNonRetryableApplicationError("parent directory not writable by current user (likely owned by a previous service account)", nonretryableErrorTypeSSHInvalidConfig, err)
		case errors.Is(err, sshexec.ErrCommandProcessAborted):
			return nil, temporal.NewNonRetryableApplicationError("command process aborted", nonretryableErrorTypeSSHCommandFailed, err)
		default:
			// Fallback check: if the execution deadline fired but the error doesn't
			// wrap context.DeadlineExceeded (e.g., session was closed during StdinPipe
			// setup rather than during Run), still treat it as retryable.
			if execCtx.Err() == context.DeadlineExceeded {
				logger.Warn("SSH session timed out waiting for shell to become available",
					"hostname", hostname,
					"duration", commandExecutionDuration,
					"heartbeat_timeout", activityInfo.HeartbeatTimeout,
				)
				return nil, temporal.NewApplicationError(
					fmt.Sprintf("SSH session on host %s timed out waiting for shell (took %s, heartbeat timeout %s)", hostname, commandExecutionDuration.Truncate(time.Second), activityInfo.HeartbeatTimeout),
					retryableErrorTypeSSHCommandStillRunning,
					err,
				)
			}
			return nil, temporal.NewNonRetryableApplicationError("unknown error", nonretryableErrorTypeSSHCommandFailed, err)
		}
	}

	return newBashActivityResult(result, managementDirectory), nil
}

func (sa *sshActivities) writeFileActivity(ctx context.Context, args writeFileActivityArgs) (*writeFileActivityResult, error) {
	if sa.metrics != nil {
		sa.metrics.RecordActivityStart(ctx)
		defer sa.metrics.RecordActivityEnd(ctx)
	}

	logger := activity.GetLogger(ctx)
	logger.Info("Writing file via SFTP", sshLogFields(ctx,
		"host", args.Host,
		"remote_path", args.RemotePath,
		"file", args.File.Name,
		"ssh_user", sa.targetSSHUser(args.ClientOptionsName, args.UseTeleport),
		"teleport", args.UseTeleport,
	)...)

	client, closeClient, err := sa.makeClientToHost(ctx, args.Host, args.ClientOptionsName, args.UseTeleport, args.TeleportNodeID)
	if err != nil {
		return nil, fmt.Errorf("failed to make SSH client: %w", err)
	}
	defer closeClient()

	sftpClient, err := sftp.NewClient(client)
	if err != nil {
		// Check for SFTP subsystem unavailability
		// Note: Cannot use errors.Is() as the SSH package doesn't export a specific error type for subsystem failures
		if strings.Contains(err.Error(), "subsystem request failed") {
			return nil, temporal.NewNonRetryableApplicationError(
				"SFTP subsystem not available on remote host - ensure openssh-server is configured with 'Subsystem sftp' directive",
				nonretryableErrorTypeSSHSFTPUnavailable,
				err,
			)
		}
		return nil, fmt.Errorf("failed to create SFTP client: %w", err)
	}
	defer sftpClient.Close()

	// Create parent directories if they don't exist
	dir := filepath.Dir(args.RemotePath)
	if dir != "." && dir != "/" {
		err = sftpClient.MkdirAll(dir)
		if err != nil {
			return nil, fmt.Errorf("failed to create parent directory %s: %w", dir, err)
		}
	}

	// Open source file
	r, err := args.File.Open(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open source file: %w", err)
	}
	defer r.Close()

	// Create destination file
	w, err := sftpClient.Create(args.RemotePath)
	if err != nil {
		return nil, fmt.Errorf("failed to create remote file %s: %w", args.RemotePath, err)
	}
	defer w.Close()

	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()

	go func() {
		ticker := time.NewTicker(1 * time.Minute) // Heartbeat interval should be less than HeartbeatTimeout
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				activity.RecordHeartbeat(ctx, nil)
			case <-heartbeatCtx.Done():
				return
			case <-ctx.Done():
				logger.Info("Main activity context cancelled, stopping heartbeats.")
				return
			}
		}
	}()

	// Copy file content
	n, err := io.Copy(w, r)
	if err != nil {
		return nil, fmt.Errorf("failed to copy file content: %w", err)
	}

	logger.Info("File written successfully via SFTP", "host", args.Host, "remote_path", args.RemotePath, "bytes", n)

	return &writeFileActivityResult{
		BytesWritten: n,
	}, nil
}

// Module is the Remediation Orchestrator module for SSH operations.
type Module struct {
	name         string
	config       *ModuleConfig
	executeFn    temporalutil.ExecuteActivityFunc[executeActivityArgs, executeActivityResult]
	bashFn       temporalutil.ExecuteActivityFunc[bashActivityArgs, bashActivityResult]
	cancelBashFn temporalutil.ExecuteActivityFunc[cancelBashActivityArgs, cancelBashActivityResult]
	writeFileFn  temporalutil.ExecuteActivityFunc[writeFileActivityArgs, writeFileActivityResult]
	nodeRegistry *noderegistry.Module
	featureFlags featureflags.FeatureFlagGetter
	sa           *sshActivities
	dialAddress  string
}

// NewModule creates a new SSH module instance.
func NewModule(mc *ModuleConfig, w worker.Worker, nr *noderegistry.Module, ff featureflags.FeatureFlagGetter, datacenter string) (*Module, error) {
	cfgCopy, err := mc.normalize()
	if err != nil {
		return nil, fmt.Errorf("invalid SSH module configuration: %w", err)
	}

	sa := &sshActivities{
		config:       *cfgCopy,
		metrics:      NewMetrics(datacenter),
		nodeRegistry: nr,
		featureFlags: ff,
	}

	m := &Module{config: cfgCopy}

	// Default timeouts for the activity itself, distinct from SSH connection timeouts.
	// HeartbeatTimeout must be longer than the heartbeat goroutine's ticker interval.
	activityProcessingTimeout := temporalutil.Timeout{
		StartToClose:     60 * time.Hour,  // Max duration for a single SSH command invocation, including setup and heartbeats.
		ScheduleToClose:  72 * time.Hour,  // Total time allowed including retries.
		HeartbeatTimeout: 3 * time.Minute, // Expect a heartbeat at least this often from the activity worker.
	}
	// SFTP file transfer timeout - reasonable limit for file transfers
	sftpActivityTimeout := temporalutil.Timeout{
		StartToClose:     30 * time.Minute, // Max duration for a single file transfer
		ScheduleToClose:  35 * time.Minute, // Total time including retries
		HeartbeatTimeout: 2 * time.Minute,  // Heartbeat for long transfers
	}

	nonRetryableErrorTypesPolicy := temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		NonRetryableErrorTypes: []string{
			nonretryableErrorTypeSSHConnectTimeout,
			nonretryableErrorTypeSSHNodeUnreachable,
			nonretryableErrorTypeSSHInvalidConfig,
			nonretryableErrorTypeSSHCommandFailed,
			nonretryableErrorTypeSSHUserTimeout,
			nonretryableErrorTypeSSHSFTPUnavailable,
			nonretryableErrorTypeSSHSecretNotFound,
		},
	})

	m.executeFn = temporalutil.RegisterActivity(w, "ssh", "execute", sa.executeActivity, activityProcessingTimeout)
	m.bashFn = temporalutil.RegisterActivity(w, "ssh", "bash", sa.bashActivity, activityProcessingTimeout, nonRetryableErrorTypesPolicy)
	m.cancelBashFn = temporalutil.RegisterActivity(
		w,
		"ssh",
		cancellationCleanupActivityName,
		sa.cancelBashActivity,
		temporalutil.Timeout{
			StartToClose:    cancellationCleanupStartToCloseTimeout,
			ScheduleToClose: cancellationCleanupScheduleToCloseTimeout,
		},
	)
	m.writeFileFn = temporalutil.RegisterActivity(w, "ssh", "write_file", sa.writeFileActivity, sftpActivityTimeout, nonRetryableErrorTypesPolicy)
	m.nodeRegistry = nr
	m.featureFlags = ff
	m.sa = sa
	m.dialAddress = cfgCopy.DialAddress

	return m, nil
}

func (m *Module) useTeleport(ctx workflow.Context) (bool, error) {
	version := workflow.GetVersion(ctx, "ssh_use_teleport_config", workflow.DefaultVersion, 1)
	if version == 1 && m.config != nil {
		configured, err := m.config.GetUseTeleport(ctx)
		if err != nil {
			return false, err
		}
		if configured != nil {
			return *configured, nil
		}
	}
	return m.featureFlags.IsEnabled(ctx, FeatureFlagSSHUseTeleport)
}

func (m *Module) useTeleportGlobally(ctx context.Context) (bool, error) {
	if m.config != nil && m.config.UseTeleport != nil {
		return *m.config.UseTeleport, nil
	}
	if m.featureFlags == nil {
		return false, nil
	}
	return m.featureFlags.IsEnabledGlobally(ctx, FeatureFlagSSHUseTeleport)
}

// useTeleportDirect selects the Teleport direct client options. The
// configuration takes precedence over the ssh_use_teleport_direct feature flag.
func (m *Module) useTeleportDirect(ctx workflow.Context) (bool, error) {
	version := workflow.GetVersion(ctx, "ssh_use_teleport_direct_config", workflow.DefaultVersion, 1)
	if version == 1 && m.config != nil {
		configured, err := m.config.GetUseTeleportDirect(ctx)
		if err != nil {
			return false, err
		}
		if configured != nil {
			return *configured, nil
		}
	}
	return m.featureFlags.IsEnabled(ctx, FeatureFlagSSHUseTeleportDirect)
}

// useTeleportDirectGlobally is the non-workflow counterpart of useTeleportDirect.
func (m *Module) useTeleportDirectGlobally(ctx context.Context) (bool, error) {
	if m.config != nil && m.config.UseTeleportDirect != nil {
		return *m.config.UseTeleportDirect, nil
	}
	if m.featureFlags == nil {
		return false, nil
	}
	return m.featureFlags.IsEnabledGlobally(ctx, FeatureFlagSSHUseTeleportDirect)
}

// tunnelUseTeleportGlobally selects whether SSH tunnels go through Teleport.
func (m *Module) tunnelUseTeleportGlobally(ctx context.Context) (bool, error) {
	if m.config != nil && m.config.TunnelUseTeleport != nil {
		return *m.config.TunnelUseTeleport, nil
	}
	if m.featureFlags == nil {
		return false, nil
	}
	return m.featureFlags.IsEnabledGlobally(ctx, FeatureFlagSSHTunnelUseTeleport)
}

// ExecuteResult is the Starlark type representing the result of an SSH command.
type ExecuteResult struct {
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exit_code"`
}

// Attrs makes ExecuteResult usable as a Starlark value.
func (r *ExecuteResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"stdout":    scriptrt.MakeStarValue("The standard output of the command.", r.Stdout),
		"stderr":    scriptrt.MakeStarValue("The standard error of the command.", r.Stderr),
		"exit_code": scriptrt.MakeStarValue("The exit code of the command.", r.ExitCode),
	}
}

// ExecuteCommand implements the command.CommandExecutor interface
func (m *Module) ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	// START: Deprecated block of code
	// This is only retained for backwards compatibility. The feature flag is now fetched in ResolveHostAddress().
	var useTeleport bool
	var err error
	v := workflow.GetVersion(ctx, "ssh_use_teleport_ff_v2", workflow.DefaultVersion, 2)
	switch v {
	case 1:
		useTeleport, err = m.useTeleport(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
		}
	}
	// END: Deprecated block of code

	hostInfo, err := m.resolveHostInfo(ctx, args.NodeID, args.Hostname, args.IP)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve host address: %w", err)
	}

	// Provide secrets
	secretNames := secrets.NamesFromEnvironment(args.Environment)
	if len(secretNames) > 0 {
		ctx = secrets.Provide(ctx, secretNames)
	}

	// Check if Teleport is enabled from feature flags
	v = workflow.GetVersion(ctx, "ssh_use_teleport_ff", workflow.DefaultVersion, 2)
	switch v {
	case 1, 2:
		useTeleport, err = m.useTeleport(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
		}
	}

	// Check if Teleport direct connection is enabled from feature flags
	clientOptionsName := clientOptionsNameDefault
	v = workflow.GetVersion(ctx, "ssh_use_teleport_direct_in_execute_command", workflow.DefaultVersion, 1)
	switch v {
	case 1:
		var useTeleportDirect bool
		useTeleportDirect, err = m.useTeleportDirect(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to determine whether to use Teleport direct connection: %w", err)
		}
		if useTeleportDirect {
			clientOptionsName = clientOptionsNameTeleportDirect
		}
	}

	bashEnv := environmentForResolvedHost(args.Environment, hostInfo.Host, args.NodeID, m.dialAddress)

	legacyBashArgs := bashActivityArgs{
		Host:              hostInfo.Host,
		Script:            fmt.Sprintf("%s %s", args.Command, strings.Join(args.Args, " ")),
		Env:               bashEnv,
		Timeout:           args.Timeout,
		ClientOptionsName: clientOptionsName,
		UseTeleport:       useTeleport,
		TeleportNodeID:    hostInfo.TeleportNodeID,
	}
	bashArgs := legacyBashArgs
	bashArgs.KeepDescendantsAlive = args.KeepDescendantsAlive
	bashArgs.CancellationGracePeriod = args.CancellationGracePeriod
	result, err := m.executeVersionedBash(ctx, executeCommandCancellationVersion, legacyBashArgs, bashArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to execute command via ssh: %w", err)
	}

	return &command.ExecuteCommandResult{
		ExitCode:  result.ExitCode,
		Stdout:    result.Stdout,
		Stderr:    result.Stderr,
		Artifacts: result.Artifacts,
	}, nil
}

// MCS maps many logical nodes to loopback SSH endpoints, or to one dial
// address, so the command must retain the canonical node identity after
// transport resolution. With a dial address, a call without a node ID names
// its host unless the script named the node itself, as it does without one.
func environmentForResolvedHost(environment map[string]string, host, nodeID, dialAddress string) map[string]string {
	if dialAddress != "" && nodeID == "" {
		if _, named := environment["MAESTRO_TARGET_NODE"]; named {
			return environment
		}
		nodeID = host
	}
	ip := net.ParseIP(host)
	if nodeID == "" || (dialAddress == "" && (ip == nil || !ip.IsLoopback())) {
		return environment
	}

	resolvedEnvironment := make(map[string]string, len(environment)+1)
	maps.Copy(resolvedEnvironment, environment)
	resolvedEnvironment["MAESTRO_TARGET_NODE"] = nodeID
	return resolvedEnvironment
}

// prioritizeHostAddresses determines the best host address to use for SSH connection.
// Priority: datacenterNode (IP then hostname) > provided IP > provided hostname
// However, when using Teleport, always use hostname over IP.
func prioritizeHostAddresses(node *noderegistry.DatacenterNode, hostname string, ip netip.Addr, useTeleport bool) (string, error) {
	// First priority: use datacenterNode if provided
	if node != nil {
		if useTeleport {
			return node.Hostname, nil
		}
		// Check if the node has an IP address and use it
		if node.IP.IsValid() {
			return node.IP.String(), nil
		}
		// Fall back to hostname from node registry
		if node.Hostname != "" {
			return node.Hostname, nil
		}
	}

	if useTeleport {
		return hostname, nil
	}

	// Second priority: use provided IP address if valid
	if ip.IsValid() {
		return ip.String(), nil
	}

	// Third priority: use provided hostname
	if hostname != "" {
		return hostname, nil
	}

	nodeID := "none"
	if node != nil {
		nodeID = fmt.Sprintf("nodeID=%s", node.DatacenterNodeID)
	}
	return "", fmt.Errorf("no valid host address found: nodeID=%s, hostname=%s, ip=%s", nodeID, hostname, ip.String())
}

// resolvedHostInfo contains resolved host address and optional teleport node ID.
type resolvedHostInfo struct {
	Host           string
	TeleportNodeID string
}

// resolveHostInfo determines the best host address to use for SSH connection and extracts
// the cached Teleport node ID from noderegistry if available.
// Priority: datacenterNode (IP then hostname) > provided IP > provided hostname
func (m *Module) resolveHostInfo(ctx workflow.Context, nodeID, hostname string, ip netip.Addr) (*resolvedHostInfo, error) {
	var useTeleport bool
	var err error
	v := workflow.GetVersion(ctx, "ssh_resolve_host_address_use_teleport", workflow.DefaultVersion, 1)
	switch v {
	case 1:
		useTeleport, err = m.useTeleport(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
		}
	}

	return m.resolveHostInfoForTransport(ctx, nodeID, hostname, ip, useTeleport)
}

// resolveHostInfoForTransport resolves the host for a transport the caller has
// already chosen, so an explicit connection strategy and the host address cannot disagree.
func (m *Module) resolveHostInfoForTransport(ctx workflow.Context, nodeID, hostname string, ip netip.Addr, useTeleport bool) (*resolvedHostInfo, error) {
	var err error
	var node *noderegistry.DatacenterNode
	// Lookup node if nodeID is provided
	if nodeID != "" {
		node, err = m.nodeRegistry.GetNode(ctx, nodeID)
		if err != nil {
			return nil, fmt.Errorf("failed to get node by ID: %w", err)
		}
	}

	host, err := prioritizeHostAddresses(node, hostname, ip, useTeleport)
	if err != nil {
		return nil, err
	}

	// Extract teleport node ID if available
	var teleportNodeID string
	if node != nil && node.Identifiers != nil {
		if teleportIdentifier, exists := node.Identifiers["teleport"]; exists && teleportIdentifier != nil {
			teleportNodeID = teleportIdentifier.SystemNodeID
		}
	}

	return &resolvedHostInfo{
		Host:           host,
		TeleportNodeID: teleportNodeID,
	}, nil
}

// ResolveHostAddress determines the best host address to use for SSH connection.
// Priority: datacenterNode (IP then hostname) > provided IP > provided hostname
func (m *Module) ResolveHostAddress(ctx workflow.Context, nodeID, hostname string, ip netip.Addr) (string, error) {
	info, err := m.resolveHostInfo(ctx, nodeID, hostname, ip)
	if err != nil {
		return "", err
	}
	return info.Host, nil
}

// CreateTunnel creates an SSH tunnel through the tunnel host to the target
func (m *Module) CreateTunnel(ctx context.Context, args TunnelArgs) (*Tunnel, error) {
	if m.sa == nil {
		return nil, fmt.Errorf("SSH activities not initialized")
	}
	if args.TunnelHost == "" {
		args.TunnelHost = m.sa.config.Jumpbox
	}
	if args.TunnelHostClusterID == "" {
		args.TunnelHostClusterID = m.sa.config.JumpboxClusterID
	}
	args.UseTeleport = false
	args.ClientOptionsName = clientOptionsNameDefault
	tunnelUseTeleport, err := m.tunnelUseTeleportGlobally(ctx)
	if err != nil {
		slog.WarnContext(ctx, "failed to determine whether to use Teleport, using native SSH tunnel", "error", err)
	} else {
		args.UseTeleport = tunnelUseTeleport
	}

	useTeleportDirect, err := m.useTeleportDirectGlobally(ctx)
	if err != nil {
		slog.WarnContext(ctx, "failed to determine whether to use Teleport direct connection, using default client options", "error", err)
	} else if useTeleportDirect {
		args.ClientOptionsName = clientOptionsNameTeleportDirect
	}

	// Look up cached teleport node ID if cluster ID is provided and teleport ID is not already set
	if args.UseTeleport {
		if args.TunnelHostClusterID != "" && args.TeleportNodeID == "" && m.nodeRegistry != nil {
			hostname := strings.Split(args.TunnelHost, ".")[0]
			node, err := m.nodeRegistry.GetNodeByHostnameCtx(ctx, args.TunnelHostClusterID, hostname)
			if err != nil {
				slog.WarnContext(ctx, "failed to get tunnel host node, will fall back to teleport API lookup", "host", args.TunnelHost, "clusterID", args.TunnelHostClusterID, "error", err)
			} else if node != nil && node.Identifiers != nil {
				if teleportIdentifier, exists := node.Identifiers["teleport"]; exists && teleportIdentifier != nil {
					args.TeleportNodeID = teleportIdentifier.SystemNodeID
					slog.InfoContext(ctx, "using cached teleport node ID for tunnel host", "teleportNodeID", args.TeleportNodeID)
				}
			}
		}
	}

	return m.sa.MakeTunnel(ctx, args)
}

// WriteFileArgs defines arguments for writing a file via SFTP.
type WriteFileArgs struct {
	NodeID     string         // Target Datacenter Node ID
	RemotePath string         // Destination path on remote host
	File       *scriptrt.File // File to transfer
}

// WriteFileResult contains the result of a file write operation.
type WriteFileResult struct {
	BytesWritten int64
}

// WriteFile writes a file to a remote host via SFTP.
func (m *Module) WriteFile(ctx workflow.Context, args WriteFileArgs) (*WriteFileResult, error) {
	hostInfo, err := m.resolveHostInfo(ctx, args.NodeID, "", netip.Addr{})
	if err != nil {
		return nil, fmt.Errorf("failed to resolve host address: %w", err)
	}
	useTeleport, err := m.useTeleport(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
	}

	result, err := m.writeFileFn(ctx, writeFileActivityArgs{
		Host:           hostInfo.Host,
		RemotePath:     args.RemotePath,
		File:           args.File,
		UseTeleport:    useTeleport,
		TeleportNodeID: hostInfo.TeleportNodeID,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to write file via SFTP: %w", err)
	}

	return &WriteFileResult{
		BytesWritten: result.BytesWritten,
	}, nil
}

// SSHClientHandle wraps an SSH client with cleanup function for use in activities.
type SSHClientHandle struct {
	Client *ssh.Client
	Close  func()
}

// MakeClientToHost creates an SSH client to the specified host. This is intended for use
// by activities that need direct SSH access (e.g., for setting up reverse tunnels).
// The returned handle must be closed when done.
func (m *Module) MakeClientToHost(ctx context.Context, host string, clientOptionsName string, teleportNodeID string) (*SSHClientHandle, error) {
	if m.sa == nil {
		return nil, fmt.Errorf("SSH activities not initialized")
	}

	useTeleport, err := m.useTeleportGlobally(ctx)
	if err != nil {
		// Log warning but don't fail - default to direct SSH
		slog.WarnContext(ctx, "failed to determine whether to use Teleport, using native SSH", "error", err)
		useTeleport = false
	}

	client, closeFunc, err := m.sa.makeClientToHost(ctx, host, clientOptionsName, useTeleport, teleportNodeID)
	if err != nil {
		return nil, err
	}

	return &SSHClientHandle{
		Client: client,
		Close:  closeFunc,
	}, nil
}

// ExecuteWith removes the repeated teleport-lookup + connect + defer-close
// boilerplate from every activity that needs a one-shot SSH session.
func (m *Module) ExecuteWith(ctx context.Context, host, clusterID string, fn func(client *ssh.Client) error) error {
	clientOptionsName := clientOptionsNameDefault
	useTeleportDirect, err := m.useTeleportDirectGlobally(ctx)
	if err != nil {
		slog.WarnContext(ctx, "failed to determine whether to use Teleport direct connection, using default client options", "error", err)
	} else if useTeleportDirect {
		clientOptionsName = clientOptionsNameTeleportDirect
	}

	teleportNodeID := m.resolveTeleportNodeID(ctx, clusterID, host)
	handle, err := m.MakeClientToHost(ctx, host, clientOptionsName, teleportNodeID)
	if err != nil {
		return err
	}
	defer handle.Close()
	return fn(handle.Client)
}

// resolveTeleportNodeID is a cache optimization: noderegistry may already have
// the teleport node ID, saving MakeClientToHost a slower Teleport API call.
func (m *Module) resolveTeleportNodeID(ctx context.Context, clusterID, host string) string {
	if m.nodeRegistry == nil {
		return ""
	}
	node, err := m.nodeRegistry.GetNodeByHostnameCtx(ctx, clusterID, host)
	if err != nil {
		slog.WarnContext(ctx, "noderegistry lookup failed, MakeClientToHost will use Teleport API", "host", host, "clusterID", clusterID, "error", err)
		return ""
	}
	if node == nil || node.Identifiers == nil {
		return ""
	}
	if id, ok := node.Identifiers["teleport"]; ok && id != nil {
		return id.SystemNodeID
	}
	return ""
}

// WaitForResponse implements the command.CommandExecutor interface
func (m *Module) WaitForResponse(ctx workflow.Context, args command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
	if args.NodeID == "" && args.Hostname == "" && !args.IP.IsValid() {
		return nil, fmt.Errorf("at least one of node_id, hostname, or ip must be provided")
	}
	if args.PollInterval <= 0 {
		return nil, fmt.Errorf("poll_interval must be positive")
	}
	if args.MaxDuration <= 0 {
		return nil, fmt.Errorf("max_duration must be positive")
	}
	if args.PollInterval > args.MaxDuration {
		return nil, fmt.Errorf("poll_interval (%v) cannot be greater than max_duration (%v)", args.PollInterval, args.MaxDuration)
	}

	startTime := workflow.Now(ctx)
	deadline := startTime.Add(args.MaxDuration)

	// Use poll interval as the timeout for each poll attempt.
	// If a poll hangs longer than the interval, we should timeout and try again
	// rather than blocking indefinitely. This prevents connection accumulation
	// when targets are unresponsive.
	pollTimeout := args.PollInterval

	var lastError string
	attempt := 0
	for {
		attempt++
		result, err := m.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:   args.NodeID,
			Hostname: args.Hostname,
			IP:       args.IP,
			Command:  "echo",
			Args:     []string{"test"},
			Timeout:  pollTimeout,
		})
		if err == nil && result.ExitCode == 0 {
			return &command.WaitForResponseResult{
				Reachable: true,
				Attempts:  attempt,
			}, nil
		}

		if err != nil {
			lastError = err.Error()
		} else {
			lastError = fmt.Sprintf("command exited with code %d", result.ExitCode)
		}

		if workflow.Now(ctx).After(deadline) {
			break
		}

		remainingTime := deadline.Sub(workflow.Now(ctx))
		sleepDuration := args.PollInterval
		if remainingTime < sleepDuration {
			sleepDuration = remainingTime
		}
		if sleepDuration > 0 {
			if err := workflow.Sleep(ctx, sleepDuration); err != nil {
				return nil, fmt.Errorf("sleep interrupted: %w", err)
			}
		}

		if workflow.Now(ctx).After(deadline) {
			break
		}
	}

	return &command.WaitForResponseResult{
		Reachable: false,
		Attempts:  attempt,
		LastError: lastError,
	}, nil
}

// WaitForSuccess implements the command.waitForSuccessExecutor interface.
func (m *Module) WaitForSuccess(ctx workflow.Context, args command.WaitForSuccessArgs) (*command.WaitForSuccessResult, error) {
	if args.NodeID == "" && args.Hostname == "" && !args.IP.IsValid() {
		return nil, fmt.Errorf("at least one of node_id, hostname, or ip must be provided")
	}
	if args.Command == "" {
		return nil, fmt.Errorf("command is required")
	}
	if args.PollInterval <= 0 {
		return nil, fmt.Errorf("poll_interval must be positive")
	}
	if args.MaxDuration <= 0 {
		return nil, fmt.Errorf("max_duration must be positive")
	}
	if args.PollInterval > args.MaxDuration {
		return nil, fmt.Errorf("poll_interval (%v) cannot be greater than max_duration (%v)", args.PollInterval, args.MaxDuration)
	}

	startTime := workflow.Now(ctx)
	deadline := startTime.Add(args.MaxDuration)
	pollTimeout := args.PollInterval

	var lastError string
	attempt := 0
	for {
		attempt++
		result, err := m.ExecuteCommand(ctx, command.ExecuteCommandArgs{
			NodeID:   args.NodeID,
			Hostname: args.Hostname,
			IP:       args.IP,
			Command:  args.Command,
			Timeout:  pollTimeout,
		})
		if err == nil && result.ExitCode == 0 {
			return &command.WaitForSuccessResult{
				Success:  true,
				Attempts: attempt,
				Result:   result,
			}, nil
		}

		if err != nil {
			lastError = err.Error()
		} else {
			lastError = fmt.Sprintf("command exited with code %d", result.ExitCode)
		}

		if workflow.Now(ctx).After(deadline) {
			break
		}

		remainingTime := deadline.Sub(workflow.Now(ctx))
		sleepDuration := args.PollInterval
		if remainingTime < sleepDuration {
			sleepDuration = remainingTime
		}
		if sleepDuration > 0 {
			if err := workflow.Sleep(ctx, sleepDuration); err != nil {
				return nil, fmt.Errorf("sleep interrupted: %w", err)
			}
		}

		if workflow.Now(ctx).After(deadline) {
			break
		}
	}

	return &command.WaitForSuccessResult{
		Success:   false,
		Attempts:  attempt,
		LastError: lastError,
	}, nil
}

// Doc returns the documentation for the SSH module.
func (m *Module) Doc() string {
	return "This module provides functionality for executing commands over SSH. " +
		"It supports authentication via ssh-agent, private key (with optional passphrase), or password. " +
		"Host key verification can be done using a known_hosts file or disabled (not recommended for untrusted networks)."
}

// StarTypes returns the Starlark types exposed by this module.
func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("Represents the result of an SSH command execution (stdout, stderr, exit_code).", &ExecuteResult{}),
	}
}

func executeActivityOptions(activityTimeout time.Duration, maximumAttempts int) []temporalutil.ActivityOption {
	var options []temporalutil.ActivityOption
	if activityTimeout > 0 {
		options = append(options, func(activityOptions *workflow.ActivityOptions) {
			activityOptions.StartToCloseTimeout = activityTimeout
			activityOptions.ScheduleToCloseTimeout = activityTimeout
		})
	}
	if maximumAttempts > 0 {
		options = append(options, temporalutil.WithActivityMaximumAttempts(int32(maximumAttempts)))
	}
	return options
}

// ToStarDict converts the module to its Starlark representation.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"execute": scriptrt.MakeStarFn(
			"Execute a command over SSH on the specified host. Returns an ExecuteResult.",
			[]scriptrt.Param{
				{Name: "host", Doc: "The target host (hostname or IP address) for the SSH command."},
				{Name: "command", Doc: "The command string to execute."},
				{Name: "cluster_id", Doc: "The cluster ID of the target host.", Optional: true, Default: ""},
				{Name: "env", Doc: "A dict of environment variables (string:string) to set for the command.", Optional: true, Default: map[string]string{}},
				{Name: "stdin", Doc: "Optional string content to pass to the command's standard input.", Optional: true, Default: ""},
				{Name: "node_id", Doc: "Optional node-registry identity used to resolve the transport host.", Optional: true, Default: ""},
				{Name: "activity_timeout", Doc: "Optional per-call Temporal activity budget such as 31m. Both start-to-close and schedule-to-close use this value.", Optional: true, Default: ""},
				{Name: "maximum_attempts", Doc: "Optional maximum Temporal activity attempts. Zero preserves the SSH module default; one disables retries.", Optional: true, Default: 0},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "An ExecuteResult object containing stdout, stderr, and exit_code."},
			},
			func(ctx workflow.Context, host string, command string, clusterID string, env map[string]string, stdin string, nodeID string, activityTimeout string, maximumAttempts int) (*ExecuteResult, error) {
				var activityTimeoutDuration time.Duration
				if activityTimeout != "" {
					var err error
					activityTimeoutDuration, err = time.ParseDuration(activityTimeout)
					if err != nil {
						return nil, fmt.Errorf("invalid activity_timeout format: %w", err)
					}
					if activityTimeoutDuration <= 0 {
						return nil, errors.New("activity_timeout must be positive")
					}
				}
				if maximumAttempts < 0 {
					return nil, errors.New("maximum_attempts must not be negative")
				}
				if maximumAttempts > math.MaxInt32 {
					return nil, fmt.Errorf("maximum_attempts must not exceed %d", math.MaxInt32)
				}
				useTeleport, err := m.useTeleport(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
				}
				transportHost := host
				teleportNodeID := ""
				clientOptionsName := clientOptionsNameDefault
				checkTeleportDirect := nodeID != ""
				if nodeID != "" {
					providedIP, parseErr := netip.ParseAddr(host)
					providedHostname := ""
					if parseErr != nil {
						providedHostname = host
					}
					hostInfo, resolveErr := m.resolveHostInfo(ctx, nodeID, providedHostname, providedIP)
					if resolveErr != nil {
						return nil, fmt.Errorf("failed to resolve SSH node: %w", resolveErr)
					}
					teleportNodeID = hostInfo.TeleportNodeID
					if host == nodeID {
						transportHost = hostInfo.Host
					}
				} else {
					v := workflow.GetVersion(ctx, "ssh_execute_cluster_id", workflow.DefaultVersion, 2)
					if v > workflow.DefaultVersion {
						if clusterID != "" && m.nodeRegistry != nil {
							node, lookupErr := m.nodeRegistry.GetNodeByHostname(ctx, clusterID, host)
							if lookupErr != nil {
								return nil, fmt.Errorf("failed to get node by hostname: %w", lookupErr)
							}
							if node != nil && node.Identifiers != nil {
								if teleportIdentifier, exists := node.Identifiers["teleport"]; exists && teleportIdentifier != nil {
									teleportNodeID = teleportIdentifier.SystemNodeID
								}
							}
						}
					}
					checkTeleportDirect = v > 1
				}
				if checkTeleportDirect {
					useTeleportDirect, directErr := m.useTeleportDirect(ctx)
					if directErr != nil {
						return nil, fmt.Errorf("failed to determine whether to use Teleport direct connection: %w", directErr)
					}
					if useTeleportDirect {
						clientOptionsName = clientOptionsNameTeleportDirect
					}
				}
				activityResult, err := m.executeFn(ctx, executeActivityArgs{
					Host:              transportHost,
					Command:           command,
					Env:               environmentForResolvedHost(env, transportHost, nodeID, m.dialAddress),
					Stdin:             stdin,
					ClientOptionsName: clientOptionsName,
					UseTeleport:       useTeleport,
					TeleportNodeID:    teleportNodeID,
				}, executeActivityOptions(activityTimeoutDuration, maximumAttempts)...).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("ssh.execute activity failed for module '%s': %w", m.name, err)
				}

				return &ExecuteResult{
					Stdout:   activityResult.Stdout,
					Stderr:   activityResult.Stderr,
					ExitCode: activityResult.ExitCode,
				}, nil
			},
		),
		"bash": scriptrt.MakeStarFn(
			"Execute a bash script (one-liner or multi-line) over SSH on the specified node. The script is passed via stdin to 'bash -s'. Returns an ExecuteResult.",
			[]scriptrt.Param{
				{Name: "host", Doc: "The target host (hostname or IP address) to execute the script on."},
				{Name: "script", Doc: "The Bash script string to execute."},
				{Name: "cluster_id", Doc: "The cluster ID of the target host.", Optional: true, Default: ""},
				{Name: "env", Doc: "A dict of environment variables (string:string) to set for the script.", Optional: true, Default: map[string]string{}},
				{Name: "connection_strategy", Doc: `The connection strategy to use for the SSH connection. Either 'native' or 'teleport'. If not provided, the strategy is determined by modules.ssh.use_teleport, falling back to the 'ssh_use_teleport' feature flag when the setting is absent.

Set this explicitly when a workflow needs to override that default.`, Optional: true, Default: ""},
				{Name: "client_options_name", Doc: "The name of the client options to use for the SSH connection. If not provided, the default client options are used.", Optional: true, Default: ""},
				{Name: "timeout", Doc: "Timeout duration as a string (e.g. '2m', '30s', '1h'). If not provided, no user timeout is applied. Instead, Temporal will timeout the activity based on the default timeout policy.", Optional: true, Default: ""},
				{Name: "keep_descendants_alive", Doc: "If true, only kill the wrapper processes (nohup, sg, sh, bash) on timeout, leaving spawned descendant processes running. If false (default), kill all descendants.", Optional: true, Default: false},
				{Name: "node_id", Doc: "Optional node-registry identity used to resolve the transport host.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "An ExecuteResult object containing stdout, stderr, and exit_code."},
			},
			func(ctx workflow.Context, host string, script string, clusterID string, env map[string]string, connectionStrategy string, clientOptionsName string, timeout string, keepdesc bool, nodeID string) (*ExecuteResult, error) {
				var timeoutDuration time.Duration
				if timeout != "" {
					var err error
					timeoutDuration, err = time.ParseDuration(timeout)
					if err != nil {
						return nil, fmt.Errorf("invalid timeout format: %w", err)
					}
				}

				secretNames := secrets.NamesFromEnvironment(env)
				if len(secretNames) > 0 {
					ctx = secrets.Provide(ctx, secretNames)
				}

				useTeleport := false
				v := workflow.GetVersion(ctx, "ssh_use_teleport_ff", workflow.DefaultVersion, 2)
				switch v {
				case 1:
					var err error
					useTeleport, err = m.useTeleport(ctx)
					if err != nil {
						return nil, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
					}
				case 2:
					switch connectionStrategy {
					case "":
						var err error
						useTeleport, err = m.useTeleport(ctx)
						if err != nil {
							return nil, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
						}
					case StarlarkConnectionStrategyNative:
						useTeleport = false
					case StarlarkConnectionStrategyTeleport:
						useTeleport = true
					default:
						return nil, fmt.Errorf("invalid connection strategy: %s", connectionStrategy)
					}
				}

				transportHost := host
				teleportNodeID := ""
				if nodeID != "" {
					providedIP, parseErr := netip.ParseAddr(host)
					providedHostname := ""
					if parseErr != nil {
						providedHostname = host
					}
					var hostInfo *resolvedHostInfo
					var resolveErr error
					if workflow.GetVersion(ctx, "ssh_bash_resolve_host_transport", workflow.DefaultVersion, 1) == 1 {
						hostInfo, resolveErr = m.resolveHostInfoForTransport(ctx, nodeID, providedHostname, providedIP, useTeleport)
					} else {
						hostInfo, resolveErr = m.resolveHostInfo(ctx, nodeID, providedHostname, providedIP)
					}
					if resolveErr != nil {
						return nil, fmt.Errorf("failed to resolve SSH node: %w", resolveErr)
					}
					teleportNodeID = hostInfo.TeleportNodeID
					if host == nodeID {
						transportHost = hostInfo.Host
					}
				} else {
					v = workflow.GetVersion(ctx, "ssh_bash_cluster_id", workflow.DefaultVersion, 1)
					if v != workflow.DefaultVersion {
						if clusterID != "" && m.nodeRegistry != nil {
							node, err := m.nodeRegistry.GetNodeByHostname(ctx, clusterID, host)
							if err != nil {
								return nil, fmt.Errorf("failed to get node by hostname: %w", err)
							}
							if node != nil && node.Identifiers != nil {
								if teleportIdentifier, exists := node.Identifiers["teleport"]; exists && teleportIdentifier != nil {
									teleportNodeID = teleportIdentifier.SystemNodeID
								}
							}
						}
					}
				}

				// Check if Teleport direct connection is enabled from feature flags
				if clientOptionsName == "" {
					v = workflow.GetVersion(ctx, "ssh_use_teleport_direct_in_bash", workflow.DefaultVersion, 1)
					switch v {
					case 1:
						useTeleportDirect, err := m.useTeleportDirect(ctx)
						if err != nil {
							return nil, fmt.Errorf("failed to determine whether to use Teleport direct connection: %w", err)
						}
						if useTeleportDirect {
							clientOptionsName = clientOptionsNameTeleportDirect
						}
					}
				}

				bashArgs := bashActivityArgs{
					Host:                 transportHost,
					Script:               script,
					Env:                  environmentForResolvedHost(env, transportHost, nodeID, m.dialAddress),
					Timeout:              timeoutDuration,
					KeepDescendantsAlive: keepdesc,
					ClientOptionsName:    clientOptionsName,
					UseTeleport:          useTeleport,
					TeleportNodeID:       teleportNodeID,
				}
				activityResult, err := m.executeVersionedBash(ctx, starlarkBashCancellationVersion, bashArgs, bashArgs)
				if err != nil {
					return nil, fmt.Errorf("ssh.bash activity failed for module '%s': %w", m.name, err)
				}

				return &ExecuteResult{
					Stdout:   activityResult.Stdout,
					Stderr:   activityResult.Stderr,
					ExitCode: activityResult.ExitCode,
				}, nil
			},
		),
		"write_file": scriptrt.MakeStarFn(
			"Write a file to a remote host via SFTP. Creates parent directories if needed.",
			[]scriptrt.Param{
				{Name: "host", Doc: "The target host (hostname or IP address) to write the file to."},
				{Name: "path", Doc: "The destination path on the remote host."},
				{Name: "file", Doc: "The File object to transfer."},
				{Name: "cluster_id", Doc: "The cluster ID of the target host.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "bytes_written", Doc: "Number of bytes written to the remote file."},
			},
			func(ctx workflow.Context, host string, path string, file *scriptrt.File, clusterID string) (int64, error) {
				teleportNodeID := ""
				v := workflow.GetVersion(ctx, "ssh_write_file_cluster_id", workflow.DefaultVersion, 1)
				if v != workflow.DefaultVersion {
					if clusterID != "" && m.nodeRegistry != nil {
						node, err := m.nodeRegistry.GetNodeByHostname(ctx, clusterID, host)
						if err != nil {
							return 0, fmt.Errorf("failed to get node by hostname: %w", err)
						}
						if node != nil && node.Identifiers != nil {
							if teleportIdentifier, exists := node.Identifiers["teleport"]; exists && teleportIdentifier != nil {
								teleportNodeID = teleportIdentifier.SystemNodeID
							}
						}
					}
				}

				// Check if Teleport direct connection is enabled from feature flags
				clientOptionsName := clientOptionsNameDefault
				v = workflow.GetVersion(ctx, "ssh_use_teleport_direct_in_write_file", workflow.DefaultVersion, 1)
				switch v {
				case 1:
					useTeleportDirect, err := m.useTeleportDirect(ctx)
					if err != nil {
						return 0, fmt.Errorf("failed to determine whether to use Teleport direct connection: %w", err)
					}
					if useTeleportDirect {
						clientOptionsName = clientOptionsNameTeleportDirect
					}
				}

				useTeleport := false
				if workflow.GetVersion(ctx, "ssh_write_file_use_teleport", workflow.DefaultVersion, 1) == 1 {
					var err error
					useTeleport, err = m.useTeleport(ctx)
					if err != nil {
						return 0, fmt.Errorf("failed to determine whether to use Teleport: %w", err)
					}
				}

				activityResult, err := m.writeFileFn(ctx, writeFileActivityArgs{
					Host:              host,
					RemotePath:        path,
					File:              file,
					ClientOptionsName: clientOptionsName,
					UseTeleport:       useTeleport,
					TeleportNodeID:    teleportNodeID,
				}).Get(ctx)
				if err != nil {
					return 0, fmt.Errorf("ssh.write_file activity failed for module '%s': %w", m.name, err)
				}

				return activityResult.BytesWritten, nil
			},
		),
	}
}
