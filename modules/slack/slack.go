// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ModuleConfig holds the configuration for the Slack module.
// Supports both webhook URLs (legacy) and Slack API with bot token.
type ModuleConfig struct {
	Default  string            `toml:"default"`   // Optional: default webhook URL or channel ID
	BotToken string            `toml:"bot_token"` // Optional: for Slack API mode
	Channels map[string]string `toml:"channels"`  // Can be webhook URLs or channel IDs
}

func isWebhookURL(value string) bool {
	return strings.HasPrefix(value, "http://") || strings.HasPrefix(value, "https://")
}

// Validate ensures that the Slack module configuration is valid.
func (mc ModuleConfig) Validate() error {
	if mc.Default == "" && len(mc.Channels) == 0 {
		return errors.New("slack module config must have at least a default webhook URL/channel ID or one channel")
	}

	// Check if any channel uses Slack API (channel IDs instead of webhook URLs)
	hasChannelIDs := mc.Default != "" && !isWebhookURL(mc.Default)

	// Check channels
	if !hasChannelIDs {
		for _, value := range mc.Channels {
			if !isWebhookURL(value) {
				hasChannelIDs = true
				break
			}
		}
	}

	// If using channel IDs (Slack API mode), bot_token is required
	if hasChannelIDs && mc.BotToken == "" {
		return errors.New("slack module config must have bot_token when using channel IDs (Slack API mode)")
	}

	return nil
}

// NewModule creates a new Slack module instance and registers the send_message activity.
func NewModule(mc *ModuleConfig, w worker.Worker) (*Module, error) {
	webhookURLs := make(map[string]struct{})
	allowWebhook := func(value string) {
		if isWebhookURL(value) {
			webhookURLs[value] = struct{}{}
		}
	}
	allowWebhook(mc.Default)
	for _, value := range mc.Channels {
		allowWebhook(value)
	}
	sa := &slackActivities{
		botToken:    mc.BotToken,
		webhookURLs: webhookURLs,
	}
	sm := &Module{
		defaultValue: mc.Default,
		botToken:     mc.BotToken,
		channels:     mc.Channels,
		webhookURLs:  webhookURLs,
	}
	sm.sendMessageFn = temporalutil.RegisterActivity(w, "slack", "send_message", sa.sendMessage, temporalutil.DefaultFastTimeout, temporalutil.WithQuickPollingRetryPolicy())
	sm.lookupUserByEmailFn = temporalutil.RegisterActivity(w, "slack", "lookup_user_by_email", sa.lookupUserByEmail, temporalutil.DefaultFastTimeout, temporalutil.WithQuickPollingRetryPolicy())
	return sm, nil
}

// Module is the Slack module. It sends messages and looks up users in one of
// two modes, chosen per channel by the configured value:
//
//   - Webhook mode: the channel value is an http(s) URL. Messages are POSTed to
//     it and threading is not supported.
//   - Slack API mode: the channel value is a channel ID and BotToken is set.
//     Threaded replies and user lookup by email are supported.
//
// Methods come in two forms. The workflow.Context methods (SendMessage,
// SendMessageToThread, ReplyToThread, LookupUserByEmail) run inside a Temporal
// workflow and dispatch through registered activities. The context.Context
// methods (SendMessageToThreadCtx, ReplyToThreadCtx, LookupUserByEmailCtx) send
// directly, for callers outside a workflow command sequence.
//
// A Module is built once by NewModule and its fields are not mutated afterward,
// so it is safe for concurrent use.
type Module struct {
	defaultValue string
	botToken     string
	channels     map[string]string
	webhookURLs  map[string]struct{}

	sendMessageFn       temporalutil.ExecuteActivityFunc[sendMessageArgs, sendMessageResult]
	lookupUserByEmailFn temporalutil.ExecuteActivityFunc[lookupUserByEmailArgs, lookupUserByEmailResult]
}

// LookupUserByEmail resolves a Slack user ID from an email address.
// Returns empty string if the lookup fails (non-fatal).
func (sm *Module) LookupUserByEmail(ctx workflow.Context, email string) (string, error) {
	if sm.botToken == "" || email == "" {
		return "", nil
	}
	result, err := sm.lookupUserByEmailFn(ctx, lookupUserByEmailArgs{Email: email}).Get(ctx)
	if err != nil {
		return "", err
	}
	return result.UserID, nil
}

func (sm *Module) Doc() string {
	return "This module provides functionality for interacting with Slack."
}

// resolveChannel looks up the channel configuration value from the channel name.
func (sm *Module) resolveChannel(channel string) (string, error) {
	if channel == "" {
		channel = sm.defaultValue
	}
	if channel == "" {
		return "", errors.New("channel parameter is required when default is not configured")
	}

	if channelConfig, ok := sm.channels[channel]; ok {
		return channelConfig, nil
	}
	if sm.botToken != "" {
		return channel, nil
	}
	return "", fmt.Errorf("channel %s is not configured", channel)
}

// SendMessage sends a message to the given Slack channel from a Temporal workflow context.
func (sm *Module) SendMessage(ctx workflow.Context, message string, channel string) error {
	channelConfig, err := sm.resolveChannel(channel)
	if err != nil {
		return err
	}

	args := sendMessageArgs{
		Message:      message,
		ChannelValue: channelConfig,
		IsWebhook:    isWebhookURL(channelConfig),
	}

	_, err = sm.sendMessageFn(ctx, args).Get(ctx)
	return err
}

// SendMessageToThread sends a message and returns the thread_ts for threading replies.
func (sm *Module) SendMessageToThread(ctx workflow.Context, message string, channel string) (string, error) {
	channelConfig, err := sm.resolveChannel(channel)
	if err != nil {
		return "", err
	}

	args := sendMessageArgs{
		Message:      message,
		ChannelValue: channelConfig,
		IsWebhook:    isWebhookURL(channelConfig),
	}

	result, err := sm.sendMessageFn(ctx, args).Get(ctx)
	if err != nil {
		return "", err
	}
	return result.ThreadTS, nil
}

// SendMessageToThreadCtx sends a message outside a workflow command sequence.
func (sm *Module) SendMessageToThreadCtx(ctx context.Context, message string, channel string) (string, error) {
	channelConfig, err := sm.resolveChannel(channel)
	if err != nil {
		return "", err
	}

	args := sendMessageArgs{
		Message:      message,
		ChannelValue: channelConfig,
		IsWebhook:    isWebhookURL(channelConfig),
	}

	result, err := sm.sendMessageDirect(ctx, args)
	if err != nil {
		return "", err
	}
	return result.ThreadTS, nil
}

// ReplyToThread sends a message as a reply to an existing thread.
func (sm *Module) ReplyToThread(ctx workflow.Context, message string, channel string, threadTS string) error {
	channelConfig, err := sm.resolveChannel(channel)
	if err != nil {
		return err
	}

	isWebhook := isWebhookURL(channelConfig)
	if isWebhook {
		return sm.SendMessage(ctx, message, channel)
	}

	args := sendMessageArgs{
		Message:      message,
		ChannelValue: channelConfig,
		ThreadTS:     threadTS,
		IsWebhook:    false,
		Broadcast:    false,
	}

	_, err = sm.sendMessageFn(ctx, args).Get(ctx)
	return err
}

// ReplyToThreadCtx sends a threaded reply outside a workflow command sequence.
func (sm *Module) ReplyToThreadCtx(ctx context.Context, message string, channel string, threadTS string) error {
	channelConfig, err := sm.resolveChannel(channel)
	if err != nil {
		return err
	}

	isWebhook := isWebhookURL(channelConfig)
	args := sendMessageArgs{
		Message:      message,
		ChannelValue: channelConfig,
		ThreadTS:     threadTS,
		IsWebhook:    isWebhook,
		Broadcast:    false,
	}
	if isWebhook {
		args.ThreadTS = ""
	}

	_, err = sm.sendMessageDirect(ctx, args)
	return err
}

// LookupUserByEmailCtx resolves a Slack user ID outside a workflow command sequence.
func (sm *Module) LookupUserByEmailCtx(ctx context.Context, email string) (string, error) {
	if sm.botToken == "" || email == "" {
		return "", nil
	}
	result, err := (&slackActivities{botToken: sm.botToken}).lookupUserByEmail(ctx, lookupUserByEmailArgs{Email: email})
	if err != nil {
		return "", err
	}
	return result.UserID, nil
}

func (sm *Module) sendMessageDirect(ctx context.Context, args sendMessageArgs) (*sendMessageResult, error) {
	return (&slackActivities{botToken: sm.botToken, webhookURLs: sm.webhookURLs}).send(ctx, slog.Default(), args)
}

func (sm *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"send_message": scriptrt.MakeStarFn(
			"Send a message to Slack.",
			[]scriptrt.Param{
				{Name: "message", Doc: "The message to send."},
				{Name: "channel", Doc: "The channel to send the message to.", Optional: true, Default: ""},
				{Name: "thread_ts", Doc: "The thread timestamp to reply to (for threaded messages).", Optional: true, Default: ""},
				{Name: "broadcast", Doc: "Whether to broadcast threaded replies to the channel (only applies when thread_ts is set).", Optional: true, Default: true},
				{Name: "use_thread_for_workflow", Doc: "Automatically manage threading per workflow and channel. When true, messages to the same channel in the same workflow will be threaded together.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "thread_ts", Doc: "The thread timestamp of the sent message (use this to reply in a thread)."},
			},
			sm.sendMessageFunc,
		),
	}
}

func (sm *Module) sendMessageFunc(t *starlark.Thread, message string, channel string, threadTS string, broadcast bool, useThreadForWorkflow bool) (string, error) {
	if strings.TrimSpace(message) == "" {
		return "", errors.New("message cannot be empty. Please provide a non-empty message to send to Slack")
	}

	// Get channel configuration (could be webhook URL or channel ID)
	var channelConfig string
	if channel == "" {
		// Use default if no channel specified
		if sm.defaultValue == "" {
			return "", errors.New("channel parameter is required when default is not configured. Please specify a channel or configure a default")
		}
		channelConfig = sm.defaultValue
	} else {
		// Look up channel in map
		var ok bool
		channelConfig, ok = sm.channels[channel]
		if !ok {
			// If not in map AND bot_token is configured (API mode available),
			// pass through directly and let Slack API validate
			if sm.botToken != "" {
				channelConfig = channel
			} else {
				return "", fmt.Errorf("channel %s is not configured. Please provide a valid channel or add it to the configuration", channel)
			}
		}
	}

	// Handle automatic workflow-based threading using thread local storage
	if useThreadForWorkflow && threadTS == "" {
		if localStorage, ok := scriptrt.GetThreadLocalStorage(t); ok {
			threadKey := fmt.Sprintf("slack_thread_%s", channel)
			if existingThreadTS := localStorage.Get(threadKey); existingThreadTS != nil {
				if ts, ok := existingThreadTS.(starlark.String); ok {
					threadTS = string(ts)
				}
			}
		}
	}

	// Detect if this is a webhook URL (legacy) or channel ID (Slack API)
	isWebhook := isWebhookURL(channelConfig)

	// Webhook mode doesn't support threading
	if threadTS != "" && isWebhook {
		return "", errors.New("threading is not supported with webhook URLs. Please use Slack API mode (channel IDs with bot_token)")
	}

	args := sendMessageArgs{
		Message:      message,
		ChannelValue: channelConfig,
		ThreadTS:     threadTS,
		IsWebhook:    isWebhook,
		Broadcast:    broadcast,
	}

	ctx, hasWorkflowCtx := scriptrt.TemporalWorkflowContextFromThread(t)
	if !hasWorkflowCtx {
		return "", errors.New("sendMessage requires a workflow context")
	}

	result, err := sm.sendMessageFn(ctx, args).Get(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to send message: %w", err)
	}

	if useThreadForWorkflow && result.ThreadTS != "" {
		if localStorage, ok := scriptrt.GetThreadLocalStorage(t); ok {
			threadKey := fmt.Sprintf("slack_thread_%s", channel)
			localStorage.Set(threadKey, starlark.String(result.ThreadTS))
		}
	}

	return result.ThreadTS, nil
}

// slackActivities defines the activities for the Slack module.
type slackActivities struct {
	botToken    string
	webhookURLs map[string]struct{}
}

type (
	sendMessageArgs struct {
		Message      string
		ChannelValue string // Either webhook URL (legacy) or channel ID (Slack API)
		ThreadTS     string // Optional: for threading (Slack API mode only)
		IsWebhook    bool   // True for webhook mode, false for Slack API mode
		Broadcast    bool   // Whether to broadcast threaded replies to channel (Slack API mode only)
	}
	sendMessageResult struct {
		ThreadTS string // Returns thread timestamp for replies (Slack API mode only)
	}
)

// sendLogger is satisfied by both the Temporal activity logger and *slog.Logger
// so the send path can run inside or outside a Temporal activity.
type sendLogger interface {
	Info(msg string, keyvals ...any)
	Error(msg string, keyvals ...any)
}

// sendMessage is the registered Temporal activity. It always runs inside an
// activity, so the activity-scoped logger is available here.
func (sa *slackActivities) sendMessage(ctx context.Context, args sendMessageArgs) (*sendMessageResult, error) {
	return sa.send(ctx, activity.GetLogger(ctx), args)
}

// send sends a message to Slack with an explicitly supplied logger. Callers
// outside a Temporal activity (sendMessageDirect) must pass their own logger
// because activity.GetLogger panics off an activity context.
func (sa *slackActivities) send(ctx context.Context, logger sendLogger, args sendMessageArgs) (*sendMessageResult, error) {
	// Validate message content
	if strings.TrimSpace(args.Message) == "" {
		logger.Error("Empty message content")
		return nil, temporal.NewNonRetryableApplicationError(
			"message cannot be empty. Please provide a non-empty message to send to Slack.",
			"ValidationError",
			nil,
		)
	}

	// Route to appropriate handler based on mode
	if args.IsWebhook {
		return sa.sendMessageWebhook(ctx, logger, args)
	}
	return sa.sendMessageAPI(ctx, args)
}

// sendMessageWebhook sends a message using webhook URL (legacy mode)
func (sa *slackActivities) sendMessageWebhook(ctx context.Context, logger sendLogger, args sendMessageArgs) (*sendMessageResult, error) {
	// Validate in the activity so existing workflows keep the same command sequence.
	// Caller-supplied channel values must not introduce new HTTP destinations.
	if _, allowed := sa.webhookURLs[args.ChannelValue]; !allowed {
		return nil, temporal.NewNonRetryableApplicationError(
			"webhook destination must be configured in the Slack module",
			"ValidationError",
			nil,
		)
	}
	payload := map[string]string{"text": args.Message}
	jsonPayload, err := json.Marshal(payload)
	if err != nil {
		logger.Error("Failed to marshal payload", "error", err)
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to marshal payload. Please ensure the message content is valid.",
			"MarshalingError",
			err,
		)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", args.ChannelValue, bytes.NewBuffer(jsonPayload))
	if err != nil {
		// URL parse errors can include the secret-bearing webhook path.
		logger.Error("Failed to create HTTP request")
		return nil, temporal.NewNonRetryableApplicationError(
			"failed to create HTTP request. Please check the webhook URL.",
			"HTTPRequestCreationError",
			nil,
		)
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{
		Transport: otelhttp.NewTransport(nil),
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	resp, err := client.Do(req)
	if err != nil {
		// Transport errors include the URL; only retain safe error identities.
		safeErr := errors.New("network or TLS failure")
		switch {
		case errors.Is(err, context.Canceled):
			safeErr = context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			safeErr = context.DeadlineExceeded
		}
		logger.Error("Failed to send HTTP request", "host", req.URL.Hostname(), "error", safeErr)
		return nil, fmt.Errorf("failed to send HTTP request: %w", safeErr)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		logger.Error("Non-OK HTTP status", "status_code", resp.StatusCode)
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("failed to send message to Slack, status code: %d. Please verify the webhook URL and ensure Slack is reachable.", resp.StatusCode),
			"SlackError",
			nil,
		)
	}

	logger.Info("Message sent successfully to Slack via webhook", "status_code", resp.StatusCode)
	return &sendMessageResult{}, nil
}

// sendMessageAPI sends a message using Slack API (new mode)
func (sa *slackActivities) sendMessageAPI(ctx context.Context, args sendMessageArgs) (*sendMessageResult, error) {
	return sa.sendMessageAPIWithURL(ctx, args, "https://slack.com/api/chat.postMessage")
}

// sendMessageAPIWithURL is a testable version that accepts a custom URL
func (sa *slackActivities) sendMessageAPIWithURL(ctx context.Context, args sendMessageArgs, apiURL string) (*sendMessageResult, error) {
	// Build Slack API payload
	payload := map[string]interface{}{
		"channel": args.ChannelValue,
		"text":    args.Message,
	}
	if args.ThreadTS != "" {
		payload["thread_ts"] = args.ThreadTS
		payload["reply_broadcast"] = args.Broadcast
	}

	jsonPayload, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal payload: %w", err)
	}

	// Create request to Slack API
	req, err := http.NewRequestWithContext(ctx, "POST", apiURL, bytes.NewBuffer(jsonPayload))
	if err != nil {
		return nil, fmt.Errorf("failed to create HTTP request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", sa.botToken))

	client := &http.Client{
		Transport: otelhttp.NewTransport(nil),
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send HTTP request: %w", err)
	}
	defer resp.Body.Close()

	// Parse Slack API response
	var slackResp struct {
		OK    bool   `json:"ok"`
		Error string `json:"error,omitempty"`
		TS    string `json:"ts"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&slackResp); err != nil {
		return nil, fmt.Errorf("failed to decode Slack response: %w", err)
	}

	if !slackResp.OK {
		return nil, fmt.Errorf("slack API error: %s", slackResp.Error)
	}

	return &sendMessageResult{ThreadTS: slackResp.TS}, nil
}

type (
	lookupUserByEmailArgs struct {
		Email string
	}
	lookupUserByEmailResult struct {
		UserID string
	}
)

// lookupUserByEmail calls Slack's users.lookupByEmail API to resolve a user ID from an email.
func (sa *slackActivities) lookupUserByEmail(ctx context.Context, args lookupUserByEmailArgs) (*lookupUserByEmailResult, error) {
	return sa.lookupUserByEmailWithURL(ctx, args, "https://slack.com/api/users.lookupByEmail")
}

func (sa *slackActivities) lookupUserByEmailWithURL(ctx context.Context, args lookupUserByEmailArgs, apiURL string) (*lookupUserByEmailResult, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", apiURL+"?email="+args.Email, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", sa.botToken))

	client := &http.Client{
		Transport: otelhttp.NewTransport(nil),
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	var slackResp struct {
		OK    bool   `json:"ok"`
		Error string `json:"error,omitempty"`
		User  struct {
			ID string `json:"id"`
		} `json:"user"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&slackResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}
	if !slackResp.OK {
		return &lookupUserByEmailResult{}, nil
	}
	return &lookupUserByEmailResult{UserID: slackResp.User.ID}, nil
}
