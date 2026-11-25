// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package llm provides a Starlark module that exposes LLM chat to workflow
// scripts. It also owns all model/capability resolution -- the underlying
// sdk/llmclient.Service is a connection-only executor.
//
// Consumer modules should use the types defined here (Message, ChatArgs,
// ChatResult) rather than importing sdk/llmclient directly.
package llm

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/llmclient"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const ModuleName = "llm"

// Message represents a single message in a chat conversation.
type Message = llmclient.Message

// ChatResult is the result returned from a Chat call.
type ChatResult = llmclient.ChatResult

// ChatArgs is the per-invocation input to Chat / ChatFromWorkflow.
// Capability and Model control which model ladder is used; the module
// resolves them into the underlying llmclient.ChatArgs internally.
type ChatArgs struct {
	Messages   []Message `json:"messages"`
	CallerName string    `json:"caller_name"`
	Capability string    `json:"capability,omitempty"`
	Model      string    `json:"model,omitempty"`
}

// Module wraps an sdk/llmclient.Service together with the capability/model
// resolution policy loaded from [modules.llm].
type Module struct {
	cfg     ModuleConfig
	service *llmclient.Service
}

// NewModule builds the underlying llm.Service from the connection-only
// portion of cfg and retains the rest for per-invocation ChatArgs resolution.
func NewModule(cfg ModuleConfig, workerName string, w worker.Worker) (*Module, error) {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid llm module config: %w", err)
	}
	service, err := llmclient.NewService(&llmclient.Config{APIKey: cfg.APIKey, BaseURL: cfg.BaseURL}, workerName, w)
	if err != nil {
		return nil, err
	}
	return &Module{cfg: cfg, service: service}, nil
}

func (m *Module) Doc() string {
	return "Send messages to an LLM through a configured chat-completions endpoint."
}

// Chat resolves the capability/model ladder and invokes the LLM service.
func (m *Module) Chat(ctx context.Context, args ChatArgs) (*ChatResult, error) {
	return m.service.Chat(ctx, m.buildClientArgs(args))
}

// ChatFromWorkflow is the workflow-side equivalent of Chat.
func (m *Module) ChatFromWorkflow(ctx workflow.Context, args ChatArgs) (*ChatResult, error) {
	return m.service.ChatFromWorkflow(ctx, m.buildClientArgs(args))
}

func (m *Module) buildClientArgs(args ChatArgs) llmclient.ChatArgs {
	return m.cfg.BuildChatArgs(llmclient.ChatArgs{
		Messages:   args.Messages,
		CallerName: args.CallerName,
	}, args.Capability, args.Model)
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"chat": scriptrt.MakeStarFn(
			"Send a message to the LLM and get a response.",
			[]scriptrt.Param{
				{Name: "message", Doc: "The message to send to the LLM"},
				{Name: "capability", Doc: "Capability ladder name (e.g. 'fast_cheap', 'standard', 'high_reasoning').", Optional: true, Default: ""},
				{Name: "model", Doc: "Model ID to try first.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "response", Doc: "The LLM's response"},
			},
			func(wctx workflow.Context, message, capability, model string) (string, error) {
				result, err := m.ChatFromWorkflow(wctx, ChatArgs{
					Messages:   []Message{{Role: "user", Content: message}},
					CallerName: "llm.chat",
					Capability: capability,
					Model:      model,
				})
				if err != nil {
					return "", err
				}
				return result.Response, nil
			},
		),
	}
}
