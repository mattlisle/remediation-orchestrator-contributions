// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package kv

import (
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Module exposes a generic, tenant-scoped durable key-value store to Starlark.
type Module struct {
	activities *Activities
	getFn      temporalutil.ExecuteActivityFunc[GetArgs, GetResult]
	setFn      temporalutil.ExecuteActivityFunc[SetArgs, OpResult]
	existsFn   temporalutil.ExecuteActivityFunc[ExistsArgs, ExistsResult]
	deleteFn   temporalutil.ExecuteActivityFunc[DeleteArgs, OpResult]
	listFn     temporalutil.ExecuteActivityFunc[ListArgs, ListResult]
}

// NewModule creates the kv module and registers its activities on the worker.
func NewModule(w worker.Worker, pool *pgxpool.Pool) *Module {
	m := &Module{activities: NewActivities(pool)}
	if w != nil {
		m.getFn = temporalutil.RegisterActivity(w, "kv", "get", m.activities.Get, temporalutil.DefaultFastTimeout)
		m.existsFn = temporalutil.RegisterActivity(w, "kv", "exists", m.activities.Exists, temporalutil.DefaultFastTimeout)
		m.setFn = temporalutil.RegisterActivity(w, "kv", "set", m.activities.Set, temporalutil.DefaultFastTimeout)
		m.deleteFn = temporalutil.RegisterActivity(w, "kv", "delete", m.activities.Delete, temporalutil.DefaultFastTimeout)
		m.listFn = temporalutil.RegisterActivity(w, "kv", "list", m.activities.List, temporalutil.DefaultFastTimeout)
	}
	return m
}

// Doc implements scriptrt.Module.
func (m *Module) Doc() string {
	return "kv is a durable, tenant-scoped key-value store. Values are grouped into case-sensitive collections; use stable lowercase names such as sync_state. Use for sync state and small mappings. get/exists read, set upserts, delete removes, list pages through a collection by key prefix."
}

// StarTypes implements scriptrt.Module.
func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("KV Get Result", &GetResult{}),
		scriptrt.MakeStarType("KV Exists Result", &ExistsResult{}),
		scriptrt.MakeStarType("KV Operation Result", &OpResult{}),
		scriptrt.MakeStarType("KV List Result", &ListResult{}),
	}
}

// ToStarDict implements scriptrt.Module.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"get": scriptrt.MakeStarFn(
			"Get a value by collection and key.",
			[]scriptrt.Param{
				{Name: "collection", Doc: "The case-sensitive collection (namespace) to read from."},
				{Name: "key", Doc: "The key to read."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "Result with .value and .found."}},
			func(ctx workflow.Context, collection, key string) (*GetResult, error) {
				return m.getFn(ctx, GetArgs{Collection: collection, Key: key}).Get(ctx)
			},
		),
		"exists": scriptrt.MakeStarFn(
			"Report whether a value is stored at collection and key.",
			[]scriptrt.Param{
				{Name: "collection", Doc: "The case-sensitive collection (namespace) to read from."},
				{Name: "key", Doc: "The key to test."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "Result with .exists."}},
			func(ctx workflow.Context, collection, key string) (*ExistsResult, error) {
				return m.existsFn(ctx, ExistsArgs{Collection: collection, Key: key}).Get(ctx)
			},
		),
		"set": scriptrt.MakeStarFn(
			"Store a value at collection and key (idempotent upsert, last write wins). The value may be any JSON-serializable value (string, number, bool, dict, or list).",
			[]scriptrt.Param{
				{Name: "collection", Doc: "The case-sensitive collection (namespace) to write to."},
				{Name: "key", Doc: "The key to write."},
				{Name: "value", Doc: "The value to store (string, number, bool, dict, or list)."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "Result with .success."}},
			func(ctx workflow.Context, collection, key string, value starlark.Value) (*OpResult, error) {
				goVal, err := scriptrt.FromStarValue(value)
				if err != nil {
					return nil, fmt.Errorf("kv: set %s/%s: %w", collection, key, err)
				}
				raw, err := json.Marshal(goVal)
				if err != nil {
					return nil, fmt.Errorf("kv: set %s/%s: encode value: %w", collection, key, err)
				}
				return m.setFn(ctx, SetArgs{Collection: collection, Key: key, Value: raw}).Get(ctx)
			},
		),
		"delete": scriptrt.MakeStarFn(
			"Delete the value at collection and key. Deleting a missing key succeeds.",
			[]scriptrt.Param{
				{Name: "collection", Doc: "The case-sensitive collection (namespace) to delete from."},
				{Name: "key", Doc: "The key to delete."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "Result with .success."}},
			func(ctx workflow.Context, collection, key string) (*OpResult, error) {
				return m.deleteFn(ctx, DeleteArgs{Collection: collection, Key: key}).Get(ctx)
			},
		),
		"list": scriptrt.MakeStarFn(
			"List one page of key/value pairs in a collection whose key starts with prefix (empty prefix lists all), ordered by key. Pages are capped by item count; if a result is too large, retry with a smaller limit. Pass the returned .next_cursor as `after` to fetch the next page, and stop when .next_cursor is empty.",
			[]scriptrt.Param{
				{Name: "collection", Doc: "The case-sensitive collection (namespace) to list."},
				{Name: "prefix", Doc: "Key prefix to match.", Optional: true, Default: ""},
				{Name: "limit", Doc: "Maximum items per page (0 or above the cap uses the cap of 1000).", Optional: true, Default: 0},
				{Name: "after", Doc: "Resume listing strictly after this key (use a prior page's .next_cursor).", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "result", Doc: "Result with .items ([{key, value, updated_at}]), .count, and .next_cursor."}},
			func(ctx workflow.Context, collection, prefix string, limit int, after string) (*ListResult, error) {
				return m.listFn(ctx, ListArgs{Collection: collection, Prefix: prefix, Limit: limit, After: after}).Get(ctx)
			},
		),
	}
}
