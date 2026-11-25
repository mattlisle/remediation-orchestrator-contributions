// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starlarkutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// replFileOptions extends the shared fileOptions with LoadBindsGlobally so that
// load() names are written back into the REPL globals dict after execution.
var replFileOptions = &syntax.FileOptions{
	Set:               true,
	Recursion:         true,
	LoadBindsGlobally: true,
}

const replPrintCaptureLocalKey = "repl-print-capture"

// IsREPLPrintCaptureEnabled reports whether the thread routes print output to a REPL response.
func IsREPLPrintCaptureEnabled(t *starlark.Thread) bool {
	enabled, _ := t.Local(replPrintCaptureLocalKey).(bool)
	return enabled && t.Print != nil
}

// REPLSession runs Starlark code for REPL environments. Built-ins called from
// REPL code act on one session that has no script, so a REPL cannot register
// workflows or entrypoints.
type REPLSession struct {
	rt     *Runtime
	logger *slog.Logger

	tms []ThreadModifier

	// session is the session that built-ins called from REPL code get. It has
	// no script, so a workflow or entrypoint registration returns an error.
	session *Session

	depScriptLoader *dependencyScriptLoader

	globals     starlark.StringDict
	initialized bool
}

func NewREPLSession(rt *Runtime, scriptSource ScriptSource, tms ...ThreadModifier) *REPLSession {
	s := &REPLSession{
		rt:      rt,
		logger:  rt.logger.With("session", "repl"),
		tms:     tms,
		globals: make(starlark.StringDict),
	}
	if scriptSource != nil {
		s.depScriptLoader = newDependencyScriptLoader()
		s.depScriptLoader.source = scriptSource
	}
	return s
}

// initialize sets up the REPL environment with builtins and modules
func (s *REPLSession) initialize() error {
	s.session = &Session{rt: s.rt, logger: s.logger}

	// Set up builtins and modules
	builtIns, err := s.constructBuiltIns()
	if err != nil {
		return fmt.Errorf("error loading builtins: %w", err)
	}

	// Initialize globals with builtins
	s.globals = builtIns
	s.initialized = true

	return nil
}

type REPLOptions struct {
	tms           []ThreadModifier
	extraBuiltins map[string]*starlark.Builtin
}

type REPLExecuteOption func(ro *REPLOptions)

func WithREPLThreadModifiers(extraTms ...ThreadModifier) REPLExecuteOption {
	return func(ro *REPLOptions) {
		ro.tms = append(ro.tms, extraTms...)
	}
}

func WithExtraBuiltin(name string, fn *starlark.Builtin) REPLExecuteOption {
	return func(ro *REPLOptions) {
		if ro.extraBuiltins == nil {
			ro.extraBuiltins = make(map[string]*starlark.Builtin)
		}
		ro.extraBuiltins[name] = fn
	}
}

// Execute evaluates code and returns the last expression's value and the output of the print statements.
func (s *REPLSession) Execute(code string, reo ...REPLExecuteOption) (starlark.Value, string, error) {
	if !s.initialized {
		if err := s.initialize(); err != nil {
			return nil, "", fmt.Errorf("failed to initialize REPL session: %w", err)
		}
	}

	// Process REPL execute options
	opts := &REPLOptions{}
	for _, option := range reo {
		option(opts)
	}

	var output strings.Builder

	thread := s.getThread()
	// Override thread.Print so print() calls from loaded modules (which use the
	// thread's Print function rather than the REPL globals' print builtin) are
	// also captured in the output buffer.
	thread.Print = func(_ *starlark.Thread, msg string) {
		output.WriteString(msg)
		output.WriteString("\n")
	}
	thread.SetLocal(replPrintCaptureLocalKey, true)

	for _, tm := range s.tms {
		tm(thread)
	}

	// Apply extra thread modifiers from options
	for _, tm := range opts.tms {
		tm(thread)
	}

	s.globals["print"] = starlark.NewBuiltin("print", func(thread *starlark.Thread, fn *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		output.WriteString(replPrint(args, kwargs))
		return starlark.None, nil
	})

	// Add extra builtins from options
	for name, fn := range wfutil.Iterate(opts.extraBuiltins) {
		s.globals[name] = fn
	}

	code = preprocessREPLInput(code)

	file, err := replFileOptions.Parse("repl.star", code, syntax.RetainComments)
	if err != nil {
		return nil, "", fmt.Errorf("error parsing code: %w", err)
	}

	// Track function definitions (pass the thread to access ThreadLocalStorage)
	s.trackFunctionDefinitions(file, code, thread)

	var resultVal starlark.Value
	if expr := soleExpr(file); expr != nil {
		// Single expression case:  Evaluate directly.
		resultVal, err = starlark.EvalExprOptions(replFileOptions, thread, expr, s.globals)
		if err != nil {
			return nil, "", fmt.Errorf("error evaluating code: %w", err)
		}

		if resultVal != starlark.None {
			output.WriteString(formatStarlarkValue(resultVal, 0))
		}
	} else {
		// Multi-statement case: Use ExecREPLChunk.
		err = starlark.ExecREPLChunk(file, thread, s.globals)
		if err != nil {
			return nil, "", fmt.Errorf("error evaluating code: %w", err)
		}
	}

	if output.Len() == 0 && resultVal == starlark.None {
		output.WriteString("None")
	}

	return resultVal, output.String(), nil
}

func soleExpr(f *syntax.File) syntax.Expr {
	if len(f.Stmts) == 1 {
		if stmt, ok := f.Stmts[0].(*syntax.ExprStmt); ok {
			return stmt.X
		}
	}
	return nil
}

// preprocessREPLInput transforms IPython-style `expr?` into `help(expr)`.
// Keywords that are not valid expressions (like `load`) are handled specially.
func preprocessREPLInput(code string) string {
	trimmed := strings.TrimSpace(code)
	if strings.HasSuffix(trimmed, "?") {
		expr := strings.TrimSpace(strings.TrimSuffix(trimmed, "?"))
		if expr == "load" {
			return `print("load(\"script.star\", \"name\") — import an exported name from an uploaded script")`
		}
		if expr != "" {
			return fmt.Sprintf("help(%s)", expr)
		}
	}
	return code
}

// constructBuiltIns returns a copy of the Runtime's shared built-ins with help
// and the REPL session, which functions that REPL code defines carry.
func (s *REPLSession) constructBuiltIns() (starlark.StringDict, error) {
	shared, err := s.rt.sharedBuiltIns()
	if err != nil {
		return nil, err
	}
	builtIns := maps.Clone(shared)
	builtIns["help"] = MakeHelpBuiltin(s.rt)
	builtIns[sessionPredeclaredKey] = sessionValue{s.session}
	return builtIns, nil
}

// getThread creates a new thread for REPL execution
func (s *REPLSession) getThread() *starlark.Thread {
	t := &starlark.Thread{
		Print: func(thread *starlark.Thread, msg string) {
			s.logger.Info(msg, slog.String("session", "repl"))
		},
	}
	if s.depScriptLoader != nil {
		loader := s.depScriptLoader
		stubSession := &Session{
			rt:              s.rt,
			logger:          s.logger,
			script:          &Script{Name: "<repl>"},
			entrypoints:     make(map[string]*Entrypoint),
			workflows:       make(map[string]*Workflow),
			depScriptLoader: loader,
		}
		t.Load = func(thread *starlark.Thread, scriptName string) (starlark.StringDict, error) {
			return loader.Load(stubSession, thread, scriptName)
		}
	}
	return t
}

// Reset clears the session state, keeping only the builtin modules
func (s *REPLSession) Reset() error {
	s.initialized = false
	s.globals = make(starlark.StringDict)
	return s.initialize()
}

// GetGlobalNames returns a list of all global names defined in the session
func (s *REPLSession) GetGlobalNames() []string {
	if !s.initialized {
		return nil
	}

	names := workflow.DeterministicKeys(s.globals)
	return slices.DeleteFunc(names, func(name string) bool { return name == sessionPredeclaredKey })
}

// GetCompletions returns the module list in JSON format for autocompletion.
// Only the builtins carry members; use GetModuleCompletions for the rest.
func (s *REPLSession) GetCompletions() (string, error) {
	if !s.initialized {
		if err := s.initialize(); err != nil {
			return "", fmt.Errorf("failed to initialize REPL session: %w", err)
		}
	}

	docs, err := JSONDocIndexGenerator()(s.rt, s.rt.StarModules())
	if err != nil {
		return "", fmt.Errorf("failed to generate module docs: %w", err)
	}
	return docs, nil
}

// moduleCompletionsPageBytes is half the Temporal query response limit, leaving
// room for the JSON string escaping applied to the response.
const moduleCompletionsPageBytes = 1_000_000

// GetModuleCompletions returns one page of a module's documentation in JSON
// format, starting at the item index cursor.
func (s *REPLSession) GetModuleCompletions(moduleName string, cursor int) (string, error) {
	if !s.initialized {
		if err := s.initialize(); err != nil {
			return "", fmt.Errorf("failed to initialize REPL session: %w", err)
		}
	}

	doc, err := JSONModuleDocPageGenerator(moduleName, cursor, moduleCompletionsPageBytes)(s.rt, s.rt.StarModules())
	if err != nil {
		return "", fmt.Errorf("failed to generate module doc: %w", err)
	}
	return doc, nil
}

// GetSessionVariables returns the current session's user-defined variables as JSON.
func (s *REPLSession) GetSessionVariables() (string, error) {
	if !s.initialized {
		if err := s.initialize(); err != nil {
			return "", fmt.Errorf("failed to initialize REPL session: %w", err)
		}
	}

	variables := make(map[string]interface{})

	initialBuiltins, err := s.constructBuiltIns()
	if err != nil {
		return "", fmt.Errorf("failed to get initial builtins: %w", err)
	}

	// Find variables that are in current globals but not in initial builtins
	for name, value := range s.globals {
		if _, wasBuiltin := initialBuiltins[name]; wasBuiltin {
			continue
		}

		// Skip built-in functions that might have been added during execution
		if value.Type() == "builtin_function_or_method" {
			continue
		}

		// Skip modules (they're structs with specific patterns)
		if _, isStruct := value.(*starlarkstruct.Struct); isStruct {
			continue
		}

		// This is a user-defined variable
		variables[name] = map[string]interface{}{
			"type":  value.Type(),
			"value": value.String(),
		}
	}

	jsonBytes, err := json.Marshal(variables)
	if err != nil {
		return "", fmt.Errorf("failed to marshal session variables: %w", err)
	}

	return string(jsonBytes), nil
}

// replPrint simulates the behavior of the REPL's print function.
func replPrint(args starlark.Tuple, kwargs []starlark.Tuple) string {
	var sb strings.Builder

	// Process positional arguments
	for i, arg := range args {
		if i > 0 {
			sb.WriteString(" ")
		}
		sb.WriteString(formatStarlarkValue(arg, 0)) // Use formatStarlarkValue, indent 0
	}

	// Process keyword arguments
	for i, kwarg := range kwargs {
		if i > 0 || len(args) > 0 {
			sb.WriteString(" ")
		}

		key := kwarg[0].String() // Keys are always strings
		val := kwarg[1]

		sb.WriteString(key)
		sb.WriteString("=")
		sb.WriteString(formatStarlarkValue(val, 0)) // Use formatStarlarkValue, indent 0
	}

	sb.WriteString("\n") // REPL print always adds a newline
	return sb.String()
}

// trackFunctionDefinitions extracts and stores function source in TLS for use by agent module
func (s *REPLSession) trackFunctionDefinitions(file *syntax.File, code string, thread *starlark.Thread) {
	for _, stmt := range file.Stmts {
		if defStmt, ok := stmt.(*syntax.DefStmt); ok {
			funcName := defStmt.Name.Name
			funcSource := starlarkutil.ExtractFunctionSourceFromDef(defStmt, code)
			if funcSource != "" {
				if tls, ok := GetThreadLocalStorage(thread); ok {
					tls.SetFunctionSource(funcName, funcSource)
				}
			}
		}
	}
}
