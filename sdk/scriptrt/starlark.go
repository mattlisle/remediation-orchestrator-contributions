// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"iter"
	"reflect"
	"runtime"
	"strings"
	"sync"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type StarDict map[string]StarValue

func (d StarDict) Functions() map[string]StarFn {
	functions := make(map[string]StarFn)
	for name, value := range wfutil.Iterate(d) {
		if fn, ok := value.(StarFn); ok {
			functions[name] = fn
		}
	}
	return functions
}

func (d StarDict) Constants() map[string]StarValue {
	values := make(map[string]StarValue)
	for name, value := range wfutil.Iterate(d) {
		if _, ok := value.(StarFn); !ok {
			values[name] = value
		}
	}
	return values
}

// StarValue is a wrapped Starlark value interface that is used to
// generate both the API documentation and the Starlark values at
// runtime. Use MakeStarFn() and MakeStarValue() to generate
// StarValue implementations.
type StarValue interface {
	// StarType returns the Starlark type name.
	StarType(rt *Runtime) (string, error)

	// ReflectType returns the Go reflection type.
	ReflectType() reflect.Type

	// Doc returns the docstring for this Starlark value.
	Doc() string

	// ToStarValue returns the Starlark value.
	ToStarValue(rt *Runtime, name string) (starlark.Value, error)

	json.Marshaler
}

// HasAttrs is the interface that modules must implement for custom
// Starlark struct types.
type HasAttrs interface {
	Attrs() StarDict
}

type StarType interface {
	StarValue
	HasAttrs
}

type StarFn interface {
	StarValue
	Params(rt *Runtime) ([]ArgType, error)
	Returns(rt *Runtime) ([]ArgType, error)
}

type StarModule struct {
	Name      string
	Doc       string
	Functions map[string]StarFn
	Constants map[string]StarValue
	Types     map[string]StarType
}

// SourceLocation represents a source code location for IDE/LSP integration.
type SourceLocation struct {
	File string `json:"file"`
	Line int    `json:"line"`
}

// HasSourceLocation is an optional interface that StarValue implementations
// can implement to provide source location metadata.
type HasSourceLocation interface {
	SourceLocation() SourceLocation
}

// Param describes a function parameter.
type Param struct {
	Name     string
	Doc      string
	Optional bool
	Default  any
	// Deprecated supports only cluster_id to preserve legacy calls during its removal.
	Deprecated bool
}

// Return describes a function return type.
type Return struct {
	Name string
	Doc  string
}

type starFn struct {
	doc                     string
	params                  []Param
	returns                 []Return
	gofn                    reflect.Value
	allowedDuringValidation bool
}

// StarFnOption configures a Starlark function binding.
type StarFnOption func(*starFn)

// AllowDuringValidation marks a binding as safe while collecting script metadata.
func AllowDuringValidation() StarFnOption {
	return func(fn *starFn) {
		fn.allowedDuringValidation = true
	}
}

func (s *starFn) SourceLocation() SourceLocation {
	pc := s.gofn.Pointer()
	fn := runtime.FuncForPC(pc)
	if fn == nil {
		return SourceLocation{}
	}
	file, line := fn.FileLine(pc)
	return SourceLocation{File: file, Line: line}
}

func (s *starFn) StarType(rt *Runtime) (string, error) {
	return "function", nil
}

func (s *starFn) ReflectType() reflect.Type {
	return s.gofn.Type()
}

func (s *starFn) Doc() string {
	return s.doc
}

func implicitStarFnParamCount(fnType reflect.Type) int {
	if fnType.In(0) == reflect.TypeFor[workflow.Context]() &&
		fnType.NumIn() > 1 &&
		fnType.In(1) == reflect.TypeFor[*starlark.Thread]() {
		return 2
	}
	return 1
}

func (s *starFn) Params(rt *Runtime) ([]ArgType, error) {
	if s.gofn.Type().NumIn() == 0 || (s.gofn.Type().In(0) != reflect.TypeFor[*starlark.Thread]() && s.gofn.Type().In(0) != reflect.TypeFor[workflow.Context]()) {
		return nil, fmt.Errorf("expected a starlark thread or workflow.Context as the first param in go function")
	}

	implicitParams := implicitStarFnParamCount(s.gofn.Type())

	nDeprecated := 0
	for _, p := range s.params {
		if p.Deprecated {
			nDeprecated++
		}
	}

	// Keep one compatibility parameter so callers only need to distinguish the
	// original signature from one shortened signature.
	if nDeprecated > 1 {
		return nil, fmt.Errorf("at most one Deprecated param is allowed, got %d", nDeprecated)
	}

	if len(s.params)-nDeprecated != s.gofn.Type().NumIn()-implicitParams {
		return nil, fmt.Errorf("expected %d non-deprecated params, got %d", s.gofn.Type().NumIn()-implicitParams, len(s.params)-nDeprecated)
	}

	optionalPosStart := len(s.params)
	for i, param := range s.params {
		if param.Name == "" {
			return nil, fmt.Errorf("param %d must have a name", i)
		}

		if param.Doc == "" {
			return nil, fmt.Errorf("param %s must have a doc string", param.Name)
		}

		if param.Deprecated && param.Optional {
			return nil, fmt.Errorf("param %s: Deprecated and Optional are mutually exclusive", param.Name)
		}

		if param.Deprecated && param.Name != "cluster_id" {
			return nil, fmt.Errorf("param %s: Deprecated is only supported for cluster_id", param.Name)
		}

		if param.Optional && optionalPosStart == len(s.params) {
			optionalPosStart = i
		} else if optionalPosStart != len(s.params) && !param.Optional && !param.Deprecated {
			return nil, fmt.Errorf("optional params must come after required params")
		}
	}

	goArgIndex := make([]int, len(s.params))
	goArgIdx := 0
	for i, p := range s.params {
		goArgIndex[i] = goArgIdx
		if !p.Deprecated {
			goArgIdx++
		}
	}

	for i := optionalPosStart; i < len(s.params); i++ {
		paramType := s.gofn.Type().In(goArgIndex[i] + implicitParams)

		if s.params[i].Default == nil {
			isFunction := paramType == reflect.TypeFor[*starlark.Function]()
			isCallable := paramType == reflect.TypeOf((*starlark.Callable)(nil)).Elem()

			if !isFunction && !isCallable {
				return nil, fmt.Errorf("optional param %s must have a default value", s.params[i].Name)
			}

			if isFunction {
				s.params[i].Default = (*starlark.Function)(nil)
			}
		} else {
			defaultType := reflect.TypeOf(s.params[i].Default)
			if !defaultType.AssignableTo(paramType) {
				return nil, fmt.Errorf("default value for param %s with type %s is not assignable to function param type %s", s.params[i].Name, defaultType, paramType)
			}
		}
	}

	paramTypes := make([]ArgType, 0)
	for i, param := range s.params {
		if param.Deprecated {
			paramTypes = append(paramTypes, ArgType{
				Name:       param.Name,
				Type:       "any",
				Doc:        param.Doc,
				Deprecated: true,
			})
			continue
		}
		t := s.gofn.Type().In(goArgIndex[i] + implicitParams)

		starType, err := toStarType(rt, t.String())
		if err != nil {
			return nil, fmt.Errorf("couldn't convert param %s with type %s to starlark type: %w", param.Name, t.String(), err)
		}

		paramTypes = append(paramTypes, ArgType{
			Name:        param.Name,
			Type:        starType,
			Doc:         param.Doc,
			Optional:    param.Optional,
			ReflectType: t,
			Default:     param.Default,
		})
	}

	return paramTypes, nil
}

func (s *starFn) Returns(rt *Runtime) ([]ArgType, error) {
	if s.gofn.Type().NumOut() < 1 {
		return nil, fmt.Errorf("expected at least 1 output in go function for the error, got %d", s.gofn.Type().NumOut())
	}

	if s.gofn.Type().Out(s.gofn.Type().NumOut()-1) != reflectErrType {
		return nil, fmt.Errorf("expected last output in go function to be an error type, got %s", s.gofn.Type().Out(s.gofn.Type().NumOut()-1))
	}

	if len(s.returns) != s.gofn.Type().NumOut()-1 {
		return nil, fmt.Errorf("expected %d output params, got %d", s.gofn.Type().NumOut()-1, len(s.returns))
	}

	for i, ret := range s.returns {
		if ret.Name == "" {
			return nil, fmt.Errorf("output %d must have a name", i)
		}

		if ret.Doc == "" {
			return nil, fmt.Errorf("output %s must have a doc string", ret.Name)
		}
	}

	returnTypes := make([]ArgType, 0)
	for i, ret := range s.returns {
		t := s.gofn.Type().Out(i)

		starType, err := toStarType(rt, t.String())
		if err != nil {
			return nil, fmt.Errorf("couldn't convert output %s with type %s to starlark type: %w", ret.Name, t.String(), err)
		}

		returnTypes = append(returnTypes, ArgType{
			Name:        ret.Name,
			Doc:         ret.Doc,
			Type:        starType,
			ReflectType: t,
		})
	}

	return returnTypes, nil
}

func (s *starFn) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("starFn is not serializable")
}

func (s *starFn) ToStarValue(rt *Runtime, name string) (starlark.Value, error) {
	paramTypes, err := s.Params(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get param types: %w", err)
	}

	requiredParams := make([]ArgType, 0)
	optionalParams := make([]ArgType, 0)

	for _, param := range paramTypes {
		// All sessions of the Runtime share the built-in, so a Starlark default
		// must not change after one session uses it.
		if v, ok := param.Default.(starlark.Value); ok && param.Default != (*starlark.Function)(nil) {
			v.Freeze()
		}
		if param.Optional {
			optionalParams = append(optionalParams, param)
		} else {
			requiredParams = append(requiredParams, param)
		}
	}

	return makeStarFnWithKwargs(rt, name, s.gofn, requiredParams, optionalParams, s.allowedDuringValidation), nil
}

// MakeStarFn creates a builtin Starlark function from a Go function.
//
//   - The first parameter of the Go function must be a *starlark.Thread or workflow.Context.
//   - A callback whose first parameter is workflow.Context may optionally receive
//     *starlark.Thread as its second parameter when it must invoke a Starlark callback.
//   - The Go function must return an error type.
//   - Parameter docs must be provided for all parameters, excluding the thread, and in the order that they are defined.
//   - Optional parameters must come after required parameters.
//   - Optional parameters must provide default values except for the *starlark.Function type.
//   - Return docs must be provided for all returns, excluding the error, and in the order that they are defined.
func MakeStarFn(doc string, params []Param, out []Return, fn interface{}, opts ...StarFnOption) *starFn {
	gofn := reflect.ValueOf(fn)

	if gofn.Kind() != reflect.Func {
		panic(fmt.Errorf("fn is not a function"))
	}

	// Validate parameter names to ensure they're not Python reserved keywords
	if err := ValidateParams(params); err != nil {
		panic(fmt.Errorf("invalid parameter name in function definition: %w", err))
	}

	starFn := &starFn{doc: doc, gofn: gofn, params: params, returns: out}
	for _, opt := range opts {
		opt(starFn)
	}
	return starFn
}

// docStarFn is a StarFn implementation for documentation-only builtins
// that don't have a backing Go function (e.g., param).
type docStarFn struct {
	doc     string
	params  []ArgType
	returns []ArgType
}

func (d *docStarFn) StarType(_ *Runtime) (string, error)   { return "function", nil }
func (d *docStarFn) ReflectType() reflect.Type             { return nil }
func (d *docStarFn) Doc() string                           { return d.doc }
func (d *docStarFn) Params(_ *Runtime) ([]ArgType, error)  { return d.params, nil }
func (d *docStarFn) Returns(_ *Runtime) ([]ArgType, error) { return d.returns, nil }
func (d *docStarFn) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("docStarFn is not serializable")
}

func (d *docStarFn) ToStarValue(_ *Runtime, _ string) (starlark.Value, error) {
	return starlark.None, nil
}

// docStarValue is a StarValue implementation for documentation-only constants
// that don't have a backing Go value (e.g., core Starlark module constants like time.second).
type docStarValue struct {
	doc      string
	starType string
}

func (d *docStarValue) StarType(_ *Runtime) (string, error) { return d.starType, nil }
func (d *docStarValue) ReflectType() reflect.Type           { return nil }
func (d *docStarValue) Doc() string                         { return d.doc }
func (d *docStarValue) ToStarValue(_ *Runtime, _ string) (starlark.Value, error) {
	return starlark.None, nil
}

func (d *docStarValue) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("docStarValue is not serializable")
}

type genericStarValue struct {
	reflectType reflect.Type
	value       reflect.Value
	doc         string
	srcLoc      SourceLocation
}

func (s *genericStarValue) SourceLocation() SourceLocation {
	return s.srcLoc
}

func (s *genericStarValue) StarType(rt *Runtime) (string, error) {
	if s.reflectType == reflect.TypeOf(starlark.None) {
		return "none", nil
	}
	return toStarType(rt, s.reflectType.String())
}

func (s *genericStarValue) ReflectType() reflect.Type {
	return s.reflectType
}

func (s *genericStarValue) Doc() string {
	return s.doc
}

func (s *genericStarValue) ToStarValue(rt *Runtime, name string) (starlark.Value, error) {
	return toStarValueWithName(rt, s.value, name)
}

func (s *genericStarValue) MarshalJSON() ([]byte, error) {
	return marshalStarJSON(s.value.Interface())
}

// Cache source locations to avoid resolving caller file and line for every value binding.
// Entries are bounded by compiled Go call sites and remain valid for the process lifetime.
var sourceLocationsByPC sync.Map

// MakeStarValue creates a Starlark value for non-function types.
func MakeStarValue(doc string, value any) *genericStarValue {
	var srcLoc SourceLocation
	var pcs [1]uintptr
	if runtime.Callers(2, pcs[:]) > 0 {
		if cached, ok := sourceLocationsByPC.Load(pcs[0]); ok {
			srcLoc = cached.(SourceLocation)
		} else {
			frame, _ := runtime.CallersFrames([]uintptr{pcs[0]}).Next()
			srcLoc = SourceLocation{File: frame.File, Line: frame.Line}
			sourceLocationsByPC.Store(pcs[0], srcLoc)
		}
	}

	v := reflect.ValueOf(value)
	if !v.IsValid() {
		return &genericStarValue{doc: doc, reflectType: reflect.TypeOf(starlark.None), value: v, srcLoc: srcLoc}
	}
	t := v.Type()

	if t.Kind() == reflect.Func {
		panic(fmt.Errorf("cannot use MakeStarValue() for functions. use MakeStarFn() instead."))
	}

	return &genericStarValue{doc: doc, reflectType: t, value: v, srcLoc: srcLoc}
}

type customStarType struct {
	starType     string
	realStarType string // this is used when renaming the star type, since we need to map the real star type to the star type
	reflectType  reflect.Type
	doc          string
	attrs        map[string]StarValue
	srcLoc       SourceLocation
}

func (s *customStarType) SourceLocation() SourceLocation {
	return s.srcLoc
}

func (s *customStarType) StarType(rt *Runtime) (string, error) {
	return s.starType, nil
}

func (s *customStarType) ReflectType() reflect.Type {
	return s.reflectType
}

func (s *customStarType) Doc() string {
	return s.doc
}

func (s *customStarType) ToStarValue(rt *Runtime, name string) (starlark.Value, error) {
	// This is only used to capture information about the type and is never used to
	// store the value.
	return starlark.None, fmt.Errorf("customStarType does not implement ToStarValue()")
}

func (s *customStarType) MarshalJSON() ([]byte, error) {
	// This is only used to capture information about the type and is never used to
	// store the value.
	return nil, fmt.Errorf("customStarType is not serializable")
}

func (s *customStarType) Attrs() StarDict {
	return s.attrs
}

func MakeStarType(doc string, star any) *customStarType {
	return makeStarTypeInternal(doc, star, 2)
}

func MakeStarTypeWithName(doc string, star any, name string) *customStarType {
	st := makeStarTypeInternal(doc, star, 2)
	st.starType = name
	return st
}

func makeStarTypeInternal(doc string, star any, callerSkip int) *customStarType {
	reflectType := reflect.TypeOf(star)
	if reflectType.Kind() == reflect.Ptr {
		reflectType = reflectType.Elem()
	}

	if reflectType.Kind() == reflect.Func {
		panic(fmt.Errorf("cannot use MakeStarType() for functions. use MakeStarFn() instead."))
	}

	typeStr := reflectType.String()
	pkgName := strings.Split(typeStr, ".")[0]
	starType := strings.Split(typeStr, ".")[1]
	starType = pkgName + "." + strings.ToUpper(starType[:1]) + starType[1:]

	attrs := StarDict{}
	if hasAttrs, ok := star.(HasAttrs); ok {
		attrs = hasAttrs.Attrs()
	}

	var srcLoc SourceLocation
	if _, file, line, ok := runtime.Caller(callerSkip); ok {
		srcLoc = SourceLocation{File: file, Line: line}
	}

	return &customStarType{
		starType:     starType,
		realStarType: starType,
		reflectType:  reflectType,
		doc:          doc,
		attrs:        attrs,
		srcLoc:       srcLoc,
	}
}

// GetStarType gets the StarType associated with the passed in `starType` string. The passed in
// `starType` string can either be:
// - The "general" type, such as "jirasm.Request".
// - The "specific" type, such as "jirasm_laz.Request".
// - The "real" type, such as "integration.MockRequest". (currently only used in mocked modules)
// All of the above will return the same StarType.
func (rt *Runtime) GetStarType(starType string) (StarType, error) {
	byName := rt.starTypeCache()
	if star, ok := byName[starType]; ok {
		return star, nil
	}

	return nil, fmt.Errorf("unknown or unregistered star type %q. register with MakeStarType().", starType)
}

func (rt *Runtime) starTypeCache() map[string]*customStarType {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.starTypesByName != nil {
		return rt.starTypesByName
	}

	// Published maps are immutable. Build a new map so concurrent readers can
	// continue using the previous cache without mu.
	byName := make(map[string]*customStarType, 3*len(rt.starTypes))
	for specificName, star := range wfutil.Iterate(rt.starTypes) {
		for _, name := range [...]string{specificName, star.starType, star.realStarType} {
			if _, exists := byName[name]; !exists {
				byName[name] = star
			}
		}
	}
	rt.starTypesByName = byName
	return byName
}

type hasSequence interface {
	Sequence() iter.Seq[reflect.Value]
}

type ListIterator[T any] struct {
	seq iter.Seq[reflect.Value]
}

func (li *ListIterator[T]) Sequence() iter.Seq[reflect.Value] {
	return li.seq
}

func NewListIterator[T any](seq iter.Seq[T]) *ListIterator[T] {
	var newSeq iter.Seq[reflect.Value] = func(yield func(reflect.Value) bool) {
		for val := range seq {
			if !yield(reflect.ValueOf(val)) {
				break
			}
		}
	}
	return &ListIterator[T]{seq: newSeq}
}
