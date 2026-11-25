// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"

	startime "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/time"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

var (
	_ HasAttrs = &someStructType{}
	_ HasAttrs = &someNestedStructType{}
)

type someStructType struct {
	SomeString someStringType
	Other      string
}

func (s *someStructType) Attrs() StarDict {
	return StarDict{
		"some_string": MakeStarValue("Some string.", s.SomeString),
		"other":       MakeStarValue("Other.", s.Other),
	}
}

type someNestedStructType struct {
	Something string
	Other     *someStructType
}

func (s *someNestedStructType) Attrs() StarDict {
	return StarDict{
		"something": MakeStarValue("Something.", s.Something),
		"other":     MakeStarValue("Other.", s.Other),
	}
}

type someStringType string

type someIntType int

type someFloatType float64

type someBoolType bool

func TestBigIntegerConversion(t *testing.T) {
	positive := new(big.Int).Lsh(big.NewInt(1), 80)
	negative := new(big.Int).Neg(positive)
	for _, original := range []*big.Int{positive, negative, nil} {
		value, err := MakeStarValue("", original).ToStarValue(nil, "result")
		if err != nil {
			t.Fatal(err)
		}
		if original == nil {
			if value != starlark.None {
				t.Fatalf("nil integer became %v", value)
			}
			continue
		}
		integer, ok := value.(starlark.Int)
		if !ok || integer.BigInt().Cmp(original) != 0 {
			t.Fatalf("got %v, want %v", value, original)
		}
		roundTrip, err := FromStarValue(value)
		if err != nil || !reflect.DeepEqual(roundTrip, original) {
			t.Fatalf("round trip = %v, %v", roundTrip, err)
		}
	}
}

func TestRuntime_ToStarValue(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("Some struct.", &someStructType{}))
	rt.registerStarType("scriptrt", MakeStarType("Some nested struct.", &someNestedStructType{}))
	rt.registerStarType("scriptrt", MakeStarType("Some string type.", someStringType("")))
	rt.registerStarType("scriptrt", MakeStarType("Some int type.", someIntType(5)))
	rt.registerStarType("scriptrt", MakeStarType("Some float type.", someFloatType(5.5)))
	rt.registerStarType("scriptrt", MakeStarType("Some bool type.", someBoolType(true)))

	someInt := 5
	someFloat := 5.5
	someString := "hello"
	someStringAlias := someStringType(someString)
	someBool := true
	someTime := time.Now()
	someList := starlark.NewList([]starlark.Value{
		starlark.MakeInt(someInt),
	})
	someDict := starlark.NewDict(0)
	someDict.SetKey(starlark.String(someString), starlark.MakeInt(someInt))

	someStruct := &someStructType{SomeString: someStringAlias, Other: someString}
	someAttrs := make(map[string]starlark.Value)
	for k, v := range someStruct.Attrs() {
		starVal, err := v.ToStarValue(rt, k)
		if err != nil {
			t.Fatalf("failed to convert some struct attr %q to starlark value: %v", k, err)
		}
		someAttrs[k] = starVal
	}
	someWrappedStruct := newWrapperStruct(someStruct, "scriptrt.SomeStructType", someAttrs)

	someNestedStruct := &someNestedStructType{Something: someString, Other: someStruct}
	someNestedAttrs := make(map[string]starlark.Value)
	for k, v := range someNestedStruct.Attrs() {
		starVal, err := v.ToStarValue(rt, "")
		if err != nil {
			t.Fatalf("failed to convert some nested struct attr %q to starlark value: %v", k, err)
		}
		someNestedAttrs[k] = starVal
	}
	someNestedWrappedStruct := newWrapperStruct(someNestedStruct, "scriptrt.SomeNestedStructType", someNestedAttrs)
	someNestedWithNil := &someNestedStructType{Something: someString}
	someNestedWithNilWrapped := newWrapperStruct(someNestedWithNil, "scriptrt.SomeNestedStructType", map[string]starlark.Value{
		"something": starlark.String(someString),
		"other":     starlark.None,
	})

	intSeq := func(yield func(int) bool) { yield(someInt) }
	intIter, err := makeListIterator(rt, NewListIterator(intSeq).Sequence(), "iterator[int]")
	if err != nil {
		t.Fatalf("failed to make int list iterator: %v", err)
	}
	intPtrSeq := func(yield func(*int) bool) { yield(&someInt) }
	intPtrIter, err := makeListIterator(rt, NewListIterator(intPtrSeq).Sequence(), "iterator[int]")
	if err != nil {
		t.Fatalf("failed to make int pointer list iterator: %v", err)
	}
	structSeq := func(yield func(*someStructType) bool) { yield(someStruct) }
	structIter, err := makeListIterator(rt, NewListIterator(structSeq).Sequence(), "iterator[scriptrt.SomeStructType]")
	if err != nil {
		t.Fatalf("failed to make some struct list iterator: %v", err)
	}

	testCases := []struct {
		val                  any
		want                 starlark.Value
		skipJSON             bool
		onlyJSON             bool
		starTypeNameOverride string
	}{
		{val: nil, want: starlark.None, skipJSON: true},
		{val: someInt, want: starlark.MakeInt(someInt)},
		{val: int32(someInt), want: starlark.MakeInt(someInt)},
		{val: int64(someInt), want: starlark.MakeInt(someInt)},
		{val: &someInt, want: starlark.MakeInt(someInt)},
		{val: someFloat, want: starlark.Float(someFloat)},
		{val: float32(someFloat), want: starlark.Float(someFloat)},
		{val: float64(someFloat), want: starlark.Float(someFloat)},
		{val: &someFloat, want: starlark.Float(someFloat)},
		{val: someString, want: starlark.String(someString)},
		{val: &someString, want: starlark.String(someString)},
		{val: someBool, want: starlark.Bool(true)},
		{val: &someBool, want: starlark.Bool(true)},
		{val: someTime, want: startime.Time(someTime)},
		{val: &someTime, want: startime.Time(someTime), skipJSON: true},
		{val: (*time.Time)(nil), want: starlark.None, skipJSON: true},
		{val: []int{someInt}, want: someList},
		{val: []int32{int32(someInt)}, want: someList},
		{val: []int64{int64(someInt)}, want: someList},
		{val: []*int{&someInt}, want: someList},
		// This behavior is useful because it means that structs don't need to instantiate every list possible when
		// being serialized and turned back into a Starlark value
		{val: nil, want: starlark.NewList([]starlark.Value{}), onlyJSON: true, starTypeNameOverride: "list[int]"},
		{val: map[string]int{someString: someInt}, want: someDict},
		{val: map[string]int32{someString: int32(someInt)}, want: someDict},
		{val: map[string]int64{someString: int64(someInt)}, want: someDict},
		{val: map[string]*int{someString: &someInt}, want: someDict},
		{val: someStruct, want: someWrappedStruct},
		{val: someNestedStruct, want: someNestedWrappedStruct},
		{val: someNestedWithNil, want: someNestedWithNilWrapped},
		{val: []*someNestedStructType{someNestedStruct}, want: starlark.NewList([]starlark.Value{someNestedWrappedStruct})},
		{val: map[string]any{someString: someInt}, want: someDict},
		// we can't use someList here because the when json sees the any type
		// it will make numbers floats, not ints. So some parts of the test will fail.
		{val: []any{someString}, want: starlark.NewList([]starlark.Value{starlark.String(someString)})},
		{val: NewListIterator(intSeq), want: intIter, skipJSON: true},
		{val: NewListIterator(intPtrSeq), want: intPtrIter, skipJSON: true},
		{val: NewListIterator(structSeq), want: structIter, skipJSON: true},
		{val: someStringAlias, want: starlark.String(someString)},
		{val: &someStringAlias, want: starlark.String(someString)},
		{val: someIntType(someInt), want: starlark.MakeInt(someInt)},
		{val: someFloatType(someFloat), want: starlark.Float(someFloat)},
		{val: someBoolType(someBool), want: starlark.Bool(someBool)},
	}

	for i, tt := range testCases {
		t.Run(fmt.Sprintf("Go to Starlark case %d: %s", i, tt.want), func(t *testing.T) {
			if tt.onlyJSON {
				t.Skip()
			}

			got, err := toStarValue(rt, reflect.ValueOf(tt.val))
			if err != nil {
				t.Fatalf("failed to convert to starlark value: %v", err)
			}

			if !reflect.DeepEqual(got, tt.want) {
				if wantIter, ok := tt.want.(starlark.Iterable); ok {
					gotIter, ok := got.(starlark.Iterable)
					if !ok {
						t.Fatalf("got %v, want iterable %v", got, tt.want)
					}
					assertIterEqual(t, gotIter, wantIter)
				} else {
					t.Fatalf("got %v, want %v", got, tt.want)
				}
			}
		})

		t.Run(fmt.Sprintf("Go to JSON to Starlark case %d: %s", i, tt.want), func(t *testing.T) {
			if tt.skipJSON {
				t.Skip()
			}

			at := &ArgType{}

			b, err := marshalStarJSON(tt.val)
			if err != nil {
				t.Fatalf("failed to marshal value: %v", err)
			}

			var jsonVal interface{}
			if err = json.Unmarshal(b, &jsonVal); err != nil {
				t.Fatalf("failed to unmarshal value: %v", err)
			}

			starType := tt.starTypeNameOverride
			if starType == "" {
				starType, err = toStarType(rt, reflect.TypeOf(tt.val).String())
				if err != nil {
					t.Fatalf("failed to get star type: %v", err)
				}
			}

			got, err := at.toStarValue(rt, starType, jsonVal)
			if err != nil {
				t.Fatalf("failed to convert from JSON to starlark value: %v", err)
			}

			if !reflect.DeepEqual(got, tt.want) {
				if wantList, ok := tt.want.(*starlark.List); ok {
					gotList, ok := got.(*starlark.List)
					if !ok {
						t.Fatalf("got %v, want %v", got, tt.want)
					}
					if wantList.Len() != gotList.Len() {
						t.Fatalf("got list length %d, want %d", gotList.Len(), wantList.Len())
					}
					for j := range wantList.Len() {
						assertStructEqual(t, gotList.Index(j), wantList.Index(j))
					}
				} else if wantTime, ok := tt.want.(startime.Time); ok {
					gotTime, ok := got.(startime.Time)
					if !ok {
						t.Fatalf("got %v, want %v", got, tt.want)
					}
					if gotTime.String() != wantTime.String() {
						t.Fatalf("got time %v, want %v", gotTime, wantTime)
					}
				} else if _, ok := tt.want.(starlark.HasAttrs); ok {
					assertStructEqual(t, got, tt.want)
				} else {
					t.Fatalf("got %v, want %v", got, tt.want)
				}
			}
		})
	}
}

func assertIterEqual(t *testing.T, got, want starlark.Iterable) {
	gotIter := got.Iterate()
	wantIter := want.Iterate()
	defer gotIter.Done()
	defer wantIter.Done()

	for {
		var got, want starlark.Value

		gotOk := gotIter.Next(&got)
		wantOk := wantIter.Next(&want)
		if gotOk != wantOk {
			t.Fatalf("iterators have different lengths")
		}
		if !wantOk {
			break
		}

		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got iterator item %v, want %v", got, want)
		}
	}
}

func assertStructEqual(t *testing.T, got, want starlark.Value) {
	gotHasAttrs, ok := got.(starlark.HasAttrs)
	if !ok {
		t.Fatalf("%v does not have attrs", got)
	}
	wantHasAttrs, ok := want.(starlark.HasAttrs)
	if !ok {
		t.Fatalf("%v does not have attrs", want)
	}

	for _, attrName := range wantHasAttrs.AttrNames() {
		gotAttr, err := gotHasAttrs.Attr(attrName)
		if err != nil {
			t.Fatalf("%v does not have attr %v", got, attrName)
		}
		wantAttr, err := wantHasAttrs.Attr(attrName)
		if err != nil {
			t.Fatalf("%v does not have attr %v", want, attrName)
		}
		if !reflect.DeepEqual(gotAttr, wantAttr) {
			if _, ok := wantAttr.(starlark.HasAttrs); ok {
				assertStructEqual(t, gotAttr, wantAttr)
			} else {
				if gotAttr.Type() == "builtin_function_or_method" && wantAttr.Type() == "builtin_function_or_method" && gotAttr.String() == wantAttr.String() {
					// we can't directly compare funcs
					return
				}
				t.Fatalf("got attr %v for %v, want %v", gotAttr, got, wantAttr)
			}
		}
	}
}

func TestRuntime_ToStarType(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("Some struct.", &someStructType{}))
	rt.registerStarType("scriptrt", MakeStarType("Some nested struct.", &someNestedStructType{}))
	rt.registerStarType("scriptrt", MakeStarType("Some string type.", someStringType("")))
	rt.registerStarType("scriptrt", MakeStarType("Some int type.", someIntType(5)))
	rt.registerStarType("scriptrt", MakeStarType("Some float type.", someFloatType(5.5)))
	rt.registerStarType("scriptrt", MakeStarType("Some bool type.", someBoolType(true)))

	someInt := 5
	someFloat := 5.5
	someString := "hello"
	someStringAlias := someStringType(someString)
	someBool := true

	someStruct := &someStructType{SomeString: someStringAlias, Other: someString}
	someStructJSON, err := marshalStarJSON(someStruct)
	if err != nil {
		t.Fatalf("failed to marshal some struct: %v", err)
	}
	var anything interface{}
	if err := json.Unmarshal(someStructJSON, &anything); err != nil {
		t.Fatalf("failed to unmarshal some struct: %v", err)
	}

	testCases := []struct {
		value any
		want  string
	}{
		{anything, "dict[string:any]"},
		{5, "int"},
		{int64(5), "int"},
		{int32(5), "int"},
		{int16(5), "int"},
		{int8(5), "int"},
		{uint(5), "int"},
		{uint64(5), "int"},
		{uint32(5), "int"},
		{uint16(5), "int"},
		{uint8(5), "int"},
		{&someInt, "int"},
		{5.5, "float"},
		{float64(5.5), "float"},
		{float32(5.5), "float"},
		{&someFloat, "float"},
		{"hello", "string"},
		{&someString, "string"},
		{true, "bool"},
		{&someBool, "bool"},
		{starlark.String("hello"), "string"},
		{starlark.Dict{}, "dict[any:any]"},
		{starlark.NewDict(0), "dict[any:any]"},
		{[]*starlark.Dict{}, "list[dict[any:any]]"},
		{time.Now(), "time"},
		{[]int{1, 2, 3}, "list[int]"},
		{[]*int{&someInt}, "list[int]"},
		{[]int32{1, 2, 3}, "list[int]"},
		{[]int64{1, 2, 3}, "list[int]"},
		{[]string{"a", "b", "c"}, "list[string]"},
		{[]*string{&someString}, "list[string]"},
		{[]float64{1.1, 2.2, 3.3}, "list[float]"},
		{[]float32{1.1, 2.2, 3.3}, "list[float]"},
		{[]*float64{&someFloat}, "list[float]"},
		{[]bool{true, false, true}, "list[bool]"},
		{[]*bool{&someBool}, "list[bool]"},
		{map[string]string{"a": "1", "b": "2", "c": "3"}, "dict[string:string]"},
		{map[string]*string{someString: &someString}, "dict[string:string]"},
		{map[string]int{"a": 1, "b": 2, "c": 3}, "dict[string:int]"},
		{map[string]*int{someString: &someInt}, "dict[string:int]"},
		{map[string]int32{"a": 1, "b": 2, "c": 3}, "dict[string:int]"},
		{map[string]int64{"a": 1, "b": 2, "c": 3}, "dict[string:int]"},
		{map[string]float64{"a": 1.1, "b": 2.2, "c": 3.3}, "dict[string:float]"},
		{map[string]float32{"a": 1.1, "b": 2.2, "c": 3.3}, "dict[string:float]"},
		{map[string]*float64{someString: &someFloat}, "dict[string:float]"},
		{map[string]bool{"a": true, "b": false, "c": true}, "dict[string:bool]"},
		{map[string]*bool{someString: &someBool}, "dict[string:bool]"},
		{map[int]string{1: "one", 2: "two", 3: "three"}, "dict[int:string]"},
		{map[float64]string{1.1: "one", 2.2: "two", 3.3: "three"}, "dict[float:string]"},
		{map[bool]string{true: "true", false: "false"}, "dict[bool:string]"},
		{someStructType{}, "scriptrt.SomeStructType"},
		{&someStructType{}, "scriptrt.SomeStructType"},
		{[]someStructType{}, "list[scriptrt.SomeStructType]"},
		{[]*someStructType{}, "list[scriptrt.SomeStructType]"},
		{map[string]someStructType{}, "dict[string:scriptrt.SomeStructType]"},
		{map[string]*someStructType{}, "dict[string:scriptrt.SomeStructType]"},
		{map[int]someStructType{}, "dict[int:scriptrt.SomeStructType]"},
		{someNestedStructType{}, "scriptrt.SomeNestedStructType"},
		{NewListIterator(func(yield func(int) bool) {}), "iterator[int]"},
		{NewListIterator(func(yield func(*int) bool) {}), "iterator[int]"},
		{NewListIterator(func(yield func(*someStructType) bool) {}), "iterator[scriptrt.SomeStructType]"},
		{NewListIterator(func(yield func(*someNestedStructType) bool) {}), "iterator[scriptrt.SomeNestedStructType]"},
		{someStringAlias, "scriptrt.SomeStringType"},
		{&someStringAlias, "scriptrt.SomeStringType"},
		{someIntType(someInt), "scriptrt.SomeIntType"},
		{someFloatType(someFloat), "scriptrt.SomeFloatType"},
		{someBoolType(someBool), "scriptrt.SomeBoolType"},
	}

	for i, tt := range testCases {
		t.Run(fmt.Sprintf("case %d: %s", i, tt.want), func(t *testing.T) {
			got, err := toStarType(rt, reflect.TypeOf(tt.value).String())
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("got star type %s, want %s", got, tt.want)
			}
		})
	}
}

func TestRuntime_ToReflectType(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("Some struct.", &someStructType{}))
	rt.registerStarType("scriptrt", MakeStarType("Some nested struct.", &someNestedStructType{}))
	rt.registerStarType("scriptrt", MakeStarType("Some string type.", someStringType("")))
	rt.registerStarType("scriptrt", MakeStarType("Some int type.", someIntType(5)))
	rt.registerStarType("scriptrt", MakeStarType("Some float type.", someFloatType(5.5)))
	rt.registerStarType("scriptrt", MakeStarType("Some bool type.", someBoolType(true)))

	testCases := []struct {
		starType string
		want     reflect.Type
	}{
		{"int", reflect.TypeFor[int]()},
		{"float", reflect.TypeFor[float64]()},
		{"string", reflect.TypeFor[string]()},
		{"bool", reflect.TypeFor[bool]()},
		{"time", reflect.TypeFor[time.Time]()},
		{"function", reflect.TypeFor[starlark.Function]()},
		{"scriptrt.SomeStructType", reflect.TypeFor[someStructType]()},
		{"scriptrt.SomeNestedStructType", reflect.TypeFor[someNestedStructType]()},
		{"list[int]", reflect.SliceOf(reflect.TypeFor[int]())},
		{"list[bool]", reflect.SliceOf(reflect.TypeFor[bool]())},
		{"list[float]", reflect.SliceOf(reflect.TypeFor[float64]())},
		{"list[string]", reflect.SliceOf(reflect.TypeFor[string]())},
		{"list[scriptrt.SomeStructType]", reflect.SliceOf(reflect.TypeFor[someStructType]())},
		{"dict[string:int]", reflect.MapOf(reflect.TypeFor[string](), reflect.TypeFor[int]())},
		{"dict[string:float]", reflect.MapOf(reflect.TypeFor[string](), reflect.TypeFor[float64]())},
		{"dict[string:bool]", reflect.MapOf(reflect.TypeFor[string](), reflect.TypeFor[bool]())},
		{"dict[string:string]", reflect.MapOf(reflect.TypeFor[string](), reflect.TypeFor[string]())},
		{"dict[int:string]", reflect.MapOf(reflect.TypeFor[int](), reflect.TypeFor[string]())},
		{"dict[float:string]", reflect.MapOf(reflect.TypeFor[float64](), reflect.TypeFor[string]())},
		{"dict[bool:string]", reflect.MapOf(reflect.TypeFor[bool](), reflect.TypeFor[string]())},
		{"dict[string:scriptrt.SomeStructType]", reflect.MapOf(reflect.TypeFor[string](), reflect.TypeFor[someStructType]())},
		{"list[dict[string:any]]", reflect.SliceOf(reflect.MapOf(reflect.TypeFor[string](), reflect.TypeFor[any]()))},
		{"dict[string:list[int]]", reflect.MapOf(reflect.TypeFor[string](), reflect.SliceOf(reflect.TypeFor[int]()))},
		{"dict[string:dict[string:int]]", reflect.MapOf(reflect.TypeFor[string](), reflect.MapOf(reflect.TypeFor[string](), reflect.TypeFor[int]()))},
		{"scriptrt.SomeStringType", reflect.TypeFor[someStringType]()},
		{"scriptrt.SomeIntType", reflect.TypeFor[someIntType]()},
		{"scriptrt.SomeFloatType", reflect.TypeFor[someFloatType]()},
		{"scriptrt.SomeBoolType", reflect.TypeFor[someBoolType]()},
	}

	for _, tt := range testCases {
		t.Run(fmt.Sprintf("case %s", tt.starType), func(t *testing.T) {
			got, err := toReflectType(rt, tt.starType)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("got reflect type %s, want %s", got, tt.want)
			}
		})
	}
}

func TestRuntime_FromStarValue(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("Some struct.", &someStructType{}))
	rt.registerStarType("scriptrt", MakeStarType("Some nested struct.", &someNestedStructType{}))

	someInt := 5
	someFloat := 5.5
	someString := "hello"
	someStringAlias := someStringType(someString)
	someBool := true
	someTime := time.Now()

	someStruct := &someStructType{SomeString: someStringAlias, Other: someString}
	someAttrs := make(map[string]starlark.Value)
	for k, v := range someStruct.Attrs() {
		starVal, err := v.ToStarValue(rt, k)
		if err != nil {
			t.Fatalf("failed to convert some struct attr %q to starlark value: %v", k, err)
		}
		someAttrs[k] = starVal
	}
	someWrappedStruct := newWrapperStruct(someStruct, "scriptrt.SomeStructType", someAttrs)

	someNestedStruct := &someNestedStructType{Something: someString, Other: someStruct}
	someNestedAttrs := make(map[string]starlark.Value)
	for k, v := range someNestedStruct.Attrs() {
		starVal, err := v.ToStarValue(rt, k)
		if err != nil {
			t.Fatalf("failed to convert some nested struct attr %q to starlark value: %v", k, err)
		}
		someNestedAttrs[k] = starVal
	}
	someNestedWrappedStruct := newWrapperStruct(someNestedStruct, "scriptrt.SomeNestedStructType", someNestedAttrs)

	testCases := []struct {
		star starlark.Value
		want any
	}{
		{starlark.MakeInt(someInt), someInt},
		{starlark.Float(someFloat), someFloat},
		{starlark.String(someString), someString},
		{starlark.String(someStringAlias), someStringAlias},
		{starlark.Bool(someBool), someBool},
		{startime.Time(someTime), someTime},
		{someWrappedStruct, someStruct},
		{someNestedWrappedStruct, someNestedStruct},
	}

	for i, tt := range testCases {
		t.Run(fmt.Sprintf("case %d: %v", i, tt.star), func(t *testing.T) {
			fromStar, err := FromStarValue(tt.star)
			if err != nil {
				t.Fatalf("failed to convert starlark value to go value: %v", err)
			}

			gotVal, err := convertReflectValue(reflect.ValueOf(fromStar), reflect.TypeOf(tt.want))
			if err != nil {
				t.Fatalf("failed to convert reflect value: %v", err)
			}

			got := gotVal.Interface()

			if gotVal.Type() != reflect.TypeOf(tt.want) {
				t.Fatalf("got type %v, want %v", gotVal.Type(), reflect.TypeOf(tt.want))
			}

			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBindArguments_IndependentAttempts(t *testing.T) {
	args := starlark.Tuple{starlark.MakeInt(1)}
	kwargs := []starlark.Tuple{{starlark.String("c"), starlark.MakeInt(3)}}
	originalSignature := newStarFnSignature([]ArgType{
		{Name: "old", Deprecated: true},
		{Name: "b"},
		{Name: "c"},
	}, nil, nil)
	shortenedSignature := newStarFnSignature(originalSignature.requiredParams[1:], nil, originalSignature.requiredParams[:1])

	_, originalErr := bindArguments("example", originalSignature, args, kwargs)
	if originalErr == nil || !strings.Contains(originalErr.Error(), `missing required argument "b"`) {
		t.Fatalf("original binding error = %v, want missing b", originalErr)
	}
	bound, err := bindArguments("example", shortenedSignature, args, kwargs)
	if err != nil {
		t.Fatalf("active binding error = %v", err)
	}
	wantValues := starlark.Tuple{starlark.MakeInt(1), starlark.MakeInt(3)}
	if !reflect.DeepEqual(bound.requiredValues, wantValues) {
		t.Errorf("bound values = %v, want %v", bound.requiredValues, wantValues)
	}

	// Neither a rejected attempt nor modifying its successor's result may
	// overwrite input that another signature needs to inspect.
	bound.requiredValues[0] = starlark.MakeInt(9)
	if !reflect.DeepEqual(args, starlark.Tuple{starlark.MakeInt(1)}) {
		t.Errorf("positional input changed: %v", args)
	}
	if !reflect.DeepEqual(kwargs, []starlark.Tuple{{starlark.String("c"), starlark.MakeInt(3)}}) {
		t.Errorf("keyword input changed: %v", kwargs)
	}
}

func TestBindStarFnArgs_DeprecatedPositions(t *testing.T) {
	for deprecatedIndex := range 3 {
		for _, original := range []bool{true, false} {
			t.Run(fmt.Sprintf("position_%d/original_%t", deprecatedIndex, original), func(t *testing.T) {
				params := slices.Insert([]ArgType{{Name: "a"}, {Name: "b"}}, deprecatedIndex, ArgType{Name: "old", Deprecated: true})
				args := starlark.Tuple{starlark.MakeInt(1), starlark.MakeInt(2)}
				var wantDeprecated []starlark.Value
				wantSignatureSize := 2
				if original {
					ignored := starlark.String("ignored")
					args = slices.Insert(args, deprecatedIndex, starlark.Value(ignored))
					wantDeprecated = []starlark.Value{ignored}
					wantSignatureSize = 3
				}
				signature, bound, err := bindStarFnArgs("example", params, nil, args, nil)
				if err != nil {
					t.Fatalf("bindStarFnArgs() error = %v", err)
				}
				if len(signature.requiredParams) != wantSignatureSize {
					t.Errorf("selected signature has %d parameters, want %d", len(signature.requiredParams), wantSignatureSize)
				}
				if !reflect.DeepEqual(bound.requiredValues, starlark.Tuple{starlark.MakeInt(1), starlark.MakeInt(2)}) {
					t.Errorf("bound values = %v, want [1, 2]", bound.requiredValues)
				}
				if !reflect.DeepEqual(bound.deprecatedValues, wantDeprecated) {
					t.Errorf("deprecated values = %v, want %v", bound.deprecatedValues, wantDeprecated)
				}
			})
		}
	}
}

func TestBindStarFnArgs_DeprecatedWithOptionalArgument(t *testing.T) {
	requiredParams := []ArgType{
		{Name: "deprecated_arg", Deprecated: true},
		{Name: "current_arg"},
	}
	optionalParams := []ArgType{
		{Name: "optional_arg", Optional: true, Default: "default", ReflectType: reflect.TypeFor[string]()},
	}
	goFunction := reflect.ValueOf(func(_ *starlark.Thread, currentArg, optionalArg string) {})

	tests := []struct {
		name              string
		args              starlark.Tuple
		kwargs            []starlark.Tuple
		wantSignatureSize int
		wantOptional      string
	}{
		{
			name:              "second positional value is current not optional",
			args:              starlark.Tuple{starlark.String("old"), starlark.String("current")},
			wantSignatureSize: 2, wantOptional: "default",
		},
		{
			name:              "shortened signature with default",
			args:              starlark.Tuple{starlark.String("current")},
			wantSignatureSize: 1, wantOptional: "default",
		},
		{
			name:              "shortened signature with optional keyword",
			args:              starlark.Tuple{starlark.String("current")},
			kwargs:            []starlark.Tuple{{starlark.String("optional_arg"), starlark.String("option")}},
			wantSignatureSize: 1, wantOptional: "option",
		},
		{
			name:              "original signature with optional keyword",
			args:              starlark.Tuple{starlark.String("old"), starlark.String("current")},
			kwargs:            []starlark.Tuple{{starlark.String("optional_arg"), starlark.String("option")}},
			wantSignatureSize: 2, wantOptional: "option",
		},
		{
			name:              "original signature with named current argument",
			args:              starlark.Tuple{starlark.String("old")},
			kwargs:            []starlark.Tuple{{starlark.String("current_arg"), starlark.String("current")}},
			wantSignatureSize: 2, wantOptional: "default",
		},
		{
			name: "original signature wins when both accept named arguments",
			kwargs: []starlark.Tuple{
				{starlark.String("deprecated_arg"), starlark.String("old")},
				{starlark.String("current_arg"), starlark.String("current")},
			},
			wantSignatureSize: 2, wantOptional: "default",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			signature, bound, err := bindStarFnArgs("example", requiredParams, optionalParams, test.args, test.kwargs)
			if err != nil {
				t.Fatalf("bindStarFnArgs() error = %v", err)
			}
			if len(signature.requiredParams) != test.wantSignatureSize {
				t.Errorf("selected signature has %d parameters, want %d", len(signature.requiredParams), test.wantSignatureSize)
			}
			goArguments, err := toGoFnArguments("example", goFunction, signature, bound)
			if err != nil {
				t.Fatalf("toGoFnArguments() error = %v", err)
			}
			if len(goArguments) != 2 {
				t.Fatalf("got %d Go arguments, want 2", len(goArguments))
			}
			if goArguments[0].String() != "current" || goArguments[1].String() != test.wantOptional {
				t.Errorf("Go arguments = %v, want [current %s]", goArguments, test.wantOptional)
			}
		})
	}
}

func TestFormatStarFnBindingError(t *testing.T) {
	deprecatedParams := []ArgType{{Name: "old", Deprecated: true}}
	currentParams := []ArgType{{Name: "current"}}
	originalSignature := newStarFnSignature(append(slices.Clone(deprecatedParams), currentParams...), nil, nil)
	shortenedSignature := newStarFnSignature(currentParams, nil, deprecatedParams)
	unknownError := fmt.Errorf("error in %s: unknown kwarg %q", "example", "other")

	tests := []struct {
		name          string
		failures      []starFnBindingFailure
		want          string
		preserveError bool
	}{
		{
			name:     "single failure preserves error",
			failures: []starFnBindingFailure{{signature: originalSignature, err: unknownError}},
			want:     unknownError.Error(), preserveError: true,
		},
		{
			name: "identical failures preserve first error",
			failures: []starFnBindingFailure{
				{signature: originalSignature, err: unknownError},
				{signature: shortenedSignature, err: fmt.Errorf("error in %s: unknown kwarg %q", "example", "other")},
			},
			want: unknownError.Error(), preserveError: true,
		},
		{
			name: "distinct failures explain both signatures",
			failures: []starFnBindingFailure{
				{signature: originalSignature, err: fmt.Errorf("error in %s: multiple values for argument %q", "example", "old")},
				{signature: shortenedSignature, err: fmt.Errorf("error in %s: multiple values for argument %q", "example", "current")},
			},
			want: `error in example: arguments match neither signature; with deprecated parameters (old, current): multiple values for argument "old"; without deprecated parameters (current): multiple values for argument "current"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := formatStarFnBindingError("example", test.failures)
			if err == nil || err.Error() != test.want {
				t.Fatalf("formatStarFnBindingError() = %v, want %q", err, test.want)
			}
			if test.preserveError && err != test.failures[0].err {
				t.Error("expected the original error to be returned unchanged")
			}
		})
	}
}

func TestBindArguments_TooManyPositionalArguments(t *testing.T) {
	signature := newStarFnSignature([]ArgType{{Name: "x"}}, nil, nil)
	args := starlark.Tuple{starlark.MakeInt(1), starlark.MakeInt(2)}
	_, err := bindArguments("fn", signature, args, nil)
	want := "error in fn: expected at most 1 positional argument, got 2"
	if err == nil || err.Error() != want {
		t.Fatalf("bindArguments() error = %v, want %q", err, want)
	}
}

func TestBindArguments_DuplicateOptionalKeyword(t *testing.T) {
	signature := newStarFnSignature(nil, []ArgType{{Name: "suffix", Optional: true}}, nil)
	kwargs := []starlark.Tuple{
		{starlark.String("suffix"), starlark.String("first")},
		{starlark.String("suffix"), starlark.String("second")},
	}
	_, err := bindArguments("example", signature, nil, kwargs)
	if err == nil || !strings.Contains(err.Error(), `multiple values for argument "suffix"`) {
		t.Fatalf("bindArguments() error = %v, want duplicate suffix", err)
	}
}

func TestRuntime_RequiredKeywordArguments(t *testing.T) {
	tests := []struct {
		name    string
		call    string
		want    string
		wantErr string
	}{
		{name: "positional", call: "example.combine(1, 2, 3)", want: "1:2:3:default"},
		{name: "mixed", call: "example.combine(1, b=2, c=3)", want: "1:2:3:default"},
		{name: "named out of order", call: "example.combine(c=3, a=1, b=2)", want: "1:2:3:default"},
		{name: "named with optional", call: `example.combine(1, c=3, b=2, suffix="custom")`, want: "1:2:3:custom"},
		{name: "named with maestro options", call: `example.combine(c=3, b=2, a=1, maestro={"use_result": True}).unwrap()`, want: "1:2:3:default"},
		{name: "none supplied", call: "example.combine()", wantErr: `expected 3 required arguments, got 0: missing required arguments "a", "b" and "c"`},
		{name: "one named", call: "example.combine(a=1)", wantErr: `expected 3 required arguments, got 1: missing required arguments "b" and "c"`},
		{name: "two named", call: "example.combine(a=1, b=2)", wantErr: `expected 3 required arguments, got 2: missing required argument "c"`},
		{name: "mixed missing required", call: "example.combine(1, b=2)", wantErr: `expected 3 required arguments, got 2: missing required argument "c"`},
		{name: "optional excluded", call: `example.combine(a=1, suffix="custom")`, wantErr: `expected 3 required arguments, got 1: missing required arguments "b" and "c"`},
		{name: "duplicate positional and named", call: "example.combine(1, a=2, b=3, c=4)", wantErr: `multiple values for argument "a"`},
		{name: "unknown name", call: "example.combine(1, 2, 3, other=4)", wantErr: `unknown kwarg "other"`},
		{name: "unknown name with missing required", call: "example.combine(a=1, other=4)", wantErr: `unknown kwarg "other"`},
		{name: "too many positional", call: "example.combine(1, 2, 3, 4)", wantErr: "expected at most 3 positional arguments, got 4"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var callCount int
			rt := NewRuntimeWithModules(slogt.New(t), NewModules(
				WithModule("example", ModuleFunc("Example functions.", func() StarDict {
					return StarDict{
						"combine": MakeStarFn(
							"Combine three integers.",
							[]Param{
								{Name: "a", Doc: "First integer."},
								{Name: "b", Doc: "Second integer."},
								{Name: "c", Doc: "Third integer."},
								{Name: "suffix", Doc: "Optional suffix.", Optional: true, Default: "default"},
							},
							[]Return{{Name: "result", Doc: "Combined values."}},
							// LoadScript exercises the binder outside Temporal, so this test uses
							// the thread signature. A workflow.Context callback would reject
							// successful calls because no workflow context is available.
							func(_ *starlark.Thread, a, b, c int, suffix string) (string, error) {
								callCount++
								return fmt.Sprintf("%d:%d:%d:%s", a, b, c, suffix), nil
							},
						),
					}
				})),
			))

			session, err := rt.LoadScript(&Script{Name: "test.star", Contents: "result = " + test.call})
			if test.wantErr != "" {
				if callCount != 0 {
					t.Errorf("callback invoked %d times for an invalid call, want 0", callCount)
				}
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("LoadScript() error = %v, want substring %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadScript() error = %v", err)
			}
			if callCount != 1 {
				t.Errorf("callback invoked %d times, want 1", callCount)
			}
			result, err := session.GetGlobal("result")
			if err != nil {
				t.Fatalf("GetGlobal() error = %v", err)
			}
			got, ok := starlark.AsString(result)
			if !ok || got != test.want {
				t.Errorf("result = %v, want %q", result, test.want)
			}
		})
	}
}
