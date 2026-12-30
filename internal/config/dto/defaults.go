// Copyright 2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dto

import "reflect"

// FillDefaults sets every nil pointer, slice and map of dst to the value of the
// same field of def, when that value is not nil. It walks nested structs, also
// behind non-nil pointers, but not the elements of slices and maps.
//
// The YAML configuration is decoded onto a DTO pre-filled with its defaults. A key
// that is absent keeps the default, but an explicit null ("key:" or "key: ~") sets
// the field to nil, which the conversion to models would turn into the zero value.
// FillDefaults, called with a fresh default DTO as def, makes null behave like an
// absent key. A field that is nil in def as well, such as a setting that is not sent
// to the server unless set, stays nil.
//
// dst takes over the values of def without copying them, so def must not be used
// afterwards.
func FillDefaults[T any](dst, def *T) {
	if dst == nil || def == nil {
		return
	}

	fillDefaults(reflect.ValueOf(dst).Elem(), reflect.ValueOf(def).Elem())
}

func fillDefaults(dst, def reflect.Value) {
	// Scalars cannot be nil, so only the kinds below are handled.
	switch dst.Kind() {
	case reflect.Struct:
		for i := range dst.NumField() {
			if !dst.Type().Field(i).IsExported() {
				continue
			}

			fillDefaults(dst.Field(i), def.Field(i))
		}
	case reflect.Pointer:
		if def.IsNil() {
			return
		}

		if dst.IsNil() {
			dst.Set(def)

			return
		}

		fillDefaults(dst.Elem(), def.Elem())
	case reflect.Slice, reflect.Map:
		if dst.IsNil() && !def.IsNil() {
			dst.Set(def)
		}
	}
}
