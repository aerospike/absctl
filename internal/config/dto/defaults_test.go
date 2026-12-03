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

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

type fillInner struct {
	Value *int
}

type fillOuter struct {
	Value    *int
	List     []string
	Set      map[string]int
	Inner    fillInner
	InnerPtr *fillInner
	Seeds    []fillInner
	unset    *int
}

func TestFillDefaults(t *testing.T) {
	t.Parallel()

	const (
		defaultValue = 1
		setValue     = 2
		defaultItem  = "default"
		setItem      = "set"
	)

	newDefault := func() *fillOuter {
		return &fillOuter{
			Value:    new(defaultValue),
			List:     []string{defaultItem},
			Set:      map[string]int{defaultItem: defaultValue},
			Inner:    fillInner{Value: new(defaultValue)},
			InnerPtr: &fillInner{Value: new(defaultValue)},
			Seeds:    []fillInner{{Value: new(defaultValue)}},
			unset:    new(defaultValue),
		}
	}

	tests := []struct {
		name string
		give *fillOuter
		def  *fillOuter
		want *fillOuter
	}{
		{
			name: "nil fields take the defaults",
			give: &fillOuter{},
			def:  newDefault(),
			want: &fillOuter{
				Value:    new(defaultValue),
				List:     []string{defaultItem},
				Set:      map[string]int{defaultItem: defaultValue},
				Inner:    fillInner{Value: new(defaultValue)},
				InnerPtr: &fillInner{Value: new(defaultValue)},
				Seeds:    []fillInner{{Value: new(defaultValue)}},
			},
		},
		{
			name: "set fields are kept",
			give: &fillOuter{
				Value:    new(setValue),
				List:     []string{setItem},
				Set:      map[string]int{setItem: setValue},
				Inner:    fillInner{Value: new(setValue)},
				InnerPtr: &fillInner{Value: new(setValue)},
			},
			def: newDefault(),
			want: &fillOuter{
				Value:    new(setValue),
				List:     []string{setItem},
				Set:      map[string]int{setItem: setValue},
				Inner:    fillInner{Value: new(setValue)},
				InnerPtr: &fillInner{Value: new(setValue)},
				Seeds:    []fillInner{{Value: new(defaultValue)}},
			},
		},
		{
			name: "empty slice and map are kept",
			give: &fillOuter{List: []string{}, Set: map[string]int{}},
			def:  &fillOuter{List: []string{defaultItem}, Set: map[string]int{defaultItem: defaultValue}},
			want: &fillOuter{List: []string{}, Set: map[string]int{}},
		},
		{
			name: "nil field of a set struct pointer takes the default",
			give: &fillOuter{InnerPtr: &fillInner{}},
			def:  &fillOuter{InnerPtr: &fillInner{Value: new(defaultValue)}},
			want: &fillOuter{InnerPtr: &fillInner{Value: new(defaultValue)}},
		},
		{
			name: "set struct pointer with a nil default is kept",
			give: &fillOuter{InnerPtr: &fillInner{Value: new(setValue)}},
			def:  &fillOuter{},
			want: &fillOuter{InnerPtr: &fillInner{Value: new(setValue)}},
		},
		{
			name: "elements of a set slice are not filled",
			give: &fillOuter{Seeds: []fillInner{{}}},
			def:  &fillOuter{Seeds: []fillInner{{Value: new(defaultValue)}}},
			want: &fillOuter{Seeds: []fillInner{{}}},
		},
		{
			name: "nil defaults leave the fields nil",
			give: &fillOuter{},
			def:  &fillOuter{},
			want: &fillOuter{},
		},
		{
			name: "nil def is ignored",
			give: &fillOuter{},
			want: &fillOuter{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			FillDefaults(tt.give, tt.def)

			assert.Equal(t, tt.want, tt.give)
		})
	}
}

func TestFillDefaults_NilDst(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		FillDefaults(nil, &fillOuter{})
	})
}
