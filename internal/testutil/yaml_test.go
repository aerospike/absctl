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

package testutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestWalkYAMLLeaves(t *testing.T) {
	t.Parallel()

	const (
		nullTag  = "!!null"
		oneValue = "1"
	)

	tests := []struct {
		name string
		give string
		want map[string]string
	}{
		{name: "empty document", give: "", want: map[string]string{}},
		{name: "sequence root", give: "- a\n- b\n", want: map[string]string{}},
		{name: "scalar root", give: "x\n", want: map[string]string{}},
		{name: "flat", give: "a: 1\nb: x\n", want: map[string]string{"a": oneValue, "b": "x"}},
		{
			name: "nested sections and a sequence",
			give: "a:\n  b:\n    c: 1\n  d: [1, 2]\ne: ~\n",
			want: map[string]string{"a.b.c": oneValue, "a.d": "!!seq", "e": nullTag},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var doc yaml.Node
			require.NoError(t, yaml.Unmarshal([]byte(tt.give), &doc))

			got := make(map[string]string)

			WalkYAMLLeaves(&doc, func(path string, _, value *yaml.Node) {
				switch value.Kind {
				case yaml.SequenceNode:
					got[path] = value.Tag
				case yaml.ScalarNode:
					if value.Tag == nullTag {
						got[path] = value.Tag
					} else {
						got[path] = value.Value
					}
				default:
					got[path] = ""
				}
			})

			assert.Equal(t, tt.want, got)
		})
	}
}
