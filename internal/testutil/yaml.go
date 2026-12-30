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

import "gopkg.in/yaml.v3"

// WalkYAMLLeaves calls visit with the dot path, the key and the value of every key of
// node whose value is not a mapping. It descends into the mappings, and into node
// itself when it is a document.
func WalkYAMLLeaves(node *yaml.Node, visit func(path string, key, value *yaml.Node)) {
	walkYAMLLeaves(node, "", visit)
}

func walkYAMLLeaves(node *yaml.Node, prefix string, visit func(path string, key, value *yaml.Node)) {
	if node.Kind == yaml.DocumentNode {
		for _, child := range node.Content {
			walkYAMLLeaves(child, prefix, visit)
		}

		return
	}

	if node.Kind != yaml.MappingNode {
		return
	}

	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]

		path := key.Value
		if prefix != "" {
			path = prefix + "." + path
		}

		if value.Kind == yaml.MappingNode {
			walkYAMLLeaves(value, path, visit)

			continue
		}

		visit(path, key, value)
	}
}
