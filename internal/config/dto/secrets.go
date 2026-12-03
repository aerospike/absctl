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
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/aerospike/absctl/internal/secrets"
)

const (
	yamlTag          = "yaml"
	yamlInlineOption = "inline"
)

// loadSecrets resolves the Secret Agent references of a decoded configuration
// file. doc is a pointer to the DTO of the file. The settings that accept a
// reference are the entries of secrets.Fields whose YAML path exists in doc.
//
// Before the agent is contacted, the TLS settings that would leave a connection
// in plaintext are rejected: those of the agent without a CA file, and those of
// cluster while TLS is disabled. The DTO-to-model conversion repeats the latter
// check, so that it is safe on its own.
func loadSecrets(ctx context.Context, agent *SecretAgent, cluster *Cluster, doc any) error {
	root := reflect.ValueOf(doc)

	sa := agent.ToModelSecretAgent()
	if err := sa.ValidateTLS(); err != nil {
		return fmt.Errorf("invalid TLS configuration: %w", err)
	}

	if cluster.TLS != nil && !derefBool(cluster.TLS.Enable) {
		if err := cluster.TLS.checkDisabled(); err != nil {
			return fmt.Errorf("invalid TLS configuration: %w", err)
		}
	}

	return secrets.Resolve(ctx, sa.Config(),
		func(field secrets.Field) secrets.Target {
			return newYAMLTarget(root, field)
		})
}

// yamlTarget adapts a string setting of a DTO to secrets.Target.
type yamlTarget struct {
	path  string
	kind  secrets.Kind
	value **string
}

// newYAMLTarget returns the target of a secret-capable field in the configuration
// file, or nil when the field has no key in the DTO.
func newYAMLTarget(root reflect.Value, field secrets.Field) secrets.Target {
	if field.YAMLPath == "" {
		return nil
	}

	value := stringAtYAMLPath(root, field.YAMLPath)
	if value == nil {
		return nil
	}

	return &yamlTarget{path: field.YAMLPath, kind: field.Kind, value: value}
}

func (t *yamlTarget) Name() string {
	return t.path
}

func (t *yamlTarget) Value() string {
	return derefString(*t.value)
}

// Store stores val in the form that the DTO-to-model conversion parses without
// reading its source again (see secrets.Normalize).
func (t *yamlTarget) Store(val string) error {
	normalized, err := secrets.Normalize(t.kind, val)
	if err != nil {
		return err
	}

	*t.value = &normalized

	return nil
}

// stringAtYAMLPath returns the address of the *string field found in root by a
// dot-separated path of YAML keys. It returns nil when the path does not lead to
// a *string field or crosses a nil section.
func stringAtYAMLPath(root reflect.Value, path string) **string {
	v := root

	for key := range strings.SplitSeq(path, ".") {
		for v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return nil
			}

			v = v.Elem()
		}

		v = fieldByYAMLKey(v, key)
		if !v.IsValid() {
			return nil
		}
	}

	if !v.CanAddr() {
		return nil
	}

	value, ok := reflect.TypeAssert[**string](v.Addr())
	if !ok {
		return nil
	}

	return value
}

// fieldByYAMLKey returns the field of the struct v that is mapped to a YAML key,
// looking into inlined structs as well. It returns the zero Value when there is none.
func fieldByYAMLKey(v reflect.Value, key string) reflect.Value {
	if v.Kind() != reflect.Struct {
		return reflect.Value{}
	}

	for i := range v.NumField() {
		name, options, _ := strings.Cut(v.Type().Field(i).Tag.Get(yamlTag), ",")

		if name == key {
			return v.Field(i)
		}

		if name == "" && strings.Contains(options, yamlInlineOption) {
			if field := fieldByYAMLKey(v.Field(i), key); field.IsValid() {
				return field
			}
		}
	}

	return reflect.Value{}
}
