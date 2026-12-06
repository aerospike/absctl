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

package main

import (
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/flags"
	"github.com/aerospike/absctl/internal/testutil"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestTrimTrailingWhitespace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give string
		want string
	}{
		{name: "no trailing whitespace", give: "a\nb\n", want: "a\nb\n"},
		{name: "trailing spaces", give: "a  \nb \n", want: "a\nb\n"},
		{name: "trailing tabs", give: "a\t\nb\t \n", want: "a\nb\n"},
		{name: "keeps leading indentation", give: "  a \n\tb\t\n", want: "  a\n\tb\n"},
		{name: "whitespace-only lines", give: "a\n   \nb", want: "a\n\nb"},
		{name: "empty", give: "", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, trimTrailingWhitespace(tt.give))
		})
	}
}

func TestServerConfigIntro(t *testing.T) {
	t.Parallel()

	for _, op := range []string{opBackup, opRestore} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()

			intro := serverConfigIntro(op)

			assert.Contains(t, intro, "absctl snapshot-"+op)
			assert.Contains(t, intro, flags.FormatConfigExclusive(markdownFlag))

			for _, name := range flags.ConfigCompatibleFlags() {
				assert.Contains(t, intro, markdownFlag(name))
			}
		})
	}
}

const (
	serverDefaultPrefix = "Server default: "
	serverDefaultSuffix = "."
)

// TestServerRestoreSchemaNullKeysShowServerDefault checks that every key of the
// snapshot-restore schema that is null, so not sent, names the server default of
// its flag in its comment, and that no other key does.
func TestServerRestoreSchemaNullKeysShowServerDefault(t *testing.T) {
	t.Parallel()

	content, err := generateServerYAMLContent(opRestore)
	require.NoError(t, err)

	flagsByPath := make(map[string]*pflag.Flag)

	for _, sec := range buildServerSections(opRestore) {
		sec.Flags.FlagSet.VisitAll(func(f *pflag.Flag) {
			if path := sec.Flags.YAMLPath(f); path != "" {
				flagsByPath[path] = f
			}
		})
	}

	var nullKeys []string

	walkYAMLLeaves(t, content, func(path string, key, value *yaml.Node) {
		if value.Tag != nullTag {
			assert.NotContains(t, key.HeadComment, serverDefaultPrefix, "comment of key %s", path)

			return
		}

		nullKeys = append(nullKeys, path)

		f, ok := flagsByPath[path]
		require.True(t, ok, "no flag for null key %s", path)
		assert.True(t, strings.HasSuffix(key.HeadComment, serverDefaultPrefix+f.DefValue+serverDefaultSuffix),
			"comment of null key %s: %q", path, key.HeadComment)
	})

	assert.NotEmpty(t, nullKeys)
}

// TestSchemasWithoutServerDefault checks that the schemas other than the
// snapshot-restore one name no server default.
func TestSchemasWithoutServerDefault(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		generate func() (string, error)
	}{
		{name: "snapshot-backup", generate: func() (string, error) { return generateServerYAMLContent(opBackup) }},
		{
			name: "backup",
			generate: func() (string, error) {
				return generateYAMLContent(opBackup, buildSections(opBackup, flags.OperationBackup))
			},
		},
		{
			name: "restore",
			generate: func() (string, error) {
				return generateYAMLContent(opRestore, buildSections(opRestore, flags.OperationRestore))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			content, err := tt.generate()
			require.NoError(t, err)
			assert.NotContains(t, content, serverDefaultPrefix)
		})
	}
}

// TestScanSchemaNullKeyShowsNoServerDefault checks that a null key of a scan schema,
// which the example DTOs do not have today, gets no server default in its comment.
func TestScanSchemaNullKeyShowsNoServerDefault(t *testing.T) {
	t.Parallel()

	example := backupExampleDTO()
	example.Backup.Parallel = nil

	content, err := encodeAnnotatedYAML(example, buildSections(opBackup, flags.OperationBackup),
		false /* serverDefaults */)
	require.NoError(t, err)
	require.Contains(t, content, "parallel: null")
	assert.NotContains(t, content, serverDefaultPrefix)
}

// TestGenerateYAMLContent_UnknownOperation checks that an unknown operation is
// rejected instead of encoding an empty schema.
func TestGenerateYAMLContent_UnknownOperation(t *testing.T) {
	t.Parallel()

	content, err := generateYAMLContent("unknown", buildSections(opBackup, flags.OperationBackup))
	require.ErrorContains(t, err, `unknown scan operation "unknown"`)
	assert.Empty(t, content)
}

// TestYAMLCommentText checks that a comment names the server default only for a null
// value and only when it has one.
func TestYAMLCommentText(t *testing.T) {
	t.Parallel()

	const (
		usage    = "Maximum number of concurrent writes."
		def      = "200"
		intTag   = "!!int"
		intValue = "300"
	)

	nullValue := &yaml.Node{Kind: yaml.ScalarNode, Tag: nullTag}
	setValue := &yaml.Node{Kind: yaml.ScalarNode, Tag: intTag, Value: intValue}

	tests := []struct {
		name      string
		give      yamlComment
		giveValue *yaml.Node
		want      string
	}{
		{
			name:      "null with server default",
			give:      yamlComment{usage: usage, serverDefault: def},
			giveValue: nullValue,
			want:      usage + "\n" + serverDefaultPrefix + def + serverDefaultSuffix,
		},
		{
			name:      "null without server default",
			give:      yamlComment{usage: usage},
			giveValue: nullValue,
			want:      usage,
		},
		{
			name:      "set value",
			give:      yamlComment{usage: usage, serverDefault: def},
			giveValue: setValue,
			want:      usage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.give.text(tt.giveValue))
		})
	}
}

// walkYAMLLeaves calls visit with the dot path, key and value of every key of the YAML
// document content whose value is not a mapping.
func walkYAMLLeaves(t *testing.T, content string, visit func(path string, key, value *yaml.Node)) {
	t.Helper()

	var doc yaml.Node
	require.NoError(t, yaml.Unmarshal([]byte(content), &doc))
	require.NotEmpty(t, doc.Content)

	testutil.WalkYAMLLeaves(&doc, visit)
}
