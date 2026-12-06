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

package config

import (
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/config/dto"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/testutil"
	asFlags "github.com/aerospike/tools-common-go/flags"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const (
	nullKeysFilename = "null_keys.yaml"
	nullTLSDocument  = "cluster:\n  tls: ~\n"
)

// TestDecodeServiceConfig_NullKeysKeepDefaults checks that every config decoder
// treats a key set to null like an absent key: a file whose every key is null
// decodes to the defaults.
func TestDecodeServiceConfig_NullKeysKeepDefaults(t *testing.T) {
	t.Parallel()

	for _, tt := range nullDocDecoders() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, nullKeysFilename, allKeysNull(t, tt.schema()))

			want, err := tt.defaults()
			require.NoError(t, err)

			got, err := tt.decode(t.Context(), filename)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

// TestDecodeServiceConfig_NullSectionsKeepDefaults checks that every config decoder
// treats a section set to null like an absent section.
func TestDecodeServiceConfig_NullSectionsKeepDefaults(t *testing.T) {
	t.Parallel()

	for _, tt := range nullDocDecoders() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			docs := map[string]string{
				"top-level sections": allSectionsNull(t, tt.schema()),
				"tls section":        nullTLSDocument,
			}

			want, err := tt.defaults()
			require.NoError(t, err)

			for name, doc := range docs {
				t.Run(name, func(t *testing.T) {
					t.Parallel()

					filename := createTempFile(t, nullKeysFilename, doc)

					got, err := tt.decode(t.Context(), filename)
					require.NoError(t, err)
					assert.Equal(t, want, got)
				})
			}
		})
	}
}

// TestDecodeWithDefaults_NullTLSSection checks on the DTO that a null cluster.tls
// section, a pointer that the decoder sets to nil, gets the default section back. The
// service configs cannot tell it apart, as disabled TLS settings are ignored.
func TestDecodeWithDefaults_NullTLSSection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		decode func(t *testing.T, filename string) (got, want *dto.ClusterTLS)
	}{
		{
			name: sectionBackup,
			decode: func(t *testing.T, filename string) (got, want *dto.ClusterTLS) {
				t.Helper()

				return decodedClusterTLS(t, filename, dto.DefaultBackup, func(d *dto.Backup) *dto.Cluster { return &d.Cluster })
			},
		},
		{
			name: sectionRestore,
			decode: func(t *testing.T, filename string) (got, want *dto.ClusterTLS) {
				t.Helper()

				return decodedClusterTLS(t, filename, dto.DefaultRestore, func(d *dto.Restore) *dto.Cluster { return &d.Cluster })
			},
		},
		{
			name: "snapshot-backup",
			decode: func(t *testing.T, filename string) (got, want *dto.ClusterTLS) {
				t.Helper()

				return decodedClusterTLS(t, filename, dto.DefaultServerBackup,
					func(d *dto.ServerBackup) *dto.Cluster { return &d.Cluster })
			},
		},
		{
			name: "snapshot-restore",
			decode: func(t *testing.T, filename string) (got, want *dto.ClusterTLS) {
				t.Helper()

				return decodedClusterTLS(t, filename, dto.DefaultServerRestore,
					func(d *dto.ServerRestore) *dto.Cluster { return &d.Cluster })
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, nullKeysFilename, nullTLSDocument)

			got, want := tt.decode(t, filename)
			require.NotNil(t, got)
			assert.Equal(t, want, got)
		})
	}
}

// decodedClusterTLS decodes filename onto the DTO of newDefault and returns its
// cluster.tls section and the default one.
func decodedClusterTLS[T any](
	t *testing.T, filename string, newDefault func() *T, cluster func(*T) *dto.Cluster,
) (got, want *dto.ClusterTLS) {
	t.Helper()

	cfg, err := decodeWithDefaults(filename, newDefault)
	require.NoError(t, err)

	return cluster(cfg).TLS, cluster(newDefault()).TLS
}

// TestDecodeRestoreServiceConfig_DefaultTLSProtocols checks that TLS with absent, null
// or empty protocols allows the same protocol versions as the --tls-protocols default.
func TestDecodeRestoreServiceConfig_DefaultTLSProtocols(t *testing.T) {
	t.Parallel()

	const tlsEnabled = "cluster:\n  tls:\n    enable: true\n"

	tests := []struct {
		name     string
		giveYAML string
	}{
		{name: "absent protocols", giveYAML: tlsEnabled},
		{name: "null protocols", giveYAML: tlsEnabled + "    protocols: ~\n"},
		{name: "empty protocols", giveYAML: tlsEnabled + "    protocols: \"\"\n"},
	}

	want := asFlags.NewDefaultTLSProtocolsFlag()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, nullKeysFilename, tt.giveYAML)

			cfg, err := DecodeRestoreServiceConfig(t.Context(), filename)
			require.NoError(t, err)
			require.NotNil(t, cfg.ClientConfig)
			require.NotNil(t, cfg.ClientConfig.TLS)

			assert.Equal(t, want.Min, cfg.ClientConfig.TLS.TLSProtocolsMinVersion)
			assert.Equal(t, want.Max, cfg.ClientConfig.TLS.TLSProtocolsMaxVersion)
		})
	}
}

// TestDecodeBackupServiceConfig_NullKeepsDefault checks that an explicit null keeps the
// documented default.
func TestDecodeBackupServiceConfig_NullKeepsDefault(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		giveYAML string
	}{
		{name: "empty value", giveYAML: "backup:\n  socket-timeout:\n  info-max-retries:\n  parallel:\n"},
		{name: "tilde", giveYAML: "backup:\n  socket-timeout: ~\n  info-max-retries: ~\n  parallel: ~\n"},
		{name: "null keyword", giveYAML: "backup:\n  socket-timeout: null\n  info-max-retries: null\n  parallel: null\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, nullKeysFilename, tt.giveYAML)

			cfg, err := DecodeBackupServiceConfig(t.Context(), filename)
			require.NoError(t, err)
			require.NotNil(t, cfg.Backup)

			assert.Equal(t, models.DefaultCommonSocketTimeout, cfg.Backup.SocketTimeout)
			assert.Equal(t, models.DefaultCommonInfoMaxRetries, cfg.Backup.InfoMaxRetries)
			assert.Equal(t, models.DefaultBackupParallel, cfg.Backup.Parallel)
		})
	}
}

// TestDecodeRestoreServiceConfig_Seeds checks that seeds that are not set, or set to
// null, connect to the default seed, and that a seed list that is set but empty, or a
// seed without a host, is rejected.
func TestDecodeRestoreServiceConfig_Seeds(t *testing.T) {
	t.Parallel()

	const (
		errNoHostFirst  = "cluster.seeds host at position 1 must not be empty"
		errNoHostSecond = "cluster.seeds host at position 2 must not be empty"
	)

	tests := []struct {
		name     string
		giveYAML string
		wantErr  string
	}{
		{name: "not set", giveYAML: "app:\n  verbose: false\n"},
		{name: "null", giveYAML: "cluster:\n  seeds: ~\n"},
		{name: "empty", giveYAML: "cluster:\n  seeds: []\n", wantErr: "cluster.seeds must contain at least one seed"},
		{name: "null host", giveYAML: "cluster:\n  seeds:\n    - host: ~\n", wantErr: errNoHostFirst},
		{name: "empty host", giveYAML: "cluster:\n  seeds:\n    - host: \"\"\n", wantErr: errNoHostFirst},
		{name: "null item", giveYAML: "cluster:\n  seeds: [~]\n", wantErr: errNoHostFirst},
		{name: "empty item", giveYAML: "cluster:\n  seeds:\n    -\n", wantErr: errNoHostFirst},
		{
			name:     "null item after a valid seed",
			giveYAML: "cluster:\n  seeds:\n    - host: db1\n    - ~\n",
			wantErr:  errNoHostSecond,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, nullKeysFilename, tt.giveYAML)

			cfg, err := DecodeRestoreServiceConfig(t.Context(), filename)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, cfg.ClientConfig)
			require.Len(t, cfg.ClientConfig.Seeds, 1)

			assert.Equal(t, asFlags.DefaultIPv4, cfg.ClientConfig.Seeds[0].Host)
			assert.Equal(t, asFlags.DefaultPort, cfg.ClientConfig.Seeds[0].Port)
		})
	}
}

// TestDecodeServerRestoreServiceConfig_NullSettingStaysUnset checks, for every key of
// the snapshot-restore schema that has no default, that a null value leaves the
// setting unset, so it is not sent and the server applies its default.
func TestDecodeServerRestoreServiceConfig_NullSettingStaysUnset(t *testing.T) {
	t.Parallel()

	paths := nullLeafPaths(t, dto.DefaultServerRestore())
	require.NotEmpty(t, paths)

	want, err := dtoToServerRestoreServiceConfig(dto.DefaultServerRestore(), ServerRestoreCommandStart)
	require.NoError(t, err)

	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, nullKeysFilename, nullKeyDocument(path))

			decoded, err := decodeWithDefaults(filename, dto.DefaultServerRestore)
			require.NoError(t, err)
			assert.Contains(t, nullLeafPaths(t, decoded), path, "the decoded key is not null")

			got, err := DecodeServerRestoreServiceConfig(t.Context(), filename, ServerRestoreCommandStart)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

// nullLeafPaths returns the dot paths of the keys of schema that are not sections and
// hold null.
func nullLeafPaths(t *testing.T, schema any) []string {
	t.Helper()

	var doc yaml.Node
	require.NoError(t, doc.Encode(schema))

	var paths []string

	testutil.WalkYAMLLeaves(&doc, func(path string, _, value *yaml.Node) {
		if value.Tag == nullNode().Tag {
			paths = append(paths, path)
		}
	})

	return paths
}

// nullKeyDocument returns a YAML document that sets the key at the dot path to null.
func nullKeyDocument(path string) string {
	var b strings.Builder

	for i, name := range strings.Split(path, ".") {
		b.WriteString(strings.Repeat("  ", i) + name + ":\n")
	}

	return strings.TrimSuffix(b.String(), "\n") + " ~\n"
}

// allKeysNull returns schema encoded as YAML with every key that is not a section
// set to null.
func allKeysNull(t *testing.T, schema any) string {
	t.Helper()

	var doc yaml.Node
	require.NoError(t, doc.Encode(schema))

	nullLeaves(&doc)

	out, err := yaml.Marshal(&doc)
	require.NoError(t, err)

	return string(out)
}

// allSectionsNull returns schema encoded as YAML with every top-level section set to
// null.
func allSectionsNull(t *testing.T, schema any) string {
	t.Helper()

	var doc yaml.Node
	require.NoError(t, doc.Encode(schema))
	require.Equal(t, yaml.MappingNode, doc.Kind)

	for i := 1; i < len(doc.Content); i += 2 {
		doc.Content[i] = nullNode()
	}

	out, err := yaml.Marshal(&doc)
	require.NoError(t, err)

	return string(out)
}

func nullNode() *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!null", Value: "~"}
}

func nullLeaves(node *yaml.Node) {
	testutil.WalkYAMLLeaves(node, func(_ string, _, value *yaml.Node) {
		*value = *nullNode()
	})
}
