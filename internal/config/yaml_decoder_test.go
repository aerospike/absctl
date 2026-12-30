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
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/aerospike/absctl/internal/config/dto"
	"github.com/aerospike/absctl/internal/secrets"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	validBackupYAML = `
app:
  log-level: info
cluster:
  seeds:
    - host: 127.0.0.1
      tls-name: ""
      port: 3000
backup:
  namespace: test
  directory: test
compression:
  compress: zstd
encryption:
  encrypt: none
`

	validRestoreYAML = `
app:
  log-level: info
cluster:
  seeds:
    - host: 127.0.0.1
      tls-name: ""
      port: 3000
restore:
  namespace: test
  directory: test
compression:
  compress: zstd
encryption:
  encrypt: none
`

	invalidYAML = `
invalid: yaml: content:
  - this is not valid
    - yaml format
`

	testServerRestoreJobID = "rst-1"
	// testServerBackupID and testServerBackupKeyPrefix are the backup the
	// snapshot-backup sections of the fixtures below name.
	testServerBackupID        = "261025T120000-ab12"
	testServerBackupKeyPrefix = "backups/daily"

	// validServerBackupYAML describes the whole snapshot-backup command tree:
	// each subcommand reads only its own section.
	validServerBackupYAML = `
app:
  log-level: info
cluster:
  seeds:
    - host: 127.0.0.1
      port: 3000
backup:
  namespace: test
  path: backups/daily
  set-list:
    - set1
    - set2
  bin-list:
    - bin1
    - bin2
  filter-exp: kwGTUQKkYmluMQE=
  no-indexes: true
  no-config: true
  policy: best-effort
  async: true
list:
  path: some/prefix
validate:
  backup-id: 261025T120000-ab12
  path: backups/daily
  sample-size: 500
  parse-segments: true
  issues-file: issues.jsonl
progress:
  backup-id: 261025T120000-ab12
  path: backups/daily
  watch: true
abort:
  backup-id: 261025T120000-ab12
aws:
  s3:
    bucket-name: my-bucket
    region: eu-central-1
    throughput: 10
`

	// validServerRestoreYAML describes the whole snapshot-restore command tree.
	validServerRestoreYAML = `
app:
  log-level: info
cluster:
  seeds:
    - host: 127.0.0.1
      port: 3000
restore:
  namespace: test
  backup-ids:
    - 261025T120000-ab12
  path: some/prefix
  set-list:
    - set1
  no-indexes: true
  no-udfs: true
  policy: fuzzy
  parallel-writers: 16
  parallel-download-threads: 4
  records-per-second: 1000
  max-inflight: 500
  retry-base-interval: 2000
  retry-multiplier: 1.5
  retry-max-attempts: 3
  ignore-record-error: true
  async: true
  extra-ttl: 3600
progress:
  namespace: test
  job-id: rst-1
  watch: true
abort:
  namespace: test
  job-id: rst-1
open:
  namespace: test
  job-id: rst-1
  async: true
clear-storage:
  namespace: test
  job-id: rst-1
  async: true
aws:
  s3:
    bucket-name: my-bucket
    region: eu-central-1
`
)

func TestDecodeBackupServiceConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		filename  string
		content   string
		setupFile bool
		wantErr   string
	}{
		{
			name:      "valid backup config",
			filename:  "valid_backup.yaml",
			content:   validBackupYAML,
			setupFile: true,
			wantErr:   "",
		},
		{
			name:      "empty filename",
			filename:  "",
			content:   "",
			setupFile: false,
			wantErr:   "config path is empty",
		},
		{
			name:      "non-existent file",
			filename:  "non_existent.yaml",
			content:   "",
			setupFile: false,
			wantErr:   "failed to open config file non_existent.yaml:",
		},
		{
			name:      "invalid yaml content",
			filename:  "invalid.yaml",
			content:   invalidYAML,
			setupFile: true,
			wantErr:   "failed to decode config file",
		},
		{
			name:      "empty file",
			filename:  "empty.yaml",
			content:   "",
			setupFile: true,
			wantErr:   "EOF",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var tempFile string
			if tt.setupFile {
				tempFile = createTempFile(t, tt.filename, tt.content)
			}

			filename := tt.filename
			if tt.setupFile {
				filename = tempFile
			}

			config, err := DecodeBackupServiceConfig(t.Context(), filename)

			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
				require.Nil(t, config)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, config)
		})
	}
}

func TestDecodeRestoreServiceConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		filename  string
		content   string
		setupFile bool
		wantErr   string
	}{
		{
			name:      "valid restore config",
			filename:  "valid_restore.yaml",
			content:   validRestoreYAML,
			setupFile: true,
			wantErr:   "",
		},
		{
			name:      "empty filename",
			filename:  "",
			content:   "",
			setupFile: false,
			wantErr:   "config path is empty",
		},
		{
			name:      "non-existent file",
			filename:  "non_existent.yaml",
			content:   "",
			setupFile: false,
			wantErr:   "failed to open config file non_existent.yaml:",
		},
		{
			name:      "invalid yaml content",
			filename:  "invalid.yaml",
			content:   invalidYAML,
			setupFile: true,
			wantErr:   "failed to decode config file",
		},
		{
			name:      "empty file",
			filename:  "empty.yaml",
			content:   "",
			setupFile: true,
			wantErr:   "EOF",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var tempFile string
			if tt.setupFile {
				tempFile = createTempFile(t, tt.filename, tt.content)
			}

			filename := tt.filename
			if tt.setupFile {
				filename = tempFile
			}

			config, err := DecodeRestoreServiceConfig(t.Context(), filename)

			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
				require.Nil(t, config)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, config)
		})
	}
}

// nullDocDecoder pairs a config decoder with the config it must produce for a
// null YAML document: the result of mapping the command's default DTO.
type nullDocDecoder struct {
	name     string
	decode   func(ctx context.Context, filename string) (any, error)
	defaults func() (any, error)
	// schema returns the default DTO of the YAML schema the decoder reads.
	schema func() any
}

func nullDocDecoders() []nullDocDecoder {
	decoders := []nullDocDecoder{
		{
			name: sectionBackup,
			decode: func(ctx context.Context, filename string) (any, error) {
				return DecodeBackupServiceConfig(ctx, filename)
			},
			defaults: func() (any, error) {
				return dtoToBackupServiceConfig(dto.DefaultBackup())
			},
			schema: func() any { return dto.DefaultBackup() },
		},
		{
			name: sectionRestore,
			decode: func(ctx context.Context, filename string) (any, error) {
				return DecodeRestoreServiceConfig(ctx, filename)
			},
			defaults: func() (any, error) {
				return dtoToRestoreServiceConfig(dto.DefaultRestore())
			},
			schema: func() any { return dto.DefaultRestore() },
		},
	}

	backupCommands := []struct {
		name    string
		command ServerBackupCommand
	}{
		{name: "start", command: ServerBackupCommandStart},
		{name: "list", command: ServerBackupCommandList},
		{name: "validate", command: ServerBackupCommandValidate},
		{name: "progress", command: ServerBackupCommandProgress},
		{name: "abort", command: ServerBackupCommandAbort},
	}

	for _, c := range backupCommands {
		decoders = append(decoders, nullDocDecoder{
			name: "snapshot-backup " + c.name,
			decode: func(ctx context.Context, filename string) (any, error) {
				return DecodeServerBackupServiceConfig(ctx, filename, c.command)
			},
			defaults: func() (any, error) {
				return dtoToServerBackupServiceConfig(dto.DefaultServerBackup(), c.command)
			},
			schema: func() any { return dto.DefaultServerBackup() },
		})
	}

	restoreCommands := []struct {
		name    string
		command ServerRestoreCommand
	}{
		{name: "start", command: ServerRestoreCommandStart},
		{name: "progress", command: ServerRestoreCommandProgress},
		{name: "abort", command: ServerRestoreCommandAbort},
		{name: "open", command: ServerRestoreCommandOpen},
		{name: "clear-storage", command: ServerRestoreCommandClearStorage},
	}

	for _, c := range restoreCommands {
		decoders = append(decoders, nullDocDecoder{
			name: "snapshot-restore " + c.name,
			decode: func(ctx context.Context, filename string) (any, error) {
				return DecodeServerRestoreServiceConfig(ctx, filename, c.command)
			},
			defaults: func() (any, error) {
				return dtoToServerRestoreServiceConfig(dto.DefaultServerRestore(), c.command)
			},
			schema: func() any { return dto.DefaultServerRestore() },
		})
	}

	return decoders
}

// nullDocuments are YAML documents that decode to null, e.g. a templated
// config file rendered from an empty value.
var nullDocuments = []struct {
	name    string
	content string
}{
	{name: "tilde", content: tildeDocument},
	{name: "null keyword", content: "null\n"},
	{name: "document marker with tilde", content: "---\n~\n"},
	{name: "document marker only", content: "---\n"},
	{name: "comment then tilde", content: "# rendered\n~\n"},
}

const (
	nullDocFilename = "null_doc.yaml"
	tildeDocument   = "~\n"
)

// TestDecodeServiceConfig_NullDocument checks that every config decoder treats
// a null YAML document as an empty config and returns the defaults.
func TestDecodeServiceConfig_NullDocument(t *testing.T) {
	t.Parallel()

	for _, doc := range nullDocuments {
		t.Run(doc.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, nullDocFilename, doc.content)

			for _, tt := range nullDocDecoders() {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()

					want, err := tt.defaults()
					require.NoError(t, err)

					var got any

					require.NotPanics(t, func() {
						got, err = tt.decode(t.Context(), filename)
					})
					require.NoError(t, err)
					assert.Equal(t, want, got)
				})
			}
		})
	}
}

// TestDecodeBackupServiceConfig_NullDocumentFailsValidation pins the
// user-visible outcome of a null backup config: a validation error instead of
// a panic. Equivalence of all null documents to the defaults is covered by
// TestDecodeServiceConfig_NullDocument, so one document is enough here.
func TestDecodeBackupServiceConfig_NullDocumentFailsValidation(t *testing.T) {
	t.Parallel()

	filename := createTempFile(t, nullDocFilename, tildeDocument)

	var (
		config *BackupServiceConfig
		err    error
	)

	require.NotPanics(t, func() {
		config, err = DecodeBackupServiceConfig(t.Context(), filename)
	})
	require.NoError(t, err)
	require.NotNil(t, config)
	assert.ErrorContains(t, config.Validate(), "must specify either estimate, output-file or directory")
}

func TestDecodeFromFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		filename  string
		content   string
		setupFile bool
		wantErr   string
	}{
		{
			name:      "valid yaml decode to dto.Backup",
			filename:  "valid.yaml",
			content:   validBackupYAML,
			setupFile: true,
			wantErr:   "",
		},
		{
			name:      "empty filename",
			filename:  "",
			content:   "",
			setupFile: false,
			wantErr:   "config path is empty",
		},
		{
			name:      "non-existent file",
			filename:  "missing.yaml",
			content:   "",
			setupFile: false,
			wantErr:   "failed to open config file missing.yaml:",
		},
		{
			name:      "invalid yaml syntax",
			filename:  "invalid.yaml",
			content:   invalidYAML,
			setupFile: true,
			wantErr:   "failed to decode config file",
		},
		{
			name:      "unknown fields in yaml",
			filename:  "unknown_fields.yaml",
			content:   "unknown_field: value\napp:\n  log-level: info",
			setupFile: true,
			wantErr:   "failed to decode config file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var tempFile string
			if tt.setupFile {
				tempFile = createTempFile(t, tt.filename, tt.content)
			}

			filename := tt.filename
			if tt.setupFile {
				filename = tempFile
			}

			var params dto.Backup

			err := decodeFromFile(filename, &params)

			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestDumpFile(t *testing.T) {
	logLevel := "info"

	tests := []struct {
		name     string
		filename string
		params   any
		wantErr  string
	}{
		{
			name:     "valid struct dump",
			filename: "valid_dump.yaml",
			params: dto.Backup{
				App: dto.App{
					LogLevel: new(logLevel),
				},
			},
			wantErr: "",
		},
		{
			name:     "nil params",
			filename: "nil_dump.yaml",
			params:   nil,
			wantErr:  "",
		},
		{
			name:     "complex nested struct",
			filename: "map_dump.yaml",
			params: map[string]any{
				"key1": "value1",
				"key2": map[string]string{
					"nested": "value",
				},
			},
			wantErr: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if _, err := os.Stat(tt.filename); err == nil {
					_ = os.Remove(tt.filename)
				}
			}()

			err := DumpFile(tt.filename, tt.params)

			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)

			// Verify file was created and contains data
			info, err := os.Stat(tt.filename)
			require.NoError(t, err)
			require.Positive(t, info.Size())
		})
	}
}

// Helper function to create temporary files for testing
func createTempFile(t *testing.T, name, content string) string {
	t.Helper()

	tempDir := t.TempDir()
	tempFile := filepath.Join(tempDir, name)

	err := os.WriteFile(tempFile, []byte(content), 0o600)
	require.NoError(t, err)

	return tempFile
}

func TestDecodeServerBackupServiceConfig(t *testing.T) {
	t.Parallel()

	filename := createTempFile(t, "valid_server_backup.yaml", validServerBackupYAML)

	tests := []struct {
		name    string
		command ServerBackupCommand
		// assert checks that only the section belonging to the subcommand is
		// populated. The others must stay nil so their validation is skipped.
		assert func(t *testing.T, cfg *ServerBackupServiceConfig)
	}{
		{
			name:    "start reads the backup section",
			command: ServerBackupCommandStart,
			assert: func(t *testing.T, cfg *ServerBackupServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Start)
				assert.Nil(t, cfg.List)
				assert.Nil(t, cfg.Validation)
				assert.Nil(t, cfg.Progress)

				assert.Equal(t, "test", cfg.Start.Namespace)
				assert.Equal(t, "backups/daily", cfg.Start.Path)
				assert.Equal(t, "set1,set2", cfg.Start.SetList)
				assert.Equal(t, "bin1,bin2", cfg.Start.BinList)
				assert.Equal(t, "kwGTUQKkYmluMQE=", cfg.Start.FilterExp)
				assert.True(t, cfg.Start.NoIndexes)
				assert.True(t, cfg.Start.NoConfig)
				assert.Equal(t, string(infomodels.BackupPolicyBestEffort), cfg.Start.Policy)
				assert.True(t, cfg.Start.Async)
				assert.Equal(t, 10, cfg.S3Throughput)
			},
		},
		{
			name:    "list reads the list section",
			command: ServerBackupCommandList,
			assert: func(t *testing.T, cfg *ServerBackupServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.List)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.Validation)
				assert.Nil(t, cfg.Progress)

				assert.Equal(t, "some/prefix", cfg.List.Path)
				// Only start sends the throughput to the server.
				assert.Zero(t, cfg.S3Throughput)
			},
		},
		{
			name:    "validate reads the validate section",
			command: ServerBackupCommandValidate,
			assert: func(t *testing.T, cfg *ServerBackupServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Validation)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.List)
				assert.Nil(t, cfg.Progress)

				assert.Equal(t, testServerBackupID, cfg.Validation.JobID)
				assert.Equal(t, testServerBackupKeyPrefix, cfg.Validation.Path)
				assert.Equal(t, 500, cfg.Validation.SampleSize)
				assert.True(t, cfg.Validation.ParseSegments)
				assert.Equal(t, "issues.jsonl", cfg.Validation.IssuesFile)
			},
		},
		{
			name:    "progress reads the progress section",
			command: ServerBackupCommandProgress,
			assert: func(t *testing.T, cfg *ServerBackupServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Progress)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.List)
				assert.Nil(t, cfg.Validation)
				assert.Nil(t, cfg.Abort)

				assert.Equal(t, testServerBackupID, cfg.Progress.JobID)
				assert.Equal(t, testServerBackupKeyPrefix, cfg.Progress.Path)
				assert.True(t, cfg.Progress.Watch)
			},
		},
		{
			name:    "abort reads the abort section",
			command: ServerBackupCommandAbort,
			assert: func(t *testing.T, cfg *ServerBackupServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Abort)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.List)
				assert.Nil(t, cfg.Validation)
				assert.Nil(t, cfg.Progress)

				assert.Equal(t, testServerBackupID, cfg.Abort.JobID)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := DecodeServerBackupServiceConfig(t.Context(), filename, tt.command)
			require.NoError(t, err)
			require.NotNil(t, cfg)

			// The shared sections are always present.
			require.NotNil(t, cfg.App)
			require.NotNil(t, cfg.ClientConfig)
			require.NotNil(t, cfg.AwsS3)
			assert.Equal(t, "my-bucket", cfg.AwsS3.BucketName)
			assert.Equal(t, "eu-central-1", cfg.AwsS3.Region)

			tt.assert(t, cfg)

			// Only the populated section is validated, so a config carrying a
			// single subcommand's settings passes for that subcommand.
			require.NoError(t, cfg.Validate(false))
		})
	}
}

func TestDecodeServerServiceConfig_RemovedKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		yaml    string
		decode  func(ctx context.Context, filename string) error
		wantKey string
	}{
		{
			name:    "backup enable-change-stream",
			yaml:    "backup:\n  enable-change-stream: true\n",
			wantKey: "enable-change-stream",
			decode: func(ctx context.Context, filename string) error {
				_, err := DecodeServerBackupServiceConfig(ctx, filename, ServerBackupCommandStart)
				return err
			},
		},
		{
			name:    "restore backup-id",
			yaml:    "restore:\n  backup-id: 261025T120000-ab12\n",
			wantKey: "backup-id",
			decode: func(ctx context.Context, filename string) error {
				_, err := DecodeServerRestoreServiceConfig(ctx, filename, ServerRestoreCommandStart)
				return err
			},
		},
		{
			name:    "restore parallel",
			yaml:    "restore:\n  parallel: 8\n",
			wantKey: "parallel",
			decode: func(ctx context.Context, filename string) error {
				_, err := DecodeServerRestoreServiceConfig(ctx, filename, ServerRestoreCommandStart)
				return err
			},
		},
		{
			name:    "restore restore-download-threads",
			yaml:    "restore:\n  restore-download-threads: 8\n",
			wantKey: "restore-download-threads",
			decode: func(ctx context.Context, filename string) error {
				_, err := DecodeServerRestoreServiceConfig(ctx, filename, ServerRestoreCommandStart)
				return err
			},
		},
		{
			// The restore job id is generated when the restore starts.
			name:    "restore job-id",
			yaml:    "restore:\n  job-id: rst-1\n",
			wantKey: "job-id",
			decode: func(ctx context.Context, filename string) error {
				_, err := DecodeServerRestoreServiceConfig(ctx, filename, ServerRestoreCommandStart)
				return err
			},
		},
		{
			name:    "prepare section",
			yaml:    "prepare:\n  job-id: rst-1\n",
			wantKey: "prepare",
			decode: func(ctx context.Context, filename string) error {
				_, err := DecodeServerRestoreServiceConfig(ctx, filename, ServerRestoreCommandStart)
				return err
			},
		},
		{
			name:    "abort backup-id",
			yaml:    "abort:\n  backup-id: 261025T120000-ab12\n",
			wantKey: "backup-id",
			decode: func(ctx context.Context, filename string) error {
				_, err := DecodeServerRestoreServiceConfig(ctx, filename, ServerRestoreCommandAbort)
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, "removed_key.yaml", tt.yaml)

			require.ErrorContains(t, tt.decode(t.Context(), filename), tt.wantKey)
		})
	}
}

func TestDecodeServerRestoreServiceConfig(t *testing.T) {
	t.Parallel()

	filename := createTempFile(t, "valid_server_restore.yaml", validServerRestoreYAML)

	tests := []struct {
		name    string
		command ServerRestoreCommand
		assert  func(t *testing.T, cfg *ServerRestoreServiceConfig)
	}{
		{
			name:    "start reads the restore section",
			command: ServerRestoreCommandStart,
			assert: func(t *testing.T, cfg *ServerRestoreServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Start)
				assert.Nil(t, cfg.Progress)
				assert.Nil(t, cfg.Abort)

				assert.Equal(t, "test", cfg.Start.Namespace)
				assert.Equal(t, testServerBackupID, cfg.Start.BackupIDs)
				assert.Equal(t, "some/prefix", cfg.Start.Path)
				assert.Equal(t, "set1", cfg.Start.SetList)
				assert.True(t, cfg.Start.NoIndexes)
				assert.True(t, cfg.Start.NoUDFs)
				assert.Equal(t, string(infomodels.RestorePolicyFuzzy), cfg.Start.Policy)
				assert.Equal(t, 16, cfg.Start.ParallelWriters)
				assert.Equal(t, 4, cfg.Start.ParallelDownloadThreads)
				assert.Equal(t, 1000, cfg.Start.RecordsPerSecond)
				assert.Equal(t, new(500), cfg.Start.MaxInflight)
				assert.Equal(t, new(2000), cfg.Start.RetryBaseInterval)
				assert.Equal(t, new(1.5), cfg.Start.RetryMultiplier)
				assert.Equal(t, new(3), cfg.Start.RetryMaxAttempts)
				assert.Equal(t, new(true), cfg.Start.IgnoreRecordError)
				assert.True(t, cfg.Start.Async)
				assert.Equal(t, 3600, cfg.Start.ExtraTTL)
			},
		},
		{
			name:    "progress reads the progress section",
			command: ServerRestoreCommandProgress,
			assert: func(t *testing.T, cfg *ServerRestoreServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Progress)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.Abort)

				assert.Equal(t, "test", cfg.Progress.Namespace)
				assert.Equal(t, testServerRestoreJobID, cfg.Progress.JobID)
				assert.True(t, cfg.Progress.Watch)
			},
		},
		{
			name:    "abort reads the abort section",
			command: ServerRestoreCommandAbort,
			assert: func(t *testing.T, cfg *ServerRestoreServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Abort)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.Progress)

				assert.Equal(t, "test", cfg.Abort.Namespace)
				assert.Equal(t, testServerRestoreJobID, cfg.Abort.JobID)
			},
		},
		{
			name:    "open reads the open section",
			command: ServerRestoreCommandOpen,
			assert: func(t *testing.T, cfg *ServerRestoreServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.Open)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.Abort)
				assert.Nil(t, cfg.ClearStorage)

				assert.Equal(t, "test", cfg.Open.Namespace)
				assert.Equal(t, testServerRestoreJobID, cfg.Open.JobID)
				assert.True(t, cfg.Open.Async)
			},
		},
		{
			name:    "clear storage reads the clear-storage section",
			command: ServerRestoreCommandClearStorage,
			assert: func(t *testing.T, cfg *ServerRestoreServiceConfig) {
				t.Helper()

				require.NotNil(t, cfg.ClearStorage)
				assert.Nil(t, cfg.Start)
				assert.Nil(t, cfg.Abort)
				assert.Nil(t, cfg.Open)

				assert.Equal(t, "test", cfg.ClearStorage.Namespace)
				assert.Equal(t, testServerRestoreJobID, cfg.ClearStorage.JobID)
				assert.True(t, cfg.ClearStorage.Async)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := DecodeServerRestoreServiceConfig(t.Context(), filename, tt.command)
			require.NoError(t, err)
			require.NotNil(t, cfg)

			require.NotNil(t, cfg.App)
			require.NotNil(t, cfg.ClientConfig)
			require.NotNil(t, cfg.AwsS3)
			assert.Equal(t, "my-bucket", cfg.AwsS3.BucketName)

			tt.assert(t, cfg)

			require.NoError(t, cfg.Validate(false))
		})
	}
}

func TestDecodeServerServiceConfigErrors(t *testing.T) {
	t.Parallel()

	t.Run("unknown field is rejected", func(t *testing.T) {
		t.Parallel()

		filename := createTempFile(t, "unknown_field.yaml", "backup:\n  namespace: ns1\n  bogus: 1\n")

		cfg, err := DecodeServerBackupServiceConfig(t.Context(), filename, ServerBackupCommandStart)
		require.Error(t, err)
		require.Nil(t, cfg)
		assert.Contains(t, err.Error(), "field bogus not found")
	})

	t.Run("missing file", func(t *testing.T) {
		t.Parallel()

		cfg, err := DecodeServerBackupServiceConfig(t.Context(), "non_existent.yaml", ServerBackupCommandStart)
		require.Error(t, err)
		require.Nil(t, cfg)
		assert.Contains(t, err.Error(), "failed to open config file non_existent.yaml:")
	})

	t.Run("empty path", func(t *testing.T) {
		t.Parallel()

		cfg, err := DecodeServerRestoreServiceConfig(t.Context(), "", ServerRestoreCommandStart)
		require.Error(t, err)
		require.Nil(t, cfg)
		assert.Contains(t, err.Error(), "config path is empty")
	})

	t.Run("unknown subcommand", func(t *testing.T) {
		t.Parallel()

		filename := createTempFile(t, "unknown_command.yaml", validServerBackupYAML)

		cfg, err := DecodeServerBackupServiceConfig(t.Context(), filename, ServerBackupCommand(99))
		require.Error(t, err)
		require.Nil(t, cfg)
		assert.Contains(t, err.Error(), "unknown snapshot-backup command")
	})
}

// TestDecodeServerRestoreHydrateReplica pins down that hydrate-replica reaches the model
// from the YAML as given, false included, and stays unset when the key is left out, so
// that the validation can tell a setting of the other policy apart from an unset one.
func TestDecodeServerRestoreHydrateReplica(t *testing.T) {
	t.Parallel()

	const (
		restoreSection = `
restore:
  namespace: test
  backup-ids:
    - 261025T120000-ab12
`
		strictSection = restoreSection + "  policy: strict\n"
		hydrateTrue   = "  hydrate-replica: true\n"
	)

	tests := []struct {
		name       string
		giveYAML   string
		want       *bool
		wantErrMsg string
	}{
		{name: "left out", giveYAML: strictSection},
		{name: "false", giveYAML: strictSection + "  hydrate-replica: false\n", want: new(false)},
		{name: "true", giveYAML: strictSection + hydrateTrue, want: new(true)},
		{
			// The policy has no default: a cold restore is never started by leaving it out.
			name:       "without a policy",
			giveYAML:   restoreSection,
			wantErrMsg: "policy is required",
		},
		{
			name:       "with the fuzzy policy",
			giveYAML:   restoreSection + "  policy: fuzzy\n" + hydrateTrue,
			want:       new(true),
			wantErrMsg: "hydrate-replica requires policy strict",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, "server_restore.yaml", tt.giveYAML)

			cfg, err := DecodeServerRestoreServiceConfig(t.Context(), filename, ServerRestoreCommandStart)
			require.NoError(t, err)
			require.NotNil(t, cfg.Start)

			assert.Equal(t, tt.want, cfg.Start.HydrateReplica)

			err = cfg.Start.Validate()
			if tt.wantErrMsg != "" {
				require.ErrorContains(t, err, tt.wantErrMsg)
				return
			}

			require.NoError(t, err)
		})
	}
}

// TestDecodeServiceConfig_SecretWithoutAgent checks that every configuration file
// resolves its Secret Agent references when it is decoded: a reference with no
// Secret Agent section is rejected instead of being passed on as text.
func TestDecodeServiceConfig_SecretWithoutAgent(t *testing.T) {
	t.Parallel()

	const referenceYAML = "cluster:\n  user: secrets:resource:key\n"

	tests := []struct {
		name string
		give func(ctx context.Context, filename string) error
	}{
		{
			name: sectionBackup,
			give: func(ctx context.Context, filename string) error {
				_, err := DecodeBackupServiceConfig(ctx, filename)
				return err
			},
		},
		{
			name: sectionRestore,
			give: func(ctx context.Context, filename string) error {
				_, err := DecodeRestoreServiceConfig(ctx, filename)
				return err
			},
		},
		{
			name: "snapshot-backup",
			give: func(ctx context.Context, filename string) error {
				_, err := DecodeServerBackupServiceConfig(ctx, filename, ServerBackupCommandStart)
				return err
			},
		},
		{
			name: "snapshot-restore",
			give: func(ctx context.Context, filename string) error {
				_, err := DecodeServerRestoreServiceConfig(ctx, filename, ServerRestoreCommandStart)
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			filename := createTempFile(t, "secret_without_agent.yaml", referenceYAML)

			err := tt.give(t.Context(), filename)
			require.ErrorIs(t, err, secrets.ErrNoSecretAgent)
			assert.ErrorContains(t, err, "cluster.user")
		})
	}
}

// Names of the configuration files and their sections, for the list tests.
const (
	nameScanBackupFile      = "scan backup file"
	nameScanRestoreFile     = "scan restore file"
	nameSnapshotBackupFile  = "snapshot backup file"
	nameSnapshotRestoreFile = "snapshot restore file"
	sectionBackup           = "backup"
	sectionRestore          = "restore"
	setListKey              = ".set-list"
	// wantElementComma ends the error for a YAML list element that holds a comma.
	wantElementComma = ` element at position 1 must not contain ","`
)

// TestDtoToServiceConfig_ListElements checks for every configuration file that the
// conversion rejects a list element that holds a comma, before it is joined with the
// other elements and would split into two.
func TestDtoToServiceConfig_ListElements(t *testing.T) {
	t.Parallel()

	const (
		elementComma = "a,b"

		wantBackupSets  = sectionBackup + setListKey + wantElementComma
		wantRestoreSets = sectionRestore + setListKey + wantElementComma
	)

	tests := []struct {
		name    string
		convert func() (any, error)
		wantErr string
	}{
		{name: nameScanBackupFile, convert: func() (any, error) {
			b := dto.DefaultBackup()
			b.Backup.SetList = []string{elementComma}

			return dtoToBackupServiceConfig(b)
		}, wantErr: wantBackupSets},
		{name: nameScanRestoreFile, convert: func() (any, error) {
			r := dto.DefaultRestore()
			r.Restore.SetList = []string{elementComma}

			return dtoToRestoreServiceConfig(r)
		}, wantErr: wantRestoreSets},
		{name: nameSnapshotBackupFile, convert: func() (any, error) {
			b := dto.DefaultServerBackup()
			b.Backup.SetList = []string{elementComma}

			return dtoToServerBackupServiceConfig(b, ServerBackupCommandStart)
		}, wantErr: wantBackupSets},
		{name: nameSnapshotRestoreFile, convert: func() (any, error) {
			r := dto.DefaultServerRestore()
			r.Restore.SetList = []string{elementComma}

			return dtoToServerRestoreServiceConfig(r, ServerRestoreCommandStart)
		}, wantErr: wantRestoreSets},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := tt.convert()
			require.EqualError(t, err, tt.wantErr)
			assert.Nil(t, cfg)
		})
	}
}

// TestDecodeServiceConfig_ListsBeforeSecrets checks for every configuration file that
// an invalid list is reported before the secrets are loaded: the Secret Agent of the
// file cannot be reached, and its error would otherwise hide the list error.
func TestDecodeServiceConfig_ListsBeforeSecrets(t *testing.T) {
	t.Parallel()

	const (
		// unreachableAgent points to a port that nothing listens on, and the cluster
		// password is a reference to resolve through it.
		unreachableAgent = "secret-agent:\n  address: 127.0.0.1\n  port: 1\n" +
			"cluster:\n  password: secrets:resource:key\n"
		commaSetList = "  set-list: [\"a,b\"]\n"
	)

	tests := []struct {
		name    string
		section string
		decode  func(ctx context.Context, filename string) (any, error)
	}{
		{name: nameScanBackupFile, section: sectionBackup, decode: func(ctx context.Context, f string) (any, error) {
			return DecodeBackupServiceConfig(ctx, f)
		}},
		{name: nameScanRestoreFile, section: sectionRestore, decode: func(ctx context.Context, f string) (any, error) {
			return DecodeRestoreServiceConfig(ctx, f)
		}},
		{name: nameSnapshotBackupFile, section: sectionBackup, decode: func(ctx context.Context, f string) (any, error) {
			return DecodeServerBackupServiceConfig(ctx, f, ServerBackupCommandStart)
		}},
		{name: nameSnapshotRestoreFile, section: sectionRestore, decode: func(ctx context.Context, f string) (any, error) {
			return DecodeServerRestoreServiceConfig(ctx, f, ServerRestoreCommandStart)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			file := createTempFile(t, "lists.yaml", unreachableAgent+tt.section+":\n"+commaSetList)

			cfg, err := tt.decode(t.Context(), file)
			require.EqualError(t, err, tt.section+setListKey+wantElementComma)
			assert.Nil(t, cfg)
		})
	}
}
