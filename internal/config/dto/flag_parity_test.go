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
	"maps"
	"reflect"
	"slices"
	"testing"

	appflags "github.com/aerospike/absctl/internal/flags"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/testutil"
	"github.com/aerospike/tools-common-go/flags"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const (
	parityBackup          = "backup"
	parityRestore         = "restore"
	paritySnapshotBackup  = "snapshot-backup"
	paritySnapshotRestore = "snapshot-restore"

	modelStart    = "start"
	modelProgress = "progress"
	modelAbort    = "abort"

	reasonConfigFile  = "the configuration file itself"
	reasonHelp        = "prints help"
	reasonSeeds       = "set per seed in cluster.seeds"
	reasonNice        = "deprecated in favor of --bandwidth"
	reasonReadRetry   = "backup reads only its state file, with the default read retries"
	reasonRestoreOnly = "used by restore only: the scan YAML schema is shared by backup and restore"
	reasonBackupOnly  = "used by backup only: the scan YAML schema is shared by backup and restore"

	fieldStorageClass        = "StorageClass"
	fieldChunkSize           = "ChunkSize"
	fieldBlockSize           = "BlockSize"
	fieldUploadConcurrency   = "UploadConcurrency"
	fieldCalculateChecksum   = "CalculateChecksum"
	fieldRestorePollDuration = "RestorePollDuration"
	fieldAccessTier          = "AccessTier"
)

// parityCommand is one command whose flags and YAML configuration file are compared.
type parityCommand struct {
	name     string
	sections func() []FlagSection
	schema   func() any
	// flagsWithoutKey are the flags that have no YAML key, with the reason.
	flagsWithoutKey map[string]string
	// keysWithoutFlag are the YAML keys that no flag maps to, with the reason.
	keysWithoutFlag map[string]string
}

func parityCommands() []parityCommand {
	serverFlagsWithoutKey := map[string]string{
		appflags.FlagConfig: reasonConfigFile,
		appflags.FlagHelp:   reasonHelp,
		"host":              reasonSeeds,
		"port":              reasonSeeds,
		"tls-name":          reasonSeeds,
	}

	scanFlagsWithoutKey := maps.Clone(serverFlagsWithoutKey)
	scanFlagsWithoutKey["nice"] = reasonNice

	keysWithoutFlag := map[string]string{
		"cluster.seeds": "mirrors --host, --port and --tls-name",
	}

	backupKeysWithoutFlag := maps.Clone(keysWithoutFlag)
	maps.Copy(backupKeysWithoutFlag, map[string]string{
		"aws.s3.restore-poll-duration":        reasonRestoreOnly,
		"aws.s3.tier":                         reasonRestoreOnly,
		"azure.blob.rehydrate-poll-duration":  reasonRestoreOnly,
		"aws.s3.retry-read-backoff":           reasonReadRetry,
		"aws.s3.retry-read-multiplier":        reasonReadRetry,
		"aws.s3.retry-read-max-attempts":      reasonReadRetry,
		"gcp.storage.retry-read-backoff":      reasonReadRetry,
		"gcp.storage.retry-read-multiplier":   reasonReadRetry,
		"gcp.storage.retry-read-max-attempts": reasonReadRetry,
		"azure.blob.retry-read-backoff":       reasonReadRetry,
		"azure.blob.retry-read-multiplier":    reasonReadRetry,
		"azure.blob.retry-read-max-attempts":  reasonReadRetry,
	})

	restoreKeysWithoutFlag := maps.Clone(keysWithoutFlag)
	maps.Copy(restoreKeysWithoutFlag, map[string]string{
		"aws.s3.storage-class":           reasonBackupOnly,
		"aws.s3.chunk-size":              reasonBackupOnly,
		"aws.s3.upload-concurrency":      reasonBackupOnly,
		"aws.s3.calculate-checksum":      reasonBackupOnly,
		"gcp.storage.chunk-size":         reasonBackupOnly,
		"gcp.storage.calculate-checksum": reasonBackupOnly,
		"azure.blob.upload-concurrency":  reasonBackupOnly,
		"azure.blob.calculate-checksum":  reasonBackupOnly,
		"azure.blob.block-size":          reasonBackupOnly,
	})

	return []parityCommand{
		{
			name:            parityBackup,
			sections:        func() []FlagSection { return ScanFlagSections(appflags.OperationBackup) },
			schema:          func() any { return DefaultBackup() },
			flagsWithoutKey: scanFlagsWithoutKey,
			keysWithoutFlag: backupKeysWithoutFlag,
		},
		{
			name:            parityRestore,
			sections:        func() []FlagSection { return ScanFlagSections(appflags.OperationRestore) },
			schema:          func() any { return DefaultRestore() },
			flagsWithoutKey: scanFlagsWithoutKey,
			keysWithoutFlag: restoreKeysWithoutFlag,
		},
		{
			name:            paritySnapshotBackup,
			sections:        ServerBackupFlagSections,
			schema:          func() any { return DefaultServerBackup() },
			flagsWithoutKey: serverFlagsWithoutKey,
			keysWithoutFlag: keysWithoutFlag,
		},
		{
			name:            paritySnapshotRestore,
			sections:        ServerRestoreFlagSections,
			schema:          func() any { return DefaultServerRestore() },
			flagsWithoutKey: serverFlagsWithoutKey,
			keysWithoutFlag: keysWithoutFlag,
		},
	}
}

// TestFlagYAMLParity checks that every flag maps to a key of the YAML configuration
// file and every key maps back to a flag, except the listed ones.
func TestFlagYAMLParity(t *testing.T) {
	t.Parallel()

	for _, tt := range parityCommands() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			keys := yamlLeafPaths(t, tt.schema())
			mapped := make(map[string]bool, len(keys))
			withoutKey := make(map[string]string)

			sections := tt.sections()
			for i := range sections {
				sec := &sections[i]

				sec.FlagSet.VisitAll(func(f *pflag.Flag) {
					path := sec.YAMLPath(f)
					if path == "" {
						withoutKey[f.Name] = tt.flagsWithoutKey[f.Name]

						return
					}

					assert.Contains(t, keys, path, "flag --%s maps to a missing YAML key", f.Name)

					mapped[path] = true
				})
			}

			assert.Equal(t, tt.flagsWithoutKey, withoutKey, "flags without a YAML key")

			var unmapped []string

			for _, key := range keys {
				if !mapped[key] {
					unmapped = append(unmapped, key)
				}
			}

			assert.ElementsMatch(t, slices.Collect(maps.Keys(tt.keysWithoutFlag)), unmapped,
				"YAML keys without a flag")
		})
	}
}

// yamlLeafPaths returns the dot paths of the keys of schema that are not sections.
func yamlLeafPaths(t *testing.T, schema any) []string {
	t.Helper()

	var doc yaml.Node
	require.NoError(t, doc.Encode(schema))
	require.Equal(t, yaml.MappingNode, doc.Kind)

	var paths []string

	testutil.WalkYAMLLeaves(&doc, func(path string, _, _ *yaml.Node) {
		paths = append(paths, path)
	})

	return paths
}

// parityModel is one model built both from the defaults of the flags and from the
// default YAML configuration.
type parityModel struct {
	name      string
	fromFlags func(t *testing.T) any
	fromYAML  func(t *testing.T) any
	// ignore are the fields of the model that are not compared, with the reason.
	ignore map[string]string
}

// TestFlagYAMLDefaultsParity checks that an empty command line and an empty YAML
// configuration file give the same models.
func TestFlagYAMLDefaultsParity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		models []parityModel
	}{
		{name: parityBackup, models: scanBackupParityModels()},
		{name: parityRestore, models: scanRestoreParityModels()},
		{name: paritySnapshotBackup, models: snapshotBackupParityModels()},
		{name: paritySnapshotRestore, models: snapshotRestoreParityModels()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, m := range tt.models {
				t.Run(m.name, func(t *testing.T) {
					t.Parallel()

					assert.Equal(t, withoutFields(t, m.fromFlags(t), m.ignore),
						withoutFields(t, m.fromYAML(t), m.ignore))
				})
			}
		})
	}
}

// withoutFields returns model, a pointer to a struct, with the fields named in
// ignore set to their zero values. Promoted fields can be named directly.
func withoutFields(t *testing.T, model any, ignore map[string]string) any {
	t.Helper()

	v := reflect.ValueOf(model)
	require.Equal(t, reflect.Pointer, v.Kind())

	for name := range ignore {
		field := v.Elem().FieldByName(name)
		require.True(t, field.IsValid(), "no field %s in %T", name, model)

		field.SetZero()
	}

	return model
}

// parseEmpty parses an empty command line with the flag sets.
func parseEmpty(t *testing.T, flagSets ...*pflag.FlagSet) {
	t.Helper()

	for _, fs := range flagSets {
		require.NoError(t, fs.Parse(nil))
	}
}

// flagGroup is a group of flags of internal/flags.
type flagGroup interface {
	NewFlagSet() *pflag.FlagSet
}

// fromFlags returns the model that get reads from the flags of newFlags parsed from an
// empty command line.
func fromFlags[F flagGroup, M any](newFlags func() F, get func(F) M) func(t *testing.T) any {
	return func(t *testing.T) any {
		t.Helper()

		f := newFlags()
		parseEmpty(t, f.NewFlagSet())

		return get(f)
	}
}

// fromYAML returns the model that toModel builds from the default YAML configuration.
func fromYAML[M any](toModel func() M) func(t *testing.T) any {
	return func(*testing.T) any { return toModel() }
}

// withArg returns newFlags bound to arg, such as an operation or a mode.
func withArg[A any, F any](newFlags func(A) F, arg A) func() F {
	return func() F { return newFlags(arg) }
}

// sharedParityModels returns the models of the sections that every command has.
func sharedParityModels(app *App, cluster *Cluster, sa *SecretAgent) []parityModel {
	return []parityModel{
		{
			name:      "app",
			fromFlags: fromFlags(appflags.NewApp, (*appflags.App).GetApp),
			fromYAML:  fromYAML(app.ToModelApp),
		},
		{
			name: "cluster",
			fromFlags: func(t *testing.T) any {
				t.Helper()

				f := flags.NewDefaultAerospikeFlags()
				fs := f.NewFlagSet(flags.DefaultWrapHelpString)
				appflags.PrepareAerospikeFlags(fs)
				parseEmpty(t, fs)

				return f.NewAerospikeConfig()
			},
			fromYAML: func(t *testing.T) any {
				t.Helper()

				cfg, err := cluster.ToAerospikeConfig()
				require.NoError(t, err)

				return cfg
			},
		},
		{
			name:      "client policy",
			fromFlags: fromFlags(appflags.NewClientPolicy, (*appflags.ClientPolicy).GetClientPolicy),
			fromYAML:  fromYAML(cluster.ToModelClientPolicy),
		},
		{
			name:      "secret agent",
			fromFlags: fromFlags(appflags.NewSecretAgent, (*appflags.SecretAgent).GetSecretAgent),
			fromYAML:  fromYAML(sa.ToModelSecretAgent),
		},
	}
}

// scanStorageParityModels returns the models of the sections that the scan backup
// and restore commands share.
func scanStorageParityModels(
	op appflags.Operation, compression *Compression, encryption *Encryption,
	s3 *AwsS3, gcp *GcpStorage, azure *AzureBlob,
) []parityModel {
	// The settings that the other operation uses have no flags for op.
	ignoreS3 := map[string]string{
		fieldStorageClass:      reasonBackupOnly,
		fieldChunkSize:         reasonBackupOnly,
		fieldUploadConcurrency: reasonBackupOnly,
		fieldCalculateChecksum: reasonBackupOnly,
	}
	ignoreGcp := map[string]string{
		fieldChunkSize:         reasonBackupOnly,
		fieldCalculateChecksum: reasonBackupOnly,
	}
	ignoreAzure := map[string]string{
		fieldBlockSize:         reasonBackupOnly,
		fieldUploadConcurrency: reasonBackupOnly,
		fieldCalculateChecksum: reasonBackupOnly,
	}

	if op == appflags.OperationBackup {
		ignoreS3 = map[string]string{
			fieldRestorePollDuration: reasonRestoreOnly,
			fieldAccessTier:          reasonRestoreOnly,
		}
		ignoreGcp = nil
		ignoreAzure = map[string]string{
			fieldRestorePollDuration: reasonRestoreOnly,
		}
	}

	return []parityModel{
		{
			name:      "compression",
			fromFlags: fromFlags(withArg(appflags.NewCompression, op), (*appflags.Compression).GetCompression),
			fromYAML:  fromYAML(compression.ToModelCompression),
		},
		{
			name:      "encryption",
			fromFlags: fromFlags(withArg(appflags.NewEncryption, op), (*appflags.Encryption).GetEncryption),
			fromYAML:  fromYAML(encryption.ToModelEncryption),
		},
		{
			name:      "aws s3",
			fromFlags: fromFlags(withArg(appflags.NewAwsS3, op), (*appflags.AwsS3).GetAwsS3),
			fromYAML:  fromYAML(s3.ToModelAwsS3),
			ignore:    ignoreS3,
		},
		{
			name:      "gcp storage",
			fromFlags: fromFlags(withArg(appflags.NewGcpStorage, op), (*appflags.GcpStorage).GetGcpStorage),
			fromYAML:  fromYAML(gcp.ToModelGcpStorage),
			ignore:    ignoreGcp,
		},
		{
			name:      "azure blob",
			fromFlags: fromFlags(withArg(appflags.NewAzureBlob, op), (*appflags.AzureBlob).GetAzureBlob),
			fromYAML:  fromYAML(azure.ToModelAzureBlob),
			ignore:    ignoreAzure,
		},
	}
}

func scanBackupParityModels() []parityModel {
	const op = appflags.OperationBackup

	d := DefaultBackup()

	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name: parityBackup,
			fromFlags: func(t *testing.T) any {
				t.Helper()

				f := appflags.NewBackup()
				parseEmpty(t, appflags.NewCommon(&f.Common, op).NewFlagSet(), f.NewFlagSet())

				return f.GetBackup()
			},
			fromYAML: fromYAML(d.ToModelBackup),
		},
		parityModel{
			name:      "local",
			fromFlags: fromFlags(withArg(appflags.NewLocal, op), (*appflags.Local).GetLocal),
			fromYAML:  fromYAML(d.Local.Disk.ToModelLocal),
		},
	)

	return append(result, scanStorageParityModels(
		op, &d.Compression, &d.Encryption, &d.Aws.S3, &d.Gcp.Storage, &d.Azure.Blob)...)
}

func scanRestoreParityModels() []parityModel {
	const op = appflags.OperationRestore

	d := DefaultRestore()

	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name: parityRestore,
			fromFlags: func(t *testing.T) any {
				t.Helper()

				f := appflags.NewRestore()
				parseEmpty(t, appflags.NewCommon(&f.Common, op).NewFlagSet(), f.NewFlagSet())

				return f.GetRestore()
			},
			fromYAML: fromYAML(d.ToModelRestore),
		},
	)

	return append(result, scanStorageParityModels(
		op, &d.Compression, &d.Encryption, &d.Aws.S3, &d.Gcp.Storage, &d.Azure.Blob)...)
}

// snapshotS3ParityModels returns the S3 models of the snapshot subcommands that use
// the S3 flags of the modes.
func snapshotS3ParityModels(toModel func() *models.SnapshotS3, modes ...appflags.SnapshotS3Mode) []parityModel {
	result := make([]parityModel, 0, len(modes))

	for _, mode := range modes {
		result = append(result, parityModel{
			name:      "s3 mode " + snapshotS3ModeName(mode),
			fromFlags: fromFlags(withArg(appflags.NewSnapshotS3, mode), (*appflags.SnapshotS3).GetSnapshotS3),
			fromYAML:  fromYAML(toModel),
		})
	}

	return result
}

func snapshotS3ModeName(mode appflags.SnapshotS3Mode) string {
	switch mode {
	case appflags.SnapshotS3ModeBackupStart:
		return "backup start"
	case appflags.SnapshotS3ModeRestoreStart:
		return "restore start"
	case appflags.SnapshotS3ModeReader:
		return "reader"
	case appflags.SnapshotS3ModeProgress:
		return modelProgress
	default:
		return "unknown"
	}
}

func snapshotBackupParityModels() []parityModel {
	d := DefaultServerBackup()

	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name:      modelStart,
			fromFlags: fromFlags(appflags.NewServerBackup, (*appflags.ServerBackup).GetServerBackup),
			fromYAML:  fromYAML(d.ToModelServerBackup),
		},
		parityModel{
			name:      "list",
			fromFlags: fromFlags(appflags.NewServerBackupList, (*appflags.ServerBackupList).GetServerBackupList),
			fromYAML:  fromYAML(d.ToModelServerBackupList),
		},
		parityModel{
			name: "validate",
			fromFlags: fromFlags(appflags.NewServerBackupValidate,
				(*appflags.ServerBackupValidate).GetServerBackupValidate),
			fromYAML: fromYAML(d.ToModelServerBackupValidate),
		},
		parityModel{
			name: modelProgress,
			fromFlags: fromFlags(appflags.NewServerBackupProgress,
				(*appflags.ServerBackupProgress).GetServerBackupProgress),
			fromYAML: fromYAML(d.ToModelServerBackupProgress),
		},
		parityModel{
			name:      modelAbort,
			fromFlags: fromFlags(appflags.NewServerBackupAbort, (*appflags.ServerBackupAbort).GetServerBackupAbort),
			fromYAML:  fromYAML(d.ToModelServerBackupAbort),
		},
	)

	return append(result, snapshotS3ParityModels(
		d.Aws.S3.ToModelSnapshotS3,
		appflags.SnapshotS3ModeBackupStart,
		appflags.SnapshotS3ModeReader,
		appflags.SnapshotS3ModeProgress,
	)...)
}

func snapshotRestoreParityModels() []parityModel {
	d := DefaultServerRestore()

	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name:      modelStart,
			fromFlags: fromFlags(appflags.NewServerRestore, (*appflags.ServerRestore).GetServerRestore),
			fromYAML:  fromYAML(d.ToModelServerRestore),
		},
		parityModel{
			name: modelProgress,
			fromFlags: fromFlags(appflags.NewServerRestoreProgress,
				(*appflags.ServerRestoreProgress).GetServerRestoreProgress),
			fromYAML: fromYAML(d.ToModelServerRestoreProgress),
		},
		parityModel{
			name:      modelAbort,
			fromFlags: fromFlags(appflags.NewServerRestoreAbort, (*appflags.ServerRestoreAbort).GetServerRestoreAbort),
			fromYAML:  fromYAML(d.ToModelServerRestoreAbort),
		},
		parityModel{
			name:      "open",
			fromFlags: fromFlags(appflags.NewServerRestoreOpen, (*appflags.ServerRestoreOpen).GetServerRestoreOpen),
			fromYAML:  fromYAML(d.ToModelServerRestoreOpen),
		},
		parityModel{
			name: "clear-storage",
			fromFlags: fromFlags(appflags.NewServerRestoreClearStorage,
				(*appflags.ServerRestoreClearStorage).GetServerRestoreClearStorage),
			fromYAML: fromYAML(d.ToModelServerRestoreClearStorage),
		},
	)

	return append(result, snapshotS3ParityModels(
		d.Aws.S3.ToModelSnapshotS3,
		appflags.SnapshotS3ModeRestoreStart,
	)...)
}
