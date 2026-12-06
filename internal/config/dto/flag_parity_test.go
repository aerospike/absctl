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
	"strconv"
	"strings"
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

	modelStart = "start"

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

	flagTLSEnable = "tls-enable"
	flagTLSCAPath = "tls-capath"
	flagTLSPrefix = "tls-"

	// parityString is the value that the value parity test sets for a string flag.
	parityString = "parity-value"
	// paritySecret is the value that the value parity test sets for a password flag.
	paritySecret = "parity-password"
	// parityCert is the value that the value parity test sets for a certificate flag:
	// a base64 encoded value, so that no file is read.
	parityCert = "b64:cGFyaXR5LWNlcnQ="
)

// parityValues are the values that the value parity test sets for the flags whose
// type has no generic non-default value, see parityValue.
var parityValues = map[string]string{
	"auth":                 "EXTERNAL",
	"password":             paritySecret,
	"tls-protocols":        "+TLSv1.3",
	"tls-cafile":           parityCert,
	"tls-certfile":         parityCert,
	"tls-keyfile":          parityCert,
	"tls-keyfile-password": paritySecret,
}

// parityCommand is one command whose flags and YAML configuration file are compared.
type parityCommand struct {
	name     string
	sections func() []FlagSection
	schema   func() any
	// models returns the models of the command built from the flags and from the
	// default YAML configuration with doc, if any, decoded onto it.
	models func(t *testing.T, doc []byte) []parityModel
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
	scanFlagsWithoutKey[appflags.FlagNice] = reasonNice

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
			name:     parityBackup,
			sections: func() []FlagSection { return ScanFlagSections(appflags.OperationBackup) },
			schema:   func() any { return DefaultBackup() },
			models: func(t *testing.T, doc []byte) []parityModel {
				t.Helper()

				return scanBackupParityModels(decodeOnto(t, doc, DefaultBackup))
			},
			flagsWithoutKey: scanFlagsWithoutKey,
			keysWithoutFlag: backupKeysWithoutFlag,
		},
		{
			name:     parityRestore,
			sections: func() []FlagSection { return ScanFlagSections(appflags.OperationRestore) },
			schema:   func() any { return DefaultRestore() },
			models: func(t *testing.T, doc []byte) []parityModel {
				t.Helper()

				return scanRestoreParityModels(decodeOnto(t, doc, DefaultRestore))
			},
			flagsWithoutKey: scanFlagsWithoutKey,
			keysWithoutFlag: restoreKeysWithoutFlag,
		},
		{
			name:     paritySnapshotBackup,
			sections: ServerBackupFlagSections,
			schema:   func() any { return DefaultServerBackup() },
			models: func(t *testing.T, doc []byte) []parityModel {
				t.Helper()

				return snapshotBackupParityModels(decodeOnto(t, doc, DefaultServerBackup))
			},
			flagsWithoutKey: serverFlagsWithoutKey,
			keysWithoutFlag: keysWithoutFlag,
		},
		{
			name:     paritySnapshotRestore,
			sections: ServerRestoreFlagSections,
			schema:   func() any { return DefaultServerRestore() },
			models: func(t *testing.T, doc []byte) []parityModel {
				t.Helper()

				return snapshotRestoreParityModels(decodeOnto(t, doc, DefaultServerRestore))
			},
			flagsWithoutKey: serverFlagsWithoutKey,
			keysWithoutFlag: keysWithoutFlag,
		},
	}
}

// decodeOnto returns the default DTO of newDefault with doc, if any, decoded onto it.
func decodeOnto[T any](t *testing.T, doc []byte, newDefault func() *T) *T {
	t.Helper()

	d := newDefault()
	if len(doc) > 0 {
		require.NoError(t, yaml.Unmarshal(doc, d))
	}

	return d
}

// TestFlagYAMLParity checks that every flag maps to its own key of the YAML
// configuration file and every key maps back to a flag, except the listed ones.
func TestFlagYAMLParity(t *testing.T) {
	t.Parallel()

	for _, tt := range parityCommands() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			keys := yamlLeafPaths(t, tt.schema())
			// mapped maps a YAML key to the flag that maps to it.
			mapped := make(map[string]string, len(keys))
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

					if other, ok := mapped[path]; ok {
						assert.Failf(t, "flags map to the same YAML key",
							"flags --%s and --%s both map to %s", other, f.Name, path)
					}

					mapped[path] = f.Name
				})
			}

			assert.Equal(t, tt.flagsWithoutKey, withoutKey, "flags without a YAML key")

			var unmapped []string

			for _, key := range keys {
				if _, ok := mapped[key]; !ok {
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

	return slices.Collect(maps.Keys(yamlLeaves(t, schema)))
}

// yamlLeaves returns the values of the keys of schema that are not sections, by their
// dot paths.
func yamlLeaves(t *testing.T, schema any) map[string]*yaml.Node {
	t.Helper()

	var doc yaml.Node
	require.NoError(t, doc.Encode(schema))
	require.Equal(t, yaml.MappingNode, doc.Kind)

	leaves := make(map[string]*yaml.Node)

	testutil.WalkYAMLLeaves(&doc, func(path string, _, value *yaml.Node) {
		leaves[path] = value
	})

	return leaves
}

// TestFlagYAMLDefaultsParity checks that an empty command line and an empty YAML
// configuration file give the same models.
func TestFlagYAMLDefaultsParity(t *testing.T) {
	t.Parallel()

	for _, tt := range parityCommands() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, m := range tt.models(t, nil) {
				t.Run(m.name, func(t *testing.T) {
					t.Parallel()

					assert.Equal(t, m.want(t, nil), m.fromYAML(t))
				})
			}
		})
	}
}

// TestFlagYAMLValueParity checks, for every flag that has a YAML key, that setting a
// value other than the default with the flag and with its key gives the same models.
// It catches a flag mapped to the wrong key, even when both keys have the same
// default.
func TestFlagYAMLValueParity(t *testing.T) {
	t.Parallel()

	for _, tt := range parityCommands() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			leaves := yamlLeaves(t, tt.schema())
			sections := tt.sections()

			for i := range sections {
				sec := &sections[i]

				sec.FlagSet.VisitAll(func(f *pflag.Flag) {
					path := sec.YAMLPath(f)
					if path == "" {
						return
					}

					t.Run(path, func(t *testing.T) {
						t.Parallel()

						args := parityArgs(t, sec, f, leaves)
						models := tt.models(t, parityDocument(t, args))

						var compared int

						for _, m := range models {
							if !m.readsFlag(sec, f.Name) {
								continue
							}

							compared++

							assert.Equal(t, m.want(t, args), m.fromYAML(t), "model %s", m.name)
						}

						assert.Positive(t, compared, "no model reads --%s", f.Name)
					})
				})
			}
		})
	}
}

// parityArg is one setting of the value parity test, set with a flag on the command
// line and with its key in the YAML configuration file.
type parityArg struct {
	flag  string
	value string
	// path is the YAML dot path of the key.
	path string
	// seq is set when the key holds a list, of which value is the only element.
	seq bool
}

// parityArgs returns the settings that set flag f of section sec to a value other
// than its default: the flag itself and, for a TLS setting, the flag that enables
// TLS, as the TLS settings are ignored while TLS is disabled.
func parityArgs(t *testing.T, sec *FlagSection, f *pflag.Flag, leaves map[string]*yaml.Node) []parityArg {
	t.Helper()

	args := []parityArg{newParityArg(t, sec, f, leaves)}

	if sec.Kind == FlagSectionCluster && strings.HasPrefix(f.Name, flagTLSPrefix) && f.Name != flagTLSEnable {
		enable := sec.FlagSet.Lookup(flagTLSEnable)
		require.NotNil(t, enable)

		args = append(args, newParityArg(t, sec, enable, leaves))
	}

	return args
}

func newParityArg(t *testing.T, sec *FlagSection, f *pflag.Flag, leaves map[string]*yaml.Node) parityArg {
	t.Helper()

	path := sec.YAMLPath(f)
	leaf, ok := leaves[path]
	require.True(t, ok, "flag --%s maps to a missing YAML key %s", f.Name, path)

	return parityArg{
		flag:  f.Name,
		value: parityValue(t, f),
		path:  path,
		seq:   leaf.Kind == yaml.SequenceNode,
	}
}

// parityValue returns a value of flag f other than its default: the value listed in
// parityValues, a directory for the CA path, or one derived from the type of the flag.
func parityValue(t *testing.T, f *pflag.Flag) string {
	t.Helper()

	if v, ok := parityValues[f.Name]; ok {
		return v
	}

	// The CA path is read when it is set, so it must be an existing directory.
	if f.Name == flagTLSCAPath {
		return t.TempDir()
	}

	switch f.Value.Type() {
	case "bool":
		def, err := strconv.ParseBool(f.DefValue)
		require.NoError(t, err)

		return strconv.FormatBool(!def)
	case "int", "int64", "uint", "uint64":
		def, err := strconv.ParseInt(f.DefValue, 10, 64)
		require.NoError(t, err)

		return strconv.FormatInt(def+1, 10)
	case "float64":
		def, err := strconv.ParseFloat(f.DefValue, 64)
		require.NoError(t, err)

		return strconv.FormatFloat(def+0.5, 'g', -1, 64)
	case "string":
		require.NotEqual(t, parityString, f.DefValue)

		return parityString
	default:
		require.Failf(t, "no parity value", "add a value for --%s of type %s to parityValues",
			f.Name, f.Value.Type())

		return ""
	}
}

// parityDocument returns a YAML configuration file that sets the keys of args.
func parityDocument(t *testing.T, args []parityArg) []byte {
	t.Helper()

	root := &yaml.Node{Kind: yaml.MappingNode}

	for _, arg := range args {
		names := strings.Split(arg.path, ".")
		section := root

		for _, name := range names[:len(names)-1] {
			section = yamlSection(section, name)
		}

		value := &yaml.Node{Kind: yaml.ScalarNode, Value: arg.value}
		if arg.seq {
			value = &yaml.Node{Kind: yaml.SequenceNode, Content: []*yaml.Node{value}}
		}

		section.Content = append(section.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: names[len(names)-1]}, value)
	}

	out, err := yaml.Marshal(root)
	require.NoError(t, err)

	return out
}

// yamlSection returns the section name of the mapping node, adding it if needed.
func yamlSection(node *yaml.Node, name string) *yaml.Node {
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == name {
			return node.Content[i+1]
		}
	}

	section := &yaml.Node{Kind: yaml.MappingNode}
	node.Content = append(node.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: name}, section)

	return section
}

// parityFlags returns the flag sets of a model and a function that reads the model
// from them once they are parsed.
type parityFlags func() (flagSets []*pflag.FlagSet, get func() any)

// parityModel is one model built both from the flags and from the YAML configuration.
type parityModel struct {
	name string
	// operation is the YAML section of the command or subcommand flags that the
	// model reads, and empty for a model of a section that every command has.
	operation string
	flags     parityFlags
	fromYAML  func(t *testing.T) any
	// otherFlags are the flags of the other scan operation, which set the fields
	// listed in otherFields.
	otherFlags parityFlags
	// otherFields are the fields of the model that the YAML configuration sets, but
	// no flag of this operation does, with the reason. They must hold the defaults of
	// otherFlags.
	otherFields map[string]string
}

// readsFlag reports whether the model reads flag name of section sec.
func (m *parityModel) readsFlag(sec *FlagSection, name string) bool {
	if sec.Kind == FlagSectionCommon || sec.Kind == FlagSectionOperation {
		if m.operation != sec.yamlPrefix {
			return false
		}
	} else if m.operation != "" {
		return false
	}

	flagSets, _ := m.flags()

	return slices.ContainsFunc(flagSets, func(fs *pflag.FlagSet) bool { return fs.Lookup(name) != nil })
}

// want returns the model read from the flags set by args, with the fields listed in
// otherFields read from the defaults of otherFlags.
func (m *parityModel) want(t *testing.T, args []parityArg) any {
	t.Helper()

	model := parseFlags(t, m.flags, args)
	if len(m.otherFields) == 0 {
		return model
	}

	other := reflect.ValueOf(parseFlags(t, m.otherFlags, nil))
	v := reflect.ValueOf(model)
	require.Equal(t, reflect.Pointer, v.Kind())

	for name := range m.otherFields {
		field := v.Elem().FieldByName(name)
		require.True(t, field.IsValid(), "no field %s in %T", name, model)

		field.Set(other.Elem().FieldByName(name))
	}

	return model
}

// parseFlags parses the command line of args with the flag sets of newFlags and
// returns the model read from them. Every flag set gets the args it holds.
func parseFlags(t *testing.T, newFlags parityFlags, args []parityArg) any {
	t.Helper()

	flagSets, get := newFlags()

	for _, fs := range flagSets {
		var cmdLine []string

		for _, arg := range args {
			if fs.Lookup(arg.flag) != nil {
				cmdLine = append(cmdLine, "--"+arg.flag+"="+arg.value)
			}
		}

		require.NoError(t, fs.Parse(cmdLine))
	}

	return get()
}

// flagGroup is a group of flags of internal/flags.
type flagGroup interface {
	NewFlagSet() *pflag.FlagSet
}

// flagsOf returns the flags of newFlags, from which get reads the model.
func flagsOf[F flagGroup, M any](newFlags func() F, get func(F) M) parityFlags {
	return func() ([]*pflag.FlagSet, func() any) {
		f := newFlags()

		return []*pflag.FlagSet{f.NewFlagSet()}, func() any { return get(f) }
	}
}

// fromYAML returns the model that toModel builds from the YAML configuration.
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
			name:     yamlSectionApp,
			flags:    flagsOf(appflags.NewApp, (*appflags.App).GetApp),
			fromYAML: fromYAML(app.ToModelApp),
		},
		{
			name: yamlSectionCluster,
			flags: func() ([]*pflag.FlagSet, func() any) {
				f := flags.NewDefaultAerospikeFlags()
				fs := f.NewFlagSet(flags.DefaultWrapHelpString)
				appflags.PrepareAerospikeFlags(fs)

				return []*pflag.FlagSet{fs}, func() any { return f.NewAerospikeConfig() }
			},
			fromYAML: func(t *testing.T) any {
				t.Helper()

				cfg, err := cluster.ToAerospikeConfig()
				require.NoError(t, err)

				return cfg
			},
		},
		{
			name:     "client policy",
			flags:    flagsOf(appflags.NewClientPolicy, (*appflags.ClientPolicy).GetClientPolicy),
			fromYAML: fromYAML(cluster.ToModelClientPolicy),
		},
		{
			name:     "secret agent",
			flags:    flagsOf(appflags.NewSecretAgent, (*appflags.SecretAgent).GetSecretAgent),
			fromYAML: fromYAML(sa.ToModelSecretAgent),
		},
	}
}

// scanStorageParityModels returns the models of the sections that the scan backup
// and restore commands share.
func scanStorageParityModels(
	op appflags.Operation, compression *Compression, encryption *Encryption,
	s3 *AwsS3, gcp *GcpStorage, azure *AzureBlob,
) []parityModel {
	// The settings that only the other operation uses have no flags for op.
	otherOp := appflags.OperationBackup
	otherS3 := map[string]string{
		fieldStorageClass:      reasonBackupOnly,
		fieldChunkSize:         reasonBackupOnly,
		fieldUploadConcurrency: reasonBackupOnly,
		fieldCalculateChecksum: reasonBackupOnly,
	}
	otherGcp := map[string]string{
		fieldChunkSize:         reasonBackupOnly,
		fieldCalculateChecksum: reasonBackupOnly,
	}
	otherAzure := map[string]string{
		fieldBlockSize:         reasonBackupOnly,
		fieldUploadConcurrency: reasonBackupOnly,
		fieldCalculateChecksum: reasonBackupOnly,
	}

	if op == appflags.OperationBackup {
		otherOp = appflags.OperationRestore
		otherS3 = map[string]string{
			fieldRestorePollDuration: reasonRestoreOnly,
			fieldAccessTier:          reasonRestoreOnly,
		}
		otherGcp = nil
		otherAzure = map[string]string{
			fieldRestorePollDuration: reasonRestoreOnly,
		}
	}

	return []parityModel{
		{
			name:     yamlSectionCompression,
			flags:    flagsOf(withArg(appflags.NewCompression, op), (*appflags.Compression).GetCompression),
			fromYAML: fromYAML(compression.ToModelCompression),
		},
		{
			name:     yamlSectionEncryption,
			flags:    flagsOf(withArg(appflags.NewEncryption, op), (*appflags.Encryption).GetEncryption),
			fromYAML: fromYAML(encryption.ToModelEncryption),
		},
		{
			name:        "aws s3",
			flags:       flagsOf(withArg(appflags.NewAwsS3, op), (*appflags.AwsS3).GetAwsS3),
			fromYAML:    fromYAML(s3.ToModelAwsS3),
			otherFlags:  flagsOf(withArg(appflags.NewAwsS3, otherOp), (*appflags.AwsS3).GetAwsS3),
			otherFields: otherS3,
		},
		{
			name:        "gcp storage",
			flags:       flagsOf(withArg(appflags.NewGcpStorage, op), (*appflags.GcpStorage).GetGcpStorage),
			fromYAML:    fromYAML(gcp.ToModelGcpStorage),
			otherFlags:  flagsOf(withArg(appflags.NewGcpStorage, otherOp), (*appflags.GcpStorage).GetGcpStorage),
			otherFields: otherGcp,
		},
		{
			name:        "azure blob",
			flags:       flagsOf(withArg(appflags.NewAzureBlob, op), (*appflags.AzureBlob).GetAzureBlob),
			fromYAML:    fromYAML(azure.ToModelAzureBlob),
			otherFlags:  flagsOf(withArg(appflags.NewAzureBlob, otherOp), (*appflags.AzureBlob).GetAzureBlob),
			otherFields: otherAzure,
		},
	}
}

func scanBackupParityModels(d *Backup) []parityModel {
	const op = appflags.OperationBackup

	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name:      yamlSectionBackup,
			operation: yamlSectionBackup,
			flags: func() ([]*pflag.FlagSet, func() any) {
				f := appflags.NewBackup()
				flagSets := []*pflag.FlagSet{appflags.NewCommon(&f.Common, op).NewFlagSet(), f.NewFlagSet()}

				return flagSets, func() any { return f.GetBackup() }
			},
			fromYAML: fromYAML(d.ToModelBackup),
		},
		parityModel{
			name:     "local",
			flags:    flagsOf(withArg(appflags.NewLocal, op), (*appflags.Local).GetLocal),
			fromYAML: fromYAML(d.Local.Disk.ToModelLocal),
		},
	)

	return append(result, scanStorageParityModels(
		op, &d.Compression, &d.Encryption, &d.Aws.S3, &d.Gcp.Storage, &d.Azure.Blob)...)
}

func scanRestoreParityModels(d *Restore) []parityModel {
	const op = appflags.OperationRestore

	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name:      yamlSectionRestore,
			operation: yamlSectionRestore,
			flags: func() ([]*pflag.FlagSet, func() any) {
				f := appflags.NewRestore()
				flagSets := []*pflag.FlagSet{appflags.NewCommon(&f.Common, op).NewFlagSet(), f.NewFlagSet()}

				return flagSets, func() any { return f.GetRestore() }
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
			name:     "s3 mode " + snapshotS3ModeName(mode),
			flags:    flagsOf(withArg(appflags.NewSnapshotS3, mode), (*appflags.SnapshotS3).GetSnapshotS3),
			fromYAML: fromYAML(toModel),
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
		return yamlSectionProgress
	default:
		return "unknown"
	}
}

func snapshotBackupParityModels(d *ServerBackup) []parityModel {
	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name:      modelStart,
			operation: yamlSectionBackup,
			flags:     flagsOf(appflags.NewServerBackup, (*appflags.ServerBackup).GetServerBackup),
			fromYAML:  fromYAML(d.ToModelServerBackup),
		},
		parityModel{
			name:      yamlSectionList,
			operation: yamlSectionList,
			flags:     flagsOf(appflags.NewServerBackupList, (*appflags.ServerBackupList).GetServerBackupList),
			fromYAML:  fromYAML(d.ToModelServerBackupList),
		},
		parityModel{
			name:      yamlSectionValidate,
			operation: yamlSectionValidate,
			flags: flagsOf(appflags.NewServerBackupValidate,
				(*appflags.ServerBackupValidate).GetServerBackupValidate),
			fromYAML: fromYAML(d.ToModelServerBackupValidate),
		},
		parityModel{
			name:      yamlSectionProgress,
			operation: yamlSectionProgress,
			flags: flagsOf(appflags.NewServerBackupProgress,
				(*appflags.ServerBackupProgress).GetServerBackupProgress),
			fromYAML: fromYAML(d.ToModelServerBackupProgress),
		},
		parityModel{
			name:      yamlSectionAbort,
			operation: yamlSectionAbort,
			flags:     flagsOf(appflags.NewServerBackupAbort, (*appflags.ServerBackupAbort).GetServerBackupAbort),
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

func snapshotRestoreParityModels(d *ServerRestore) []parityModel {
	result := append(sharedParityModels(&d.App, &d.Cluster, &d.SecretAgent),
		parityModel{
			name:      modelStart,
			operation: yamlSectionRestore,
			flags:     flagsOf(appflags.NewServerRestore, (*appflags.ServerRestore).GetServerRestore),
			fromYAML:  fromYAML(d.ToModelServerRestore),
		},
		parityModel{
			name:      yamlSectionProgress,
			operation: yamlSectionProgress,
			flags: flagsOf(appflags.NewServerRestoreProgress,
				(*appflags.ServerRestoreProgress).GetServerRestoreProgress),
			fromYAML: fromYAML(d.ToModelServerRestoreProgress),
		},
		parityModel{
			name:      yamlSectionAbort,
			operation: yamlSectionAbort,
			flags:     flagsOf(appflags.NewServerRestoreAbort, (*appflags.ServerRestoreAbort).GetServerRestoreAbort),
			fromYAML:  fromYAML(d.ToModelServerRestoreAbort),
		},
		parityModel{
			name:      yamlSectionOpen,
			operation: yamlSectionOpen,
			flags:     flagsOf(appflags.NewServerRestoreOpen, (*appflags.ServerRestoreOpen).GetServerRestoreOpen),
			fromYAML:  fromYAML(d.ToModelServerRestoreOpen),
		},
		parityModel{
			name:      yamlSectionClearStorage,
			operation: yamlSectionClearStorage,
			flags: flagsOf(appflags.NewServerRestoreClearStorage,
				(*appflags.ServerRestoreClearStorage).GetServerRestoreClearStorage),
			fromYAML: fromYAML(d.ToModelServerRestoreClearStorage),
		},
	)

	return append(result, snapshotS3ParityModels(
		d.Aws.S3.ToModelSnapshotS3,
		appflags.SnapshotS3ModeRestoreStart,
	)...)
}
