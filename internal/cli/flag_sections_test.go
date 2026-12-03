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

package cli

import (
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/cli/scan"
	"github.com/aerospike/absctl/internal/cli/server"
	"github.com/aerospike/absctl/internal/config/dto"
	"github.com/aerospike/absctl/internal/flags"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Command and subcommand names, and the YAML sections named after them.
const (
	nameBackup          = "backup"
	nameRestore         = "restore"
	nameSnapshotBackup  = "snapshot-backup"
	nameSnapshotRestore = "snapshot-restore"
	nameStart           = "start"
	nameList            = "list"
	nameValidate        = "validate"
	nameProgress        = "progress"
	nameAbort           = "abort"
	nameOpen            = "open"
	nameClearStorage    = "clear-storage"
)

// TestCommandFlagsMatchFlagSections checks that the flag sections, which map the flags
// to the keys of the YAML configuration file, hold exactly the flags that the commands
// register, with the same defaults.
func TestCommandFlagsMatchFlagSections(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		command  func() *cobra.Command
		sections func() []dto.FlagSection
	}{
		{
			name: nameBackup,
			command: func() *cobra.Command {
				cmd, _ := scan.NewExportCmd(flags.NewRoot(), testAppVersion, testCommitHash, testBuildTime)

				return cmd
			},
			sections: func() []dto.FlagSection { return dto.ScanFlagSections(flags.OperationBackup) },
		},
		{
			name: nameRestore,
			command: func() *cobra.Command {
				cmd, _ := scan.NewImportCmd(flags.NewRoot(), testAppVersion, testCommitHash, testBuildTime)

				return cmd
			},
			sections: func() []dto.FlagSection { return dto.ScanFlagSections(flags.OperationRestore) },
		},
		{
			name: nameSnapshotBackup,
			command: func() *cobra.Command {
				return server.NewBackupCmd(flags.NewRoot(), testAppVersion, testCommitHash, testBuildTime)
			},
			sections: dto.ServerBackupFlagSections,
		},
		{
			name: nameSnapshotRestore,
			command: func() *cobra.Command {
				return server.NewRestoreCmd(flags.NewRoot(), testAppVersion, testCommitHash, testBuildTime)
			},
			sections: dto.ServerRestoreFlagSections,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want := make(map[string]string)

			for _, sec := range tt.sections() {
				addFlagDefaults(t, want, sec.FlagSet)
			}

			got := make(map[string]string)
			collectCommandFlags(t, got, tt.command())

			assert.Equal(t, want, got)
		})
	}
}

// snapshotSubcommand is the flags that a snapshot subcommand must have: those of its
// own section, of the shared sections of the given kinds, and the S3 flags of a mode.
type snapshotSubcommand struct {
	section string
	shared  []dto.FlagSectionKind
	// s3Mode is the mode of the S3 flags of the subcommand, or 0 when it has none.
	s3Mode flags.SnapshotS3Mode
}

// TestSnapshotSubcommandFlagsMatchSections checks that every snapshot subcommand has
// exactly the flags, with the same defaults, of its own section, of the shared
// sections it uses, and of its S3 mode. A flag that several subcommands share cannot
// hide a flag missing from one of them.
func TestSnapshotSubcommandFlagsMatchSections(t *testing.T) {
	t.Parallel()

	connection := []dto.FlagSectionKind{
		dto.FlagSectionCluster, dto.FlagSectionClientPolicy, dto.FlagSectionSecretAgent,
	}
	secretAgent := []dto.FlagSectionKind{dto.FlagSectionSecretAgent}

	tests := []struct {
		name        string
		command     func() *cobra.Command
		sections    func() []dto.FlagSection
		subcommands map[string]snapshotSubcommand
	}{
		{
			name: nameSnapshotBackup,
			command: func() *cobra.Command {
				return server.NewBackupCmd(flags.NewRoot(), testAppVersion, testCommitHash, testBuildTime)
			},
			sections: dto.ServerBackupFlagSections,
			subcommands: map[string]snapshotSubcommand{
				nameStart:    {section: nameBackup, shared: connection, s3Mode: flags.SnapshotS3ModeBackupStart},
				nameList:     {section: nameList, shared: secretAgent, s3Mode: flags.SnapshotS3ModeReader},
				nameValidate: {section: nameValidate, shared: secretAgent, s3Mode: flags.SnapshotS3ModeReader},
				nameProgress: {section: nameProgress, shared: connection, s3Mode: flags.SnapshotS3ModeProgress},
				nameAbort:    {section: nameAbort, shared: connection},
			},
		},
		{
			name: nameSnapshotRestore,
			command: func() *cobra.Command {
				return server.NewRestoreCmd(flags.NewRoot(), testAppVersion, testCommitHash, testBuildTime)
			},
			sections: dto.ServerRestoreFlagSections,
			subcommands: map[string]snapshotSubcommand{
				nameStart:        {section: nameRestore, shared: connection, s3Mode: flags.SnapshotS3ModeRestoreStart},
				nameProgress:     {section: nameProgress, shared: connection},
				nameAbort:        {section: nameAbort, shared: connection},
				nameOpen:         {section: nameOpen, shared: connection},
				nameClearStorage: {section: nameClearStorage, shared: connection},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			byKind := make(map[dto.FlagSectionKind]*pflag.FlagSet)
			bySection := make(map[string]*pflag.FlagSet)

			for _, sec := range tt.sections() {
				if sec.Kind == dto.FlagSectionOperation {
					bySection[sectionPrefix(t, &sec)] = sec.FlagSet

					continue
				}

				byKind[sec.Kind] = sec.FlagSet
			}

			subcommands := tt.command().Commands()
			require.Len(t, subcommands, len(tt.subcommands))

			for _, sub := range subcommands {
				spec, ok := tt.subcommands[sub.Name()]
				require.True(t, ok, "unexpected subcommand %s", sub.Name())

				want := make(map[string]string)

				own, ok := bySection[spec.section]
				require.True(t, ok, "no section %s", spec.section)
				addFlagDefaults(t, want, own)

				for _, kind := range spec.shared {
					addFlagDefaults(t, want, byKind[kind])
				}

				if spec.s3Mode != 0 {
					addFlagDefaults(t, want, flags.NewSnapshotS3(spec.s3Mode).NewFlagSet())
				}

				got := make(map[string]string)
				addFlagDefaults(t, got, sub.LocalFlags())

				assert.Equal(t, want, got, "flags of subcommand %s", sub.Name())
			}
		})
	}
}

// sectionPrefix returns the YAML section of an operation section, whose keys are
// named after its flags.
func sectionPrefix(t *testing.T, sec *dto.FlagSection) string {
	t.Helper()

	var prefix string

	sec.FlagSet.VisitAll(func(f *pflag.Flag) {
		if prefix == "" {
			prefix = strings.TrimSuffix(sec.YAMLPath(f), "."+f.Name)
		}
	})

	require.NotEmpty(t, prefix)

	return prefix
}

// collectCommandFlags adds the flags of cmd and of all its subcommands to defaults.
func collectCommandFlags(t *testing.T, defaults map[string]string, cmd *cobra.Command) {
	t.Helper()

	addFlagDefaults(t, defaults, cmd.Flags())
	addFlagDefaults(t, defaults, cmd.PersistentFlags())

	for _, sub := range cmd.Commands() {
		collectCommandFlags(t, defaults, sub)
	}
}

// addFlagDefaults adds the default of every flag of fs to defaults by flag name. A flag
// that occurs more than once must have the same default each time.
func addFlagDefaults(t *testing.T, defaults map[string]string, fs *pflag.FlagSet) {
	t.Helper()

	fs.VisitAll(func(f *pflag.Flag) {
		if def, ok := defaults[f.Name]; ok {
			require.Equal(t, def, f.DefValue, "different defaults of --%s", f.Name)

			return
		}

		defaults[f.Name] = f.DefValue
	})
}
