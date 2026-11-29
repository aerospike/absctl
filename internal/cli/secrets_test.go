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
	"fmt"
	"io/fs"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/cli/server"
	"github.com/aerospike/absctl/internal/secrets"
	"github.com/aerospike/absctl/internal/testutil"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// flagSecretAgentAddress is the flag that configures the Secret Agent.
	flagSecretAgentAddress = "sa-address"
	flagS3Tier             = "s3-tier"
	flagS3StorageClass     = "s3-storage-class"

	// helpSecretList is what the help says before it lists the flags whose values
	// can be fetched from the Secret Agent. The list ends with a period.
	helpSecretList    = "values of these flags can be fetched from"
	helpSecretListEnd = "."

	// commandSeparator stands between a command and its subcommand in a path.
	commandSeparator = " "
)

// helpFlagName matches a flag in the help text.
var helpFlagName = regexp.MustCompile(`--[a-z0-9][a-z0-9-]*`)

// commandPath returns the command line of cmd without the name of the program.
func commandPath(cmd *cobra.Command) string {
	return strings.TrimPrefix(cmd.CommandPath(), cmd.Root().Name()+commandSeparator)
}

// secretFlagsByCommand walks the command tree and returns the flags of fields that
// every command has, by the path of the command. A command that has none of them
// is left out.
func secretFlagsByCommand(root *cobra.Command, fields []secrets.Field) map[string][]string {
	found := make(map[string][]string)

	var walk func(cmd *cobra.Command)

	walk = func(cmd *cobra.Command) {
		var names []string

		for _, field := range fields {
			if field.Flag != "" && cmd.Flag(field.Flag) != nil {
				names = append(names, field.Flag)
			}
		}

		if len(names) > 0 {
			found[commandPath(cmd)] = names
		}

		for _, sub := range cmd.Commands() {
			walk(sub)
		}
	}

	walk(root)

	return found
}

// helpSecretFlags returns the flags that a help text lists as fetchable from the
// Secret Agent.
func helpSecretFlags(help string) []string {
	var names []string

	for _, part := range strings.Split(help, helpSecretList)[1:] {
		list, _, _ := strings.Cut(part, helpSecretListEnd)

		for _, name := range helpFlagName.FindAllString(list, -1) {
			names = append(names, strings.TrimLeft(name, "-"))
		}
	}

	return names
}

// TestSecretFieldsParity pins the secret-capable flags of every command of the
// tree, so that a command that gains or loses one of them fails the test. A command
// with such a flag must be able to configure the Secret Agent.
func TestSecretFieldsParity(t *testing.T) {
	t.Parallel()

	fields := append(secrets.Fields(), secrets.KeySecretField())

	var all []string

	for _, field := range fields {
		if field.Flag != "" {
			all = append(all, field.Flag)
		}
	}

	without := func(name string) []string {
		return slices.DeleteFunc(slices.Clone(all), func(flag string) bool { return flag == name })
	}

	connection := []string{
		"host", "port", "user", "password", "tls-name", "tls-cafile", "tls-capath",
		"tls-certfile", "tls-keyfile", "tls-keyfile-password", "tls-protocols",
	}
	storage := []string{
		"s3-bucket-name", "s3-region", "s3-profile", "s3-endpoint-override",
		"s3-access-key-id", "s3-secret-access-key",
	}
	connectionAndStorage := slices.Concat(connection, storage)

	// The snapshot commands are not registered on release branches, so a row may
	// have no command, but every command needs a row.
	want := map[string][]string{
		argBackup:  without(flagS3Tier),
		argRestore: without(flagS3StorageClass),

		argSnapshotBackup + commandSeparator + server.UseStart:    connectionAndStorage,
		argSnapshotBackup + commandSeparator + server.UseProgress: connectionAndStorage,
		argSnapshotBackup + commandSeparator + server.UseAbort:    connection,
		argSnapshotBackup + commandSeparator + server.UseList:     storage,
		argSnapshotBackup + commandSeparator + server.UseValidate: storage,

		argSnapshotRestore + commandSeparator + server.UseStart:        connectionAndStorage,
		argSnapshotRestore + commandSeparator + server.UseProgress:     connection,
		argSnapshotRestore + commandSeparator + server.UseAbort:        connection,
		argSnapshotRestore + commandSeparator + server.UseOpen:         connection,
		argSnapshotRestore + commandSeparator + server.UseClearStorage: connection,
	}

	got := secretFlagsByCommand(newTestRootCmd(), fields)

	require.Contains(t, got, argBackup)
	require.Contains(t, got, argRestore)

	for path, names := range got {
		t.Run(path, func(t *testing.T) {
			t.Parallel()

			require.Contains(t, want, path, "a command with secret-capable flags needs a row in this test")
			assert.ElementsMatch(t, want[path], names)

			// Every subtest has a command tree of its own: looking a flag up changes
			// the flag sets of the command.
			cmd, _, err := newTestRootCmd().Find(strings.Fields(path))
			require.NoError(t, err)
			assert.NotNil(t, cmd.Flag(flagSecretAgentAddress))
		})
	}
}

// TestHelp_SecretFlags checks for every command of the tree that its help lists
// exactly the flags of the command whose values can be fetched from the Secret
// Agent.
//
// The test is not parallel: testutil.RunCLI captures the process-wide standard streams.
func TestHelp_SecretFlags(t *testing.T) {
	commands := secretFlagsByCommand(newTestRootCmd(), secrets.Fields())
	require.Contains(t, commands, argBackup)
	require.Contains(t, commands, argRestore)

	for path, want := range commands {
		t.Run(path, func(t *testing.T) {
			// The sections are printed to stdout, the flags themselves to stderr.
			out, _, err := testutil.RunCLI(t, newTestRootCmd, append(strings.Fields(path), argHelpFlg)...)
			require.NoError(t, err)

			// Without this text no list is found, and the comparison below would say
			// only that every flag is missing.
			require.Contains(t, out, helpSecretList,
				"the help no longer starts its lists of secret-capable flags with this text: "+
					"update helpSecretList to the wording of internal/flags/secret_sections.go")

			assert.ElementsMatch(t, want, helpSecretFlags(out))
		})
	}
}

const (
	argPassword    = "--password"
	argPort        = "--port"
	argS3Region    = "--s3-region"
	argS3SecretKey = "--s3-secret-access-key" //nolint:gosec // It is a flag name, not a hardcoded credential.
	argSeedDead    = "127.0.0.1:1"
	argHostShort   = "-h"
	pathPassword   = "cluster.password"

	// brokenB64Source is a b64: password source whose value is not Base64, and
	// wantNotBase64 what the error says about it.
	brokenB64Source = "b64:" + testutil.SecretMarker + "!"
	wantNotBase64   = `the "b64:" value is not valid Base64`
	// wantPasswordFileErr is what the error says about a file: password source that
	// cannot be read, before the path of the file.
	wantPasswordFileErr = "failed to read the password from file "

	// errInvalidArgument is how pflag starts an error, which quotes the flag value.
	errInvalidArgument = "invalid argument"

	// newDirSuffix makes a directory that does not exist of the backup directory.
	newDirSuffix = "-new"

	// paddedRefPlain is testutil.SecretRefPlain in the white space that may surround
	// a reference, and quotedRefPlain is the same as a YAML string.
	paddedRefPlain = "  " + testutil.SecretRefPlain + "\t"
	yamlQuote      = "'"
	quotedRefPlain = yamlQuote + paddedRefPlain + yamlQuote
)

// scanSection returns the YAML section of a scan command, backup or restore, that
// works in a directory under the fixture.
func scanSection(name string, fixture testutil.SecretFixture) string {
	return fmt.Sprintf("%s:\n  namespace: test\n  directory: %s\n", name, filepath.Join(fixture.Dir, "out"))
}

// secretAgentSection returns the YAML section that points to the Secret Agent of
// the fixture.
func secretAgentSection(fixture testutil.SecretFixture) string {
	return fmt.Sprintf("secret-agent:\n  address: %s\n  port: %d\n", fixture.Host, fixture.Port)
}

// passwordSection returns the YAML cluster section with a dead seed and a password.
func passwordSection(password string) string {
	return deadSeed + "  password: " + password + "\n"
}

// TestExecute_Secrets runs the real command tree against a fake Secret Agent, so
// that it fails when secret resolution is disconnected from a command or from the
// configuration file. No cluster is running: a run that resolved its secrets fails
// when it creates the Aerospike client.
//
// The test is not parallel: testutil.RunCLI captures the process-wide standard streams.
func TestExecute_Secrets(t *testing.T) {
	fixture := testutil.NewSecretAgentFixture(t)
	agentArgs := []string{"--sa-address", fixture.Host, "--sa-port", strconv.Itoa(fixture.Port)}
	scanArgs := []string{argNamespaceShort, argNamespaceValue, argHostShort, argSeedDead}

	tests := []struct {
		name       string
		giveConfig string
		giveArgs   func(env executeEnv) []string
		// wantErrIs is not set for an error that has no sentinel.
		wantErrIs error
		// wantErr lists what the error must say.
		wantErr []string
	}{
		{
			name: "backup flag: resolved secret reaches the service",
			giveArgs: func(env executeEnv) []string {
				args := append([]string{argBackup, argDirShort, env.backupDir + newDirSuffix}, scanArgs...)
				return append(append(args, argPassword, testutil.SecretRefPlain), agentArgs...)
			},
			wantErr: []string{errClientCreate},
		},
		{
			name: "backup flag: unusable secret",
			giveArgs: func(env executeEnv) []string {
				args := append([]string{argBackup, argDirShort, env.backupDir + newDirSuffix}, scanArgs...)
				return append(append(args, argPassword, testutil.SecretRefSourceMissing), agentArgs...)
			},
			wantErrIs: secrets.ErrUnusableSecret,
			wantErr:   []string{argPassword, testutil.SecretRefSourceMissing},
		},
		{
			name: "restore flag: unusable secret",
			giveArgs: func(env executeEnv) []string {
				args := append([]string{argRestore, argDirShort, env.backupDir}, scanArgs...)
				return append(append(args, argPassword, testutil.SecretRefSourceBad), agentArgs...)
			},
			wantErrIs: secrets.ErrUnusableSecret,
			wantErr:   []string{argPassword, testutil.SecretRefSourceBad},
		},
		{
			name: "snapshot flag: unusable secret",
			giveArgs: func(executeEnv) []string {
				args := []string{argSnapshotRestore, argOpen, argNamespace, argNamespaceValue}
				return append(append(args, argPort, testutil.SecretRefPlain), agentArgs...)
			},
			wantErrIs: secrets.ErrUnusableSecret,
			wantErr:   []string{argPort, testutil.SecretRefPlain},
		},
		{
			// The error must not quote the source nor the password it decodes to.
			name: "snapshot flag: password source for a typed flag",
			giveArgs: func(executeEnv) []string {
				args := []string{argSnapshotRestore, argOpen, argNamespace, argNamespaceValue}
				return append(append(args, argPort, testutil.SecretRefSource), agentArgs...)
			},
			wantErrIs: secrets.ErrUnusableSecret,
			wantErr:   []string{argPort, testutil.SecretRefSource},
		},
		{
			name: "snapshot storage flag: unusable secret",
			giveArgs: func(executeEnv) []string {
				args := []string{argSnapshotBackup, server.UseValidate, argS3SecretKey, testutil.SecretRefNested}
				return append(args, agentArgs...)
			},
			wantErrIs: secrets.ErrUnusableSecret,
			wantErr:   []string{argS3SecretKey, testutil.SecretRefNested},
		},
		{
			name: "snapshot storage flag: reference with no secret agent",
			giveArgs: func(executeEnv) []string {
				return []string{argSnapshotBackup, server.UseList, argS3Region, testutil.SecretRefPlain}
			},
			wantErrIs: secrets.ErrNoSecretAgent,
			wantErr:   []string{argS3Region},
		},
		{
			name: "backup flag: reference with no secret agent",
			giveArgs: func(env executeEnv) []string {
				args := append([]string{argBackup, argDirShort, env.backupDir + newDirSuffix}, scanArgs...)
				return append(args, argPassword, testutil.SecretRefPlain)
			},
			wantErrIs: secrets.ErrNoSecretAgent,
			wantErr:   []string{argPassword},
		},
		{
			name: "backup flag: reference in white space with no secret agent",
			giveArgs: func(env executeEnv) []string {
				args := append([]string{argBackup, argDirShort, env.backupDir + newDirSuffix}, scanArgs...)
				return append(args, argPassword, paddedRefPlain)
			},
			wantErrIs: secrets.ErrNoSecretAgent,
			wantErr:   []string{argPassword},
		},
		{
			name: "backup flag: literal password source that is not Base64",
			giveArgs: func(env executeEnv) []string {
				args := append([]string{argBackup, argDirShort, env.backupDir + newDirSuffix}, scanArgs...)
				return append(args, argPassword, brokenB64Source)
			},
			wantErr: []string{argPassword, wantNotBase64},
		},
		{
			name:       "backup config: literal password source that is not Base64",
			giveConfig: passwordSection(brokenB64Source) + scanSection(argBackup, fixture),
			giveArgs:   func(env executeEnv) []string { return []string{argBackup, argConfig, env.config} },
			wantErr:    []string{wantNotBase64},
		},
		{
			name: "backup config: resolved secret reaches the service",
			giveConfig: passwordSection(testutil.SecretRefPlain) + scanSection(argBackup, fixture) +
				secretAgentSection(fixture),
			giveArgs: func(env executeEnv) []string { return []string{argBackup, argConfig, env.config} },
			wantErr:  []string{errClientCreate},
		},
		{
			name: "backup config: unusable secret",
			giveConfig: passwordSection(testutil.SecretRefSourceMissing) + scanSection(argBackup, fixture) +
				secretAgentSection(fixture),
			giveArgs:  func(env executeEnv) []string { return []string{argBackup, argConfig, env.config} },
			wantErrIs: secrets.ErrUnusableSecret,
			wantErr:   []string{pathPassword, testutil.SecretRefSourceMissing},
		},
		{
			name:       "backup config: reference with no secret agent",
			giveConfig: passwordSection(testutil.SecretRefPlain) + scanSection(argBackup, fixture),
			giveArgs:   func(env executeEnv) []string { return []string{argBackup, argConfig, env.config} },
			wantErrIs:  secrets.ErrNoSecretAgent,
			wantErr:    []string{pathPassword},
		},
		{
			name:       "backup config: reference in white space with no secret agent",
			giveConfig: passwordSection(quotedRefPlain) + scanSection(argBackup, fixture),
			giveArgs:   func(env executeEnv) []string { return []string{argBackup, argConfig, env.config} },
			wantErrIs:  secrets.ErrNoSecretAgent,
			wantErr:    []string{pathPassword},
		},
		{
			name:       "restore config: reference with no secret agent",
			giveConfig: passwordSection(testutil.SecretRefPlain) + scanSection(argRestore, fixture),
			giveArgs:   func(env executeEnv) []string { return []string{argRestore, argConfig, env.config} },
			wantErrIs:  secrets.ErrNoSecretAgent,
			wantErr:    []string{pathPassword},
		},
		{
			name:       "snapshot-backup config: reference with no secret agent",
			giveConfig: passwordSection(testutil.SecretRefPlain) + backupAbortSection,
			giveArgs: func(env executeEnv) []string {
				return []string{argSnapshotBackup, argAbort, argConfig, env.config}
			},
			wantErrIs: secrets.ErrNoSecretAgent,
			wantErr:   []string{pathPassword},
		},
		{
			name:       "snapshot-restore config: unusable secret",
			giveConfig: passwordSection(testutil.SecretRefSourceBad) + restoreAbortSection + secretAgentSection(fixture),
			giveArgs: func(env executeEnv) []string {
				return []string{argSnapshotRestore, argAbort, argConfig, env.config}
			},
			wantErrIs: secrets.ErrUnusableSecret,
			wantErr:   []string{pathPassword, testutil.SecretRefSourceBad},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newExecuteEnv(t, tt.giveConfig)

			out, errOut, err := testutil.RunCLI(t, newTestRootCmd, tt.giveArgs(env)...)
			require.Error(t, err)

			if tt.wantErrIs != nil {
				require.ErrorIs(t, err, tt.wantErrIs)
			}

			for _, want := range tt.wantErr {
				require.ErrorContains(t, err, want)
			}

			// Neither the error nor the output may quote a fetched value, a password
			// source or the password it decodes to.
			for _, secret := range []string{
				testutil.SecretMarker, testutil.SecretSource, testutil.SecretSourcePassword,
			} {
				assert.NotContains(t, err.Error(), secret)
				assert.NotContains(t, out+errOut, secret)
			}

			assert.NotContains(t, err.Error(), errInvalidArgument)
			assert.FileExists(t, env.sentinel)
		})
	}
}

// TestExecute_LiteralPasswordFile checks that a file: password source that cannot
// be read fails the run with an error that names the file and the reason of the
// operating system, for the flag and for the configuration file.
//
// The test is not parallel: testutil.RunCLI captures the process-wide standard streams.
func TestExecute_LiteralPasswordFile(t *testing.T) {
	fixture := testutil.NewSecretAgentFixture(t)
	source := "file:" + fixture.MissingFile

	tests := []struct {
		name       string
		giveConfig string
		giveArgs   func(env executeEnv) []string
		wantErr    string
	}{
		{
			name: "flag",
			giveArgs: func(env executeEnv) []string {
				return []string{
					argBackup, argDirShort, env.backupDir + newDirSuffix, argNamespaceShort, argNamespaceValue,
					argHostShort, argSeedDead, argPassword, source,
				}
			},
			wantErr: "failed to set " + argPassword + ": " + wantPasswordFileErr + fixture.MissingFile + ": ",
		},
		{
			name:       "config",
			giveConfig: passwordSection(source) + scanSection(argBackup, fixture),
			giveArgs:   func(env executeEnv) []string { return []string{argBackup, argConfig, env.config} },
			wantErr:    "failed to set password: " + wantPasswordFileErr + fixture.MissingFile + ": ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newExecuteEnv(t, tt.giveConfig)

			_, _, err := testutil.RunCLI(t, newTestRootCmd, tt.giveArgs(env)...)
			require.ErrorContains(t, err, tt.wantErr)
			require.ErrorIs(t, err, fs.ErrNotExist)

			assert.NotContains(t, err.Error(), errInvalidArgument)
			assert.FileExists(t, env.sentinel)
		})
	}
}
