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

package flags

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/aerospike/absctl/internal/secrets"
	asFlags "github.com/aerospike/tools-common-go/flags"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	sectionCommand = "backup"
	sectionText    = "Storage section."

	exampleStart    = "Example: "
	examplePassword = exampleStart + "absctl backup --password secrets:resource1:password"
	exampleS3       = exampleStart + "absctl backup --s3-secret-access-key secrets:resource1:s3secret"
	exampleAzure    = exampleStart + "absctl backup --azure-account-name secrets:resource1:azaccount"

	// A flag in a list of flags, followed by another one.
	listSeparator  = ","
	listedPassword = argPassword + listSeparator
	listedCaFile   = argTLSCaFile + listSeparator
	listedS3Region = argS3Region + listSeparator

	lineBreak = "\n"
)

// listedFlagName matches a flag in a help text.
var listedFlagName = regexp.MustCompile(`--[a-z0-9][a-z0-9-]*`)

// listedFlags returns the flags of the list that follows header in a help text.
// The list ends with a period.
func listedFlags(t *testing.T, text, header string) []string {
	t.Helper()

	_, list, found := strings.Cut(text, header)
	require.True(t, found, "the help text has no list of flags")

	list, _, _ = strings.Cut(list, ".")

	return listedFlagName.FindAllString(list, -1)
}

// fieldFlags returns the flags of secrets.Fields that fs has, the way the command
// line names them.
func fieldFlags(fs *pflag.FlagSet) []string {
	var names []string

	for _, field := range secrets.Fields() {
		if fs.Lookup(field.Flag) != nil {
			names = append(names, flagPrefix+field.Flag)
		}
	}

	return names
}

// aerospikeFlagSet returns the Aerospike connection flags of tools-common-go.
func aerospikeFlagSet() *pflag.FlagSet {
	return asFlags.NewDefaultAerospikeFlags().NewFlagSet(asFlags.DefaultWrapHelpString)
}

// userFlagSet returns a flag set whose only secret-capable flag is not a TLS flag.
func userFlagSet() *pflag.FlagSet {
	fs := pflag.NewFlagSet("user", pflag.ContinueOnError)
	fs.String(strings.TrimPrefix(argPassword, flagPrefix), "", "")

	return fs
}

func TestSecretAgentSection_Text(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		giveListed  []*pflag.FlagSet
		giveStorage []*pflag.FlagSet
		want        []string
		wantAbsent  []string
	}{
		{
			name:        "connection and storage flags",
			giveListed:  []*pflag.FlagSet{aerospikeFlagSet(), NewEncryption(OperationBackup).NewFlagSet()},
			giveStorage: []*pflag.FlagSet{NewAwsS3(OperationBackup).NewFlagSet(), NewAzureBlob(OperationBackup).NewFlagSet()},
			want: []string{
				textSecretAgentHeader, textSecretFlags, listedPassword, listedCaFile, argKeyFile,
				textSecretStorageToo, textSecretTLS, textSecretNoAgent, textSecretFormat, exampleAzure,
			},
			// The storage flags are named by the storage sections.
			wantAbsent: []string{listedS3Region, textSecretStorageOnly},
		},
		{
			name:        "storage flags only",
			giveStorage: []*pflag.FlagSet{NewAwsS3(OperationBackup).NewFlagSet()},
			want:        []string{textSecretAgentHeader, textSecretStorageOnly, textSecretNoAgent, textSecretFormat, exampleS3},
			wantAbsent:  []string{textSecretFlags, textSecretStorageToo, textSecretTLS, listedS3Region},
		},
		{
			name:       "connection flags only",
			giveListed: []*pflag.FlagSet{aerospikeFlagSet()},
			want:       []string{textSecretFlags, listedPassword, textSecretTLS, textSecretNoAgent, examplePassword},
			wantAbsent: []string{textSecretStorageToo, textSecretStorageOnly},
		},
		{
			name:       "no TLS flag",
			giveListed: []*pflag.FlagSet{userFlagSet()},
			want:       []string{textSecretFlags, argPassword + ".", textSecretNoAgent, examplePassword},
			wantAbsent: []string{textSecretTLS},
		},
		{
			name:        "no secret-capable flag",
			giveListed:  []*pflag.FlagSet{NewApp().NewFlagSet(), nil},
			giveStorage: []*pflag.FlagSet{nil},
			want:        []string{textSecretAgentHeader, textSecretNoAgent, textSecretFormat},
			wantAbsent:  []string{textSecretFlags, textSecretStorageToo, textSecretStorageOnly, textSecretTLS, exampleStart},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := SecretAgentSection{
				Command: sectionCommand,
				Listed:  tt.giveListed,
				Storage: tt.giveStorage,
			}.Text()

			// Every text of the section ends with a line break, and the section is
			// returned without the last one.
			for _, want := range tt.want {
				assert.Contains(t, got+lineBreak, want)
			}

			for _, absent := range tt.wantAbsent {
				assert.NotContains(t, got, absent)
			}

			assert.False(t, strings.HasSuffix(got, lineBreak), "the section ends without a line break")
		})
	}
}

func TestWithSecretFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give *pflag.FlagSet
		want string
	}{
		{
			name: "storage flags",
			give: NewGcpStorage(OperationBackup).NewFlagSet(),
			want: sectionText + textSecretStorageFlags +
				argGcpKeyPath + textSecretFilePath + ", --gcp-bucket-name,\n--gcp-endpoint-override.",
		},
		{
			name: "no secret-capable flag",
			give: NewApp().NewFlagSet(),
			want: sectionText,
		},
		{
			name: "no flag set",
			give: nil,
			want: sectionText,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, WithSecretFlags(sectionText, tt.give))
		})
	}
}

func TestWrapList(t *testing.T) {
	t.Parallel()

	const item = "--some-flag"

	longItem := strings.Repeat("x", helpLineWidth+1)

	tests := []struct {
		name string
		give []string
		// wantLines is the number of lines, wantMaxLen is the length that no line
		// exceeds.
		wantLines  int
		wantMaxLen int
	}{
		{name: "no items", give: nil, wantLines: 1, wantMaxLen: 0},
		{name: "one item", give: []string{item}, wantLines: 1, wantMaxLen: len(item)},
		{name: "one line", give: slices.Repeat([]string{item}, 3), wantLines: 1, wantMaxLen: helpLineWidth},
		{name: "several lines", give: slices.Repeat([]string{item}, 40), wantLines: 6, wantMaxLen: helpLineWidth},
		{
			// An item that does not fit a line gets a line of its own.
			name:       "item longer than a line",
			give:       []string{item, longItem, item},
			wantLines:  3,
			wantMaxLen: len(longItem) + 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := wrapList(tt.give)

			// Wrapping changes nothing but the separator between two items.
			assert.Equal(t, strings.Join(tt.give, ", "), strings.ReplaceAll(got, lineBreak, " "))

			lines := strings.Split(got, lineBreak)
			assert.Len(t, lines, tt.wantLines)

			for _, line := range lines {
				assert.LessOrEqual(t, len(line), tt.wantMaxLen)
			}
		})
	}
}

// TestSecretSections_NameEveryFlag checks for every flag set with flags of
// secrets.Fields that the help names exactly these flags, as a list of a storage
// section and as the list of the Secret Agent section, and that no flag of
// secrets.Fields is left without a flag set.
func TestSecretSections_NameEveryFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give *pflag.FlagSet
	}{
		{name: "aerospike", give: aerospikeFlagSet()},
		{name: "encryption for backup", give: NewEncryption(OperationBackup).NewFlagSet()},
		{name: "encryption for restore", give: NewEncryption(OperationRestore).NewFlagSet()},
		{name: "s3 for backup", give: NewAwsS3(OperationBackup).NewFlagSet()},
		{name: "s3 for restore", give: NewAwsS3(OperationRestore).NewFlagSet()},
		{name: "gcp for backup", give: NewGcpStorage(OperationBackup).NewFlagSet()},
		{name: "gcp for restore", give: NewGcpStorage(OperationRestore).NewFlagSet()},
		{name: "azure for backup", give: NewAzureBlob(OperationBackup).NewFlagSet()},
		{name: "azure for restore", give: NewAzureBlob(OperationRestore).NewFlagSet()},
	}

	var named []string

	for _, tt := range tests {
		want := fieldFlags(tt.give)
		named = append(named, want...)

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.NotEmpty(t, want)

			storage := WithSecretFlags(sectionText, tt.give)
			assert.ElementsMatch(t, want, listedFlags(t, storage, textSecretStorageFlags))

			section := SecretAgentSection{Command: sectionCommand, Listed: []*pflag.FlagSet{tt.give}}.Text()
			assert.ElementsMatch(t, want, listedFlags(t, section, textSecretFlags))
		})
	}

	for _, field := range secrets.Fields() {
		assert.Contains(t, named, flagPrefix+field.Flag, "the flag belongs to none of the flag sets of this test")
	}
}

// TestSecretSections_Registry checks what the help text takes for granted about
// the flags and about secrets.Fields.
func TestSecretSections_Registry(t *testing.T) {
	t.Parallel()

	require.NotNil(t, NewSecretAgent().NewFlagSet().Lookup(flagSecretAgentAddress))
	require.NotNil(t, aerospikeFlagSet().Lookup(flagTLSEnable))

	fields := secrets.Fields()

	for _, field := range fields {
		assert.Equal(t, strings.HasPrefix(field.Flag, tlsFlagPrefix), field.TLS, field.Flag)
	}

	for _, example := range secretExamples {
		isField := slices.ContainsFunc(fields, func(field secrets.Field) bool {
			return field.Flag == example.flag
		})
		assert.True(t, isField, example.flag)
	}
}
