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
	"slices"
	"strings"

	"github.com/aerospike/absctl/internal/secrets"
	"github.com/spf13/pflag"
)

// The help text about the Secret Agent is built from secrets.Fields, the list that
// the resolution itself uses, so the help of a command names exactly the flags of
// the command that accept a reference.

const (
	// flagSecretAgentAddress is the flag that configures the Secret Agent. Without
	// it a Secret Agent reference is an error.
	flagSecretAgentAddress = "sa-address"
	// tlsFlagPrefix starts the name of every TLS flag of the Aerospike connection,
	// including those that secrets.Fields marks as TLS (see checkTLSFlags).
	tlsFlagPrefix = "tls-"
	// helpLineWidth is the longest line of a flag list in a help section.
	helpLineWidth = 96

	textSecretAgentHeader = "\nSecret Agent Flags:\n" +
		"Options pertaining to the Aerospike Secret Agent.\n" +
		"See documentation here: https://aerospike.com/docs/tools/secret-agent.\n"
	textSecretFormat = "To use a secret as an option, use this format: " +
		"'secrets:[<resource_name>:]<secret_name>'\n"
	//nolint:gosec // It is help text, not a hardcoded credential.
	textSecretFlags      = "The values of these flags can be fetched from the Aerospike Secret Agent:\n"
	textSecretStorageToo = "Every storage section names the flags of the section that can be fetched too.\n"
	// textSecretStorageOnly is for a command whose only secret-capable flags are
	// storage flags.
	textSecretStorageOnly = "Every storage section names the flags whose values can be fetched from the\n" +
		"Aerospike Secret Agent.\n"
	textSecretTLS     = "The --" + tlsFlagPrefix + "* flags among them require --" + flagTLSEnable + ".\n"
	textSecretNoAgent = "A 'secrets:' value is an error when no Secret Agent is configured with --" +
		flagSecretAgentAddress + ".\n"
	// textSecretStorageFlags starts the list that WithSecretFlags adds to a storage
	// section.
	textSecretStorageFlags = "\nWith a Secret Agent configured, the values of these flags can be fetched from it:\n"
	//nolint:gosec // It is help text, not a hardcoded credential.
	textSecretFilePath = " (the path of the file, not its content)"
)

// secretExamples are the flags that the example of the Secret Agent section may
// use, in order of preference, each with the name of the secret in the example.
// The example uses the first of them that the command has.
var secretExamples = []struct {
	flag   string
	secret string
}{
	{flag: "azure-account-name", secret: "azaccount"},
	{flag: "s3-secret-access-key", secret: "s3secret"},
	{flag: "password", secret: "password"},
}

// SecretAgentSection describes the help section of the Secret Agent flags of one
// command.
type SecretAgentSection struct {
	// Command is the command line that the example starts with, without the name of
	// the program, for example "snapshot-backup start".
	Command string
	// Listed are the flag sets of the command whose secret-capable flags the
	// section names.
	Listed []*pflag.FlagSet
	// Storage are the flag sets of the storage sections of the command. Their
	// secret-capable flags are named by the storage sections, see WithSecretFlags.
	Storage []*pflag.FlagSet
}

// Text returns the title and the text of the section, as plain text for help
// output. It names only flags that the command has.
func (s SecretAgentSection) Text() string {
	var sb strings.Builder

	sb.WriteString(textSecretAgentHeader)

	listed := secretFields(s.Listed)
	storage := secretFields(s.Storage)

	if len(listed) > 0 {
		sb.WriteString(textSecretFlags)
		sb.WriteString(wrapList(secretFlagNames(listed)))
		sb.WriteString(".\n")
	}

	switch {
	case len(storage) > 0 && len(listed) > 0:
		sb.WriteString(textSecretStorageToo)
	case len(storage) > 0:
		sb.WriteString(textSecretStorageOnly)
	}

	if slices.ContainsFunc(listed, func(field secrets.Field) bool { return field.TLS }) {
		sb.WriteString(textSecretTLS)
	}

	sb.WriteString(textSecretNoAgent)
	sb.WriteString(textSecretFormat)
	sb.WriteString(s.example(slices.Concat(listed, storage)))

	return strings.TrimSuffix(sb.String(), "\n")
}

// example returns the example line for a command that has the given
// secret-capable flags, or an empty string when it has none of secretExamples.
func (s SecretAgentSection) example(fields []secrets.Field) string {
	for _, example := range secretExamples {
		hasFlag := slices.ContainsFunc(fields, func(field secrets.Field) bool {
			return field.Flag == example.flag
		})
		if hasFlag {
			return "Example: absctl " + s.Command + " --" + example.flag + " secrets:resource1:" + example.secret
		}
	}

	return ""
}

// WithSecretFlags returns the text of a storage help section followed by the list
// of the flags of fs whose values can be fetched from the Secret Agent. The text is
// returned as is when fs has no such flag.
func WithSecretFlags(text string, fs *pflag.FlagSet) string {
	fields := secretFields([]*pflag.FlagSet{fs})
	if len(fields) == 0 {
		return text
	}

	return text + textSecretStorageFlags + wrapList(secretFlagNames(fields)) + "."
}

// secretFields returns the fields of secrets.Fields that have a flag in one of the
// flag sets, in the order of secrets.Fields.
func secretFields(sets []*pflag.FlagSet) []secrets.Field {
	var found []secrets.Field

	for _, field := range secrets.Fields() {
		if field.Flag == "" {
			continue
		}

		hasFlag := slices.ContainsFunc(sets, func(fs *pflag.FlagSet) bool {
			return fs != nil && fs.Lookup(field.Flag) != nil
		})
		if hasFlag {
			found = append(found, field)
		}
	}

	return found
}

// secretFlagNames returns the flags of the fields the way the help names them. A
// flag that takes the path of a credential file says so, because the Secret Agent
// must return the path as well.
func secretFlagNames(fields []secrets.Field) []string {
	names := make([]string, 0, len(fields))

	for _, field := range fields {
		name := "--" + field.Flag
		if field.Kind == secrets.KindFilePath {
			name += textSecretFilePath
		}

		names = append(names, name)
	}

	return names
}

// wrapList joins items with commas and breaks the result into lines that are not
// longer than helpLineWidth.
func wrapList(items []string) string {
	var (
		sb      strings.Builder
		lineLen int
	)

	for i, item := range items {
		if i != len(items)-1 {
			item += ","
		}

		switch {
		case lineLen == 0:
			// The first item of a line has no separator.
		case lineLen+1+len(item) > helpLineWidth:
			sb.WriteString("\n")

			lineLen = 0
		default:
			sb.WriteString(" ")

			lineLen++
		}

		sb.WriteString(item)

		lineLen += len(item)
	}

	return sb.String()
}
