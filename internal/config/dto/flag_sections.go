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
	"strings"

	appflags "github.com/aerospike/absctl/internal/flags"
	"github.com/aerospike/tools-common-go/flags"
	"github.com/spf13/pflag"
)

// The flag sections below are the single mapping between the command line flags and
// the keys of the YAML configuration file. They are docs and test infrastructure: no
// command reads them. The docs generator uses them to annotate the YAML schema with
// the usage of the flags, and the parity tests use them to check that both inputs
// offer the same settings with the same defaults and that every flag maps to the key
// that sets the same value.
//
// The sections build their own flag sets with the constructors of internal/flags,
// next to the flag sets that the commands register. The sync tests in internal/cli,
// which check that the sections hold exactly the flags of the commands, are the
// contract between the two. BKRS-529 tracks building both from a single source.

// FlagSectionKind is the kind of a group of flags that maps onto one section of the
// YAML configuration file. Several sections of a command can share a kind, such as
// the sections of the snapshot subcommands.
type FlagSectionKind int

const (
	// FlagSectionApp is the general flags, mapped to "app".
	FlagSectionApp FlagSectionKind = iota + 1
	// FlagSectionCluster is the Aerospike connection flags, mapped to "cluster".
	FlagSectionCluster
	// FlagSectionClientPolicy is the client policy flags, mapped to "cluster".
	FlagSectionClientPolicy
	// FlagSectionCommon is the flags shared by scan backup and restore, mapped to
	// "backup" or "restore".
	FlagSectionCommon
	// FlagSectionOperation is the flags of one command: the scan backup or restore
	// flags, or the flags of one snapshot subcommand, mapped to the section named
	// after it.
	FlagSectionOperation
	// FlagSectionCompression is the compression flags, mapped to "compression".
	FlagSectionCompression
	// FlagSectionEncryption is the encryption flags, mapped to "encryption".
	FlagSectionEncryption
	// FlagSectionSecretAgent is the Secret Agent flags, mapped to "secret-agent".
	FlagSectionSecretAgent
	// FlagSectionLocal is the local disk flags, mapped to "local.disk".
	FlagSectionLocal
	// FlagSectionAwsS3 is the AWS S3 flags, mapped to "aws.s3".
	FlagSectionAwsS3
	// FlagSectionGcpStorage is the GCP storage flags, mapped to "gcp.storage".
	FlagSectionGcpStorage
	// FlagSectionAzureBlob is the Azure Blob flags, mapped to "azure.blob".
	FlagSectionAzureBlob
)

// Dot paths of the YAML sections that the flag sections map to.
const (
	yamlSectionApp          = "app"
	yamlSectionCluster      = "cluster"
	yamlSectionBackup       = "backup"
	yamlSectionRestore      = "restore"
	yamlSectionCompression  = "compression"
	yamlSectionEncryption   = "encryption"
	yamlSectionSecretAgent  = "secret-agent"
	yamlSectionLocalDisk    = "local.disk"
	yamlSectionAwsS3        = "aws.s3"
	yamlSectionGcpStorage   = "gcp.storage"
	yamlSectionAzureBlob    = "azure.blob"
	yamlSectionList         = "list"
	yamlSectionValidate     = "validate"
	yamlSectionProgress     = "progress"
	yamlSectionAbort        = "abort"
	yamlSectionOpen         = "open"
	yamlSectionClearStorage = "clear-storage"
)

// FlagSection binds a flag set to the section of the YAML configuration file that
// mirrors it.
type FlagSection struct {
	// Kind is the kind of the section.
	Kind FlagSectionKind
	// FlagSet holds the flags of the section, with their defaults and usage.
	FlagSet *pflag.FlagSet

	// yamlPrefix is the dot path of the YAML section, for example "aws.s3".
	yamlPrefix string
	// yamlPath maps a flag to its YAML dot path. Nil maps it to yamlPrefix + "." +
	// the flag name.
	yamlPath func(prefix string, f *pflag.Flag) string
}

// YAMLPath returns the YAML dot path of the key that mirrors flag f of the section,
// for example "aws.s3.bucket-name" for --s3-bucket-name, or an empty string when the
// flag has no key in the YAML configuration file.
func (s *FlagSection) YAMLPath(f *pflag.Flag) string {
	if s.yamlPath == nil {
		return s.yamlPrefix + "." + f.Name
	}

	return s.yamlPath(s.yamlPrefix, f)
}

// ScanFlagSections returns the flag sections of the scan backup or restore command,
// in the order of their help output.
func ScanFlagSections(operation appflags.Operation) []FlagSection {
	var (
		opName               string
		commonFS, specificFS *pflag.FlagSet
	)

	if operation == appflags.OperationBackup {
		opName = yamlSectionBackup
		b := appflags.NewBackup()
		commonFS = appflags.NewCommon(&b.Common, operation).NewFlagSet()
		specificFS = b.NewFlagSet()
	} else {
		opName = yamlSectionRestore
		r := appflags.NewRestore()
		commonFS = appflags.NewCommon(&r.Common, operation).NewFlagSet()
		specificFS = r.NewFlagSet()
	}

	sections := append(sharedFlagSections(),
		FlagSection{
			Kind:       FlagSectionCommon,
			FlagSet:    commonFS,
			yamlPrefix: opName,
			yamlPath: func(prefix string, f *pflag.Flag) string {
				// Deprecated in favor of --bandwidth, which has a YAML key.
				if f.Name == appflags.FlagNice {
					return ""
				}

				return prefix + "." + f.Name
			},
		},
		operationFlagSection(opName, specificFS),
		FlagSection{
			Kind:       FlagSectionCompression,
			FlagSet:    appflags.NewCompression(operation).NewFlagSet(),
			yamlPrefix: yamlSectionCompression,
			yamlPath: func(prefix string, f *pflag.Flag) string {
				if f.Name == "compress" || f.Name == "compression-level" {
					return prefix + "." + strings.TrimPrefix(f.Name, "compression-")
				}

				return ""
			},
		},
		FlagSection{
			Kind:       FlagSectionEncryption,
			FlagSet:    appflags.NewEncryption(operation).NewFlagSet(),
			yamlPrefix: yamlSectionEncryption,
			yamlPath: func(prefix string, f *pflag.Flag) string {
				return prefix + "." + strings.TrimPrefix(f.Name, "encryption-")
			},
		},
		secretAgentFlagSection(),
	)

	if operation == appflags.OperationBackup {
		sections = append(sections, FlagSection{
			Kind:       FlagSectionLocal,
			FlagSet:    appflags.NewLocal(operation).NewFlagSet(),
			yamlPrefix: yamlSectionLocalDisk,
			yamlPath:   trimFlagPrefix("local-"),
		})
	}

	return append(sections,
		FlagSection{
			Kind:       FlagSectionAwsS3,
			FlagSet:    appflags.NewAwsS3(operation).NewFlagSet(),
			yamlPrefix: yamlSectionAwsS3,
			yamlPath:   trimFlagPrefix("s3-"),
		},
		FlagSection{
			Kind:       FlagSectionGcpStorage,
			FlagSet:    appflags.NewGcpStorage(operation).NewFlagSet(),
			yamlPrefix: yamlSectionGcpStorage,
			yamlPath:   trimFlagPrefix("gcp-"),
		},
		FlagSection{
			Kind:       FlagSectionAzureBlob,
			FlagSet:    appflags.NewAzureBlob(operation).NewFlagSet(),
			yamlPrefix: yamlSectionAzureBlob,
			yamlPath:   trimFlagPrefix("azure-"),
		},
	)
}

// ServerBackupFlagSections returns the flag sections of the snapshot-backup command
// tree. A single YAML file describes all its subcommands, so the sections hold the
// flags of every subcommand, each mapped to the section named after it.
func ServerBackupFlagSections() []FlagSection {
	// The S3 flags of the subcommands are subsets of the start and reader sets.
	s3FS := appflags.NewSnapshotS3(appflags.SnapshotS3ModeBackupStart).NewFlagSet()
	s3FS.AddFlagSet(appflags.NewSnapshotS3(appflags.SnapshotS3ModeReader).NewFlagSet())

	return append(sharedFlagSections(),
		operationFlagSection(yamlSectionBackup, appflags.NewServerBackup().NewFlagSet()),
		operationFlagSection(yamlSectionList, appflags.NewServerBackupList().NewFlagSet()),
		operationFlagSection(yamlSectionValidate, appflags.NewServerBackupValidate().NewFlagSet()),
		operationFlagSection(yamlSectionProgress, appflags.NewServerBackupProgress().NewFlagSet()),
		operationFlagSection(yamlSectionAbort, appflags.NewServerBackupAbort().NewFlagSet()),
		secretAgentFlagSection(),
		snapshotS3FlagSection(s3FS),
	)
}

// ServerRestoreFlagSections returns the flag sections of the snapshot-restore command
// tree. A single YAML file describes all its subcommands, so the sections hold the
// flags of every subcommand, each mapped to the section named after it.
func ServerRestoreFlagSections() []FlagSection {
	return append(sharedFlagSections(),
		operationFlagSection(yamlSectionRestore, appflags.NewServerRestore().NewFlagSet()),
		operationFlagSection(yamlSectionProgress, appflags.NewServerRestoreProgress().NewFlagSet()),
		operationFlagSection(yamlSectionAbort, appflags.NewServerRestoreAbort().NewFlagSet()),
		operationFlagSection(yamlSectionOpen, appflags.NewServerRestoreOpen().NewFlagSet()),
		operationFlagSection(yamlSectionClearStorage, appflags.NewServerRestoreClearStorage().NewFlagSet()),
		secretAgentFlagSection(),
		snapshotS3FlagSection(appflags.NewSnapshotS3(appflags.SnapshotS3ModeRestoreStart).NewFlagSet()),
	)
}

// sharedFlagSections returns the sections that every command starts with.
func sharedFlagSections() []FlagSection {
	return []FlagSection{appFlagSection(), clusterFlagSection(), clientPolicyFlagSection()}
}

// operationFlagSection returns the section of the flags of one command, mapped to the
// YAML section yamlPrefix named after it.
func operationFlagSection(yamlPrefix string, fs *pflag.FlagSet) FlagSection {
	return FlagSection{Kind: FlagSectionOperation, FlagSet: fs, yamlPrefix: yamlPrefix}
}

func appFlagSection() FlagSection {
	return FlagSection{
		Kind:       FlagSectionApp,
		FlagSet:    appflags.NewApp().NewFlagSet(),
		yamlPrefix: yamlSectionApp,
		yamlPath: func(prefix string, f *pflag.Flag) string {
			// The file itself and the help have no key.
			if f.Name == appflags.FlagConfig || f.Name == appflags.FlagHelp {
				return ""
			}

			return prefix + "." + f.Name
		},
	}
}

func clusterFlagSection() FlagSection {
	fs := flags.NewDefaultAerospikeFlags().NewFlagSet(flags.DefaultWrapHelpString)
	appflags.PrepareAerospikeFlags(fs)

	return FlagSection{
		Kind:       FlagSectionCluster,
		FlagSet:    fs,
		yamlPrefix: yamlSectionCluster,
		yamlPath: func(prefix string, f *pflag.Flag) string {
			// The seeds, with their TLS names and ports, are set in cluster.seeds.
			if f.Name == "host" || f.Name == "port" || f.Name == "tls-name" {
				return ""
			}

			if name, ok := strings.CutPrefix(f.Name, "tls-"); ok {
				return prefix + ".tls." + name
			}

			return prefix + "." + f.Name
		},
	}
}

func clientPolicyFlagSection() FlagSection {
	return FlagSection{
		Kind:       FlagSectionClientPolicy,
		FlagSet:    appflags.NewClientPolicy().NewFlagSet(),
		yamlPrefix: yamlSectionCluster,
	}
}

func secretAgentFlagSection() FlagSection {
	return FlagSection{
		Kind:       FlagSectionSecretAgent,
		FlagSet:    appflags.NewSecretAgent().NewFlagSet(),
		yamlPrefix: yamlSectionSecretAgent,
		yamlPath:   trimFlagPrefix("sa-"),
	}
}

func snapshotS3FlagSection(fs *pflag.FlagSet) FlagSection {
	return FlagSection{
		Kind:       FlagSectionAwsS3,
		FlagSet:    fs,
		yamlPrefix: yamlSectionAwsS3,
		yamlPath:   trimFlagPrefix("s3-"),
	}
}

// trimFlagPrefix returns a mapping that drops flagPrefix from the flag name to form
// the YAML key.
func trimFlagPrefix(flagPrefix string) func(prefix string, f *pflag.Flag) string {
	return func(prefix string, f *pflag.Flag) string {
		return prefix + "." + strings.TrimPrefix(f.Name, flagPrefix)
	}
}
