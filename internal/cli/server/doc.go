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

package server

import (
	"github.com/aerospike/absctl/internal/flags"
	asFlags "github.com/aerospike/tools-common-go/flags"
	"github.com/spf13/pflag"
)

// HelpSection groups a section title with one or more flag sets rendered under it.
type HelpSection struct {
	Title    string
	FlagSets []*pflag.FlagSet
}

// SubcommandDoc describes one server subcommand for CLI help and generated docs.
type SubcommandDoc struct {
	Name     string
	Short    string
	Long     string
	Usage    string
	Sections []HelpSection
	// Note ends the help of the subcommand, after its flags. The generated docs carry it
	// in Long instead.
	Note string
}

func newCommonFlagSets(rc *runCtx) commonFlagSets {
	fs := commonFlagSets{
		app:          rc.app.NewFlagSet(),
		aerospike:    rc.aerospike.NewFlagSet(asFlags.DefaultWrapHelpString),
		clientPolicy: rc.clientPolicy.NewFlagSet(),
		secretAgent:  rc.secretAgent.NewFlagSet(),
	}
	flags.PrepareAerospikeFlags(fs.aerospike)

	return fs
}

// awsHelpSection returns the help section of the S3 flags of a subcommand. Its text
// names the flags of awsFS that accept a Secret Agent reference.
func awsHelpSection(awsFS *pflag.FlagSet) HelpSection {
	return HelpSection{
		Title:    flags.WithSecretFlags(flags.SectionTextAWS, awsFS),
		FlagSets: []*pflag.FlagSet{awsFS},
	}
}

// secretAgentHelpSection returns the Secret Agent help section of a subcommand that
// connects to the cluster. awsFS is nil for a subcommand without storage flags.
func secretAgentHelpSection(group, subcommand string, common commonFlagSets, awsFS *pflag.FlagSet) HelpSection {
	return HelpSection{
		Title: flags.SecretAgentSection{
			Command: group + " " + subcommand,
			Listed:  []*pflag.FlagSet{common.aerospike},
			Storage: []*pflag.FlagSet{awsFS},
		}.Text(),
		FlagSets: []*pflag.FlagSet{common.secretAgent},
	}
}

// storageSecretAgentHelpSection returns the Secret Agent help section of a
// subcommand that reads the storage and does not connect to the cluster.
func storageSecretAgentHelpSection(group, subcommand string, secretAgentFS, awsFS *pflag.FlagSet) HelpSection {
	return HelpSection{
		Title: flags.SecretAgentSection{
			Command: group + " " + subcommand,
			Storage: []*pflag.FlagSet{awsFS},
		}.Text(),
		FlagSets: []*pflag.FlagSet{secretAgentFS},
	}
}

func backupStartHelpSections(startFS, objectStoreFS *pflag.FlagSet, common commonFlagSets) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextBackup, FlagSets: []*pflag.FlagSet{startFS}},
		awsHelpSection(objectStoreFS),
		secretAgentHelpSection(UseSnapshotBackup, UseStart, common, objectStoreFS),
	}
}

func backupListHelpSections(appFS, listFS, awsFS, secretAgentFS *pflag.FlagSet) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{appFS}},
		{Title: flags.SectionTextBackup, FlagSets: []*pflag.FlagSet{listFS}},
		awsHelpSection(awsFS),
		storageSecretAgentHelpSection(UseSnapshotBackup, UseList, secretAgentFS, awsFS),
	}
}

func backupProgressHelpSections(common commonFlagSets, progressFs, awsFS *pflag.FlagSet) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextBackup, FlagSets: []*pflag.FlagSet{progressFs}},
		awsHelpSection(awsFS),
		secretAgentHelpSection(UseSnapshotBackup, UseProgress, common, awsFS),
	}
}

func backupValidateHelpSections(appFS, validationFS, awsFS, secretAgentFS *pflag.FlagSet) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{appFS}},
		{Title: flags.SectionTextBackup, FlagSets: []*pflag.FlagSet{validationFS}},
		awsHelpSection(awsFS),
		storageSecretAgentHelpSection(UseSnapshotBackup, UseValidate, secretAgentFS, awsFS),
	}
}

func backupAbortHelpSections(common commonFlagSets, abortFS *pflag.FlagSet) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextBackup, FlagSets: []*pflag.FlagSet{abortFS}},
		secretAgentHelpSection(UseSnapshotBackup, UseAbort, common, nil),
	}
}

func restoreStartHelpSections(startFS, objectStoreFS *pflag.FlagSet, common commonFlagSets) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextRestore, FlagSets: []*pflag.FlagSet{startFS}},
		awsHelpSection(objectStoreFS),
		secretAgentHelpSection(UseSnapshotRestore, UseStart, common, objectStoreFS),
	}
}

func restoreProgressHelpSections(progressFS *pflag.FlagSet, common commonFlagSets) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextRestore, FlagSets: []*pflag.FlagSet{progressFS}},
		secretAgentHelpSection(UseSnapshotRestore, UseProgress, common, nil),
	}
}

func restoreAbortHelpSections(abortFS *pflag.FlagSet, common commonFlagSets) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextRestore, FlagSets: []*pflag.FlagSet{abortFS}},
		secretAgentHelpSection(UseSnapshotRestore, UseAbort, common, nil),
	}
}

func restoreOpenHelpSections(openFS *pflag.FlagSet, common commonFlagSets) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextRestore, FlagSets: []*pflag.FlagSet{openFS}},
		secretAgentHelpSection(UseSnapshotRestore, UseOpen, common, nil),
	}
}

func restoreClearStorageHelpSections(clearFS *pflag.FlagSet, common commonFlagSets) []HelpSection {
	return []HelpSection{
		{Title: flags.SectionTextGeneral, FlagSets: []*pflag.FlagSet{common.app}},
		{Title: flags.SectionTextAerospike, FlagSets: []*pflag.FlagSet{common.aerospike, common.clientPolicy}},
		{Title: flags.SectionTextRestore, FlagSets: []*pflag.FlagSet{clearFS}},
		secretAgentHelpSection(UseSnapshotRestore, UseClearStorage, common, nil),
	}
}

// BuildBackupSubcommandDocs returns documentation for every server backup subcommand.
func BuildBackupSubcommandDocs() []SubcommandDoc {
	rc := newRunCtx(flags.NewRoot(), "", "", "")
	bc := newBackupCtx()
	common := newCommonFlagSets(rc)

	startFS := bc.start.NewFlagSet()
	objectStoreFS := bc.s3Start.NewFlagSet()
	listFS := bc.list.NewFlagSet()
	awsFS := bc.s3Reader.NewFlagSet()
	awsProgressFS := bc.s3Progress.NewFlagSet()
	validationFS := bc.validate.NewFlagSet()
	progressFS := bc.progress.NewFlagSet()
	abortFS := bc.abort.NewFlagSet()

	return []SubcommandDoc{
		{
			Name:     UseStart,
			Short:    ShortBackupStart,
			Long:     LongBackupStart,
			Usage:    flags.SectionTextUsageBackupStart,
			Sections: backupStartHelpSections(startFS, objectStoreFS, common),
		},
		{
			Name:     UseList,
			Short:    ShortBackupList,
			Long:     LongBackupList,
			Usage:    flags.SectionTextUsageBackupList,
			Sections: backupListHelpSections(common.app, listFS, awsFS, common.secretAgent),
		},
		{
			Name:     UseProgress,
			Short:    ShortBackupProgress,
			Long:     LongBackupProgress,
			Usage:    flags.SectionTextUsageBackupProgress,
			Sections: backupProgressHelpSections(common, progressFS, awsProgressFS),
		},
		{
			Name:     UseValidate,
			Short:    ShortBackupValidate,
			Long:     LongBackupValidate,
			Usage:    flags.SectionTextUsageValidate,
			Sections: backupValidateHelpSections(common.app, validationFS, awsFS, common.secretAgent),
		},
		{
			Name:     UseAbort,
			Short:    ShortBackupAbort,
			Long:     LongBackupAbort,
			Usage:    flags.SectionTextUsageBackupAbort,
			Sections: backupAbortHelpSections(common, abortFS),
		},
	}
}

// BuildRestoreSubcommandDocs returns documentation for every server restore subcommand.
func BuildRestoreSubcommandDocs() []SubcommandDoc {
	rc := newRunCtx(flags.NewRoot(), "", "", "")
	rf := newRestoreCtx()
	common := newCommonFlagSets(rc)

	startFS := rf.start.NewFlagSet()
	objectStoreFS := rf.s3Start.NewFlagSet()
	progressFS := rf.progress.NewFlagSet()
	abortFS := rf.abort.NewFlagSet()
	openFS := rf.open.NewFlagSet()
	clearFS := rf.clear.NewFlagSet()

	return []SubcommandDoc{
		{
			Name:     UseStart,
			Short:    ShortRestoreStart,
			Long:     LongRestoreStart,
			Usage:    flags.SectionTextUsageRestoreStart,
			Sections: restoreStartHelpSections(startFS, objectStoreFS, common),
		},
		{
			Name:     UseProgress,
			Short:    ShortRestoreProgress,
			Long:     LongRestoreProgress,
			Usage:    flags.SectionTextUsageRestoreProgress,
			Sections: restoreProgressHelpSections(progressFS, common),
		},
		{
			Name:     UseAbort,
			Short:    ShortRestoreAbort,
			Long:     LongRestoreAbort,
			Usage:    flags.SectionTextUsageRestoreAbort,
			Sections: restoreAbortHelpSections(abortFS, common),
		},
		{
			Name:     UseOpen,
			Short:    ShortRestoreOpen,
			Long:     LongRestoreOpen,
			Usage:    flags.SectionTextUsageRestoreOpen,
			Sections: restoreOpenHelpSections(openFS, common),
		},
		{
			Name:     UseClearStorage,
			Short:    ShortRestoreClear,
			Long:     LongRestoreClear,
			Usage:    flags.SectionTextUsageRestoreClear,
			Sections: restoreClearStorageHelpSections(clearFS, common),
		},
	}
}
