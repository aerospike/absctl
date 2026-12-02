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

// Package server hosts the "absctl server backup/restore" command tree.
//
// All user-facing strings (command names, short/long descriptions and the
// help banner) live in this file so they can be consumed by the documentation
// generator without pulling in the command wiring.
package server

// textWelcomeMessage is the banner printed at the top of every help screen.
const textWelcomeMessage = "Welcome to the Aerospike backup CLI tool!"

// Command names (cobra "Use" values).
const (
	UseSnapshotBackup  = "snapshot-backup"
	UseSnapshotRestore = "snapshot-restore"
	UseStart           = "start"
	UseList            = "list"
	UseProgress        = "progress"
	UseValidate        = "validate"
	UseAbort           = "abort"
	UseOpen            = "open"
	UseClearStorage    = "clear-storage"
)

// Short descriptions (cobra "Short" values).
const (
	ShortBackup          = "Manage server-integrated backups"
	ShortBackupStart     = "Start a server-integrated backup"
	ShortBackupList      = "List server-integrated backups"
	ShortBackupProgress  = "Show the progress of a backup"
	ShortBackupValidate  = "Validate server-integrated backups"
	ShortRestore         = "Manage server-integrated restores"
	ShortRestoreStart    = "Start a server-integrated restore"
	ShortRestoreProgress = "Show the progress of a restore"
	ShortBackupAbort     = "Abort a server-integrated backup"
	ShortRestoreAbort    = "Abort a server-integrated restore"
	ShortRestoreOpen     = "Release the namespace of a failed or aborted cold restore"
	ShortRestoreClear    = "Clear the namespace storage for a cold restore"
)

// textReportDuration describes the duration in the report a followed backup or restore
// ends with. It ends the long descriptions and the help of the commands that print the
// report.
const textReportDuration = "When the job ends, the command prints a report. If the cluster does not\n" +
	"report when the job finished, the duration in the report is approximate:\n" +
	"it is measured up to when the command saw the job end, rounded to the\n" +
	"second, and marked with \"~\" in the text report (the JSON log carries the\n" +
	"same value without the mark). When the command cannot tell when the job\n" +
	"ended, such as for a job it never saw running, the text report shows the\n" +
	"duration as \"-\" and the JSON log leaves it out."

// Long descriptions (cobra "Long" values).
const (
	LongBackupStart = "Start a server-integrated backup on the Aerospike cluster and\n" +
		"follow its progress until it completes. Interrupting the command\n" +
		"stops the reporting only; use the abort command to stop the backup.\n" +
		"With --async the command returns as soon as the cluster accepts\n" +
		"the backup.\n\n" + textReportDuration
	LongBackupList     = "List available server-integrated backups from the configured storage."
	LongBackupProgress = "Show the progress of a currently running server-integrated backup.\n\n" +
		textReportDuration
	LongBackupValidate = "Validate available server-integrated backups from the configured storage."
	LongRestoreStart   = "Start a server-integrated restore on the Aerospike cluster and\n" +
		"follow its progress until it completes. Interrupting the command\n" +
		"stops the reporting only; use the abort command to stop the restore.\n" +
		"A strict (cold) restore closes the namespace to clients and starts\n" +
		"once it is empty on every node. If the storage of the namespace has\n" +
		"to be cleared on some nodes first, the command says so and waits:\n" +
		"run the clear-storage command from another session, and the restore\n" +
		"starts and is followed once the storage is cleared. The command waits\n" +
		"for the clear with no time limit; interrupting it stops the waiting\n" +
		"only, and the restore starts once the storage is cleared anyway.\n" +
		"With --async the command returns as soon as the cluster accepts the\n" +
		"restore and does not wait for the clear.\n\n" + textReportDuration
	LongRestoreProgress = "Show the progress of a server-integrated restore job.\n" +
		"With --watch the progress is followed until the restore completes.\n\n" +
		textReportDuration
	LongBackupAbort = "Abort a server-integrated backup on the Aerospike cluster and wait\n" +
		"until it stops. With --async the command returns as soon as the\n" +
		"cluster accepts the abort."
	LongRestoreAbort = "Abort a server-integrated restore on the Aerospike cluster and wait\n" +
		"until it stops. A restore job is identified by the namespace it\n" +
		"restores into and by its job id, so both are required. An aborted\n" +
		"cold restore keeps the namespace closed to clients until it is\n" +
		"released with the open command. With --async the command returns as\n" +
		"soon as the cluster accepts the abort."
	LongRestoreOpen = "Release the namespace held by a failed or aborted cold restore, so that it\n" +
		"opens to clients again. The cluster finds the restore by the namespace.\n" +
		"The data the restore wrote so far stays in the namespace. The --job-id\n" +
		"flag is optional: with it the command checks that the job is one of\n" +
		"the namespace before the release, then follows the job and waits until\n" +
		"the namespace opens; without it the command returns as soon as the\n" +
		"cluster accepts the request. With --async the command returns as soon\n" +
		"as the cluster accepts the request even when --job-id is set."
	LongRestoreClear = "Clear the storage of the namespace a cold restore is preparing, on\n" +
		"every node that asks for it, and wait until the namespace is ready\n" +
		"for the restore, which the cluster then starts on its own. Clearing\n" +
		"erases all data of the namespace on those nodes. With --async the\n" +
		"command returns as soon as the nodes accept the request."
)
