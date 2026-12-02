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

// Text for usage pretty-print.

const (
	// SectionDocgenMarker splits generated markdown docs into a static header and dynamic content.
	SectionDocgenMarker = "\n<!-- docgen -->\n"

	SectionTextUsageBackup  = "\nUsage:\n  absctl backup [flags]"
	SectionTextUsageRestore = "\nUsage:\n  absctl restore [flags]"

	SectionTextUsageBackupServer  = "\nUsage:\n  absctl snapshot-backup <command> [flags]"
	SectionTextUsageRestoreServer = "\nUsage:\n  absctl snapshot-restore <command> [flags]"

	SectionTextUsageBackupStart = "\nUsage:\n  absctl snapshot-backup start [flags]"
	SectionTextUsageBackupList  = "\nUsage:\n  absctl snapshot-backup list [flags]"
	SectionTextUsageValidate    = "\nUsage:\n  absctl snapshot-backup validate [flags]" +
		"\n\nValidation is done by the absctl tool; nothing is sent to the server." +
		"\n\nEvery checked segment is compared against the size and checksum its manifest records." +
		"\nWith --parse-segments every checked segment is also parsed record by record and its" +
		"\nrecords are counted, which costs more CPU and memory; without it, records are counted" +
		"\nfrom the manifests only." +
		"\n\nIssues found are written to the issues file (--issues-file), one JSON object per line. The file is" +
		"\ncreated only when an issue is found." +
		"\n\nRecord counts, from the manifests and from parsed segments, are not the number of" +
		"\nrecords a restore writes: they add up the base round, the incremental round and the" +
		"\nchange stream, which save the same record more than once, and a restore keeps one" +
		"\ncopy of each."
	SectionTextUsageBackupAbort     = "\nUsage:\n  absctl snapshot-backup abort [flags]"
	SectionTextUsageBackupProgress  = "\nUsage:\n  absctl snapshot-backup progress [flags]"
	SectionTextUsageRestoreProgress = "\nUsage:\n  absctl snapshot-restore progress [flags]"
	SectionTextUsageRestoreStart    = "\nUsage:\n  absctl snapshot-restore start [flags]"
	SectionTextUsageRestoreAbort    = "\nUsage:\n  absctl snapshot-restore abort [flags]"
	SectionTextUsageRestoreOpen     = "\nUsage:\n  absctl snapshot-restore open [flags]"
	SectionTextUsageRestoreClear    = "\nUsage:\n  absctl snapshot-restore clear-storage [flags]"

	SectionAvailableCommands = "\nAvailable Commands:"

	SectionTextBackup  = "\nBackup Flags:"
	SectionTextRestore = "\nRestore Flags:"

	SectionTextGeneral     = "\nGeneral Flags:"
	SectionTextAerospike   = "\nAerospike Client Flags:"
	SectionTextCompression = "\nCompression Flags:"
	SectionTextEncryption  = "\nEncryption Flags:"

	SectionTextLocal = "\nLocal Storage Flags:"
	SectionTextAWS   = "\nAWS Storage Flags:\n" +
		"For S3, the storage bucket name must be set with the --s3-bucket-name flag.\n" +
		"--directory path will only contain the folder name.\n" +
		"--s3-endpoint-override is used for MinIO storage instead of AWS."
	SectionTextGCP = "\nGCP Storage Flags:\n" +
		"For GCP storage, the bucket name must be set with --gcp-bucket-name flag.\n" +
		"--directory path will only contain the folder name.\n" +
		"The flag --gcp-endpoint-override  is optional, and is used for tests or any other GCP emulator."
	SectionTextAzure = "\nAzure Storage Flags:\n" +
		"For Azure storage, the container name must be set with --azure-container-name flag.\n" +
		"--directory path will only contain folder name.\n" +
		"The flag --azure-endpoint is also mandatory, as each storage account has different service address.\n" +
		"For authentication, use --azure-account-name and --azure-account-key, or \n" +
		"--azure-tenant-id, --azure-client-id and --azure-client-secret.\n" +
		"The log shows --azure-endpoint without its user information and query, but an error of the\n" +
		"storage client can quote the whole URL."
)
