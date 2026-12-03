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

import "github.com/aerospike/absctl/internal/models"

// newStorageCommon returns the storage settings that the flags of operation do not
// set. Backup has no flags for the read retries, but it reads its state file for
// --continue, so the reads retry with the defaults, as with a YAML configuration.
func newStorageCommon(operation Operation) models.StorageCommon {
	if operation != OperationBackup {
		return models.StorageCommon{}
	}

	return models.StorageCommon{
		RetryReadBackoff:     models.DefaultCloudRetryReadBackoff,
		RetryReadMultiplier:  models.DefaultCloudRetryReadMultiplier,
		RetryReadMaxAttempts: models.DefaultCloudRetryReadMaxAttempts,
	}
}
