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
	"testing"

	"github.com/aerospike/absctl/internal/models"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStorageBackupReadRetryDefaults checks that backup, which has no read retry
// flags, still reads its state file with the default read retries.
func TestStorageBackupReadRetryDefaults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		parse func(t *testing.T) models.StorageCommon
	}{
		{
			name: "aws s3",
			parse: func(t *testing.T) models.StorageCommon {
				t.Helper()

				f := NewAwsS3(OperationBackup)
				parseNoArgs(t, f.NewFlagSet())

				return f.GetAwsS3().StorageCommon
			},
		},
		{
			name: "gcp storage",
			parse: func(t *testing.T) models.StorageCommon {
				t.Helper()

				f := NewGcpStorage(OperationBackup)
				parseNoArgs(t, f.NewFlagSet())

				return f.GetGcpStorage().StorageCommon
			},
		},
		{
			name: "azure blob",
			parse: func(t *testing.T) models.StorageCommon {
				t.Helper()

				f := NewAzureBlob(OperationBackup)
				parseNoArgs(t, f.NewFlagSet())

				return f.GetAzureBlob().StorageCommon
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.parse(t)

			assert.Equal(t, models.DefaultCloudRetryReadBackoff, got.RetryReadBackoff)
			assert.InDelta(t, models.DefaultCloudRetryReadMultiplier, got.RetryReadMultiplier, 0)
			assert.Equal(t, models.DefaultCloudRetryReadMaxAttempts, got.RetryReadMaxAttempts)
		})
	}
}

func parseNoArgs(t *testing.T, fs *pflag.FlagSet) {
	t.Helper()

	require.NoError(t, fs.Parse(nil))
}
