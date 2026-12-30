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

package config

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/backup-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestServiceConfig_ValidateLists checks that the service configs, which the commands
// validate before the services build the backup-go configs, reject a list with an
// empty element. The list getters of the models rely on it.
func TestServiceConfig_ValidateLists(t *testing.T) {
	t.Parallel()

	const (
		namespace    = "test"
		trailingList = "a,"
	)

	tests := []struct {
		name    string
		give    interface{ Validate() error }
		wantErr string
	}{
		{
			name: "backup",
			give: &BackupServiceConfig{Backup: &models.Backup{
				Namespace: namespace, Directory: t.TempDir(), SetList: trailingList,
			}},
			wantErr: "set-list must not contain an empty element",
		},
		{
			name: "restore",
			give: &RestoreServiceConfig{Restore: &models.Restore{
				Namespace: namespace, Directory: t.TempDir(), BinList: trailingList,
				RetryMultiplier: models.DefaultRestoreRetryMultiplier,
			}},
			wantErr: "bin-list must not contain an empty element",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorContains(t, tt.give.Validate(), tt.wantErr)
		})
	}
}

// TestLogBackupConfig_Lists checks that the backup config log shows the partition list
// and the racks to prefer in the form they are passed on, without the white space.
func TestLogBackupConfig_Lists(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	params := &BackupServiceConfig{Backup: &models.Backup{
		PartitionList: " 0-100 , 200 ",
		PreferRacks:   " 1 , 2 ",
	}}

	logBackupConfig(logger, params, backup.NewDefaultBackupConfig())

	var entry map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &entry))
	assert.Equal(t, "0-100,200", entry["partition-list"])
	assert.Equal(t, "1,2", entry["prefer-racks"])
}
