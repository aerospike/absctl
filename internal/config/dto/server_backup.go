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
	"context"
	"strings"

	"github.com/aerospike/absctl/internal/models"
)

// ServerBackup is used to map the yaml config of the snapshot-backup command
// tree. A single file describes every subcommand: the section matching the
// invoked subcommand is read, the rest are ignored.
type ServerBackup struct {
	App         App                        `yaml:"app"`
	Cluster     Cluster                    `yaml:"cluster"`
	Backup      ServerBackupConfig         `yaml:"backup"`
	List        ServerBackupListConfig     `yaml:"list"`
	Validate    ServerBackupValidateConfig `yaml:"validate"`
	Progress    ServerBackupProgressConfig `yaml:"progress"`
	Abort       ServerBackupAbortConfig    `yaml:"abort"`
	SecretAgent SecretAgent                `yaml:"secret-agent"`
	Aws         struct {
		S3 SnapshotS3 `yaml:"s3"`
	} `yaml:"aws"`
}

// DefaultServerBackup returns a ServerBackup with default values.
func DefaultServerBackup() *ServerBackup {
	return &ServerBackup{
		App:         defaultApp(),
		Cluster:     defaultCluster(),
		Backup:      defaultServerBackupConfig(),
		List:        defaultServerBackupListConfig(),
		Validate:    defaultServerBackupValidateConfig(),
		Progress:    defaultServerBackupProgressConfig(),
		Abort:       defaultServerBackupAbortConfig(),
		SecretAgent: defaultSecretAgent(),
		Aws: struct {
			S3 SnapshotS3 `yaml:"s3"`
		}{S3: defaultSnapshotS3()},
	}
}

// LoadSecrets resolves the Secret Agent references (secrets:resource:key) of the
// ServerBackup DTO. Must be called before DTO-to-model conversion. A reference with no
// Secret Agent configured is an error.
func (b *ServerBackup) LoadSecrets(ctx context.Context) error {
	return loadSecrets(ctx, &b.SecretAgent, &b.Cluster, b)
}

// ServerBackupConfig maps the "backup" section, used by "snapshot-backup start".
type ServerBackupConfig struct {
	Namespace      *string  `yaml:"namespace"`
	Path           *string  `yaml:"path"`
	ModifiedAfter  *string  `yaml:"modified-after"`
	ModifiedBefore *string  `yaml:"modified-before"`
	SetList        []string `yaml:"set-list"`
	BinList        []string `yaml:"bin-list"`
	FilterExp      *string  `yaml:"filter-exp"`
	NoIndexes      *bool    `yaml:"no-indexes"`
	NoUDFs         *bool    `yaml:"no-udfs"`
	NoConfig       *bool    `yaml:"no-config"`
	Policy         *string  `yaml:"policy"`
	Async          *bool    `yaml:"async"`

	RecordsPerSecond      *int `yaml:"records-per-second"`
	ParallelReaders       *int `yaml:"parallel-readers"`
	ParallelUploadThreads *int `yaml:"parallel-upload-threads"`
}

func defaultServerBackupConfig() ServerBackupConfig {
	return ServerBackupConfig{
		Namespace:             new(models.DefaultCommonNamespace),
		Path:                  new(models.DefaultServerBackupPath),
		ModifiedAfter:         new(models.DefaultBackupModifiedAfter),
		ModifiedBefore:        new(models.DefaultBackupModifiedBefore),
		SetList:               []string{},
		BinList:               []string{},
		FilterExp:             new(models.DefaultServerFilterExp),
		NoIndexes:             new(models.DefaultCommonNoIndexes),
		NoUDFs:                new(models.DefaultCommonNoUDFs),
		NoConfig:              new(models.DefaultServerBackupNoConfig),
		Policy:                new(models.DefaultServerBackupPolicy),
		Async:                 new(models.DefaultServerBackupAsync),
		RecordsPerSecond:      new(models.DefaultServerBackupRecordsPerSecond),
		ParallelReaders:       new(models.DefaultServerBackupParallelReaders),
		ParallelUploadThreads: new(models.DefaultServerBackupParallelUploadThreads),
	}
}

// ToModelServerBackup maps the "backup" section onto its model.
func (b *ServerBackup) ToModelServerBackup() *models.ServerBackup {
	if b == nil {
		return nil
	}

	return &models.ServerBackup{
		Namespace:      derefString(b.Backup.Namespace),
		Path:           derefString(b.Backup.Path),
		ModifiedAfter:  derefString(b.Backup.ModifiedAfter),
		ModifiedBefore: derefString(b.Backup.ModifiedBefore),
		SetList:        strings.Join(b.Backup.SetList, ","),
		BinList:        strings.Join(b.Backup.BinList, ","),
		FilterExp:      derefString(b.Backup.FilterExp),
		NoIndexes:      derefBool(b.Backup.NoIndexes),
		NoUDFs:         derefBool(b.Backup.NoUDFs),
		NoConfig:       derefBool(b.Backup.NoConfig),
		Policy:         derefString(b.Backup.Policy),
		Async:          derefBool(b.Backup.Async),

		RecordsPerSecond:      derefInt(b.Backup.RecordsPerSecond),
		ParallelReaders:       derefInt(b.Backup.ParallelReaders),
		ParallelUploadThreads: derefInt(b.Backup.ParallelUploadThreads),
	}
}

// ServerBackupListConfig maps the "list" section, used by "snapshot-backup list".
type ServerBackupListConfig struct {
	Path *string `yaml:"path"`
}

func defaultServerBackupListConfig() ServerBackupListConfig {
	return ServerBackupListConfig{
		Path: new(models.DefaultServerBackupPath),
	}
}

// ToModelServerBackupList maps the "list" section onto its model.
func (b *ServerBackup) ToModelServerBackupList() *models.ServerBackupList {
	if b == nil {
		return nil
	}

	return &models.ServerBackupList{
		Path: derefString(b.List.Path),
	}
}

// ServerBackupValidateConfig maps the "validate" section, used by
// "snapshot-backup validate".
type ServerBackupValidateConfig struct {
	JobID         *string `yaml:"backup-id"`
	Path          *string `yaml:"path"`
	SampleSize    *int    `yaml:"sample-size"`
	ParseSegments *bool   `yaml:"parse-segments"`
	IssuesFile    *string `yaml:"issues-file"`
}

func defaultServerBackupValidateConfig() ServerBackupValidateConfig {
	return ServerBackupValidateConfig{
		JobID:         new(models.DefaultServerBackupJobID),
		Path:          new(models.DefaultServerBackupPath),
		SampleSize:    new(models.DefaultServerBackupValidateSampleSize),
		ParseSegments: new(models.DefaultServerBackupValidateParseSegments),
		IssuesFile:    new(models.DefaultServerBackupValidateIssuesFile),
	}
}

// ToModelServerBackupValidate maps the "validate" section onto its model.
func (b *ServerBackup) ToModelServerBackupValidate() *models.ServerBackupValidate {
	if b == nil {
		return nil
	}

	return &models.ServerBackupValidate{
		JobID:         derefString(b.Validate.JobID),
		Path:          derefString(b.Validate.Path),
		SampleSize:    derefInt(b.Validate.SampleSize),
		ParseSegments: derefBool(b.Validate.ParseSegments),
		IssuesFile:    derefString(b.Validate.IssuesFile),
	}
}

// ServerBackupProgressConfig maps the "progress" section, used by
// "snapshot-backup progress".
type ServerBackupProgressConfig struct {
	JobID *string `yaml:"backup-id"`
	Path  *string `yaml:"path"`
	Watch *bool   `yaml:"watch"`
}

func defaultServerBackupProgressConfig() ServerBackupProgressConfig {
	return ServerBackupProgressConfig{
		JobID: new(models.DefaultServerBackupJobID),
		Path:  new(models.DefaultServerBackupPath),
		Watch: new(models.DefaultServerBackupProgressWatch),
	}
}

// ToModelServerBackupProgress maps the "progress" section onto its model.
func (b *ServerBackup) ToModelServerBackupProgress() *models.ServerBackupProgress {
	if b == nil {
		return nil
	}

	return &models.ServerBackupProgress{
		JobID: derefString(b.Progress.JobID),
		Path:  derefString(b.Progress.Path),
		Watch: derefBool(b.Progress.Watch),
	}
}

// ServerBackupAbortConfig maps the "abort" section, used by "snapshot-backup abort".
type ServerBackupAbortConfig struct {
	JobID *string `yaml:"backup-id"`
	Async *bool   `yaml:"async"`
}

func defaultServerBackupAbortConfig() ServerBackupAbortConfig {
	return ServerBackupAbortConfig{
		JobID: new(models.DefaultServerBackupJobID),
		Async: new(models.DefaultServerBackupAsync),
	}
}

// ToModelServerBackupAbort maps the "abort" section onto its model.
func (b *ServerBackup) ToModelServerBackupAbort() *models.ServerBackupAbort {
	if b == nil {
		return nil
	}

	return &models.ServerBackupAbort{
		JobID: derefString(b.Abort.JobID),
		Async: derefBool(b.Abort.Async),
	}
}
