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
	"testing"

	"github.com/aerospike/absctl/internal/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultServerBackup(t *testing.T) {
	backup := DefaultServerBackup()

	require.NotNil(t, backup)
	require.NotNil(t, backup.App)
	require.NotNil(t, backup.Cluster)
	require.NotNil(t, backup.Backup)
	require.NotNil(t, backup.List)
	require.NotNil(t, backup.Validate)
	require.NotNil(t, backup.Progress)
	require.NotNil(t, backup.SecretAgent)
	require.NotNil(t, backup.Aws.S3)
}

func TestDefaultServerBackupSections(t *testing.T) {
	backup := defaultServerBackupConfig()

	assert.Equal(t, models.DefaultCommonNamespace, derefString(backup.Namespace))
	assert.Equal(t, models.DefaultBackupModifiedAfter, derefString(backup.ModifiedAfter))
	assert.Equal(t, models.DefaultBackupModifiedBefore, derefString(backup.ModifiedBefore))
	assert.Equal(t, models.DefaultServerBackupPath, derefString(backup.Path))
	assert.Empty(t, backup.SetList)
	assert.Empty(t, backup.BinList)
	assert.Equal(t, models.DefaultServerFilterExp, derefString(backup.FilterExp))
	assert.Equal(t, models.DefaultCommonNoIndexes, derefBool(backup.NoIndexes))
	assert.Equal(t, models.DefaultCommonNoUDFs, derefBool(backup.NoUDFs))
	assert.Equal(t, models.DefaultServerBackupNoConfig, derefBool(backup.NoConfig))
	assert.Equal(t, models.DefaultServerBackupPolicy, derefString(backup.Policy))
	assert.Equal(t, models.DefaultServerBackupAsync, derefBool(backup.Async))
	assert.Equal(t, models.DefaultServerBackupRecordsPerSecond, derefInt(backup.RecordsPerSecond))
	assert.Equal(t, models.DefaultServerBackupParallelReaders, derefInt(backup.ParallelReaders))
	assert.Equal(t, models.DefaultServerBackupParallelUploadThreads, derefInt(backup.ParallelUploadThreads))

	list := defaultServerBackupListConfig()
	assert.Equal(t, models.DefaultServerBackupPath, derefString(list.Path))

	validate := defaultServerBackupValidateConfig()
	assert.Equal(t, models.DefaultServerBackupJobID, derefString(validate.JobID))
	assert.Equal(t, models.DefaultServerBackupPath, derefString(validate.Path))
	assert.Equal(t, models.DefaultServerBackupValidateSampleSize, derefInt(validate.SampleSize))
	assert.Equal(t, models.DefaultServerBackupValidateParseSegments, derefBool(validate.ParseSegments))
	assert.Equal(t, models.DefaultServerBackupValidateIssuesFile, derefString(validate.IssuesFile))

	progress := defaultServerBackupProgressConfig()
	assert.Equal(t, models.DefaultServerBackupJobID, derefString(progress.JobID))
	assert.Equal(t, models.DefaultServerBackupPath, derefString(progress.Path))
	assert.Equal(t, models.DefaultServerBackupProgressWatch, derefBool(progress.Watch))

	abort := defaultServerBackupAbortConfig()
	assert.Equal(t, models.DefaultServerBackupJobID, derefString(abort.JobID))
	assert.Equal(t, models.DefaultServerBackupAsync, derefBool(abort.Async))
}

func TestServerBackupToModels(t *testing.T) {
	t.Parallel()

	namespace := "ns1"
	modifiedAfter := "2026-01-01_00:00:00"
	modifiedBefore := "2026-02-01_00:00:00"
	// The flags differ from each other, so a field mapped from its neighbor is caught.
	noIndexes := true
	noUDFs := false
	noConfig := true
	async := true
	path := "some/prefix"
	backupPath := "backups/daily"
	filterExp := "kwGTUQKkYmluMQE="
	jobID := "bkp-1"
	sampleSize := 500
	parseSegments := true
	issuesFile := "issues.jsonl"
	watch := true
	recordsPerSecond := 5000
	parallelReaders := 8
	parallelUploadThreads := 4
	policy := "best-effort"

	backup := &ServerBackup{
		Backup: ServerBackupConfig{
			Namespace:      &namespace,
			Path:           &backupPath,
			ModifiedAfter:  &modifiedAfter,
			ModifiedBefore: &modifiedBefore,
			SetList:        []string{"set1", "set2"},
			BinList:        []string{"bin1", "bin2"},
			FilterExp:      &filterExp,
			NoIndexes:      &noIndexes,
			NoUDFs:         &noUDFs,
			NoConfig:       &noConfig,
			Policy:         &policy,
			Async:          &async,

			RecordsPerSecond:      &recordsPerSecond,
			ParallelReaders:       &parallelReaders,
			ParallelUploadThreads: &parallelUploadThreads,
		},
		List: ServerBackupListConfig{Path: &path},
		Validate: ServerBackupValidateConfig{
			JobID:         &jobID,
			Path:          &backupPath,
			SampleSize:    &sampleSize,
			ParseSegments: &parseSegments,
			IssuesFile:    &issuesFile,
		},
		Progress: ServerBackupProgressConfig{JobID: &jobID, Path: &backupPath, Watch: &watch},
		Abort:    ServerBackupAbortConfig{JobID: &jobID, Async: &async},
	}

	start := backup.ToModelServerBackup()
	require.NotNil(t, start)
	assert.Equal(t, namespace, start.Namespace)
	assert.Equal(t, modifiedAfter, start.ModifiedAfter)
	assert.Equal(t, modifiedBefore, start.ModifiedBefore)
	// The model carries a comma separated list, the YAML a sequence.
	assert.Equal(t, "set1,set2", start.SetList)
	assert.Equal(t, "bin1,bin2", start.BinList)
	assert.Equal(t, backupPath, start.Path)
	assert.Equal(t, filterExp, start.FilterExp)
	assert.True(t, start.NoIndexes)
	assert.False(t, start.NoUDFs)
	assert.True(t, start.NoConfig)
	assert.True(t, start.Async)
	assert.Equal(t, policy, start.Policy)
	assert.Equal(t, recordsPerSecond, start.RecordsPerSecond)
	assert.Equal(t, parallelReaders, start.ParallelReaders)
	assert.Equal(t, parallelUploadThreads, start.ParallelUploadThreads)

	list := backup.ToModelServerBackupList()
	require.NotNil(t, list)
	assert.Equal(t, path, list.Path)

	validate := backup.ToModelServerBackupValidate()
	require.NotNil(t, validate)
	assert.Equal(t, jobID, validate.JobID)
	assert.Equal(t, backupPath, validate.Path)
	assert.Equal(t, sampleSize, validate.SampleSize)
	assert.True(t, validate.ParseSegments)
	assert.Equal(t, issuesFile, validate.IssuesFile)

	progress := backup.ToModelServerBackupProgress()
	require.NotNil(t, progress)
	assert.Equal(t, jobID, progress.JobID)
	assert.Equal(t, backupPath, progress.Path)
	assert.True(t, progress.Watch)

	abort := backup.ToModelServerBackupAbort()
	require.NotNil(t, abort)
	assert.Equal(t, jobID, abort.JobID)
	assert.True(t, abort.Async)
}

func TestServerBackupToModelsNil(t *testing.T) {
	t.Parallel()

	var backup *ServerBackup

	assert.Nil(t, backup.ToModelServerBackup())
	assert.Nil(t, backup.ToModelServerBackupList())
	assert.Nil(t, backup.ToModelServerBackupValidate())
	assert.Nil(t, backup.ToModelServerBackupProgress())
	assert.Nil(t, backup.ToModelServerBackupAbort())
}

func TestDefaultSnapshotS3(t *testing.T) {
	t.Parallel()

	s3 := defaultSnapshotS3()

	assert.Equal(t, models.DefaultS3BucketName, derefString(s3.BucketName))
	assert.Equal(t, models.DefaultS3Region, derefString(s3.Region))
	assert.Equal(t, models.DefaultS3Profile, derefString(s3.Profile))
	assert.Equal(t, models.DefaultS3Endpoint, derefString(s3.EndpointOverride))
	assert.Equal(t, models.DefaultS3AccessKeyID, derefString(s3.AccessKeyID))
	assert.Equal(t, models.DefaultS3SecretAccessKey, derefString(s3.SecretAccessKey))
	assert.Equal(t, models.DefaultS3RetryMaxAttempts, derefInt(s3.RetryMaxAttempts))
	assert.Equal(t, models.DefaultS3RetryMaxBackoff, derefInt(s3.RetryMaxBackoff))
	assert.Equal(t, models.DefaultCloudMaxConnsPerHost, derefInt(s3.MaxConnsPerHost))
	assert.Equal(t, models.DefaultCloudRequestTimeout, derefInt(s3.RequestTimeout))
	assert.Equal(t, models.DefaultSnapshotS3Throughput, derefInt(s3.Throughput))
}

func TestSnapshotS3ToModelSnapshotS3(t *testing.T) {
	t.Parallel()

	bucket := "my-bucket"
	region := "eu-central-1"
	profile := "default"
	endpoint := "http://127.0.0.1:9000"
	accessKey := "access"
	secretKey := "secret"
	retryMaxAttempts := 3
	retryMaxBackoff := 1000
	maxConnsPerHost := 16
	requestTimeout := 5000
	throughput := 10

	s3 := &SnapshotS3{
		BucketName:       &bucket,
		Region:           &region,
		Profile:          &profile,
		EndpointOverride: &endpoint,
		AccessKeyID:      &accessKey,
		SecretAccessKey:  &secretKey,
		RetryMaxAttempts: &retryMaxAttempts,
		RetryMaxBackoff:  &retryMaxBackoff,
		MaxConnsPerHost:  &maxConnsPerHost,
		RequestTimeout:   &requestTimeout,
		Throughput:       &throughput,
	}

	want := &models.SnapshotS3{
		BucketName:       bucket,
		Region:           region,
		Profile:          profile,
		Endpoint:         endpoint,
		AccessKeyID:      accessKey,
		SecretAccessKey:  secretKey,
		RetryMaxAttempts: retryMaxAttempts,
		RetryMaxBackoff:  retryMaxBackoff,
		MaxConnsPerHost:  maxConnsPerHost,
		RequestTimeout:   requestTimeout,
		Throughput:       throughput,
	}

	assert.Equal(t, want, s3.ToModelSnapshotS3())

	var nilS3 *SnapshotS3
	assert.Nil(t, nilS3.ToModelSnapshotS3())
}
