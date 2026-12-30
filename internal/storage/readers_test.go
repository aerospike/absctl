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

package storage

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/aerospike/absctl/internal/config"
	"github.com/aerospike/absctl/internal/models"
	"github.com/aerospike/absctl/internal/testutil"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testS3Bucket    = "aerospike-backup"
	testFileNameASB = "0_test_1.asb"
	testStdinType   = "stdin"
)

func TestNewLocalReader(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	dir := t.TempDir()

	params := &config.ServiceConfigCommon{
		AwsS3:      &models.AwsS3{},
		GcpStorage: &models.GcpStorage{},
		AzureBlob:  &models.AzureBlob{},
	}

	err := createTmpFileLocal(dir, testFileNameASB)
	require.NoError(t, err)

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewReader(
		ctx,
		params,
		dir, "", "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testLocalType, reader.GetType())

	reader, err = NewReader(
		ctx,
		params,
		"", dir+testFileNameASB, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testLocalType, reader.GetType())

	reader, err = NewReader(
		ctx,
		params,
		"", "", "", "", 0,
		false,
		logger,
	)
	require.Error(t, err)
	assert.Nil(t, reader)
}

func createTmpFileLocal(dir, fileName string) error {
	filePath := filepath.Join(dir, fileName)

	f, err := os.Create(filePath)
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}

	_ = f.Close()

	return nil
}

func TestNewS3Reader(t *testing.T) {
	t.Parallel()
	testutil.RequireIntegration(t, testutil.ServiceS3)

	dir := t.TempDir()
	dir = strings.TrimPrefix(dir, "/")

	params := &config.ServiceConfigCommon{
		AwsS3: &models.AwsS3{
			BucketName:          testS3Bucket,
			Region:              testS3Region,
			Profile:             testS3Profile,
			Endpoint:            testS3Endpoint,
			AccessTier:          "Standard",
			RestorePollDuration: 10000,
		},
		GcpStorage: &models.GcpStorage{},
		AzureBlob:  &models.AzureBlob{},
	}

	ctx := t.Context()
	client, err := NewS3Client(ctx, params.AwsS3)
	require.NoError(t, err)
	err = createTmpFileS3(ctx, client, dir, testFileNameASB)
	require.NoError(t, err)

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewReader(
		ctx,
		params,
		dir, "", "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testS3Type, reader.GetType())

	params = &config.ServiceConfigCommon{
		AwsS3: &models.AwsS3{
			BucketName: testS3Bucket,
			Region:     testS3Region,
			Profile:    testS3Profile,
			Endpoint:   testS3Endpoint,
		},
		GcpStorage: &models.GcpStorage{},
		AzureBlob:  &models.AzureBlob{},
	}

	reader, err = NewReader(
		ctx,
		params,
		"", dir+testFileName, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testS3Type, reader.GetType())

	// With object storage, the standard stream placeholder names an object.
	reader, err = NewReader(
		ctx,
		params,
		"", config.StdPlaceholder, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.Equal(t, testS3Type, reader.GetType())
}

func createTmpFileS3(ctx context.Context, client *s3.Client, dir, fileName string) error {
	fileName = filepath.Join(dir, fileName)
	if _, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(testS3Bucket),
		Key:    aws.String(fileName),
		Body:   bytes.NewReader([]byte("test")),
	}); err != nil {
		return err
	}

	return nil
}

func TestNewGcpReader(t *testing.T) {
	t.Parallel()
	testutil.RequireIntegration(t, testutil.ServiceGCP)

	err := createGcpBucket()
	require.NoError(t, err)

	dir := t.TempDir()
	dir = strings.TrimPrefix(dir, "/")

	params := &config.ServiceConfigCommon{
		GcpStorage: &models.GcpStorage{
			BucketName: testBucket,
			Endpoint:   testGcpEndpoint,
		},
		AwsS3:     &models.AwsS3{},
		AzureBlob: &models.AzureBlob{},
	}

	ctx := t.Context()
	client, _, err := newGcpClient(ctx, params.GcpStorage)
	require.NoError(t, err)
	err = createTmpFileGcp(ctx, client, dir, testFileNameASB)
	require.NoError(t, err)

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewReader(
		ctx,
		params,
		dir, "", "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testGcpType, reader.GetType())

	params = &config.ServiceConfigCommon{
		GcpStorage: &models.GcpStorage{
			BucketName: testBucket,
			Endpoint:   testGcpEndpoint,
		},
		AwsS3:     &models.AwsS3{},
		AzureBlob: &models.AzureBlob{},
	}

	reader, err = NewReader(
		ctx,
		params,
		"", dir+testFileName, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testGcpType, reader.GetType())

	// With object storage, the standard stream placeholder names an object.
	reader, err = NewReader(
		ctx,
		params,
		"", config.StdPlaceholder, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.Equal(t, testGcpType, reader.GetType())
}

func createTmpFileGcp(ctx context.Context, client *storage.Client, dir, fileName string) error {
	fileName = filepath.Join(dir, fileName)

	sw := client.Bucket(testBucket).Object(fileName).NewWriter(ctx)
	if _, err := sw.Write([]byte("test")); err != nil {
		return err
	}

	if err := sw.Close(); err != nil {
		return err
	}

	return nil
}

func TestNewAzureReader(t *testing.T) {
	t.Parallel()
	testutil.RequireIntegration(t, testutil.ServiceAzure)

	err := createAzureContainer()
	require.NoError(t, err)

	dir := t.TempDir()
	dir = strings.TrimPrefix(dir, "/")

	params := &config.ServiceConfigCommon{
		AzureBlob: &models.AzureBlob{
			AccountName:         testAzureAccountName,
			AccountKey:          testAzureAccountKey,
			Endpoint:            testAzureEndpoint,
			ContainerName:       testBucket,
			AccessTier:          "Cold",
			RestorePollDuration: 10000,
		},
		AwsS3:      &models.AwsS3{},
		GcpStorage: &models.GcpStorage{},
	}

	ctx := t.Context()
	client, _, err := newAzureClient(params.AzureBlob)
	require.NoError(t, err)
	err = createTmpFileAzure(ctx, client, dir, testFileNameASB)
	require.NoError(t, err)

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewReader(
		ctx,
		params,
		dir, "", "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testAzureType, reader.GetType())

	params = &config.ServiceConfigCommon{
		AzureBlob: &models.AzureBlob{
			AccountName:   testAzureAccountName,
			AccountKey:    testAzureAccountKey,
			Endpoint:      testAzureEndpoint,
			ContainerName: testBucket,
		},
		AwsS3:      &models.AwsS3{},
		GcpStorage: &models.GcpStorage{},
	}

	reader, err = NewReader(
		ctx,
		params,
		"", dir+testFileName, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testAzureType, reader.GetType())

	// With object storage, the standard stream placeholder names an object.
	reader, err = NewReader(
		ctx,
		params,
		"", config.StdPlaceholder, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.Equal(t, testAzureType, reader.GetType())
}

func createTmpFileAzure(ctx context.Context, client *azblob.Client, dir, fileName string) error {
	fileName = filepath.Join(dir, fileName)
	if _, err := client.UploadStream(ctx, testBucket, fileName, strings.NewReader("test"), nil); err != nil {
		return err
	}

	return nil
}

func TestPrepareDirectoryList(t *testing.T) {
	const (
		testParent      = "parent"
		testParentSlash = "parent/"
		testDir1        = "dir1"
		testDir2        = "dir2"
		testDir3        = "dir3"
		testSeparator   = ","
		testDirs12      = testDir1 + testSeparator + testDir2
		testDirs123     = testDirs12 + testSeparator + testDir3
		testAbsParent   = "/absolute/path"
	)

	tests := []struct {
		name      string
		parentDir string
		dirList   string
		expected  []string
	}{
		{
			name:      "Empty input",
			parentDir: "",
			dirList:   "",
			expected:  nil,
		},
		{
			name:      "Single directory without parentDir",
			parentDir: "",
			dirList:   testDir1,
			expected:  []string{testDir1},
		},
		{
			name:      "Multiple directories without parentDir",
			parentDir: "",
			dirList:   testDirs123,
			expected:  []string{testDir1, testDir2, testDir3},
		},
		{
			name:      "Single directory with parentDir",
			parentDir: testParent,
			dirList:   testDir1,
			expected:  []string{path.Join(testParent, testDir1)},
		},
		{
			name:      "Multiple directories with parentDir",
			parentDir: testParent,
			dirList:   testDirs123,
			expected: []string{
				path.Join(testParent, testDir1),
				path.Join(testParent, testDir2),
				path.Join(testParent, testDir3),
			},
		},
		{
			// White space around the directories is trimmed.
			name:      "Whitespace in dirList",
			parentDir: testParent,
			dirList:   " dir1 , dir2 ,dir3 ",
			expected: []string{
				path.Join(testParent, testDir1),
				path.Join(testParent, testDir2),
				path.Join(testParent, testDir3),
			},
		},
		{
			name:      "ParentDir is empty but dirList has valid directories",
			parentDir: "",
			dirList:   testDirs12,
			expected:  []string{testDir1, testDir2},
		},
		{
			name:      "ParentDir has trailing slash",
			parentDir: testParentSlash,
			dirList:   testDirs12,
			expected: []string{
				path.Join(testParentSlash, testDir1),
				path.Join(testParentSlash, testDir2),
			},
		},
		{
			name:      "ParentDir with absolute path",
			parentDir: testAbsParent,
			dirList:   testDirs12,
			expected: []string{
				path.Join(testAbsParent, testDir1),
				path.Join(testAbsParent, testDir2),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := prepareDirectoryList(tt.parentDir, tt.dirList)
			assert.Equal(t, tt.expected, actual)
		})
	}
}

func writeFile(t *testing.T, dir, name string) {
	t.Helper()
	require.NoError(t, createTmpFileLocal(dir, name))
}

func newLocalRestoreCfg(restore *models.Restore) *config.RestoreServiceConfig {
	return &config.RestoreServiceConfig{
		Restore:    restore,
		AwsS3:      &models.AwsS3{},
		GcpStorage: &models.GcpStorage{},
		AzureBlob:  &models.AzureBlob{},
	}
}

func TestNewRestoreReader_Directory(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeFile(t, dir, testFileNameASB)

	cfg := newLocalRestoreCfg(&models.Restore{
		Directory: dir,
		Namespace: "test",
	})
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewRestoreReader(t.Context(), cfg, logger)
	require.NoError(t, err)
	require.NotNil(t, reader)
	assert.Equal(t, testLocalType, reader.GetType())
}

func TestNewRestoreReader_EmptyDir(t *testing.T) {
	t.Parallel()

	cfg := newLocalRestoreCfg(&models.Restore{
		Directory: t.TempDir(),
		Namespace: "test",
	})
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewRestoreReader(t.Context(), cfg, logger)
	require.Error(t, err)
	assert.Nil(t, reader)
}

func newStateBackupCfg(b *models.Backup) *config.BackupServiceConfig {
	return &config.BackupServiceConfig{
		Backup:     b,
		AwsS3:      &models.AwsS3{},
		GcpStorage: &models.GcpStorage{},
		AzureBlob:  &models.AzureBlob{},
	}
}

func TestNewStateReader_NilBackup(t *testing.T) {
	t.Parallel()

	cfg := newStateBackupCfg(nil)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewStateReader(t.Context(), cfg, logger)
	require.NoError(t, err)
	assert.Nil(t, reader)
}

func TestNewStateReader_NoStateAndNoContinue(t *testing.T) {
	t.Parallel()

	cfg := newStateBackupCfg(&models.Backup{
		Directory: t.TempDir(),
	})
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewStateReader(t.Context(), cfg, logger)
	require.NoError(t, err)
	assert.Nil(t, reader)
}

func TestNewStateReader_StateFileDstSetReturnsNil(t *testing.T) {
	t.Parallel()

	// When StateFileDst is set, NewStateReader should short-circuit to nil
	// because the state is being written, not read.
	cfg := newStateBackupCfg(&models.Backup{
		StateFileDst: "state",
		Directory:    t.TempDir(),
	})
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewStateReader(t.Context(), cfg, logger)
	require.NoError(t, err)
	assert.Nil(t, reader)
}

func TestNewStateReader_ContinueValidDir(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeFile(t, dir, "0_test_1.asb")

	cfg := newStateBackupCfg(&models.Backup{
		Continue:  "state.asb",
		Directory: dir,
	})
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewStateReader(t.Context(), cfg, logger)
	require.NoError(t, err)
	require.NotNil(t, reader)
	assert.Equal(t, testLocalType, reader.GetType())
}

func TestNewStateReader_ContinueEmptyDir(t *testing.T) {
	t.Parallel()

	cfg := newStateBackupCfg(&models.Backup{
		Continue:  "state.asb",
		Directory: t.TempDir(),
	})
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewStateReader(t.Context(), cfg, logger)
	require.Error(t, err)
	assert.Nil(t, reader)
}

func TestNewStdReader(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	params := &config.ServiceConfigCommon{
		AwsS3:      &models.AwsS3{},
		GcpStorage: &models.GcpStorage{},
		AzureBlob:  &models.AzureBlob{},
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reader, err := NewReader(
		ctx,
		params,
		"", config.StdPlaceholder, "", "", 0,
		false,
		logger,
	)
	require.NoError(t, err)
	assert.NotNil(t, reader)
	assert.Equal(t, testStdinType, reader.GetType())
}
