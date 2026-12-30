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
	"bufio"
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testIssuesFileName = "issues.jsonl"
	// testIssueLine stands for one line the validator writes. The file does not
	// look into what it is given.
	testIssueLine = "issue line\n"
	// testStaleContent is what a previous run left in a file.
	testStaleContent = "stale content of a previous run\n"
	// testIssuesBackupID is the backup the default issues file is named after.
	testIssuesBackupID = "261025T115018-olzx"
	// testIssuesDefaultName is the default issues file of testIssuesBackupID at
	// testIssuesTime.
	testIssuesDefaultName = "261025T115018-olzx-validation-20261201T153045Z.jsonl"
	// testTempDirEnv is where os.TempDir looks first.
	testTempDirEnv = "TMPDIR"
	// testIssuesFileMode is the mode the issues file must have, whatever the code
	// under test declares.
	testIssuesFileMode = os.FileMode(testIssuesFileModeBits)
	// testIssuesFileModeBits is testIssuesFileMode as the bits a syscall takes.
	testIssuesFileModeBits = 0o600
	// testLooseFileMode is the mode of a file another tool left readable by all.
	testLooseFileMode = 0o644
	// testReadOnlyDirMode is a directory nothing can be created in.
	testReadOnlyDirMode = 0o500
	// testSkipRoot is why the permission tests do not run as root.
	testSkipRoot = "root writes to read-only files and directories"
	// testMovedToTemp is the warning of a default file moved to the temporary
	// directory.
	testMovedToTemp = "issues file created in the temporary directory"
	// testWriteFailed is the error of a write to the issues file that failed.
	testWriteFailed = "failed to write issues file"
	// testDirNotWritable is the error of a directory the file cannot be created in.
	testDirNotWritable = "failed to write to issues file directory"
)

// testIssuesTime is the start of the run the default issues file is named after.
var testIssuesTime = time.Date(2026, 12, 1, 15, 30, 45, 0, time.UTC)

// newTestIssuesLogger returns a logger writing into the returned buffer.
func newTestIssuesLogger() (*slog.Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}

	return slog.New(slog.NewTextHandler(buf, nil)), buf
}

// dirEntries lists the names in dir.
func dirEntries(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}

	return names
}

func TestDefaultIssuesFilePath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		giveTime time.Time
	}{
		{name: "utc time", giveTime: testIssuesTime},
		{
			// The name carries UTC whatever the zone of the clock.
			name:     "local time is converted to utc",
			giveTime: testIssuesTime.In(time.FixedZone("EET", 2*60*60)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, testIssuesDefaultName, defaultIssuesFilePath(testIssuesBackupID, tt.giveTime))
		})
	}
}

// writeIssues writes testIssueLine twice and closes the file.
func writeIssues(t *testing.T, f *issuesFile) {
	t.Helper()

	for range 2 {
		n, err := f.Write([]byte(testIssueLine))
		require.NoError(t, err)
		assert.Equal(t, len(testIssueLine), n)
	}

	require.NoError(t, f.Close())
	assert.NotEmpty(t, f.WrittenPath())
	assert.False(t, f.WriteFailed())
}

func TestIssuesFileNotWritten(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		giveExisting bool
	}{
		{name: "no file is created"},
		{name: "an existing file is left alone", giveExisting: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			path := filepath.Join(dir, testIssuesFileName)

			if tt.giveExisting {
				require.NoError(t, os.WriteFile(path, []byte(testStaleContent), testLooseFileMode))
			}

			logger, _ := newTestIssuesLogger()

			f, err := newValidationIssuesFile(logger, path, testIssuesBackupID, testIssuesTime)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			assert.Empty(t, f.WrittenPath())

			// The write check leaves nothing behind.
			if !tt.giveExisting {
				assert.Empty(t, dirEntries(t, dir))
				return
			}

			assert.Equal(t, []string{testIssuesFileName}, dirEntries(t, dir))

			content, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, testStaleContent, string(content))
		})
	}
}

func TestIssuesFileNamed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		giveExisting bool
	}{
		{name: "file is created on first write"},
		{
			// The mode of the file is narrowed whoever created it.
			name:         "an existing file is overwritten",
			giveExisting: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), testIssuesFileName)

			if tt.giveExisting {
				require.NoError(t, os.WriteFile(path, []byte(testStaleContent), testLooseFileMode))
			}

			logger, _ := newTestIssuesLogger()

			f, err := newValidationIssuesFile(logger, path, testIssuesBackupID, testIssuesTime)
			require.NoError(t, err)

			writeIssues(t, f)
			assert.Equal(t, path, f.WrittenPath())

			content, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, testIssueLine+testIssueLine, string(content))

			info, err := os.Stat(path)
			require.NoError(t, err)
			assert.Equal(t, testIssuesFileMode, info.Mode().Perm())
		})
	}
}

// TestIssuesFileNamedNotRegular checks that a device the user named is refused up
// front: the issues file is a regular file.
func TestIssuesFileNamedNotRegular(t *testing.T) {
	t.Parallel()

	logger, _ := newTestIssuesLogger()

	_, err := newValidationIssuesFile(logger, os.DevNull, testIssuesBackupID, testIssuesTime)
	require.ErrorIs(t, err, errNotRegularFile)
}

// errTestDiskFull stands for a write the file system refuses.
var errTestDiskFull = errors.New("no space left on device")

// failingWriter refuses every write.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errTestDiskFull
}

// writeIssue writes one issue, which sits in the buffer until the file is closed.
func writeIssue(t *testing.T, f *issuesFile) {
	t.Helper()

	_, err := f.Write([]byte(testIssueLine))
	require.NoError(t, err)
}

// breakFile closes the file under the issues written to it, so that they never
// reach it.
func breakFile(t *testing.T, f *issuesFile) {
	t.Helper()

	writeIssue(t, f)
	require.NoError(t, f.file.Close())
}

// failWrite makes a write fail the way a full disk does, leaving the file itself
// sound, so that it closes cleanly.
func failWrite(t *testing.T, f *issuesFile) {
	t.Helper()

	writeIssue(t, f)

	f.buf = bufio.NewWriterSize(failingWriter{}, 1)

	_, err := f.Write([]byte(testIssueLine))
	require.ErrorIs(t, err, errTestDiskFull)
}

// newTestNamedIssuesFile returns an issues file the user named in a directory of
// its own.
func newTestNamedIssuesFile(t *testing.T, logger *slog.Logger) *issuesFile {
	t.Helper()

	f, err := newValidationIssuesFile(logger, filepath.Join(t.TempDir(), testIssuesFileName),
		testIssuesBackupID, testIssuesTime)
	require.NoError(t, err)

	return f
}

func TestCloseIssues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// give writes to the file, or breaks it.
		give     func(t *testing.T, f *issuesFile)
		wantPath bool
		wantErr  string
	}{
		{name: "nothing written", give: func(*testing.T, *issuesFile) {}},
		{name: "issues written", give: writeIssue, wantPath: true},
		{
			// The issues sit in the buffer until the file is closed, so a file that
			// fails then holds none of them, and is not named.
			name:    "flush fails",
			give:    breakFile,
			wantErr: testWriteFailed,
		},
		{
			// The failed write was returned to the validator already, so it is not
			// returned again, and the file that misses issues is not named.
			name: "write fails",
			give: failWrite,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, _ := newTestIssuesLogger()
			f := newTestNamedIssuesFile(t, logger)

			tt.give(t, f)

			path, err := closeIssues(f)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Equal(t, 1, strings.Count(err.Error(), tt.wantErr))
			} else {
				require.NoError(t, err)
			}

			if tt.wantPath {
				assert.Equal(t, f.path, path)
			} else {
				assert.Empty(t, path)
			}
		})
	}
}

// TestIssuesFileDefault is not parallel: the default file is created in the
// current directory, which t.Chdir changes for the whole process.
func TestIssuesFileDefault(t *testing.T) {
	tests := []struct {
		name     string
		giveTake bool
	}{
		{name: "default name"},
		{
			// A run started within the same second never overwrites another, and
			// gets a name nobody can take ahead of it.
			name:     "taken name gets a random suffix",
			giveTake: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)

			if tt.giveTake {
				require.NoError(t, os.WriteFile(testIssuesDefaultName, []byte(testStaleContent), testLooseFileMode))
			}

			logger, logs := newTestIssuesLogger()

			f, err := newValidationIssuesFile(logger, "", testIssuesBackupID, testIssuesTime)
			require.NoError(t, err)

			writeIssues(t, f)

			// The path is absolute, so the report names the file wherever it is read.
			assert.True(t, filepath.IsAbs(f.WrittenPath()))
			assert.NotContains(t, logs.String(), testMovedToTemp)

			name := filepath.Base(f.WrittenPath())
			assertIssuesFileName(t, name, tt.giveTake)

			content, err := os.ReadFile(name)
			require.NoError(t, err)
			assert.Equal(t, testIssueLine+testIssueLine, string(content))

			info, err := os.Stat(name)
			require.NoError(t, err)
			assert.Equal(t, testIssuesFileMode, info.Mode().Perm())

			if tt.giveTake {
				content, err := os.ReadFile(testIssuesDefaultName)
				require.NoError(t, err)
				assert.Equal(t, testStaleContent, string(content), "a taken file must not be overwritten")
			}
		})
	}
}

// assertIssuesFileName checks the name of a default issues file: the default name,
// or, when it was taken, the default name with a suffix.
func assertIssuesFileName(t *testing.T, name string, taken bool) {
	t.Helper()

	if !taken {
		assert.Equal(t, testIssuesDefaultName, name)

		return
	}

	assert.NotEqual(t, testIssuesDefaultName, name)
	assert.True(t, strings.HasPrefix(name, strings.TrimSuffix(testIssuesDefaultName, issuesFileExt)+"-"))
	assert.True(t, strings.HasSuffix(name, issuesFileExt))
}

// TestIssuesFileDefaultReadOnlyCwd is not parallel: it changes the current
// directory and TMPDIR for the whole process.
func TestIssuesFileDefaultReadOnlyCwd(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip(testSkipRoot)
	}

	t.Run("falls back to the temporary directory", func(t *testing.T) {
		tempDir := t.TempDir()

		t.Chdir(readOnlyDir(t))
		t.Setenv(testTempDirEnv, tempDir)

		logger, logs := newTestIssuesLogger()

		f, err := newValidationIssuesFile(logger, "", testIssuesBackupID, testIssuesTime)
		require.NoError(t, err)

		// Nothing is told of a file that is not created yet.
		assert.NotContains(t, logs.String(), testMovedToTemp)

		writeIssues(t, f)
		assert.Contains(t, logs.String(), testMovedToTemp)

		assert.Equal(t, []string{testIssuesDefaultName}, dirEntries(t, tempDir))
		assert.Equal(t, filepath.Join(tempDir, testIssuesDefaultName), f.WrittenPath())

		info, err := os.Stat(f.WrittenPath())
		require.NoError(t, err)
		assert.Equal(t, testIssuesFileMode, info.Mode().Perm())
	})

	t.Run("a run without issues says nothing", func(t *testing.T) {
		tempDir := t.TempDir()

		t.Chdir(readOnlyDir(t))
		t.Setenv(testTempDirEnv, tempDir)

		logger, logs := newTestIssuesLogger()

		f, err := newValidationIssuesFile(logger, "", testIssuesBackupID, testIssuesTime)
		require.NoError(t, err)
		require.NoError(t, f.Close())

		assert.Empty(t, logs.String())
		assert.Empty(t, dirEntries(t, tempDir))
	})

	t.Run("fails when no directory can be written to", func(t *testing.T) {
		tempDir := readOnlyDir(t)

		t.Chdir(readOnlyDir(t))
		t.Setenv(testTempDirEnv, tempDir)

		logger, _ := newTestIssuesLogger()

		_, err := newValidationIssuesFile(logger, "", testIssuesBackupID, testIssuesTime)
		require.ErrorContains(t, err, testDirNotWritable)
		assert.Empty(t, dirEntries(t, tempDir))

		// Both refusals are told: the current directory's and the temporary one's.
		assert.Equal(t, 2, strings.Count(err.Error(), testDirNotWritable))
		assert.Contains(t, err.Error(), tempDir)
	})
}

// readOnlyDir returns a directory nothing can be created in.
func readOnlyDir(t *testing.T) string {
	t.Helper()

	dir := filepath.Join(t.TempDir(), "read-only")
	require.NoError(t, os.Mkdir(dir, testReadOnlyDirMode))

	return dir
}

// TestIssuesFileRelativeNamed is not parallel: it changes the current directory
// with t.Chdir.
func TestIssuesFileRelativeNamed(t *testing.T) {
	t.Chdir(t.TempDir())

	logger, _ := newTestIssuesLogger()

	f, err := newValidationIssuesFile(logger, testIssuesFileName, testIssuesBackupID, testIssuesTime)
	require.NoError(t, err)

	writeIssues(t, f)

	assert.True(t, filepath.IsAbs(f.WrittenPath()))
	assert.Equal(t, testIssuesFileName, filepath.Base(f.WrittenPath()))
}

func TestIssuesFileNamedNotWritable(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip(testSkipRoot)
	}

	tests := []struct {
		name string
		// give returns the issues file to use inside dir.
		give        func(t *testing.T, dir string) string
		wantErr     string
		wantEntries []string
	}{
		{
			name: "directory does not exist",
			give: func(_ *testing.T, dir string) string {
				return filepath.Join(dir, "missing-dir", testIssuesFileName)
			},
			wantErr: testDirNotWritable,
		},
		{
			name: "issues file is a directory",
			give: func(_ *testing.T, dir string) string {
				return dir
			},
			wantErr: errNotRegularFile.Error(),
		},
		{
			name: "issues file is read only",
			give: func(t *testing.T, dir string) string {
				t.Helper()

				path := filepath.Join(dir, testIssuesFileName)
				require.NoError(t, os.WriteFile(path, []byte(testStaleContent), 0o400))

				return path
			},
			wantErr:     "failed to open issues file",
			wantEntries: []string{testIssuesFileName},
		},
		{
			name: "directory is read only",
			give: func(t *testing.T, dir string) string {
				t.Helper()

				require.NoError(t, os.Chmod(dir, testReadOnlyDirMode))
				t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

				return filepath.Join(dir, testIssuesFileName)
			},
			wantErr: testDirNotWritable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			logger, _ := newTestIssuesLogger()

			_, err := newValidationIssuesFile(logger, tt.give(t, dir), testIssuesBackupID, testIssuesTime)
			require.ErrorContains(t, err, tt.wantErr)

			// A failed check leaves nothing behind.
			if tt.wantEntries == nil {
				tt.wantEntries = []string{}
			}

			assert.Equal(t, tt.wantEntries, dirEntries(t, dir))
		})
	}
}
