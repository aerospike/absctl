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

//go:build unix

package server

import (
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// testPipeName is a pipe in place of the issues file.
const testPipeName = "issues.fifo"

// TestIssuesFileNamedPipe checks that a pipe the user named is refused up front.
func TestIssuesFileNamedPipe(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), testPipeName)
	require.NoError(t, syscall.Mkfifo(path, testIssuesFileModeBits))

	logger, _ := newTestIssuesLogger()

	_, err := newValidationIssuesFile(logger, path, testIssuesBackupID, testIssuesTime)
	require.ErrorIs(t, err, errNotRegularFile)
}

// TestIssuesFileNamedPipeAfterCheck checks that a pipe put in place of the file
// after the check fails the first write, rather than hanging it on a pipe nobody
// reads, where cancellation cannot reach.
func TestIssuesFileNamedPipeAfterCheck(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), testPipeName)
	logger, _ := newTestIssuesLogger()

	f, err := newValidationIssuesFile(logger, path, testIssuesBackupID, testIssuesTime)
	require.NoError(t, err)
	require.NoError(t, syscall.Mkfifo(path, testIssuesFileModeBits))

	written := make(chan error, 1)

	go func() {
		_, err := f.Write([]byte(testIssueLine))
		written <- err
	}()

	select {
	case err := <-written:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the write hangs on a pipe nobody reads")
	}

	require.NoError(t, f.Close())
}
