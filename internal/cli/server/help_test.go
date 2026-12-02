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
	"io"
	"os"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureStdout returns what fn writes to the standard output, which the help of a
// subcommand is printed to.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()

	r, w, err := os.Pipe()
	require.NoError(t, err)

	stdout := os.Stdout
	os.Stdout = w

	// Closing both ends ends the reader below on every path, a failed test included.
	// A second close of the writer only returns an error.
	t.Cleanup(func() {
		os.Stdout = stdout

		_ = w.Close()
		_ = r.Close()
	})

	// The pipe is drained while fn writes, so that a help longer than the pipe buffer
	// does not block it.
	type result struct {
		out []byte
		err error
	}

	done := make(chan result, 1)

	go func() {
		out, err := io.ReadAll(r)
		done <- result{out: out, err: err}
	}()

	fn()

	os.Stdout = stdout

	require.NoError(t, w.Close())

	res := <-done
	require.NoError(t, res.err)

	return string(res.out)
}

// TestSubcommandHelpReportDuration pins down that the help of the subcommands that print
// the report a backup or restore ends with says how its duration is measured, and that
// the help of the others does not.
//
// The test is not parallel: it replaces the standard output of the process.
func TestSubcommandHelpReportDuration(t *testing.T) {
	// reportCommands are the subcommands that follow a job to its end and report it.
	reportCommands := map[string]bool{UseStart: true, UseProgress: true}

	groups := []struct {
		name  string
		group func() *cobra.Command
	}{
		{name: UseSnapshotBackup, group: func() *cobra.Command { return newBackupCmd(newTestRunCtx(), newBackupCtx()) }},
		{name: UseSnapshotRestore, group: func() *cobra.Command { return newRestoreCmd(newTestRunCtx(), newRestoreCtx()) }},
	}

	for _, g := range groups {
		subs := g.group().Commands()
		require.NotEmpty(t, subs, g.name)

		// seen are the report commands the group has, so that a renamed or dropped one
		// fails the test instead of skipping its checks.
		seen := make(map[string]bool, len(reportCommands))

		for _, sub := range subs {
			if reportCommands[sub.Name()] {
				seen[sub.Name()] = true
			}

			t.Run(g.name+" "+sub.Name(), func(t *testing.T) {
				help := captureStdout(t, func() {
					sub.HelpFunc()(sub, nil)
				})

				require.NotEmpty(t, help)

				if !reportCommands[sub.Name()] {
					assert.NotContains(t, help, textReportDuration)
					assert.NotContains(t, sub.Long, textReportDuration)

					return
				}

				// The note ends the help, after the flags, and the long description the
				// docs are generated from, once each.
				assert.Equal(t, 1, strings.Count(help, textReportDuration))
				assert.Equal(t, 1, strings.Count(sub.Long, textReportDuration))
				assert.True(t, strings.HasSuffix(strings.TrimRight(help, "\n"), textReportDuration),
					"the help must end with the note")
				assert.True(t, strings.HasSuffix(sub.Long, textReportDuration),
					"the long description must end with the note")
			})
		}

		assert.Equal(t, reportCommands, seen, g.name)
	}
}
