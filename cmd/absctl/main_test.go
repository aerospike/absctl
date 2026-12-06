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

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/aerospike/absctl/internal/models"
	"github.com/stretchr/testify/assert"
)

// errMissingRecords is how a command reports a run that completed with missing records.
var errMissingRecords = fmt.Errorf("%w: backup-id 1", models.ErrIncomplete)

// testCmdWrapFmt is how a command wraps the error of the service it runs.
const testCmdWrapFmt = "failed to start backup: %w"

func TestExitCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		giveErr error
		giveSig os.Signal
		want    int
	}{
		{name: "success", want: exitOK},
		{name: "success stopped by a signal", giveSig: syscall.SIGINT, want: exitOK},
		{name: "failure", giveErr: io.ErrUnexpectedEOF, want: exitFailure},
		{name: "missing records", giveErr: errMissingRecords, want: exitIncomplete},
		{
			name:    "missing records wrapped by the command",
			giveErr: fmt.Errorf(testCmdWrapFmt, errMissingRecords),
			want:    exitIncomplete,
		},
		{
			name:    "missing records joined with another failure",
			giveErr: errors.Join(errMissingRecords, io.ErrClosedPipe),
			want:    exitFailure,
		},
		{
			name:    "missing records and another failure wrapped by the command",
			giveErr: fmt.Errorf(testCmdWrapFmt, errors.Join(errMissingRecords, io.ErrClosedPipe)),
			want:    exitFailure,
		},
		{name: "interrupted", giveErr: io.ErrUnexpectedEOF, giveSig: syscall.SIGINT, want: 130},
		{name: "terminated", giveErr: io.ErrUnexpectedEOF, giveSig: syscall.SIGTERM, want: 143},
		{name: "missing records after a signal", giveErr: errMissingRecords, giveSig: syscall.SIGTERM, want: 143},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, exitCode(tt.giveErr, tt.giveSig))
		})
	}
}

// TestRun makes sure a signal counts only if it stopped the command: one that arrives
// once the command has returned does not change the exit code of its result.
func TestRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		giveErr error
		// giveStopped makes the signal stop the command before it returns, and
		// giveLateStop makes the watch act on it right after the command returned.
		giveStopped  bool
		giveLateStop bool
		want         int
	}{
		{name: "failure stopped by the signal", giveErr: context.Canceled, giveStopped: true, want: 130},
		{name: "failure before the signal", giveErr: io.ErrUnexpectedEOF, want: exitFailure},
		{name: "missing records before the signal", giveErr: errMissingRecords, want: exitIncomplete},
		{name: "success before the signal", want: exitOK},
		{name: "failure before a signal the watch acted on", giveErr: io.ErrUnexpectedEOF, giveLateStop: true, want: exitFailure},
		{name: "missing records before a signal the watch acted on", giveErr: errMissingRecords, giveLateStop: true, want: exitIncomplete},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			execute := func(context.Context) error {
				if tt.giveStopped {
					cancel()
				}

				return tt.giveErr
			}

			stopSignals := func() os.Signal {
				if tt.giveLateStop {
					cancel()
				}

				return syscall.SIGINT
			}

			code, err := run(ctx, execute, stopSignals)

			assert.Equal(t, tt.want, code)
			// The result of the command is returned as it is, nil included.
			assert.Equal(t, tt.giveErr, err)
		})
	}
}

// TestRunMain makes sure the result of the command is logged at the level its exit code
// calls for, and not at all on a success.
func TestRunMain(t *testing.T) {
	t.Parallel()

	const (
		msgIncomplete = "command incomplete"
		msgFailed     = "failed to execute"
	)

	tests := []struct {
		name    string
		giveErr error
		want    int
		// wantLog is the start of the line the result is logged with, empty for none, and
		// wantErrLog the error attribute of that line.
		wantLog    string
		wantErrLog string
	}{
		{name: "success", want: exitOK},
		{
			name:       "missing records",
			giveErr:    errMissingRecords,
			want:       exitIncomplete,
			wantLog:    "level=WARN msg=\"" + msgIncomplete,
			wantErrLog: `error="operation completed with missing records: backup-id 1"`,
		},
		{
			name:       "failure",
			giveErr:    io.ErrUnexpectedEOF,
			want:       exitFailure,
			wantLog:    "level=ERROR msg=\"" + msgFailed,
			wantErrLog: `error="unexpected EOF"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			logger := slog.New(slog.NewTextHandler(&logs, nil))
			execute := func(context.Context) error { return tt.giveErr }

			assert.Equal(t, tt.want, runMain(execute, logger))

			if tt.wantLog == "" {
				assert.Empty(t, logs.String())

				return
			}

			assert.Contains(t, logs.String(), tt.wantLog)
			assert.Contains(t, logs.String(), tt.wantErrLog)
		})
	}
}

// TestWatchSignals_NoSignal makes sure a watch that ends without a signal reports none and
// leaves the command running.
func TestWatchSignals_NoSignal(t *testing.T) {
	t.Parallel()

	var canceled atomic.Bool

	stopSignals, releaseSignals := watchSignals(func() { canceled.Store(true) })
	defer releaseSignals()

	assert.Nil(t, stopSignals())
	assert.False(t, canceled.Load())
}

// TestOnSignal makes sure a signal stops the command only while it runs: one received once
// the command has returned neither stops it nor counts.
func TestOnSignal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// giveReturned closes quit before the signal is acted on.
		giveReturned bool
		want         os.Signal
	}{
		{name: "command running", want: syscall.SIGTERM},
		{name: "command returned", giveReturned: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			quit := make(chan struct{})
			if tt.giveReturned {
				close(quit)
			}

			var restored, canceled bool

			got := onSignal(syscall.SIGTERM, quit, func() { restored = true }, func() { canceled = true })

			assert.Equal(t, tt.want, got)
			assert.Equal(t, !tt.giveReturned, restored, "default handling restored")
			assert.Equal(t, !tt.giveReturned, canceled, "command canceled")
		})
	}
}
