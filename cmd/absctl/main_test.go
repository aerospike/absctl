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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/aerospike/absctl/internal/models"
	"github.com/stretchr/testify/assert"
)

// errMissingRecords is how a command reports a run that completed with missing records.
var errMissingRecords = fmt.Errorf("%w: backup-id 1, records-read-failed 5", models.ErrIncomplete)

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
			giveErr: fmt.Errorf("failed to start backup: %w", errMissingRecords),
			want:    exitIncomplete,
		},
		{
			name:    "missing records joined with another failure",
			giveErr: errors.Join(errMissingRecords, io.ErrClosedPipe),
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
		// giveStopped makes the signal stop the command before it returns.
		giveStopped bool
		want        int
	}{
		{name: "failure stopped by the signal", giveErr: context.Canceled, giveStopped: true, want: 130},
		{name: "failure before the signal", giveErr: io.ErrUnexpectedEOF, want: exitFailure},
		{name: "missing records before the signal", giveErr: errMissingRecords, want: exitIncomplete},
		{name: "success before the signal", want: exitOK},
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

			stopSignals := func() os.Signal { return syscall.SIGINT }

			code, err := run(ctx, execute, stopSignals)

			assert.Equal(t, tt.want, code)
			// The result of the command is returned as it is, nil included.
			assert.Equal(t, tt.giveErr, err)
		})
	}
}

// TestWatchSignals_NoSignal makes sure a watch that ends without a signal reports none and
// leaves the command running.
func TestWatchSignals_NoSignal(t *testing.T) {
	t.Parallel()

	var canceled atomic.Bool

	stopSignals := watchSignals(func() { canceled.Store(true) })

	assert.Nil(t, stopSignals())
	assert.False(t, canceled.Load())
}
