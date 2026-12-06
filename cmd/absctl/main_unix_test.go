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

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// envSignalHelper makes the test binary run as the process the signals are sent to.
	// Its value is the helper mode: helperGraceful or helperSlowStop.
	envSignalHelper = "ABSCTL_TEST_SIGNAL_HELPER"

	// helperGraceful stands for a command that stops once its context is done,
	// helperSlowStop for one that takes longer to stop than the test waits,
	// helperLateSignal for one that fails at once and is sent SIGTERM while its result
	// is logged, and helperReleasedSignal for one that fails at once and is sent SIGTERM
	// once runMain has returned.
	helperGraceful       = "graceful"
	helperSlowStop       = "slow-stop"
	helperLateSignal     = "late-signal"
	helperReleasedSignal = "released-signal"

	// signalDeliveryWait is how long the helper process waits for a signal it sent itself
	// to be delivered.
	signalDeliveryWait = 500 * time.Millisecond

	// lineReady and lineStopping are printed by the helper process once it watches the
	// signals, and once the first signal stopped its command.
	lineReady    = "ready"
	lineStopping = "stopping"

	// helperRun selects the test the helper process runs, and helperTimeout bounds how
	// long a test waits for the helper process to end.
	helperRun     = "-test.run=^TestSignal$"
	helperTimeout = 15 * time.Second

	// helperRaceOptions make the helper process exit with a code of its own at the first
	// data race the race detector finds, rather than with the code of a signal that
	// hides the race report.
	helperRaceOptions = "GORACE=halt_on_error=1"

	// msgExitOnOwn and msgTerminated explain an exit status that does not match the case.
	msgExitOnOwn  = "the process must exit on its own"
	msgTerminated = "the process must be terminated by the signal"
)

// TestSignal makes sure the first interrupt or termination signal stops the command
// gracefully, with the exit code of the signal, and a second one terminates a command
// that is slow to stop at once.
func TestSignal(t *testing.T) {
	t.Parallel()

	if mode := os.Getenv(envSignalHelper); mode != "" {
		runSignalHelper(mode)

		return
	}

	tests := []struct {
		name     string
		giveSig  syscall.Signal
		giveMode string
		// wantStopped tells that the process stops the command on its own and exits with
		// the code of the signal, rather than being terminated by it.
		wantStopped bool
	}{
		{name: "interrupt stops gracefully", giveSig: syscall.SIGINT, giveMode: helperGraceful, wantStopped: true},
		{name: "termination stops gracefully", giveSig: syscall.SIGTERM, giveMode: helperGraceful, wantStopped: true},
		{name: "second interrupt terminates", giveSig: syscall.SIGINT, giveMode: helperSlowStop},
		{name: "second termination terminates", giveSig: syscall.SIGTERM, giveMode: helperSlowStop},
		// Only interrupt and termination signals are watched: any other keeps its
		// default handling.
		{name: "hang-up terminates", giveSig: syscall.SIGHUP, giveMode: helperGraceful},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A process started with a signal ignored keeps ignoring it under its default
			// handling, so the signal would never terminate it. A watched signal is
			// caught all the same, so the graceful stop is still tested.
			if !tt.wantStopped && signal.Ignored(tt.giveSig) {
				t.Skipf("%v is ignored by the test process, as in a background job", tt.giveSig)
			}

			status := runSignaled(t, tt.giveMode, tt.giveSig)

			if tt.wantStopped {
				assert.False(t, status.Signaled(), msgExitOnOwn)
				assert.Equal(t, exitSignalBase+int(tt.giveSig), status.ExitStatus())

				return
			}

			assert.True(t, status.Signaled(), msgTerminated)
			assert.Equal(t, tt.giveSig, status.Signal())
		})
	}
}

// TestSignalAfterReturn makes sure a signal sent once the command has returned, while its
// result is logged, neither terminates the process nor replaces the exit code of the result.
// The same signal sent once runMain has returned terminates the process: that control
// shows the helper process waits long enough for the signal to be delivered, so the first
// case cannot pass only because the signal came too late.
func TestSignalAfterReturn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		giveMode     string
		wantSignaled bool
	}{
		{name: "signal while the result is logged", giveMode: helperLateSignal},
		{name: "signal once runMain returned", giveMode: helperReleasedSignal, wantSignaled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), helperTimeout)
			defer cancel()

			status := waitStatus(t, helperCommand(ctx, tt.giveMode).Run())

			if tt.wantSignaled {
				assert.True(t, status.Signaled(), msgTerminated)
				assert.Equal(t, syscall.SIGTERM, status.Signal())

				return
			}

			assert.False(t, status.Signaled(), msgExitOnOwn)
			assert.Equal(t, exitFailure, status.ExitStatus())
		})
	}
}

// signalingHandler sends SIGTERM to its own process on every record it handles, and waits
// signalDeliveryWait for the signal to be delivered before the record is written.
type signalingHandler struct {
	slog.Handler
}

//nolint:gocritic // slog.Handler takes the record by value.
func (h signalingHandler) Handle(ctx context.Context, r slog.Record) error {
	if err := signalSelf(); err != nil {
		return err
	}

	return h.Handler.Handle(ctx, r)
}

// signalSelf sends SIGTERM to the process and waits signalDeliveryWait for it to be
// delivered.
func signalSelf() error {
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		return err
	}

	time.Sleep(signalDeliveryWait)

	return nil
}

// runSignaled starts the helper process in mode, sends it sig once it is ready, and again
// once it is stopping in helperSlowStop mode, and returns the status it ended with.
func runSignaled(t *testing.T, mode string, sig syscall.Signal) syscall.WaitStatus {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), helperTimeout)
	defer cancel()

	cmd := helperCommand(ctx, mode)

	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())

	lines := bufio.NewScanner(stdout)

	requireLine(t, lines, lineReady)
	require.NoError(t, cmd.Process.Signal(sig))

	if mode == helperSlowStop {
		requireLine(t, lines, lineStopping)
		require.NoError(t, cmd.Process.Signal(sig))
	}

	return waitStatus(t, cmd.Wait())
}

// helperCommand returns the command that runs the test binary as the helper process in
// mode, ended when ctx is done.
func helperCommand(ctx context.Context, mode string) *exec.Cmd {
	//nolint:gosec // G204: the test binary runs itself as the helper process.
	cmd := exec.CommandContext(ctx, os.Args[0], helperRun)
	cmd.Env = append(os.Environ(), envSignalHelper+"="+mode, helperRaceOptions)

	return cmd
}

// waitStatus returns the status the helper process ended with, given the error waiting
// for it returned. Every helper process ends with a non-zero status or a signal.
func waitStatus(t *testing.T, err error) syscall.WaitStatus {
	t.Helper()

	var exitErr *exec.ExitError

	require.ErrorAs(t, err, &exitErr)

	status, ok := exitErr.Sys().(syscall.WaitStatus)
	require.True(t, ok)

	return status
}

// requireLine reads the next line of the helper process and requires it to be want.
func requireLine(t *testing.T, lines *bufio.Scanner, want string) {
	t.Helper()

	require.True(t, lines.Scan(), "the helper process ended before printing %q", want)
	require.Equal(t, want, lines.Text())
}

// runSignalHelper runs a command through runMain, as main does, and exits with its code.
// In helperSlowStop mode, the command keeps running after the first signal for longer
// than the test waits. In helperLateSignal mode, the command fails at once and the
// process is sent SIGTERM while the failure is logged, and in helperReleasedSignal mode
// once runMain has returned.
func runSignalHelper(mode string) {
	failed := func(context.Context) error { return io.ErrUnexpectedEOF }

	switch mode {
	case helperLateSignal:
		logger := slog.New(signalingHandler{Handler: slog.NewTextHandler(os.Stderr, nil)})

		os.Exit(runMain(failed, logger))
	case helperReleasedSignal:
		code := runMain(failed, slog.New(slog.NewTextHandler(os.Stderr, nil)))

		// A failure to send the signal leaves the process to exit on its own, which the
		// test reports.
		_ = signalSelf()

		os.Exit(code)
	}

	execute := func(ctx context.Context) error {
		// The signals are watched by the time the command runs.
		fmt.Println(lineReady)

		<-ctx.Done()

		if mode == helperSlowStop {
			fmt.Println(lineStopping)
			time.Sleep(time.Minute)
		}

		return ctx.Err()
	}

	os.Exit(runMain(execute, slog.New(slog.NewTextHandler(os.Stderr, nil))))
}
