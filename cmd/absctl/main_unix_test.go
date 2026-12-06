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

	// helperGraceful stands for a command that stops once its context is done, and
	// helperSlowStop for one that takes longer to stop than the test waits.
	helperGraceful = "graceful"
	helperSlowStop = "slow-stop"

	// lineReady and lineStopping are printed by the helper process once it watches the
	// signals, and once the first signal stopped its command.
	lineReady    = "ready"
	lineStopping = "stopping"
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
	}{
		{name: "interrupt stops gracefully", giveSig: syscall.SIGINT, giveMode: helperGraceful},
		{name: "termination stops gracefully", giveSig: syscall.SIGTERM, giveMode: helperGraceful},
		{name: "second interrupt terminates", giveSig: syscall.SIGINT, giveMode: helperSlowStop},
		{name: "second termination terminates", giveSig: syscall.SIGTERM, giveMode: helperSlowStop},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A process started with a signal ignored keeps ignoring it once its
			// handling is restored, so the second signal would never terminate it.
			if signal.Ignored(tt.giveSig) {
				t.Skipf("%v is ignored by the test process, as in a background job", tt.giveSig)
			}

			status := runSignaled(t, tt.giveMode, tt.giveSig)

			if tt.giveMode == helperGraceful {
				assert.False(t, status.Signaled(), "the process must exit on its own")
				assert.Equal(t, exitSignalBase+int(tt.giveSig), status.ExitStatus())

				return
			}

			assert.True(t, status.Signaled(), "the process must be terminated by the signal")
			assert.Equal(t, tt.giveSig, status.Signal())
		})
	}
}

// runSignaled starts the helper process in mode, sends it sig once it is ready, and again
// once it is stopping in helperSlowStop mode, and returns the status it ended with.
func runSignaled(t *testing.T, mode string, sig syscall.Signal) syscall.WaitStatus {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSignal$")
	cmd.Env = append(os.Environ(), envSignalHelper+"="+mode)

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

	err = cmd.Wait()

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

// runSignalHelper runs a command the way main does and exits with the code main would. In
// helperSlowStop mode, the command keeps running after the first signal for longer than
// the test waits.
func runSignalHelper(mode string) {
	ctx, cancel := context.WithCancel(context.Background())
	stopSignals := watchSignals(cancel)

	fmt.Println(lineReady)

	execute := func(ctx context.Context) error {
		<-ctx.Done()

		if mode == helperSlowStop {
			fmt.Println(lineStopping)
			time.Sleep(time.Minute)
		}

		return ctx.Err()
	}

	code, _ := run(ctx, execute, stopSignals)

	os.Exit(code)
}
