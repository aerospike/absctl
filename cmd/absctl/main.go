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
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/aerospike/absctl/internal/cli"
	"github.com/aerospike/absctl/internal/models"
)

// Exit codes of the process. A process terminated by a signal exits with
// exitSignalBase plus the number of the signal, as a shell reports it.
const (
	exitOK         = 0
	exitFailure    = 1
	exitIncomplete = 3
	exitSignalBase = 128
)

var (
	appVersion = cli.VersionDev
	commitHash = cli.VersionDev
	buildTime  = ""
)

func main() {
	rootCmd, c := cli.NewCmd(appVersion, commitHash, buildTime)
	rootCmd.SilenceErrors = true

	os.Exit(runMain(rootCmd.ExecuteContext, c.Logger))
}

// runMain runs the command execute until it returns or a signal stops it, logs a result
// other than a success with logger, and returns the exit code of the process. Unless a
// first signal already restored their default handling, the signals stay caught until the
// result is logged, so a signal sent once the command has returned cannot terminate the
// process before then.
func runMain(execute func(context.Context) error, logger *slog.Logger) int {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopSignals, releaseSignals := watchSignals(cancel)
	defer releaseSignals()

	code, err := run(ctx, execute, stopSignals)

	switch code {
	case exitOK:
	case exitIncomplete:
		logger.Warn("command incomplete", slog.Any("error", err))
	default:
		logger.Error("failed to execute", slog.Any("error", err))
	}

	return code
}

// run executes the command and returns the exit code of the process along with the
// result of the command. The signal returned by stopSignals sets the exit code only if it
// stopped the command, that is, if ctx was canceled by the time the command returned. A
// signal that arrives once the command has returned does not change the exit code of its
// result.
func run(
	ctx context.Context,
	execute func(context.Context) error,
	stopSignals func() os.Signal,
) (int, error) {
	err := execute(ctx)
	stopped := ctx.Err() != nil
	sig := stopSignals()

	if !stopped {
		sig = nil
	}

	return exitCode(err, sig), err
}

// watchSignals cancels the command with cancel on the first interrupt or termination
// signal and restores the default handling of the signals at once, so a second signal
// terminates a command that is slow to stop. A second signal sent before the handling is
// restored is lost. A process started with SIGINT ignored, such as a background job,
// keeps ignoring it, so only SIGTERM terminates it then.
//
// stop ends the watch and returns the signal the watch acted on, or nil. Unless a first
// signal already restored their default handling, the signals that arrive after stop are
// caught and dropped until release restores it. Each of the two must be called once, stop
// first.
func watchSignals(cancel context.CancelFunc) (stop func() os.Signal, release func()) {
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)

	var (
		quit = make(chan struct{})
		done = make(chan struct{})
		// received is written before done is closed and read only after that.
		received os.Signal
	)

	go func() {
		defer close(done)

		select {
		case sig := <-sigs:
			received = onSignal(sig, quit, func() { signal.Stop(sigs) }, cancel)
		case <-quit:
		}
	}()

	stop = func() os.Signal {
		close(quit)
		<-done

		return received
	}

	release = func() {
		signal.Stop(sigs)
	}

	return stop, release
}

// onSignal acts on sig, received while the command may still run, and returns it, or nil
// when quit is closed: the command has returned, so the signal has nothing to stop.
// Otherwise it restores the default handling of the signals with restore and stops the
// command with cancel.
func onSignal(sig os.Signal, quit <-chan struct{}, restore, cancel func()) os.Signal {
	select {
	case <-quit:
		return nil
	default:
	}

	restore()
	// Only the local command is stopped here. A server-side job keeps running, and saying
	// otherwise makes an interrupted "progress" look like an aborted backup.
	log.Printf("stopping absctl: %v\n", sig)
	cancel()

	return sig
}

// exitCode returns the exit code of the process for the result of the command, err, and
// the signal that stopped it, sig.
func exitCode(err error, sig os.Signal) int {
	if err == nil {
		return exitOK
	}

	if s, ok := sig.(syscall.Signal); ok {
		return exitSignalBase + int(s)
	}

	if models.IsIncomplete(err) {
		return exitIncomplete
	}

	return exitFailure
}
