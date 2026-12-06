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
	// Initializing context with cancel for graceful shutdown.
	ctx, cancel := context.WithCancel(context.Background())
	stopSignals := watchSignals(cancel)

	// Return c to log errors properly.
	rootCmd, c := cli.NewCmd(appVersion, commitHash, buildTime)
	rootCmd.SilenceErrors = true

	code, err := run(ctx, rootCmd.ExecuteContext, stopSignals)

	cancel()

	switch code {
	case exitOK:
	case exitIncomplete:
		c.Logger.Warn("command completed with an incomplete result", slog.Any("error", err))
	default:
		c.Logger.Error("failed to execute", slog.Any("error", err))
	}

	os.Exit(code)
}

// run runs the command, execute, with ctx, ends the signal watch with stopSignals once
// the command returns, and returns the exit code of the process along with the result of
// the command.
//
// A signal counts only if it stopped the command, that is, if ctx is done by the time
// the command has returned. This is checked right after the return, so a signal that
// arrives in the few instructions between the two still counts.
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
// signal. The default handling of the signals is restored right after that, so a second
// signal terminates a command that is slow to stop at once. A second signal that arrives
// before the default handling is restored is lost, which leaves a window of a few
// instructions. A process started with SIGINT ignored, such as a background job, keeps
// ignoring it once the handling is restored, so only SIGTERM terminates it then.
//
// The returned function ends the watch and reports the signal received, or nil when
// there was none. It must be called once.
func watchSignals(cancel context.CancelFunc) func() os.Signal {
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
			// The default handling is restored before the command is stopped, so a
			// signal sent once the stop is under way terminates the process.
			signal.Stop(sigs)

			received = sig
			// Only the local command is stopped here. A server-side job keeps running, and
			// saying otherwise makes an interrupted "progress" look like an aborted backup.
			log.Printf("stopping absctl: %v\n", sig)
			cancel()
		case <-quit:
			signal.Stop(sigs)
		}
	}()

	return func() os.Signal {
		close(quit)
		<-done

		return received
	}
}

// exitCode maps the result of the command, err, and the signal that stopped it, sig, to
// the exit code of the process. A command that succeeded exits with exitOK. A command
// that failed after a signal exits with the code of the signal, one that completed with
// missing records and nothing else wrong with exitIncomplete, and any other failure with
// exitFailure.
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
