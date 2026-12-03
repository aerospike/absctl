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

// Release builds link the CMVP-certified Go Cryptographic Module (GOFIPS140 in the Makefile and
// .goreleaser.yaml), and GOFIPS140 alone would make FIPS 140-3 mode the default. Keep it off:
// FIPS mode is enabled only at startup on FIPS hosts, with GODEBUG=fips140=on, which overrides
// this default.
//go:debug fips140=off

package main

import (
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/aerospike/absctl/internal/cli"
)

var (
	appVersion = cli.VersionDev
	commitHash = cli.VersionDev
	buildTime  = ""
)

func main() {
	// Initializing context with cancel for graceful shutdown.
	ctx, cancel := context.WithCancel(context.Background())
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM, os.Kill)

	go func() {
		sig := <-sigChan
		// Only the local command is stopped here. A server-side job keeps running, and
		// saying otherwise makes an interrupted "progress" look like an aborted backup.
		log.Printf("stopping absctl: %v\n", sig)
		cancel()
	}()

	// Return c to log errors properly.
	rootCmd, c := cli.NewCmd(appVersion, commitHash, buildTime)
	rootCmd.SilenceErrors = true

	if err := rootCmd.ExecuteContext(ctx); err != nil {
		c.Logger.Error("failed to execute", slog.Any("error", err))
		os.Exit(1)
	}
}
