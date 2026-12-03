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
	"crypto/fips140"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// certifiedModuleVersion is the CMVP-certified Go Cryptographic Module version (CMVP #5247) that
// absctl must link. Keep in sync with GOFIPS140 in the Makefile and .goreleaser.yaml.
const certifiedModuleVersion = "v1.0.0"

// TestFIPSModuleVersion checks that the build links the certified Go Cryptographic Module and
// keeps FIPS 140-3 mode off by default. Run it through `make test-fips`, which builds with the
// Makefile's GOFIPS140. Plain `go test` runs have no GOFIPS140 and skip.
func TestFIPSModuleVersion(t *testing.T) {
	t.Parallel()

	pinned := os.Getenv("GOFIPS140")
	if pinned == "" {
		t.Skip("GOFIPS140 is not set; run `make test-fips`")
	}

	require.Equal(t, certifiedModuleVersion, pinned, "GOFIPS140 must pin the certified module version")
	assert.Equal(t, certifiedModuleVersion, fips140.Version())
	// The //go:debug directive in main.go keeps FIPS 140-3 mode off by default.
	assert.False(t, fips140.Enabled(), "FIPS 140-3 mode must be off by default")
}
