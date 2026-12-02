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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFIPSModuleVersion checks that a build with GOFIPS140 set to a module version links exactly
// that version of the Go Cryptographic Module. Run it through `make test-fips`, which passes the
// pinned version. Plain `go test` runs have no GOFIPS140 and skip.
func TestFIPSModuleVersion(t *testing.T) {
	t.Parallel()

	want := os.Getenv("GOFIPS140")
	if !strings.HasPrefix(want, "v") {
		t.Skip("GOFIPS140 is not set to a module version; run `make test-fips`")
	}

	assert.Equal(t, want, fips140.Version())
	// The //go:debug directive in main.go keeps FIPS 140-3 mode off by default.
	assert.False(t, fips140.Enabled(), "FIPS 140-3 mode must be off by default")
}
