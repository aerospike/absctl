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

package models

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsIncomplete(t *testing.T) {
	t.Parallel()

	// missingRecords is how a command reports a run that completed with missing records.
	missingRecords := fmt.Errorf("%w: backup-id 1, records-read-failed 5", ErrIncomplete)

	tests := []struct {
		name string
		give error
		want bool
	}{
		{name: "nil"},
		{name: "sentinel", give: ErrIncomplete, want: true},
		{name: "wrapped", give: fmt.Errorf("failed to start backup: %w", missingRecords), want: true},
		{name: "joined with a nil error", give: errors.Join(nil, missingRecords), want: true},
		{name: "joined with each other", give: errors.Join(missingRecords, ErrIncomplete), want: true},
		{name: "joined with another failure", give: errors.Join(missingRecords, io.ErrClosedPipe)},
		{name: "another failure", give: io.ErrUnexpectedEOF},
		//nolint:errorlint // The sentinel is formatted without wrapping on purpose.
		{name: "not wrapped", give: fmt.Errorf("lost: %v", ErrIncomplete)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, IsIncomplete(tt.give))
		})
	}
}
