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

// testCmdWrapFmt is how a command wraps the error of the service it runs.
const testCmdWrapFmt = "failed to start backup: %w"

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
		{name: "wrapped", give: fmt.Errorf(testCmdWrapFmt, missingRecords), want: true},
		{name: "joined with a nil error", give: errors.Join(nil, missingRecords), want: true},
		{name: "joined with each other", give: errors.Join(missingRecords, ErrIncomplete), want: true},
		{name: "joined with another failure", give: errors.Join(missingRecords, io.ErrClosedPipe)},
		{
			name: "join wrapped by the command",
			give: fmt.Errorf(testCmdWrapFmt, errors.Join(nil, missingRecords)),
			want: true,
		},
		{
			name: "join with another failure wrapped by the command",
			give: fmt.Errorf(testCmdWrapFmt, errors.Join(missingRecords, io.ErrClosedPipe)),
		},
		{name: "wrapped with another failure", give: fmt.Errorf("%w; %w", missingRecords, io.ErrClosedPipe)},
		{name: "nil children only", give: multiError{nil}},
		{name: "nil child next to the sentinel", give: multiError{nil, missingRecords}, want: true},
		{name: "own Is method", give: incompleteError{cause: io.ErrUnexpectedEOF}, want: true},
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

// multiError is a multi-error that, unlike errors.Join, keeps nil children.
type multiError []error

func (m multiError) Error() string   { return "multi-error" }
func (m multiError) Unwrap() []error { return m }

// incompleteError matches ErrIncomplete through its Is method while it wraps another cause.
type incompleteError struct {
	cause error
}

func (e incompleteError) Error() string        { return "incomplete: " + e.cause.Error() }
func (e incompleteError) Unwrap() error        { return e.cause }
func (e incompleteError) Is(target error) bool { return target == ErrIncomplete }
