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

import "errors"

const (
	ErrNodeNotFoundText = "namespace not found on node"
)

var (
	ErrNodeNotFound = errors.New(ErrNodeNotFoundText)

	// ErrIncomplete reports an operation that completed, but whose result is missing
	// some records.
	ErrIncomplete = errors.New("operation completed with missing records")

	// ErrArtifactsRemoved reports that --remove-artifacts cleaned the backup target and no
	// backup is to run. It marks the end of the command, not a failure.
	ErrArtifactsRemoved = errors.New("backup artifacts removed")
)

// IsIncomplete reports whether every error in the tree of err ends in ErrIncomplete: an
// operation that completed with missing records and failed in no other way. An error
// that matches ErrIncomplete through its own Is method ends its branch of the tree. An
// error joined with any other one does not qualify, and neither does nil.
func IsIncomplete(err error) bool {
	if err == nil {
		return false
	}

	if x, ok := err.(interface{ Is(error) bool }); ok && x.Is(ErrIncomplete) {
		return true
	}

	//nolint:errorlint // The tree is walked one level at a time, so err is not unwrapped.
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		// A nil child adds no error to the tree, so it is skipped.
		var children int

		for _, child := range e.Unwrap() {
			if child == nil {
				continue
			}

			if !IsIncomplete(child) {
				return false
			}

			children++
		}

		return children > 0
	case interface{ Unwrap() error }:
		return IsIncomplete(e.Unwrap())
	default:
		// A leaf of the tree, which nothing wraps.
		return errors.Is(err, ErrIncomplete)
	}
}
