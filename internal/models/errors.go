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

	// ErrIncomplete is returned when an operation ran to the end but left records
	// behind. The process exits with a code of its own for it, so that automation can
	// tell a result that is missing records from a failure and from a full success.
	ErrIncomplete = errors.New("operation completed with missing records")

	// ErrArtifactsRemoved is returned by storage.NewBackupWriter for --remove-artifacts
	// once the target is cleaned: the caller is done and must not start a backup.
	ErrArtifactsRemoved = errors.New("backup artifacts removed")
)

// IsIncomplete reports whether every error in the tree of err ends in ErrIncomplete: an
// operation that completed with missing records and failed in no other way. An error
// joined with any other one does not qualify, and neither does nil.
func IsIncomplete(err error) bool {
	//nolint:errorlint // The tree is walked one level at a time, so err is not unwrapped.
	switch e := err.(type) {
	case nil:
		return false
	case interface{ Unwrap() []error }:
		errs := e.Unwrap()
		if len(errs) == 0 {
			return false
		}

		for _, child := range errs {
			if !IsIncomplete(child) {
				return false
			}
		}

		return true
	case interface{ Unwrap() error }:
		return IsIncomplete(e.Unwrap())
	default:
		// A leaf of the tree, which nothing wraps.
		return errors.Is(err, ErrIncomplete)
	}
}
