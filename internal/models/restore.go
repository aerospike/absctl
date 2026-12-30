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
	"time"

	"github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go"
	"github.com/aerospike/backup-go/models"
)

// Restore contains flags that will be mapped to restore config.
type Restore struct {
	Common

	InputFile          string
	DirectoryList      string
	ParentDirectory    string
	DisableBatchWrites bool
	BatchSize          int
	MaxAsyncBatches    int
	// For optimal performance, should be at least MaxAsyncBatches.
	// This is applicable only to batch writes.
	WarmUp            int
	ExtraTTL          int64
	IgnoreRecordError bool
	Uniq              bool
	Replace           bool
	NoGeneration      bool

	RetryBaseInterval int64
	RetryMultiplier   float64
	RetryMaxAttempts  uint

	ValidateOnly      bool
	ApplyMetadataLast bool
}

// IsDirectoryRestore reports whether the restore source is a single directory
// rather than an input file or a directory list.
func (r *Restore) IsDirectoryRestore() bool {
	return r.DirectoryList == "" && r.InputFile == ""
}

// Validate validates the restore configuration and returns an error if any validation fails.
func (r *Restore) Validate() error {
	if r == nil {
		return nil
	}

	// The lists are checked first, so that the checks below, which only ask whether a
	// list is set, see a list that is valid.
	if err := r.validateLists(); err != nil {
		return err
	}

	if r.InputFile == "" &&
		r.Directory == "" &&
		r.DirectoryList == "" {
		return errors.New("input file or directory required")
	}

	if r.Directory != "" && r.InputFile != "" {
		return errors.New("only one of directory and input-file may be configured at the same time")
	}

	if r.DirectoryList != "" && (r.Directory != "" || r.InputFile != "") {
		return errors.New("only one of directory, input-file and directory-list may be configured at the same time")
	}

	if r.ParentDirectory != "" && r.DirectoryList == "" {
		return errors.New("parent-directory requires directory-list to be set")
	}

	if r.WarmUp < 0 {
		return errors.New("warm-up must be non-negative")
	}

	if !r.ValidateOnly {
		// Validate common backup config only if restore is not in validate-only mode.
		if err := r.Common.Validate(); err != nil {
			return err
		}
	}

	if r.Uniq && r.Replace {
		return errors.New("replace and unique are mutually exclusive")
	}

	if !r.ValidateOnly {
		// Write retry settings are not used in validate-only mode.
		if r.RetryBaseInterval < 0 {
			return errors.New("retry-base-interval must be non-negative")
		}

		if r.RetryMultiplier < 1 {
			return errors.New("retry-multiplier must be greater than or equal to 1")
		}
	}

	return nil
}

// validateLists checks every list: none may hold an empty element, and the namespace
// is one namespace, or a source and a destination namespace. They are checked in the
// validate-only mode too, where the common settings are not.
func (r *Restore) validateLists() error {
	if err := r.Common.validateLists(); err != nil {
		return err
	}

	if _, err := ParseList("directory-list", r.DirectoryList); err != nil {
		return err
	}

	namespaces, err := ParseList("namespace", r.Namespace)
	if err != nil {
		return err
	}

	if len(namespaces) > 2 {
		return fmt.Errorf("namespace must be a namespace or a source and a destination namespace, got %d namespaces",
			len(namespaces))
	}

	return nil
}

// NamespaceConfig creates and returns a RestoreNamespaceConfig with source and destination namespaces
// derived from r.Namespace. If one namespace is provided,
// it sets both source and destination to the same value.
// Returns nil unless r.Namespace holds one or two namespaces.
func (r *Restore) NamespaceConfig() *backup.RestoreNamespaceConfig {
	nsArr := SplitList(r.Namespace)

	var source, destination string

	switch len(nsArr) {
	case 1:
		source, destination = nsArr[0], nsArr[0]
	case 2:
		source, destination = nsArr[0], nsArr[1]
	default:
		return nil
	}

	return &backup.RestoreNamespaceConfig{
		Source:      &source,
		Destination: &destination,
	}
}

// WritePolicy maps restore config to a write policy.
func (r *Restore) WritePolicy() *aerospike.WritePolicy {
	p := aerospike.NewWritePolicy(0, 0)

	p.SendKey = true
	p.TotalTimeout = time.Duration(r.TotalTimeout) * time.Millisecond
	p.SocketTimeout = time.Duration(r.SocketTimeout) * time.Millisecond
	p.RecordExistsAction = recordExistsAction(r.Replace, r.Uniq)
	p.GenerationPolicy = aerospike.EXPECT_GEN_GT

	if r.NoGeneration {
		p.GenerationPolicy = aerospike.NONE
	}

	return p
}

// InfoPolicy maps the restore configuration into an Aerospike InfoPolicy.
func (r *Restore) InfoPolicy() *aerospike.InfoPolicy {
	p := aerospike.NewInfoPolicy()
	p.Timeout = time.Duration(r.InfoTimeout) * time.Millisecond

	return p
}

// InfoRetryPolicy maps the info retry settings of the restore configuration
// to the retry policy of info commands.
func (r *Restore) InfoRetryPolicy() *models.RetryPolicy {
	return models.NewRetryPolicy(
		time.Duration(r.InfoRetryIntervalMilliseconds)*time.Millisecond,
		r.InfoRetriesMultiplier,
		r.InfoMaxRetries,
		nil,
	)
}

// WriteRetryPolicy maps the write retry settings of the restore configuration
// to the retry policy of record, secondary index and UDF writes.
func (r *Restore) WriteRetryPolicy() *models.RetryPolicy {
	return models.NewRetryPolicy(
		time.Duration(r.RetryBaseInterval)*time.Millisecond,
		r.RetryMultiplier,
		r.RetryMaxAttempts,
		nil,
	)
}

// Sets returns the set list as set names. Returns nil if empty.
func (r *Restore) Sets() []string {
	return SplitList(r.SetList)
}

// Bins returns the bin list as bin names. Returns nil if empty.
func (r *Restore) Bins() []string {
	return SplitList(r.BinList)
}

func recordExistsAction(replace, unique bool) aerospike.RecordExistsAction {
	switch {
	case replace:
		return aerospike.REPLACE
	case unique:
		return aerospike.CREATE_ONLY
	default:
		return aerospike.UPDATE
	}
}
