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

import "fmt"

// Common parameters are used by both backup and restore operations.
type Common struct {
	Directory        string
	Namespace        string
	SetList          string
	BinList          string
	Parallel         int
	NoRecords        bool
	NoIndexes        bool
	NoUDFs           bool
	RecordsPerSecond int
	TotalTimeout     int64
	SocketTimeout    int64
	InfoTimeout      int64

	InfoMaxRetries                uint
	InfoRetriesMultiplier         float64
	InfoRetryIntervalMilliseconds int64

	// Bandwidth is mapped to config.Bandwidth
	// Is set in MiB then converted to bytes.
	Bandwidth int64
	// Buffer size for stdin/stdout operations.
	StdBufferSize int
}

func (c *Common) Validate() error {
	if c == nil {
		return nil
	}

	if c.Namespace == "" {
		return fmt.Errorf("namespace is required")
	}

	if c.TotalTimeout < 0 {
		return fmt.Errorf("total-timeout must be non-negative")
	}

	if c.SocketTimeout < 0 {
		return fmt.Errorf("socket-timeout must be non-negative")
	}

	if c.Parallel < 0 {
		return fmt.Errorf("parallel must be non-negative")
	}

	if c.StdBufferSize < 0 {
		return fmt.Errorf("std buffer size must be non-negative")
	}

	return nil
}

// validateLists checks the set and bin lists: neither may hold an empty element.
func (c *Common) validateLists() error {
	if _, err := ParseList("set-list", c.SetList); err != nil {
		return err
	}

	if _, err := ParseList("bin-list", c.BinList); err != nil {
		return err
	}

	return nil
}
