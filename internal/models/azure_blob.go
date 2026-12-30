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
	"fmt"
	"log/slog"
)

var _ slog.LogValuer = (*AzureBlob)(nil)

// AzureBlob represents the configuration for Azure Blob storage integration.
type AzureBlob struct {
	// Account name + key auth
	AccountName string
	AccountKey  string
	// Azure Active directory
	TenantID     string
	ClientID     string
	ClientSecret string // #nosec G117

	Endpoint      string
	ContainerName string

	AccessTier          string
	RestorePollDuration int64

	RetryMaxAttempts int
	RetryDelay       int
	RetryMaxDelay    int

	BlockSize         int
	UploadConcurrency int

	StorageCommon
}

// Validate internal validation for struct params.
func (a *AzureBlob) Validate(isBackup bool) error {
	if a.ContainerName == "" {
		return fmt.Errorf("container name is required")
	}

	if a.Endpoint == "" {
		return fmt.Errorf("endpoint is required")
	}

	if a.RetryMaxAttempts < 0 {
		return fmt.Errorf("retry maximum attempts must be non-negative")
	}

	if a.RetryDelay < 0 {
		return fmt.Errorf("retry delay must be non-negative")
	}

	if a.RetryMaxDelay < 0 {
		return fmt.Errorf("retry max delay must be non-negative")
	}

	switch isBackup {
	case true:
		if a.BlockSize < 1 {
			return fmt.Errorf("block size can't be less than 1")
		}

		if a.UploadConcurrency < 1 {
			return fmt.Errorf("upload concurrency can't be less than 1")
		}
	case false:
		if a.RestorePollDuration < 1 {
			return fmt.Errorf("restore poll duration can't be less than 1")
		}
	}

	if err := a.StorageCommon.Validate(isBackup); err != nil {
		return err
	}

	return nil
}

func (a *AzureBlob) IsConfigured() bool {
	if a == nil {
		return false
	}

	return a.ContainerName != "" || a.AccountName != "" || a.AccountKey != "" ||
		a.Endpoint != "" || a.TenantID != "" || a.ClientID != "" ||
		a.ClientSecret != ""
}

// LogValue implements slog.LogValuer, so the configuration can be logged as a whole:
// the account key and the client secret are redacted, and the endpoint loses its user
// information, query (where a SAS token is carried) and fragment (see RedactEndpoint).
// Log the configuration by pointer: a value does not have this method, so slog would
// log it field by field, secrets included.
func (a *AzureBlob) LogValue() slog.Value {
	if a == nil {
		return slog.Value{}
	}

	return a.logGroup(
		slog.String("account-name", a.AccountName),
		slog.String("account-key", redactSecret(a.AccountKey)),
		slog.String("tenant-id", a.TenantID),
		slog.String("client-id", a.ClientID),
		slog.String("client-secret", redactSecret(a.ClientSecret)),
		slog.String("endpoint", RedactEndpoint(a.Endpoint)),
		slog.String("container-name", a.ContainerName),
		slog.String("access-tier", a.AccessTier),
		slog.Int64("restore-poll-duration", a.RestorePollDuration),
		slog.Int("retry-max-attempts", a.RetryMaxAttempts),
		slog.Int("retry-delay", a.RetryDelay),
		slog.Int("retry-max-delay", a.RetryMaxDelay),
		slog.Int("block-size", a.BlockSize),
		slog.Int("upload-concurrency", a.UploadConcurrency),
	)
}
