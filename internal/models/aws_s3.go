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

var _ slog.LogValuer = (*AwsS3)(nil)

// AwsS3 represents the configuration for AWS S3 storage integration.
type AwsS3 struct {
	BucketName      string
	Region          string
	Profile         string
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string

	StorageClass        string
	AccessTier          string
	RestorePollDuration int64

	RetryMaxAttempts int
	RetryMaxBackoff  int

	ChunkSize         int
	UploadConcurrency int

	StorageCommon
}

// Validate internal validation for struct params.
func (a *AwsS3) Validate(isBackup bool) error {
	if a.BucketName == "" {
		return fmt.Errorf("bucket name is required")
	}

	if a.RetryMaxAttempts < 0 {
		return fmt.Errorf("retry maximum attempts must be non-negative")
	}

	if a.RetryMaxBackoff < 0 {
		return fmt.Errorf("retry max backoff must be non-negative")
	}

	switch isBackup {
	case true:
		if a.ChunkSize < 5 {
			return fmt.Errorf("chunk size can't be less than 5")
		}

		if a.UploadConcurrency < 0 {
			return fmt.Errorf("upload concurrency can't be less than 0")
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

func (a *AwsS3) IsConfigured() bool {
	if a == nil {
		return false
	}

	return a.BucketName != "" || a.Region != "" || a.Profile != "" || a.Endpoint != ""
}

// LogValue implements slog.LogValuer, so the configuration can be logged as a whole:
// the secret access key is redacted and the endpoint loses its user information,
// query and fragment (see RedactEndpoint).
// The access key ID only names the key and is logged as is.
// Log the configuration by pointer: a value does not have this method, so slog would
// log it field by field, secrets included.
func (a *AwsS3) LogValue() slog.Value {
	if a == nil {
		return slog.Value{}
	}

	return a.logGroup(
		slog.String("bucket-name", a.BucketName),
		slog.String("region", a.Region),
		slog.String("profile", a.Profile),
		slog.String("endpoint", RedactEndpoint(a.Endpoint)),
		slog.String("access-key-id", a.AccessKeyID),
		slog.String("secret-access-key", redactSecret(a.SecretAccessKey)),
		slog.String("storage-class", a.StorageClass),
		slog.String("access-tier", a.AccessTier),
		slog.Int64("restore-poll-duration", a.RestorePollDuration),
		slog.Int("retry-max-attempts", a.RetryMaxAttempts),
		slog.Int("retry-max-backoff", a.RetryMaxBackoff),
		slog.Int("chunk-size", a.ChunkSize),
		slog.Int("upload-concurrency", a.UploadConcurrency),
	)
}
