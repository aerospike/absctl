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

import "strings"

const (
	// schemeSeparator ends the scheme of a URL.
	schemeSeparator = "://"
	// redactedValue replaces a secret that is set, in logs.
	redactedValue = "[redacted]"
)

// redactSecret returns a secret in a form that can be logged: a set secret becomes
// redactedValue, an empty one stays empty, so a log still tells whether it was given.
func redactSecret(secret string) string {
	if secret == "" {
		return ""
	}

	return redactedValue
}

// RedactEndpoint returns a storage endpoint in a form that can be logged: without the
// user information, the query and the fragment, any of which can hold a credential
// such as an Azure SAS token. An endpoint that has none of them is returned
// unchanged. The result is for logs only and must never be passed to a storage
// client.
//
// The endpoint is cut as text rather than parsed, because a value that is not a
// valid URL, such as host:port, has to be handled too. The authority ends at the
// first '/', '?' or '#', as in a URL, so user information that holds one of them
// unencoded is not recognized and may be logged; it must be percent-encoded.
func RedactEndpoint(endpoint string) string {
	if i := strings.IndexAny(endpoint, "?#"); i >= 0 {
		endpoint = endpoint[:i]
	}

	scheme, rest := "", endpoint
	if i := strings.Index(endpoint, schemeSeparator); i >= 0 {
		scheme, rest = endpoint[:i+len(schemeSeparator)], endpoint[i+len(schemeSeparator):]
	}

	authority, path := rest, ""
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		authority, path = rest[:i], rest[i:]
	}

	if i := strings.LastIndexByte(authority, '@'); i >= 0 {
		authority = authority[i+1:]
	}

	return scheme + authority + path
}
