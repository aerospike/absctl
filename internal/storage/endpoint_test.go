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

package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLogEndpoint(t *testing.T) {
	t.Parallel()

	const (
		azureEndpoint = "https://account.blob.core.windows.net"
		hostPort      = "127.0.0.1:9000"
		pathEndpoint  = "http://localhost:4443/storage/v1/"
		atSignPath    = pathEndpoint + "a@b"
		tokenQuery    = "?sig=token"
	)

	tests := []struct {
		name string
		give string
		want string
	}{
		{name: "empty", give: "", want: ""},
		{name: "plain URL", give: azureEndpoint, want: azureEndpoint},
		{name: "URL with path", give: pathEndpoint, want: pathEndpoint},
		{name: "host and port", give: hostPort, want: hostPort},
		{name: "path with at sign", give: atSignPath, want: atSignPath},
		{name: "query", give: azureEndpoint + "?sv=2024&sig=token", want: azureEndpoint},
		{name: "query after path", give: pathEndpoint + tokenQuery, want: pathEndpoint},
		{name: "fragment", give: azureEndpoint + "#token", want: azureEndpoint},
		//nolint:gosec // It is a made-up URL, not a real credential.
		{
			name: "user information",
			give: "https://user:token@account.example.com/path",
			want: "https://account.example.com/path",
		},
		{name: "user information without scheme", give: "user:token@" + hostPort, want: hostPort},
		{name: "host and port with query", give: hostPort + tokenQuery, want: hostPort},
		{name: "at sign in query only", give: azureEndpoint + "?sig=a@b", want: azureEndpoint},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, logEndpoint(tt.give))
		})
	}
}
