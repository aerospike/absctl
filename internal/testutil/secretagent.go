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

package testutil

import (
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/aerospike/tools-common-go/secretagent/secretagenttest"
	"github.com/stretchr/testify/require"
)

// Values served by the Secret Agent of NewSecretAgentFixture, and what they parse to.
const (
	// SecretMarker is part of every fixture value that must never reach an error
	// message or a log.
	SecretMarker = "hunter2-marker"
	// SecretPEM is PEM content.
	SecretPEM = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
	// SecretSource is a password source, and SecretSourcePassword the password it
	// holds. Neither of them is a part of SecretMarker, nor the other way around, so
	// that a test can tell which of the three an error quotes.
	//
	//nolint:gosec // It is a fixture value, not a real credential.
	SecretSource = "b64:cGxhaW50ZXh0LW9mLXNvdXJjZQ=="
	//nolint:gosec // It is a fixture value, not a real credential.
	SecretSourcePassword = "plaintext-of-source"
	// SecretFileData is the content of the existing file of the fixture.
	SecretFileData = "content of a file"
	// SecretHost and SecretPort are served for typed connection settings.
	SecretHost = "10.0.0.1:3100"
	SecretPort = 4333
	// SecretEnvName is the name of an environment variable that is always set.
	SecretEnvName = "PATH"
	// SecretProtocols is served for the TLS protocols setting.
	SecretProtocols = "TLSv1.3"
)

// References to the values served by the Secret Agent of NewSecretAgentFixture.
//
//nolint:gosec // They are references to fixture values, not credentials.
const (
	// SecretRefPlain refers to SecretMarker.
	SecretRefPlain = "secrets:res:plain"
	// SecretRefSource refers to SecretSource.
	SecretRefSource = "secrets:res:source"
	// SecretRefSourceEmpty refers to a b64: password source with no payload.
	SecretRefSourceEmpty = "secrets:res:source-empty"
	// SecretRefSourceBad refers to a b64: password source whose payload is
	// SecretMarker followed by a character that is not Base64.
	SecretRefSourceBad = "secrets:res:source-bad"
	// SecretRefSourceMissing refers to a file: password source of a missing file
	// named after SecretMarker.
	SecretRefSourceMissing = "secrets:res:source-missing"
	// SecretRefSourceFile refers to a file: password source of the existing file.
	SecretRefSourceFile = "secrets:res:source-file"
	// SecretRefPEM refers to SecretPEM.
	SecretRefPEM = "secrets:res:pem"
	// SecretRefPEMMarked refers to SecretPEM followed by SecretMarker.
	SecretRefPEMMarked = "secrets:res:pem-marked"
	// SecretRefPath refers to the path of the existing file.
	SecretRefPath = "secrets:res:path"
	// SecretRefPathMissing refers to the path of a missing file named after
	// SecretMarker.
	SecretRefPathMissing = "secrets:res:path-missing"
	// SecretRefDir refers to the path of an existing directory.
	SecretRefDir = "secrets:res:dir"
	// SecretRefJSON refers to JSON content that holds SecretMarker.
	SecretRefJSON = "secrets:res:json"
	// SecretRefHost refers to SecretHost.
	SecretRefHost = "secrets:res:host"
	// SecretRefPort refers to SecretPort.
	SecretRefPort = "secrets:res:port"
	// SecretRefEnv refers to SecretEnvName.
	SecretRefEnv = "secrets:res:env"
	// SecretRefEnvUnset refers to the name of an unset environment variable that
	// holds SecretMarker.
	SecretRefEnvUnset = "secrets:res:env-unset"
	// SecretRefProtocols refers to SecretProtocols.
	SecretRefProtocols = "secrets:res:protocols"
	// SecretRefNested refers to a value that is a Secret Agent reference again, in
	// white space and with SecretMarker in the name of its secret.
	SecretRefNested = "secrets:res:nested"
	// SecretRefUnknown refers to a secret that the fixture does not serve.
	SecretRefUnknown = "secrets:res:unknown"
)

// SecretFixture describes the files that the Secret Agent of NewSecretAgentFixture
// refers to, and how to reach the agent.
type SecretFixture struct {
	// Host and Port are the address of the Secret Agent.
	Host string
	Port int
	// Dir is an existing directory.
	Dir string
	// ExistingFile holds SecretFileData.
	ExistingFile string
	// MissingFile does not exist, and its name holds SecretMarker.
	MissingFile string
}

// NewSecretAgentFixture starts a fake Secret Agent that serves one value of every
// form that a secret-capable setting may receive, so that the tests of every input
// path run against the same values. The values are reached through the SecretRef
// constants.
func NewSecretAgentFixture(t *testing.T) SecretFixture {
	t.Helper()

	dir := t.TempDir()
	fixture := SecretFixture{
		Dir:          dir,
		ExistingFile: filepath.Join(dir, "existing.pem"),
		MissingFile:  filepath.Join(dir, SecretMarker),
	}

	require.NoError(t, os.WriteFile(fixture.ExistingFile, []byte(SecretFileData), 0o600))

	fixture.Host, fixture.Port = NewSecretAgent(t, map[string]map[string]string{
		"res": {
			"plain":          SecretMarker,
			"source":         SecretSource,
			"source-empty":   "b64:",
			"source-bad":     "b64:" + SecretMarker + "!",
			"source-missing": "file:" + fixture.MissingFile,
			"source-file":    "file:" + fixture.ExistingFile,
			"pem":            SecretPEM,
			"pem-marked":     SecretPEM + SecretMarker,
			"path":           fixture.ExistingFile,
			"path-missing":   fixture.MissingFile,
			"dir":            dir,
			"json":           `{"private_key":"` + SecretMarker + `"}`,
			"host":           SecretHost,
			"port":           strconv.Itoa(SecretPort),
			"env":            SecretEnvName,
			"env-unset":      "ABSCTL_UNSET_" + SecretMarker,
			"protocols":      SecretProtocols,
			"nested":         " " + SecretRefPlain + "-" + SecretMarker + "\n",
		},
	})

	return fixture
}

// NewSecretAgent starts a fake plaintext Secret Agent on a free local TCP port that
// serves secrets, a map of resource to key to value. It returns the host and the
// port to configure the Secret Agent client with. The agent stops when the test ends.
func NewSecretAgent(t *testing.T, secrets map[string]map[string]string) (host string, port int) {
	t.Helper()

	agent := secretagenttest.NewServer(t, secrets)

	host, portText, err := net.SplitHostPort(agent.Addr())
	require.NoError(t, err)

	port, err = strconv.Atoi(portText)
	require.NoError(t, err)

	return host, port
}
