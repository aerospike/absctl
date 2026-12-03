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
	"strings"

	"github.com/aerospike/backup-go"
	sa "github.com/aerospike/tools-common-go/secretagent"
)

// SecretAgent contains flags that will be mapped to SecretAgentConfig for backup and restore operations.
type SecretAgent struct {
	ConnectionType     string
	Address            string
	Port               int
	TimeoutMillisecond int

	CaFile   string
	TLSName  string
	CertFile string
	KeyFile  string

	IsBase64 bool
}

// Validate checks if SecretAgent params are valid.
func (s *SecretAgent) Validate() error {
	if s == nil {
		return nil
	}

	if s.ConnectionType == "" {
		return fmt.Errorf("missing connection type")
	}

	if !strings.EqualFold(s.ConnectionType, sa.ConnectionTypeTCP) &&
		!strings.EqualFold(s.ConnectionType, sa.ConnectionTypeUDS) {
		return fmt.Errorf("unsupported connection type: %s", s.ConnectionType)
	}

	return nil
}

// TLSSettingWithoutCA returns the TLS setting of a configured agent that is set
// without a CA file, or an empty string. The agent client uses TLS only when a CA
// file is set, so without one the setting would be dropped and the connection,
// which carries every secret, would run in plaintext. An agent without an address
// is not used, and one on a unix socket is local and takes no TLS, so neither is
// checked.
//
// The setting is returned as the name shared by the flag, without its "sa-"
// prefix, and the key of the secret-agent section of a configuration file
// ("cert-file", "key-file" or "tls-name"), so that each input path names it its
// own way. Check it before the agent is first contacted.
func (s *SecretAgent) TLSSettingWithoutCA() string {
	if s == nil || s.Address == "" || s.CaFile != "" ||
		strings.EqualFold(s.ConnectionType, sa.ConnectionTypeUDS) {
		return ""
	}

	switch {
	case s.CertFile != "":
		return "cert-file"
	case s.KeyFile != "":
		return "key-file"
	case s.TLSName != "":
		return "tls-name"
	default:
		return ""
	}
}

// Config returns SecretAgentConfig for backup and restore operations.
func (s *SecretAgent) Config() *backup.SecretAgentConfig {
	if s == nil {
		return nil
	}

	if s.Address == "" {
		return nil
	}

	c := &backup.SecretAgentConfig{}
	c.Address = &s.Address

	if s.ConnectionType != "" {
		ct := strings.ToLower(s.ConnectionType)
		c.ConnectionType = &ct
	}

	if s.Port != 0 {
		c.Port = &s.Port
	}

	if s.TimeoutMillisecond != 0 {
		c.TimeoutMillisecond = &s.TimeoutMillisecond
	}

	if s.CaFile != "" {
		c.CaFile = &s.CaFile
	}

	if s.TLSName != "" {
		c.TLSName = &s.TLSName
	}

	if s.CertFile != "" {
		c.CertFile = &s.CertFile
	}

	if s.KeyFile != "" {
		c.KeyFile = &s.KeyFile
	}

	if s.CertFile != "" {
		c.CertFile = &s.CertFile
	}

	if s.KeyFile != "" {
		c.KeyFile = &s.KeyFile
	}

	if s.IsBase64 {
		c.IsBase64 = &s.IsBase64
	}

	return c
}
