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

package dto

import (
	"testing"

	"github.com/aerospike/tools-common-go/client"
	"github.com/aerospike/tools-common-go/flags"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ipv4Host     = "10.0.0.1"
	ipv6Host     = "2001:db8::5"
	ipv6Loopback = "::1"
	ipv6Prefix   = "2001:db8::"
	ipv6Zone     = "fe80::1%eth0"
	ipv4Mapped   = "::ffff:10.0.0.1"
	hostname     = "aerospike.example.com"
	tlsName      = "tls-name"
	customPort   = 4000
	otherPort    = 5000
	blank        = "  "

	ipv4WithPort         = "10.0.0.1:4000"
	hostWithTLSName      = "aerospike.example.com:tls-name"
	hostWithTLSAndPort   = "aerospike.example.com:tls-name:4000"
	bracketedLoopback    = "[::1]"
	bracketedWithPort    = "[::1]:4000"
	bracketedWithTLSName = "[::1]:tls-name"
	hostWithComma        = "10.0.0.1,aerospike.example.com"
	hostWithColonTLSName = "aerospike.example.com:tls:name:4000"
	ipv4WithMaxPort      = "10.0.0.1:65535"
	tlsNameWithComma     = "tls-name,aerospike.example.com"
	hostWithoutAddress   = ":4000"
	hostWithTwoTLSNames  = "db1:a:b"
	textAfterBracket     = "[::1]x"
	zoneWithColon        = "fe80::1%eth0:4000"
	tlsNameWithSpace     = "tls name"
	tlsNameWildcard      = "*.example.com"
	nonASCIIHostname     = "бд.example.com"
	ipv6ZoneNonASCII     = "[fe80::1%é]"

	errNoSeeds        = "cluster.seeds must contain at least one seed"
	errNoHostFirst    = "cluster.seeds host at position 1 must not be empty"
	errNoHostSecond   = "cluster.seeds host at position 2 must not be empty"
	errHostComma      = `cluster.seeds host at position 1 must not contain ","`
	errBadTLSName     = `cluster.seeds tls-name at position 1 must not contain "," or ":"`
	errBadAddress     = "cluster.seeds host at position 1 is not a valid address"
	errPortRange      = "cluster.seeds port at position 1 must be between 0 and 65535"
	errHostHasPort    = "cluster.seeds host at position 1 already contains a port, so port must not be set"
	errHostHasTLSName = "cluster.seeds host at position 1 already contains a port or TLS name, " +
		"so tls-name must not be set"
)

// TestCluster_ToAerospikeConfig_Seeds checks that the seeds of the YAML config get the
// same defaults as the --host flag, that an IPv6 host is not split at its colons, that
// tls-name is ignored while TLS is disabled, and that a seed with an invalid or
// ambiguous host, tls-name or port is rejected.
func TestCluster_ToAerospikeConfig_Seeds(t *testing.T) {
	t.Parallel()

	defaultSeed := []*client.HostTLSPort{{Host: flags.DefaultIPv4, Port: flags.DefaultPort}}

	tests := []struct {
		name      string
		giveSeeds []*ClusterSeed
		giveTLS   bool
		want      []*client.HostTLSPort
		wantErr   string
	}{
		// Rejected seeds.
		{name: "empty seeds", giveSeeds: []*ClusterSeed{}, wantErr: errNoSeeds},
		{name: "null seed", giveSeeds: []*ClusterSeed{nil}, wantErr: errNoHostFirst},
		{name: "null seed after a valid one", giveSeeds: []*ClusterSeed{{Host: new(ipv4Host)}, nil}, wantErr: errNoHostSecond},
		{name: "seed without host", giveSeeds: []*ClusterSeed{{}}, wantErr: errNoHostFirst},
		{name: "empty host", giveSeeds: []*ClusterSeed{{Host: new("")}}, wantErr: errNoHostFirst},
		{name: "blank host", giveSeeds: []*ClusterSeed{{Host: new(blank)}}, wantErr: errNoHostFirst},
		{
			name:      "tls name and port without host",
			giveSeeds: []*ClusterSeed{{TLSName: new(tlsName), Port: new(customPort)}},
			giveTLS:   true,
			wantErr:   errNoHostFirst,
		},
		{
			name:      "empty host after a valid seed",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4Host)}, {Host: new("")}},
			wantErr:   errNoHostSecond,
		},
		{name: "comma in host", giveSeeds: []*ClusterSeed{{Host: new(hostWithComma)}}, wantErr: errHostComma},
		{
			name:      "comma in host is reported before an invalid address",
			giveSeeds: []*ClusterSeed{{Host: new(bracketedLoopback + ",db2")}},
			wantErr:   errHostComma,
		},
		{name: "address missing before port", giveSeeds: []*ClusterSeed{{Host: new(hostWithoutAddress)}}, wantErr: errBadAddress},
		{name: "empty brackets", giveSeeds: []*ClusterSeed{{Host: new("[]")}}, wantErr: errBadAddress},
		{name: "empty brackets with port", giveSeeds: []*ClusterSeed{{Host: new("[]:4000")}}, wantErr: errBadAddress},
		{name: "unclosed bracket", giveSeeds: []*ClusterSeed{{Host: new("[::1")}}, wantErr: errBadAddress},
		{name: "text after bracket", giveSeeds: []*ClusterSeed{{Host: new(textAfterBracket)}}, wantErr: errBadAddress},
		{name: "bracketed ipv6 ending with a colon", giveSeeds: []*ClusterSeed{{Host: new("[::1]:")}}, wantErr: errBadAddress},
		{name: "host ending with a colon", giveSeeds: []*ClusterSeed{{Host: new("aerospike.example.com:")}}, wantErr: errBadAddress},
		{
			name:      "host with tls name ending with a colon",
			giveSeeds: []*ClusterSeed{{Host: new("aerospike.example.com:tls-name:")}},
			wantErr:   errBadAddress,
		},
		{name: "port 0 inside host", giveSeeds: []*ClusterSeed{{Host: new("10.0.0.1:0")}}, wantErr: errBadAddress},
		{name: "port with a leading zero inside host", giveSeeds: []*ClusterSeed{{Host: new("10.0.0.1:03000")}}, wantErr: errBadAddress},
		{name: "port inside host out of range", giveSeeds: []*ClusterSeed{{Host: new("10.0.0.1:65536")}}, wantErr: errBadAddress},
		{
			name:      "port inside host overflowing int",
			giveSeeds: []*ClusterSeed{{Host: new("10.0.0.1:99999999999999999999")}},
			wantErr:   errBadAddress,
		},
		{
			name:      "tls name and port overflowing int inside host",
			giveSeeds: []*ClusterSeed{{Host: new("aerospike.example.com:tls-name:99999999999999999999")}},
			wantErr:   errBadAddress,
		},
		{name: "port and tls name swapped inside host", giveSeeds: []*ClusterSeed{{Host: new("10.0.0.1:4000:tls1")}}, wantErr: errBadAddress},
		{name: "tls name with a colon and no port inside host", giveSeeds: []*ClusterSeed{{Host: new(hostWithTwoTLSNames)}}, wantErr: errBadAddress},
		{name: "empty tls name inside host", giveSeeds: []*ClusterSeed{{Host: new("aerospike.example.com::4000")}}, wantErr: errBadAddress},
		{name: "space after address inside host", giveSeeds: []*ClusterSeed{{Host: new("db1 :4000")}}, wantErr: errBadAddress},
		{name: "space inside name", giveSeeds: []*ClusterSeed{{Host: new("db 1")}}, wantErr: errBadAddress},
		{name: "ipv6 zone with a colon", giveSeeds: []*ClusterSeed{{Host: new(zoneWithColon)}}, wantErr: errBadAddress},
		{name: "second closing bracket", giveSeeds: []*ClusterSeed{{Host: new("[::1]:x]:y:4000")}}, wantErr: errBadAddress},
		{
			name:      "bracket and colon in tls name",
			giveSeeds: []*ClusterSeed{{Host: new(ipv6Loopback), TLSName: new("x]:y")}},
			giveTLS:   true,
			wantErr:   errBadTLSName,
		},
		{
			name:      "colon in tls name",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new("tls:name")}},
			giveTLS:   true,
			wantErr:   errBadTLSName,
		},
		{
			name:      "comma in tls name",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(tlsNameWithComma)}},
			giveTLS:   true,
			wantErr:   errBadTLSName,
		},
		{
			name:      "comma in tls name is reported before a port inside host",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4WithPort), TLSName: new(tlsNameWithComma)}},
			giveTLS:   true,
			wantErr:   errBadTLSName,
		},
		{
			name:      "invalid address is reported before an invalid tls name",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithoutAddress), TLSName: new(tlsNameWithComma)}},
			giveTLS:   true,
			wantErr:   errBadAddress,
		},
		{
			name:      "invalid tls name is reported before a port out of range",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(tlsNameWithComma), Port: new(-1)}},
			giveTLS:   true,
			wantErr:   errBadTLSName,
		},
		{name: "negative port", giveSeeds: []*ClusterSeed{{Host: new(ipv4Host), Port: new(-1)}}, wantErr: errPortRange},
		{name: "port out of range", giveSeeds: []*ClusterSeed{{Host: new(ipv4Host), Port: new(maxPort + 1)}}, wantErr: errPortRange},
		{
			name:      "tls name with a colon and port inside host and port setting",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithColonTLSName), Port: new(otherPort)}},
			wantErr:   errHostHasPort,
		},
		{
			name:      "port inside host and port setting",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4WithPort), Port: new(otherPort)}},
			wantErr:   errHostHasPort,
		},
		{
			name:      "port inside host and port and tls-name settings",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4WithPort), TLSName: new(tlsName), Port: new(otherPort)}},
			giveTLS:   true,
			wantErr:   errHostHasPort,
		},
		{
			name:      "port inside host and tls-name setting",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4WithPort), TLSName: new(tlsName)}},
			giveTLS:   true,
			wantErr:   errHostHasTLSName,
		},
		{
			name:      "tls name inside host and tls-name setting",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithTLSName), TLSName: new(tlsName)}},
			giveTLS:   true,
			wantErr:   errHostHasTLSName,
		},
		{
			name:      "tls name and port inside host and tls-name setting",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithTLSAndPort), TLSName: new(tlsName)}},
			giveTLS:   true,
			wantErr:   errHostHasTLSName,
		},
		{
			name:      "port inside bracketed ipv6 and tls-name setting",
			giveSeeds: []*ClusterSeed{{Host: new(bracketedWithPort), TLSName: new(tlsName)}},
			giveTLS:   true,
			wantErr:   errHostHasTLSName,
		},

		// Accepted seeds.
		{name: "seeds not set use the default seed", want: defaultSeed},
		{
			name:      "ipv4 without port uses the default port",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4Host)}},
			want:      []*client.HostTLSPort{{Host: ipv4Host, Port: flags.DefaultPort}},
		},
		{
			name:      "ipv4 with port 0 uses the default port",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4Host), Port: new(0)}},
			want:      []*client.HostTLSPort{{Host: ipv4Host, Port: flags.DefaultPort}},
		},
		{
			name:      "ipv4 with port",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4Host), Port: new(customPort)}},
			want:      []*client.HostTLSPort{{Host: ipv4Host, Port: customPort}},
		},
		{
			name:      "largest port",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4Host), Port: new(maxPort)}},
			want:      []*client.HostTLSPort{{Host: ipv4Host, Port: maxPort}},
		},
		{
			name:      "largest port inside host",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4WithMaxPort)}},
			want:      []*client.HostTLSPort{{Host: ipv4Host, Port: maxPort}},
		},
		{
			name:      "tls name with a colon and port inside host",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithColonTLSName)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: "tls:name", Port: customPort}},
		},
		{
			name:      "port inside host",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4WithPort)}},
			want:      []*client.HostTLSPort{{Host: ipv4Host, Port: customPort}},
		},
		{
			name:      "tls name and port inside host",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithTLSAndPort)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsName, Port: customPort}},
		},
		{
			name:      "tls name inside host uses the default port",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithTLSName)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsName, Port: flags.DefaultPort}},
		},
		{
			name:      "tls name inside host and port setting",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithTLSName), Port: new(customPort)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsName, Port: customPort}},
		},
		{
			name:      "tls name inside host and port setting while TLS is disabled",
			giveSeeds: []*ClusterSeed{{Host: new(hostWithTLSName), Port: new(customPort)}},
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsName, Port: customPort}},
		},
		{
			name:      "port inside host and ignored tls-name while TLS is disabled",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4WithPort), TLSName: new(tlsName)}},
			want:      []*client.HostTLSPort{{Host: ipv4Host, Port: customPort}},
		},
		{
			name:      "hostname with tls name without port",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(tlsName)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsName, Port: flags.DefaultPort}},
		},
		{
			name:      "tls name with a space",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(tlsNameWithSpace)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsNameWithSpace, Port: flags.DefaultPort}},
		},
		{
			name:      "wildcard tls name",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(tlsNameWildcard), Port: new(customPort)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsNameWildcard, Port: customPort}},
		},
		{
			name:      "tls name with a closing bracket after bracketed ipv6",
			giveSeeds: []*ClusterSeed{{Host: new(bracketedLoopback), TLSName: new("x]")}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: ipv6Loopback, TLSName: "x]", Port: flags.DefaultPort}},
		},
		{
			name:      "non-ascii hostname",
			giveSeeds: []*ClusterSeed{{Host: new(nonASCIIHostname)}},
			want:      []*client.HostTLSPort{{Host: nonASCIIHostname, Port: flags.DefaultPort}},
		},
		{
			name:      "wildcard tls name and port inside host",
			giveSeeds: []*ClusterSeed{{Host: new(hostname + ":" + tlsNameWildcard + ":4000")}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: tlsNameWildcard, Port: customPort}},
		},
		{
			name:      "tls name with a space and an opening bracket inside host",
			giveSeeds: []*ClusterSeed{{Host: new(hostname + ":tls [name:4000")}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, TLSName: "tls [name", Port: customPort}},
		},
		{
			name:      "space before port inside host is read as a tls name",
			giveSeeds: []*ClusterSeed{{Host: new("db1: 4000")}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: "db1", TLSName: " 4000", Port: flags.DefaultPort}},
		},
		{
			name:      "blank tls name is ignored",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(blank)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: hostname, Port: flags.DefaultPort}},
		},
		{
			name:      "tls name is ignored while TLS is disabled",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(tlsName), Port: new(customPort)}},
			want:      []*client.HostTLSPort{{Host: hostname, Port: customPort}},
		},
		{
			name:      "tls name with a comma is ignored while TLS is disabled",
			giveSeeds: []*ClusterSeed{{Host: new(hostname), TLSName: new(tlsNameWithComma)}},
			want:      []*client.HostTLSPort{{Host: hostname, Port: flags.DefaultPort}},
		},
		{
			name:      "ipv6 with port",
			giveSeeds: []*ClusterSeed{{Host: new(ipv6Host), Port: new(customPort)}},
			want:      []*client.HostTLSPort{{Host: ipv6Host, Port: customPort}},
		},
		{
			name:      "ipv6 without port",
			giveSeeds: []*ClusterSeed{{Host: new(ipv6Loopback)}},
			want:      []*client.HostTLSPort{{Host: ipv6Loopback, Port: flags.DefaultPort}},
		},
		{
			name:      "ipv6 ending with double colon",
			giveSeeds: []*ClusterSeed{{Host: new(ipv6Prefix)}},
			want:      []*client.HostTLSPort{{Host: ipv6Prefix, Port: flags.DefaultPort}},
		},
		{
			name:      "ipv6 with tls name and port",
			giveSeeds: []*ClusterSeed{{Host: new(ipv6Host), TLSName: new(tlsName), Port: new(customPort)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: ipv6Host, TLSName: tlsName, Port: customPort}},
		},
		{
			name:      "ipv6 with zone and tls name",
			giveSeeds: []*ClusterSeed{{Host: new(ipv6Zone), TLSName: new(tlsName)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: ipv6Zone, TLSName: tlsName, Port: flags.DefaultPort}},
		},
		{
			name:      "bracketed ipv6 with port",
			giveSeeds: []*ClusterSeed{{Host: new(bracketedLoopback), Port: new(customPort)}},
			want:      []*client.HostTLSPort{{Host: ipv6Loopback, Port: customPort}},
		},
		{
			name:      "bracketed ipv6 without port",
			giveSeeds: []*ClusterSeed{{Host: new(bracketedLoopback)}},
			want:      []*client.HostTLSPort{{Host: ipv6Loopback, Port: flags.DefaultPort}},
		},
		{
			name:      "port inside bracketed ipv6",
			giveSeeds: []*ClusterSeed{{Host: new(bracketedWithPort)}},
			want:      []*client.HostTLSPort{{Host: ipv6Loopback, Port: customPort}},
		},
		{
			name:      "tls name inside bracketed ipv6 uses the default port",
			giveSeeds: []*ClusterSeed{{Host: new(bracketedWithTLSName)}},
			giveTLS:   true,
			want:      []*client.HostTLSPort{{Host: ipv6Loopback, TLSName: tlsName, Port: flags.DefaultPort}},
		},
		{
			name:      "ipv4-mapped ipv6",
			giveSeeds: []*ClusterSeed{{Host: new(ipv4Mapped), Port: new(customPort)}},
			want:      []*client.HostTLSPort{{Host: ipv4Mapped, Port: customPort}},
		},
		{
			name: "several seeds",
			giveSeeds: []*ClusterSeed{
				{Host: new(ipv4Host)},
				{Host: new(ipv6Host), Port: new(customPort)},
			},
			want: []*client.HostTLSPort{
				{Host: ipv4Host, Port: flags.DefaultPort},
				{Host: ipv6Host, Port: customPort},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := &Cluster{Seeds: tt.giveSeeds, TLS: &ClusterTLS{Enable: new(tt.giveTLS)}}

			cfg, err := c.ToAerospikeConfig()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, cfg)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, client.HostTLSPortSlice(tt.want), cfg.Seeds)
		})
	}
}

func TestParseSeedHost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		give   string
		want   seedHostParts
		wantOK bool
	}{
		{give: "db1", wantOK: true},
		{give: ipv4Host, wantOK: true},
		{give: ipv6Host, wantOK: true},
		{give: ipv6Zone, wantOK: true},
		{give: bracketedLoopback, wantOK: true},
		{give: "[1.2.3.4]", wantOK: true},
		{give: "Az_9.db-z", wantOK: true},
		{give: "[fe80::1%Eth_9]", wantOK: true},
		{give: "db1:4000", want: seedHostParts{hasPort: true}, wantOK: true},
		{give: "db1:1", want: seedHostParts{hasPort: true}, wantOK: true},
		{give: "DB1:TLS_Z9:4000", want: seedHostParts{hasTLSName: true, hasPort: true}, wantOK: true},
		{give: "db1:10.0.0.1", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "db1:-", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "db1:+4000", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "http://db1", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "user@db1", wantOK: true},
		{give: "db`", wantOK: true},
		{give: "db{", wantOK: true},
		{give: "db%1", wantOK: true},
		{give: "dbé", wantOK: true},
		{give: nonASCIIHostname, wantOK: true},
		{give: "db1:tlsé:4000", want: seedHostParts{hasTLSName: true, hasPort: true}, wantOK: true},
		{give: "db1:" + tlsNameWildcard + ":4000", want: seedHostParts{hasTLSName: true, hasPort: true}, wantOK: true},
		{give: ipv6ZoneNonASCII, wantOK: true},
		{give: "[fe80::1%eth/0]", wantOK: true},
		{give: "db1:tls name:4000", want: seedHostParts{hasTLSName: true, hasPort: true}, wantOK: true},
		{give: "db1:tls[", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "[::1]:tls name", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "db1:tls", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "db1:tls:4000", want: seedHostParts{hasTLSName: true, hasPort: true}, wantOK: true},
		{give: "db1:a:b:4000", want: seedHostParts{hasTLSName: true, hasPort: true}, wantOK: true},
		{give: bracketedWithPort, want: seedHostParts{hasPort: true}, wantOK: true},
		{give: "[::1]:tls", want: seedHostParts{hasTLSName: true}, wantOK: true},
		{give: "[fe80::1%eth0]:tls:4000", want: seedHostParts{hasTLSName: true, hasPort: true}, wantOK: true},
		{give: "db1:"},
		{give: hostWithoutAddress},
		{give: hostWithTwoTLSNames},
		{give: "db1:0"},
		{give: "db1:03000"},
		{give: "db1:08000"},
		{give: "db[1"},
		{give: "db]1"},
		{give: "db 1"},
		{give: "db\t1"},
		{give: "db1:tls]:4000"},
		{give: "[fe80::1%eth 0]"},
		{give: "[db1]"},
		{give: textAfterBracket},
		{give: zoneWithColon},
	}

	for _, tt := range tests {
		t.Run(tt.give, func(t *testing.T) {
			t.Parallel()

			got, ok := parseSeedHost(tt.give)
			assert.Equal(t, tt.wantOK, ok)

			if tt.wantOK {
				assert.Equal(t, tt.want, got)
			}
		})
	}
}
