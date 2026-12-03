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
	"strconv"
	"testing"

	"github.com/aerospike/aerospike-client-go/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testListName = "set-list"
	testSetA     = "a"
	testSetB     = "b"
	testComma    = ","
	testListAB   = testSetA + testComma + testSetB

	testBlank            = " "
	testPaddedAB         = " a , b "
	testTrailingA        = testSetA + testComma
	testBlankElement     = "a, ,b"
	testThreeNamespaces  = "a,b,c"
	testNamespacesPadded = " src , dst "
	testUsersTrailing    = "users,"
	testRack             = "1"
	testRackTrailing     = testRack + testComma
	testRacksPadded      = " 1 , 2 "
	testRacksNotNumbers  = "1,x"
	testNode             = "n1"

	wantEmptyAt2Suffix = errMsgEmptyElementSuffix + ", got one at position 2"
	wantBlankSuffix    = " must not be blank"
	wantEmptyAt2       = testListName + wantEmptyAt2Suffix
	wantBinEmptyAt2    = "bin-list" + wantEmptyAt2Suffix
	wantOverlapped     = "overlapping intervals"

	nameNodeList         = "node-list"
	namePartitionList    = "partition-list"
	nameRackList         = "rack-list"
	namePreferRacks      = "prefer-racks"
	nameNamespace        = "namespace"
	nameDirectoryList    = "directory-list"
	wantParsePreferRacks = namePreferRacks + " element at position 2 must be a rack id"

	wantPreferRacksExclusive = "prefer-racks is mutually exclusive with rack-list and node-list"
	wantSetListBlank         = testListName + wantBlankSuffix
	wantBinListBlank         = "bin-list" + wantBlankSuffix

	// testDigest is a digest in partition 1042.
	testDigest = "EjRWeJq83vEjRWeJq83vEjRWeJo="
)

var (
	wantRackRangeAt2 = fmt.Sprintf(" element at position 2 must be between 0 and %d, got ", MaxRack)
	testRackAboveMax = strconv.Itoa(MaxRack + 1)
)

func TestSplitList(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give string
		want []string
	}{
		{name: "empty", give: ""},
		{name: "white space only", give: " \t "},
		{name: "one element", give: testSetA, want: []string{testSetA}},
		{name: "two elements", give: testListAB, want: []string{testSetA, testSetB}},
		{name: "padded elements", give: " a ,\tb ", want: []string{testSetA, testSetB}},
		{name: "empty element kept", give: testTrailingA, want: []string{testSetA, ""}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, SplitList(tt.give))
		})
	}
}

func TestParseList(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    string
		want    []string
		wantErr string
	}{
		{name: "empty input", give: ""},
		{name: "blank input", give: "  ", wantErr: testListName + wantBlankSuffix},
		{name: "two names", give: testListAB, want: []string{testSetA, testSetB}},
		{name: "padded names", give: testPaddedAB, want: []string{testSetA, testSetB}},
		{name: "trailing comma", give: testTrailingA, wantErr: wantEmptyAt2},
		{name: "blank name", give: testBlankElement, wantErr: wantEmptyAt2},
		{name: "comma only", give: testComma, wantErr: testListName + " must not contain an empty element, got one at position 1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := ParseList(testListName, tt.give)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestJoinList(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give string
		want string
	}{
		{name: "empty list"},
		{name: "blank list", give: testBlank},
		{name: "padded list", give: testPaddedAB, want: testListAB},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, JoinList(tt.give))
		})
	}
}

func TestValidateListElements(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    []string
		wantErr string
	}{
		{name: "no elements"},
		{name: "padded sequence elements", give: []string{" a ", testSetB}},
		{name: "empty element", give: []string{testSetA, ""}, wantErr: wantEmptyAt2},
		{name: "blank sequence element", give: []string{testSetA, testBlank}, wantErr: wantEmptyAt2},
		{
			name:    "element with a comma",
			give:    []string{testListAB},
			wantErr: testListName + ` element at position 1 must not contain ","`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateListElements(testListName, tt.give)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

// TestBackup_ValidateLists checks that Validate rejects every list of the backup with
// an empty element, and accepts white space around the elements.
func TestBackup_ValidateLists(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    func(b *Backup)
		wantErr string
	}{
		{name: "padded lists", give: func(b *Backup) {
			b.SetList, b.BinList, b.NodeList = testPaddedAB, testPaddedAB, " n1 , n2 "
		}},
		{name: "padded rack list", give: func(b *Backup) { b.RackList = testRacksPadded }},
		{name: "padded preferred racks", give: func(b *Backup) { b.PreferRacks = testRacksPadded }},
		{name: "padded partition list", give: func(b *Backup) { b.PartitionList = "0-100, 200" }},
		{
			// A blank set list would back up the whole namespace.
			name:    "blank set list",
			give:    func(b *Backup) { b.SetList = testBlank },
			wantErr: wantSetListBlank,
		},
		{
			name:    "blank bin list",
			give:    func(b *Backup) { b.BinList = testBlank },
			wantErr: wantBinListBlank,
		},
		{
			name:    "set list with a trailing comma",
			give:    func(b *Backup) { b.SetList = testUsersTrailing },
			wantErr: wantEmptyAt2,
		},
		{
			name:    "bin list with a blank element",
			give:    func(b *Backup) { b.BinList = testBlankElement },
			wantErr: wantBinEmptyAt2,
		},
		{
			name:    "node list with a trailing comma",
			give:    func(b *Backup) { b.NodeList = "n1," },
			wantErr: nameNodeList + wantEmptyAt2Suffix,
		},
		{
			name:    "partition list with a trailing comma",
			give:    func(b *Backup) { b.PartitionList = "0-100," },
			wantErr: namePartitionList + wantEmptyAt2Suffix,
		},
		{
			name:    "rack list with a trailing comma",
			give:    func(b *Backup) { b.RackList = testRackTrailing },
			wantErr: nameRackList + wantEmptyAt2Suffix,
		},
		{
			name:    "preferred racks that are not numbers",
			give:    func(b *Backup) { b.PreferRacks = testRacksNotNumbers },
			wantErr: wantParsePreferRacks,
		},
		{
			name:    "negative preferred rack",
			give:    func(b *Backup) { b.PreferRacks = "1,-1" },
			wantErr: namePreferRacks + wantRackRangeAt2 + "-1",
		},
		{
			name:    "rack above the maximum",
			give:    func(b *Backup) { b.RackList = testRack + testComma + testRackAboveMax },
			wantErr: nameRackList + wantRackRangeAt2 + testRackAboveMax,
		},
		{
			// The list is checked before the filters are counted, so the error names
			// the blank list rather than the two filters.
			name:    "blank rack list with a node list",
			give:    func(b *Backup) { b.RackList, b.NodeList = testBlank, testNode },
			wantErr: nameRackList + wantBlankSuffix,
		},
		{
			name:    "preferred racks with a trailing comma",
			give:    func(b *Backup) { b.PreferRacks = testRackTrailing },
			wantErr: namePreferRacks + wantEmptyAt2Suffix,
		},
		{
			name:    "blank node list",
			give:    func(b *Backup) { b.NodeList = testBlank },
			wantErr: nameNodeList + wantBlankSuffix,
		},
		{
			name:    "blank rack list",
			give:    func(b *Backup) { b.RackList = testBlank },
			wantErr: nameRackList + wantBlankSuffix,
		},
		{
			name:    "blank partition list",
			give:    func(b *Backup) { b.PartitionList = testBlank },
			wantErr: namePartitionList + wantBlankSuffix,
		},
		{
			name:    "blank preferred racks",
			give:    func(b *Backup) { b.PreferRacks = testBlank },
			wantErr: namePreferRacks + wantBlankSuffix,
		},
		{
			name:    "preferred racks with a rack list",
			give:    func(b *Backup) { b.PreferRacks, b.RackList = testRack, "2" },
			wantErr: wantPreferRacksExclusive,
		},
		{
			name:    "preferred racks with a node list",
			give:    func(b *Backup) { b.PreferRacks, b.NodeList = testRack, testNode },
			wantErr: wantPreferRacksExclusive,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := &Backup{Namespace: testNamespace, Directory: testDir}
			tt.give(b)

			err := b.Validate()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

// TestBackup_ClientRacks checks that the client is aware of the racks to back up, or
// else of the racks to prefer.
func TestBackup_ClientRacks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    *Backup
		want    []int
		wantErr string
	}{
		{name: "no racks", give: &Backup{}, want: []int{}},
		{name: "racks to back up", give: &Backup{RackList: "1,2", PreferRacks: "3"}, want: []int{1, 2}},
		{name: "racks to prefer", give: &Backup{PreferRacks: testRacksPadded}, want: []int{1, 2}},
		{name: "racks to prefer that are not numbers", give: &Backup{PreferRacks: testRacksNotNumbers}, wantErr: wantParsePreferRacks},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.give.ClientRacks()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestBackup_PreferredRacks(t *testing.T) {
	t.Parallel()

	b := &Backup{PreferRacks: testRacksPadded}

	racks, err := b.PreferredRacks()
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2}, racks)
}

// TestBackup_ListGetters checks that the getters return the lists without the white
// space around the elements.
func TestBackup_ListGetters(t *testing.T) {
	t.Parallel()

	b := &Backup{SetList: testPaddedAB, BinList: testPaddedAB, NodeList: testPaddedAB}

	want := []string{testSetA, testSetB}
	assert.Equal(t, want, b.Sets())
	assert.Equal(t, want, b.Bins())
	assert.Equal(t, want, b.Nodes())
}

// TestValidatePartitionFilters_Overlap checks that a partition ID or a digest inside a
// range is rejected, in either order, while filters that only touch are accepted.
func TestValidatePartitionFilters_Overlap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    []*aerospike.PartitionFilter
		wantErr bool
	}{
		{name: "partition inside a range", give: []*aerospike.PartitionFilter{
			{Begin: 0, Count: 100}, {Begin: 50, Count: 1},
		}, wantErr: true},
		{name: "partition before the range it is in", give: []*aerospike.PartitionFilter{
			{Begin: 50, Count: 1}, {Begin: 0, Count: 100},
		}, wantErr: true},
		{name: "partition at the begin of a range", give: []*aerospike.PartitionFilter{
			{Begin: 5, Count: 10}, {Begin: 5, Count: 1},
		}, wantErr: true},
		{name: "partition at the end of a range", give: []*aerospike.PartitionFilter{
			{Begin: 0, Count: 100}, {Begin: 99, Count: 1},
		}, wantErr: true},
		{name: "partition after the end of a range", give: []*aerospike.PartitionFilter{
			{Begin: 0, Count: 100}, {Begin: 100, Count: 1},
		}},
		{name: "range inside a range", give: []*aerospike.PartitionFilter{
			{Begin: 0, Count: 100}, {Begin: 10, Count: 5}, {Begin: 200, Count: 5},
		}, wantErr: true},
		{name: "all partitions", give: []*aerospike.PartitionFilter{
			{Begin: 0, Count: 4096},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validatePartitionFilters(tt.give)
			if tt.wantErr {
				require.ErrorContains(t, err, wantOverlapped)
				return
			}

			require.NoError(t, err)
		})
	}
}

// TestBackup_PartitionFilters_Overlap checks through the public method, which parses
// the list with backup-go, that a partition list whose filters overlap is rejected.
func TestBackup_PartitionFilters_Overlap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    string
		wantErr bool
	}{
		{name: "partition inside a range", give: "0-100,50", wantErr: true},
		{name: "partition after the end of a range", give: "0-100,100"},
		{name: "duplicate partition", give: "100,100", wantErr: true},
		{name: "last partition after all others", give: "0-4095,4095"},
		{name: "last partition inside all partitions", give: "4095,0-4096", wantErr: true},
		{name: "digest inside a range", give: "0-4096," + testDigest, wantErr: true},
		{name: "duplicate digest", give: testDigest + testComma + testDigest, wantErr: true},
		{name: "digest outside a range", give: "0-100," + testDigest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := &Backup{Namespace: testNamespace, PartitionList: tt.give}

			_, err := b.PartitionFilters()
			if tt.wantErr {
				require.ErrorContains(t, err, wantOverlapped)
				return
			}

			require.NoError(t, err)
		})
	}
}

// TestBackup_PartitionFilters_Padded checks that the partition list is passed on
// without the white space around its filters, which backup-go does not accept.
func TestBackup_PartitionFilters_Padded(t *testing.T) {
	t.Parallel()

	b := &Backup{Namespace: testNamespace, PartitionList: " 0-100 , 200 "}

	filters, err := b.PartitionFilters()
	require.NoError(t, err)
	require.Len(t, filters, 2)
	assert.Equal(t, 0, filters[0].Begin)
	assert.Equal(t, 100, filters[0].Count)
	assert.Equal(t, 200, filters[1].Begin)
	assert.Equal(t, 1, filters[1].Count)
}

// TestRestore_ValidateLists checks that Validate rejects every list of the restore
// with an empty element, and a namespace of more than a source and a destination, in
// the validate-only mode too.
func TestRestore_ValidateLists(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    func(r *Restore)
		wantErr string
	}{
		{name: "padded restore lists", give: func(r *Restore) {
			r.Namespace, r.SetList, r.BinList = testNamespacesPadded, testPaddedAB, testPaddedAB
		}},
		{
			name:    "three namespaces",
			give:    func(r *Restore) { r.Namespace = testThreeNamespaces },
			wantErr: "namespace must be a namespace or a source and a destination namespace, got 3 namespaces",
		},
		{
			name: "three namespaces in validate-only mode",
			give: func(r *Restore) {
				r.Namespace, r.ValidateOnly = testThreeNamespaces, true
			},
			wantErr: "got 3 namespaces",
		},
		{
			// A blank namespace would leave the records in the namespace of the backup.
			name:    "blank namespace",
			give:    func(r *Restore) { r.Namespace = testBlank },
			wantErr: nameNamespace + wantBlankSuffix,
		},
		{
			name: "blank namespace in validate-only mode",
			give: func(r *Restore) {
				r.Namespace, r.ValidateOnly = testBlank, true
			},
			wantErr: nameNamespace + wantBlankSuffix,
		},
		{
			name: "blank directory list",
			give: func(r *Restore) {
				r.Directory, r.DirectoryList = "", testBlank
			},
			wantErr: nameDirectoryList + wantBlankSuffix,
		},
		{
			// The list is checked before the restore sources, so the error names the
			// blank list rather than the two sources.
			name:    "blank directory list with a directory",
			give:    func(r *Restore) { r.DirectoryList = testBlank },
			wantErr: nameDirectoryList + wantBlankSuffix,
		},
		{
			name:    "namespace with a trailing comma",
			give:    func(r *Restore) { r.Namespace = testTrailingA },
			wantErr: nameNamespace + wantEmptyAt2Suffix,
		},
		{
			// A blank set list would restore every set of the backup.
			name:    "blank restore set list",
			give:    func(r *Restore) { r.SetList = testBlank },
			wantErr: wantSetListBlank,
		},
		{
			name: "blank restore set list in validate-only mode",
			give: func(r *Restore) {
				r.SetList, r.ValidateOnly = testBlank, true
			},
			wantErr: wantSetListBlank,
		},
		{
			name:    "blank restore bin list",
			give:    func(r *Restore) { r.BinList = testBlank },
			wantErr: wantBinListBlank,
		},
		{
			name:    "restore set list with a trailing comma",
			give:    func(r *Restore) { r.SetList = testUsersTrailing },
			wantErr: wantEmptyAt2,
		},
		{
			name:    "restore bin list with a trailing comma",
			give:    func(r *Restore) { r.BinList = testTrailingA },
			wantErr: wantBinEmptyAt2,
		},
		{
			name: "directory list with a trailing comma",
			give: func(r *Restore) {
				r.Directory, r.DirectoryList = "", "d1,"
			},
			wantErr: nameDirectoryList + wantEmptyAt2Suffix,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &Restore{
				Namespace:       testNamespace,
				Directory:       testDir,
				RetryMultiplier: DefaultRestoreRetryMultiplier,
			}
			tt.give(r)

			err := r.Validate()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

// TestRestore_ListGetters checks that the getters return the lists without the white
// space around the elements.
func TestRestore_ListGetters(t *testing.T) {
	t.Parallel()

	r := &Restore{Namespace: testNamespacesPadded, SetList: testPaddedAB, BinList: testPaddedAB}

	want := []string{testSetA, testSetB}
	assert.Equal(t, want, r.Sets())
	assert.Equal(t, want, r.Bins())

	ns := r.NamespaceConfig()
	require.NotNil(t, ns)
	assert.Equal(t, "src", *ns.Source)
	assert.Equal(t, "dst", *ns.Destination)
}
