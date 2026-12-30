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
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	// elementComma is a list element that would split into two once joined.
	elementComma = "a,b"
	elementBlank = " "
	// yamlPathSeparator joins the keys of a YAML path.
	yamlPathSeparator = "."
)

// validator is a configuration file whose lists can be checked.
type validator interface{ ValidateLists() error }

// TestValidateLists checks for every configuration file that a list element that is
// empty, or that holds a comma and would split into two, is rejected with the YAML
// path of the list, and that padded elements are accepted.
func TestValidateLists(t *testing.T) {
	t.Parallel()

	const (
		elementA   = "a"
		racksComma = "1,2"

		pathBackupSets  = "backup.set-list"
		pathBackupBins  = "backup.bin-list"
		pathRestoreSets = "restore.set-list"
		wantEmpty       = " must not contain an empty element, got one at position 2"
		wantComma       = ` element at position 1 must not contain ","`
	)

	tests := []struct {
		name    string
		give    func() validator
		wantErr string
	}{
		{name: "backup padded", give: func() validator {
			b := DefaultBackup()
			b.Backup.SetList = []string{" a ", " b "}

			return b
		}},
		{name: "backup set list", give: func() validator {
			b := DefaultBackup()
			b.Backup.SetList = []string{elementA, ""}

			return b
		}, wantErr: pathBackupSets + wantEmpty},
		{name: "backup bin list", give: func() validator {
			b := DefaultBackup()
			b.Backup.BinList = []string{elementComma}

			return b
		}, wantErr: pathBackupBins + wantComma},
		{name: "backup node list", give: func() validator {
			b := DefaultBackup()
			b.Backup.NodeList = []string{elementA, elementBlank}

			return b
		}, wantErr: "backup.node-list" + wantEmpty},
		{name: "backup prefer racks", give: func() validator {
			b := DefaultBackup()
			b.Backup.PreferRacks = []string{racksComma}

			return b
		}, wantErr: "backup.prefer-racks" + wantComma},
		{name: "backup partition list", give: func() validator {
			b := DefaultBackup()
			b.Backup.PartitionList = []string{"0-100", ""}

			return b
		}, wantErr: "backup.partition-list" + wantEmpty},
		{name: "backup rack list", give: func() validator {
			b := DefaultBackup()
			b.Backup.RackList = []string{racksComma}

			return b
		}, wantErr: "backup.rack-list" + wantComma},
		{name: "restore set list", give: func() validator {
			r := DefaultRestore()
			r.Restore.SetList = []string{elementA, ""}

			return r
		}, wantErr: pathRestoreSets + wantEmpty},
		{name: "restore bin list", give: func() validator {
			r := DefaultRestore()
			r.Restore.BinList = []string{elementComma}

			return r
		}, wantErr: "restore.bin-list" + wantComma},
		{name: "restore directory list", give: func() validator {
			r := DefaultRestore()
			r.Restore.DirectoryList = []string{"d1", ""}

			return r
		}, wantErr: "restore.directory-list" + wantEmpty},
		{name: "snapshot backup set list", give: func() validator {
			b := DefaultServerBackup()
			b.Backup.SetList = []string{elementComma}

			return b
		}, wantErr: pathBackupSets + wantComma},
		{name: "snapshot backup bin list", give: func() validator {
			b := DefaultServerBackup()
			b.Backup.BinList = []string{elementA, ""}

			return b
		}, wantErr: pathBackupBins + wantEmpty},
		{name: "snapshot restore backup ids", give: func() validator {
			r := DefaultServerRestore()
			r.Restore.BackupIDs = []string{elementComma}

			return r
		}, wantErr: "restore.backup-ids" + wantComma},
		{name: "snapshot restore set list", give: func() validator {
			r := DefaultServerRestore()
			r.Restore.SetList = []string{elementA, ""}

			return r
		}, wantErr: pathRestoreSets + wantEmpty},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.give().ValidateLists()
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

// listFieldPath is the path of a []string field in a DTO, by field index and by YAML key.
type listFieldPath struct {
	index []int
	yaml  string
}

// listFields returns every []string field with a YAML key in the struct type typ,
// including those of nested and inlined sections. It returns an error for a list it
// cannot reach by field index, such as one behind a pointer, in a slice of sections or
// in a map, so that such a list is not skipped silently.
func listFields(typ reflect.Type, yamlPrefix string, index []int) ([]listFieldPath, error) {
	var fields []listFieldPath

	for i := range typ.NumField() {
		f := typ.Field(i)

		key, options, _ := strings.Cut(f.Tag.Get(yamlTag), ",")
		if key == "-" {
			continue
		}

		path := yamlPrefix
		if key != "" {
			path = key
			if yamlPrefix != "" {
				path = yamlPrefix + yamlPathSeparator + key
			}
		}

		fieldIndex := append(slices.Clone(index), i)
		inline := key == "" && strings.Contains(options, yamlInlineOption)

		switch {
		case key != "" && f.Type == reflect.TypeFor[[]string]():
			fields = append(fields, listFieldPath{index: fieldIndex, yaml: path})
		case f.Type.Kind() == reflect.Struct && (key != "" || inline):
			nested, err := listFields(f.Type, path, fieldIndex)
			if err != nil {
				return nil, err
			}

			fields = append(fields, nested...)
		case holdsList(f.Type, map[reflect.Type]bool{}):
			return nil, fmt.Errorf("%s.%s holds a list that cannot be reached", typ, f.Name)
		}
	}

	return fields, nil
}

// holdsList reports whether a value of type typ can hold a []string.
func holdsList(typ reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[typ] {
		return false
	}

	seen[typ] = true

	switch typ.Kind() {
	case reflect.Slice, reflect.Array:
		return typ.Elem().Kind() == reflect.String || holdsList(typ.Elem(), seen)
	case reflect.Pointer:
		return holdsList(typ.Elem(), seen)
	case reflect.Map:
		return holdsList(typ.Key(), seen) || holdsList(typ.Elem(), seen)
	case reflect.Struct:
		for f := range typ.Fields() {
			if holdsList(f.Type, seen) {
				return true
			}
		}
	default:
	}

	return false
}

// TestValidateLists_EveryListField checks for every configuration file that every
// list setting, found by reflection, is checked by ValidateLists, so that a list added
// later cannot be joined unchecked.
func TestValidateLists_EveryListField(t *testing.T) {
	t.Parallel()

	files := []struct {
		name string
		new  func() validator
	}{
		{name: "backup", new: func() validator { return DefaultBackup() }},
		{name: "restore", new: func() validator { return DefaultRestore() }},
		{name: "snapshot backup", new: func() validator { return DefaultServerBackup() }},
		{name: "snapshot restore", new: func() validator { return DefaultServerRestore() }},
	}

	for _, file := range files {
		fields, err := listFields(reflect.TypeOf(file.new()).Elem(), "", nil)
		require.NoError(t, err, file.name)
		require.NotEmpty(t, fields, file.name)

		for _, field := range fields {
			t.Run(file.name+"/"+field.yaml, func(t *testing.T) {
				t.Parallel()

				doc := file.new()
				reflect.ValueOf(doc).Elem().FieldByIndex(field.index).Set(reflect.ValueOf([]string{elementComma}))

				require.ErrorContains(t, doc.ValidateLists(), field.yaml+" element at position 1")
			})
		}
	}
}

// TestListFields checks that the walk of TestValidateLists_EveryListField finds the
// lists of nested and inlined sections, and that holdsList finds the lists it cannot
// reach, so that it fails on them.
func TestListFields(t *testing.T) {
	t.Parallel()

	type section struct {
		List []string `yaml:"list"`
	}

	type reachable struct {
		Inlined section  `yaml:",inline"`
		Nested  section  `yaml:"nested"`
		Ignored []string `yaml:"-"`
	}

	type pointer struct {
		Ptr *section `yaml:"ptr"`
	}

	type many struct {
		Many []section `yaml:"many"`
	}

	type byName struct {
		ByName map[string][]string `yaml:"by-name"`
	}

	type tls struct {
		TLS *ClusterTLS `yaml:"tls"`
	}

	t.Run("reachable lists", func(t *testing.T) {
		t.Parallel()

		fields, err := listFields(reflect.TypeFor[reachable](), "", nil)
		require.NoError(t, err)

		paths := make([]string, 0, len(fields))
		for _, f := range fields {
			paths = append(paths, f.yaml)
		}

		require.Equal(t, []string{"list", "nested.list"}, paths)
	})

	t.Run("section without lists behind a pointer", func(t *testing.T) {
		t.Parallel()

		fields, err := listFields(reflect.TypeFor[tls](), "", nil)
		require.NoError(t, err)
		require.Empty(t, fields)
	})

	tests := []struct {
		name      string
		give      reflect.Type
		wantField string
	}{
		{name: "list behind a pointer", give: reflect.TypeFor[pointer](), wantField: ".Ptr"},
		{name: "list in a slice of sections", give: reflect.TypeFor[many](), wantField: ".Many"},
		{name: "list in a map", give: reflect.TypeFor[byName](), wantField: ".ByName"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := listFields(tt.give, "", nil)
			require.ErrorContains(t, err, tt.wantField+" holds a list that cannot be reached")
		})
	}
}
