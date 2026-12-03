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

import "github.com/aerospike/absctl/internal/models"

// listSetting is a list of a configuration file with its YAML path, for errors.
type listSetting struct {
	path     string
	elements []string
}

// validateListSettings checks the elements of every list before they are joined into
// one comma-separated value for the models (see models.ValidateListElements).
func validateListSettings(settings ...listSetting) error {
	for _, s := range settings {
		if err := models.ValidateListElements(s.path, s.elements); err != nil {
			return err
		}
	}

	return nil
}

// ValidateLists checks the elements of the lists of the file before they are joined
// into one comma-separated value: no empty element, and no comma inside one.
func (b *Backup) ValidateLists() error {
	return validateListSettings(
		listSetting{path: "backup.set-list", elements: b.Backup.SetList},
		listSetting{path: "backup.bin-list", elements: b.Backup.BinList},
		listSetting{path: "backup.node-list", elements: b.Backup.NodeList},
		listSetting{path: "backup.prefer-racks", elements: b.Backup.PreferRacks},
		listSetting{path: "backup.partition-list", elements: b.Backup.PartitionList},
		listSetting{path: "backup.rack-list", elements: b.Backup.RackList},
	)
}

// ValidateLists checks the elements of the lists of the file before they are joined
// into one comma-separated value: no empty element, and no comma inside one.
func (r *Restore) ValidateLists() error {
	return validateListSettings(
		listSetting{path: "restore.set-list", elements: r.Restore.SetList},
		listSetting{path: "restore.bin-list", elements: r.Restore.BinList},
		listSetting{path: "restore.directory-list", elements: r.Restore.DirectoryList},
	)
}

// ValidateLists checks the elements of the lists of the file before they are joined
// into one comma-separated value: no empty element, and no comma inside one.
func (b *ServerBackup) ValidateLists() error {
	return validateListSettings(
		listSetting{path: "backup.set-list", elements: b.Backup.SetList},
		listSetting{path: "backup.bin-list", elements: b.Backup.BinList},
	)
}

// ValidateLists checks the elements of the lists of the file before they are joined
// into one comma-separated value: no empty element, and no comma inside one.
func (r *ServerRestore) ValidateLists() error {
	return validateListSettings(
		listSetting{path: "restore.backup-ids", elements: r.Restore.BackupIDs},
		listSetting{path: "restore.set-list", elements: r.Restore.SetList},
	)
}
