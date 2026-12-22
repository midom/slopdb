package sql

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"golang.org/x/text/cases"
	"golang.org/x/text/collate"
	"golang.org/x/text/unicode/norm"
)

const collationKeyVersionPrefix = "\x00__schema_collation_keys_v1__"

type collationKeyVersion struct {
	Normalization string `json:"normalization"`
	CaseFold      string `json:"case_fold"`
	UCA           string `json:"uca"`
	CLDR          string `json:"cldr"`
	Unicode       string `json:"unicode"`
}

func currentCollationKeyVersion() collationKeyVersion {
	return collationKeyVersion{norm.Version, cases.UnicodeVersion, collate.UnicodeVersion, collate.CLDRVersion, unicode.Version}
}

func (s *Schema) versionSensitiveIndexes() bool {
	for _, index := range s.indexes {
		if index.Fulltext {
			return true
		}
	}
	for name, table := range s.tables {
		for _, column := range s.lookups().indexedColumns[name] {
			mode := table.columnCollation(column.Name)
			if column.ColType == ColText && !column.Binary && mode != "" && mode != BinaryCollation &&
				!strings.HasSuffix(string(mode), "_BIN") && !strings.HasSuffix(string(mode), "_GENERAL_CI") {
				return true
			}
		}
	}
	return false
}

// Unicode table revisions change persisted clustered/index/fulltext keys.
// Standalone opens migrate atomically before admitting queries. Replication
// owners must never make an unreplicated physical rewrite during catalog load.
func (s *Schema) upgradeCollationKeys(replica bool) error {
	var stored collationKeyVersion
	found, err := s.loadCatalogJSON(collationKeyVersionPrefix, &stored)
	if err != nil {
		return err
	}
	if !found {
		stored = collationKeyVersion{"15.0.0", "15.0.0", "6.2.0", "23", "15.0.0"}
	}
	if stored.Normalization == "" || stored.CaseFold == "" || stored.UCA == "" || stored.CLDR == "" || stored.Unicode == "" {
		return fmt.Errorf("invalid collation key version metadata")
	}
	current := currentCollationKeyVersion()
	changed := stored != current && s.versionSensitiveIndexes()
	if changed && replica {
		return fmt.Errorf("collation key version mismatch: replicated databases require matching Unicode tables; rebuild the cluster from a logical export when changing Unicode versions")
	}
	if replica || found && stored == current {
		return nil
	}
	return s.ExecuteStatement(func() error {
		if changed {
			if err := s.rebuildCollationWithLimit(s.collation, s.memoryBudget()); err != nil {
				return fmt.Errorf("upgrade collation keys: %w", err)
			}
		}
		data, err := json.Marshal(current)
		if err != nil {
			return err
		}
		return s.write([]byte(collationKeyVersionPrefix), data)
	})
}
