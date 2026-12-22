package sql

import (
	"bytes"
	"path/filepath"
	"testing"

	"slopdb/storage"
)

func TestSchemaRejectsMalformedAuxiliaryMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, key string
		data      []byte
	}{
		{"table_null", schemaPrefix, []byte("null")},
		{"table_entry_null", schemaPrefix, []byte(`{"x":null}`)},
		{"index_null", schemaIdxPrefix, []byte("null")},
		{"index_entry_null", schemaIdxPrefix, []byte(`{"x":null}`)},
		{"view_null", schemaViewsPrefix, []byte("null")},
		{"view_entry_null", schemaViewsPrefix, []byte(`{"x":null}`)},
		{"view_empty_query", schemaViewsPrefix, []byte(`{"x":{"name":"x"}}`)},
		{"trigger_null", schemaTrigPrefix, []byte("null")},
		{"trigger_entry_null", schemaTrigPrefix, []byte(`{"x":null}`)},
		{"trigger_invalid_condition", schemaTrigPrefix, []byte(`{"x":{"name":"x","when":"("}}`)},
		{"trigger_invalid_body", schemaTrigPrefix, []byte(`{"x":{"name":"x","body":["not valid sql"]}}`)},
		{"unsigned_autoincrement_null", unsignedAutoincPrefix, []byte("null")},
		{"autoincrement_json", autoincPrefix, []byte("{")},
		{"autoincrement_null", autoincPrefix, []byte("null")},
		{"statistics_json", statsPrefix, []byte("{")},
		{"statistics_null", statsPrefix, []byte("null")},
		{"distribution_json", distributionPrefix, []byte("{")},
		{"distribution_version", distributionPrefix, []byte(`{"version":999,"tables":{}}`)},
		{"user_version_short", versionPrefix, []byte{1}},
		{"user_version_trailing", versionPrefix, make([]byte, 9)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tree, err := storage.NewLSMTree(filepath.Join(t.TempDir(), "db"), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tree.Close() })
			if err := tree.Put([]byte(tc.key), tc.data); err != nil {
				t.Fatal(err)
			}
			if _, err := NewSchema(tree, 4096); err == nil {
				t.Fatal("corrupt catalog metadata was accepted")
			}
			got, found, err := tree.Get([]byte(tc.key))
			if err != nil || !found || !bytes.Equal(got, tc.data) {
				t.Fatalf("failed open changed corruption evidence: %x %v %v", got, found, err)
			}
		})
	}
}

func TestSchemaConstructorsRejectNilStorage(t *testing.T) {
	for _, create := range []func() (*Schema, error){
		func() (*Schema, error) { return NewSchema(nil, 4096) },
		func() (*Schema, error) { return NewSchemaWithOptions(nil, 4096, nil) },
		func() (*Schema, error) { return NewReplicaSchemaAtSnapshot(nil, 0, nil) },
	} {
		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("nil storage panicked: %v", p)
				}
			}()
			if _, err := create(); err == nil {
				t.Error("nil storage accepted")
			}
		}()
	}
}
