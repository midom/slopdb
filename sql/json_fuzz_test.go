package sql

import "testing"

func FuzzJSONInputs(f *testing.F) {
	for _, seed := range []string{`{"a":[1,true,null]}`, `$[last-1]."a.b"`, `{"a,b","\\",""}`, `$.a**[0]`, `1e4096`, `null`} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data string) {
		if len(data) > 4096 {
			return
		}
		_, _ = parseJSONPath(data, false)
		_, _ = parseJSONPath(data, true)
		_, _ = parsePGJSONPath(data)
		if value, err := NewJSONValue(data); err == nil {
			_ = jsonSortKey(value.Text)
			if compareJSONValues(value, value) != 0 {
				t.Fatal("JSON value does not compare equal to itself")
			}
		}
	})
}
