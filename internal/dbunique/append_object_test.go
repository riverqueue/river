package dbunique

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestAppendPlainObjectMatchesSjson(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name         string
		keys, values []string
	}{
		{"Single", []string{"a"}, []string{`1`}},
		{"Several", []string{"A", "_b", "c1"}, []string{`"x"`, `{"z":1,"a":[2]}`, `null`}},
		{"MissingFirst", []string{"a", "b"}, []string{"undefined", `true`}},
		{"AllMissing", []string{"a", "b"}, []string{"undefined", "undefined"}},
		{"Duplicate", []string{"a", "a", "b"}, []string{`"<&>"`, `"<&>"`, `"é\n"`}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			require.True(t, allPlainKeys(testCase.keys))
			expected, err := appendNestedObject([]byte{}, testCase.keys, testCase.values)
			require.NoError(t, err)
			require.Equal(t, string(expected), string(appendPlainObject([]byte{}, testCase.keys, testCase.values)))
		})
	}
}

func TestAllPlainKeys(t *testing.T) {
	t.Parallel()

	require.True(t, allPlainKeys([]string{"account_id", "Email", "v2"}))
	for _, key := range []string{"", "0", "-1", "1a", "a.b", `a\.b`, ":a", "a-b", "é", "@a", "a*"} {
		require.False(t, allPlainKeys([]string{key}), "key %q", key)
	}
}

func FuzzAppendPlainObject(f *testing.F) {
	f.Add("a", "b", `1`, `"x"`)
	f.Add("same", "same", `null`, `null`)
	f.Fuzz(func(t *testing.T, key1, key2, value1, value2 string) {
		keys, values := []string{key1, key2}, []string{value1, value2}
		// Real input is sorted, has valid JSON values, and equal keys share a value.
		slices.Sort(keys)
		// Values come from gjson's Result.Raw, which has no surrounding space.
		value1, value2 = values[0], values[1]
		if strings.TrimSpace(value1) != value1 || strings.TrimSpace(value2) != value2 {
			t.Skip()
		}
		if !allPlainKeys(keys) || !gjson.Valid(value1) || !gjson.Valid(value2) {
			t.Skip()
		}
		if keys[0] == keys[1] {
			values[1] = values[0]
		}
		expected, err := appendNestedObject([]byte{}, keys, values)
		require.NoError(t, err)
		require.Equal(t, string(expected), string(appendPlainObject([]byte{}, keys, values)))
	})
}
