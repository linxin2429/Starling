package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

func TestResolveRecoveryPath(t *testing.T) {
	t.Parallel()
	m := modelSource()
	key := productKey()
	note := tsl.ExtProperty{Identifier: "Sys:Note", Encoding: tsl.ExtText}
	m.storage.ExtProperties = append(m.storage.ExtProperties, note)
	m.versions[3].Modules[0].Properties = append(m.versions[3].Modules[0].Properties, tsl.Property{Identifier: "Note"})
	for _, tc := range []struct{ path, column string }{
		{"Temp", "c_temp"},
		{"Sys:Sample.Last", "c_sys__sample__last"},
		{"Sys:Note", Extension},
		{"Sys:Sample.First", ""},
		{"Sys:Note.Sub", ""},
		{"Items", ""},
		{"Unknown", ""},
	} {
		f, v, err := ResolvePath(t.Context(), m, key, tc.path)
		if tc.column == "" {
			require.ErrorIs(t, err, ErrUnknownProperty)
			continue
		}
		require.NoError(t, err)
		require.EqualValues(t, 3, v)
		require.Equal(t, tc.column, f.Column)
	}
	m.storage.Columns[0].Deprecated = true
	_, _, err := ResolvePath(t.Context(), m, key, "Temp")
	require.ErrorIs(t, err, ErrUnknownProperty)
	m.versions[3] = nil
	_, _, err = ResolvePath(t.Context(), m, key, "Temp")
	require.ErrorIs(t, err, ErrInvalidSchema)
	m.storage.Version = 0
	_, _, err = ResolvePath(t.Context(), m, key, "Temp")
	require.ErrorIs(t, err, ErrInvalidSchema)
	m.err = biz.ErrUnavailable
	_, _, err = ResolvePath(t.Context(), m, key, "Temp")
	require.ErrorIs(t, err, biz.ErrUnavailable)
}
