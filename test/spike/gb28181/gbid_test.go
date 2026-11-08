package gb28181

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		id   string
		ok   bool
	}{
		{name: "valid", id: "34020000001320000001", ok: true},
		{name: "short", id: "3402000000132000000"},
		{name: "long", id: "340200000013200000011"},
		{name: "letters", id: "3402000000132000000a"},
		{name: "empty", id: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateID(tt.id)
			if tt.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrInvalidID)
		})
	}
}

func TestTypeCodeAndRealm(t *testing.T) {
	t.Parallel()
	code, err := TypeCode("34020000001320000001")
	require.NoError(t, err)
	assert.Equal(t, TypeIPC, code)
	code, err = TypeCode("34020000002000000001")
	require.NoError(t, err)
	assert.Equal(t, TypeSIPServer, code)
	realm, err := RealmOf("34020000001320000001")
	require.NoError(t, err)
	assert.Equal(t, "3402000000", realm)

	_, err = TypeCode("bad")
	require.ErrorIs(t, err, ErrInvalidID)
	_, err = RealmOf("bad")
	require.ErrorIs(t, err, ErrInvalidID)
	require.ErrorIs(t, ValidateRealm("34020"), ErrInvalidID)
}

func TestNewSSRC(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		history bool
		realm   string
		seq     uint32
		want    string
		wantErr bool
	}{
		{name: "realtime", realm: "3402000000", seq: 1, want: "0200000001"},
		{name: "history", history: true, realm: "3402000000", seq: 12, want: "1200000012"},
		{name: "seq wraps", realm: "4401020049", seq: 10001, want: "0102000001"},
		{name: "bad realm", realm: "34020", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := NewSSRC(tt.history, tt.realm, tt.seq)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Len(t, got, SSRCLength)
		})
	}
}

func TestParseSSRC(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
		want uint32
		err  bool
	}{
		{name: "ten digits", in: "0200000001", want: 200000001},
		{name: "history", in: "1200000012", want: 1200000012},
		{name: "no leading zero", in: "200000001", want: 200000001},
		{name: "max uint32", in: "4294967295", want: 4294967295},
		{name: "overflow", in: "4294967296", err: true},
		{name: "too long", in: "02000000011", err: true},
		{name: "letters", in: "02000000a1", err: true},
		{name: "empty", in: "", err: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseSSRC(tt.in)
			if tt.err {
				require.True(t, errors.Is(err, ErrInvalidSSRC))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestStreamIDFromSSRC(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "0BEBC201", StreamIDFromSSRC(200000001))
	assert.Equal(t, "00000001", StreamIDFromSSRC(1))
}
