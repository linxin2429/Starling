package crypto

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalKMS(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	k1, err := NewKeyring(1, map[uint32][]byte{1: testKey(1)})
	require.NoError(t, err)
	kms := NewLocalKMS(k1)

	pt, wrapped, err := kms.GenerateDataKey(ctx, []byte("ctx"))
	require.NoError(t, err)
	assert.Len(t, pt, KeySize)
	got, err := kms.Unwrap(ctx, wrapped, []byte("ctx"))
	require.NoError(t, err)
	assert.Equal(t, pt, got)
	_, err = kms.Unwrap(ctx, wrapped, []byte("other"))
	require.ErrorIs(t, err, ErrDecrypt)

	w2, err := kms.Wrap(ctx, testKey(9), []byte("ctx"))
	require.NoError(t, err)
	got, err = kms.Unwrap(ctx, w2, []byte("ctx"))
	require.NoError(t, err)
	assert.Equal(t, testKey(9), got)
	_, err = kms.Wrap(ctx, []byte("short"), nil)
	require.Error(t, err)

	k2, err := NewKeyring(2, map[uint32][]byte{1: testKey(1), 2: testKey(2)})
	require.NoError(t, err)
	kms2 := NewLocalKMS(k2)
	cur, err := kms2.CurrentVersion(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), cur)
	rw, err := kms2.Rewrap(ctx, wrapped, []byte("ctx"))
	require.NoError(t, err)
	v, err := kms2.WrappedVersion(rw)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)
	got, err = kms2.Unwrap(ctx, rw, []byte("ctx"))
	require.NoError(t, err)
	assert.Equal(t, pt, got)
	_, err = kms2.Rewrap(ctx, wrapped, []byte("bad"))
	require.ErrorIs(t, err, ErrDecrypt)
}

func TestKMSConfig(t *testing.T) {
	t.Parallel()
	local := DefaultKMSConfig()
	local.Local = LocalKMSConfig{Primary: 1, Keys: FormatKeyringEntry(1, testKey(1))}
	transit := DefaultKMSConfig()
	transit.Provider = KMSProviderTransit
	transit.Transit.Address = "http://bao:8200"
	transit.Transit.Token = "t"
	transitTLS := transit
	transitTLS.Transit.Address = "https://bao:8200"
	transitInsecure := transit
	transitInsecure.Transit.AllowInsecureHTTP = true
	transitBad := transit
	transitBad.Transit.Address = "ftp://bao"

	tests := []struct {
		name       string
		cfg        KMSConfig
		production bool
		wantErr    bool
	}{
		{name: "local_dev", cfg: local},
		{name: "local_prod", cfg: local, production: true, wantErr: true},
		{name: "local_empty", cfg: DefaultKMSConfig(), wantErr: true},
		{name: "transit_dev_http", cfg: transit},
		{name: "transit_prod_http", cfg: transit, production: true, wantErr: true},
		{name: "transit_prod_https", cfg: transitTLS, production: true},
		{name: "transit_prod_http_allowed", cfg: transitInsecure, production: true},
		{name: "transit_invalid", cfg: transitBad, wantErr: true},
		{name: "unknown", cfg: KMSConfig{Provider: "aws"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.cfg.Validate(tt.production)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			kms, err := NewKMS(tt.cfg, nil)
			require.NoError(t, err)
			assert.NotNil(t, kms)
		})
	}
	_, err := NewKMS(KMSConfig{Provider: "aws"}, nil)
	require.Error(t, err)
	bad := local
	bad.Local.Keys = "garbage"
	_, err = NewKMS(bad, nil)
	require.Error(t, err)
}
