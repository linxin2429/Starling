package data

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// validManifest 构造仅含元数据的清单，文件内容由互操作集成测试覆盖。
func validManifest() manifest {
	root := idgen.NewString()
	at := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	return manifest{Format: "iot-pki-v1", CAs: []entry{
		{
			ID: root, IssuerID: root, Kind: "root", Generation: 1, Status: "active", CreatedAt: at, KeyVersion: 1,
			CertFile: "root-ca-g1.crt", KeyFile: "root-ca-g1.key.sealed",
		},
		{
			ID: idgen.NewString(), IssuerID: root, Kind: "intermediate", Generation: 1, Status: "active", CreatedAt: at, KeyVersion: 1,
			CertFile: "intermediate-ca-g1.crt", KeyFile: "intermediate-ca-g1.key.sealed",
		},
	}}
}

func TestManifestGuards(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		edit func(*manifest)
	}{
		{"format", func(m *manifest) { m.Format = "v3" }},
		{"repeated ID", func(m *manifest) { m.CAs[0].ID = m.CAs[1].ID }},
		{"invalid ID", func(m *manifest) { m.CAs[0].ID = "id" }},
		{"missing root", func(m *manifest) { m.CAs = m.CAs[1:] }},
		{"orphan", func(m *manifest) { m.CAs[1].IssuerID = idgen.NewString() }},
		{"generation", func(m *manifest) { m.CAs[1].Generation = 0 }},
		{"unknown status", func(m *manifest) { m.CAs[1].Status = "valid" }},
		{"escape", func(m *manifest) { m.CAs[1].CertFile = "../issuer.crt" }},
		{"type", func(m *manifest) { m.CAs[1].Kind = "other" }},
		{"zero version", func(m *manifest) { m.CAs[1].KeyVersion = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := validManifest()
			tc.edit(&m)
			_, _, err := m.current()
			require.ErrorIs(t, err, errBundle)
		})
	}
	m := validManifest()
	root, inter, err := m.current()
	require.NoError(t, err)
	assert.Equal(t, root.ID, inter.IssuerID)
	newer := *inter
	newer.ID, newer.Generation = idgen.NewString(), 2
	newer.CertFile, newer.KeyFile = "intermediate-ca-g2.crt", "intermediate-ca-g2.key.sealed"
	m.CAs = append(m.CAs, newer)
	_, _, err = m.current()
	require.ErrorIs(t, err, errBundle)
	m.CAs[2].Status = "previous"
	_, _, err = m.current()
	require.ErrorIs(t, err, errBundle)
}

func TestBoundedFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	path := filepath.Join(dir, "pki.json")
	_, err = loadBundle(filepath.Join(dir, "missing"))
	require.Error(t, err)
	_, err = loadBundle(dir)
	require.Error(t, err)
	for _, raw := range [][]byte{
		make([]byte, 1<<20+1), []byte("{"), []byte(`{"format":"untrusted"}`),
		[]byte(`{"format":"iot-pki-v1","format":"other"}`), []byte(`{"unexpected":"sensitive-input"}`),
	} {
		require.NoError(t, os.WriteFile(path, raw, 0o600))
		_, err = loadBundle(dir)
		require.ErrorIs(t, err, errBundle)
		assert.NotContains(t, err.Error(), "sensitive-input")
	}
	m := validManifest()
	data, err := json.Marshal(m)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	_, err = loadBundle(dir)
	require.Error(t, err)
	require.NoError(t, os.Symlink("pki.json", filepath.Join(dir, m.CAs[0].CertFile)))
	_, err = m.CAs[0].certificate(root)
	require.ErrorIs(t, err, errBundle)
	_, err = m.CAs[1].sealed(root)
	require.Error(t, err)
	sk := sealedKey{
		Format: "iot-sealed-key-v1", CAID: m.CAs[1].ID, Tenant: "platform", Table: "pki_ca", Column: "private_key",
		KeyVersion: 1,
	}
	for _, tenant := range []string{"other", "platform"} {
		sk.Tenant = tenant
		data, err = json.Marshal(sk)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, m.CAs[1].KeyFile), data, 0o600))
		_, err = m.CAs[1].sealed(root)
		require.ErrorIs(t, err, errBundle)
	}
}

func TestRejectMismatchedMaterials(t *testing.T) {
	t.Parallel()
	r := &caRow{KeyVersion: 1}
	var deks dekFile
	require.ErrorIs(t, deks.attach(r), errBundle)
	deks.Format = "iot-dek-store-v1"
	require.ErrorIs(t, deks.attach(r), errBundle)
	raw := `{"format":"iot-dek-store-v1","deks":[{"tenantId":"other"},{"tenantId":"platform","version":1}]}`
	require.NoError(t, json.Unmarshal([]byte(raw), &deks))
	require.ErrorIs(t, deks.attach(r), errBundle)
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	_, err = r.envelope(t.Context(), crypto.NewLocalKMS(ring), clock.Real())
	require.ErrorIs(t, err, errBundle)
	_, err = r.verifyChain(clock.Real().Now(), nil)
	require.ErrorIs(t, err, errBundle)
}
