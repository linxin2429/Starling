package credfile

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json/v2"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func metadata() (provision.Metadata, provision.Credential) {
	p := provision.Product{
		Key: scenario.Key{Tenant: "a", Product: "json4", Auth: "secret"}, TenantID: idgen.NewString(),
		ProductID: idgen.NewString(), ProductKey: "abcdefgh", Profile: "json4", DebounceMS: 5000,
	}
	return provision.Metadata{Tag: "p2", Products: []provision.Product{p}},
		provision.Credential{ProductID: p.ProductID, DeviceID: idgen.NewString(), DeviceName: "p2-name", Auth: p.Auth, Secret: strings.Repeat("a", 32)}
}

func TestSampleThreshold(t *testing.T) {
	meta, _ := metadata()
	p := &meta.Products[0]
	p.Profile = "json2"
	require.False(t, validProduct(p))
	p.LateThresholdMS = scenario.SampleThreshold.Milliseconds()
	require.True(t, validProduct(p))
}

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "creds", "devices")
	_, err := Open(path, false)
	require.ErrorIs(t, err, os.ErrNotExist)
	s, err := Open(path, true)
	require.NoError(t, err)
	c, err := s.Load()
	require.NoError(t, err)
	require.Empty(t, c.Meta.Tag)
	_, err = Open(path, true)
	require.Error(t, err)
	m, d := metadata()
	require.NoError(t, s.Commit(m))
	require.Error(t, s.Append([]provision.Credential{{}}))
	require.NoError(t, s.Append([]provision.Credential{d}))
	_, err = s.file.WriteString("{")
	require.NoError(t, err)
	c, err = s.Load()
	require.NoError(t, err)
	require.Equal(t, []provision.Credential{d}, c.Devices[d.ProductID])
	m.Complete = true
	require.NoError(t, s.Commit(m))
	require.NoError(t, s.Close())
	for _, name := range []string{path, path + ".meta.json"} {
		info, statErr := os.Stat(name)
		require.NoError(t, statErr)
		require.Equal(t, os.FileMode(0o600), info.Mode())
	}
	s, err = Open(path, false)
	require.NoError(t, err)
	c, err = s.Load()
	require.NoError(t, err)
	require.Equal(t, m, c.Meta)
	require.ErrorIs(t, s.Append(nil), os.ErrPermission)
	require.ErrorIs(t, s.SavePair(&d, nil, nil), os.ErrPermission)
	require.ErrorIs(t, s.Commit(m), os.ErrPermission)
	require.NoError(t, s.Close())
}

func TestFailClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "devices")
	require.NoError(t, os.WriteFile(path, []byte("no metadata"), 0o600))
	s, err := Open(path, true)
	require.NoError(t, err)
	_, err = s.Load()
	require.Error(t, err)
	m, d := metadata()
	m.Complete = true
	require.NoError(t, s.Commit(m))
	_, err = s.Load()
	require.Error(t, err)
	require.NoError(t, s.file.Truncate(0))
	require.NoError(t, s.Append([]provision.Credential{d, d}))
	_, err = s.Load()
	require.ErrorContains(t, err, "重复")
	require.NoError(t, s.file.Truncate(0))
	_, err = s.file.WriteString(d.Secret + "\n")
	require.NoError(t, err)
	_, err = s.Load()
	require.Error(t, err)
	require.NotContains(t, err.Error(), d.Secret)
	require.NoError(t, s.Close())
	require.NoError(t, os.Symlink("devices", path+".link"))
	_, err = Open(path+".link", false)
	require.Error(t, err)
	require.NoError(t, os.Chmod(path, 0o640))
	_, err = Open(path, false)
	require.Error(t, err)
}

func certPair(t *testing.T) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	raw, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "abcdefgh.p2-name"},
		NotBefore: time.Unix(10, 0), NotAfter: time.Unix(1000, 0),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: raw})
}

func TestPair(t *testing.T) {
	path := filepath.Join(t.TempDir(), "devices")
	s, err := Open(path, true)
	require.NoError(t, err)
	defer s.Close()
	m, d := metadata()
	d.Auth, d.Secret = "x509", ""
	m.Products[0].Auth = ""
	cert, key := certPair(t)
	require.Error(t, s.SavePair(&provision.Credential{}, cert, key))
	require.Error(t, s.SavePair(&d, cert, nil))
	require.NoError(t, s.SavePair(&d, cert, key))
	require.Error(t, s.SavePair(&d, cert, key))
	require.NoError(t, s.Commit(m))
	require.NoError(t, s.Append([]provision.Credential{d}))
	c, err := s.Load()
	require.NoError(t, err)
	require.Equal(t, "x509", c.Meta.Products[0].Auth)
	_, err = s.Pair(&d)
	require.NoError(t, err)
	require.NoError(t, s.CheckCertificate(&d, "abcdefgh", time.Unix(100, 0)))
	require.Error(t, s.CheckCertificate(&d, "wrong-pk", time.Unix(100, 0)))
	require.Error(t, s.CheckCertificate(&d, "abcdefgh", time.Unix(1010, 0)))
	require.Error(t, s.CheckCertificate(&d, "abcdefgh", time.Unix(9, 0)))
	d.KeyPath = "../out"
	require.Error(t, s.CheckCertificate(&d, "abcdefgh", time.Unix(100, 0)))
	_, err = s.Pair(&d)
	require.Error(t, err)
	d.CertPath = "/elsewhere"
	_, err = s.Pair(&d)
	require.Error(t, err)
	b, err := json.Marshal(d)
	require.NoError(t, err)
	idx, err := productIndex(&m)
	require.NoError(t, err)
	_, err = readDevice(b, idx)
	require.Error(t, err)
	idx[d.ProductID].Auth = "secret"
	_, err = readDevice(b, idx)
	require.Error(t, err)
	_, err = readDevice(b, nil)
	require.Error(t, err)
}

func TestMetadata(t *testing.T) {
	m, _ := metadata()
	invalid := m.Products[0]
	invalid.Profile = "raw4"
	require.False(t, validProduct(&invalid))
	invalid.ScriptVersion = 1
	require.True(t, validProduct(&invalid))
	invalid.TenantID = "00000000-0000-0000-0000-000000000000"
	require.False(t, validProduct(&invalid))
	m.Products = append(m.Products, m.Products[0])
	_, err := productIndex(&m)
	require.Error(t, err)
	m.Products[0].DebounceMS = -1
	_, err = productIndex(&m)
	require.Error(t, err)
	m.Tag = ""
	_, err = productIndex(&m)
	require.Error(t, err)
}
