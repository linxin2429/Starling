package data

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

const testCN = "a1B2c3D4e5F.pump-001"

func pemCSR(der []byte) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}))
}

func ecKey(t testing.TB, curve elliptic.Curve) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	require.NoError(t, err)
	return key
}

func requestDER(t testing.TB, key crypto.Signer, tpl *x509.CertificateRequest) []byte {
	t.Helper()
	der, err := x509.CreateCertificateRequest(rand.Reader, tpl, key)
	require.NoError(t, err)
	return der
}

func TestCSRPolicy(t *testing.T) {
	t.Parallel()
	key := ecKey(t, elliptic.P256())
	req := &x509.CertificateRequest{Subject: pkix.Name{CommonName: testCN}}
	der := requestDER(t, key, req)
	valid := pemCSR(der)
	bad := append([]byte(nil), der...)
	bad[len(bad)-1] ^= 1
	raw, err := asn1.Marshal(pkix.RDNSequence{
		{{Type: asn1.ObjectIdentifier{2, 5, 4, 3}, Value: "other"}},
		{{Type: asn1.ObjectIdentifier{2, 5, 4, 3}, Value: testCN}},
	})
	require.NoError(t, err)
	duplicate := requestDER(t, key, &x509.CertificateRequest{RawSubject: raw})
	p384 := requestDER(t, ecKey(t, elliptic.P384()), req)
	for _, tc := range []struct{ name, input string }{
		{"empty", ""},
		{"garbage", "malformed"},
		{"label", strings.ReplaceAll(valid, "CERTIFICATE REQUEST", "NEW CERTIFICATE REQUEST")},
		{"prefix", "garbage\n" + valid},
		{"suffix", valid + "garbage"},
		{"multi", valid + valid},
		{"tooBig", strings.Repeat(" ", 16385) + valid},
		{"wrongSignature", pemCSR(bad)},
		{"duplicatedCN", pemCSR(duplicate)},
		{"curve", pemCSR(p384)},
		{"header", strings.Replace(valid, "-----\n", "-----\nComment: other\n\n", 1)},
		{"damagedFirst", "-----BEGIN CERTIFICATE REQUEST-----\nx\n" + valid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, err := csrKey(tc.input, testCN)
			require.ErrorIs(t, err, biz.ErrCSR)
			assert.Nil(t, k)
		})
	}
	_, err = csrKey(valid, "a1B2c3D4e5F.Pump-001")
	require.ErrorIs(t, err, biz.ErrCSR)
	k, err := csrKey(valid, testCN)
	require.NoError(t, err)
	require.True(t, key.PublicKey.Equal(k))
	assert.False(t, allowedKey(nil))
	assert.False(t, allowedSignature(x509.SHA1WithRSA))
	for _, n := range []int{1024, 2047, 2048, 4096, 4097} {
		k := &rsa.PublicKey{N: new(big.Int).Lsh(big.NewInt(1), uint(n-1)), E: 65537}
		assert.Equal(t, n >= 2048 && n <= 4096, allowedKey(k))
	}
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	req.SignatureAlgorithm = x509.SHA256WithRSAPSS
	k, err = csrKey(pemCSR(requestDER(t, rsaKey, req)), testCN)
	require.NoError(t, err)
	assert.True(t, rsaKey.PublicKey.Equal(k))
}

func TestIgnoreUntrustedExtensions(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	ca := ecKey(t, elliptic.P256())
	issuer := &signer{
		ca: &caRow{ID: idgen.New()}, key: ca,
		cert: &x509.Certificate{
			SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "intermediate"},
			NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), PublicKey: ca.Public(),
			SubjectKeyId: []byte{1, 2}, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			IsCA: true, BasicConstraintsValid: true,
		},
	}
	key := ecKey(t, elliptic.P256())
	der := requestDER(t, key, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: testCN, Organization: []string{"foreign"}}, DNSNames: []string{"foreign.example"},
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 19}, Critical: true, Value: []byte{48, 3, 1, 1, 255}}},
	})
	pub, err := csrKey(pemCSR(der), testCN)
	require.NoError(t, err)
	issued, err := issuer.issue(testCN, pub, now, time.Hour)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(singlePEM([]byte(issued.PEM), "CERTIFICATE"))
	require.NoError(t, err)
	assert.False(t, cert.IsCA)
	assert.Empty(t, cert.Subject.Organization)
	assert.Empty(t, cert.DNSNames)
	assert.True(t, cert.NotBefore.Equal(issuer.cert.NotBefore))
	assert.True(t, cert.NotAfter.Equal(issuer.cert.NotAfter))
	assert.Equal(t, x509.KeyUsageDigitalSignature, cert.KeyUsage)
	assert.Equal(t, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, cert.ExtKeyUsage)
	_, err = issuer.issue(testCN, pub, now, time.Hour+time.Second)
	require.ErrorIs(t, err, biz.ErrValidity)
	list, err := issuer.signList(nil, now.Add(45*time.Minute))
	require.NoError(t, err)
	assert.True(t, list.NextUpdate.Equal(issuer.cert.NotAfter))
	issuer.ca.CRLNumber = math.MaxInt64
	_, err = issuer.signList(nil, now)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestFullListOrFailure(t *testing.T) {
	t.Parallel()
	_, err := entriesFor(make([]revocation, maxRevoked+1))
	require.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
	for _, serial := range []string{"", "invalid", "-1", "0"} {
		_, err = entriesFor([]revocation{{SerialNumber: serial}})
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
}

func FuzzCSR(f *testing.F) {
	key := ecKey(f, elliptic.P256())
	valid := requestDER(f, key, &x509.CertificateRequest{Subject: pkix.Name{CommonName: testCN}})
	f.Add(string(valid), true)
	f.Add(pemCSR(valid), false)
	f.Add("", false)
	f.Add("-----BEGIN CERTIFICATE REQUEST-----", false)
	f.Fuzz(func(t *testing.T, input string, der bool) {
		if der {
			input = pemCSR([]byte(input))
		}
		pub, err := csrKey(input, testCN)
		if err != nil {
			require.ErrorIs(t, err, biz.ErrCSR)
			require.Nil(t, pub)
			return
		}
		require.True(t, allowedKey(pub))
		req, err := x509.ParseCertificateRequest(singlePEM([]byte(input), "CERTIFICATE REQUEST"))
		require.NoError(t, err)
		require.Equal(t, testCN, req.Subject.CommonName)
		require.NoError(t, req.CheckSignature())
	})
}
