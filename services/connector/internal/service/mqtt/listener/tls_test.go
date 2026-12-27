package listener

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/services/connector/conf"
)

type fixture struct {
	ca               *x509.Certificate
	authority        *ecdsa.PrivateKey
	trust, cert, key []byte
	client           tls.Certificate
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	start := time.Now().Add(-time.Hour)
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Connector Test CA"},
		NotBefore: start, NotAfter: start.Add(24 * time.Hour), BasicConstraintsValid: true,
		IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	require.NoError(t, err)
	f.ca, err = x509.ParseCertificate(der)
	require.NoError(t, err)
	f.authority = key
	f.trust = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	f.cert, f.key = f.issue(t, 2, x509.ExtKeyUsageServerAuth, elliptic.P256())
	cert, priv := f.issue(t, 3, x509.ExtKeyUsageClientAuth, elliptic.P256())
	f.client, err = tls.X509KeyPair(cert, priv)
	require.NoError(t, err)
	return f
}

func (f *fixture) issue(t *testing.T, id int64, usage x509.ExtKeyUsage, curve elliptic.Curve) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(id), DNSNames: []string{"mqtt.example"}, Subject: pkix.Name{CommonName: "mqtt.example"},
		NotBefore: f.ca.NotBefore, NotAfter: f.ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, f.ca, &key.PublicKey, f.authority)
	require.NoError(t, err)
	body, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: body})
}

func (f *fixture) deploy(t *testing.T) conf.TLS {
	t.Helper()
	dir := t.TempDir()
	files := conf.TLS{CertPath: filepath.Join(dir, "tls.crt"), KeyPath: filepath.Join(dir, "tls.key"), ClientCAPath: filepath.Join(dir, "ca.crt")}
	for file, data := range map[string][]byte{files.CertPath: f.cert, files.KeyPath: f.key, files.ClientCAPath: f.trust} {
		require.NoError(t, os.WriteFile(file, data, 0o600))
	}
	return files
}

func (f *fixture) settings(client bool) *tls.Config {
	pool := x509.NewCertPool()
	pool.AddCert(f.ca)
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "mqtt.example", RootCAs: pool}
	if client {
		cfg.Certificates = []tls.Certificate{f.client}
	}
	return cfg
}

func tlsDial(t *testing.T, s *Server, cfg *tls.Config) *tls.Conn {
	t.Helper()
	c := tls.Client(tcpDial(t, s.Addr("tls")), cfg)
	require.NoError(t, c.HandshakeContext(t.Context()))
	return c
}

func TestOptionalVerifiedChain(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	cfg := config()
	cfg.MQTT.TLSAddr = localhost
	cfg.MQTT.TLS = f.deploy(t)
	calls := make(chan session, 4)
	s := newServer(cfg, clock.Real(), echo(calls))
	s.SetSecretPolicy(conf.SecretPolicy())
	start(t, s)
	for _, present := range []bool{false, true} {
		conn := tlsDial(t, s, f.settings(present))
		request := receive(t, calls)
		require.Equal(t, "tls", request.transport)
		if present {
			require.Len(t, request.chain, 2)
			require.Equal(t, f.client.Certificate[0], request.chain[0].Raw)
			require.True(t, f.ca.Equal(request.chain[1]))
		} else {
			require.Nil(t, request.chain)
		}
		roundtrip(t, conn)
	}
	unknown := newFixture(t)
	bad := f.settings(false)
	bad.MaxVersion = tls.VersionTLS12
	// 强制发送不受信的叶证书，避免客户端因 CA 名单不匹配而回退到无证书握手。
	bad.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &unknown.client, nil }
	denied := tls.Client(tcpDial(t, s.Addr("tls")), bad)
	require.Error(t, denied.HandshakeContext(t.Context()))
	require.Empty(t, calls)
}

func TestHotReloadIsAtomic(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	cfg := config()
	cfg.MQTT.TLSAddr = localhost
	cfg.MQTT.TLS = f.deploy(t)
	clk := clock.NewFake(time.Now())
	calls := make(chan session, 4)
	s := newServer(cfg, clk, echo(calls))
	s.SetSecretPolicy(conf.SecretPolicy())
	stop := start(t, s)
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, time.Second, time.Millisecond)
	one := tlsDial(t, s, f.settings(true))
	roundtrip(t, one)
	check := func(result string, want float64) {
		t.Helper()
		clk.Advance(reloadInterval)
		counter := s.metrics.Reloads.WithLabelValues("tls", result)
		require.Eventually(t, func() bool { return testutil.ToFloat64(counter) == want }, 2*time.Second, time.Millisecond)
	}
	// 只切换证书时与旧私钥不匹配。保留旧配置，恢复完整材料后原子切换。
	next := newFixture(t)
	require.NoError(t, os.WriteFile(cfg.MQTT.TLS.CertPath, next.cert, 0o600))
	check("failed", 1)
	two := tlsDial(t, s, f.settings(false))
	roundtrip(t, two)
	require.NoError(t, os.WriteFile(cfg.MQTT.TLS.KeyPath, next.key, 0o600))
	require.NoError(t, os.WriteFile(cfg.MQTT.TLS.ClientCAPath, next.trust, 0o600))
	check("ok", 1)
	three := tlsDial(t, s, next.settings(true))
	roundtrip(t, three)
	roundtrip(t, one)
	require.NotEqual(t, one.ConnectionState().PeerCertificates[0].Raw, three.ConnectionState().PeerCertificates[0].Raw)
	rejected := tls.Client(tcpDial(t, s.Addr("tls")), f.settings(false))
	require.Error(t, rejected.HandshakeContext(t.Context()))
	stop()
	require.Zero(t, clk.Waiters())
}

func TestCertificateValidation(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	clk := clock.Real()
	files := f.deploy(t)
	cache := certificates{}
	updated, err := cache.reload(files, clk)
	require.NoError(t, err)
	require.True(t, updated)
	before := cache.current.Load()
	updated, err = cache.reload(files, clk)
	require.NoError(t, err)
	require.False(t, updated)
	require.Same(t, before, cache.current.Load())
	for name, data := range map[string][]byte{
		"空信任链":   {},
		"缺失块":    []byte("bad input"),
		"叶证书":    f.cert,
		"混入非法内容": append(f.trust, []byte("not a certificate")...),
		"证书无法解析": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("broken")}),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := deviceCAs(data, nil)
			require.Error(t, err)
		})
	}
	_, err = serverPair(f.cert, f.key, f.ca.NotAfter.Add(time.Minute))
	require.ErrorContains(t, err, "已过期")
	cert, key := f.issue(t, 5, x509.ExtKeyUsageServerAuth, elliptic.P384())
	_, err = serverPair(cert, key, clk.Now())
	require.ErrorContains(t, err, "P-256")
	cert, key = f.issue(t, 6, x509.ExtKeyUsageClientAuth, elliptic.P256())
	_, err = serverPair(cert, key, clk.Now())
	require.ErrorContains(t, err, "证书用途")
	require.NoError(t, os.Remove(files.ClientCAPath))
	_, err = cache.reload(files, clk)
	require.ErrorContains(t, err, "设备 CA")
	require.NoError(t, os.Remove(files.KeyPath))
	_, err = cache.reload(files, clk)
	require.ErrorContains(t, err, "服务端密钥")
	require.Same(t, before, cache.current.Load())
}

func TestServerChainReload(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	files := f.deploy(t)
	clk := clock.Real()
	cache := certificates{}
	write := func(t *testing.T, suffix []byte) {
		t.Helper()
		body := bytes.Join([][]byte{f.cert, suffix}, nil)
		require.NoError(t, os.WriteFile(files.CertPath, body, 0o600))
	}
	write(t, f.trust)
	changed, err := cache.reload(files, clk)
	require.NoError(t, err)
	require.True(t, changed)
	previous := cache.current.Load()
	require.Len(t, previous.Certificates[0].Certificate, 2)
	// 叶证书和私钥始终配对，仅改动后附的签发链。
	for name, invalid := range map[string][]byte{
		"截断 PEM":  f.trust[:len(f.trust)/2],
		"损坏 DER":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("broken")}),
		"签发名称不符":  f.cert,
		"同名不同签发者": newFixture(t).trust,
	} {
		t.Run(name, func(t *testing.T) {
			write(t, invalid)
			updated, err := cache.reload(files, clk)
			require.Error(t, err)
			require.False(t, updated)
			require.Same(t, previous, cache.current.Load())
		})
	}
}

func TestDeviceCARequiresSigningUsage(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.ca.KeyUsage = x509.KeyUsageDigitalSignature
	der, err := x509.CreateCertificate(rand.Reader, f.ca, f.ca, &f.authority.PublicKey, f.authority)
	require.NoError(t, err)
	_, err = deviceCAs(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil)
	require.ErrorContains(t, err, "设备 CA")
}

func TestTLSDenylistOnReload(t *testing.T) {
	t.Parallel()
	initial, next := newFixture(t), newFixture(t)
	original, proposed := initial.deploy(t), next.deploy(t)
	block, _ := pem.Decode(next.key)
	require.NotNil(t, block)
	for name, bytes := range map[string][]byte{"服务端密钥": block.Bytes, "设备 CA": next.ca.Raw} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			policy := pkgconf.SecretPolicy{DenySHA256: []string{fmt.Sprintf("%x", sha256.Sum256(bytes))}}
			cache := certificates{policy: &policy}
			_, err := cache.reload(original, clock.Real())
			require.NoError(t, err)
			before := cache.current.Load()
			_, err = cache.reload(proposed, clock.Real())
			require.ErrorContains(t, err, name)
			require.ErrorContains(t, err, "指纹")
			require.NotContains(t, err.Error(), string(next.key))
			require.Same(t, before, cache.current.Load())
		})
	}
}

func TestCancellationInterruptsTLSHandshake(t *testing.T) {
	t.Parallel()
	c := config()
	c.MQTT.TLSAddr = localhost
	c.MQTT.TLS = newFixture(t).deploy(t)
	s := newServer(c, clock.Real(), func(context.Context, session) error { return nil })
	stop := start(t, s)
	stalled := tcpDial(t, s.Addr("tls"))
	require.Eventually(t, func() bool { return s.ipRate.Len() == 1 }, time.Second, time.Millisecond)
	stop()
	assertClosed(t, stalled)
}
