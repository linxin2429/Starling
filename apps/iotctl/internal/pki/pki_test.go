package pki_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/fsutil"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/pki"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
)

var start = time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)

func newKMS(t *testing.T, primary uint32, keys map[uint32][]byte) crypto.KMS {
	t.Helper()
	kr, err := crypto.NewKeyring(primary, keys)
	require.NoError(t, err)
	return crypto.NewLocalKMS(kr)
}

func shortOptions() pki.Options {
	o := pki.DefaultOptions()
	o.RootValidity = 3650 * 24 * time.Hour
	o.IntermediateValidity = 365 * 24 * time.Hour
	return o
}

func readCert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	block, _ := pem.Decode(data)
	require.NotNil(t, block)
	c, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	return c
}

func levels(rep *pki.Report) map[string]int {
	out := map[string]int{}
	for _, f := range rep.Findings {
		out[f.Level]++
	}
	return out
}

func TestInitAndVerify(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "pki")
	clk := clock.NewFake(start)
	kms := newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()})
	m := pki.NewManager(dir, kms, clk)

	_, err := m.Load()
	require.ErrorIs(t, err, pki.ErrNotInitialized)

	man, err := m.Init(t.Context(), shortOptions())
	require.NoError(t, err)
	require.Len(t, man.CAs, 2)
	root, err := man.Active(pki.KindRoot)
	require.NoError(t, err)
	inter, err := man.Active(pki.KindIntermediate)
	require.NoError(t, err)
	assert.Equal(t, root.ID, root.IssuerID)
	assert.Equal(t, root.ID, inter.IssuerID)

	rootCert := readCert(t, filepath.Join(dir, root.CertFile))
	interCert := readCert(t, filepath.Join(dir, inter.CertFile))
	assert.True(t, rootCert.IsCA)
	assert.Equal(t, -1, rootCert.MaxPathLen, "根 CA 不设路径长度限制")
	assert.True(t, interCert.MaxPathLenZero)
	assert.Equal(t, x509.ECDSA, interCert.PublicKeyAlgorithm)
	assert.Equal(t, "IoT Platform Device CA G1", interCert.Subject.CommonName)
	assert.Equal(t, start.Add(-5*time.Minute), interCert.NotBefore)
	pool := x509.NewCertPool()
	pool.AddCert(rootCert)
	_, err = interCert.Verify(x509.VerifyOptions{Roots: pool, CurrentTime: start})
	require.NoError(t, err)

	for _, f := range []string{root.KeyFile, inter.KeyFile, pki.DEKStoreFile} {
		info, err := os.Stat(filepath.Join(dir, f))
		require.NoError(t, err)
		assert.Equal(t, fsutil.SecretPerm, info.Mode().Perm(), f)
	}
	sealed, err := os.ReadFile(filepath.Join(dir, root.KeyFile))
	require.NoError(t, err)
	assert.NotContains(t, string(sealed), "PRIVATE KEY", "私钥不能以明文落盘")

	_, err = m.Init(t.Context(), shortOptions())
	require.ErrorIs(t, err, fsutil.ErrExists)

	rep, err := m.Verify(t.Context(), 30*24*time.Hour)
	require.NoError(t, err)
	assert.True(t, rep.OK(), "%+v", rep.Findings)
	assert.Zero(t, levels(rep)[pki.LevelWarn])

	// 中间 CA 进入预警窗口
	rep, err = m.Verify(t.Context(), 400*24*time.Hour)
	require.NoError(t, err)
	assert.True(t, rep.OK())
	assert.Equal(t, 1, levels(rep)[pki.LevelWarn])

	// 中间 CA 过期
	clk.Advance(366 * 24 * time.Hour)
	rep, err = pki.NewManager(dir, kms, clk).Verify(t.Context(), 0)
	require.NoError(t, err)
	assert.False(t, rep.OK())
}

func TestRotateAndRewrap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	clk := clock.NewFake(start)
	k1 := crypto.GenerateKey()
	m := pki.NewManager(dir, newKMS(t, 1, map[uint32][]byte{1: k1}), clk)
	_, err := m.Init(ctx, shortOptions())
	require.NoError(t, err)

	clk.Advance(24 * time.Hour)
	inter2, err := m.RotateIntermediate(ctx, shortOptions())
	require.NoError(t, err)
	assert.Equal(t, 2, inter2.Generation)

	root2, inter3, err := m.RotateRoot(ctx, shortOptions())
	require.NoError(t, err)
	assert.Equal(t, 2, root2.Generation)
	assert.Equal(t, root2.ID, inter3.IssuerID)
	man, err := m.Load()
	require.NoError(t, err)
	require.Len(t, man.CrossCerts, 1)
	statuses := map[string]string{}
	for _, ca := range pki.SortedCAs(man) {
		cn, _, _ := strings.Cut(ca.Subject, ",")
		statuses[cn] = ca.Status
	}
	assert.Equal(t, map[string]string{
		"CN=IoT Platform Root CA G1": pki.StatusPrevious, "CN=IoT Platform Root CA G2": pki.StatusActive,
		"CN=IoT Platform Device CA G1": pki.StatusPrevious, "CN=IoT Platform Device CA G2": pki.StatusPrevious,
		"CN=IoT Platform Device CA G3": pki.StatusActive,
	}, statuses)

	// 只信任旧根的设备：由新中间 CA 签发真实的终端证书，只用旧根 + 交叉证书验证
	inter3Cert := readCert(t, filepath.Join(dir, inter3.CertFile))
	crossCert := readCert(t, filepath.Join(dir, man.CrossCerts[0].CertFile))
	leaf := issueLeaf(t, m, inter3Cert, clk.Now())
	verifyLeaf(t, leaf, clk.Now(), []*x509.Certificate{readCert(t, filepath.Join(dir, "root-ca-g1.crt"))},
		inter3Cert, crossCert)
	// 只信任新根的设备
	verifyLeaf(t, leaf, clk.Now(), []*x509.Certificate{readCert(t, filepath.Join(dir, root2.CertFile))}, inter3Cert)

	bundle, err := os.ReadFile(filepath.Join(dir, pki.TrustBundleFile))
	require.NoError(t, err)
	assert.Equal(t, 2, strings.Count(string(bundle), "BEGIN CERTIFICATE"))

	// KEK 轮换：密钥环加入 v2 并设为主版本，Rewrap 后只用 v2 也能解密
	k2 := crypto.GenerateKey()
	rotated := pki.NewManager(dir, newKMS(t, 2, map[uint32][]byte{1: k1, 2: k2}), clk)
	n, err := rotated.Rewrap(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	n, err = rotated.Rewrap(ctx)
	require.NoError(t, err)
	assert.Zero(t, n, "重复执行没有待升级的 DEK")
	rep, err := pki.NewManager(dir, newKMS(t, 2, map[uint32][]byte{2: k2}), clk).Verify(ctx, 0)
	require.NoError(t, err)
	assert.True(t, rep.OK(), "%+v", rep.Findings)

	assert.Contains(t, findingTargets(rep), "终端证书探针（只信任 root G1）")

	// 退役旧根：必须先退役它签发的中间 CA，之后移出信任库，交叉证书给出提示
	require.Error(t, m.Retire(root2.ID), "active 不能退役")
	require.Error(t, m.Retire("missing"))
	oldRootID := mustID(t, man, "CN=IoT Platform Root CA G1")
	err = m.Retire(oldRootID)
	require.ErrorContains(t, err, "intermediate G1", "仍有未退役的中间 CA 由旧根签发")
	require.ErrorContains(t, err, "intermediate G2")
	for _, prefix := range []string{"CN=IoT Platform Device CA G1", "CN=IoT Platform Device CA G2"} {
		require.NoError(t, m.Retire(mustID(t, man, prefix)))
	}
	require.NoError(t, m.Retire(oldRootID))
	bundle, err = os.ReadFile(filepath.Join(dir, pki.TrustBundleFile))
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(string(bundle), "BEGIN CERTIFICATE"))
	rep, err = rotated.Verify(ctx, 0)
	require.NoError(t, err)
	assert.True(t, rep.OK(), "%+v", rep.Findings)
	assert.Equal(t, 1, levels(rep)[pki.LevelWarn], "交叉证书不再需要")
}

// TestRotateRootTwice 连续两次根轮换后，只信任第一代根的设备经两张交叉证书仍能验证最新中间 CA 签发的终端证书。
func TestRotateRootTwice(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	clk := clock.NewFake(start)
	m := pki.NewManager(dir, newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()}), clk)
	_, err := m.Init(ctx, shortOptions())
	require.NoError(t, err)
	_, _, err = m.RotateRoot(ctx, shortOptions())
	require.NoError(t, err)
	clk.Advance(time.Hour)
	_, inter, err := m.RotateRoot(ctx, shortOptions())
	require.NoError(t, err)
	man, err := m.Load()
	require.NoError(t, err)
	require.Len(t, man.CrossCerts, 2)

	interCert := readCert(t, filepath.Join(dir, inter.CertFile))
	leaf := issueLeaf(t, m, interCert, clk.Now())
	intermediates := make([]*x509.Certificate, 0, 1+len(man.CrossCerts))
	intermediates = append(intermediates, interCert)
	for _, cc := range man.CrossCerts {
		intermediates = append(intermediates, readCert(t, filepath.Join(dir, cc.CertFile)))
	}
	for _, root := range []string{"root-ca-g1.crt", "root-ca-g2.crt", "root-ca-g3.crt"} {
		verifyLeaf(t, leaf, clk.Now(), []*x509.Certificate{readCert(t, filepath.Join(dir, root))}, intermediates...)
	}
	rep, err := m.Verify(ctx, 0)
	require.NoError(t, err)
	assert.True(t, rep.OK(), "%+v", rep.Findings)
	targets := findingTargets(rep)
	assert.Contains(t, targets, "终端证书探针（只信任 root G1）")
	assert.Contains(t, targets, "终端证书探针（只信任 root G2）")
}

// issueLeaf 用 inter 对应的 CA 私钥（经 Manager 的信封解密取得）签发一张终端证书。
func issueLeaf(t *testing.T, m *pki.Manager, inter *x509.Certificate, now time.Time) *x509.Certificate {
	t.Helper()
	interKey, err := m.UnsealForTest(t.Context(), inter)
	require.NoError(t, err)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(now.UnixNano()),
		Subject:      pkix.Name{CommonName: "device-001"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, inter, &key.PublicKey, interKey)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return leaf
}

// verifyLeaf 断言终端证书只用 roots 作为信任锚、intermediates 作为中间证书可以验证通过（客户端认证用途）。
func verifyLeaf(t *testing.T, leaf *x509.Certificate, now time.Time, roots []*x509.Certificate,
	intermediates ...*x509.Certificate,
) {
	t.Helper()
	rootPool, interPool := x509.NewCertPool(), x509.NewCertPool()
	for _, c := range roots {
		rootPool.AddCert(c)
	}
	for _, c := range intermediates {
		interPool.AddCert(c)
	}
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots: rootPool, Intermediates: interPool, CurrentTime: now,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	require.NoError(t, err, "信任锚 %s", roots[0].Subject.CommonName)
}

func findingTargets(rep *pki.Report) []string {
	out := make([]string, 0, len(rep.Findings))
	for _, f := range rep.Findings {
		out = append(out, f.Target)
	}
	return out
}

func mustID(t *testing.T, man *pki.Manifest, subjectPrefix string) string {
	t.Helper()
	for i := range man.CAs {
		if strings.HasPrefix(man.CAs[i].Subject, subjectPrefix) {
			return man.CAs[i].ID
		}
	}
	t.Fatalf("找不到 %s", subjectPrefix)
	return ""
}

func TestTamperAndWrongKEK(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	newDir := func(t *testing.T) (string, *pki.Manifest, crypto.KMS) {
		t.Helper()
		dir := t.TempDir()
		kms := newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()})
		man, err := pki.NewManager(dir, kms, clock.NewFake(start)).Init(ctx, shortOptions())
		require.NoError(t, err)
		return dir, man, kms
	}
	tests := []struct {
		name   string
		mutate func(t *testing.T, dir string, man *pki.Manifest)
		other  bool // 使用另一把 KEK
	}{
		{name: "KEK 不匹配", other: true},
		{name: "证书被替换", mutate: func(t *testing.T, dir string, man *pki.Manifest) {
			data, err := os.ReadFile(filepath.Join(dir, man.CAs[1].CertFile))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CAs[0].CertFile), data, 0o644))
		}},
		{name: "sealed 私钥被互换", mutate: func(t *testing.T, dir string, man *pki.Manifest) {
			data, err := os.ReadFile(filepath.Join(dir, man.CAs[1].KeyFile))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CAs[0].KeyFile), data, 0o600))
		}},
		{name: "证书文件缺失", mutate: func(t *testing.T, dir string, man *pki.Manifest) {
			require.NoError(t, os.Remove(filepath.Join(dir, man.CAs[1].CertFile)))
		}},
		{name: "证书不是 PEM", mutate: func(t *testing.T, dir string, man *pki.Manifest) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CAs[0].CertFile), []byte("x"), 0o644))
		}},
		{name: "sealed 私钥格式错误", mutate: func(t *testing.T, dir string, man *pki.Manifest) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CAs[0].KeyFile), []byte(`{"format":"x"}`), 0o600))
		}},
		{name: "sealed 密文编码错误", mutate: func(t *testing.T, dir string, man *pki.Manifest) {
			body := `{"format":"iot-sealed-key-v1","caId":"` + man.CAs[0].ID + `","ciphertext":"***"}`
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CAs[0].KeyFile), []byte(body), 0o600))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir, man, kms := newDir(t)
			if tt.other {
				kms = newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()})
			}
			if tt.mutate != nil {
				tt.mutate(t, dir, man)
			}
			m := pki.NewManager(dir, kms, clock.NewFake(start))
			rep, err := m.Verify(ctx, 0)
			require.NoError(t, err)
			assert.False(t, rep.OK())
			_, err = m.RotateIntermediate(ctx, shortOptions())
			if tt.name != "证书文件缺失" { // 旋转只依赖根 CA
				require.Error(t, err)
			}
		})
	}
}

func TestErrors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	kms := newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()})
	bad := []pki.Options{
		func() pki.Options { o := shortOptions(); o.Organization = ""; return o }(),
		func() pki.Options { o := shortOptions(); o.RootValidity = time.Hour; return o }(),
		func() pki.Options { o := shortOptions(); o.IntermediateValidity = o.RootValidity * 2; return o }(),
	}
	for _, o := range bad {
		_, err := pki.NewManager(t.TempDir(), kms, nil).Init(ctx, o)
		require.Error(t, err)
		_, err = pki.NewManager(t.TempDir(), kms, nil).RotateIntermediate(ctx, o)
		require.Error(t, err)
		_, _, err = pki.NewManager(t.TempDir(), kms, nil).RotateRoot(ctx, o)
		require.Error(t, err)
	}

	_, err := pki.NewManager(t.TempDir(), nil, nil).Init(ctx, shortOptions())
	require.Error(t, err, "未配置 KMS")

	dir := t.TempDir()
	m := pki.NewManager(dir, kms, nil)
	_, err = m.RotateIntermediate(ctx, shortOptions())
	require.ErrorIs(t, err, pki.ErrNotInitialized)
	_, _, err = m.RotateRoot(ctx, shortOptions())
	require.ErrorIs(t, err, pki.ErrNotInitialized)
	_, err = m.Rewrap(ctx)
	require.ErrorIs(t, err, pki.ErrNotInitialized)
	_, err = m.Verify(ctx, 0)
	require.ErrorIs(t, err, pki.ErrNotInitialized)
	require.ErrorIs(t, m.Retire("x"), pki.ErrNotInitialized)

	_, err = m.Init(ctx, shortOptions())
	require.NoError(t, err)
	for name, body := range map[string]string{
		pki.DEKStoreFile: `{"format":"x"}`,
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600))
	}
	_, err = m.RotateIntermediate(ctx, shortOptions())
	require.Error(t, err, "DEK 存储格式错误")
	require.NoError(t, os.WriteFile(filepath.Join(dir, pki.DEKStoreFile),
		[]byte(`{"format":"iot-dek-store-v1","deks":[{"tenantId":"platform","version":1,"wrapped":"***"}]}`), 0o600))
	_, err = m.RotateIntermediate(ctx, shortOptions())
	require.Error(t, err, "wrapped DEK 编码错误")

	require.NoError(t, os.WriteFile(filepath.Join(dir, pki.ManifestFile), []byte(`{"format":"x"}`), 0o644))
	_, err = m.Load()
	require.Error(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, pki.ManifestFile), []byte(`{`), 0o644))
	_, err = m.Load()
	require.Error(t, err)

	empty := &pki.Manifest{}
	_, err = empty.Active(pki.KindRoot)
	require.Error(t, err)
}

func TestVerifyCrossAndBundle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tests := []struct {
		name   string
		mutate func(t *testing.T, dir string, man *pki.Manifest)
	}{
		{"交叉证书缺失", func(t *testing.T, dir string, man *pki.Manifest) {
			require.NoError(t, os.Remove(filepath.Join(dir, man.CrossCerts[0].CertFile)))
		}},
		{"交叉证书不是 PEM", func(t *testing.T, dir string, man *pki.Manifest) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CrossCerts[0].CertFile), []byte("x"), 0o644))
		}},
		{"交叉证书被替换", func(t *testing.T, dir string, man *pki.Manifest) {
			data, err := os.ReadFile(filepath.Join(dir, "root-ca-g2.crt"))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CrossCerts[0].CertFile), data, 0o644))
		}},
		{"交叉证书解析失败", func(t *testing.T, dir string, man *pki.Manifest) {
			body := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("bad")})
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.CrossCerts[0].CertFile), body, 0o644))
		}},
		{"信任库缺失", func(t *testing.T, dir string, _ *pki.Manifest) {
			require.NoError(t, os.Remove(filepath.Join(dir, pki.TrustBundleFile)))
		}},
		{"信任库不含当前根", func(t *testing.T, dir string, _ *pki.Manifest) {
			data, err := os.ReadFile(filepath.Join(dir, "root-ca-g1.crt"))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, pki.TrustBundleFile), data, 0o644))
		}},
		{"证书链缺失", func(t *testing.T, dir string, _ *pki.Manifest) {
			require.NoError(t, os.Remove(filepath.Join(dir, pki.ChainFile)))
		}},
		{"证书链为空", func(t *testing.T, dir string, _ *pki.Manifest) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, pki.ChainFile), nil, 0o644))
		}},
		{"证书链顺序颠倒", func(t *testing.T, dir string, _ *pki.Manifest) {
			writeConcat(t, dir, pki.ChainFile, "root-ca-g2.crt", "intermediate-ca-g2.crt")
		}},
		{"证书链只有中间 CA", func(t *testing.T, dir string, _ *pki.Manifest) {
			writeConcat(t, dir, pki.ChainFile, "intermediate-ca-g2.crt")
		}},
		{"证书链与清单不同步", func(t *testing.T, dir string, _ *pki.Manifest) {
			writeConcat(t, dir, pki.ChainFile, "intermediate-ca-g1.crt", "root-ca-g1.crt")
		}},
		{"证书链含非证书块", func(t *testing.T, dir string, _ *pki.Manifest) {
			writeConcat(t, dir, pki.ChainFile, "intermediate-ca-g2.crt", "root-ca-g2.crt")
			f, err := os.OpenFile(filepath.Join(dir, pki.ChainFile), os.O_APPEND|os.O_WRONLY, 0)
			require.NoError(t, err)
			_, err = f.Write(pem.EncodeToMemory(&pem.Block{Type: "EC PARAMETERS", Bytes: []byte{1}}))
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
		{"证书链证书无法解析", func(t *testing.T, dir string, _ *pki.Manifest) {
			body := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("bad")})
			require.NoError(t, os.WriteFile(filepath.Join(dir, pki.ChainFile), body, 0o644))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			m := pki.NewManager(dir, newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()}), clock.NewFake(start))
			_, err := m.Init(ctx, shortOptions())
			require.NoError(t, err)
			_, _, err = m.RotateRoot(ctx, shortOptions())
			require.NoError(t, err)
			man, err := m.Load()
			require.NoError(t, err)
			tt.mutate(t, dir, man)
			rep, err := m.Verify(ctx, 0)
			require.NoError(t, err)
			assert.False(t, rep.OK(), "%+v", rep.Findings)
		})
	}
}

func TestUnwritableDir(t *testing.T) {
	t.Parallel()
	blocker := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	kms := newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()})
	_, err := pki.NewManager(filepath.Join(blocker, "pki"), kms, nil).Init(t.Context(), shortOptions())
	require.Error(t, err)
}

func writeConcat(t *testing.T, dir, dst string, files ...string) {
	t.Helper()
	var out []byte
	for _, f := range files {
		data, err := os.ReadFile(filepath.Join(dir, f))
		require.NoError(t, err)
		out = append(out, data...)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, dst), out, 0o644))
}

// TestRetryAfterFailure 操作中途失败时回滚本次写出的文件，清单保持不变，排除故障后同一代数可以直接重试。
func TestRetryAfterFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	m := pki.NewManager(dir, newKMS(t, 1, map[uint32][]byte{1: crypto.GenerateKey()}), clock.NewFake(start))
	_, err := m.Init(ctx, shortOptions())
	require.NoError(t, err)
	manifest := func() []byte {
		data, err := os.ReadFile(filepath.Join(dir, pki.ManifestFile))
		require.NoError(t, err)
		return data
	}
	assertAbsent := func(files ...string) {
		t.Helper()
		for _, f := range files {
			assert.NoFileExists(t, filepath.Join(dir, f))
		}
	}
	before := manifest()

	// 残留的证书文件：sealed 私钥已写出，写证书时失败 → 私钥被回滚
	orphan := filepath.Join(dir, "intermediate-ca-g2.crt")
	require.NoError(t, os.WriteFile(orphan, []byte("orphan"), 0o644))
	_, err = m.RotateIntermediate(ctx, shortOptions())
	require.ErrorIs(t, err, fsutil.ErrExists)
	assert.ErrorContains(t, err, "残留")
	assert.NotContains(t, err.Error(), "--force")
	assertAbsent("intermediate-ca-g2.key.sealed")
	assert.Equal(t, before, manifest())
	require.NoError(t, os.Remove(orphan))
	_, err = m.RotateIntermediate(ctx, shortOptions())
	require.NoError(t, err)

	// 残留的交叉证书：新根的证书与私钥被回滚
	before = manifest()
	orphan = filepath.Join(dir, "cross-root-g2-by-g1.crt")
	require.NoError(t, os.WriteFile(orphan, []byte("orphan"), 0o644))
	_, _, err = m.RotateRoot(ctx, shortOptions())
	require.ErrorIs(t, err, fsutil.ErrExists)
	assertAbsent("root-ca-g2.crt", "root-ca-g2.key.sealed", "intermediate-ca-g3.crt")
	assert.Equal(t, before, manifest())
	require.NoError(t, os.Remove(orphan))

	// 提交阶段失败（证书链路径被目录占用）：本次写出的文件全部回滚
	chain := filepath.Join(dir, pki.ChainFile)
	require.NoError(t, os.Rename(chain, chain+".bak"))
	require.NoError(t, os.MkdirAll(filepath.Join(chain, "x"), 0o700))
	_, _, err = m.RotateRoot(ctx, shortOptions())
	require.Error(t, err)
	assertAbsent("root-ca-g2.crt", "root-ca-g2.key.sealed", "cross-root-g2-by-g1.crt",
		"intermediate-ca-g3.crt", "intermediate-ca-g3.key.sealed")
	assert.Equal(t, before, manifest())
	require.NoError(t, os.RemoveAll(chain))
	require.NoError(t, os.Rename(chain+".bak", chain))

	_, _, err = m.RotateRoot(ctx, shortOptions())
	require.NoError(t, err)
	rep, err := m.Verify(ctx, 0)
	require.NoError(t, err)
	assert.True(t, rep.OK(), "%+v", rep.Findings)
}
