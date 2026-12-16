package conf_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestStrictSecretEnvironment(t *testing.T) {
	t.Parallel()
	for _, env := range []string{app.EnvDev, app.EnvTest, app.EnvStaging, app.EnvProd} {
		t.Run(env, func(t *testing.T) {
			t.Parallel()
			cfg := allInOneConfig{Device: &withAppConfig{App: app.DefaultConfig("device")}}
			err := conf.Load(&cfg, conf.WithEnvPrefix("IOT_T_"),
				environ("IOT_T_DEVICE__APP__ENV="+env, "IOT_T_DEVICE__DB__PASSWORD="+strong("device"),
					"IOT_T_RULE__DB__PASSWORD=postgres"))
			assert.Equal(t, env == app.EnvProd, cfg.Device.App.IsProd())
			if env == app.EnvDev || env == app.EnvTest {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "rule.db.password")
			assert.NotContains(t, err.Error(), "postgres")
		})
	}
}

func TestStrictSecretCollections(t *testing.T) {
	t.Parallel()
	cfg := struct {
		Services []map[string]*app.Config
		NATS     mq.Config
	}{
		Services: []map[string]*app.Config{{"missing": nil, "iam": {Env: app.EnvStaging}}},
		NATS:     mq.Config{Servers: []string{"nats://n1:4222", "nats://dev-token@n2:4222", "nats://u:postgres@n3:4222"}},
	}
	err := conf.Load(&cfg)
	require.ErrorContains(t, err, "预发布环境密钥检查未通过")
	assert.Contains(t, err.Error(), "nats.servers.1")
	assert.Contains(t, err.Error(), "nats.servers.2")
	assert.NotContains(t, err.Error(), "dev-token")
	assert.NotContains(t, err.Error(), "postgres")
}

func TestFingerprintInjection(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	password := strong("new local password")
	hash := strings.ToUpper(strong(password))
	other := strong("another local password")
	file := writeFile(t, dir, "deny", hash+"\r\n"+strong(other)+"\n")
	secret := writeFile(t, dir, "password", password+"\r\n")
	var cfg withAppConfig
	err := conf.Load(&cfg, conf.WithEnvPrefix("IOT_T_"),
		environ("IOT_T_APP__ENV=staging", "IOT_T_APP__DEV_SECRET_SHA256_FILE="+file,
			"IOT_T_DB__PASSWORD_FILE="+secret, "IOT_T_DB__PASSWORD="+strong("override"),
			"IOT_T_APP__DEV_SECRET_SHA256="+strong("override")))
	require.ErrorContains(t, err, "db.password: 命中禁止使用的密钥指纹")
	assert.NotContains(t, err.Error(), password)
	assert.NotContains(t, err.Error(), hash)
	cfg.DB.Password = other
	require.ErrorContains(t, conf.CheckSecrets(cfg, conf.SecretPolicy{}), "指纹")
	cfg.DB.Password = strong("fresh")
	require.NoError(t, conf.CheckSecrets(cfg, conf.SecretPolicy{}))
	// 后续选项和部署清单都只能追加指纹，不能替换服务的静态策略。
	require.ErrorContains(t, conf.Load(&cfg,
		conf.WithSecretPolicy(conf.SecretPolicy{DenySHA256: []string{strong(cfg.DB.Password)}}),
		conf.WithSecretPolicy(conf.SecretPolicy{DenySHA256: []string{strong("new")}})), "指纹")
	for _, bad := range []string{"", "  \r\n", strong("another") + "\nnever-echo-this"} {
		path := writeFile(t, dir, "invalid", bad)
		err = conf.Load(&cfg, conf.WithEnvPrefix("IOT_T_"), environ("IOT_T_APP__DEV_SECRET_SHA256_FILE="+path))
		require.ErrorContains(t, err, "dev_secret_sha256")
		assert.NotContains(t, err.Error(), "never-echo-this")
	}
}

func testCA(t *testing.T, org string) (*x509.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{Organization: []string{org}},
		NotBefore: start, NotAfter: start.AddDate(10, 0, 0),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestCATrustBundle(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	bad, blocked := testCA(t, "Old development CA")
	_, marked := testCA(t, "Starling Local Development")
	fresh, allowed := testCA(t, "Staging CA")
	policy := conf.SecretPolicy{DenySHA256: []string{strong(string(bad.Raw))}}
	require.NoError(t, policy.CheckCA(fresh))
	require.ErrorContains(t, policy.CheckCA(bad), "禁用指纹")
	require.ErrorContains(t, (conf.SecretPolicy{DenySHA256: []string{"invalid"}}).CheckCA(fresh), "dev_secret_sha256")
	for _, tc := range []struct{ name, content, problem string }{
		{"allowed", allowed, ""},
		{"blocked", allowed + blocked, "禁用指纹"},
		{"marked", marked + allowed, "本地开发标记"},
		{"bad", "-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----\n", "证书格式非法"},
		{"other", "-----BEGIN TEXT-----\nYQ==\n-----END TEXT-----\n", "不含证书"},
		{"missing", "", "无法读取"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := mq.DefaultConfig()
			cfg.TLS.CAPath = filepath.Join(dir, tc.name)
			if tc.content != "" {
				writeFile(t, dir, tc.name, tc.content)
			}
			err := conf.CheckSecrets(cfg, policy)
			if tc.problem == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.problem)
			assert.Contains(t, err.Error(), "tls.ca_path")
			assert.NotContains(t, err.Error(), "CERTIFICATE")
			assert.NotContains(t, err.Error(), dir)
		})
	}
}

func TestReferencedCredential(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mount := filepath.Join(dir, "volume")
	data := filepath.Join(mount, "..data")
	require.NoError(t, os.MkdirAll(data, 0o700))
	key := strong("rotated token")
	writeFile(t, data, "token", key+"\n")
	link := filepath.Join(mount, "token")
	require.NoError(t, os.Symlink("..data/token", link))
	cfg := crypto.TransitConfig{TokenFile: link}
	require.NoError(t, conf.CheckSecrets(cfg, conf.SecretPolicy{}))
	err := conf.CheckSecrets(cfg, conf.SecretPolicy{DenySHA256: []string{strong(key)}})
	require.ErrorContains(t, err, "token_file: 命中禁止使用的密钥指纹")
	assert.NotContains(t, err.Error(), key)
	assert.NotContains(t, err.Error(), dir)
	writeFile(t, data, "token", " \r\n")
	require.ErrorContains(t, conf.CheckSecrets(cfg, conf.SecretPolicy{}), "密钥为空")
	writeFile(t, dir, "outside", strong("outside"))
	cfg.TokenFile = filepath.Join(mount, "outside")
	require.NoError(t, os.Symlink("../outside", cfg.TokenFile))
	require.ErrorContains(t, conf.CheckSecrets(cfg, conf.SecretPolicy{}), "无法读取凭据文件")
	cfg.TokenFile = filepath.Join(mount, "missing", "token")
	require.ErrorContains(t, conf.CheckSecrets(cfg, conf.SecretPolicy{}), "无法读取凭据文件")
}

// TestFixedDevKeyrings 逐项核对固定 KEK 的原始字节指纹，避免通过重编号和跨服务复用绕过。
func TestFixedDevKeyrings(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../deploy/compose/.env.example")
	require.NoError(t, err)
	found := 0
	for line := range strings.Lines(string(data)) {
		name, ring, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok || !strings.HasSuffix(name, "_KEK") {
			continue
		}
		found++
		_, raw, ok := strings.Cut(ring, ":")
		require.True(t, ok)
		cfg := crypto.LocalKMSConfig{Primary: 2, Keys: crypto.FormatKeyringEntry(2, crypto.GenerateKey()) + ", 7: " + raw}
		_, err = crypto.ParseKeyring(cfg.Primary, cfg.Keys)
		require.NoError(t, err)
		err = conf.CheckSecrets(cfg, conf.SecretPolicy{})
		require.ErrorContains(t, err, "keys: 命中禁止使用的密钥指纹", name)
		assert.NotContains(t, err.Error(), raw)
	}
	require.Positive(t, found)
}

func runRegistration(t *testing.T, dir string) error {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", "deploy/compose/register-dev-secrets.sh", dir)
	cmd.Dir = "../.."
	return cmd.Run()
}

func TestRegisterDevelopmentMaterials(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keys := filepath.Join(dir, "keys")
	pki := filepath.Join(dir, "pki")
	ca := filepath.Join(pki, "ca")
	require.NoError(t, os.MkdirAll(ca, 0o700))
	require.NoError(t, os.MkdirAll(keys, 0o700))
	pair, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := pair.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(pair.Public().Key)
	require.NoError(t, err)
	privPath := writeFile(t, keys, "iamdev1.key", string(priv))
	writeFile(t, keys, "iamdev1.pub", string(pub))
	devKEK := crypto.GenerateKey()
	writeFile(t, pki, "kek.keys", crypto.FormatKeyringEntry(1, devKEK)+"\n")
	password := crypto.RandomToken(32)
	writeFile(t, pki, "pg_importer_password", password)
	dataPassword := crypto.RandomToken(32)
	writeFile(t, dir, "nats-data-api.env", "IOT_NATS_DATA_API_PASSWORD="+dataPassword+"\n")
	root, rootPEM := testCA(t, "Root")
	intermediate, intermediatePEM := testCA(t, "Intermediate")
	writeFile(t, ca, "root-ca-g1.crt", rootPEM)
	writeFile(t, ca, "intermediate-ca-g1.crt", intermediatePEM)
	require.NoError(t, runRegistration(t, dir))
	path := filepath.Join(dir, "dev-secret.sha256")
	first, err := os.ReadFile(path)
	require.NoError(t, err)
	privBlock, _ := pem.Decode(priv)
	pubBlock, _ := pem.Decode(pub)
	assert.ElementsMatch(t, []string{
		strong(string(root.Raw)), strong(string(intermediate.Raw)), strong(string(privBlock.Bytes)),
		strong(string(pubBlock.Bytes)), strong(string(devKEK)), strong(crypto.FormatKeyringEntry(1, devKEK)),
		strong(password), strong(dataPassword),
	}, strings.Fields(string(first)))
	marked, err := os.ReadFile(privPath)
	require.NoError(t, err)
	_, err = authn.ParseSigningKeyPEM("", marked)
	require.NoError(t, err, "标记后的本地密钥仍可正常用于开发")
	require.ErrorContains(t, conf.CheckSecrets(authn.KeyConfig{PrivateKey: string(marked)}, conf.SecretPolicy{}), "指纹")
	require.NoError(t, runRegistration(t, dir))
	again, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, first, again)
	writeFile(t, pki, "kek.keys", crypto.FormatKeyringEntry(2, crypto.GenerateKey()))
	require.NoError(t, runRegistration(t, dir))
	checkRegisteredMaterials(t, path, string(priv), string(pub), devKEK, root, intermediate)
	writeFile(t, dir, "dev-secret.sha256", "invalid\n")
	require.Error(t, runRegistration(t, dir))
}

func checkRegisteredMaterials(t *testing.T, path, privateKey, publicKey string, oldKEK []byte, certs ...*x509.Certificate) {
	t.Helper()
	cfg := struct {
		App  app.Config
		Keys map[string]authn.KeyConfig
		KMS  crypto.KMSConfig
	}{
		Keys: map[string]authn.KeyConfig{
			"other":   {PrivateKey: strings.ReplaceAll(privateKey, "\n", "\r\n")},
			"retired": {PublicKey: publicKey},
		},
	}
	cfg.KMS.Local.Keys = crypto.FormatKeyringEntry(42, oldKEK)
	for _, env := range []string{app.EnvDev, app.EnvTest, app.EnvStaging, app.EnvProd} {
		err := conf.Load(&cfg, conf.WithEnvPrefix("IOT_T_"),
			environ("IOT_T_APP__ENV="+env, "IOT_T_APP__DEV_SECRET_SHA256_FILE="+path))
		if !cfg.App.StrictSecrets() {
			require.NoError(t, err)
			continue
		}
		require.ErrorContains(t, err, "keys.other.private_key")
		assert.Contains(t, err.Error(), "keys.retired.public_key")
		assert.Contains(t, err.Error(), "kms.local.keys")
		assert.NotContains(t, err.Error(), "BEGIN")
		for _, cert := range certs {
			require.ErrorContains(t, cfg.App.DevSecretSHA256.AddTo(conf.SecretPolicy{}).CheckCA(cert), "禁用指纹")
		}
	}
	fresh, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := fresh.MarshalPEM()
	require.NoError(t, err)
	cfg.Keys = map[string]authn.KeyConfig{"other": {PrivateKey: string(priv)}}
	cfg.KMS.Local.Keys = crypto.FormatKeyringEntry(42, crypto.GenerateKey())
	require.NoError(t, conf.Load(&cfg))
}
