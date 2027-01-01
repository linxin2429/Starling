package conf

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
)

func TestLoadEgress(t *testing.T) {
	t.Parallel()
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
	require.NoError(t, err)
	const prefix = "IOT_IAM_PRINCIPAL_TOKEN__KEYS__IAMEGRESSDEV1__"
	loadConfig := func(extra ...string) (EgressConfig, error) {
		return LoadEgress("../../../configs/iam-egress.yaml", pkgconf.WithEnviron(func() []string {
			return append([]string{"IOT_IAM_UNITS=egress", prefix + "PUBLIC_KEY=" + string(pub)}, extra...)
		}))
	}
	cfg, err := loadConfig()
	require.NoError(t, err)
	require.Equal(t, EgressName, cfg.App.Name)
	require.Equal(t, ":9000", cfg.GRPC.Addr)
	_, err = loadConfig("IOT_IAM_CONFIG=/etc/iot/iam.yaml")
	require.NoError(t, err)
	for _, field := range []string{
		"DB__DSN", "DB_DEK__PASSWORD", "NATS__PASSWORD", "JWT__ACTIVE", "KMS__PROVIDER", "CACHE__PASSWORD",
		"OSS__ACCESS_KEY", "MIGRATE__PASSWORD", "PURGE__DB__PASSWORD", "EXTERNAL_IDENTITY__PRINCIPAL_KEY",
		"PRINCIPAL_TOKEN__KEYS__IAMEGRESSDEV1__PRIVATE_KEY",
	} {
		_, err = loadConfig("IOT_IAM_" + field + "=unexpected")
		require.Error(t, err, field)
		require.NotContains(t, err.Error(), "unexpected")
	}
	for _, v := range []string{"IOT_IAM_UNITS=api", prefix + "SERVICE=apigw", prefix + "PRINCIPAL_TYPES=user", "IOT_IAM_PRINCIPAL_TOKEN__KEYS__OTHER__SERVICE=iam"} {
		_, err = loadConfig(v)
		require.Error(t, err, v)
	}
	file := filepath.Join(t.TempDir(), "iam.yaml")
	require.NoError(t, os.WriteFile(file, []byte("db:\n  password: unexpected\n"), 0o600))
	_, err = LoadEgress(file, pkgconf.WithEnviron(func() []string { return []string{"IOT_IAM_UNITS=egress", prefix + "PUBLIC_KEY=" + string(pub)} }))
	require.ErrorContains(t, err, "db")
}

func TestExternalIdentityKeyIsolation(t *testing.T) {
	t.Parallel()
	c := validConfig(t)
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	raw, err := key.MarshalPEM()
	require.NoError(t, err)
	id := &ExternalIdentityConfig{EgressAddr: "dns:///iam-egress:9000", KeyID: "external", PrincipalKey: string(raw)}
	c.ExternalIdentity = id
	c.OSS = &ObjectStoreConfig{AccessKey: "iot-iam", SecretKey: "secret"}
	c.JWT.Keys[c.JWT.Active] = JWTKey{PrivateKey: string(raw)}
	require.ErrorContains(t, c.Validate(), "私钥与 JWT 重复")
	id.KeyID = c.JWT.Active
	require.ErrorContains(t, c.Validate(), "kid 与 JWT 重复")
	id.KeyID = "external"
	other, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	otherRaw, err := other.MarshalPEM()
	require.NoError(t, err)
	id.PrincipalKey = string(otherRaw)
	require.NoError(t, c.Validate())
	c.OSS.AccessKey = "iot-app"
	require.ErrorContains(t, c.Validate(), "iot-iam")
	c.OSS.AccessKey = "iot-iam"
	pub, err := authn.MarshalPublicKeyPEM(other.Public().Key)
	require.NoError(t, err)
	c.JWT.Keys["old"] = JWTKey{PublicKey: string(pub)}
	require.ErrorContains(t, c.Validate(), "与 JWT 重复")
	delete(c.JWT.Keys, "old")
	id.PrincipalKey = ""
	require.ErrorContains(t, c.Validate(), "principal_key")
	id.EgressAddr = ""
	require.ErrorContains(t, c.Validate(), "egress_addr")
}

func TestEgressRotation(t *testing.T) {
	t.Parallel()
	env := make([]string, 1, 7)
	env[0] = "IOT_IAM_UNITS=egress"
	for _, id := range []string{"IAMEGRESSDEV1", "IAMEGRESSDEV2"} {
		key, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
		require.NoError(t, err)
		base := "IOT_IAM_PRINCIPAL_TOKEN__KEYS__" + id + "__"
		env = append(env, base+"SERVICE=iam", base+"PRINCIPAL_TYPES=service", base+"PUBLIC_KEY="+string(pub))
	}
	cfg, err := LoadEgress("", pkgconf.WithEnviron(func() []string { return env }))
	require.NoError(t, err)
	require.Len(t, cfg.PrincipalToken.Keys, 2)
	cfg.PrincipalToken.Keys["other"] = authn.VerifierKeyConfig{Service: "other", PrincipalTypes: []string{"service"}}
	require.ErrorContains(t, cfg.Validate(), "仅接受 iam")
}

func TestServeUnit(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "svc.yaml")
	require.NoError(t, os.WriteFile(path, []byte("units: egress\n"), 0o600))
	unitFile := filepath.Join(t.TempDir(), "unit")
	require.NoError(t, os.WriteFile(unitFile, []byte("egress\n"), 0o600))
	for _, tc := range []struct {
		path string
		env  []string
		want string
	}{
		{"", nil, "api"},
		{path, []string{"IOT_IAM_KMS__LOCAL__KEYS_FILE=/unreadable"}, "egress"},
		{path, []string{"IOT_IAM_UNITS=api"}, "api"},
		{"", []string{"IOT_IAM_UNITS=api", "IOT_IAM_UNITS_FILE=" + unitFile}, "egress"},
		{"", []string{"IOT_IAM_UNITS=egres"}, ""},
		{"", []string{"IOT_IAM_UNITS_FILE=/unreadable"}, ""},
	} {
		got, err := ServeUnit(tc.path, pkgconf.WithEnviron(func() []string { return tc.env }))
		if tc.want == "" {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, tc.want, got)
	}
}
