package conf_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/conf"
)

type dbConfig struct {
	DSN      string        `koanf:"dsn"`
	Password string        `koanf:"password"`
	MaxConns int           `koanf:"max_conns"`
	Timeout  time.Duration `koanf:"timeout"`
}

type testConfig struct {
	Name  string   `koanf:"name"`
	Hosts []string `koanf:"hosts"`
	DB    dbConfig `koanf:"db"`
	Debug bool     `koanf:"debug"`
}

type validated struct {
	Port int `koanf:"port"`
}

func (v validated) Validate() error {
	if v.Port <= 0 {
		return errors.New("port 必须为正")
	}
	return nil
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
	return p
}

func environ(kv ...string) conf.Option {
	return conf.WithEnviron(func() []string { return kv })
}

func TestLoadPrecedence(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfgFile := writeFile(t, dir, "c.yaml", `
name: from-file
hosts: [a, b]
db:
  dsn: postgres://file
  max_conns: 10
  timeout: 2s
`)
	secret := writeFile(t, dir, "pwd", "s3cret\n")

	cfg := testConfig{Name: "default", DB: dbConfig{MaxConns: 5, Timeout: time.Second}, Debug: true}
	err := conf.Load(&cfg,
		conf.WithFile(cfgFile),
		conf.WithOptionalFile(filepath.Join(dir, "missing.yaml")),
		conf.WithOptionalFile(""),
		conf.WithEnvPrefix("IOT_TEST_"),
		environ(
			"IOT_TEST_DB__MAX_CONNS=50",
			"IOT_TEST_DB__PASSWORD_FILE="+secret,
			"IOT_TEST_HOSTS=x,y,z",
			"OTHER_DB__DSN=ignored",
			"IOT_TEST_=ignored-empty-key",
			"MALFORMED",
		),
	)
	require.NoError(t, err)
	assert.Equal(t, "from-file", cfg.Name, "文件覆盖默认值")
	assert.Equal(t, "postgres://file", cfg.DB.DSN)
	assert.Equal(t, 50, cfg.DB.MaxConns, "环境变量覆盖文件")
	assert.Equal(t, "s3cret", cfg.DB.Password, "_FILE 读取 secret 文件并去掉换行")
	assert.Equal(t, 2*time.Second, cfg.DB.Timeout)
	assert.Equal(t, []string{"x", "y", "z"}, cfg.Hosts)
	assert.True(t, cfg.Debug, "未出现的键保留默认值")
}

func TestLoadErrors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var cfg testConfig

	err := conf.Load(&cfg, conf.WithFile(filepath.Join(dir, "nope.yaml")))
	require.Error(t, err, "必需文件缺失应报错")

	bad := writeFile(t, dir, "bad.yaml", "name: [unclosed")
	require.Error(t, conf.Load(&cfg, conf.WithFile(bad)), "YAML 语法错误应报错")

	err = conf.Load(&cfg, conf.WithEnvPrefix("IOT_X_"), environ("IOT_X_DB__PASSWORD_FILE="+filepath.Join(dir, "nope")))
	require.Error(t, err, "secret 文件不存在应报错")

	err = conf.Load(&cfg, conf.WithEnvPrefix("IOT_X_"), environ("IOT_X_DB__MAX_CONNS=abc"))
	require.Error(t, err, "类型不匹配应报错")

	var v validated
	err = conf.Load(&v, conf.WithEnvPrefix("IOT_V_"), environ("IOT_V_PORT=0"))
	require.Error(t, err, "Validate 失败应报错")
	require.NoError(t, conf.Load(&v, conf.WithEnvPrefix("IOT_V_"), environ("IOT_V_PORT=8080")))
	assert.Equal(t, 8080, v.Port)
}

func TestEnvSections(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	file := writeFile(t, dir, "dsn", "postgres://local\n")
	name := writeFile(t, dir, "name", "local\n")
	missing := filepath.Join(dir, "absent")
	prefix := conf.WithEnvPrefix("IOT_TEST_")
	env := environ(
		"IOT_TEST_DB__DSN_FILE="+file,
		"IOT_TEST_DB__DSN=shadowed",
		"IOT_TEST_DB__MAX_CONNS=3",
		"IOT_TEST_DB_ADMIN__PASSWORD_FILE="+missing,
		"IOT_TEST_DBX__DSN_FILE="+missing,
		"IOT_TEST_NAME_FILE="+name,
		"IOT_TEST_HOSTS=a,b",
		"IOT_TEST_DEBUG_FILE="+missing,
	)
	var cfg testConfig
	require.NoError(t, conf.Load(&cfg, prefix, conf.WithEnvSections("db", "name"), env))
	assert.Equal(t, "local", cfg.Name)
	assert.Equal(t, "postgres://local", cfg.DB.DSN)
	assert.Equal(t, 3, cfg.DB.MaxConns)
	assert.Nil(t, cfg.Hosts)

	// 选定单个完整键时，排除同段的其他条目与相似前缀。筛选与环境来源的选项顺序无关。
	var selected testConfig
	require.NoError(t, conf.Load(&selected, prefix, env, conf.WithEnvSections("db.max_conns")))
	assert.Equal(t, testConfig{DB: dbConfig{MaxConns: 3}}, selected)
	var empty testConfig
	require.NoError(t, conf.Load(&empty, prefix, env, conf.WithEnvSections()))
	assert.Equal(t, testConfig{}, empty)
	require.Error(t, conf.Load(&empty, prefix, env, conf.WithEnvSections("debug")))
	require.Error(t, conf.Load(&empty, prefix, env))
}
