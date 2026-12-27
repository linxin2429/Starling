package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestLoad(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "config.yaml")
	ids := []string{idgen.NewString(), idgen.NewString()}
	src := fmt.Sprintf(`app:
  env: staging
  admin: {addr: ""}
northbound:
  accounts:
    load_a: {tenant_id: %s, access_key: alpha, storage_db: iot_d30}
    load_b: {tenant_id: %s, access_key: beta, storage_db: iot_d90}
script_pools:
  names: [blue, green]
  dedicated: {%s: blue}
tdengine:
  endpoints: ["127.0.0.1:6042"]
`, ids[0], ids[1], ids[1])
	require.NoError(t, os.WriteFile(file, []byte(src), 0o600))
	keys := []string{idgen.NewString(), idgen.NewString()}
	env := []string{}
	for i, alias := range []string{"LOAD_A", "LOAD_B"} {
		f := filepath.Join(root, alias)
		require.NoError(t, os.WriteFile(f, []byte(keys[i]+"\n"), 0o600))
		env = append(env, "IOT_SIMULATOR_NORTHBOUND__ACCOUNTS__"+alias+"__SECRET_KEY_FILE="+f)
	}
	env = append(env, "IOT_SIMULATOR_MEMORY_LIMIT_BYTES=4093640704")
	load := func() (Config, error) { return Load(file, conf.WithEnviron(func() []string { return env })) }
	c, err := load()
	require.NoError(t, err)
	require.Empty(t, c.App.Admin.Addr)
	require.Equal(t, int64(3904<<20), c.MemoryLimitBytes)
	require.Equal(t, "127.0.64.0/26", c.Source.CIDR)
	require.Equal(t, "iot_reader", c.TDengine.User)
	require.Equal(t, Account{ids[0], "alpha", keys[0], "iot_d30"}, c.Northbound.Accounts["load_a"])
	require.Equal(t, Account{ids[1], "beta", keys[1], "iot_d90"}, c.Northbound.Accounts["load_b"])
	routes, err := c.Routes()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"load_b": "blue", "load_a": "green"}, routes)
	require.Error(t, c.CheckReader())
	c.TDengine.Password = keys[0]
	require.NoError(t, c.CheckReader())
	env = append(env, "IOT_SIMULATOR_APP__ENV=prod")
	_, err = load()
	require.ErrorContains(t, err, "禁止")
	env = env[:1]
	_, err = load()
	require.Error(t, err)
	env = append(env, "IOT_SIMULATOR_NORTHBOUND__ACCOUNTS__LOAD_B__SECRET_KEY=weak")
	_, err = load()
	require.Error(t, err)
	require.NotContains(t, err.Error(), keys[0])
}

func TestRejectedConfig(t *testing.T) {
	mk := func() Config {
		c := Default()
		c.Northbound.Accounts = map[string]Account{"a": {idgen.NewString(), "a", idgen.NewString(), "iot_d90"}}
		return c
	}
	for i, change := range []func(*Config){
		func(c *Config) { c.App.Env = "prod" },
		func(c *Config) { c.Source.CIDR = "192.168.0.2" },
		func(c *Config) { c.OutDir = "" },
		func(c *Config) { c.MemoryLimitBytes = -5 },
		func(c *Config) { c.App.Admin.Addr = ":85" },
		func(c *Config) { c.TDengine.User = "root" },
		func(c *Config) { c.ScriptPools.Dedicated = map[string]string{"x": "foo"} },
		func(c *Config) { c.ScriptPools.Names = []string{"?"} },
		func(c *Config) { c.Northbound.URL = "http://person:pw@some-host" },
		func(c *Config) { c.Northbound.Accounts = nil },
		func(c *Config) { c.Northbound.Accounts["222_B"] = Account{} },
		func(c *Config) { c.Northbound.Accounts["b"] = c.Northbound.Accounts["a"] },
		func(c *Config) { c.Northbound.Accounts["a"] = Account{TenantID: "invalid"} },
		func(c *Config) {
			c.Northbound.Accounts["a"] = Account{TenantID: idgen.NewString(), StorageDB: "iot_trace"}
		},
		func(c *Config) {
			c.Northbound.Accounts["a"] = Account{TenantID: idgen.NewString(), StorageDB: "iot_d30"}
		},
	} {
		c := mk()
		require.NoError(t, c.Validate())
		change(&c)
		require.Errorf(t, c.Validate(), "case %d", i)
	}
	_, err := Load("", conf.WithEnviron(func() []string { return strings.Fields("") }))
	require.Error(t, err)
}
