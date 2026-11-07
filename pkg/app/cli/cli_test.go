package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/app/cli"
)

func TestVersion(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	spec := cli.Spec{Name: "device", Out: &out}
	require.Equal(t, 0, cli.ExecuteArgs(context.Background(), spec, []string{"version"}))
	assert.Contains(t, out.String(), "device dev")

	out.Reset()
	require.Equal(t, 0, cli.ExecuteArgs(context.Background(), spec, []string{"version", "--json"}))
	var m map[string]string
	require.NoError(t, json.Unmarshal(out.Bytes(), &m))
	assert.Equal(t, "dev", m["version"])
}

func TestServeAndMigrate(t *testing.T) {
	t.Parallel()
	var gotConfig string
	var gotArgs []string
	spec := cli.Spec{
		Name: "device",
		Out:  &bytes.Buffer{},
		Serve: func(_ context.Context, cfg string) error {
			gotConfig = cfg
			return nil
		},
		Migrate: func(_ context.Context, cfg string, args []string) error {
			gotConfig, gotArgs = cfg, args
			return nil
		},
		Commands: []*cobra.Command{{Use: "extra", RunE: func(*cobra.Command, []string) error { return nil }}},
	}
	require.Equal(t, 0, cli.ExecuteArgs(context.Background(), spec, []string{"serve"}))
	assert.Equal(t, "/etc/iot/device.yaml", gotConfig)

	require.Equal(t, 0, cli.ExecuteArgs(context.Background(), spec, []string{"serve", "-c", "/tmp/d.yaml"}))
	assert.Equal(t, "/tmp/d.yaml", gotConfig)

	require.Equal(t, 0, cli.ExecuteArgs(context.Background(), spec, []string{"migrate", "up"}))
	assert.Equal(t, []string{"up"}, gotArgs)
	assert.Equal(t, 1, cli.ExecuteArgs(context.Background(), spec, []string{"migrate"}), "缺少子命令参数")
	assert.Equal(t, 0, cli.ExecuteArgs(context.Background(), spec, []string{"extra"}))
}

func TestErrors(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 1, cli.ExecuteArgs(context.Background(), cli.Spec{Name: "x", Out: &bytes.Buffer{}}, []string{"serve"}),
		"未实现 serve")
	failing := cli.Spec{Name: "x", Out: &bytes.Buffer{}, Serve: func(context.Context, string) error {
		return errors.New("boom")
	}}
	assert.Equal(t, 1, cli.ExecuteArgs(context.Background(), failing, []string{"serve"}))
	assert.Equal(t, 1, cli.ExecuteArgs(context.Background(), failing, []string{"migrate", "up"}), "未注册 migrate")
}

func TestConfigFromEnv(t *testing.T) {
	t.Setenv("IOT_DEMO_CONFIG", "/from/env.yaml")
	var got string
	spec := cli.Spec{
		Name: "demo", EnvPrefix: "IOT_DEMO_", DefaultConfig: "/default.yaml", Out: &bytes.Buffer{},
		Serve: func(_ context.Context, cfg string) error { got = cfg; return nil },
	}
	require.Equal(t, 0, cli.ExecuteArgs(context.Background(), spec, []string{"serve"}))
	assert.Equal(t, "/from/env.yaml", got)
}
