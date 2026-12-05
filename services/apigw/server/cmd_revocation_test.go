package server

import (
	"errors"
	"io"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/apigw/conf"
)

func TestCommands(t *testing.T) {
	t.Parallel()
	cmds := Commands()
	require.Len(t, cmds, 1)
	assert.Equal(t, "revocation", cmds[0].Name())
	require.Len(t, cmds[0].Commands(), 1)
	assert.Equal(t, "reset-epoch", cmds[0].Commands()[0].Name())
}

func TestResetEpochConfig(t *testing.T) {
	t.Parallel()
	errLoad := errors.New("加载失败")
	run := func(t *testing.T, withConfigFlag bool) error {
		t.Helper()
		root := &cobra.Command{Use: "apigw"}
		if withConfigFlag {
			root.PersistentFlags().String("config", "absent.yaml", "")
		}
		root.AddCommand(revocationCommands(func(path string) (conf.Config, error) {
			assert.Equal(t, "absent.yaml", path)
			return conf.Config{}, errLoad
		})...)
		root.SetArgs([]string{"revocation", "reset-epoch"})
		root.SetOut(io.Discard)
		root.SetErr(io.Discard)
		return root.Execute()
	}
	assert.ErrorIs(t, run(t, true), errLoad, "配置加载失败原样返回")
	assert.ErrorIs(t, run(t, false), errMissingConfigFlag)
}

func TestStateWriterConfig(t *testing.T) {
	t.Parallel()
	cfg := conf.Config{}
	cfg.Cache.Addrs = []string{"valkey:6379"}
	cfg.Cache.DB = 3
	cfg.Cache.PoolSize = 8
	cfg.Cache.ReadTimeout = 200 * time.Millisecond
	cfg.StateStore.WAITAOFTimeout = 1500 * time.Millisecond

	got := stateWriterConfig(&cfg)
	assert.Equal(t, 1700*time.Millisecond, got.ReadTimeout, "写入客户端的读超时 = read_timeout + waitaof_timeout")
	want := cfg.Cache
	want.ReadTimeout = got.ReadTimeout
	assert.Equal(t, want, got, "其余连接参数沿用 cache")
	assert.Equal(t, 200*time.Millisecond, cfg.Cache.ReadTimeout, "不修改请求路径客户端的配置")
}
