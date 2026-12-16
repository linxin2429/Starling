//go:build integration

package cli_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func TestTDAccountsRealTDengine(t *testing.T) {
	ctx := t.Context()
	td, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, td.Terminate(context.WithoutCancel(ctx))) })

	// 使用引擎允许的两个长度边界，并验证允许的特殊字符确实能建号和登录。
	writer := tdPassword()[:8]
	reader := ("!#$%&()*+,-.:<=>?@[]^_{|}~" + strings.Repeat(tdPassword(), 10))[:255]
	env := tdAccountEnv(t, td.Endpoint, testutil.TDenginePassword, writer, reader)
	h := newHarness(t, env...)
	assert.Contains(t, h.mustFail("tdengine", "accounts", "--check"), "不存在")
	out := h.mustRun("tdengine", "accounts")
	assert.Equal(t, 2, strings.Count(out, "已创建并核验"))
	assert.NotContains(t, out, writer)
	assert.NotContains(t, out, reader)

	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{td.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	admin, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, admin.Close()) })
	for _, item := range []struct{ name, password string }{
		{tdx.WriterAccount, writer}, {tdx.ReaderAccount, reader},
	} {
		// 独立于 CLI 的核查，真实连接必须以各自身份登录。
		cfg.User, cfg.Password = item.name, item.password
		client, err := tdx.Open(ctx, cfg, tdx.Deps{})
		require.NoError(t, err)
		var current string
		err = client.DB().QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&current)
		require.NoError(t, client.Close())
		require.NoError(t, err)
		name, _, _ := strings.Cut(current, "@")
		assert.Equal(t, item.name, name)
		exists, err := admin.HasBusinessAccount(ctx, item.name)
		require.NoError(t, err)
		assert.True(t, exists)
	}
	// 模拟两个初始化任务都读到缺失：后到的创建应识别重复，且不得修改口令。
	other := tdPassword()
	created, err := admin.CreateBusinessAccount(ctx, tdx.WriterAccount, other)
	require.NoError(t, err)
	assert.False(t, created)
	wrong := slices.Clone(env)
	wrong[3] = writerFile + tdFile(t, other)
	code, out, stderr := newHarness(t, wrong...).run("tdengine", "accounts")
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, "iot_writer 登录核验失败")
	assert.NotContains(t, out+stderr, other)
	for _, args := range [][]string{{"tdengine", "accounts"}, {"tdengine", "accounts", "--check"}} {
		out = h.mustRun(args...)
		assert.Equal(t, 2, strings.Count(out, "口令保持不变"))
	}
}
