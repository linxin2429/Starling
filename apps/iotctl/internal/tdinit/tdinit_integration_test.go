//go:build integration

package tdinit_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/tdinit"
	"github.com/dengxinlin/iot-platform/pkg/tdx"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

// TestApplyRealTDengine 在真实 TDengine 上执行完整的 dev 计划：建库成功、参数与计划一致（验证时长换算）、重复执行幂等。
func TestApplyRealTDengine(t *testing.T) {
	ctx := t.Context()
	td, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = td.Terminate(ctx) })

	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{td.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	cfg.ReadTimeout = time.Minute
	c, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	dev, err := tdinit.ProfileByName("dev")
	require.NoError(t, err)
	plan := tdinit.Plan(dev)

	before, err := tdinit.Status(ctx, c, plan)
	require.NoError(t, err)
	for _, r := range before {
		assert.Equal(t, []string{"库不存在"}, r.Diffs, r.Name)
	}

	for range 2 { // 第二次验证幂等
		res, err := tdinit.Apply(ctx, c, plan)
		require.NoError(t, err)
		require.Len(t, res, len(plan))
		for _, r := range res {
			assert.Empty(t, r.Diffs, "%s: %+v", r.Name, r.Info)
		}
	}
	after, err := tdinit.Status(ctx, c, plan)
	require.NoError(t, err)
	for _, r := range after {
		assert.Empty(t, r.Diffs, "%s: %+v", r.Name, r.Info)
	}

	// 计划与现有库不一致时只报告差异、不修改
	changed := plan[1]
	changed.KeepDays = 120
	res, err := tdinit.Apply(ctx, c, []tdx.DatabaseOptions{changed})
	require.NoError(t, err)
	assert.Equal(t, []string{"KEEP：计划 120d，实际 90d"}, res[0].Diffs)
}
