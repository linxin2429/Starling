package biz_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func TestTenantPlans(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	ctx := tenantOperator(t)

	p, err := e.uc.GetPlan(ctx, "platform")
	require.NoError(t, err, "可读取内部套餐（平台租户的 plan 引用它）")
	assert.True(t, p.Internal)
	p, err = e.uc.GetPlan(ctx, "standard")
	require.NoError(t, err)
	assert.Equal(t, biz.StorageTierD90, p.DefaultStorageTier)
	assert.Equal(t, []string{biz.FeatureOpenAPI}, p.Features)

	_, err = e.uc.GetPlan(ctx, "gold")
	require.ErrorIs(t, err, biz.ErrPlanNotFound)
	assert.Equal(t, "gold", errorx.From(err).Metadata()["plan"])

	plans, err := e.uc.ListPlans(ctx)
	require.NoError(t, err)
	codes := make([]string, len(plans))
	for i := range plans {
		codes[i] = plans[i].Code
	}
	assert.Equal(t, []string{"basic", "standard", "enterprise"}, codes, "按目录顺序，不含内部套餐")
}
