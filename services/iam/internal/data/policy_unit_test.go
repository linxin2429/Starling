package data

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 安全策略写仓储：驱动错误被包装为带操作说明的 INTERNAL 错误；事务外调用直接报错。
func TestPolicyRepoWrapsDriverErrors(t *testing.T) {
	t.Parallel()
	d, pool, boom := failingData(t)
	repo := NewPolicyRepo(d)
	tenant := idgen.New()
	p := biz.DefaultSecurityPolicy()
	var inner error
	err := pool.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
		_, _, inner = repo.UpdateSecurityPolicy(ctx, tenant, &p)
		return inner
	})
	require.Error(t, err)
	require.ErrorIs(t, inner, boom)
	assert.Contains(t, inner.Error(), "更新安全策略")
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(inner))

	_, _, err = repo.UpdateSecurityPolicy(t.Context(), tenant, &p)
	require.ErrorIs(t, err, errNotInTx)
}
