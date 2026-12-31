package catalog

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
)

type quotaAccess struct {
	Access
	fail error
	keys []string
}

func (a *quotaAccess) TenantLimit(_ context.Context, _, key string) (int64, error) {
	a.keys = append(a.keys, key)
	return 2, a.fail
}

func TestRuleLimitUnavailable(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	unavailable := errorx.Unavailable(errorx.ReasonUnavailable, "无法取得限额")
	a := &quotaAccess{Access: f.scope, fail: unavailable}
	f.access = a
	ch := f.change()
	draft := Rule{Kind: "SCENE", DisplayName: "限额测试"}
	_, err := f.SaveRule(ctx, ch, draft, nil)
	require.ErrorIs(t, err, unavailable)
	require.Empty(t, f.store.rule.ID)
	require.Empty(t, f.store.requests)
	require.Zero(t, f.store.audit)

	a.fail = nil
	saved, err := f.SaveRule(ctx, ch, draft, nil)
	require.NoError(t, err)
	a.fail = unavailable
	replay, err := f.SaveRule(ctx, ch, draft, nil)
	require.NoError(t, err)
	require.Equal(t, saved.ID, replay.ID)
	require.Equal(t, 1, f.store.audit)
	require.Equal(t, []string{quota.RulesPerTenant, quota.RulesPerTenant, quota.RulesPerTenant}, a.keys)

	// 调低限额或限额服务故障均不得阻止已有资源的编辑和删除。
	edit := f.change()
	edit.Expected = saved.Revision
	saved, err = f.SaveRule(ctx, edit, saved, nil)
	require.NoError(t, err)
	remove := f.change()
	remove.Expected = saved.Revision
	require.NoError(t, f.DeleteRule(ctx, remove, saved.ID))
	require.Len(t, a.keys, 3)
}
