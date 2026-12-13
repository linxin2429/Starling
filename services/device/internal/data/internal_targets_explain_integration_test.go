//go:build integration

package data_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// 本文件在 T2 的「单租户 100 万设备」数据集（explainSeed）上输出第 8.6 节 ResolveDeviceTargets 各目标一页（1000 + 1 条）的
// EXPLAIN (ANALYZE, BUFFERS)（PG-37，应用账号在 RLS 下执行）。默认跳过，IOT_DEVICE_EXPLAIN=1 时运行；输出记入改动记录 0068。

func TestResolveDeviceTargetsExplain(t *testing.T) {
	if os.Getenv("IOT_DEVICE_EXPLAIN") != "1" {
		t.Skip("设置 IOT_DEVICE_EXPLAIN=1 运行（约数分钟，输出记入改动记录）")
	}
	e := newDeviceEnv(t)
	start := time.Now()
	explainSeed(t, e.admin)
	t.Logf("数据集写入与 ANALYZE 耗时 %s", time.Since(start).Round(time.Second))

	const page = biz.MaxTargetsPageSize + 1
	all := allScope(explainTenant)
	orgs := make([]string, 0, 50)
	for i := range 50 {
		orgs = append(orgs, fmt.Sprintf("50000000-0000-7000-8000-%012d", i*10))
	}
	orgScope := authz.ScopeFilter{TenantID: explainTenant.String(), OrgIDs: orgs}
	nth := &biz.DeviceCursor{
		CreatedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).Add(500000 * 10 * time.Second),
		ID:        uuid.MustParse("30000000-0000-7000-8000-000000500000"),
	}
	for _, c := range []struct {
		name   string
		filter string
		scope  authz.ScopeFilter
		after  *biz.DeviceCursor
	}{
		{name: "DSL 无过滤首页", scope: all},
		{name: "DSL 无过滤第 N 页（键集）", scope: all, after: nth},
		{name: "DSL tags.region=sh 首页", filter: `tags.region="sh"`, scope: all},
		{name: "DSL tags.region=sh 第 N 页", filter: `tags.region="sh"`, scope: all, after: nth},
		{name: "动态分组（条件 state=STATE_ONLINE）首页", filter: `state=STATE_ONLINE`, scope: all},
		{name: "数据范围 ORG_AND_BELOW（50 个部门）首页", scope: orgScope},
		{name: "数据范围 ORG_AND_BELOW（50 个部门）第 N 页", scope: orgScope, after: nth},
	} {
		parsed, err := biz.ParseDeviceFilter(c.filter)
		require.NoError(t, err)
		var filter *biz.DeviceFilter
		require.NoError(t, e.tx.InReadOnly(t.Context(), explainTenant, func(ctx context.Context) error {
			filter, err = biz.ResolveDeviceFilter(ctx, e.refs, explainTenant, parsed)
			return err
		}))
		plan, err := data.ExplainTargets(t.Context(), e.db.App, explainTenant, filter, c.scope, c.after, page)
		require.NoError(t, err, c.name)
		t.Logf("==== %s ====\n%s", c.name, plan)
	}

	member := func(g int) uuid.UUID { return uuid.MustParse(fmt.Sprintf("60000000-0000-7000-8000-%012d", g)) }
	for _, c := range []struct {
		name  string
		group uuid.UUID
		after uuid.UUID
	}{
		{name: "静态分组（1 万台）首页", group: member(1)},
		{name: "静态分组（1 万台）第 N 页", group: member(1), after: uuid.MustParse("30000000-0000-7000-8000-000000500000")},
		{name: "小静态分组（50 台，均匀分布）", group: member(2)},
		{name: "小静态分组（50 台，最早创建）", group: member(3)},
	} {
		plan, err := data.ExplainGroupMembers(t.Context(), e.db.App, explainTenant, c.group, all, c.after, page)
		require.NoError(t, err, c.name)
		t.Logf("==== %s ====\n%s", c.name, plan)
	}

	ids := make([]uuid.UUID, 0, biz.MaxTargetsPageSize)
	names := make([]string, 0, biz.MaxTargetsPageSize)
	for i := range biz.MaxTargetsPageSize {
		g := 3 + i*20 // 都属于产品 pk000000003
		ids = append(ids, uuid.MustParse(fmt.Sprintf("30000000-0000-7000-8000-%012d", g)))
		names = append(names, fmt.Sprintf("dev-%07d", g))
	}
	plan, err := data.ExplainTargetIDs(t.Context(), e.db.App, explainTenant, ids, orgScope)
	require.NoError(t, err)
	t.Logf("==== device_ids（1000 个，ORG_AND_BELOW 范围）====\n%s", plan)
	plan, err = data.ExplainTargetNames(t.Context(), e.db.App, explainTenant,
		uuid.MustParse("40000000-0000-7000-8000-000000000003"), names, all)
	require.NoError(t, err)
	t.Logf("==== device_names（1000 个）====\n%s", plan)
}
