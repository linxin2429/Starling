//go:build integration

package data_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// 设备集合解析的范围查询（设计第 6.11 节）：在查询池的快照事务内，目标条件、数据范围与「未删除」取交集；DSL 目标按
// (created_at, id) 键集、静态分组按成员 device_id 键集逐页续跑，ID 与名称列表剔除不存在、已删除、他租户与不在范围内的设备。

// targetsEnv 是设备集合解析的测试环境：DSL 语义测试的数据集与查询池语义的 Transactor（3s 语句超时）。
type targetsEnv struct {
	*deviceEnv
	f    *filterFixture
	qtx  *data.Transactor
	repo *data.TargetRepo
}

func newTargetsEnv(t *testing.T) *targetsEnv {
	t.Helper()
	e := newDeviceEnv(t)
	return &targetsEnv{
		deviceEnv: e, f: newFilterFixture(t, e), qtx: data.NewQueryTransactor(e.data, 3*time.Second),
		repo: data.NewTargetRepo(e.data),
	}
}

// in 在租户的快照事务内执行 fn。
func (e *targetsEnv) in(t *testing.T, fn func(ctx context.Context) error) {
	t.Helper()
	require.NoError(t, e.qtx.InSnapshot(t.Context(), e.f.tenant, fn))
}

// nameOf 返回设备 ID 对应的设备名（数据集中没有时为 ID 本身）。
func (e *targetsEnv) nameOf(id uuid.UUID) string {
	for name, d := range e.f.byName {
		if d.ID == id {
			return name
		}
	}
	return id.String()
}

// targetNames 返回设备集合中的设备名（保持顺序）。
func (e *targetsEnv) targetNames(ts []biz.DeviceTarget) []string {
	out := make([]string, 0, len(ts))
	for _, x := range ts {
		out = append(out, e.nameOf(x.DeviceID))
	}
	return out
}

// walk 以每页 size 条按键集读取 src 条件下的全部设备，返回设备名（按读取顺序）与页数。
func (e *targetsEnv) walk(t *testing.T, src string, scope authz.ScopeFilter, size int32) ([]biz.DeviceTarget, int) {
	t.Helper()
	parsed, err := biz.ParseDeviceFilter(src)
	require.NoError(t, err)
	var (
		out   []biz.DeviceTarget
		after *biz.DeviceCursor
		pages int
	)
	for {
		var rows []biz.DeviceTarget
		e.in(t, func(ctx context.Context) error {
			filter, err := biz.ResolveDeviceFilter(ctx, e.refs, e.f.tenant, parsed)
			if err != nil {
				return err
			}
			rows, err = e.repo.ListTargets(ctx, e.f.tenant, filter, scope, after, size)
			return err
		})
		pages++
		out = append(out, rows...)
		if len(rows) < int(size) {
			return out, pages
		}
		last := rows[len(rows)-1]
		after = &biz.DeviceCursor{CreatedAt: last.CreatedAt, ID: last.DeviceID}
	}
}

func TestTargetRepoKeyset(t *testing.T) {
	e := newTargetsEnv(t)
	all := authz.ScopeFilter{TenantID: e.f.tenant.String(), Unrestricted: true}
	got, pages := e.walk(t, "", all, 2)
	assert.Equal(t, 4, pages, "6 台设备每页 2 条，最后一页为空")
	assert.True(t, slices.IsSortedFunc(got, func(a, b biz.DeviceTarget) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return slices.Compare(a.DeviceID[:], b.DeviceID[:])
	}), "按 (created_at, id) 升序")
	names := e.targetNames(got)
	slices.Sort(names)
	assert.Equal(t, []string{"gw-01", "gw-02", "sensor-01", "sensor-02", "sensorX4", "sensor_3"}, names,
		"不含已删除与他租户的设备，不重复")
	for _, x := range got {
		assert.Equal(t, e.f.byName[e.nameOf(x.DeviceID)].ProductID, x.ProductID)
	}

	sh, _ := e.walk(t, `tags.region="sh"`, all, 1000)
	assert.ElementsMatch(t, []string{"sensor-01", "gw-02"}, e.targetNames(sh))
	dyn, _ := e.walk(t, `group="deviceGroups/`+e.f.gStatic.String()+`"`, all, 1)
	assert.ElementsMatch(t, []string{"sensor-01", "sensor-02"}, e.targetNames(dyn), "DSL 中的静态分组条件")
	orgA := authz.ScopeFilter{TenantID: e.f.tenant.String(), OrgIDs: []string{e.f.orgA.String()}}
	scoped, _ := e.walk(t, "", orgA, 1000)
	assert.Equal(t, []string{"sensor-01"}, e.targetNames(scoped), "与数据范围取交集")
	none, _ := e.walk(t, "", authz.ScopeFilter{TenantID: e.f.tenant.String()}, 1000)
	assert.Empty(t, none, "未指定范围为空集")
	noDept, _ := e.walk(t, "", authz.ScopeFilter{TenantID: e.f.tenant.String(), IncludeSubOrgs: true}, 1000)
	assert.Empty(t, noDept, "没有部门的本部门及下级为空集")
}

func TestTargetRepoGroupMembers(t *testing.T) {
	e := newTargetsEnv(t)
	gone := idgen.New()
	e.exec(t, `INSERT INTO device (id, tenant_id, product_id, product_key, name, created_by, updated_by, deleted_at)
VALUES ($1, $2, $3, 'KEY1aaaa', 'gone-02', 's', 's', now())`, gone, e.f.tenant, e.f.p1)
	e.exec(t, `INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
VALUES ($1, $2, $3, $4, 's', 's')`, idgen.New(), e.f.tenant, e.f.gStatic, gone)
	members := func(scope authz.ScopeFilter, after uuid.UUID, limit int32) []biz.DeviceTarget {
		t.Helper()
		var rows []biz.DeviceTarget
		e.in(t, func(ctx context.Context) error {
			var err error
			rows, err = e.repo.ListGroupMembers(ctx, e.f.tenant, e.f.gStatic, scope, after, limit)
			return err
		})
		return rows
	}
	all := authz.ScopeFilter{TenantID: e.f.tenant.String(), Unrestricted: true}
	got := members(all, uuid.Nil, 10)
	require.Len(t, got, 2, "已删除的成员设备被排除")
	assert.Negative(t, slices.Compare(got[0].DeviceID[:], got[1].DeviceID[:]), "按成员 device_id 升序")
	assert.ElementsMatch(t, []string{"sensor-01", "sensor-02"}, e.targetNames(got))

	first := members(all, uuid.Nil, 1)
	require.Len(t, first, 1)
	assert.Equal(t, got[0].DeviceID, first[0].DeviceID)
	second := members(all, first[0].DeviceID, 1)
	require.Len(t, second, 1, "从游标之后续读")
	assert.Equal(t, got[1].DeviceID, second[0].DeviceID)
	assert.Empty(t, members(all, second[0].DeviceID, 1))

	orgA := authz.ScopeFilter{TenantID: e.f.tenant.String(), OrgIDs: []string{e.f.orgA.String()}}
	assert.Equal(t, []string{"sensor-01"}, e.targetNames(members(orgA, uuid.Nil, 10)), "与数据范围取交集")
	creator := authz.ScopeFilter{TenantID: e.f.tenant.String(), CreatorID: e.f.byName["sensor-02"].CreatedBy}
	assert.Equal(t, []string{"sensor-02"}, e.targetNames(members(creator, uuid.Nil, 10)), "本人范围")
	assert.Empty(t, members(authz.ScopeFilter{TenantID: e.f.tenant.String()}, uuid.Nil, 10), "未指定范围为空集")
	var rows []biz.DeviceTarget
	require.NoError(t, e.qtx.InSnapshot(t.Context(), idgen.New(), func(ctx context.Context) error {
		var err error
		rows, err = e.repo.ListGroupMembers(ctx, idgen.New(), e.f.gStatic, all, uuid.Nil, 10)
		return err
	}))
	assert.Empty(t, rows, "他租户读不到成员")
}

func TestTargetRepoLists(t *testing.T) {
	e := newTargetsEnv(t)
	otherTenant := e.insert(t, newDevice(idgen.New(), e.f.p1, "KEY1aaaa", "sensor-09"))[0]
	gone := idgen.New()
	e.exec(t, `INSERT INTO device (id, tenant_id, product_id, product_key, name, created_by, updated_by, deleted_at)
VALUES ($1, $2, $3, 'KEY1aaaa', 'gone-02', 's', 's', now())`, gone, e.f.tenant, e.f.p1)
	all := authz.ScopeFilter{TenantID: e.f.tenant.String(), Unrestricted: true}
	orgA := authz.ScopeFilter{TenantID: e.f.tenant.String(), OrgIDs: []string{e.f.orgA.String()}}
	s1, s2 := e.f.byName["sensor-01"], e.f.byName["sensor-02"]

	byIDs := func(scope authz.ScopeFilter, ids ...uuid.UUID) map[uuid.UUID]biz.DeviceTarget {
		t.Helper()
		var out map[uuid.UUID]biz.DeviceTarget
		e.in(t, func(ctx context.Context) error {
			var err error
			out, err = e.repo.DevicesByIDs(ctx, e.f.tenant, ids, scope)
			return err
		})
		return out
	}
	got := byIDs(all, s1.ID, s2.ID, gone, otherTenant.ID, idgen.New())
	assert.Len(t, got, 2, "剔除已删除、他租户与不存在的设备")
	assert.Equal(t, biz.DeviceTarget{
		DeviceID: s1.ID, ProductID: e.f.p1, DeviceName: s1.Name,
		CreatedAt: got[s1.ID].CreatedAt,
	}, got[s1.ID])
	assert.False(t, got[s1.ID].CreatedAt.IsZero())
	assert.Equal(t, []uuid.UUID{s1.ID}, mapKeys(byIDs(orgA, s1.ID, s2.ID)), "剔除不在范围内的设备")

	byNames := func(scope authz.ScopeFilter, product uuid.UUID, names ...string) map[string]biz.DeviceTarget {
		t.Helper()
		var out map[string]biz.DeviceTarget
		e.in(t, func(ctx context.Context) error {
			var err error
			out, err = e.repo.DevicesByNames(ctx, e.f.tenant, product, names, scope)
			return err
		})
		return out
	}
	names := byNames(all, e.f.p1, "sensor-01", "sensor-02", "gone-02", "sensor-09", "gw-01", "nope-01")
	assert.ElementsMatch(t, []string{"sensor-01", "sensor-02"}, mapKeys(names),
		"剔除已删除、他租户、其他产品下与不存在的设备名")
	assert.Equal(t, s2.ID, names["sensor-02"].DeviceID)
	assert.Equal(t, s2.Name, names["sensor-02"].DeviceName)
	assert.Equal(t, []string{"sensor-01"}, mapKeys(byNames(orgA, e.f.p1, "sensor-01", "sensor-02")))
	creator := authz.ScopeFilter{TenantID: e.f.tenant.String(), CreatorID: s2.CreatedBy}
	assert.Equal(t, []string{"sensor-02"}, mapKeys(byNames(creator, e.f.p1, "sensor-01", "sensor-02")), "本人范围")
}

// mapKeys 返回 map 的键（顺序不定，多个键时用 ElementsMatch 比较）。
func mapKeys[K interface{ ~string | uuid.UUID }, V any](m map[K]V) []K {
	out := make([]K, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestConnectedTargets(t *testing.T) {
	e := newTargetsEnv(t)
	f := e.f
	online, disabled, never := f.byName["sensor-01"], f.byName["sensorX4"], f.byName["sensor_3"]
	outsider := e.insert(t, newDevice(idgen.New(), f.p1, "KEY1aaaa", "sensor-11"))[0]
	ids := []uuid.UUID{online.ID, disabled.ID, never.ID, outsider.ID}
	e.in(t, func(ctx context.Context) error {
		all := authz.ScopeFilter{TenantID: f.tenant.String(), Unrestricted: true}
		targets, err := e.repo.ConnectedTargets(ctx, f.tenant, ids, all)
		require.NoError(t, err)
		require.Len(t, targets, 3)
		require.True(t, targets[disabled.ID].Disabled)
		require.False(t, targets[online.ID].Disabled)
		c := targets[online.ID].Connectivity
		require.NotNil(t, c)
		require.True(t, c.ChangeTime.Equal(testNow))
		require.Positive(t, c.Epoch)
		require.Equal(t, biz.ConnOnline, c.State)
		require.Equal(t, &biz.Connectivity{}, targets[never.ID].Connectivity)
		org := authz.ScopeFilter{TenantID: f.tenant.String(), OrgIDs: []string{f.orgA.String()}}
		scoped, err := e.repo.ConnectedTargets(ctx, f.tenant, ids, org)
		require.NoError(t, err)
		require.Equal(t, map[uuid.UUID]biz.DeviceTarget{online.ID: targets[online.ID]}, scoped)
		return nil
	})
}
