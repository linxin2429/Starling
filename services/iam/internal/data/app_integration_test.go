//go:build integration

package data_test

import (
	"bytes"
	"context"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// appEnv 在 userEnv 之上提供应用与访问密钥仓储（负责人用户、部门由 userEnv 准备）。
type appEnv struct {
	*userEnv
	apps *data.AppRepo
	keys *data.AccessKeyRepo
}

func newAppEnv(t *testing.T) *appEnv {
	t.Helper()
	u := newUserEnv(t)
	return &appEnv{userEnv: u, apps: data.NewAppRepo(u.data), keys: data.NewAccessKeyRepo(u.data)}
}

// newApp 返回待插入的应用（字段按 InsertApp 的约定由调用方填好）。
func (a *appEnv) newApp(name string, owner uuid.UUID, createdBy string) *biz.App {
	now := a.clk.Now().UTC()
	return &biz.App{
		ID: idgen.New(), TenantID: a.tenant, DisplayName: name, State: biz.AppStateActive, OwnerUserID: owner,
		Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: createdBy, UpdatedBy: createdBy,
	}
}

func (a *appEnv) insertApp(t *testing.T, apps ...*biz.App) {
	t.Helper()
	for _, x := range apps {
		require.NoError(t, a.run(t.Context(), func(ctx context.Context) error { return a.apps.InsertApp(ctx, x) }))
	}
}

// getApp 在独立事务中读取应用。
func (a *appEnv) getApp(t *testing.T, id uuid.UUID) (*biz.App, error) {
	t.Helper()
	var out *biz.App
	err := a.run(t.Context(), func(ctx context.Context) error {
		var err error
		out, err = a.apps.GetApp(ctx, a.tenant, id, biz.LockNone)
		return err
	})
	return out, err
}

// newKey 返回待插入的访问密钥（密文为占位字节，expire 为 nil 表示长期有效）。
func (a *appEnv) newKey(appID uuid.UUID, expire *time.Time) *biz.AccessKey {
	now := a.clk.Now().UTC()
	id := idgen.New()
	ak, _ := data.NewCredentialGenerator().NewCredentials(a.tenant)
	return &biz.AccessKey{
		ID: id, TenantID: a.tenant, AppID: appID, AccessKeyID: ak,
		SecretCipher: []byte("cipher-" + id.String()), KeyVersion: 1, ExpireAt: expire, CreatedAt: now,
		UpdatedAt: now, CreatedBy: "user:creator", UpdatedBy: "user:creator",
	}
}

func (a *appEnv) insertKey(t *testing.T, keys ...*biz.AccessKey) {
	t.Helper()
	for _, k := range keys {
		require.NoError(t, a.run(t.Context(), func(ctx context.Context) error { return a.keys.InsertAccessKey(ctx, k) }))
	}
}

func appIDs(apps []*biz.App) []uuid.UUID {
	out := make([]uuid.UUID, len(apps))
	for i, x := range apps {
		out[i] = x.ID
	}
	return out
}

func keyIDs(keys []*biz.AccessKey) []uuid.UUID {
	out := make([]uuid.UUID, len(keys))
	for i, k := range keys {
		out[i] = k.ID
	}
	return out
}

func timePtr(t time.Time) *time.Time { return &t }

func TestAppRepoInsertAndGet(t *testing.T) {
	a := newAppEnv(t)
	full := a.newApp("full", idgen.New(), "user:creator")
	full.Description = "描述"
	full.Scopes = []string{"a:b:c", "device:*:read"}
	// cidr[] 往返：IPv4 网段与单 IP、IPv6 网段与单 IP（顺序原样保留）。
	full.IPAllowlist = []netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("192.0.2.1/32"),
		netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("::1/128"),
	}
	full.RateLimit = &biz.AppRateLimit{RPS: 100, Burst: 200}
	rpsOnly := a.newApp("rps-only", idgen.New(), "user:creator")
	rpsOnly.RateLimit = &biz.AppRateLimit{RPS: 50}
	bare := a.newApp("bare", idgen.New(), "system:iam")
	bare.State = biz.AppStateDisabled
	a.insertApp(t, full, rpsOnly, bare)

	for _, want := range []*biz.App{full, rpsOnly, bare} {
		got, err := a.getApp(t, want.ID)
		require.NoError(t, err)
		assert.True(t, got.CreatedAt.Equal(testNow))
		assert.True(t, got.UpdatedAt.Equal(testNow))
		got.CreatedAt, got.UpdatedAt = want.CreatedAt, want.UpdatedAt
		assert.Equal(t, want, got, want.DisplayName)
	}
	var burst *int32
	require.NoError(t, a.run(t.Context(), func(ctx context.Context) error {
		return a.d.App.Conn(ctx).Raw("SELECT rate_limit_burst FROM app WHERE id = ?", rpsOnly.ID).Scan(&burst).Error
	}))
	assert.Nil(t, burst, "burst 为 0 时库中为 NULL")

	_, err := a.getApp(t, idgen.New())
	require.ErrorIs(t, err, biz.ErrAppNotFound)
	assert.Contains(t, errorx.From(err).Metadata(), "app_id")

	dup := a.newApp("full", idgen.New(), "user:creator")
	err = a.run(t.Context(), func(ctx context.Context) error { return a.apps.InsertApp(ctx, dup) })
	require.ErrorIs(t, err, biz.ErrAppNameDuplicated)
	assert.Equal(t, "full", errorx.From(err).Metadata()["display_name"])

	// 显示名只在租户内唯一。
	other := a.d.CreateTenant(t, testutil.TenantSpec{})
	same := a.newApp("full", idgen.New(), "user:creator")
	same.TenantID = other
	require.NoError(t, a.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		return a.apps.InsertApp(ctx, same)
	}))
}

func TestAppRepoUpdate(t *testing.T) {
	a := newAppEnv(t)
	x, y := a.newApp("x", idgen.New(), "user:creator"), a.newApp("y", idgen.New(), "user:creator")
	a.insertApp(t, x, y)
	a.clk.Advance(time.Minute)
	actor := idgen.New()
	ctx := asUser(t.Context(), actor)

	update := func(patch biz.AppPatch) (*biz.App, error) {
		var out *biz.App
		err := a.run(ctx, func(ctx context.Context) error {
			var err error
			out, err = a.apps.UpdateApp(ctx, a.tenant, x.ID, patch)
			return err
		})
		return out, err
	}
	name, desc, owner := "x2", "新描述", idgen.New()
	scopes := []string{"a:b:c"}
	allow := []netip.Prefix{netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("192.0.2.0/24")}
	got, err := update(biz.AppPatch{
		DisplayName: &name, Description: &desc, Scopes: &scopes, IPAllowlist: &allow, SetRateLimit: true,
		RateLimit: &biz.AppRateLimit{RPS: 10, Burst: 20}, OwnerUserID: &owner,
	})
	require.NoError(t, err)
	assert.Equal(t, "x2", got.DisplayName)
	assert.Equal(t, "新描述", got.Description)
	assert.Equal(t, scopes, got.Scopes)
	assert.Equal(t, allow, got.IPAllowlist)
	assert.Equal(t, &biz.AppRateLimit{RPS: 10, Burst: 20}, got.RateLimit)
	assert.Equal(t, owner, got.OwnerUserID)
	assert.Equal(t, int64(2), got.Revision)
	assert.True(t, got.UpdatedAt.Equal(testNow.Add(time.Minute)))
	assert.True(t, got.CreatedAt.Equal(testNow), "RETURNING 带回未修改的列")
	assert.Equal(t, "user:"+actor.String(), got.UpdatedBy)
	assert.Equal(t, "user:creator", got.CreatedBy)
	stored, err := a.getApp(t, x.ID)
	require.NoError(t, err)
	assert.Equal(t, got, stored, "RETURNING 与库中一致")

	// 只改一个字段时其余不变；清除限流与白名单、清空 scopes。
	empty := []string{}
	noAllow := []netip.Prefix{}
	got, err = update(biz.AppPatch{Scopes: &empty, IPAllowlist: &noAllow, SetRateLimit: true})
	require.NoError(t, err)
	assert.Nil(t, got.Scopes)
	assert.Nil(t, got.IPAllowlist)
	assert.Nil(t, got.RateLimit)
	assert.Equal(t, "x2", got.DisplayName)
	assert.Equal(t, int64(3), got.Revision)
	got, err = update(biz.AppPatch{SetRateLimit: true, RateLimit: &biz.AppRateLimit{RPS: 5}})
	require.NoError(t, err)
	assert.Equal(t, &biz.AppRateLimit{RPS: 5}, got.RateLimit)

	// 只改角色时 biz 传入空 patch：仍递增 revision 并刷新更新时间与更新人（etag 随角色变化），其余列不变。
	prev := got
	a.clk.Advance(time.Minute)
	got, err = update(biz.AppPatch{})
	require.NoError(t, err)
	assert.Equal(t, prev.Revision+1, got.Revision)
	assert.True(t, got.UpdatedAt.Equal(testNow.Add(2*time.Minute)))
	assert.Equal(t, "user:"+actor.String(), got.UpdatedBy)
	want := *prev
	want.Revision, want.UpdatedAt, want.UpdatedBy = got.Revision, got.UpdatedAt, got.UpdatedBy
	assert.Equal(t, &want, got, "只变更 revision、updated_at、updated_by")
	stored, err = a.getApp(t, x.ID)
	require.NoError(t, err)
	assert.Equal(t, got, stored, "空 patch 的 RETURNING 与库中一致")

	dupName := "y"
	_, err = update(biz.AppPatch{DisplayName: &dupName})
	require.ErrorIs(t, err, biz.ErrAppNameDuplicated)
	assert.Equal(t, "y", errorx.From(err).Metadata()["display_name"])

	var st *biz.App
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		var err error
		st, err = a.apps.SetAppState(ctx, a.tenant, x.ID, biz.AppStateDisabled)
		return err
	}))
	assert.Equal(t, biz.AppStateDisabled, st.State)
	assert.Equal(t, int64(6), st.Revision)

	missing := idgen.New()
	err = a.run(ctx, func(ctx context.Context) error {
		_, err := a.apps.UpdateApp(ctx, a.tenant, missing, biz.AppPatch{DisplayName: &name})
		return err
	})
	require.ErrorIs(t, err, biz.ErrAppNotFound)
	err = a.run(ctx, func(ctx context.Context) error {
		_, err := a.apps.SetAppState(ctx, a.tenant, missing, biz.AppStateActive)
		return err
	})
	require.ErrorIs(t, err, biz.ErrAppNotFound)

	require.NoError(t, a.run(ctx, func(ctx context.Context) error { return a.apps.DeleteApp(ctx, a.tenant, y.ID) }))
	_, err = a.getApp(t, y.ID)
	require.ErrorIs(t, err, biz.ErrAppNotFound)
	err = a.run(ctx, func(ctx context.Context) error { return a.apps.DeleteApp(ctx, a.tenant, y.ID) })
	require.ErrorIs(t, err, biz.ErrAppNotFound)
	assert.Equal(t, y.ID.String(), errorx.From(err).Metadata()["app_id"])
}

// 行锁语义：持有方在事务中加锁后保持，竞争方以 lock_timeout 执行；需要等待的组合以 55P03 失败。
func TestAppRepoRowLocks(t *testing.T) {
	a := newAppEnv(t)
	ctx := t.Context()
	app := a.newApp("locked", idgen.New(), "s")
	a.insertApp(t, app)
	key := a.newKey(app.ID, nil)
	a.insertKey(t, key)
	getApp := func(lock biz.LockMode) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			_, err := a.apps.GetApp(ctx, a.tenant, app.ID, lock)
			return err
		}
	}
	getKey := func(lock biz.LockMode) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			_, err := a.keys.GetAccessKey(ctx, a.tenant, app.ID, key.ID, lock)
			return err
		}
	}
	cases := []struct {
		name     string
		hold, op func(ctx context.Context) error
		blocked  bool
	}{
		{"应用 FOR UPDATE 互斥", getApp(biz.LockUpdate), getApp(biz.LockUpdate), true},
		{"应用 FOR UPDATE 不阻塞普通读", getApp(biz.LockUpdate), getApp(biz.LockNone), false},
		{"应用 FOR SHARE 阻塞 FOR UPDATE", getApp(biz.LockShare), getApp(biz.LockUpdate), true},
		{"密钥 FOR UPDATE 互斥", getKey(biz.LockUpdate), getKey(biz.LockUpdate), true},
		{"密钥 FOR UPDATE 不阻塞普通读", getKey(biz.LockUpdate), getKey(biz.LockNone), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			held := make(chan struct{})
			release, open := holdGate(t)
			holder := goTx(ctx, a.userEnv, func(ctx context.Context) error {
				err := c.hold(ctx)
				close(held)
				if err != nil {
					return err
				}
				<-release
				return nil
			})
			<-held
			err := a.run(ctx, func(ctx context.Context) error {
				if err := a.d.App.Conn(ctx).Exec("SET LOCAL lock_timeout = '200ms'").Error; err != nil {
					return err
				}
				return c.op(ctx)
			})
			open()
			require.NoError(t, <-holder)
			if c.blocked {
				assert.Equal(t, db.SQLStateLockNotAvailable, db.SQLState(err), "应等待持有方释放：%v", err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestAppRepoListScope(t *testing.T) {
	a := newAppEnv(t)
	ctx := t.Context()
	da, daPath := a.department(t, uuid.Nil, "")
	da1, _ := a.department(t, da, daPath)
	db1, _ := a.department(t, uuid.Nil, "")
	owners := map[string]*biz.User{
		"ua": a.newUser("ua", da, "s"), "ua1": a.newUser("ua1", da1, "s"), "ub": a.newUser("ub", db1, "s"),
		"none": a.newUser("none", uuid.Nil, "s"), "gone": a.newUser("gone", da1, "s"),
	}
	for _, u := range owners {
		a.insert(t, u)
	}
	// 只设置 deleted_at、保留部门：确认可见性条件本身排除已删除的负责人。
	a.exec(t, "UPDATE iam_user SET deleted_at = now() WHERE id = ?", owners["gone"].ID)
	apps := map[string]*biz.App{
		"pa":    a.newApp("pa", owners["ua"].ID, "user:other"),
		"pa1":   a.newApp("pa1", owners["ua1"].ID, "user:other"),
		"pb":    a.newApp("pb", owners["ub"].ID, "user:other"),
		"pnone": a.newApp("pnone", owners["none"].ID, "user:me"),
		"pgone": a.newApp("pgone", owners["gone"].ID, "user:other"),
		"pmine": a.newApp("pmine", owners["ub"].ID, "user:me"),
	}
	for _, x := range apps {
		a.insertApp(t, x)
	}

	cases := []struct {
		name  string
		scope biz.OrgScope
		want  []string
	}{
		{"全部（含负责人已删除）", biz.OrgScope{All: true}, []string{"pa", "pa1", "pb", "pnone", "pgone", "pmine"}},
		{"子树：负责人在子树内", biz.OrgScope{SubtreeRoots: []uuid.UUID{da}}, []string{"pa", "pa1"}},
		{"子树：负责人在子树外", biz.OrgScope{SubtreeRoots: []uuid.UUID{da1}}, []string{"pa1"}},
		{"精确部门", biz.OrgScope{Departments: []uuid.UUID{db1}}, []string{"pb", "pmine"}},
		{"仅本人创建", biz.OrgScope{CreatedBy: "user:me"}, []string{"pnone", "pmine"}},
		{
			"组合为 OR",
			biz.OrgScope{SubtreeRoots: []uuid.UUID{da1}, Departments: []uuid.UUID{da}, CreatedBy: "user:me"},
			[]string{"pa1", "pa", "pnone", "pmine"},
		},
		{"空约束看不到任何数据", biz.OrgScope{}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			want := make([]uuid.UUID, 0, len(c.want))
			for _, k := range c.want {
				want = append(want, apps[k].ID)
			}
			require.NoError(t, a.run(ctx, func(ctx context.Context) error {
				list, err := a.apps.ListApps(ctx, a.tenant, listing.Query{}, c.scope)
				require.NoError(t, err)
				assert.ElementsMatch(t, want, appIDs(list))
				n, err := a.apps.CountApps(ctx, a.tenant, nil, c.scope)
				require.NoError(t, err)
				assert.Equal(t, int64(len(want)), n)
				return nil
			}))
		})
	}

	// MatchesNothing 时先校验过滤与排序：非法输入报错而不是返回空。
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		bad := []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "active"}}
		_, err := a.apps.ListApps(ctx, a.tenant, listing.Query{Filter: bad}, biz.OrgScope{})
		assert.Contains(t, errorx.From(err).Metadata(), "field.filter")
		_, err = a.apps.CountApps(ctx, a.tenant, bad, biz.OrgScope{})
		assert.Contains(t, errorx.From(err).Metadata(), "field.filter")
		_, err = a.apps.ListApps(ctx, a.tenant, listing.Query{OrderBy: []listing.OrderField{{Field: "owner"}}},
			biz.OrgScope{})
		assert.Contains(t, errorx.From(err).Metadata(), "field.order_by")
		return nil
	}))
}

func TestAppRepoListFilterOrderPage(t *testing.T) {
	a := newAppEnv(t)
	ctx := t.Context()
	names := []string{"a_b", "acx", "bob", "carol"}
	all := make([]*biz.App, 0, len(names))
	for _, name := range names {
		x := a.newApp(name, idgen.New(), "s")
		a.insertApp(t, x)
		all = append(all, x)
		a.clk.Advance(time.Second)
	}
	ax, acx, bob, carol := all[0], all[1], all[2], all[3]
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		_, err := a.apps.SetAppState(ctx, a.tenant, carol.ID, biz.AppStateDisabled)
		return err
	}))
	// 其他租户的应用不出现在列表与计数中。
	other := a.d.CreateTenant(t, testutil.TenantSpec{})
	noise := a.newApp("a_noise", idgen.New(), "s")
	noise.TenantID = other
	require.NoError(t, a.tx.InTx(ctx, other, func(ctx context.Context) error { return a.apps.InsertApp(ctx, noise) }))

	eq := func(field, value string) listing.FilterCondition {
		return listing.FilterCondition{Field: field, Op: listing.OpEq, Value: value}
	}
	prefix := func(field, value string) listing.FilterCondition {
		return listing.FilterCondition{Field: field, Op: listing.OpEq, Value: value, Prefix: true}
	}
	asc := func(f string) []listing.OrderField { return []listing.OrderField{{Field: f}} }
	desc := func(f string) []listing.OrderField { return []listing.OrderField{{Field: f, Desc: true}} }
	cases := []struct {
		name string
		q    listing.Query
		want []*biz.App
	}{
		{"默认创建时间倒序", listing.Query{}, []*biz.App{carol, bob, acx, ax}},
		{"创建时间升序", listing.Query{OrderBy: asc("create_time")}, []*biz.App{ax, acx, bob, carol}},
		{"显示名升序", listing.Query{OrderBy: asc("display_name")}, []*biz.App{ax, acx, bob, carol}},
		{"显示名降序", listing.Query{OrderBy: desc("display_name")}, []*biz.App{carol, bob, acx, ax}},
		{"状态", listing.Query{Filter: []listing.FilterCondition{eq("state", "STATE_DISABLED")}}, []*biz.App{carol}},
		{
			"显示名前缀（转义 _）",
			listing.Query{Filter: []listing.FilterCondition{prefix("display_name", "a_")}},
			[]*biz.App{ax},
		},
		{"显示名精确", listing.Query{Filter: []listing.FilterCondition{eq("display_name", "bob")}}, []*biz.App{bob}},
		{
			"组合过滤",
			listing.Query{Filter: []listing.FilterCondition{eq("state", "STATE_ACTIVE"), prefix("display_name", "a")}},
			[]*biz.App{acx, ax},
		},
		{"分页", listing.Query{Page: listing.Page{Offset: 1, Limit: 2}}, []*biz.App{bob, acx}},
		{"越过末尾", listing.Query{Page: listing.Page{Offset: 10, Limit: 2}}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.NoError(t, a.run(ctx, func(ctx context.Context) error {
				list, err := a.apps.ListApps(ctx, a.tenant, c.q, biz.OrgScope{All: true})
				require.NoError(t, err)
				assert.Equal(t, appIDs(c.want), appIDs(list))
				if c.q.Page.Limit == 0 {
					n, err := a.apps.CountApps(ctx, a.tenant, c.q.Filter, biz.OrgScope{All: true})
					require.NoError(t, err)
					assert.Equal(t, int64(len(c.want)), n, "计数与列表条件一致")
				}
				return nil
			}))
		})
	}
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		n, err := a.apps.CountApps(ctx, a.tenant, nil, biz.OrgScope{All: true})
		require.NoError(t, err)
		assert.Equal(t, int64(4), n, "租户应用总数")
		return nil
	}))
}

func TestAccessKeyRepo(t *testing.T) {
	a := newAppEnv(t)
	app, other := a.newApp("app", idgen.New(), "s"), a.newApp("other", idgen.New(), "s")
	a.insertApp(t, app, other)
	now := a.clk.Now().UTC()
	forever := a.newKey(app.ID, nil)
	a.clk.Advance(time.Second)
	future := a.newKey(app.ID, timePtr(now.Add(time.Hour)))
	a.clk.Advance(time.Second)
	past := a.newKey(app.ID, timePtr(now.Add(-time.Hour)))
	a.clk.Advance(time.Second)
	atNow := a.newKey(app.ID, timePtr(now))
	foreign := a.newKey(other.ID, nil)
	a.insertKey(t, forever, future, past, atNow, foreign)
	ctx := t.Context()

	dup := a.newKey(other.ID, nil)
	dup.AccessKeyID = forever.AccessKeyID
	dupErr := a.run(ctx, func(ctx context.Context) error { return a.keys.InsertAccessKey(ctx, dup) })
	require.True(t, db.IsUniqueViolation(dupErr, "uk_app_access_key_access_key_id"), "保留原始驱动错误：%v", dupErr)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(dupErr), "AK 冲突按内部错误返回")

	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		got, err := a.keys.GetAccessKey(ctx, a.tenant, app.ID, future.ID, biz.LockNone)
		require.NoError(t, err)
		assert.Nil(t, got.SecretCipher, "按 ID 读取不含密文")
		assert.True(t, got.ExpireAt.Equal(*future.ExpireAt))
		assert.True(t, got.CreatedAt.Equal(future.CreatedAt))
		got.SecretCipher, got.ExpireAt, got.CreatedAt, got.UpdatedAt = future.SecretCipher, future.ExpireAt,
			future.CreatedAt, future.UpdatedAt
		assert.Equal(t, future, got, "全部字段往返")

		_, err = a.keys.GetAccessKey(ctx, a.tenant, other.ID, future.ID, biz.LockNone)
		require.ErrorIs(t, err, biz.ErrAccessKeyNotFound, "不属于该应用的密钥不可见")
		_, err = a.keys.GetAccessKey(ctx, a.tenant, app.ID, idgen.New(), biz.LockNone)
		require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

		byAK, err := a.keys.GetAccessKeyByAKID(ctx, a.tenant, future.AccessKeyID)
		require.NoError(t, err)
		assert.Equal(t, future.ID, byAK.ID)
		assert.Equal(t, future.SecretCipher, byAK.SecretCipher, "按 AK 读取带密文")
		assert.Equal(t, uint32(1), byAK.KeyVersion)
		_, err = a.keys.GetAccessKeyByAKID(ctx, a.tenant, "ak1-nope")
		require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

		n, err := a.keys.CountValidAccessKeys(ctx, a.tenant, app.ID, now)
		require.NoError(t, err)
		assert.Equal(t, 2, n, "长期有效与未来过期计入，已过期与恰好等于 now 不计入")

		list, err := a.keys.ListAccessKeys(ctx, a.tenant, app.ID, listing.Page{Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{atNow.ID, past.ID, future.ID, forever.ID}, keyIDs(list), "创建时间倒序，含已过期")
		for _, k := range list {
			assert.Nil(t, k.SecretCipher)
		}
		list, err = a.keys.ListAccessKeys(ctx, a.tenant, app.ID, listing.Page{Offset: 1, Limit: 2})
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{past.ID, future.ID}, keyIDs(list))

		aks, err := a.keys.AccessKeyIDsOfApp(ctx, a.tenant, app.ID)
		require.NoError(t, err)
		assert.ElementsMatch(t,
			[]string{forever.AccessKeyID, future.AccessKeyID, past.AccessKeyID, atNow.AccessKeyID}, aks)
		assert.IsNonDecreasing(t, aks, "AK 升序")
		aks, err = a.keys.AccessKeyIDsOfApp(ctx, a.tenant, idgen.New())
		require.NoError(t, err)
		assert.Equal(t, []string{}, aks)
		return nil
	}))

	// 错误租户的事务上下文（RLS）查不到，即使显式给出正确的租户 ID。
	stranger := a.d.CreateTenant(t, testutil.TenantSpec{})
	err := a.tx.InTx(ctx, stranger, func(ctx context.Context) error {
		_, err := a.keys.GetAccessKeyByAKID(ctx, a.tenant, future.AccessKeyID)
		return err
	})
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

	// SetAccessKeyExpiry：更新过期时间、updated_at / updated_by，返回更新后的密钥。
	a.clk.Advance(time.Minute)
	actor := idgen.New()
	end := now.Add(10 * time.Minute)
	require.NoError(t, a.run(asUser(ctx, actor), func(ctx context.Context) error {
		got, err := a.keys.SetAccessKeyExpiry(ctx, a.tenant, forever.ID, end)
		require.NoError(t, err)
		assert.True(t, got.ExpireAt.Equal(end))
		assert.True(t, got.UpdatedAt.Equal(a.clk.Now()))
		assert.Equal(t, "user:"+actor.String(), got.UpdatedBy)
		assert.Equal(t, "user:creator", got.CreatedBy)
		assert.Nil(t, got.SecretCipher)
		_, err = a.keys.SetAccessKeyExpiry(ctx, a.tenant, idgen.New(), end)
		require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)
		n, err := a.keys.CountValidAccessKeys(ctx, a.tenant, app.ID, end)
		require.NoError(t, err)
		assert.Equal(t, 1, n, "过期时间恰好为 end 的密钥在 end 时刻失效")
		return nil
	}))

	// DeleteAccessKey 返回删除前的值；不属于该应用或不存在报错。
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		_, err := a.keys.DeleteAccessKey(ctx, a.tenant, other.ID, future.ID)
		require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)
		got, err := a.keys.DeleteAccessKey(ctx, a.tenant, app.ID, future.ID)
		require.NoError(t, err)
		assert.Equal(t, future.ID, got.ID)
		assert.Equal(t, future.AccessKeyID, got.AccessKeyID)
		assert.True(t, got.ExpireAt.Equal(*future.ExpireAt))
		_, err = a.keys.DeleteAccessKey(ctx, a.tenant, app.ID, future.ID)
		require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

		deleted, err := a.keys.DeleteAppAccessKeys(ctx, a.tenant, app.ID)
		require.NoError(t, err)
		assert.Equal(t, sortedIDs(forever.ID, past.ID, atNow.ID), keyIDs(deleted), "按 ID 升序返回全部被删除的密钥（含已过期）")
		aks, err := a.keys.AccessKeyIDsOfApp(ctx, a.tenant, app.ID)
		require.NoError(t, err)
		assert.Empty(t, aks)
		deleted, err = a.keys.DeleteAppAccessKeys(ctx, a.tenant, app.ID)
		require.NoError(t, err)
		assert.Empty(t, deleted)
		_, err = a.keys.GetAccessKey(ctx, a.tenant, other.ID, foreign.ID, biz.LockNone)
		require.NoError(t, err, "其他应用的密钥不受影响")
		return nil
	}))
}

func TestAccessKeyRepoDeleteExpired(t *testing.T) {
	a := newAppEnv(t)
	ctx := t.Context()
	app, app2 := a.newApp("app", idgen.New(), "s"), a.newApp("app2", idgen.New(), "s")
	a.insertApp(t, app, app2)
	now := a.clk.Now().UTC()
	before := now.Add(-biz.AccessKeyRetentionAfterExpiry)
	old1 := a.newKey(app.ID, timePtr(before.Add(-3*time.Hour)))
	old2 := a.newKey(app2.ID, timePtr(before.Add(-2*time.Hour)))
	old3 := a.newKey(app.ID, timePtr(before.Add(-time.Hour)))
	edge := a.newKey(app.ID, timePtr(before))                // 恰好等于 before：不删除
	recent := a.newKey(app.ID, timePtr(now.Add(-time.Hour))) // 已过期但在保留期内
	valid := a.newKey(app.ID, nil)
	a.insertKey(t, old1, old2, old3, edge, recent, valid)
	// 其他租户更早过期的密钥不受影响。
	other := a.d.CreateTenant(t, testutil.TenantSpec{})
	foreign := a.newKey(idgen.New(), timePtr(before.Add(-10*time.Hour)))
	foreign.TenantID = other
	require.NoError(t, a.tx.InTx(ctx, other, func(ctx context.Context) error {
		return a.keys.InsertAccessKey(ctx, foreign)
	}))

	deleteExpired := func(limit int) (int, error) {
		var n int
		err := a.run(ctx, func(ctx context.Context) error {
			if err := a.d.App.Conn(ctx).Exec("SET LOCAL lock_timeout = '200ms'").Error; err != nil {
				return err
			}
			var err error
			n, err = a.keys.DeleteExpiredAccessKeys(ctx, a.tenant, before, limit)
			return err
		})
		return n, err
	}
	remaining := func() []uuid.UUID {
		var ids []uuid.UUID
		require.NoError(t, a.run(ctx, func(ctx context.Context) error {
			return a.d.App.Conn(ctx).Raw("SELECT id FROM app_access_key WHERE tenant_id = ? ORDER BY id", a.tenant).
				Scan(&ids).Error
		}))
		return ids
	}

	// 另一事务锁住最早过期的 old1：清理立即返回（不等待锁），跳过 old1、按过期时间删除其余至多 limit 个。
	held := make(chan struct{})
	release, open := holdGate(t)
	holder := goTx(ctx, a.userEnv, func(ctx context.Context) error {
		_, err := a.keys.GetAccessKey(ctx, a.tenant, app.ID, old1.ID, biz.LockUpdate)
		close(held)
		if err != nil {
			return err
		}
		<-release
		return nil
	})
	<-held
	n, err := deleteExpired(1)
	require.NoError(t, err, "SKIP LOCKED 不等待持锁事务")
	assert.Equal(t, 1, n, "limit 生效")
	assert.NotContains(t, remaining(), old2.ID, "跳过被锁的 old1 后删除下一个最早过期的 old2")
	n, err = deleteExpired(10)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "只剩 old3 可删，old1 仍被锁定")
	open()
	require.NoError(t, <-holder)
	assert.ElementsMatch(t, []uuid.UUID{old1.ID, edge.ID, recent.ID, valid.ID}, remaining())

	// 持锁事务结束后，下一轮删除被跳过的行。
	n, err = deleteExpired(10)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.ElementsMatch(t, []uuid.UUID{edge.ID, recent.ID, valid.ID}, remaining())
	n, err = deleteExpired(10)
	require.NoError(t, err)
	assert.Zero(t, n)

	require.NoError(t, a.tx.InTx(ctx, other, func(ctx context.Context) error {
		_, err := a.keys.GetAccessKeyByAKID(ctx, other, foreign.AccessKeyID)
		return err
	}), "其他租户的密钥不受影响")
}

// SecretSealer 使用真实信封加密（本地 KMS + db_dek 池）：往返、AAD 绑定行 ID 与租户、密文不含明文；
// 经仓储写入与按 AK 读出的密文同样可解密。
func TestSecretSealerEnvelope(t *testing.T) {
	a := newAppEnv(t)
	ctx := t.Context()
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	dekStore, err := data.NewDEKStore(a.d.DEK, nil, a.clk, idgen.V7{})
	require.NoError(t, err)
	envelope, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), dekStore, a.clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	sealer, err := data.NewSecretSealer(envelope)
	require.NoError(t, err)

	app := a.newApp("app", idgen.New(), "s")
	a.insertApp(t, app)
	akid, secret := data.NewCredentialGenerator().NewCredentials(a.tenant)
	key := a.newKey(app.ID, nil)
	key.AccessKeyID = akid
	key.SecretCipher, key.KeyVersion, err = sealer.SealSecret(ctx, a.tenant, key.ID, secret)
	require.NoError(t, err)
	assert.EqualValues(t, 1, key.KeyVersion)
	assert.False(t, bytes.Contains(key.SecretCipher, []byte(secret)), "密文不含 SK 明文")
	a.insertKey(t, key)

	var stored *biz.AccessKey
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		var err error
		stored, err = a.keys.GetAccessKeyByAKID(ctx, a.tenant, akid)
		return err
	}))
	pt, err := sealer.OpenSecret(ctx, a.tenant, stored.ID, stored.SecretCipher)
	require.NoError(t, err)
	assert.Equal(t, secret, string(pt))

	_, err = sealer.OpenSecret(ctx, a.tenant, idgen.New(), stored.SecretCipher)
	require.Error(t, err, "换一个密钥行 ID 解密失败")
	assert.NotContains(t, err.Error(), secret)
	other := a.d.CreateTenant(t, testutil.TenantSpec{})
	_, err = sealer.OpenSecret(ctx, other, stored.ID, stored.SecretCipher)
	require.Error(t, err, "换一个租户解密失败")
	assert.NotContains(t, err.Error(), secret)
}

// TestRevokerDisableAppsByOwnerValues 覆盖负责人联动禁用返回的前后值（D14）：只返回有效的应用，前后值的状态、
// revision 与角色正确，AK 齐全；再次调用为空。
func TestRevokerDisableAppsByOwnerValues(t *testing.T) {
	a := newAppEnv(t)
	owner := idgen.New()
	active, disabled := a.newApp("active", owner, "s"), a.newApp("disabled", owner, "s")
	disabled.State = biz.AppStateDisabled
	a.insertApp(t, active, disabled, a.newApp("others", idgen.New(), "s"))
	key := a.newKey(active.ID, nil)
	a.insertKey(t, key)
	roles := []uuid.UUID{idgen.New(), idgen.New()}
	for i, r := range roles {
		a.exec(t, `INSERT INTO role (id, tenant_id, code, display_name, data_scope, created_by, updated_by)
VALUES (?, ?, ?, ?, 'all', 's', 's')`, r, a.tenant, "r"+strconv.Itoa(i), "r"+strconv.Itoa(i))
		a.exec(t, `INSERT INTO role_binding (id, tenant_id, subject_type, subject_id, role_id, created_by, updated_by)
VALUES (?, ?, 'app', ?, ?, 's', 's')`, idgen.New(), a.tenant, active.ID, r)
	}
	a.clk.Advance(time.Minute)
	revoker := data.NewRevokerRepo(a.data)
	actor := idgen.New()
	ctx := asUser(t.Context(), actor)

	var apps []biz.OwnedApp
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		var err error
		apps, err = revoker.DisableAppsByOwner(ctx, a.tenant, owner)
		return err
	}))
	require.Len(t, apps, 1)
	got := apps[0]
	assert.Equal(t, active.ID, got.AppID)
	assert.Equal(t, "active", got.DisplayName)
	assert.True(t, got.Disabled)
	assert.Equal(t, []string{key.AccessKeyID}, got.AccessKeyIDs)
	require.NotNil(t, got.Before)
	require.NotNil(t, got.After)
	assert.Equal(t, biz.AppStateActive, got.Before.App.State)
	assert.Equal(t, biz.AppStateDisabled, got.After.App.State)
	assert.Equal(t, got.Before.App.Revision+1, got.After.App.Revision)
	assert.True(t, got.After.App.UpdatedAt.Equal(testNow.Add(time.Minute)))
	assert.Equal(t, "user:"+actor.String(), got.After.App.UpdatedBy)
	want := sortedIDs(roles...)
	assert.Equal(t, want, got.Before.RoleIDs, "角色 ID 升序")
	assert.Equal(t, want, got.After.RoleIDs)
	stored, err := a.getApp(t, active.ID)
	require.NoError(t, err)
	assert.Equal(t, got.After.App, stored, "RETURNING 与库中一致")

	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		again, err := revoker.DisableAppsByOwner(ctx, a.tenant, owner)
		require.NoError(t, err)
		assert.NotNil(t, again)
		assert.Empty(t, again, "再次调用没有可禁用的应用")
		return nil
	}))
}
