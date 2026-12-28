package biz_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 访问密钥用例的测试数据：appKeyID 为已有密钥，签发的新密钥 AK / SK 固定。
var (
	appKeyID     = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f1")
	appOldAK     = "ak1-old"
	appNewAK     = "ak1-new"
	appNewSecret = "sk-plain-new"
	appCipher    = []byte("cipher")
)

// appKey 返回应用 appID 的密钥 appKeyID（expire 为 nil 表示长期有效）。
func appKey(expire *time.Time) *biz.AccessKey {
	return &biz.AccessKey{
		ID: appKeyID, TenantID: tenantA, AppID: appID, AccessKeyID: appOldAK, KeyVersion: 1, ExpireAt: expire,
		CreatedAt: appNow.Add(-time.Hour), UpdatedAt: appNow.Add(-time.Hour), CreatedBy: "user:x", UpdatedBy: "user:x",
	}
}

// timeAt 返回 t 的指针。
func timeAt(t time.Time) *time.Time { return &t }

// expectSeal 登记凭据生成与 SK 加密，并断言加密发生在任何事务之前；返回加密时使用的密钥 ID。
func (e *appEnv) expectSeal() *uuid.UUID {
	var keyID uuid.UUID
	e.creds.EXPECT().NewCredentials(tenantA).Return(appNewAK, appNewSecret)
	e.sealer.EXPECT().SealSecret(gomock.Any(), tenantA, gomock.Any(), appNewSecret).
		DoAndReturn(func(_ context.Context, _, id uuid.UUID, _ string) ([]byte, uint32, error) {
			assert.Empty(e.t, e.tx.tenants, "SealSecret 必须在事务之前调用")
			keyID = id
			return appCipher, 7, nil
		})
	return &keyID
}

// expectIssuable 登记签发 / 轮换的前置读取：应用行 FOR UPDATE 与全貌（full）。
func (e *appEnv) expectIssuable(a *biz.App, roles []*biz.Role) {
	e.expectGet(a, biz.LockUpdate)
	e.expectLoad(a, roles, appUser(appOwnerID, userDeptA), true)
}

// assertKeyAuditValue 断言审计值不含 SK 与密文。
func assertKeyAuditValue(t *testing.T, v any) *biz.AccessKeyView {
	t.Helper()
	kv, ok := v.(*biz.AccessKeyView)
	require.True(t, ok, "%T", v)
	assert.Empty(t, kv.Secret, "审计值不含 SK")
	assert.Nil(t, kv.Key.SecretCipher, "审计值不含密文")
	return kv
}

func TestAppCreateAccessKey(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		in     biz.AccessKeyCreate
		expire *time.Time
	}{
		{name: "长期有效", in: biz.AccessKeyCreate{AppID: appID}},
		{name: "ttl 换算为过期时间", in: biz.AccessKeyCreate{AppID: appID, TTL: new(time.Hour)}, expire: timeAt(appNow.Add(time.Hour))},
		{
			name:   "指定过期时间（恰为 3 年）",
			in:     biz.AccessKeyCreate{AppID: appID, ExpireAt: timeAt(appNow.Add(biz.MaxAccessKeyLifetime))},
			expire: timeAt(appNow.Add(biz.MaxAccessKeyLifetime)),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.low()
			keyID := e.expectSeal()
			e.expectIssuable(appApp(), []*biz.Role{lowRole()})
			var inserted *biz.AccessKey
			gomock.InOrder(
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(1, nil),
				e.keys.EXPECT().InsertAccessKey(gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, k *biz.AccessKey) error {
						inserted = k
						assert.Empty(t, e.auditor.entries, "审计在写入之后")
						return nil
					}),
			)
			v, err := e.uc.CreateAccessKey(ctx, tc.in)
			require.NoError(t, err)
			require.NotNil(t, inserted)
			actor := "user:" + userAdminID.String()
			assert.Equal(t, &biz.AccessKey{
				ID: *keyID, TenantID: tenantA, AppID: appID, AccessKeyID: appNewAK, SecretCipher: appCipher, KeyVersion: 7,
				ExpireAt: tc.expire, CreatedAt: appNow, UpdatedAt: appNow, CreatedBy: actor, UpdatedBy: actor,
			}, inserted)
			assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants)

			assert.Equal(t, appNewSecret, v.Secret, "返回值含一次性 SK")
			assert.Nil(t, v.Key.SecretCipher)
			assert.False(t, v.Expired)
			assert.Equal(t, tc.expire, v.Key.ExpireAt)

			require.Equal(t, []string{"access_key.created"}, e.auditActions())
			got := e.auditor.entries[0]
			assert.Equal(t, biz.AccessKeyResourceType, got.ResourceType)
			assert.Equal(t, "apps/"+appID.String()+"/accessKeys/"+keyID.String(), got.ResourceName)
			assert.True(t, got.Old == nil)
			assert.Equal(t, appNewAK, assertKeyAuditValue(t, got.New).Key.AccessKeyID)
			assert.Empty(t, e.events.events, "CreateAccessKey 不发布事件")
		})
	}
}

func TestAppCreateAccessKeyInputErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		in    biz.AccessKeyCreate
		field string
	}{
		{
			name: "ttl 与 expire_time 同时给出", field: "field.access_key.ttl",
			in: biz.AccessKeyCreate{AppID: appID, TTL: new(time.Hour), ExpireAt: timeAt(appNow.Add(time.Hour))},
		},
		{
			name: "过去的 expire_time", field: "field.access_key.expire_time",
			in: biz.AccessKeyCreate{AppID: appID, ExpireAt: timeAt(appNow.Add(-time.Second))},
		},
		{
			name: "expire_time 恰为当前时间", field: "field.access_key.expire_time",
			in: biz.AccessKeyCreate{AppID: appID, ExpireAt: timeAt(appNow)},
		},
		{
			name: "expire_time 超过 3 年", field: "field.access_key.expire_time",
			in: biz.AccessKeyCreate{AppID: appID, ExpireAt: timeAt(appNow.Add(biz.MaxAccessKeyLifetime + time.Second))},
		},
		{name: "ttl 为 0", field: "field.access_key.ttl", in: biz.AccessKeyCreate{AppID: appID, TTL: new(time.Duration(0))}},
		{
			name: "ttl 超过 3 年", field: "field.access_key.ttl",
			in: biz.AccessKeyCreate{AppID: appID, TTL: new(biz.MaxAccessKeyLifetime + time.Second)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// 输入错误时不生成凭据、不加密、不进入事务（mock 未登记 NewCredentials / SealSecret）。
			e := newAppEnv(t)
			_, err := e.uc.CreateAccessKey(e.admin(), tc.in)
			assertAppErr(t, err, "INVALID_ARGUMENT", nil)
			assert.Contains(t, errorx.From(err).Metadata(), tc.field)
			assert.Empty(t, e.tx.tenants)
		})
	}
}

func TestAppCreateAccessKeySealFailure(t *testing.T) {
	t.Parallel()
	e := newAppEnv(t)
	e.creds.EXPECT().NewCredentials(tenantA).Return(appNewAK, appNewSecret)
	e.sealer.EXPECT().SealSecret(gomock.Any(), tenantA, gomock.Any(), appNewSecret).
		Return(nil, uint32(0), fmt.Errorf("加密访问密钥 SK: %w", errUserBoom))
	_, err := e.uc.CreateAccessKey(e.admin(), biz.AccessKeyCreate{AppID: appID})
	require.ErrorIs(t, err, errUserBoom)
	assert.NotContains(t, err.Error(), appNewSecret, "错误信息不含 SK")
	assert.Empty(t, e.tx.tenants, "加密失败时不进入事务")
	assert.Empty(t, e.auditor.entries)
}

func TestAppCreateAccessKeyErrors(t *testing.T) {
	t.Parallel()
	disabled := appWith(appApp(), func(x *biz.App) { x.State = biz.AppStateDisabled })
	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		app    *biz.App
		roles  []*biz.Role
		owner  *biz.User
		setup  func(e *appEnv)
		reason string
		md     map[string]string
		is     error
	}{
		{
			name: "高权限应用不可管理", caller: (*appEnv).low, roles: []*biz.Role{hiRole()},
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "target", "app_id": appID.String()},
		},
		{
			name: "应用不可见", caller: (*appEnv).dept, owner: appUser(appOwnerID, userDeptB), reason: "APP_NOT_FOUND",
			md: map[string]string{"app_id": appID.String()},
		},
		{
			name: "应用已禁用", caller: (*appEnv).admin, app: disabled, reason: "APP_DISABLED",
			md: map[string]string{"app_id": appID.String()},
		},
		{
			name: "有效密钥已满 2 个", caller: (*appEnv).admin, reason: "ACCESS_KEY_LIMIT_EXCEEDED",
			md: map[string]string{"limit": "2"},
			setup: func(e *appEnv) {
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(2, nil)
			},
		},
		{
			name: "统计有效密钥失败", caller: (*appEnv).admin, is: errUserBoom,
			setup: func(e *appEnv) {
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(0, errUserBoom)
			},
		},
		{
			name: "写入失败", caller: (*appEnv).admin, is: errUserBoom,
			setup: func(e *appEnv) {
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(0, nil)
				e.keys.EXPECT().InsertAccessKey(gomock.Any(), gomock.Any()).Return(errUserBoom)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := tc.caller(e)
			e.expectSeal()
			a, roles, owner := appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA)
			if tc.app != nil {
				a = tc.app
			}
			if tc.roles != nil {
				roles = tc.roles
			}
			if tc.owner != nil {
				owner = tc.owner
			}
			e.expectGet(a, biz.LockUpdate)
			e.expectLoad(a, roles, owner, true)
			if tc.setup != nil {
				tc.setup(e)
			}
			_, err := e.uc.CreateAccessKey(ctx, biz.AccessKeyCreate{AppID: appID})
			if tc.is != nil {
				require.ErrorIs(t, err, tc.is)
			} else {
				assertAppErr(t, err, tc.reason, tc.md)
			}
			assert.Empty(t, e.auditor.entries)
			assert.Empty(t, e.events.events)
		})
	}

	// 应用行读取失败（如不存在）原样返回。
	e := newAppEnv(t)
	ctx := e.admin()
	e.expectSeal()
	e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockUpdate).Return(nil, biz.ErrAppNotFound)
	_, err := e.uc.CreateAccessKey(ctx, biz.AccessKeyCreate{AppID: appID})
	require.ErrorIs(t, err, biz.ErrAppNotFound)
}

func TestAppRotateAccessKey(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		grace *time.Duration
		old   *time.Time
		valid int
		// end 为旧密钥轮换后的过期时间；shorten 为是否更新旧密钥（记 rotated、发布事件）。
		end     time.Time
		shorten bool
		expired bool
	}{
		{name: "默认宽限 24 小时", valid: 1, end: appNow.Add(24 * time.Hour), shorten: true},
		{name: "宽限 0 立即失效（已有 2 个有效密钥）", grace: new(time.Duration(0)), valid: 2, end: appNow, shorten: true, expired: true},
		{
			name: "旧密钥较晚的过期时间被缩短", grace: new(time.Hour), old: timeAt(appNow.Add(48 * time.Hour)), valid: 1,
			end: appNow.Add(time.Hour), shorten: true,
		},
		{
			name: "旧密钥已有更早的过期时间：不缩短也不延长", old: timeAt(appNow.Add(time.Hour)), valid: 1,
			end: appNow.Add(time.Hour),
		},
		{
			name: "旧密钥过期时间恰为宽限期结束：不更新", grace: new(time.Hour), old: timeAt(appNow.Add(time.Hour)), valid: 1,
			end: appNow.Add(time.Hour),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.admin()
			keyID := e.expectSeal()
			e.expectIssuable(appApp(), []*biz.Role{lowRole()})
			old := appKey(tc.old)
			updated := appKey(&tc.end)
			updated.UpdatedAt = appNow
			calls := []any{
				e.keys.EXPECT().GetAccessKey(gomock.Any(), tenantA, appID, appKeyID, biz.LockUpdate).Return(old, nil),
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(tc.valid, nil),
			}
			if tc.shorten {
				calls = append(calls, e.keys.EXPECT().SetAccessKeyExpiry(gomock.Any(), tenantA, appKeyID, tc.end).
					Return(updated, nil))
			}
			calls = append(calls, e.keys.EXPECT().InsertAccessKey(gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, k *biz.AccessKey) error {
					assert.Equal(t, *keyID, k.ID)
					assert.Nil(t, k.ExpireAt, "新密钥长期有效")
					assert.Equal(t, appNow, k.CreatedAt)
					return nil
				}))
			gomock.InOrder(calls...)

			r, err := e.uc.RotateAccessKey(ctx, appID, appKeyID, tc.grace)
			require.NoError(t, err)
			assert.Equal(t, appNewSecret, r.New.Secret)
			assert.Equal(t, appNewAK, r.New.Key.AccessKeyID)
			assert.Nil(t, r.New.Key.SecretCipher)
			assert.Empty(t, r.Old.Secret)
			require.NotNil(t, r.Old.Key.ExpireAt)
			assert.Equal(t, tc.end, *r.Old.Key.ExpireAt)
			assert.Equal(t, tc.expired, r.Old.Expired)

			if !tc.shorten {
				assert.Equal(t, []string{"access_key.created"}, e.auditActions())
				assert.Empty(t, e.events.events, "旧密钥未变化时不发布事件")
				return
			}
			assert.Equal(t, []biz.AppChanged{{AppID: appID, AccessKeyIDs: []string{appOldAK}, Change: biz.AppAccessKeyRotated}},
				e.appChanges(), "只列出旧 AK")
			require.Equal(t, []string{"access_key.rotated", "access_key.created"}, e.auditActions())
			rotated := e.auditor.entries[0]
			assert.Equal(t, "apps/"+appID.String()+"/accessKeys/"+appKeyID.String(), rotated.ResourceName)
			assert.Equal(t, []string{"expire_time"}, rotated.ChangedFields)
			assert.Equal(t, tc.old, assertKeyAuditValue(t, rotated.Old).Key.ExpireAt)
			assert.Equal(t, tc.end, *assertKeyAuditValue(t, rotated.New).Key.ExpireAt)
			created := e.auditor.entries[1]
			assert.Equal(t, "apps/"+appID.String()+"/accessKeys/"+keyID.String(), created.ResourceName)
			assert.True(t, created.Old == nil)
			assertKeyAuditValue(t, created.New)
		})
	}
}

func TestAppRotateAccessKeyErrors(t *testing.T) {
	t.Parallel()
	disabled := appWith(appApp(), func(x *biz.App) { x.State = biz.AppStateDisabled })
	getOld := func(k *biz.AccessKey, err error) func(e *appEnv) {
		return func(e *appEnv) {
			e.keys.EXPECT().GetAccessKey(gomock.Any(), tenantA, appID, appKeyID, biz.LockUpdate).Return(k, err)
		}
	}
	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		grace  *time.Duration
		app    *biz.App
		roles  []*biz.Role
		setup  func(e *appEnv)
		reason string
		md     map[string]string
		is     error
	}{
		{
			name: "两个有效密钥时宽限大于 0 被拒", grace: new(time.Hour), reason: "ACCESS_KEY_LIMIT_EXCEEDED",
			md: map[string]string{"limit": "2"},
			setup: func(e *appEnv) {
				getOld(appKey(nil), nil)(e)
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(2, nil)
			},
		},
		{name: "旧密钥已过期", reason: "ACCESS_KEY_NOT_FOUND", setup: getOld(appKey(timeAt(appNow.Add(-time.Second))), nil)},
		{name: "旧密钥过期时间恰为当前时间", reason: "ACCESS_KEY_NOT_FOUND", setup: getOld(appKey(timeAt(appNow)), nil)},
		{name: "旧密钥不存在或属于其他应用", reason: "ACCESS_KEY_NOT_FOUND", setup: getOld(nil, biz.ErrAccessKeyNotFound)},
		{name: "应用已禁用", app: disabled, reason: "APP_DISABLED", md: map[string]string{"app_id": appID.String()}},
		{
			name: "高权限应用不可管理", caller: (*appEnv).low, roles: []*biz.Role{hiRole()},
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "target"},
		},
		{
			name: "统计有效密钥失败", is: errUserBoom,
			setup: func(e *appEnv) {
				getOld(appKey(nil), nil)(e)
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(0, errUserBoom)
			},
		},
		{
			name: "缩短旧密钥失败", is: errUserBoom,
			setup: func(e *appEnv) {
				getOld(appKey(nil), nil)(e)
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(1, nil)
				e.keys.EXPECT().SetAccessKeyExpiry(gomock.Any(), tenantA, appKeyID, gomock.Any()).Return(nil, errUserBoom)
			},
		},
		{
			name: "写入新密钥失败", is: errUserBoom,
			setup: func(e *appEnv) {
				getOld(appKey(timeAt(appNow.Add(time.Minute))), nil)(e)
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(1, nil)
				e.keys.EXPECT().InsertAccessKey(gomock.Any(), gomock.Any()).Return(errUserBoom)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.admin()
			if tc.caller != nil {
				ctx = tc.caller(e)
			}
			e.expectSeal()
			a, roles := appApp(), []*biz.Role{lowRole()}
			if tc.app != nil {
				a = tc.app
			}
			if tc.roles != nil {
				roles = tc.roles
			}
			e.expectIssuable(a, roles)
			if tc.setup != nil {
				tc.setup(e)
			}
			_, err := e.uc.RotateAccessKey(ctx, appID, appKeyID, tc.grace)
			if tc.is != nil {
				require.ErrorIs(t, err, tc.is)
			} else {
				assertAppErr(t, err, tc.reason, tc.md)
			}
			assert.Empty(t, e.auditor.entries)
		})
	}

	// 宽限期越界：不生成凭据、不进入事务。
	for _, g := range []time.Duration{-time.Second, biz.MaxRotateGracePeriod + time.Second} {
		e := newAppEnv(t)
		_, err := e.uc.RotateAccessKey(e.admin(), appID, appKeyID, &g)
		assertAppErr(t, err, "INVALID_ARGUMENT", map[string]string{"field.grace_period": "须为 0～7 天"})
		assert.Empty(t, e.tx.tenants)
	}

	// 加密失败：不进入事务，错误信息不含 SK。
	e := newAppEnv(t)
	e.creds.EXPECT().NewCredentials(tenantA).Return(appNewAK, appNewSecret)
	e.sealer.EXPECT().SealSecret(gomock.Any(), tenantA, gomock.Any(), appNewSecret).
		Return(nil, uint32(0), fmt.Errorf("加密访问密钥 SK: %w", errUserBoom))
	_, err := e.uc.RotateAccessKey(e.admin(), appID, appKeyID, nil)
	require.ErrorIs(t, err, errUserBoom)
	assert.NotContains(t, err.Error(), appNewSecret)
	assert.Empty(t, e.tx.tenants)
}

func TestAppDeleteAccessKey(t *testing.T) {
	t.Parallel()
	// 应用已禁用也可删除密钥。
	disabled := appWith(appApp(), func(x *biz.App) { x.State = biz.AppStateDisabled })
	e := newAppEnv(t)
	ctx := e.admin()
	e.expectIssuable(disabled, []*biz.Role{lowRole()})
	deleted := appKey(nil)
	deleted.SecretCipher = appCipher
	e.keys.EXPECT().DeleteAccessKey(gomock.Any(), tenantA, appID, appKeyID).Return(deleted, nil)
	e.expectLockTenant()
	require.NoError(t, e.uc.DeleteAccessKey(ctx, appID, appKeyID))
	assert.Equal(t, []biz.AppChanged{{AppID: appID, AccessKeyIDs: []string{appOldAK}, Change: biz.AppAccessKeyDeleted}},
		e.appChanges())
	require.Equal(t, []string{"access_key.deleted"}, e.auditActions())
	got := e.auditor.entries[0]
	assert.Equal(t, "apps/"+appID.String()+"/accessKeys/"+appKeyID.String(), got.ResourceName)
	assert.Equal(t, appOldAK, assertKeyAuditValue(t, got.Old).Key.AccessKeyID)
	assert.True(t, got.New == nil)

	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		roles  []*biz.Role
		setup  func(e *appEnv)
		reason string
		is     error
	}{
		{
			name: "密钥不存在", caller: (*appEnv).admin, roles: []*biz.Role{lowRole()}, reason: "ACCESS_KEY_NOT_FOUND",
			setup: func(e *appEnv) {
				e.keys.EXPECT().DeleteAccessKey(gomock.Any(), tenantA, appID, appKeyID).Return(nil, biz.ErrAccessKeyNotFound)
			},
		},
		{name: "高权限应用不可管理", caller: (*appEnv).low, roles: []*biz.Role{hiRole()}, reason: "PERMISSION_NOT_GRANTABLE"},
		{
			name: "发布事件失败", caller: (*appEnv).admin, roles: []*biz.Role{lowRole()}, is: errUserBoom,
			setup: func(e *appEnv) {
				e.keys.EXPECT().DeleteAccessKey(gomock.Any(), tenantA, appID, appKeyID).Return(appKey(nil), nil)
				e.events.err = errUserBoom
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := tc.caller(e)
			e.expectIssuable(appApp(), tc.roles)
			if tc.setup != nil {
				tc.setup(e)
			}
			e.expectLockTenant()
			err := e.uc.DeleteAccessKey(ctx, appID, appKeyID)
			if tc.is != nil {
				require.ErrorIs(t, err, tc.is)
			} else {
				assertAppErr(t, err, tc.reason, nil)
			}
			assert.Empty(t, e.auditor.entries)
		})
	}
}

func TestAppReadAccessKeys(t *testing.T) {
	t.Parallel()
	valid, expired := appKey(nil), appKey(timeAt(appNow))
	valid.SecretCipher = appCipher

	// GetAccessKey：只要求应用可见（低权限管理员可读高权限应用的密钥），按当前时间计算是否过期，清空密文。
	for _, k := range []*biz.AccessKey{valid, expired} {
		e := newAppEnv(t)
		ctx := e.low()
		e.expectGet(appApp(), biz.LockNone)
		e.expectLoad(appApp(), []*biz.Role{hiRole()}, appUser(appOwnerID, userDeptA), false)
		e.keys.EXPECT().GetAccessKey(gomock.Any(), tenantA, appID, appKeyID, biz.LockNone).Return(k, nil)
		v, err := e.uc.GetAccessKey(ctx, appID, appKeyID)
		require.NoError(t, err)
		assert.Equal(t, k.ExpireAt != nil, v.Expired)
		assert.Nil(t, v.Key.SecretCipher)
		assert.Empty(t, v.Secret)
		assert.Empty(t, e.tx.tenants, "只在快照中读取，不开写事务")
	}
	assert.Equal(t, appCipher, valid.SecretCipher, "不修改仓储返回的密钥")

	// ListAccessKeys：分页透传，逐个计算是否过期。
	e := newAppEnv(t)
	ctx := e.admin()
	page := listing.Page{Offset: 2, Limit: 3}
	e.expectGet(appApp(), biz.LockNone)
	e.expectLoad(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), false)
	e.keys.EXPECT().ListAccessKeys(gomock.Any(), tenantA, appID, page).Return([]*biz.AccessKey{expired, valid}, nil)
	list, err := e.uc.ListAccessKeys(ctx, appID, page)
	require.NoError(t, err)
	require.Len(t, list, 2)
	assert.True(t, list[0].Expired)
	assert.False(t, list[1].Expired)
	assert.Nil(t, list[1].Key.SecretCipher)

	// 应用不可见：APP_NOT_FOUND，不读取密钥。
	for _, read := range []func(ctx context.Context, uc *biz.AppUsecase) error{
		func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.GetAccessKey(ctx, appID, appKeyID)
			return err
		},
		func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.ListAccessKeys(ctx, appID, listing.Page{Limit: 1})
			return err
		},
	} {
		e := newAppEnv(t)
		ctx := e.dept()
		e.expectGet(appApp(), biz.LockNone)
		e.expectLoad(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptB), false)
		assertAppErr(t, read(ctx, e.uc), "APP_NOT_FOUND", map[string]string{"app_id": appID.String()})
	}

	// 仓储错误原样返回。
	e = newAppEnv(t)
	ctx = e.admin()
	e.expectGet(appApp(), biz.LockNone)
	e.expectLoad(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), false)
	e.keys.EXPECT().GetAccessKey(gomock.Any(), tenantA, appID, appKeyID, biz.LockNone).Return(nil, biz.ErrAccessKeyNotFound)
	_, err = e.uc.GetAccessKey(ctx, appID, appKeyID)
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

	e = newAppEnv(t)
	ctx = e.admin()
	e.expectGet(appApp(), biz.LockNone)
	e.expectLoad(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), false)
	e.keys.EXPECT().ListAccessKeys(gomock.Any(), tenantA, appID, gomock.Any()).Return(nil, errUserBoom)
	_, err = e.uc.ListAccessKeys(ctx, appID, listing.Page{Limit: 1})
	require.ErrorIs(t, err, errUserBoom)
}
