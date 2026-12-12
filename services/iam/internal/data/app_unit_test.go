package data

import (
	"context"
	"database/sql/driver"
	"errors"
	"net/netip"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 应用与访问密钥仓储的 SQL 由 app_integration_test.go 在真实库上验证；这里覆盖驱动错误的翻译、模型转换与加密失败分支。

// appRepoOps 返回应用与访问密钥仓储的全部方法（键为错误说明）。
func appRepoOps(apps *AppRepo, keys *AccessKeyRepo, tenant, id uuid.UUID) map[string]func(ctx context.Context) error {
	name := "n"
	scope := biz.OrgScope{SubtreeRoots: []uuid.UUID{id}, Departments: []uuid.UUID{id}, CreatedBy: "user:x"}
	return map[string]func(ctx context.Context) error{
		"读取应用": func(ctx context.Context) error { _, err := apps.GetApp(ctx, tenant, id, biz.LockUpdate); return err },
		"列出应用": func(ctx context.Context) error {
			_, err := apps.ListApps(ctx, tenant, listing.Query{}, scope)
			return err
		},
		"统计应用": func(ctx context.Context) error {
			_, err := apps.CountApps(ctx, tenant, nil, biz.OrgScope{All: true})
			return err
		},
		"创建应用": func(ctx context.Context) error {
			return apps.InsertApp(ctx, &biz.App{ID: id, TenantID: tenant, State: biz.AppStateActive})
		},
		"更新应用": func(ctx context.Context) error {
			_, err := apps.UpdateApp(ctx, tenant, id, biz.AppPatch{DisplayName: &name})
			return err
		},
		"修改应用状态": func(ctx context.Context) error {
			_, err := apps.SetAppState(ctx, tenant, id, biz.AppStateDisabled)
			return err
		},
		"删除应用": func(ctx context.Context) error { return apps.DeleteApp(ctx, tenant, id) },
		"读取访问密钥": func(ctx context.Context) error {
			_, err := keys.GetAccessKey(ctx, tenant, id, id, biz.LockNone)
			return err
		},
		"按 AK 读取访问密钥": func(ctx context.Context) error {
			_, err := keys.GetAccessKeyByAKID(ctx, tenant, "ak")
			return err
		},
		"列出访问密钥": func(ctx context.Context) error {
			_, err := keys.ListAccessKeys(ctx, tenant, id, listing.Page{Limit: 10})
			return err
		},
		"读取应用的 AK": func(ctx context.Context) error { _, err := keys.AccessKeyIDsOfApp(ctx, tenant, id); return err },
		"统计有效访问密钥": func(ctx context.Context) error {
			_, err := keys.CountValidAccessKeys(ctx, tenant, id, testStart)
			return err
		},
		"创建访问密钥": func(ctx context.Context) error {
			return keys.InsertAccessKey(ctx, &biz.AccessKey{ID: id, TenantID: tenant, AppID: id, AccessKeyID: "ak"})
		},
		"设置访问密钥过期时间": func(ctx context.Context) error {
			_, err := keys.SetAccessKeyExpiry(ctx, tenant, id, testStart)
			return err
		},
		"删除访问密钥": func(ctx context.Context) error { _, err := keys.DeleteAccessKey(ctx, tenant, id, id); return err },
		"删除应用的访问密钥": func(ctx context.Context) error {
			_, err := keys.DeleteAppAccessKeys(ctx, tenant, id)
			return err
		},
		"清理过期访问密钥": func(ctx context.Context) error {
			_, err := keys.DeleteExpiredAccessKeys(ctx, tenant, testStart, 10)
			return err
		},
	}
}

// 驱动错误在事务内被包装为带操作说明的 INTERNAL 错误；事务外调用直接返回 errNotInTx。
func TestAppReposWrapDriverErrors(t *testing.T) {
	t.Parallel()
	d, pool, boom := failingData(t)
	tenant, id := idgen.New(), idgen.New()
	for op, fn := range appRepoOps(NewAppRepo(d), NewAccessKeyRepo(d), tenant, id) {
		var inner error
		err := pool.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
			inner = fn(ctx)
			return inner
		})
		require.Error(t, err, op)
		require.ErrorIs(t, inner, boom, op)
		assert.Contains(t, inner.Error(), op)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(inner), op)

		require.ErrorIs(t, fn(db.WithTenant(t.Context(), tenant.String())), errNotInTx, op)
	}
}

// AK 唯一约束冲突按内部错误返回并保留原始驱动错误；其他唯一冲突仍按 wrap 映射。
func TestInsertAccessKeyUniqueViolation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		constraint string
		code       errorx.Code
	}{
		{"AK 冲突", constraintAccessKeyID, errorx.CodeInternal},
		{"其他唯一约束", "uk_other", errorx.CodeAlreadyExists},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pgErr := &pgconn.PgError{Code: db.SQLStateUniqueViolation, ConstraintName: tc.constraint}
			fake := dbtest.New()
			fake.On(`set_config`)
			fake.On(`.`).Fail(pgErr)
			pool, err := db.FromSQLDB(fake.Open(), db.Config{AllowPlatform: true})
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			keys := NewAccessKeyRepo(New(pool, clock.NewFake(testStart), idgen.V7{}))
			tenant, id := idgen.New(), idgen.New()

			var inner error
			_ = pool.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
				inner = keys.InsertAccessKey(ctx, &biz.AccessKey{ID: id, TenantID: tenant, AppID: id, AccessKeyID: "ak"})
				return inner
			})
			require.ErrorAs(t, inner, new(*pgconn.PgError))
			assert.Contains(t, inner.Error(), "创建访问密钥")
			assert.Equal(t, tc.code, errorx.CodeOf(inner))
		})
	}
}

// 空约束不发出查询；非法的过滤与排序字段先于空约束的短路报错。
func TestAppRepoScopeMatchesNothing(t *testing.T) {
	t.Parallel()
	d, pool, _ := failingData(t)
	repo := NewAppRepo(d)
	require.NoError(t, inUserTx(t, pool, func(ctx context.Context) error {
		list, err := repo.ListApps(ctx, idgen.New(), listing.Query{}, biz.OrgScope{})
		require.NoError(t, err)
		assert.Empty(t, list)
		n, err := repo.CountApps(ctx, idgen.New(), nil, biz.OrgScope{})
		require.NoError(t, err)
		assert.Zero(t, n)

		bad := []listing.FilterCondition{{Field: "owner", Op: listing.OpEq, Value: "x"}}
		_, err = repo.ListApps(ctx, idgen.New(), listing.Query{Filter: bad}, biz.OrgScope{})
		assert.Equal(t, "请求参数校验失败", errorx.From(err).Message())
		assert.Contains(t, errorx.From(err).Metadata(), "field.filter")
		_, err = repo.CountApps(ctx, idgen.New(), bad, biz.OrgScope{})
		assert.Contains(t, errorx.From(err).Metadata(), "field.filter")
		_, err = repo.ListApps(ctx, idgen.New(), listing.Query{OrderBy: []listing.OrderField{{Field: "state"}}},
			biz.OrgScope{})
		assert.Contains(t, errorx.From(err).Metadata(), "field.order_by")
		return nil
	}))
}

func TestAppFromModel(t *testing.T) {
	t.Parallel()
	rps, burst := int32(5), int32(9)
	ok := appModel{
		ID: idgen.New(), State: "active", Scopes: textArray{"a:b:c"}, IPAllowlist: textArray{"10.0.0.0/8", "::1/128"},
		RateLimitRPS: &rps, RateLimitBurst: &burst,
	}
	a, err := appFromModel(&ok)
	require.NoError(t, err)
	assert.Equal(t, biz.AppStateActive, a.State)
	assert.Equal(t, []string{"a:b:c"}, a.Scopes)
	assert.Equal(t, []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("::1/128")},
		a.IPAllowlist)
	assert.Equal(t, &biz.AppRateLimit{RPS: 5, Burst: 9}, a.RateLimit)

	empty := appModel{
		ID: idgen.New(), State: "disabled", Scopes: textArray{}, IPAllowlist: textArray{}, RateLimitRPS: &rps,
	}
	a, err = appFromModel(&empty)
	require.NoError(t, err)
	assert.Nil(t, a.Scopes, "空数组表示为 nil")
	assert.Nil(t, a.IPAllowlist)
	assert.Equal(t, &biz.AppRateLimit{RPS: 5}, a.RateLimit, "burst 为 NULL 时为 0")

	cases := []struct {
		name string
		row  appModel
		msg  string
	}{
		{"非法状态", appModel{State: "deleted"}, "状态"},
		{"非法 CIDR", appModel{State: "active", IPAllowlist: textArray{"10.0.0.0/33"}}, "IP 白名单"},
		{"只有 burst", appModel{State: "active", RateLimitBurst: &burst}, "rate_limit_burst"},
	}
	for _, c := range cases {
		_, err := appFromModel(&c.row)
		require.ErrorContains(t, err, c.msg, c.name)
	}
}

func TestAppToModel(t *testing.T) {
	t.Parallel()
	a := &biz.App{
		ID: idgen.New(), TenantID: idgen.New(), DisplayName: "a", State: biz.AppStateActive,
		IPAllowlist: []netip.Prefix{netip.MustParsePrefix("192.0.2.1/32"), netip.MustParsePrefix("2001:db8::/32")},
		RateLimit:   &biz.AppRateLimit{RPS: 7},
	}
	row := appToModel(a)
	assert.Equal(t, textArray{"192.0.2.1/32", "2001:db8::/32"}, row.IPAllowlist)
	require.NotNil(t, row.RateLimitRPS)
	assert.Equal(t, int32(7), *row.RateLimitRPS)
	assert.Nil(t, row.RateLimitBurst, "burst 为 0 写 NULL")
	assert.Equal(t, "active", row.State)

	a.RateLimit = &biz.AppRateLimit{RPS: 7, Burst: 11}
	row = appToModel(a)
	require.NotNil(t, row.RateLimitBurst)
	assert.Equal(t, int32(11), *row.RateLimitBurst)

	a.RateLimit, a.IPAllowlist = nil, nil
	row = appToModel(a)
	assert.Nil(t, row.RateLimitRPS)
	assert.Nil(t, row.RateLimitBurst)
	v, err := row.IPAllowlist.Value()
	require.NoError(t, err)
	assert.Equal(t, []string{}, v, "空白名单写为空数组")
}

// failingCipher 是加解密总是失败的 FieldCipher 替身。
type failingCipher struct{ err error }

func (f failingCipher) Encrypt(context.Context, crypto.AAD, []byte) ([]byte, uint32, error) {
	return nil, 0, f.err
}

func (f failingCipher) Decrypt(context.Context, crypto.AAD, []byte) ([]byte, error) {
	return nil, f.err
}

func TestSecretSealerErrors(t *testing.T) {
	t.Parallel()
	_, err := NewSecretSealer(nil)
	require.Error(t, err)

	boom := errors.New("kms unavailable")
	s, err := NewSecretSealer(failingCipher{err: boom})
	require.NoError(t, err)
	const secret = "sk-plaintext-must-not-leak-0123456789abcdef"
	ctx := t.Context()

	_, _, err = s.SealSecret(ctx, testTenant, idgen.New(), secret)
	require.ErrorIs(t, err, boom)
	assert.Contains(t, err.Error(), "加密访问密钥 SK")
	assert.NotContains(t, err.Error(), secret)

	_, err = s.OpenSecret(ctx, testTenant, idgen.New(), []byte(secret))
	require.ErrorIs(t, err, boom)
	assert.Contains(t, err.Error(), "解密访问密钥 SK")
	assert.NotContains(t, err.Error(), secret)
}

func TestSecretSealerRoundTrip(t *testing.T) {
	t.Parallel()
	s, err := NewSecretSealer(newTestEnvelope(t))
	require.NoError(t, err)
	ctx := t.Context()
	key := idgen.New()
	const secret = "sk-plaintext-0123456789abcdef0123456789abcde"
	ct, ver, err := s.SealSecret(ctx, testTenant, key, secret)
	require.NoError(t, err)
	assert.EqualValues(t, 1, ver)
	pt, err := s.OpenSecret(ctx, testTenant, key, ct)
	require.NoError(t, err)
	assert.Equal(t, secret, string(pt))
	_, err = s.OpenSecret(ctx, testTenant, idgen.New(), ct)
	require.Error(t, err, "AAD 绑定行 ID")
}

func TestCredentialGenerator(t *testing.T) {
	t.Parallel()
	g := NewCredentialGenerator()
	ak1, sk1 := g.NewCredentials(testTenant)
	ak2, sk2 := g.NewCredentials(testTenant)
	for _, ak := range []string{ak1, ak2} {
		tid, ok := biz.ParseAccessKeyID(ak)
		require.True(t, ok, ak)
		assert.Equal(t, testTenant, tid)
	}
	assert.NotEqual(t, ak1, ak2)
	assert.NotEqual(t, sk1, sk2)
	assert.Len(t, sk1, 43, "32 字节随机数的 base64url（无填充）")
	assert.Regexp(t, `^[A-Za-z0-9_-]{43}$`, sk1)
}

// DisableAppsByOwner 第一步（加锁读取）之后的失败同样报告「禁用负责人的应用」或原样返回，不吞错（D14）。
func TestDisableAppsByOwnerLaterStepFailures(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	appRow := []driver.Value{
		id.String(), idgen.NewString(), "a", "", "active", "{}", "{}", nil, nil, idgen.NewString(), int64(1),
		testStart, testStart, "s", "s",
	}
	cases := map[string]struct {
		setup func(fake *dbtest.Driver)
		// cause 非 nil 时要求错误链包含它且错误码为 INTERNAL；want 非空时要求错误信息包含它。
		cause error
		want  string
	}{
		"禁用失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^SELECT .* FROM "app" `).Return(appColumns, appRow)
				fake.On(`^UPDATE "app"`).Fail(errFake)
			},
			cause: errFake, want: "禁用负责人的应用",
		},
		"读取角色失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^SELECT .* FROM "app" `).Return(appColumns, appRow)
				fake.On(`^UPDATE "app"`).Return(appColumns, appRow)
				fake.On(`FROM "role_binding"`).Fail(errFake)
			},
			cause: errFake,
		},
		"已锁定却未被更新": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^SELECT .* FROM "app" `).Return(appColumns, appRow)
				fake.On(`^UPDATE "app"`).Return(appColumns)
			},
			want: "已锁定却未被更新",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake := dbtest.New()
			fake.On(`set_config`)
			tc.setup(fake)
			pool, err := db.FromSQLDB(fake.Open(), db.Config{})
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			repo := NewRevokerRepo(New(pool, clock.NewFake(testStart), idgen.V7{}))
			tenant := idgen.New()

			var inner error
			_ = pool.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
				_, inner = repo.DisableAppsByOwner(ctx, tenant, idgen.New())
				return inner
			})
			require.Error(t, inner)
			if tc.cause != nil {
				require.ErrorIs(t, inner, tc.cause)
				assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(inner))
			}
			if tc.want != "" {
				assert.Contains(t, inner.Error(), tc.want)
			}
		})
	}
}
