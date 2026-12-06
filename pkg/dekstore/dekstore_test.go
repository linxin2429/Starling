package dekstore

import (
	"database/sql/driver"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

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
)

// 以下用假驱动覆盖 SQL 之外的流程与错误分支；SQL、RLS 与平台策略由集成测试在 PostgreSQL 上验证。

const tenant = "0190f5a0-0000-7000-8000-00000000000a"

var testNow = time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)

// fixedID 是确定性的 ID 生成器。
type fixedID uuid.UUID

func (f fixedID) New() uuid.UUID { return uuid.UUID(f) }

var rowID = uuid.MustParse("0190f5a0-0000-7000-8000-0000000000d1")

func fakePool(t *testing.T, fake *dbtest.Driver, platform bool) *db.DB {
	t.Helper()
	pool, err := db.FromSQLDB(fake.Open(), db.Config{AllowPlatform: platform})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func newFakeStore(t *testing.T, setup func(f *dbtest.Driver)) (*Store, *dbtest.Driver) {
	t.Helper()
	fake := dbtest.New()
	if setup != nil {
		setup(fake)
	}
	s, err := New("svc", fakePool(t, fake, false), fakePool(t, fake, true), clock.NewFake(testNow), fixedID(rowID))
	require.NoError(t, err)
	return s, fake
}

func dekRow(version, kek int64) []driver.Value {
	return []driver.Value{tenant, version, []byte{byte(version)}, kek, testNow}
}

func TestNewValidation(t *testing.T) {
	t.Parallel()
	pool := fakePool(t, dbtest.New(), false)
	clk := clock.NewFake(testNow)
	tests := []struct {
		name    string
		service string
		pool    *db.DB
		clk     clock.Clock
		ids     idgen.Generator
	}{
		{name: "empty_service", pool: pool, clk: clk, ids: idgen.V7{}},
		{name: "nil_pool", service: "svc", clk: clk, ids: idgen.V7{}},
		{name: "nil_clock", service: "svc", pool: pool, ids: idgen.V7{}},
		{name: "nil_ids", service: "svc", pool: pool, clk: clk},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := New(tt.service, tt.pool, nil, tt.clk, tt.ids)
			require.Error(t, err)
		})
	}
}

func TestStoreReads(t *testing.T) {
	t.Parallel()
	s, fake := newFakeStore(t, func(f *dbtest.Driver) {
		f.On(`FROM "tenant_data_key" WHERE tenant_id = \$1 ORDER BY version DESC`).Return(columns, dekRow(2, 1)).Times(1)
		f.On(`FROM "tenant_data_key" WHERE tenant_id = \$1 AND version = \$2`).Return(columns, dekRow(1, 1)).Times(1)
	})
	ctx := t.Context()
	cur, err := s.Current(ctx, tenant)
	require.NoError(t, err)
	assert.Equal(t, &crypto.WrappedDEK{
		TenantID: tenant, Version: 2, Wrapped: []byte{2}, KEKVersion: 1, CreatedAt: testNow,
	}, cur)
	got, err := s.Get(ctx, tenant, 1)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), got.Version)

	// 规则用完后查询无结果：哨兵错误。
	_, err = s.Current(ctx, tenant)
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)
	_, err = s.Get(ctx, tenant, 1)
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)

	// 每次读取都在租户短事务中，且不使用 SELECT *。
	for _, c := range fake.Calls() {
		assert.NotZero(t, c.Tx, c.SQL)
		assert.NotContains(t, c.SQL, "SELECT *")
	}
	require.Len(t, fake.Txs(), 4)
	for _, tx := range fake.Txs() {
		assert.False(t, tx.ReadOnly)
	}
}

func TestStoreCreate(t *testing.T) {
	t.Parallel()
	s, fake := newFakeStore(t, nil)
	require.NoError(t, s.Create(t.Context(), &crypto.WrappedDEK{
		TenantID: tenant, Version: 3, Wrapped: []byte{9}, KEKVersion: 2,
	}))
	var insert *dbtest.Call
	for _, c := range fake.Calls() {
		if strings.HasPrefix(c.SQL, `INSERT INTO "tenant_data_key"`) {
			insert = &c
		}
	}
	require.NotNil(t, insert)
	assert.Equal(t, []any{
		rowID, uuid.MustParse(tenant), int32(3),
		[]byte{9},
		int32(2), testNow, testNow,
		"system:svc", "system:svc",
	}, insert.Args)

	dup := &pgconn.PgError{Code: "23505", ConstraintName: constraintVersion}
	s, _ = newFakeStore(t, func(f *dbtest.Driver) { f.On(`^INSERT`).Fail(dup) })
	err := s.Create(t.Context(), &crypto.WrappedDEK{TenantID: tenant, Version: 1, Wrapped: []byte{1}, KEKVersion: 1})
	require.ErrorIs(t, err, crypto.ErrDEKExists)
}

func TestStoreUpdateWrapped(t *testing.T) {
	t.Parallel()
	s, fake := newFakeStore(t, func(f *dbtest.Driver) { f.On(`^UPDATE "tenant_data_key"`).Affect(1).Times(1) })
	ctx := t.Context()
	require.NoError(t, s.UpdateWrapped(ctx, tenant, 1, []byte{7}, 2))
	var update dbtest.Call
	for _, c := range fake.Calls() {
		if strings.HasPrefix(c.SQL, "UPDATE") {
			update = c
		}
	}
	assert.Contains(t, update.Args, "system:svc")
	assert.Contains(t, update.Args, testNow)
	require.ErrorIs(t, s.UpdateWrapped(ctx, tenant, 1, []byte{7}, 2), crypto.ErrDEKNotFound, "没有更新到行")
}

func TestStoreListStale(t *testing.T) {
	t.Parallel()
	s, fake := newFakeStore(t, func(f *dbtest.Driver) {
		f.On(`WHERE kek_version < \$1 ORDER BY tenant_id, version LIMIT \$2`).Return(columns, dekRow(1, 1), dekRow(2, 1))
	})
	ctx := t.Context()
	got, err := s.ListStale(ctx, 2, 0)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, uint32(2), got[1].Version)
	_, err = s.ListStale(ctx, 2, 5)
	require.NoError(t, err)
	_, err = s.ListStale(ctx, 2, MaxListLimit+1)
	require.NoError(t, err)

	var limits []any
	for _, c := range fake.Calls() {
		if strings.Contains(c.SQL, "kek_version <") {
			limits = append(limits, c.Args[1])
		}
	}
	assert.Equal(t, []any{MaxListLimit, 5, MaxListLimit}, limits, "limit ≤ 0 或超过上限时取上限")
	for _, tx := range fake.Txs() {
		assert.True(t, tx.ReadOnly, "平台任务为只读事务")
	}

	noPlatform, err := New("svc", fakePool(t, dbtest.New(), false), nil, clock.NewFake(testNow), idgen.V7{})
	require.NoError(t, err)
	_, err = noPlatform.ListStale(ctx, 1, 1)
	require.ErrorIs(t, err, ErrNoPlatformPool)
}

func TestStoreInvalidInput(t *testing.T) {
	t.Parallel()
	s, fake := newFakeStore(t, nil)
	ctx := t.Context()
	big := uint32(math.MaxInt32) + 1
	errs := map[string]error{}
	_, errs["current_bad_tenant"] = s.Current(ctx, "bad")
	_, errs["get_bad_tenant"] = s.Get(ctx, "bad", 1)
	_, errs["get_big_version"] = s.Get(ctx, tenant, big)
	errs["create_bad_tenant"] = s.Create(ctx, &crypto.WrappedDEK{TenantID: "bad", Version: 1, KEKVersion: 1})
	errs["create_big_version"] = s.Create(ctx, &crypto.WrappedDEK{TenantID: tenant, Version: big, KEKVersion: 1})
	errs["create_big_kek"] = s.Create(ctx, &crypto.WrappedDEK{TenantID: tenant, Version: 1, KEKVersion: big})
	errs["update_bad_tenant"] = s.UpdateWrapped(ctx, "bad", 1, nil, 1)
	errs["update_big_version"] = s.UpdateWrapped(ctx, tenant, big, nil, 1)
	errs["update_big_kek"] = s.UpdateWrapped(ctx, tenant, 1, nil, big)
	_, errs["list_big_kek"] = s.ListStale(ctx, big, 1)
	for name, err := range errs {
		require.Error(t, err, name)
		assert.NotErrorIs(t, err, crypto.ErrDEKNotFound, name)
	}
	assert.Empty(t, fake.Calls(), "参数非法时不访问数据库")
}

func TestStoreWrapsDriverErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("connection reset")
	s, _ := newFakeStore(t, func(f *dbtest.Driver) {
		f.On(`^SELECT set_config`).Return([]string{"a", "b"}, []driver.Value{"", "off"})
		f.On(`.`).Fail(boom)
	})
	ctx := t.Context()
	ops := map[string]func() error{
		"读取当前 DEK": func() error { _, err := s.Current(ctx, tenant); return err },
		"读取 DEK":   func() error { _, err := s.Get(ctx, tenant, 1); return err },
		"创建 DEK": func() error {
			return s.Create(ctx, &crypto.WrappedDEK{TenantID: tenant, Version: 1, Wrapped: []byte{1}, KEKVersion: 1})
		},
		"更新 DEK":       func() error { return s.UpdateWrapped(ctx, tenant, 1, []byte{1}, 1) },
		"列出待重新包装的 DEK": func() error { _, err := s.ListStale(ctx, 1, 1); return err },
	}
	for op, fn := range ops {
		err := fn()
		require.Error(t, err, op)
		assert.ErrorContains(t, err, "dekstore: "+op, op)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), op)
		assert.ErrorIs(t, err, boom, op)
	}
}

func TestSchemaUp(t *testing.T) {
	t.Parallel()
	up, err := SchemaUp(Roles{Platform: "product_platform"})
	require.NoError(t, err)
	for _, want := range []string{
		"CREATE TABLE tenant_data_key",
		"CREATE UNIQUE INDEX " + constraintVersion,
		"CREATE INDEX idx_tenant_data_key_kek_version",
		"ALTER TABLE tenant_data_key FORCE ROW LEVEL SECURITY",
		"CREATE POLICY rls_tenant_data_key_tenant ON tenant_data_key",
		"CREATE POLICY rls_tenant_data_key_platform ON tenant_data_key TO product_platform",
		"REVOKE ALL ON tenant_data_key FROM product_platform;\nGRANT SELECT ON tenant_data_key TO product_platform;",
	} {
		assert.Contains(t, up, want)
	}
	assert.Contains(t, SchemaDown, "DROP TABLE IF EXISTS tenant_data_key")

	for _, bad := range []string{"", "Product-Platform", "x; DROP TABLE t"} {
		_, err := SchemaUp(Roles{Platform: bad})
		require.Error(t, err, bad)
		_, err = Migration(1, Roles{Platform: bad})
		require.Error(t, err, bad)
	}
	_, err = Migration(0, Roles{Platform: "product_platform"})
	require.Error(t, err)
	m, err := Migration(20261206010100, Roles{Platform: "product_platform"})
	require.NoError(t, err)
	assert.Equal(t, int64(20261206010100), m.Version)
}
