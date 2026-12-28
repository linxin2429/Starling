//go:build integration

package data_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
	"github.com/linxin2429/Starling/services/iam/internal/data/weakpw"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// tenantFixture 是租户仓储测试的环境。
type tenantFixture struct {
	*env
	repo *data.TenantRepo
}

func newTenantFixture(t *testing.T) *tenantFixture {
	t.Helper()
	e := newEnv(t)
	return &tenantFixture{env: e, repo: data.NewTenantRepo(e.data)}
}

// newTenant 返回由调用方填好全部字段的新租户。
func newTenant(code string, platform bool) *biz.Tenant {
	return &biz.Tenant{
		ID: idgen.New(), Code: code, DisplayName: "显示-" + code, State: biz.TenantActive, PlanCode: "basic",
		StorageTier: biz.StorageTierD30, IsPlatform: platform, Revision: 1, TenantEpoch: 1, CreatedAt: testNow, UpdatedAt: testNow,
	}
}

// insert 在新租户的事务内写入租户行与设置行，返回事务的错误。
func (f *tenantFixture) insert(t *testing.T, tn *biz.Tenant) error {
	t.Helper()
	p := biz.DefaultSecurityPolicy()
	return f.tx.InTx(t.Context(), tn.ID, func(ctx context.Context) error {
		if err := f.repo.InsertTenant(ctx, tn); err != nil {
			return err
		}
		return f.repo.InsertTenantSetting(ctx, tn.ID, idgen.New(), &p)
	})
}

// inTx 在租户 id 的事务内执行 fn 并要求成功。
func (f *tenantFixture) inTx(t *testing.T, id uuid.UUID, fn func(ctx context.Context) error) {
	t.Helper()
	require.NoError(t, f.tx.InTx(t.Context(), id, fn))
}

func TestTenantRepoInsertAndUniqueness(t *testing.T) {
	f := newTenantFixture(t)
	a := newTenant("acme", false)
	a.FeatureOverrides = map[string]bool{"open_api": true}
	require.NoError(t, f.insert(t, a))

	got, err := data.NewTenantReader(f.data).GetTenant(t.Context(), a.ID)
	require.NoError(t, err)
	want := a.Clone()
	got.CreatedAt, got.UpdatedAt = got.CreatedAt.UTC(), got.UpdatedAt.UTC()
	assert.Equal(t, want, got)
	var createdBy string
	require.NoError(t, f.d.App.Conn(t.Context()).Raw("SELECT created_by FROM tenant WHERE id = ?", a.ID).Row().
		Scan(&createdBy))
	assert.Equal(t, "system:iam", createdBy, "无主体时为 system:iam")

	pol, err := func() (*biz.SecurityPolicy, error) {
		var out *biz.SecurityPolicy
		err := f.tx.InTx(t.Context(), a.ID, func(ctx context.Context) error {
			var err error
			out, err = data.NewPolicyReader(f.data).GetSecurityPolicy(ctx, a.ID)
			return err
		})
		return out, err
	}()
	require.NoError(t, err)
	def := biz.DefaultSecurityPolicy()
	assert.Equal(t, def.Password, pol.Password, "完整策略写入")
	assert.Equal(t, int64(1), pol.Revision)
	f.inTx(t, a.ID, func(ctx context.Context) error {
		s, err := data.NewVersionRepo(f.data).GetTenantSetting(ctx, a.ID)
		require.NoError(t, err)
		assert.Equal(t, &biz.TenantSetting{TenantID: a.ID, PermVersion: 1, OrgTreeVersion: 1, GrantEpoch: 1}, s,
			"版本取列默认值，catalog_version 为 0")
		return nil
	})

	nilOverrides := newTenant("nil-overrides", false)
	require.NoError(t, f.insert(t, nilOverrides), "nil 覆盖写为 {}")

	for name, tn := range map[string]*biz.Tenant{
		"uk_tenant_code": newTenant("acme", false),
		"pk_tenant":      func() *biz.Tenant { c := newTenant("other", false); c.ID = a.ID; return c }(),
	} {
		err := f.insert(t, tn)
		require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated, name)
		assert.Equal(t, tn.Code, errorx.From(err).Metadata()["code"], name)
	}
	require.NoError(t, f.insert(t, newTenant("platform", true)))
	err = f.insert(t, newTenant("platform2", true))
	require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated, "uk_tenant_is_platform")

	// tenant_setting 受 RLS WITH CHECK 约束：在租户 B 的事务中为租户 A 写设置行被拒。
	b := newTenant("bravo", false)
	err = f.tx.InTx(t.Context(), a.ID, func(ctx context.Context) error {
		if err := f.repo.InsertTenant(ctx, b); err != nil {
			return err
		}
		p := biz.DefaultSecurityPolicy()
		return f.repo.InsertTenantSetting(ctx, b.ID, idgen.New(), &p)
	})
	require.Error(t, err)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "%v", err)
	_, err = data.NewTenantReader(f.data).GetTenant(t.Context(), b.ID)
	require.ErrorIs(t, err, biz.ErrTenantNotFound, "整个事务回滚")
}

func TestTenantRepoLockUpdateMark(t *testing.T) {
	f := newTenantFixture(t)
	a := newTenant("acme", false)
	require.NoError(t, f.insert(t, a))
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: biz.PlatformTenantID.String(),
	})

	f.inTx(t, a.ID, func(ctx context.Context) error {
		got, err := f.repo.LockTenantRow(ctx, a.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(1), got.Revision)
		_, err = f.repo.LockTenantRow(ctx, idgen.New())
		require.ErrorIs(t, err, biz.ErrTenantNotFound)
		return nil
	})

	name, plan := "新名", "standard"
	overrides := map[string]bool{"open_api": false}
	f.clk.Advance(time.Minute)
	require.NoError(t, f.tx.InTx(ctx, a.ID, func(ctx context.Context) error {
		got, err := f.repo.UpdateTenant(ctx, a.ID, biz.TenantPatch{
			DisplayName: &name, PlanCode: &plan, FeatureOverrides: &overrides,
		})
		require.NoError(t, err)
		assert.Equal(t, "新名", got.DisplayName)
		assert.Equal(t, "standard", got.PlanCode)
		assert.Equal(t, overrides, got.FeatureOverrides)
		assert.Equal(t, int64(2), got.Revision)
		assert.True(t, got.UpdatedAt.Equal(testNow.Add(time.Minute)))
		return nil
	}))
	var updatedBy string
	require.NoError(t, f.d.App.Conn(t.Context()).Raw("SELECT updated_by FROM tenant WHERE id = ?", a.ID).Row().
		Scan(&updatedBy))
	assert.Equal(t, "user:u1", updatedBy)

	at := testNow.Add(2 * time.Minute)
	f.inTx(t, a.ID, func(ctx context.Context) error {
		got, err := f.repo.MarkTenantDisabled(ctx, a.ID, at)
		require.NoError(t, err)
		assert.Equal(t, biz.TenantDisabled, got.State)
		require.NotNil(t, got.DisabledAt)
		require.NotNil(t, got.SessionsNotBefore)
		assert.True(t, got.DisabledAt.Equal(at))
		assert.True(t, got.SessionsNotBefore.Equal(at))
		assert.Equal(t, int64(3), got.Revision)
		assert.Equal(t, int64(2), got.TenantEpoch)

		got, err = f.repo.MarkTenantEnabled(ctx, a.ID)
		require.NoError(t, err)
		assert.Equal(t, biz.TenantActive, got.State)
		assert.Nil(t, got.DisabledAt, "启用清空 disabled_at")
		require.NotNil(t, got.SessionsNotBefore, "启用保留 sessions_not_before")
		assert.True(t, got.SessionsNotBefore.Equal(at))
		assert.Equal(t, int64(4), got.Revision)
		assert.Equal(t, int64(2), got.TenantEpoch)

		for _, fn := range []func() error{
			func() error { _, err := f.repo.MarkTenantEnabled(ctx, idgen.New()); return err },
			func() error { _, err := f.repo.MarkTenantDisabled(ctx, idgen.New(), at); return err },
			func() error {
				_, err := f.repo.UpdateTenant(ctx, idgen.New(), biz.TenantPatch{DisplayName: &name})
				return err
			},
		} {
			require.ErrorIs(t, fn(), biz.ErrTenantNotFound)
		}
		return nil
	})
}

func TestTenantRepoListAndStates(t *testing.T) {
	f := newTenantFixture(t)
	codes := []string{"alpha", "alpine", "beta", "gamma"}
	ids := make([]uuid.UUID, 0, len(codes))
	for i, code := range codes {
		tn := newTenant(code, false)
		tn.CreatedAt = testNow.Add(time.Duration(i) * time.Minute)
		tn.UpdatedAt = tn.CreatedAt
		if code == "beta" {
			tn.PlanCode = "standard"
			tn.DisplayName = "Beta 公司"
		}
		require.NoError(t, f.insert(t, tn))
		ids = append(ids, tn.ID)
	}
	f.inTx(t, ids[3], func(ctx context.Context) error {
		_, err := f.repo.MarkTenantDisabled(ctx, ids[3], testNow)
		return err
	})

	list := func(q listing.Query) ([]string, int64) {
		var (
			out   []string
			total int64
		)
		require.NoError(t, f.tx.InSnapshot(t.Context(), biz.PlatformTenantID, func(ctx context.Context) error {
			rows, err := f.repo.ListTenants(ctx, q)
			if err != nil {
				return err
			}
			for _, r := range rows {
				out = append(out, r.Code)
			}
			total, err = f.repo.CountTenants(ctx, q.Filter)
			return err
		}))
		return out, total
	}
	eq := func(field, value string) listing.FilterCondition {
		return listing.FilterCondition{Field: field, Op: listing.OpEq, Value: value}
	}

	got, total := list(listing.Query{})
	assert.Equal(t, []string{"gamma", "beta", "alpine", "alpha"}, got, "默认按 create_time 降序")
	assert.Equal(t, int64(4), total)
	got, _ = list(listing.Query{OrderBy: []listing.OrderField{{Field: "code"}}, Page: listing.Page{Offset: 1, Limit: 2}})
	assert.Equal(t, []string{"alpine", "beta"}, got, "按编码升序分页")
	got, total = list(listing.Query{Filter: []listing.FilterCondition{eq("state", "STATE_DISABLED")}})
	assert.Equal(t, []string{"gamma"}, got)
	assert.Equal(t, int64(1), total)
	got, total = list(listing.Query{Filter: []listing.FilterCondition{eq("state", "STATE_ACTIVE"), eq("plan", "basic")}})
	assert.Equal(t, []string{"alpine", "alpha"}, got)
	assert.Equal(t, int64(2), total)
	got, _ = list(listing.Query{Filter: []listing.FilterCondition{{Field: "code", Op: listing.OpEq, Value: "alp", Prefix: true}}})
	assert.Equal(t, []string{"alpine", "alpha"}, got)
	got, _ = list(listing.Query{Filter: []listing.FilterCondition{
		{Field: "display_name", Op: listing.OpEq, Value: "Beta", Prefix: true},
	}})
	assert.Equal(t, []string{"beta"}, got)

	// ListTenantStates：按 ID 升序的键集，事务外读取。
	var states []biz.TenantStateRow
	after := uuid.Nil
	for {
		page, err := f.repo.ListTenantStates(t.Context(), after, 3)
		require.NoError(t, err)
		states = append(states, page...)
		if len(page) < 3 {
			break
		}
		after = page[len(page)-1].ID
	}
	require.Len(t, states, 4)
	for i, s := range states {
		assert.Equal(t, ids[i], s.ID, "UUIDv7 按创建顺序递增")
	}
	assert.Equal(t, biz.TenantStateRow{ID: ids[3], State: biz.TenantDisabled, StorageTier: biz.StorageTierD30, Revision: 2, TenantEpoch: 2},
		states[3])
	assert.Equal(t, biz.TenantActive, states[0].State)
}

// failingAuditor 在写入 user.created 审计时失败，模拟建租户事务的最后一步出错。
type failingAuditor struct{ biz.Auditor }

func (a failingAuditor) Record(ctx context.Context, entries ...biz.AuditEntry) error {
	for i := range entries {
		if entries[i].Entity == "user" && entries[i].Action == "created" {
			return errors.New("审计写入失败")
		}
	}
	return a.Auditor.Record(ctx, entries...)
}

// 建租户中途失败整体回滚：业务表与 outbox 中该租户 0 行，事务外建立的 DEK 留下 1 行孤儿；随后同编码可再次创建。
func TestTenantProvisionRollback(t *testing.T) {
	e := newEnv(t)
	cat, err := catalog.Load()
	require.NoError(t, err)
	kr, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	dekStore, err := data.NewDEKStore(e.d.DEK, nil, e.clk, idgen.V7{})
	require.NoError(t, err)
	envelope, err := crypto.NewEnvelope(crypto.NewLocalKMS(kr), dekStore, e.clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	sealer, err := data.NewPIISealer(envelope, []byte("pii-hmac-key-0123456789abcdef0123456"))
	require.NoError(t, err)
	hasher, err := data.NewPasswordHasher(crypto.DefaultPasswordParams(), 2, 2*time.Second, e.clk, nil)
	require.NoError(t, err)
	weak, err := weakpw.Load()
	require.NoError(t, err)
	codec := aip.NewCodec("审计值")
	service.RegisterTenantAudit(codec)
	service.RegisterUserAudit(codec)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: e.clk})
	rec, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(e.clk))
	require.NoError(t, err)
	auditor := data.NewAuditor(e.data, rec, codec)
	tenants := data.NewTenantReader(e.data)
	newUsecase := func(a biz.Auditor) *biz.TenantUsecase {
		return biz.NewTenantUsecase(biz.TenantDeps{
			Tx: e.tx, Tenants: tenants, Repo: data.NewTenantRepo(e.data), Catalog: cat,
			Features: biz.NewFeatureGate(cat, tenants, nil),
			Templates: biz.NewCatalogSyncer(e.tx, cat, tenants, data.NewBuiltinRoleRepo(e.data), e.versions, a,
				idgen.V7{}, nil),
			Roles: data.NewRoleRepo(e.data), Users: data.NewUserRepo(e.data),
			Passwords: biz.NewPasswords(hasher, weak), Sealer: sealer, Bounds: biz.DefaultPolicyBounds(),
			Events: e.events, Auditor: a, Clock: e.clk, IDs: idgen.V7{},
		})
	}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: biz.PlatformTenantID.String(),
	})
	in := biz.TenantCreate{
		Code: "acme", DisplayName: "Acme", PlanCode: "standard",
		Admin: &biz.TenantAdmin{Username: "admin", Password: "Str0ng-Secret!x", Email: "admin@example.com"},
	}
	_, err = newUsecase(failingAuditor{auditor}).Create(ctx, in)
	require.ErrorContains(t, err, "审计写入失败")

	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, e.d.Database.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	count := func(sql string) int {
		var n int
		require.NoError(t, admin.QueryRow(t.Context(), sql).Scan(&n), sql)
		return n
	}
	var failedID uuid.UUID
	require.NoError(t, admin.QueryRow(t.Context(), "SELECT tenant_id FROM tenant_data_key").Scan(&failedID),
		"恰有 1 行孤儿 DEK")
	for _, table := range []string{
		"tenant_setting", "role", "role_permission", "iam_user", "role_binding", "mq_outbox",
	} {
		assert.Zero(t, count("SELECT count(*) FROM "+table), table)
	}
	assert.Zero(t, count("SELECT count(*) FROM tenant"), "租户行回滚")
	assert.Equal(t, 1, count("SELECT count(*) FROM tenant_data_key"), "事务外建立的 DEK 留下孤儿")

	v, err := newUsecase(auditor).Create(ctx, in)
	require.NoError(t, err, "同编码再次创建成功")
	assert.NotEqual(t, failedID, v.Tenant.ID)
	assert.Equal(t, 1, count("SELECT count(*) FROM tenant"))
	assert.Equal(t, 2, count("SELECT count(*) FROM tenant_data_key"))
	assert.Equal(t, 1, count("SELECT count(*) FROM iam_user WHERE email_cipher IS NOT NULL"))
	assert.Equal(t, len(cat.TemplatesFor(false)), count("SELECT count(*) FROM role"))
	assert.Equal(t, 1, count("SELECT count(*) FROM role_binding"))
	subjects := e.outboxSubjects(t)
	assert.ElementsMatch(t, []string{
		"dom.iam.tenant.created", "dom.iam.user.created", "audit.iam.tenant.created", "audit.iam.user.created",
	}, subjects)
	var catalogVersion int
	require.NoError(t, admin.QueryRow(t.Context(), "SELECT catalog_version FROM tenant_setting").Scan(&catalogVersion))
	assert.Equal(t, cat.Version(), catalogVersion)
}
