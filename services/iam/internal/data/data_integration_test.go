//go:build integration

package data_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
	"github.com/linxin2429/Starling/services/iam/internal/service"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

var pg *pkgtestutil.Postgres

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	var err error
	pg, err = pkgtestutil.StartPostgres(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	_ = pg.Terminate()
	os.Exit(code)
}

var testNow = time.Date(2026, 11, 15, 8, 0, 0, 0, time.UTC)

// tenantTables 是全部租户表及其最小插入语句（命名参数：@id 为行 ID，@tenant 为租户 ID，@compact 为行 ID 的 32 位紧凑形式）。
var tenantTables = map[string]string{
	"tenant_data_key": `INSERT INTO tenant_data_key (id, tenant_id, version, wrapped, kek_version, created_by, updated_by)
VALUES (@id, @tenant, 1, '\x00', 1, 's', 's')`,
	"department": `INSERT INTO department (id, tenant_id, display_name, path, depth, created_by, updated_by)
VALUES (@id, @tenant, 'd-' || @compact, '/' || @compact || '/', 1, 's', 's')`,
	"iam_user": `INSERT INTO iam_user (id, tenant_id, username, password_hash, password_updated_at, created_by, updated_by)
VALUES (@id, @tenant, 'u' || substr(@compact, 20), 'h', now(), 's', 's')`,
	"role": `INSERT INTO role (id, tenant_id, code, display_name, data_scope, created_by, updated_by)
VALUES (@id, @tenant, 'r' || substr(@compact, 20), 'r', 'all', 's', 's')`,
	"role_permission": `INSERT INTO role_permission (id, tenant_id, role_id, permission, created_by, updated_by)
VALUES (@id, @tenant, @id, 'a:b:c', 's', 's')`,
	"role_department": `INSERT INTO role_department (id, tenant_id, role_id, department_id, created_by, updated_by)
VALUES (@id, @tenant, @id, @id, 's', 's')`,
	"role_binding": `INSERT INTO role_binding (id, tenant_id, subject_type, subject_id, role_id, created_by, updated_by)
VALUES (@id, @tenant, 'user', @id, @id, 's', 's')`,
	"session": `INSERT INTO session (id, tenant_id, user_id, refresh_salt, refreshed_at, idle_expire_at, absolute_expire_at,
created_by, updated_by) VALUES (@id, @tenant, @id, decode(repeat('ab', 32), 'hex'), now(), now(), now(), 's', 's')`,
	"app": `INSERT INTO app (id, tenant_id, display_name, owner_user_id, created_by, updated_by)
VALUES (@id, @tenant, 'a-' || @compact, @id, 's', 's')`,
	"app_access_key": `INSERT INTO app_access_key (id, tenant_id, app_id, access_key_id, secret_cipher, key_version,
created_by, updated_by) VALUES (@id, @tenant, @id, 'ak1-' || @compact, '\x00', 1, 's', 's')`,
	"audit_log": `INSERT INTO audit_log (id, created_at, tenant_id, received_at, source, actor_type, actor_id, action,
resource_type, result, created_by, updated_by) VALUES (@id, now(), @tenant, now(), 'iam', 'user', 'u', 'created', 't',
'succeeded', 's', 's')`,
	"login_log": `INSERT INTO login_log (id, created_at, tenant_id, username, event, result, created_by, updated_by)
VALUES (@id, now(), @tenant, 'u', 'login', 'succeeded', 's', 's')`,
}

// insertRow 在当前事务中按 tenantTables 写入一行。
func insertRow(ctx context.Context, d *testutil.DB, table string, id, tenant uuid.UUID) error {
	err := d.App.Conn(ctx).Exec(tenantTables[table], sql.Named("id", id), sql.Named("tenant", tenant),
		sql.Named("compact", idgen.Compact(id))).Error
	return db.MapError(err)
}

func TestSchemaComments(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Database.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })

	var missing []string
	rows, err := admin.Query(ctx, `
SELECT c.relname || COALESCE('.' || a.attname, '')
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relname <> 'goose_db_version'
  AND (obj_description(c.oid, 'pg_class') IS NULL OR (a.attname IS NOT NULL AND col_description(c.oid, a.attnum) IS NULL))`)
	require.NoError(t, err)
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		missing = append(missing, s)
	}
	require.NoError(t, rows.Err())
	assert.Empty(t, missing, "PG-19：全部表与列都有 COMMENT")

	// 每张带 tenant_id 的业务表（含分区）都 ENABLE + FORCE RLS，平台级与基础设施表不启用。
	rows, err = admin.Query(ctx, `
SELECT c.relname, c.relrowsecurity AND c.relforcerowsecurity,
       EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = 'tenant_id' AND NOT a.attisdropped)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname <> 'goose_db_version'`)
	require.NoError(t, err)
	seen := 0
	for rows.Next() {
		var name string
		var rls, hasTenant bool
		require.NoError(t, rows.Scan(&name, &rls, &hasTenant))
		seen++
		switch name {
		case "tenant", "seal_manifest", "platform_stat":
			assert.False(t, hasTenant, name)
			assert.False(t, rls, name)
		case "mq_outbox", "mq_inbox":
			assert.False(t, rls, name)
		default:
			assert.True(t, hasTenant, "%s 缺少 tenant_id", name)
			assert.True(t, rls, "%s 未启用 RLS", name)
		}
	}
	require.NoError(t, rows.Err())
	assert.Greater(t, seen, 16, "含按月分区")
}

func TestRLSIsolation(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	a := d.CreateTenant(t, testutil.TenantSpec{})
	b := d.CreateTenant(t, testutil.TenantSpec{})
	ctx := t.Context()
	for table := range tenantTables {
		t.Run(table, func(t *testing.T) {
			id := idgen.New()
			require.NoError(t, d.App.InTx(db.WithTenant(ctx, a.String()), func(ctx context.Context) error {
				return insertRow(ctx, d, table, id, a)
			}))
			count := func(tenant uuid.UUID, where string) int {
				var n int
				require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
					return d.App.Conn(ctx).Raw("SELECT count(*) FROM "+table+where, a).Row().Scan(&n)
				}))
				return n
			}
			assert.Equal(t, 1, count(a, " WHERE tenant_id = ?"))
			assert.Zero(t, count(b, " WHERE tenant_id = ?"), "跨租户不可见")
			var n int
			require.NoError(t, d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
				return d.App.Conn(ctx).Raw("SELECT count(*) FROM " + table).Row().Scan(&n)
			}))
			assert.Zero(t, n, "省略租户条件仍隔离（TEST-49）")
			err := d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
				return insertRow(ctx, d, table, idgen.New(), a)
			})
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "不能写入其他租户的行")
			err = d.App.Conn(ctx).Exec("SELECT count(*) FROM " + table).Error
			require.Error(t, err, "未设置租户时语句报错（fail closed）")
		})
	}
}

func TestAppendOnlyLogs(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	a := d.CreateTenant(t, testutil.TenantSpec{})
	ctx := db.WithTenant(t.Context(), a.String())
	for _, table := range []string{"audit_log", "login_log"} {
		require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
			return insertRow(ctx, d, table, idgen.New(), a)
		}))
		partition := db.PartitionName(table, time.Now())
		for _, stmt := range []string{
			"UPDATE " + table + " SET updated_by = 'x'", "DELETE FROM " + table, "TRUNCATE " + table,
			"UPDATE " + partition + " SET updated_by = 'x'", "DELETE FROM " + partition,
		} {
			err := d.App.InTx(ctx, func(ctx context.Context) error {
				return db.MapError(d.App.Conn(ctx).Exec(stmt).Error)
			})
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), stmt)
		}
	}
	err := d.App.Conn(t.Context()).Exec("DELETE FROM tenant WHERE id = ?", a).Error
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(db.MapError(err)), "租户行不可物理删除")
}

func TestDEKStoreAndEnvelope(t *testing.T) {
	clk := clock.NewFake(testNow)
	d := testutil.NewDB(t, pg, clk)
	a := d.CreateTenant(t, testutil.TenantSpec{})
	ctx := t.Context()
	store, err := data.NewDEKStore(d.DEK, d.Platform, clk, idgen.V7{})
	require.NoError(t, err)

	_, err = store.Current(ctx, a.String())
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)
	require.NoError(t, store.Create(ctx, &crypto.WrappedDEK{TenantID: a.String(), Version: 1, Wrapped: []byte{1}, KEKVersion: 1}))
	require.ErrorIs(t, store.Create(ctx, &crypto.WrappedDEK{TenantID: a.String(), Version: 1, Wrapped: []byte{2}, KEKVersion: 1}),
		crypto.ErrDEKExists)
	cur, err := store.Current(ctx, a.String())
	require.NoError(t, err)
	assert.Equal(t, uint32(1), cur.Version)
	_, err = store.Get(ctx, a.String(), 9)
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)
	stale, err := store.ListStale(ctx, 2, 10)
	require.NoError(t, err)
	require.Len(t, stale, 1, "平台池 + AsPlatform 可跨租户读取（NOBYPASSRLS 平台账号经平台策略放行）")
	require.NoError(t, store.UpdateWrapped(ctx, a.String(), 1, []byte{3}, 2))
	require.ErrorIs(t, store.UpdateWrapped(ctx, a.String(), 9, []byte{3}, 2), crypto.ErrDEKNotFound)
	got, err := store.Get(ctx, a.String(), 1)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), got.KEKVersion)
	noPlatform, err := data.NewDEKStore(d.DEK, nil, clk, idgen.V7{})
	require.NoError(t, err)
	_, err = noPlatform.ListStale(ctx, 1, 1)
	require.Error(t, err, "未配置平台池")
	_, err = store.Current(ctx, "bad")
	require.Error(t, err)

	// 外层业务事务回滚后，DEK 仍在（独立连接池），再次加密与重启后解密均正常（设计第 8.3 节）。
	b := d.CreateTenant(t, testutil.TenantSpec{})
	kr, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	kms := crypto.NewLocalKMS(kr)
	env, err := crypto.NewEnvelope(kms, store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	aad := crypto.AAD{TenantID: b.String(), Table: "app_access_key", Column: "secret", RowID: idgen.NewString()}
	err = d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
		if _, _, err := env.Encrypt(ctx, aad, []byte("s1")); err != nil {
			return err
		}
		return fmt.Errorf("业务失败，回滚")
	})
	require.Error(t, err)
	cipher, _, err := env.Encrypt(ctx, aad, []byte("s2"))
	require.NoError(t, err)
	fresh, err := crypto.NewEnvelope(kms, store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	plain, err := fresh.Decrypt(ctx, aad, cipher)
	require.NoError(t, err)
	assert.Equal(t, "s2", string(plain))
}

type env struct {
	d        *testutil.DB
	data     *data.Data
	tx       biz.Transactor
	versions *biz.Versions
	events   *data.EventPublisher
	auditor  *data.Auditor
	clk      *clock.Fake
}

func newEnv(t *testing.T) *env {
	t.Helper()
	clk := clock.NewFake(testNow)
	d := testutil.NewDB(t, pg, clk)
	dd := data.New(d.App, clk, idgen.V7{})
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk})
	rec, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(clk))
	require.NoError(t, err)
	codec := aip.NewCodec("审计值")
	service.RegisterTenantAudit(codec)
	service.RegisterEpochAudit(codec)
	e := &env{
		d: d, data: dd, tx: data.NewTransactor(dd), events: data.NewEventPublisher(dd, writer),
		auditor: data.NewAuditor(dd, rec, codec), clk: clk,
	}
	revoker := data.NewRevokerRepo(dd)
	e.versions = biz.NewVersions(data.NewVersionRepo(dd), revoker, revoker, e.events, nil)
	return e
}

// outboxSubjects 返回 outbox 中按写入顺序的 subject。
func (e *env) outboxSubjects(t *testing.T) []string {
	t.Helper()
	var out []string
	require.NoError(t, e.d.App.Conn(t.Context()).Raw("SELECT subject FROM mq_outbox ORDER BY id").Scan(&out).Error)
	return out
}

func TestVersionsRevokerAndEvents(t *testing.T) {
	e := newEnv(t)
	a := e.d.CreateTenant(t, testutil.TenantSpec{})
	ctx := t.Context()
	user, owner := idgen.New(), idgen.New()
	s1, s2 := idgen.New(), idgen.New()
	tctx := db.WithTenant(ctx, a.String())
	require.NoError(t, e.d.App.InTx(tctx, func(ctx context.Context) error {
		for _, r := range []struct {
			table string
			id    uuid.UUID
		}{{"iam_user", user}, {"session", s1}, {"session", s2}, {"app", owner}, {"app_access_key", owner}} {
			if err := insertRow(ctx, e.d, r.table, r.id, a); err != nil {
				return err
			}
		}
		return e.d.App.Conn(ctx).Exec("UPDATE session SET user_id = ?", user).Error
	}))

	err := e.tx.InTx(ctx, a, func(ctx context.Context) error {
		if _, err := e.versions.LockTenant(ctx, a); err != nil {
			return err
		}
		s, err := e.versions.BumpPerm(ctx, a, biz.PermReasonRoleDeleted, []string{"x"})
		if err != nil {
			return err
		}
		assert.Equal(t, int64(2), s.PermVersion)
		s, err = e.versions.BumpOrgTree(ctx, a)
		if err != nil {
			return err
		}
		assert.Equal(t, int64(2), s.OrgTreeVersion)
		uv, err := e.versions.BumpUser(ctx, a, user, biz.RevokeUserRolesChanged)
		if err != nil {
			return err
		}
		assert.Equal(t, int64(2), uv)
		ids, err := e.versions.RevokeUserSessions(ctx, a, user, biz.RevokeUserDisabled, s2)
		if err != nil {
			return err
		}
		assert.Equal(t, []uuid.UUID{s1}, ids, "保留 except 会话")
		ids, err = e.versions.RevokeSessions(ctx, a, user, []uuid.UUID{s1, s2}, biz.RevokeForceLogout)
		if err != nil {
			return err
		}
		assert.Equal(t, []uuid.UUID{s2}, ids, "已吊销的会话被忽略")
		apps, err := e.versions.DisableOwnedApps(ctx, a, owner)
		if err != nil {
			return err
		}
		require.Len(t, apps, 1)
		assert.Equal(t, []string{"ak1-" + idgen.Compact(owner)}, apps[0].AccessKeyIDs)
		again, err := e.versions.DisableOwnedApps(ctx, a, owner)
		assert.Empty(t, again, "已禁用的应用不重复禁用")
		if err != nil {
			return err
		}
		return e.versions.TouchOwnedApps(ctx, a, owner)
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"dom.iam.permission.changed", "dom.iam.permission.changed", "dom.iam.token.revoked", "dom.iam.token.revoked",
		"dom.iam.token.revoked", "dom.iam.app.changed", "dom.iam.app.changed",
	}, e.outboxSubjects(t))

	err = e.tx.InTx(ctx, a, func(ctx context.Context) error {
		_, err := data.NewVersionRepo(e.data).BumpUserAuthzVersion(ctx, a, idgen.New())
		return err
	})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	err = e.tx.InTx(ctx, idgen.New(), func(ctx context.Context) error {
		_, err := e.versions.LockTenant(ctx, idgen.New())
		return err
	})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

// TestTenantDisabledWatermark 验证 push 比较的事件水位与数据库中的会话失效时刻完全一致。
func TestTenantDisabledWatermark(t *testing.T) {
	e := newEnv(t)
	tenant := e.d.CreateTenant(t, testutil.TenantSpec{})
	cat, err := catalog.Load()
	require.NoError(t, err)
	tenants := data.NewTenantReader(e.data)
	uc := biz.NewTenantUsecase(biz.TenantDeps{
		Tx: e.tx, Tenants: tenants, Repo: data.NewTenantRepo(e.data), Catalog: cat,
		Features: biz.NewFeatureGate(cat, tenants), Events: e.events, Auditor: e.auditor, Clock: e.clk,
	})
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: biz.PlatformTenantID.String(),
	})
	e.clk.Advance(123456789 * time.Nanosecond)
	_, err = uc.Disable(ctx, tenant, 0)
	require.NoError(t, err)
	var watermark time.Time
	var payload []byte
	require.NoError(t, e.d.App.Conn(ctx).Raw(`SELECT t.sessions_not_before, o.payload
FROM tenant t JOIN mq_outbox o ON o.tenant_id = t.id
WHERE t.id = ? AND o.subject = 'dom.iam.tenant.disabled'`, tenant).Row().Scan(&watermark, &payload))
	ev := &eventv1.DomainEvent{}
	require.NoError(t, proto.Unmarshal(payload, ev))
	assert.Equal(t, tenant.String(), ev.GetTenantId())
	state := &iamv1.TenantStateChangedPayload{}
	require.NoError(t, ev.GetPayload().UnmarshalTo(state))
	assert.True(t, state.GetDisabled())
	assert.Equal(t, watermark.UTC(), state.GetChangeTime().AsTime())
}

// TestRevocationsIdentifyUser 覆盖两种失效路径。新增原因时按实际 proto 枚举扩展检查。
func TestRevocationsIdentifyUser(t *testing.T) {
	e := newEnv(t)
	tenant := e.d.CreateTenant(t, testutil.TenantSpec{})
	user := idgen.New()
	reasons := iamv1.TokenRevokedPayload_REASON_UNSPECIFIED.Descriptor().Values()
	var want []iamv1.TokenRevokedPayload_Reason
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if err := insertRow(ctx, e.d, "iam_user", user, tenant); err != nil {
			return err
		}
		for i := range reasons.Len() {
			code := iamv1.TokenRevokedPayload_Reason(reasons.Get(i).Number())
			if code == iamv1.TokenRevokedPayload_REASON_UNSPECIFIED {
				continue
			}
			want = append(want, code)
			reason := biz.TokenRevokeReason(code)
			switch reason {
			case biz.RevokeUserRolesChanged, biz.RevokeUserDepartmentChanged:
				if _, err := e.versions.BumpUser(ctx, tenant, user, reason); err != nil {
					return err
				}
			default:
				session := idgen.New()
				if err := insertRow(ctx, e.d, "session", session, tenant); err != nil {
					return err
				}
				if err := e.d.App.Conn(ctx).Exec("UPDATE session SET user_id = ? WHERE tenant_id = ? AND id = ?", user, tenant, session).Error; err != nil {
					return err
				}
				if _, err := e.versions.RevokeSessions(ctx, tenant, user, []uuid.UUID{session}, reason); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	var rows []struct{ Payload []byte }
	require.NoError(t, e.d.App.Conn(t.Context()).Raw(`SELECT payload FROM mq_outbox
WHERE tenant_id = ? AND subject = 'dom.iam.token.revoked'`, tenant).Scan(&rows).Error)
	got := make([]iamv1.TokenRevokedPayload_Reason, 0, len(rows))
	for _, row := range rows {
		ev := &eventv1.DomainEvent{}
		require.NoError(t, proto.Unmarshal(row.Payload, ev))
		assert.Equal(t, tenant.String(), ev.GetTenantId())
		revoke := &iamv1.TokenRevokedPayload{}
		require.NoError(t, ev.GetPayload().UnmarshalTo(revoke))
		assert.Equal(t, user.String(), revoke.GetUserId(), revoke.GetReason())
		got = append(got, revoke.GetReason())
	}
	assert.ElementsMatch(t, want, got)
}

// TestDataPlaneCatalogUpgrade 验证版本 6 的租户一次取得数据面权限，旧副本不能重复递增或回退。
func TestDataPlaneCatalogUpgrade(t *testing.T) {
	e := newEnv(t)
	current, err := catalog.Load()
	require.NoError(t, err)
	templates := current.Templates()
	for i, tpl := range templates {
		templates[i].Permissions = slices.DeleteFunc(slices.Clone(tpl.Permissions), func(code string) bool {
			return strings.HasPrefix(code, "command:") || strings.HasPrefix(code, "connector:") || strings.HasPrefix(code, "data:")
		})
	}
	previous, err := biz.NewCatalog(6, nil, templates, nil, nil)
	require.NoError(t, err)
	ctx := t.Context()
	tenant := e.d.CreateTenant(t, testutil.TenantSpec{CatalogBehind: true})
	resolver := biz.NewRoleResolver(e.tx, data.NewVersionRepo(e.data), data.NewVersionRepo(e.data))
	syncCatalog := func(cat *biz.Catalog, wantUpdate bool) {
		t.Helper()
		syncer := biz.NewCatalogSyncer(e.tx, cat, data.NewTenantReader(e.data), data.NewBuiltinRoleRepo(e.data),
			e.versions, e.auditor, idgen.V7{}, nil)
		updated, err := syncer.SyncTenant(ctx, tenant)
		require.NoError(t, err)
		assert.Equal(t, wantUpdate, updated)
	}
	syncCatalog(previous, true)
	perms, version, err := resolver.Resolve(ctx, tenant, "tenant_viewer")
	require.NoError(t, err)
	assert.Contains(t, perms, "product:script:read")
	assert.NotContains(t, perms, "connector:deviceSession:read")
	assert.NotContains(t, perms, "command:command:read")
	assert.NotContains(t, perms, "data:property:read")
	syncCatalog(current, true)
	syncCatalog(previous, false)
	syncCatalog(current, false)
	for role, want := range map[string][]string{
		"tenant_admin":  {"connector:deviceSession:*", "command:command:*", "command:broadcast:*", "data:messageTrace:read"},
		"tenant_viewer": {"connector:deviceSession:read", "command:command:read", "data:property:read"},
	} {
		got, updated, err := resolver.Resolve(ctx, tenant, role)
		require.NoError(t, err)
		assert.Equal(t, version+1, updated, "新旧副本重跑都不能重复递增权限版本")
		assert.Subset(t, got, want)
		assert.NotContains(t, got, "command:*:*")
		assert.NotContains(t, got, "data:*:*")
	}
}

func TestCatalogSyncIntegration(t *testing.T) {
	e := newEnv(t)
	cat, err := catalog.Load()
	require.NoError(t, err)
	tenants := data.NewTenantReader(e.data)
	repo := data.NewBuiltinRoleRepo(e.data)
	syncer := biz.NewCatalogSyncer(e.tx, cat, tenants, repo, e.versions, e.auditor, idgen.V7{}, nil)
	a := e.d.CreateTenant(t, testutil.TenantSpec{CatalogBehind: true})
	p := e.d.CreateTenant(t, testutil.TenantSpec{Code: "platform", Plan: "platform", Platform: true, CatalogBehind: true})
	ctx := t.Context()

	failed, err := syncer.SyncAll(ctx)
	require.NoError(t, err)
	assert.Zero(t, failed)
	resolver := biz.NewRoleResolver(e.tx, data.NewVersionRepo(e.data), data.NewVersionRepo(e.data))
	perms, version, err := resolver.Resolve(ctx, a, "tenant_viewer")
	require.NoError(t, err)
	assert.Contains(t, perms, "iam:user:read")
	assert.Equal(t, int64(2), version, "目录同步递增了权限版本")
	_, _, err = resolver.Resolve(ctx, a, "platform_super_admin")
	require.ErrorIs(t, err, biz.ErrRoleNotFound, "普通租户没有平台模板")
	perms, _, err = resolver.Resolve(ctx, p, "platform_super_admin")
	require.NoError(t, err)
	assert.Equal(t, []string{"*"}, perms)

	// 已同步：再次同步不更新、不回退。
	updated, err := syncer.SyncTenant(ctx, a)
	require.NoError(t, err)
	assert.False(t, updated)
	_, version, err = resolver.Resolve(ctx, a, "tenant_viewer")
	require.NoError(t, err)
	assert.Equal(t, int64(2), version)

	subjects := e.outboxSubjects(t)
	assert.Contains(t, subjects, "dom.iam.permission.changed")
	assert.Contains(t, subjects, "audit.iam.catalog.synced")

	// 编码被自定义角色占用时：该租户同步失败，其余租户不受影响。
	c := e.d.CreateTenant(t, testutil.TenantSpec{CatalogBehind: true})
	require.NoError(t, e.d.App.InTx(db.WithTenant(ctx, c.String()), func(ctx context.Context) error {
		return e.d.App.Conn(ctx).Exec(`INSERT INTO role (id, tenant_id, code, display_name, data_scope, created_by, updated_by)
VALUES (?, ?, 'tenant_admin', 'x', 'all', 's', 's')`, idgen.New(), c).Error
	}))
	_, err = syncer.SyncTenant(ctx, c)
	require.ErrorIs(t, err, biz.ErrRoleCodeDuplicated)

	tr, err := tenants.GetTenant(ctx, p)
	require.NoError(t, err)
	assert.True(t, tr.IsPlatform)
	tr, err = tenants.GetTenantByCode(ctx, "platform")
	require.NoError(t, err)
	assert.Equal(t, p, tr.ID)
	_, err = tenants.GetTenantByCode(ctx, "ghost")
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	_, err = tenants.GetTenant(ctx, idgen.New())
	require.ErrorIs(t, err, biz.ErrTenantNotFound)

	pol, err := func() (*biz.SecurityPolicy, error) {
		var out *biz.SecurityPolicy
		err := e.tx.InTx(ctx, a, func(ctx context.Context) error {
			var err error
			out, err = data.NewPolicyReader(e.data).GetSecurityPolicy(ctx, a)
			return err
		})
		return out, err
	}()
	require.NoError(t, err)
	assert.Equal(t, int64(1), pol.Revision)
	assert.Zero(t, pol.Password.MinLength, "未存储的字段为零值，由 PolicyBounds.Effective 补全")
}

// 内置角色仓储的每个方法在真实库上执行（UpdateBuiltinRole 等不在目录同步的常规路径上）。
func TestBuiltinRoleRepoIntegration(t *testing.T) {
	e := newEnv(t)
	a := e.d.CreateTenant(t, testutil.TenantSpec{})
	repo := data.NewBuiltinRoleRepo(e.data)
	versions := data.NewVersionRepo(e.data)
	roleID := idgen.New()
	err := e.tx.InTx(t.Context(), a, func(ctx context.Context) error {
		require.NoError(t, repo.InsertBuiltinRole(ctx, a, biz.NewBuiltinRole{
			ID: roleID, Code: "tenant_x", DisplayName: "X", Description: "d", DataScope: biz.DataScopeAll,
		}))
		require.NoError(t, repo.UpdateBuiltinRole(ctx, a, roleID, "X2", "d2", biz.DataScopeSelf))
		roles, err := repo.ListBuiltinRoles(ctx, a)
		require.NoError(t, err)
		require.Len(t, roles, 1)
		assert.Equal(t, biz.BuiltinRole{ID: roleID, Code: "tenant_x", TemplateCode: "tenant_x", DataScope: biz.DataScopeSelf},
			roles[0])
		var revision int64
		require.NoError(t, e.d.App.Conn(ctx).Raw("SELECT revision FROM role WHERE id = ?", roleID).Row().Scan(&revision))
		assert.Equal(t, int64(2), revision, "更新递增 revision")

		require.NoError(t, repo.ReplaceRolePermissions(ctx, a, roleID, []string{"iam:user:read", "iam:role:read"}))
		perms, err := versions.RolePermissionsByCode(ctx, a, "tenant_x")
		require.NoError(t, err)
		assert.Equal(t, []string{"iam:role:read", "iam:user:read"}, perms)
		roles, err = repo.ListBuiltinRoles(ctx, a)
		require.NoError(t, err)
		require.Len(t, roles, 1)
		assert.Equal(t, perms, roles[0].Permissions, "升级前读取的权限应与当前鉴权结果相同")
		require.NoError(t, repo.ReplaceRolePermissions(ctx, a, roleID, nil))
		perms, err = versions.RolePermissionsByCode(ctx, a, "tenant_x")
		require.NoError(t, err)
		assert.Empty(t, perms)

		require.NoError(t, repo.SetCatalogVersion(ctx, a, 7))
		s, err := versions.GetTenantSetting(ctx, a)
		require.NoError(t, err)
		assert.Equal(t, 7, s.CatalogVersion)
		_, err = versions.GetTenantSetting(ctx, idgen.New())
		require.ErrorIs(t, err, biz.ErrTenantNotFound)
		_, err = versions.BumpPermVersion(ctx, idgen.New())
		require.ErrorIs(t, err, biz.ErrTenantNotFound)
		return nil
	})
	require.NoError(t, err)
}
