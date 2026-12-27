//go:build integration

package data_test

import (
	"context"
	"database/sql"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// auditWriteEnv 是审计写入的测试环境：两个租户 a、b。
type auditWriteEnv struct {
	*env
	w    *data.AuditLogWriter
	a, b uuid.UUID
}

func newAuditWriteEnv(t *testing.T) *auditWriteEnv {
	t.Helper()
	e := newEnv(t)
	return &auditWriteEnv{
		env: e, w: data.NewAuditLogWriter(e.data),
		a: e.d.CreateTenant(t, testutil.TenantSpec{}), b: e.d.CreateTenant(t, testutil.TenantSpec{}),
	}
}

// record 返回租户 tenant 中发生在 at 的一条完整审计记录。
func (e *auditWriteEnv) record(tenant uuid.UUID, at time.Time) *biz.AuditRecord {
	now := e.clk.Now().UTC()
	return &biz.AuditRecord{
		ID: idgen.NewV7At(at), CreatedAt: at, TenantID: tenant, ReceivedAt: now, Source: "iam",
		ActorType: biz.AuditActorUser, ActorID: "u-1", ActorDisplayName: "Alice", ActorTenantID: tenant,
		SessionID: "s-1", Method: "/iot.iam.v1.UserService/UpdateUser", Permission: "iam:user:update",
		Action: "updated", ResourceType: "iam.iot/User", ResourceName: "users/u-1", OldValue: []byte(`{"a": 1}`),
		NewValue: []byte(`{"a": 2}`), ChangedFields: []string{"a"}, Truncated: true, Result: biz.LogResultFailed,
		ErrorReason: "PERMISSION_DENIED", RequestID: "req-1", TraceID: "0af7651916cd43dd8448eb211c80319c",
		ClientIP: netip.MustParseAddr("192.0.2.10"), UpdatedAt: now, CreatedBy: biz.AuditCreatedBy,
		UpdatedBy: biz.AuditCreatedBy,
	}
}

// insert 在租户事务内写入一行。
func (e *auditWriteEnv) insert(t *testing.T, tenant uuid.UUID, r *biz.AuditRecord) (bool, error) {
	t.Helper()
	var inserted bool
	err := e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		var err error
		inserted, err = e.w.InsertAuditLog(ctx, r)
		return err
	})
	return inserted, err
}

// exists 在租户 tx 的事务内按 tenant 条件回查。
func (e *auditWriteEnv) exists(t *testing.T, tx, tenant uuid.UUID, r *biz.AuditRecord) bool {
	t.Helper()
	var ok bool
	require.NoError(t, e.tx.InTx(t.Context(), tx, func(ctx context.Context) error {
		var err error
		ok, err = e.w.AuditLogExists(ctx, tenant, r.ID, r.CreatedAt)
		return err
	}))
	return ok
}

func TestAuditLogWriter(t *testing.T) {
	e := newAuditWriteEnv(t)
	at := e.clk.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)

	r := e.record(e.a, at)
	inserted, err := e.insert(t, e.a, r)
	require.NoError(t, err)
	assert.True(t, inserted)

	// 全部列按领域记录写入。
	var got struct {
		ActorTenantID, SessionID, ClientIP, OldValue, SourceID, OriginTenantID sql.NullString
		Result, ErrorReason, TraceID, CreatedBy, UpdatedBy                     string
		ChangedFields                                                          string
		Truncated                                                              bool
		ReceivedAt, CreatedAt                                                  time.Time
	}
	require.NoError(t, e.tx.InTx(t.Context(), e.a, func(ctx context.Context) error {
		return e.d.App.Conn(ctx).Raw(`SELECT actor_tenant_id::text, session_id, host(client_ip), old_value::text,
source_id::text, origin_tenant_id::text, result, error_reason, trace_id, created_by, updated_by,
array_to_string(changed_fields, ','), is_truncated, received_at, created_at
FROM audit_log WHERE tenant_id = ? AND id = ?`, e.a, r.ID).Row().Scan(&got.ActorTenantID, &got.SessionID,
			&got.ClientIP, &got.OldValue, &got.SourceID, &got.OriginTenantID, &got.Result, &got.ErrorReason, &got.TraceID,
			&got.CreatedBy, &got.UpdatedBy, &got.ChangedFields, &got.Truncated, &got.ReceivedAt, &got.CreatedAt)
	}))
	assert.Equal(t, e.a.String(), got.ActorTenantID.String)
	assert.Equal(t, "s-1", got.SessionID.String)
	assert.Equal(t, "192.0.2.10", got.ClientIP.String)
	assert.JSONEq(t, `{"a":1}`, got.OldValue.String)
	assert.False(t, got.SourceID.Valid, "原记录的 source_id 为 NULL")
	assert.False(t, got.OriginTenantID.Valid, "原记录的 origin_tenant_id 为 NULL")
	assert.Equal(t, "failed", got.Result)
	assert.Equal(t, "PERMISSION_DENIED", got.ErrorReason)
	assert.Equal(t, r.TraceID, got.TraceID)
	assert.Equal(t, biz.AuditCreatedBy, got.CreatedBy)
	assert.Equal(t, biz.AuditCreatedBy, got.UpdatedBy)
	assert.Equal(t, "a", got.ChangedFields)
	assert.True(t, got.Truncated)
	assert.True(t, got.CreatedAt.Equal(at))
	assert.True(t, got.ReceivedAt.Equal(r.ReceivedAt))

	// 重复写入：不插入，本租户可见。
	inserted, err = e.insert(t, e.a, r)
	require.NoError(t, err)
	assert.False(t, inserted, "重复投递不插入")
	assert.True(t, e.exists(t, e.a, e.a, r))

	// 跨租户主键冲突：b 中同一 (id, created_at) 不插入，且在 b 中不可见（RLS 与 tenant 条件）。
	rb := e.record(e.b, at)
	rb.ID = r.ID
	inserted, err = e.insert(t, e.b, rb)
	require.NoError(t, err)
	assert.False(t, inserted, "主键被其他租户占用")
	assert.False(t, e.exists(t, e.b, e.b, rb), "其他租户的行不可见")
	assert.False(t, e.exists(t, e.b, e.a, rb), "省略本租户条件仍受 RLS 隔离")
	assert.False(t, e.exists(t, e.a, e.a, &biz.AuditRecord{ID: r.ID, CreatedAt: at.Add(time.Microsecond)}),
		"created_at 是主键的一部分")

	// 平台租户的副本与源记录同一发生时间、不同 ID。
	m := e.record(biz.PlatformTenantID, at)
	m.ID, m.SourceID, m.OriginTenantID = idgen.NewV7At(at), r.ID, e.a
	inserted, err = e.insert(t, biz.PlatformTenantID, m)
	require.NoError(t, err)
	assert.True(t, inserted)
	assert.True(t, e.exists(t, biz.PlatformTenantID, biz.PlatformTenantID, m))

	// 服务主体：可空列写 NULL。
	s := e.record(e.a, at)
	s.ID, s.ActorTenantID, s.SessionID, s.ClientIP, s.OldValue, s.ChangedFields = idgen.NewV7At(at), uuid.Nil, "",
		netip.Addr{}, nil, nil
	inserted, err = e.insert(t, e.a, s)
	require.NoError(t, err)
	assert.True(t, inserted)

	_, err = e.w.InsertAuditLog(t.Context(), r)
	require.Error(t, err, "必须在事务内调用")
	_, err = e.w.AuditLogExists(t.Context(), e.a, r.ID, at)
	require.Error(t, err, "必须在事务内调用")
}

// TestAuditLogWriterBatch 覆盖多行写入：全部新写入、含重复与跨租户冲突时只返回新插入的行数、一行被拒绝时整条语句失败。
func TestAuditLogWriterBatch(t *testing.T) {
	e := newAuditWriteEnv(t)
	at := e.clk.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	insert := func(tenant uuid.UUID, rs ...*biz.AuditRecord) (int, error) {
		var n int
		err := e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			var err error
			n, err = e.w.InsertAuditLogs(ctx, rs)
			return err
		})
		return n, err
	}

	first, second := e.record(e.a, at), e.record(e.a, at)
	// 可空列与非空列混在同一条语句中。
	second.ActorTenantID, second.SessionID, second.ClientIP, second.OldValue, second.ChangedFields = uuid.Nil, "",
		netip.Addr{}, nil, nil
	n, err := insert(e.a, first, second)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.True(t, e.exists(t, e.a, e.a, first))
	assert.True(t, e.exists(t, e.a, e.a, second))

	// 已存在的行与同一语句内重复的行都不写入。
	third := e.record(e.a, at)
	n, err = insert(e.a, first, third, third)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// 主键被其他租户占用的行不写入，也不计数。
	clash, own := e.record(e.b, at), e.record(e.b, at)
	clash.ID = first.ID
	n, err = insert(e.b, clash, own)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.False(t, e.exists(t, e.b, e.b, clash))

	good, bad := e.record(e.a, at), e.record(e.a, at)
	bad.Source = "Bad"
	_, err = insert(e.a, good, bad)
	require.ErrorIs(t, err, biz.ErrAuditRejected)
	assert.False(t, e.exists(t, e.a, e.a, good), "整条语句失败，不留下部分写入")

	_, err = insert(e.a, good, e.record(e.b, at))
	require.Error(t, err, "RLS 拒绝写入其他租户的行")
	require.NotErrorIs(t, err, biz.ErrAuditRejected)

	_, err = e.w.InsertAuditLogs(t.Context(), []*biz.AuditRecord{good})
	require.Error(t, err, "必须在事务内调用")
}

func TestAuditLogWriterRejects(t *testing.T) {
	e := newAuditWriteEnv(t)
	at := e.clk.Now().UTC().Add(-time.Hour)
	tests := []struct {
		name   string
		mutate func(r *biz.AuditRecord)
	}{
		{"发生时间不在任何已建分区内（过旧）", func(r *biz.AuditRecord) {
			r.CreatedAt = at.AddDate(-3, 0, 0)
			r.ID = idgen.NewV7At(r.CreatedAt)
		}},
		{"发生时间不在任何已建分区内（过新）", func(r *biz.AuditRecord) {
			r.CreatedAt = at.AddDate(2, 0, 0)
			r.ID = idgen.NewV7At(r.CreatedAt)
		}},
		{"违反 CHECK 约束（source）", func(r *biz.AuditRecord) { r.Source = "Bad" }},
		{"违反 CHECK 约束（副本列只填一个）", func(r *biz.AuditRecord) { r.SourceID = idgen.New() }},
		{"文本含 NUL 字节（22021）", func(r *biz.AuditRecord) { r.ActorDisplayName = "a\x00b" }},
		{"jsonb 含 \\u0000（22P05）", func(r *biz.AuditRecord) { r.NewValue = []byte(`{"a":"\u0000"}`) }},
		{"jsonb 非法（22P02）", func(r *biz.AuditRecord) { r.NewValue = []byte(`{`) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := e.record(e.a, at)
			tt.mutate(r)
			inserted, err := e.insert(t, e.a, r)
			require.ErrorIs(t, err, biz.ErrAuditRejected)
			assert.False(t, inserted)
		})
	}

	// 其他错误不视为拒绝：RLS 拒绝写入其他租户的行（42501）按暂时性错误返回。
	inserted, err := e.insert(t, e.b, e.record(e.a, at))
	require.Error(t, err)
	assert.NotErrorIs(t, err, biz.ErrAuditRejected)
	assert.False(t, inserted)
}
