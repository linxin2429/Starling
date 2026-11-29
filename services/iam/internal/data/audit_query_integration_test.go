//go:build integration

package data_test

import (
	"context"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// logQueryBase 是日志查询测试的基准时间：11 月最后一小时（分区按 testNow 预建 11 月起的 4 个月），
// 翻页窗口跨 11、12 两个月分区。
var logQueryBase = time.Date(2026, 11, 30, 23, 0, 0, 0, time.UTC)

// nullIf 把零值转换为 NULL 参数。
func nullIf[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}

// insertAuditRows 以 SQL 在各记录的租户事务内写入审计行（不依赖消费者实现）。
func insertAuditRows(t *testing.T, d *testutil.DB, recs ...*biz.AuditRecord) {
	t.Helper()
	for _, r := range recs {
		var ip, oldValue, newValue any
		if r.ClientIP.IsValid() {
			ip = r.ClientIP.String()
		}
		if r.OldValue != nil {
			oldValue = string(r.OldValue)
		}
		if r.NewValue != nil {
			newValue = string(r.NewValue)
		}
		ctx := db.WithTenant(t.Context(), r.TenantID.String())
		require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
			return d.App.Conn(ctx).Exec(`INSERT INTO audit_log (id, created_at, tenant_id, received_at, source, actor_type,
actor_id, actor_display_name, actor_tenant_id, session_id, method, permission, action, resource_type, resource_name,
old_value, new_value, changed_fields, is_truncated, result, error_reason, request_id, trace_id, client_ip, source_id,
origin_tenant_id, updated_at, created_by, updated_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb,
?::jsonb, ?, ?, ?, ?, ?, ?, ?::inet, ?, ?, ?, ?, ?)`,
				r.ID, r.CreatedAt, r.TenantID, r.ReceivedAt, r.Source, string(r.ActorType), r.ActorID, r.ActorDisplayName,
				nullIf(r.ActorTenantID), nullIf(r.SessionID), r.Method, r.Permission, r.Action, r.ResourceType,
				r.ResourceName, oldValue, newValue, db.Array(r.ChangedFields), r.Truncated, string(r.Result), r.ErrorReason,
				r.RequestID, r.TraceID, ip, nullIf(r.SourceID), nullIf(r.OriginTenantID), r.UpdatedAt, r.CreatedBy,
				r.UpdatedBy).Error
		}))
	}
}

// auditRec 返回租户 tenant 在 at 发生的一条最小审计记录（ID 为 at 时刻的 UUIDv7）。
func auditRec(tenant uuid.UUID, at time.Time, mutate func(*biz.AuditRecord)) *biz.AuditRecord {
	r := &biz.AuditRecord{
		ID: idgen.NewV7At(at), CreatedAt: at, TenantID: tenant, ReceivedAt: at, Source: "iam",
		ActorType: biz.AuditActorUser, ActorID: "u-1", Action: "updated", ResourceType: "iam.iot/User",
		ChangedFields: []string{}, Result: biz.LogResultSucceeded, UpdatedAt: at, CreatedBy: biz.AuditCreatedBy,
		UpdatedBy: biz.AuditCreatedBy,
	}
	if mutate != nil {
		mutate(r)
	}
	return r
}

// auditIDs 返回记录的 ID。
func auditIDs(recs []*biz.AuditRecord) []uuid.UUID {
	out := make([]uuid.UUID, len(recs))
	for i, r := range recs {
		out[i] = r.ID
	}
	return out
}

// sortedDesc 按 (created_at, id) 降序返回 ID（与查询的排序一致）。
func sortedDesc(recs ...*biz.AuditRecord) []uuid.UUID {
	s := slices.Clone(recs)
	slices.SortFunc(s, func(a, b *biz.AuditRecord) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return slices.Compare(b.ID[:], a.ID[:])
	})
	return auditIDs(s)
}

func TestAuditLogReader(t *testing.T) {
	e := newEnv(t)
	a := e.d.CreateTenant(t, testutil.TenantSpec{})
	b := e.d.CreateTenant(t, testutil.TenantSpec{})
	other := e.d.CreateTenant(t, testutil.TenantSpec{})
	r := data.NewAuditLogReader(e.data)
	ctx := t.Context()

	// 租户 a：同一时刻 5 行、12 月 2 行、较早 1 行（不同过滤值）、一条副本（被操作租户 other）、窗口上界上的 1 行。
	full := auditRec(a, logQueryBase.Add(-2*time.Hour), func(r *biz.AuditRecord) {
		r.ReceivedAt = r.CreatedAt.Add(time.Second)
		r.Source, r.ActorType, r.ActorID, r.ActorDisplayName = "data", biz.AuditActorApp, "app-1", "App"
		r.ActorTenantID, r.SessionID, r.Method, r.Permission = a, "s-1", "/iot.x/Do", "x:y:z"
		r.Action, r.ResourceType, r.ResourceName = "deleted", "iam.iot/App", "apps/1"
		r.OldValue, r.NewValue, r.ChangedFields = []byte(`{"a": 1}`), []byte(`{"a": 2}`), []string{"a"}
		r.Truncated, r.Result, r.ErrorReason = true, biz.LogResultFailed, "APP_NOT_FOUND"
		r.RequestID, r.TraceID, r.ClientIP = "req-1", "0af7651916cd43dd8448eb211c80319c", netip.MustParseAddr("192.0.2.9")
	})
	same := make([]*biz.AuditRecord, 0, 5)
	for range 5 {
		same = append(same, auditRec(a, logQueryBase, nil))
	}
	dec := []*biz.AuditRecord{
		auditRec(a, logQueryBase.Add(2*time.Hour), nil), auditRec(a, logQueryBase.Add(3*time.Hour), nil),
	}
	src := auditRec(other, logQueryBase.Add(-time.Hour), nil)
	mirror := auditRec(a, src.CreatedAt, func(r *biz.AuditRecord) {
		r.ID, r.SourceID, r.OriginTenantID, r.ActorTenantID = idgen.NewV7At(src.CreatedAt), src.ID, other, a
	})
	window := biz.TimeWindow{From: logQueryBase.Add(-3 * time.Hour), To: logQueryBase.Add(4 * time.Hour)}
	atTo := auditRec(a, window.To, nil)
	atFrom := auditRec(a, window.From, nil)
	inB := auditRec(b, logQueryBase, nil)
	all := slices.Concat([]*biz.AuditRecord{full, mirror, atFrom}, same, dec)
	insertAuditRows(t, e.d, slices.Concat(all, []*biz.AuditRecord{atTo, inB, src})...)

	list := func(tenant, queryTenant uuid.UUID, q biz.AuditLogQuery) []*biz.AuditRecord {
		t.Helper()
		var out []*biz.AuditRecord
		require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
			var err error
			out, err = r.ListAuditLogs(ctx, queryTenant, q)
			return err
		}))
		return out
	}
	get := func(tenant, queryTenant, id uuid.UUID, w biz.TimeWindow) (*biz.AuditRecord, error) {
		var out *biz.AuditRecord
		err := e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
			var err error
			out, err = r.GetAuditLog(ctx, queryTenant, id, w)
			return err
		})
		return out, err
	}

	t.Run("键集翻页：同一时刻多行与跨月分区不重不漏，窗口左闭右开", func(t *testing.T) {
		for _, size := range []int{1, 2, 3, 20} {
			var got []uuid.UUID
			var after *biz.LogCursor
			for pages := 0; ; pages++ {
				require.Less(t, pages, 20, "翻页未结束")
				rows := list(a, a, biz.AuditLogQuery{Window: window, After: after, Limit: size + 1})
				more := len(rows) > size
				if more {
					rows = rows[:size]
				}
				got = append(got, auditIDs(rows)...)
				if !more {
					break
				}
				last := rows[len(rows)-1]
				after = &biz.LogCursor{CreatedAt: last.CreatedAt, ID: last.ID}
			}
			assert.Equal(t, sortedDesc(all...), got, "页大小 %d", size)
		}
	})

	t.Run("Get 读回全部列并按窗口定位", func(t *testing.T) {
		got, err := get(a, a, full.ID, biz.TimeWindow{
			From: full.CreatedAt.Add(-24 * time.Hour), To: full.CreatedAt.Add(24 * time.Hour),
		})
		require.NoError(t, err)
		assert.JSONEq(t, string(full.OldValue), string(got.OldValue))
		assert.JSONEq(t, string(full.NewValue), string(got.NewValue))
		got.OldValue, got.NewValue = full.OldValue, full.NewValue
		assert.True(t, got.CreatedAt.Equal(full.CreatedAt) && got.ReceivedAt.Equal(full.ReceivedAt))
		got.CreatedAt, got.ReceivedAt, got.UpdatedAt = full.CreatedAt, full.ReceivedAt, full.UpdatedAt
		assert.Equal(t, full, got)

		// 12 月的行：窗口跨 11、12 两个分区。
		got, err = get(a, a, dec[1].ID, biz.TimeWindow{
			From: dec[1].CreatedAt.Add(-24 * time.Hour), To: dec[1].CreatedAt.Add(24 * time.Hour),
		})
		require.NoError(t, err)
		assert.Equal(t, dec[1].ID, got.ID)
		assert.False(t, got.IsMirror())

		m, err := get(a, a, mirror.ID, window)
		require.NoError(t, err)
		assert.Equal(t, src.ID, m.SourceID)
		assert.Equal(t, other, m.OriginTenantID)
		assert.True(t, m.IsMirror())

		for name, c := range map[string]struct {
			tenant, queryTenant, id uuid.UUID
			w                       biz.TimeWindow
		}{
			"窗口之外":       {a, a, full.ID, biz.TimeWindow{From: full.CreatedAt.Add(time.Microsecond), To: window.To}},
			"窗口上界为开区间":   {a, a, atTo.ID, biz.TimeWindow{From: window.From, To: atTo.CreatedAt}},
			"不存在":        {a, a, idgen.New(), window},
			"其他租户的行":     {a, a, inB.ID, window},
			"RLS：租户条件不符": {b, a, full.ID, window},
			"RLS：查询租户不符": {a, b, inB.ID, window},
		} {
			_, err := get(c.tenant, c.queryTenant, c.id, c.w)
			assert.ErrorIs(t, err, biz.ErrAuditLogNotFound, name)
		}
	})

	t.Run("过滤", func(t *testing.T) {
		cases := map[string]struct {
			f    biz.AuditLogFilter
			want []*biz.AuditRecord
		}{
			"source":           {biz.AuditLogFilter{Source: "data"}, []*biz.AuditRecord{full}},
			"actor_id":         {biz.AuditLogFilter{ActorID: "app-1"}, []*biz.AuditRecord{full}},
			"resource_type":    {biz.AuditLogFilter{ResourceType: "iam.iot/App"}, []*biz.AuditRecord{full}},
			"resource_name":    {biz.AuditLogFilter{ResourceName: "apps/1"}, []*biz.AuditRecord{full}},
			"action":           {biz.AuditLogFilter{Action: "deleted"}, []*biz.AuditRecord{full}},
			"result":           {biz.AuditLogFilter{Result: biz.LogResultFailed}, []*biz.AuditRecord{full}},
			"tenant 为其他租户匹配副本": {biz.AuditLogFilter{Tenant: other}, []*biz.AuditRecord{mirror}},
			"tenant 为本租户只匹配原记录": {
				biz.AuditLogFilter{Tenant: a, Action: "updated"},
				slices.Concat([]*biz.AuditRecord{atFrom}, same, dec),
			},
			"组合条件无匹配": {biz.AuditLogFilter{Source: "data", Result: biz.LogResultSucceeded}, nil},
		}
		for name, c := range cases {
			got := list(a, a, biz.AuditLogQuery{Window: window, Limit: 100, Filter: c.f})
			assert.Equal(t, sortedDesc(c.want...), auditIDs(got), name)
		}
	})

	t.Run("RLS 与租户条件双重隔离", func(t *testing.T) {
		assert.Empty(t, list(a, b, biz.AuditLogQuery{Window: window, Limit: 100}), "a 的事务中按 b 查询")
		assert.Empty(t, list(b, a, biz.AuditLogQuery{Window: window, Limit: 100}), "b 的事务中按 a 查询")
		assert.Equal(t, []uuid.UUID{inB.ID}, auditIDs(list(b, b, biz.AuditLogQuery{Window: window, Limit: 100})))
		var n int
		require.NoError(t, e.tx.InSnapshot(ctx, b, func(ctx context.Context) error {
			return e.d.App.Conn(ctx).Raw("SELECT count(*) FROM audit_log").Row().Scan(&n)
		}))
		assert.Equal(t, 1, n, "省略租户条件仍隔离（TEST-49）")
	})

	t.Run("调用约束", func(t *testing.T) {
		_, err := r.ListAuditLogs(ctx, a, biz.AuditLogQuery{Window: window, Limit: 1})
		require.Error(t, err, "必须在事务内调用")
		_, err = r.GetAuditLog(ctx, a, full.ID, window)
		require.Error(t, err, "必须在事务内调用")
		err = e.tx.InSnapshot(ctx, a, func(ctx context.Context) error {
			_, err := r.ListAuditLogs(ctx, a, biz.AuditLogQuery{Window: window})
			return err
		})
		require.Error(t, err, "行数上限须大于 0")
	})
}
