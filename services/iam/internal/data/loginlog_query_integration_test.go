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

	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// loginIDs 返回登录日志的 ID。
func loginIDs(logs []*biz.LoginLog) []uuid.UUID {
	out := make([]uuid.UUID, len(logs))
	for i, l := range logs {
		out[i] = l.ID
	}
	return out
}

// loginSortedDesc 按 (created_at, id) 降序返回 ID。
func loginSortedDesc(logs ...*biz.LoginLog) []uuid.UUID {
	s := slices.Clone(logs)
	slices.SortFunc(s, func(a, b *biz.LoginLog) int {
		if c := b.At.Compare(a.At); c != 0 {
			return c
		}
		return slices.Compare(b.ID[:], a.ID[:])
	})
	return loginIDs(s)
}

func TestLoginLogReader(t *testing.T) {
	e := newEnv(t)
	a := e.d.CreateTenant(t, testutil.TenantSpec{})
	b := e.d.CreateTenant(t, testutil.TenantSpec{})
	w := data.NewLoginLogWriter(e.data)
	r := data.NewLoginLogReader(e.data)
	ctx := t.Context()
	user, sid := idgen.New(), idgen.New()

	// write 经认证流程的写入器写入，返回读回的 ID（按租户、时间与登录名唯一定位）。
	write := func(entry biz.LoginLogEntry) *biz.LoginLog {
		t.Helper()
		require.NoError(t, e.tx.InTx(ctx, entry.TenantID, func(ctx context.Context) error {
			return w.WriteLoginLog(ctx, entry)
		}))
		var ids []uuid.UUID
		require.NoError(t, e.tx.InSnapshot(ctx, entry.TenantID, func(ctx context.Context) error {
			return e.d.App.Conn(ctx).Raw(`SELECT id FROM login_log WHERE tenant_id = ? AND created_at = ? AND username = ?
ORDER BY id`, entry.TenantID, entry.At, entry.Username).Scan(&ids).Error
		}))
		require.NotEmpty(t, ids)
		return &biz.LoginLog{ID: ids[len(ids)-1], LoginLogEntry: entry}
	}
	entry := func(tenant uuid.UUID, at time.Time, username string) biz.LoginLogEntry {
		return biz.LoginLogEntry{
			TenantID: tenant, Username: username, Event: biz.LoginEventLogin,
			FailureReason: biz.LoginFailBadCredentials, At: at, By: "system:iam",
		}
	}

	code := "acme"
	full := write(biz.LoginLogEntry{
		TenantID: a, UserID: user, Username: "alice", Event: biz.LoginEventLogout, Succeeded: true,
		ClientIP: netip.MustParseAddr("2001:db8::1"), UserAgent: "ua", SessionID: sid, AttemptedTenantCode: &code,
		At: logQueryBase.Add(-2 * time.Hour), By: "user:" + user.String(),
	})
	same := make([]*biz.LoginLog, 0, 4)
	for i := range 4 {
		same = append(same, write(entry(a, logQueryBase, "u"+string(rune('0'+i)))))
	}
	dec := write(entry(a, logQueryBase.Add(90*time.Minute), "bob"))
	window := biz.TimeWindow{From: logQueryBase.Add(-3 * time.Hour), To: logQueryBase.Add(2 * time.Hour)}
	atTo := write(entry(a, window.To, "late"))
	inB := write(entry(b, logQueryBase, "alice"))
	all := slices.Concat([]*biz.LoginLog{full, dec}, same)

	list := func(tenant, queryTenant uuid.UUID, q biz.LoginLogQuery) []*biz.LoginLog {
		t.Helper()
		var out []*biz.LoginLog
		require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
			var err error
			out, err = r.ListLoginLogs(ctx, queryTenant, q)
			return err
		}))
		return out
	}
	get := func(tenant, queryTenant, id uuid.UUID, w biz.TimeWindow) (*biz.LoginLog, error) {
		var out *biz.LoginLog
		err := e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
			var err error
			out, err = r.GetLoginLog(ctx, queryTenant, id, w)
			return err
		})
		return out, err
	}

	t.Run("键集翻页：同一时刻多行与跨月分区不重不漏", func(t *testing.T) {
		for _, size := range []int{1, 2, 4} {
			var got []uuid.UUID
			var after *biz.LogCursor
			for pages := 0; ; pages++ {
				require.Less(t, pages, 20, "翻页未结束")
				rows := list(a, a, biz.LoginLogQuery{Window: window, After: after, Limit: size + 1})
				more := len(rows) > size
				if more {
					rows = rows[:size]
				}
				got = append(got, loginIDs(rows)...)
				if !more {
					break
				}
				last := rows[len(rows)-1]
				after = &biz.LogCursor{CreatedAt: last.At, ID: last.ID}
			}
			assert.Equal(t, loginSortedDesc(all...), got, "页大小 %d", size)
		}
	})

	t.Run("Get 读回全部列并按窗口定位", func(t *testing.T) {
		got, err := get(a, a, full.ID, window)
		require.NoError(t, err)
		assert.True(t, got.At.Equal(full.At) && got.UpdatedAt.Equal(full.At))
		assert.Equal(t, full.By, got.UpdatedBy)
		got.At = full.At
		assert.Equal(t, full.ID, got.ID)
		assert.Equal(t, full.LoginLogEntry, got.LoginLogEntry)
		assert.Equal(t, "users/"+user.String()+"/sessions/"+sid.String(), got.SessionResourceName())

		got, err = get(a, a, dec.ID, biz.TimeWindow{From: dec.At.Add(-24 * time.Hour), To: dec.At.Add(time.Hour)})
		require.NoError(t, err, "窗口跨 11、12 两个分区")
		assert.False(t, got.Succeeded)
		assert.Equal(t, uuid.Nil, got.UserID)
		assert.False(t, got.ClientIP.IsValid())
		assert.Nil(t, got.AttemptedTenantCode)

		for name, c := range map[string]struct {
			tenant, queryTenant, id uuid.UUID
			w                       biz.TimeWindow
		}{
			"窗口上界为开区间":   {a, a, atTo.ID, window},
			"不存在":        {a, a, idgen.New(), window},
			"RLS：租户条件不符": {b, a, full.ID, window},
			"RLS：查询租户不符": {a, b, inB.ID, window},
		} {
			_, err := get(c.tenant, c.queryTenant, c.id, c.w)
			assert.ErrorIs(t, err, biz.ErrLoginLogNotFound, name)
		}
	})

	t.Run("过滤", func(t *testing.T) {
		cases := map[string]struct {
			f    biz.LoginLogFilter
			want []*biz.LoginLog
		}{
			"user":      {biz.LoginLogFilter{UserID: user}, []*biz.LoginLog{full}},
			"username":  {biz.LoginLogFilter{Username: "bob"}, []*biz.LoginLog{dec}},
			"event":     {biz.LoginLogFilter{Event: biz.LoginEventLogout}, []*biz.LoginLog{full}},
			"result":    {biz.LoginLogFilter{Result: biz.LogResultFailed}, slices.Concat([]*biz.LoginLog{dec}, same)},
			"client_ip": {biz.LoginLogFilter{ClientIP: netip.MustParseAddr("2001:db8::1")}, []*biz.LoginLog{full}},
			"组合无匹配":     {biz.LoginLogFilter{UserID: user, Result: biz.LogResultFailed}, nil},
		}
		for name, c := range cases {
			got := list(a, a, biz.LoginLogQuery{Window: window, Limit: 100, Filter: c.f})
			assert.Equal(t, loginSortedDesc(c.want...), loginIDs(got), name)
		}
	})

	t.Run("RLS 与租户条件双重隔离", func(t *testing.T) {
		assert.Empty(t, list(a, b, biz.LoginLogQuery{Window: window, Limit: 100}))
		assert.Empty(t, list(b, a, biz.LoginLogQuery{Window: window, Limit: 100}))
		var n int
		require.NoError(t, e.tx.InSnapshot(ctx, b, func(ctx context.Context) error {
			return e.d.App.Conn(ctx).Raw("SELECT count(*) FROM login_log").Row().Scan(&n)
		}))
		assert.Equal(t, 1, n, "省略租户条件仍隔离（TEST-49）")
	})

	t.Run("调用约束", func(t *testing.T) {
		_, err := r.ListLoginLogs(ctx, a, biz.LoginLogQuery{Window: window, Limit: 1})
		require.Error(t, err, "必须在事务内调用")
		_, err = r.GetLoginLog(ctx, a, full.ID, window)
		require.Error(t, err, "必须在事务内调用")
		err = e.tx.InSnapshot(ctx, a, func(ctx context.Context) error {
			_, err := r.ListLoginLogs(ctx, a, biz.LoginLogQuery{Window: window, Limit: -1})
			return err
		})
		require.Error(t, err, "行数上限须大于 0")
	})
}
