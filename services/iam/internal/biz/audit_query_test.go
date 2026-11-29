package biz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

var (
	logNow    = time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	logTenant = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-00000000a001")
)

// logCtx 返回租户 logTenant 中指定类型主体（无角色，不读角色表）的 context。
func logCtx(t *testing.T, typ principal.Type) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: typ, ID: uuid.NewString(), TenantID: logTenant.String(), DataScope: principal.ScopeAll,
	})
}

// logCallers 返回只处理无角色主体的调用方解析器。
func logCallers(tx biz.Transactor) *biz.CallerResolver { return biz.NewCallerResolver(tx, nil, nil) }

func TestResolveLogWindow(t *testing.T) {
	t.Parallel()
	day := 24 * time.Hour
	cases := []struct {
		name    string
		r       biz.LogTimeRange
		now     time.Time // 零值为 logNow
		want    biz.TimeWindow
		wantErr bool
	}{
		{name: "都缺省为最近 24 小时", want: biz.TimeWindow{From: logNow.Add(-day), To: logNow}},
		{
			name: "只给下界时上界为 now", r: biz.LogTimeRange{From: logNow.Add(-3 * day)},
			want: biz.TimeWindow{From: logNow.Add(-3 * day), To: logNow},
		},
		{
			name: "只给上界时下界为上界减 24 小时", r: biz.LogTimeRange{To: logNow.Add(-10 * day)},
			want: biz.TimeWindow{From: logNow.Add(-11 * day), To: logNow.Add(-10 * day)},
		},
		{
			name: "两端都给出（非 UTC 输入转为 UTC）",
			r: biz.LogTimeRange{
				From: logNow.Add(-30 * day).In(time.FixedZone("CST", 8*3600)), To: logNow.Add(time.Hour),
			},
			want: biz.TimeWindow{From: logNow.Add(-30 * day), To: logNow.Add(time.Hour)},
		},
		{name: "跨度恰为 31 天", r: biz.LogTimeRange{From: logNow.Add(-31 * day)}, want: biz.TimeWindow{
			From: logNow.Add(-31 * day), To: logNow,
		}},
		{
			name: "亚微秒边界向上取整到微秒",
			r:    biz.LogTimeRange{From: logNow.Add(-day + 900*time.Nanosecond), To: logNow.Add(-time.Hour + time.Nanosecond)},
			want: biz.TimeWindow{From: logNow.Add(-day + time.Microsecond), To: logNow.Add(-time.Hour + time.Microsecond)},
		},
		{
			name: "缺省上界的 now 带亚微秒时同样取整", r: biz.LogTimeRange{From: logNow.Add(-day)},
			now:  logNow.Add(1500 * time.Nanosecond),
			want: biz.TimeWindow{From: logNow.Add(-day), To: logNow.Add(2 * time.Microsecond)},
		},
		{
			name:    "取整后下界等于上界",
			r:       biz.LogTimeRange{From: logNow.Add(100 * time.Nanosecond), To: logNow.Add(900 * time.Nanosecond)},
			wantErr: true,
		},
		{name: "跨度超过 31 天", r: biz.LogTimeRange{From: logNow.Add(-31*day - time.Second)}, wantErr: true},
		{name: "下界等于上界", r: biz.LogTimeRange{From: logNow, To: logNow}, wantErr: true},
		{name: "下界晚于上界", r: biz.LogTimeRange{From: logNow, To: logNow.Add(-time.Hour)}, wantErr: true},
		{name: "只给下界且晚于 now", r: biz.LogTimeRange{From: logNow.Add(time.Minute)}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := tc.now
			if now.IsZero() {
				now = logNow
			}
			got, err := biz.ResolveLogWindow(tc.r, now)
			if tc.wantErr {
				require.Error(t, err)
				assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				assert.Contains(t, errorx.From(err).Metadata(), "field.filter")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, time.UTC, got.From.Location())
		})
	}
}

type auditQueryEnv struct {
	repo *mock.MockAuditLogReader
	tx   *fakeTx
	uc   *biz.AuditLogUsecase
}

func newAuditQueryEnv(t *testing.T) *auditQueryEnv {
	t.Helper()
	e := &auditQueryEnv{repo: mock.NewMockAuditLogReader(gomock.NewController(t)), tx: &fakeTx{}}
	e.uc = biz.NewAuditLogUsecase(biz.AuditLogDeps{
		Tx: e.tx, Callers: logCallers(e.tx), Audits: e.repo, Clock: clock.NewFake(logNow),
	})
	return e
}

func TestAuditLogUsecaseGet(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 3, 4, 5, 6, 789_000_000, time.UTC)
	id := idgen.NewV7At(at)
	window := biz.TimeWindow{From: at.Add(-24 * time.Hour), To: at.Add(24*time.Hour + time.Millisecond)}
	boom := errors.New("boom")

	t.Run("按 ID 时间前缀 ±1 天读取", func(t *testing.T) {
		t.Parallel()
		e := newAuditQueryEnv(t)
		want := &biz.AuditRecord{ID: id}
		e.repo.EXPECT().GetAuditLog(gomock.Any(), logTenant, id, window).Return(want, nil)
		got, err := e.uc.Get(logCtx(t, principal.TypeApp), id)
		require.NoError(t, err)
		assert.Same(t, want, got)
		assert.Equal(t, 1, e.tx.snapshots)
	})
	t.Run("非 UUIDv7 直接返回 NOT_FOUND", func(t *testing.T) {
		t.Parallel()
		e := newAuditQueryEnv(t)
		_, err := e.uc.Get(logCtx(t, principal.TypeUser), uuid.New())
		assert.ErrorIs(t, err, biz.ErrAuditLogNotFound)
		assert.Zero(t, e.tx.snapshots)
	})
	t.Run("仓储错误原样返回", func(t *testing.T) {
		t.Parallel()
		e := newAuditQueryEnv(t)
		e.repo.EXPECT().GetAuditLog(gomock.Any(), logTenant, id, window).Return(nil, boom)
		_, err := e.uc.Get(logCtx(t, principal.TypeUser), id)
		assert.ErrorIs(t, err, boom)
	})
	t.Run("主体缺失或类型不允许", func(t *testing.T) {
		t.Parallel()
		e := newAuditQueryEnv(t)
		_, err := e.uc.Get(t.Context(), id)
		assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
		_, err = e.uc.Get(logCtx(t, principal.TypeService), id)
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	})
}

func TestAuditLogUsecaseList(t *testing.T) {
	t.Parallel()
	recs := func(n int) []*biz.AuditRecord {
		out := make([]*biz.AuditRecord, n)
		for i := range out {
			out[i] = &biz.AuditRecord{ID: idgen.NewV7At(logNow.Add(-time.Duration(i) * time.Minute))}
		}
		return out
	}
	filter := biz.AuditLogFilter{Action: "deleted", Tenant: logTenant}
	firstWindow := biz.TimeWindow{From: logNow.Add(-2 * time.Hour), To: logNow}
	pos := &biz.LogPosition{
		Window: biz.TimeWindow{From: logNow.Add(-48 * time.Hour), To: logNow.Add(-24 * time.Hour)},
		After:  biz.LogCursor{CreatedAt: logNow.Add(-30 * time.Hour), ID: idgen.NewV7At(logNow.Add(-30 * time.Hour))},
	}
	cases := []struct {
		name     string
		req      biz.LogListRequest
		rows     int
		want     biz.AuditLogQuery
		wantRows int
		hasMore  bool
	}{
		{
			name: "首页：由过滤边界与时钟解析窗口，多取 1 行判断下一页",
			req:  biz.LogListRequest{Range: biz.LogTimeRange{From: logNow.Add(-2 * time.Hour)}, PageSize: 2},
			rows: 3, wantRows: 2, hasMore: true,
			want: biz.AuditLogQuery{Window: firstWindow, Limit: 3, Filter: filter},
		},
		{
			name: "翻页：沿用游标中的窗口并忽略过滤边界",
			req:  biz.LogListRequest{Range: biz.LogTimeRange{From: logNow.Add(-time.Hour)}, Position: pos, PageSize: 2},
			rows: 2, wantRows: 2,
			want: biz.AuditLogQuery{Window: pos.Window, After: &pos.After, Limit: 3, Filter: filter},
		},
		{
			name: "空结果",
			req:  biz.LogListRequest{PageSize: 20},
			want: biz.AuditLogQuery{
				Window: biz.TimeWindow{From: logNow.Add(-24 * time.Hour), To: logNow}, Limit: 21, Filter: filter,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuditQueryEnv(t)
			rows := recs(tc.rows)
			e.repo.EXPECT().ListAuditLogs(gomock.Any(), logTenant, tc.want).Return(rows, nil)
			page, err := e.uc.List(logCtx(t, principal.TypeUser), filter, tc.req)
			require.NoError(t, err)
			assert.Equal(t, rows[:tc.wantRows], page.Items)
			assert.Equal(t, tc.hasMore, page.HasMore)
			assert.Equal(t, tc.want.Window, page.Window)
		})
	}

	t.Run("窗口非法时不查询", func(t *testing.T) {
		t.Parallel()
		e := newAuditQueryEnv(t)
		_, err := e.uc.List(logCtx(t, principal.TypeUser), filter, biz.LogListRequest{
			Range: biz.LogTimeRange{From: logNow.Add(-40 * 24 * time.Hour)}, PageSize: 20,
		})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		assert.Zero(t, e.tx.snapshots)
	})
	t.Run("仓储错误原样返回", func(t *testing.T) {
		t.Parallel()
		e := newAuditQueryEnv(t)
		boom := errors.New("boom")
		e.repo.EXPECT().ListAuditLogs(gomock.Any(), logTenant, gomock.Any()).Return(nil, boom)
		_, err := e.uc.List(logCtx(t, principal.TypeUser), filter, biz.LogListRequest{PageSize: 20})
		assert.ErrorIs(t, err, boom)
	})
	t.Run("主体缺失", func(t *testing.T) {
		t.Parallel()
		e := newAuditQueryEnv(t)
		_, err := e.uc.List(t.Context(), filter, biz.LogListRequest{PageSize: 20})
		assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	})
}
