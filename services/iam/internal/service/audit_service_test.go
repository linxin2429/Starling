package service

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/pagination"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

var logSvcNow = time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)

type auditSvcEnv struct {
	audits *mock.MockAuditLogReader
	logins *mock.MockLoginLogReader
	clk    *clock.Fake
	svc    *AuditService
}

func newAuditSvcEnv(t *testing.T) *auditSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &auditSvcEnv{
		audits: mock.NewMockAuditLogReader(ctrl), logins: mock.NewMockLoginLogReader(ctrl),
		clk: clock.NewFake(logSvcNow),
	}
	callers := biz.NewCallerResolver(snapshotTx{}, nil, nil)
	e.svc = NewAuditService(
		biz.NewAuditLogUsecase(biz.AuditLogDeps{Tx: snapshotTx{}, Callers: callers, Audits: e.audits, Clock: e.clk}),
		biz.NewLoginLogUsecase(biz.LoginLogDeps{Tx: snapshotTx{}, Callers: callers, Logins: e.logins, Clock: e.clk}),
		newLogPager(t),
	)
	return e
}

// logSvcCtx 返回租户 tenant 中无角色用户主体的 context。
func logSvcCtx(t *testing.T, tenant uuid.UUID) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: logSvcUser.String(), TenantID: tenant.String(), DataScope: principal.ScopeAll,
	})
}

// TestAuditRequestsValidate 断言 AuditService 请求的 protovalidate 规则。
func TestAuditRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	id := idgen.New().String()
	require.NoError(t, v.Validate(&iamv1.GetAuditLogRequest{Name: "auditLogs/" + id}))
	require.Error(t, v.Validate(&iamv1.GetAuditLogRequest{Name: "loginLogs/" + id}))
	require.NoError(t, v.Validate(&iamv1.GetLoginLogRequest{Name: "loginLogs/" + id}))
	require.Error(t, v.Validate(&iamv1.GetLoginLogRequest{Name: "loginLogs/x"}))
	require.Error(t, v.Validate(&iamv1.ListAuditLogsRequest{PageSize: -1}))
	require.Error(t, v.Validate(&iamv1.ListLoginLogsRequest{PageSize: -1}))
}

func TestAuditServiceGet(t *testing.T) {
	t.Parallel()
	e := newAuditSvcEnv(t)
	ctx := logSvcCtx(t, logSvcTenant)
	at := logSvcNow.Add(-time.Hour)
	id := idgen.NewV7At(at)
	w := biz.TimeWindow{From: at.Add(-24 * time.Hour), To: at.Add(24*time.Hour + time.Millisecond)}

	e.audits.EXPECT().GetAuditLog(gomock.Any(), logSvcTenant, id, w).Return(&biz.AuditRecord{
		ID: id, CreatedAt: at, TenantID: logSvcTenant, Result: biz.LogResultSucceeded,
	}, nil)
	got, err := e.svc.GetAuditLog(ctx, &iamv1.GetAuditLogRequest{Name: "auditLogs/" + id.String()})
	require.NoError(t, err)
	assert.Equal(t, "tenants/"+logSvcTenant.String(), got.GetTenant())

	e.logins.EXPECT().GetLoginLog(gomock.Any(), logSvcTenant, id, w).Return(&biz.LoginLog{ID: id}, nil)
	ll, err := e.svc.GetLoginLog(ctx, &iamv1.GetLoginLogRequest{Name: "loginLogs/" + id.String()})
	require.NoError(t, err)
	assert.Equal(t, "loginLogs/"+id.String(), ll.GetName())

	// 名称非法、非 v7、不存在都是 NOT_FOUND；前后值损坏时返回错误。
	for _, name := range []string{"auditLogs/x", "auditLogs/" + uuid.NewString()} {
		_, err := e.svc.GetAuditLog(ctx, &iamv1.GetAuditLogRequest{Name: name})
		assert.ErrorIs(t, err, biz.ErrAuditLogNotFound, name)
	}
	for _, name := range []string{"loginLogs/x", "loginLogs/" + uuid.NewString()} {
		_, err := e.svc.GetLoginLog(ctx, &iamv1.GetLoginLogRequest{Name: name})
		assert.ErrorIs(t, err, biz.ErrLoginLogNotFound, name)
	}
	e.audits.EXPECT().GetAuditLog(gomock.Any(), logSvcTenant, id, w).Return(nil, biz.ErrAuditLogNotFound)
	_, err = e.svc.GetAuditLog(ctx, &iamv1.GetAuditLogRequest{Name: "auditLogs/" + id.String()})
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))
	e.logins.EXPECT().GetLoginLog(gomock.Any(), logSvcTenant, id, w).Return(nil, biz.ErrLoginLogNotFound)
	_, err = e.svc.GetLoginLog(ctx, &iamv1.GetLoginLogRequest{Name: "loginLogs/" + id.String()})
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))
	e.audits.EXPECT().GetAuditLog(gomock.Any(), logSvcTenant, id, w).Return(&biz.AuditRecord{
		ID: id, OldValue: []byte(`[]`),
	}, nil)
	_, err = e.svc.GetAuditLog(ctx, &iamv1.GetAuditLogRequest{Name: "auditLogs/" + id.String()})
	assert.Error(t, err)
}

func TestAuditServiceListAuditLogs(t *testing.T) {
	t.Parallel()
	e := newAuditSvcEnv(t)
	ctx := logSvcCtx(t, logSvcTenant)
	filter := `action = deleted result = SUCCEEDED`
	bizFilter := biz.AuditLogFilter{Action: "deleted", Result: biz.LogResultSucceeded}
	window := biz.TimeWindow{From: logSvcNow.Add(-24 * time.Hour), To: logSvcNow}
	rec := func(minutes int) *biz.AuditRecord {
		at := logSvcNow.Add(-time.Duration(minutes) * time.Minute)
		return &biz.AuditRecord{ID: idgen.NewV7At(at), CreatedAt: at, TenantID: logSvcTenant}
	}
	r1, r2, r3 := rec(1), rec(2), rec(3)

	// 首页：默认窗口，多取 1 行，返回下一页令牌。
	e.audits.EXPECT().ListAuditLogs(gomock.Any(), logSvcTenant, biz.AuditLogQuery{
		Window: window, Limit: 3, Filter: bizFilter,
	}).Return([]*biz.AuditRecord{r1, r2, r3}, nil)
	resp, err := e.svc.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{PageSize: 2, Filter: filter})
	require.NoError(t, err)
	require.Len(t, resp.GetAuditLogs(), 2)
	assert.Equal(t, "auditLogs/"+r2.ID.String(), resp.GetAuditLogs()[1].GetName())
	require.NotEmpty(t, resp.GetNextPageToken())

	// 翻页：时钟推进后仍沿用首页窗口；完整枚举名得到相同的条件摘要。
	e.clk.Advance(time.Hour)
	e.audits.EXPECT().ListAuditLogs(gomock.Any(), logSvcTenant, biz.AuditLogQuery{
		Window: window, After: &biz.LogCursor{CreatedAt: r2.CreatedAt, ID: r2.ID}, Limit: 3, Filter: bizFilter,
	}).Return([]*biz.AuditRecord{r3}, nil)
	resp, err = e.svc.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{
		PageSize: 2, Filter: `action = "deleted" AND result = RESULT_SUCCEEDED`, PageToken: resp.GetNextPageToken(),
	})
	require.NoError(t, err)
	require.Len(t, resp.GetAuditLogs(), 1)
	assert.Empty(t, resp.GetNextPageToken(), "没有更多数据")

	// 令牌与过滤、租户绑定。
	e.audits.EXPECT().ListAuditLogs(gomock.Any(), logSvcTenant, gomock.Any()).Return([]*biz.AuditRecord{r1, r2}, nil)
	resp, err = e.svc.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{PageSize: 1, Filter: filter})
	require.NoError(t, err)
	tok := resp.GetNextPageToken()
	_, err = e.svc.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{Filter: "action = created", PageToken: tok})
	assert.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	_, err = e.svc.ListAuditLogs(logSvcCtx(t, logSvcOther), &iamv1.ListAuditLogsRequest{Filter: filter, PageToken: tok})
	assert.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	_, err = e.svc.ListLoginLogs(ctx, &iamv1.ListLoginLogsRequest{PageToken: tok})
	assert.ErrorIs(t, err, pagination.ErrInvalidPageToken)

	// 错误映射：过滤与窗口非法为 field.filter；页大小为负；主体缺失；前后值损坏。
	for _, f := range []string{"nope = 1", `occur_time >= "2026-01-01T00:00:00Z"`} {
		_, err = e.svc.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{Filter: f})
		assertFilterErr(t, err, f)
	}
	_, err = e.svc.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{PageSize: -1})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.svc.ListAuditLogs(t.Context(), &iamv1.ListAuditLogsRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	e.audits.EXPECT().ListAuditLogs(gomock.Any(), logSvcTenant, gomock.Any()).Return([]*biz.AuditRecord{{
		ID: r1.ID, NewValue: []byte(`1`),
	}}, nil)
	_, err = e.svc.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{})
	assert.Error(t, err)
}

func TestAuditServiceListLoginLogs(t *testing.T) {
	t.Parallel()
	e := newAuditSvcEnv(t)
	ctx := logSvcCtx(t, logSvcTenant)
	from := logSvcNow.Add(-48 * time.Hour)
	window := biz.TimeWindow{From: from, To: logSvcNow}
	bizFilter := biz.LoginLogFilter{UserID: logSvcUser, Event: biz.LoginEventLogin}
	filter := `occur_time >= "` + from.Format(time.RFC3339) + `" user = "users/` + logSvcUser.String() + `" event = LOGIN`
	log := func(minutes int) *biz.LoginLog {
		at := logSvcNow.Add(-time.Duration(minutes) * time.Minute)
		return &biz.LoginLog{ID: idgen.NewV7At(at), LoginLogEntry: biz.LoginLogEntry{At: at}}
	}
	l1, l2 := log(1), log(2)

	e.logins.EXPECT().ListLoginLogs(gomock.Any(), logSvcTenant, biz.LoginLogQuery{
		Window: window, Limit: 2, Filter: bizFilter,
	}).Return([]*biz.LoginLog{l1, l2}, nil)
	resp, err := e.svc.ListLoginLogs(ctx, &iamv1.ListLoginLogsRequest{PageSize: 1, Filter: filter})
	require.NoError(t, err)
	require.Len(t, resp.GetLoginLogs(), 1)
	require.NotEmpty(t, resp.GetNextPageToken())

	e.clk.Advance(2 * time.Hour)
	e.logins.EXPECT().ListLoginLogs(gomock.Any(), logSvcTenant, biz.LoginLogQuery{
		Window: window, After: &biz.LogCursor{CreatedAt: l1.At, ID: l1.ID}, Limit: 2, Filter: bizFilter,
	}).Return([]*biz.LoginLog{l2}, nil)
	resp, err = e.svc.ListLoginLogs(ctx, &iamv1.ListLoginLogsRequest{
		PageSize: 1, Filter: filter, PageToken: resp.GetNextPageToken(),
	})
	require.NoError(t, err)
	require.Len(t, resp.GetLoginLogs(), 1)
	assert.Empty(t, resp.GetNextPageToken())

	_, err = e.svc.ListLoginLogs(ctx, &iamv1.ListLoginLogsRequest{Filter: "event = NOPE"})
	assertFilterErr(t, err, "event")
	_, err = e.svc.ListLoginLogs(ctx, &iamv1.ListLoginLogsRequest{PageToken: "x"})
	assert.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	_, err = e.svc.ListLoginLogs(t.Context(), &iamv1.ListLoginLogsRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = e.svc.ListLoginLogs(ctx, &iamv1.ListLoginLogsRequest{Filter: `occur_time < "2026-01-01T00:00:00Z" ` +
		`occur_time >= "2026-03-01T00:00:00Z"`})
	assertFilterErr(t, err, "窗口非法")
}
