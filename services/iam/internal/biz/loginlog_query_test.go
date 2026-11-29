package biz_test

import (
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

type loginQueryEnv struct {
	repo *mock.MockLoginLogReader
	tx   *fakeTx
	uc   *biz.LoginLogUsecase
}

func newLoginQueryEnv(t *testing.T) *loginQueryEnv {
	t.Helper()
	e := &loginQueryEnv{repo: mock.NewMockLoginLogReader(gomock.NewController(t)), tx: &fakeTx{}}
	e.uc = biz.NewLoginLogUsecase(biz.LoginLogDeps{
		Tx: e.tx, Callers: logCallers(e.tx), Logins: e.repo, Clock: clock.NewFake(logNow),
	})
	return e
}

func TestLoginLogUsecaseGet(t *testing.T) {
	t.Parallel()
	at := logNow.Add(-time.Hour)
	id := idgen.NewV7At(at)
	window := biz.TimeWindow{From: at.Add(-24 * time.Hour), To: at.Add(24*time.Hour + time.Millisecond)}

	t.Run("按 ID 时间前缀 ±1 天读取", func(t *testing.T) {
		t.Parallel()
		e := newLoginQueryEnv(t)
		want := &biz.LoginLog{ID: id}
		e.repo.EXPECT().GetLoginLog(gomock.Any(), logTenant, id, window).Return(want, nil)
		got, err := e.uc.Get(logCtx(t, principal.TypeUser), id)
		require.NoError(t, err)
		assert.Same(t, want, got)
	})
	t.Run("非 UUIDv7 与不存在都是 NOT_FOUND", func(t *testing.T) {
		t.Parallel()
		e := newLoginQueryEnv(t)
		_, err := e.uc.Get(logCtx(t, principal.TypeUser), uuid.New())
		assert.ErrorIs(t, err, biz.ErrLoginLogNotFound)
		e.repo.EXPECT().GetLoginLog(gomock.Any(), logTenant, id, window).Return(nil, biz.ErrLoginLogNotFound)
		_, err = e.uc.Get(logCtx(t, principal.TypeApp), id)
		assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))
	})
	t.Run("SERVICE 主体被拒绝", func(t *testing.T) {
		t.Parallel()
		e := newLoginQueryEnv(t)
		_, err := e.uc.Get(logCtx(t, principal.TypeService), id)
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	})
}

func TestLoginLogUsecaseList(t *testing.T) {
	t.Parallel()
	filter := biz.LoginLogFilter{Username: "alice", Result: biz.LogResultFailed}

	t.Run("首页多取 1 行并截断", func(t *testing.T) {
		t.Parallel()
		e := newLoginQueryEnv(t)
		rows := []*biz.LoginLog{{ID: idgen.New()}, {ID: idgen.New()}}
		want := biz.LoginLogQuery{
			Window: biz.TimeWindow{From: logNow.Add(-24 * time.Hour), To: logNow}, Limit: 2, Filter: filter,
		}
		e.repo.EXPECT().ListLoginLogs(gomock.Any(), logTenant, want).Return(rows, nil)
		page, err := e.uc.List(logCtx(t, principal.TypeUser), filter, biz.LogListRequest{PageSize: 1})
		require.NoError(t, err)
		assert.Equal(t, rows[:1], page.Items)
		assert.True(t, page.HasMore)
		assert.Equal(t, want.Window, page.Window)
	})
	t.Run("翻页沿用窗口与游标", func(t *testing.T) {
		t.Parallel()
		e := newLoginQueryEnv(t)
		pos := &biz.LogPosition{
			Window: biz.TimeWindow{From: logNow.Add(-5 * time.Hour), To: logNow.Add(-time.Hour)},
			After:  biz.LogCursor{CreatedAt: logNow.Add(-2 * time.Hour), ID: idgen.New()},
		}
		want := biz.LoginLogQuery{Window: pos.Window, After: &pos.After, Limit: 11, Filter: filter}
		e.repo.EXPECT().ListLoginLogs(gomock.Any(), logTenant, want).Return(nil, nil)
		page, err := e.uc.List(logCtx(t, principal.TypeApp), filter, biz.LogListRequest{Position: pos, PageSize: 10})
		require.NoError(t, err)
		assert.Empty(t, page.Items)
		assert.False(t, page.HasMore)
	})
	t.Run("窗口非法与仓储错误", func(t *testing.T) {
		t.Parallel()
		e := newLoginQueryEnv(t)
		_, err := e.uc.List(logCtx(t, principal.TypeUser), filter, biz.LogListRequest{
			Range: biz.LogTimeRange{To: logNow, From: logNow}, PageSize: 1,
		})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		boom := errors.New("boom")
		e.repo.EXPECT().ListLoginLogs(gomock.Any(), logTenant, gomock.Any()).Return(nil, boom)
		_, err = e.uc.List(logCtx(t, principal.TypeUser), filter, biz.LogListRequest{PageSize: 1})
		assert.ErrorIs(t, err, boom)
	})
}
