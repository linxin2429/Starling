package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

// directTx 直接执行 fn（单测不需要真实事务）。
type directTx struct{}

func (directTx) InTx(ctx context.Context, _ uuid.UUID, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

func (directTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

func TestCleanupExpiredAccessKeysLogging(t *testing.T) {
	t.Parallel()
	tenant := uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a1")
	failing := uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a2")
	boom := errors.New("boom")
	// deleted 为 tenant 的删除数；err 非空时追加删除失败的租户 failing。
	cases := []struct {
		name     string
		cancel   bool
		deleted  int
		err      error
		wantLogs []string
		counter  float64
	}{
		{
			name: "部分失败记 WARN", deleted: 2, err: boom,
			wantLogs: []string{`"level":"WARN"`, `"deleted":2`, `"failed_tenants":1`, "boom"}, counter: 2,
		},
		{name: "有删除记 INFO", deleted: 3, wantLogs: []string{`"level":"INFO"`, `"deleted":3`}, counter: 3},
		{name: "无删除不记录"},
		{name: "ctx 取消导致的中断不记录", cancel: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tenants, keys := mock.NewMockTenantReader(ctrl), mock.NewMockAccessKeyRepo(ctrl)
			if tc.cancel {
				cancel()
				tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, gomock.Any()).Return(nil, context.Canceled)
			} else {
				ids := []uuid.UUID{tenant}
				keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), tenant, gomock.Any(), gomock.Any()).
					Return(tc.deleted, nil)
				if tc.err != nil {
					ids = append(ids, failing)
					keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), failing, gomock.Any(), gomock.Any()).
						Return(0, tc.err)
				}
				tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, gomock.Any()).Return(ids, nil)
			}
			m, err := newAppMetrics(prometheus.NewRegistry())
			require.NoError(t, err)
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			cleaner := biz.NewAccessKeyCleaner(directTx{}, tenants, keys, m, clock.NewFake(time.Now()))

			tr, rec := newTestTracing()
			cleanupExpiredAccessKeys(ctx, cleaner, logger, tr)
			spans := rec.Ended()
			require.Len(t, spans, 1)
			assert.Equal(t, "iam.AccessKeyCleanup", spans[0].Name())
			wantStatus := otelcodes.Unset
			if tc.err != nil {
				wantStatus = otelcodes.Error
			}
			assert.Equal(t, wantStatus, spans[0].Status().Code, "部分失败标 Error，ctx 取消导致的中断不标")
			if len(tc.wantLogs) == 0 {
				assert.Empty(t, buf.String())
			}
			for _, want := range tc.wantLogs {
				assert.Contains(t, buf.String(), want)
			}
			assert.InDelta(t, tc.counter, promtestutil.ToFloat64(m.expiredDeleted), 0)
		})
	}
}

func TestAppMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := newAppMetrics(reg)
	require.NoError(t, err)
	m.ExpiredAccessKeysDeleted(0)
	assert.InDelta(t, 0, promtestutil.ToFloat64(m.expiredDeleted), 0, "0 不计数")
	m.ExpiredAccessKeysDeleted(2)
	assert.InDelta(t, 2, promtestutil.ToFloat64(m.expiredDeleted), 0)

	_, err = newAppMetrics(reg)
	require.ErrorContains(t, err, "注册应用指标", "重复注册报错")
}
