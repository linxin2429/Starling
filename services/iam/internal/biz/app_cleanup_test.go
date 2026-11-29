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
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

var (
	cleanupT1 = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f1")
	cleanupT2 = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f2")
	cleanupT3 = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f3")
)

// cleanupEnv 是过期访问密钥清理的测试环境。
type cleanupEnv struct {
	tenants *mock.MockTenantReader
	keys    *mock.MockAccessKeyRepo
	metrics *mock.MockAccessKeyCleanupMetrics
	tx      *fakeTx
	cancel  context.CancelFunc
}

func TestAccessKeyCleanerCleanupExpired(t *testing.T) {
	t.Parallel()
	before := appNow.Add(-30 * 24 * time.Hour)
	boom := errors.New("boom")
	tests := []struct {
		name        string
		setup       func(e *cleanupEnv)
		deleted     int
		failed      int
		wantErr     error
		errContains string
		txTenants   []uuid.UUID
	}{
		{
			name: "分批删除，单个租户失败不影响其他租户",
			setup: func(e *cleanupEnv) {
				e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).
					Return([]uuid.UUID{cleanupT1, cleanupT2, cleanupT3}, nil)
				gomock.InOrder(
					e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT1, before, 1000).Return(1000, nil),
					e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT1, before, 1000).Return(1000, nil),
					e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT1, before, 1000).Return(500, nil),
					e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT2, before, 1000).Return(0, boom),
					e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT3, before, 1000).Return(0, nil),
				)
				e.metrics.EXPECT().ExpiredAccessKeysDeleted(2500)
			},
			deleted: 2500, failed: 1, wantErr: boom, errContains: cleanupT2.String(),
			txTenants: []uuid.UUID{cleanupT1, cleanupT1, cleanupT1, cleanupT2, cleanupT3},
		},
		{
			name: "没有可删除的密钥时不记指标",
			setup: func(e *cleanupEnv) {
				e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return([]uuid.UUID{cleanupT1}, nil)
				e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT1, before, 1000).Return(0, nil)
			},
			txTenants: []uuid.UUID{cleanupT1},
		},
		{
			name: "遍历租户失败原样返回",
			setup: func(e *cleanupEnv) {
				e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return(nil, boom)
			},
			wantErr: boom,
		},
		{
			name: "ctx 已取消时返回 ctx.Err() 且不删除",
			setup: func(e *cleanupEnv) {
				e.cancel()
				e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return([]uuid.UUID{cleanupT1}, nil)
			},
			wantErr: context.Canceled,
		},
		{
			name: "清理中途取消：已提交的删除计入指标，取消不算租户失败，停止遍历",
			setup: func(e *cleanupEnv) {
				e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).
					Return([]uuid.UUID{cleanupT1, cleanupT2}, nil)
				gomock.InOrder(
					e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT1, before, 1000).Return(1000, nil),
					e.keys.EXPECT().DeleteExpiredAccessKeys(gomock.Any(), cleanupT1, before, 1000).
						DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ time.Time, _ int) (int, error) {
							e.cancel()
							return 0, ctx.Err()
						}),
				)
				e.metrics.EXPECT().ExpiredAccessKeysDeleted(1000)
			},
			deleted: 1000, wantErr: context.Canceled,
			txTenants: []uuid.UUID{cleanupT1, cleanupT1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			e := &cleanupEnv{
				tenants: mock.NewMockTenantReader(ctrl), keys: mock.NewMockAccessKeyRepo(ctrl),
				metrics: mock.NewMockAccessKeyCleanupMetrics(ctrl), tx: &fakeTx{}, cancel: cancel,
			}
			tt.setup(e)
			c := biz.NewAccessKeyCleaner(e.tx, e.tenants, e.keys, e.metrics, clock.NewFake(appNow))

			deleted, failed, err := c.CleanupExpired(ctx)
			assert.Equal(t, tt.deleted, deleted, "deleted")
			assert.Equal(t, tt.failed, failed, "failed")
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Contains(t, err.Error(), tt.errContains)
			}
			assert.Equal(t, tt.txTenants, e.tx.tenants, "每批一个租户事务")
		})
	}
}
