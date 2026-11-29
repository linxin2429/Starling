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
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

var (
	dekNow    = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	dekBefore = dekNow.Add(-time.Hour)
	dekT1     = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000d1")
	dekT2     = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000d2")
	dekT3     = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000d3")
)

// dekEnv 是 DEK 维护的测试环境：steps 按调用顺序记录各阶段。
type dekEnv struct {
	orphans    *mock.MockOrphanDEKStore
	metrics    *mock.MockDEKMaintenanceMetrics
	tx         *fakeTx
	auditor    *recordingAuditor
	steps      []string
	kekErr     error
	rewrapN    int
	rewrapErr  error
	rewrapSize int
}

func newDEKEnv(t *testing.T) (*dekEnv, *biz.DEKMaintenance) {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &dekEnv{
		orphans: mock.NewMockOrphanDEKStore(ctrl), metrics: mock.NewMockDEKMaintenanceMetrics(ctrl),
		tx: &fakeTx{}, auditor: &recordingAuditor{},
	}
	m := biz.NewDEKMaintenance(biz.DEKMaintenanceDeps{
		Tx: e.tx, Auditor: e.auditor, Orphans: e.orphans, Metrics: e.metrics, Clock: clock.NewFake(dekNow),
		KEKVersion: func(context.Context) (uint32, error) {
			e.steps = append(e.steps, "kek")
			if e.kekErr != nil {
				return 0, e.kekErr
			}
			return 2, nil
		},
		Rewrap: func(ctx context.Context, batch int) (int, error) {
			e.steps = append(e.steps, "rewrap")
			e.rewrapSize = batch
			if p, ok := principal.From(ctx); !ok || p.ID != biz.ActorCLI {
				return 0, errors.New("缺少 system:iam-cli 调用主体")
			}
			return e.rewrapN, e.rewrapErr
		},
	})
	return e, m
}

// list 期望一次孤儿租户列出调用。
func (e *dekEnv) list(after uuid.UUID, limit int, out []uuid.UUID, err error) *gomock.Call {
	return e.orphans.EXPECT().ListOrphanDEKTenants(gomock.Any(), dekBefore, after, limit).
		DoAndReturn(func(context.Context, time.Time, uuid.UUID, int) ([]uuid.UUID, error) {
			e.steps = append(e.steps, "list")
			return out, err
		})
}

// del 期望一次孤儿 DEK 删除调用。
func (e *dekEnv) del(tenant uuid.UUID, n int, err error) *gomock.Call {
	return e.orphans.EXPECT().DeleteOrphanDEKs(gomock.Any(), tenant, dekBefore).
		DoAndReturn(func(context.Context, uuid.UUID, time.Time) (int, error) {
			e.steps = append(e.steps, "delete:"+tenant.String()[len(tenant.String())-2:])
			return n, err
		})
}

func TestDEKMaintenanceRewrap(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	tests := []struct {
		name    string
		batch   int
		setup   func(e *dekEnv)
		want    biz.DEKRewrapResult
		steps   []string
		wantErr error
	}{
		{
			name:  "先按租户键集翻页删除孤儿，再读 KEK 版本并重新包装",
			batch: 2,
			setup: func(e *dekEnv) {
				gomock.InOrder(
					e.list(uuid.Nil, 2, []uuid.UUID{dekT1, dekT2}, nil),
					e.del(dekT1, 1, nil),
					e.del(dekT2, 2, nil),
					e.list(dekT2, 2, []uuid.UUID{dekT3}, nil),
					e.del(dekT3, 1, nil),
				)
				e.metrics.EXPECT().OrphanDEKsDeleted(4)
				e.rewrapN = 7
			},
			want:  biz.DEKRewrapResult{KEKVersion: 2, Rewrapped: 7, OrphansDeleted: 4},
			steps: []string{"list", "delete:d1", "delete:d2", "list", "delete:d3", "kek", "rewrap"},
		},
		{
			name:  "没有孤儿时不记指标，整页为满时继续列下一页直到为空",
			batch: 1,
			setup: func(e *dekEnv) {
				gomock.InOrder(
					e.list(uuid.Nil, 1, []uuid.UUID{dekT1}, nil),
					e.del(dekT1, 0, nil),
					e.list(dekT1, 1, nil, nil),
				)
			},
			want:  biz.DEKRewrapResult{KEKVersion: 2},
			steps: []string{"list", "delete:d1", "list", "kek", "rewrap"},
		},
		{
			name:  "列出孤儿失败：不重新包装，审计记失败",
			batch: 10,
			setup: func(e *dekEnv) {
				e.list(uuid.Nil, 10, nil, boom)
			},
			want:    biz.DEKRewrapResult{Failed: true, Error: "清理孤儿 DEK 失败"},
			steps:   []string{"list"},
			wantErr: boom,
		},
		{
			name:  "删除孤儿中途失败：已删除的计入结果与指标",
			batch: 10,
			setup: func(e *dekEnv) {
				gomock.InOrder(
					e.list(uuid.Nil, 10, []uuid.UUID{dekT1, dekT2}, nil),
					e.del(dekT1, 2, nil),
					e.del(dekT2, 0, boom),
				)
				e.metrics.EXPECT().OrphanDEKsDeleted(2)
			},
			want:    biz.DEKRewrapResult{OrphansDeleted: 2, Failed: true, Error: "清理孤儿 DEK 失败"},
			steps:   []string{"list", "delete:d1", "delete:d2"},
			wantErr: boom,
		},
		{
			name:  "读取 KEK 版本失败：不重新包装",
			batch: 10,
			setup: func(e *dekEnv) {
				e.list(uuid.Nil, 10, nil, nil)
				e.kekErr = boom
			},
			want:    biz.DEKRewrapResult{Failed: true, Error: "读取 KEK 当前版本失败"},
			steps:   []string{"list", "kek"},
			wantErr: boom,
		},
		{
			name:  "重新包装中途失败：记录失败前的数量",
			batch: 10,
			setup: func(e *dekEnv) {
				e.list(uuid.Nil, 10, nil, nil)
				e.rewrapN, e.rewrapErr = 3, boom
			},
			want:    biz.DEKRewrapResult{KEKVersion: 2, Rewrapped: 3, Failed: true, Error: "重新包装 DEK 失败"},
			steps:   []string{"list", "kek", "rewrap"},
			wantErr: boom,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e, m := newDEKEnv(t)
			tt.setup(e)
			res, err := m.Rewrap(t.Context(), tt.batch)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.batch, e.rewrapSize)
			}
			require.NotNil(t, res)
			assert.Equal(t, tt.want, *res)
			assert.Equal(t, tt.steps, e.steps)
			// 审计总是写入平台租户，新值即结果。
			assert.Equal(t, []uuid.UUID{biz.PlatformTenantID}, e.tx.tenants)
			require.Len(t, e.auditor.entries, 1)
			a := e.auditor.entries[0]
			assert.Equal(t, biz.PlatformTenantID, a.TenantID)
			assert.Equal(t, "tenant_data_key", a.Entity)
			assert.Equal(t, "rewrapped", a.Action)
			assert.Equal(t, biz.DEKAuditResourceType, a.ResourceType)
			assert.Empty(t, a.ResourceName)
			assert.Nil(t, a.Old)
			assert.Same(t, res, a.New)
			assert.Equal(t, biz.SystemActor(biz.ActorCLI), a.Actor)
		})
	}
}

func TestDEKMaintenanceAuditFailure(t *testing.T) {
	t.Parallel()
	auditErr := errors.New("outbox down")
	boom := errors.New("boom")

	t.Run("成功执行但审计失败时返回审计错误", func(t *testing.T) {
		t.Parallel()
		e, m := newDEKEnv(t)
		e.list(uuid.Nil, 5, nil, nil)
		e.auditor.err = auditErr
		e.rewrapN = 1
		res, err := m.Rewrap(t.Context(), 5)
		require.ErrorIs(t, err, auditErr)
		assert.Equal(t, biz.DEKRewrapResult{KEKVersion: 2, Rewrapped: 1}, *res)
	})

	t.Run("执行与审计都失败时两个错误都保留", func(t *testing.T) {
		t.Parallel()
		e, m := newDEKEnv(t)
		e.list(uuid.Nil, 5, nil, nil)
		e.auditor.err = auditErr
		e.rewrapErr = boom
		res, err := m.Rewrap(t.Context(), 5)
		require.ErrorIs(t, err, boom)
		require.ErrorIs(t, err, auditErr)
		assert.True(t, res.Failed)
	})

	t.Run("ctx 已取消时仍写审计", func(t *testing.T) {
		t.Parallel()
		e, m := newDEKEnv(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		e.orphans.EXPECT().ListOrphanDEKTenants(gomock.Any(), dekBefore, uuid.Nil, 5).
			DoAndReturn(func(ctx context.Context, _ time.Time, _ uuid.UUID, _ int) ([]uuid.UUID, error) {
				return nil, ctx.Err()
			})
		res, err := m.Rewrap(ctx, 5)
		require.ErrorIs(t, err, context.Canceled)
		assert.True(t, res.Failed)
		require.Len(t, e.auditor.entries, 1)
	})
}

func TestDEKMaintenanceRejectsBadBatch(t *testing.T) {
	t.Parallel()
	e, m := newDEKEnv(t)
	res, err := m.Rewrap(t.Context(), 0)
	require.Error(t, err)
	assert.Nil(t, res)
	assert.Empty(t, e.steps)
	assert.Empty(t, e.auditor.entries)
}
