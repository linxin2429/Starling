package biz_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

var (
	ingestNow    = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	ingestTenant = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a1")
	ingestOther  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a2")
	ingestMirror = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a3")
	// ingestOccur 带纳秒，用于断言写入前截断到微秒。
	ingestOccur = ingestNow.Add(-time.Hour).Add(123456789 * time.Nanosecond)
	ingestCfg   = biz.AuditIngestConfig{MaxAge: 30 * 24 * time.Hour, MaxFutureSkew: 5 * time.Minute}
)

// ingestMessage 返回一条合法的审计消息（租户 ingestTenant 的用户操作），mutate 可调整记录与消息头。
func ingestMessage(mutate func(m *biz.AuditMessage)) biz.AuditMessage {
	id := idgen.NewV7At(ingestOccur)
	m := biz.AuditMessage{
		Subject: "audit.iam.user.updated", MessageID: id.String(), MessageTenant: ingestTenant,
		Record: &biz.AuditRecord{
			ID: id, CreatedAt: ingestOccur, TenantID: ingestTenant, Source: "iam", ActorType: biz.AuditActorUser,
			ActorID: "u-1", ActorDisplayName: "Alice", ActorTenantID: ingestTenant, SessionID: "s-1",
			Method: "/iot.iam.v1.UserService/UpdateUser", Permission: "iam:user:update", Action: "updated",
			ResourceType: "iam.iot/User", ResourceName: "users/u-1", OldValue: []byte(`{"a":1}`),
			NewValue: []byte(`{"a":2}`), ChangedFields: []string{"a"}, Result: biz.LogResultSucceeded,
		},
	}
	if mutate != nil {
		mutate(&m)
	}
	return m
}

// withRecord 返回只调整记录的 mutate。
func withRecord(fn func(r *biz.AuditRecord)) func(m *biz.AuditMessage) {
	return func(m *biz.AuditMessage) { fn(m.Record) }
}

// ingestEnv 是审计落库用例的测试环境。
type ingestEnv struct {
	logs    *mock.MockAuditLogWriter
	metrics *mock.MockAuditMetrics
	tx      *fakeTx
	mirrors []uuid.UUID // MirrorIDFunc 收到的 (source, target)
}

func newIngest(t *testing.T) (*biz.AuditIngest, *ingestEnv) {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &ingestEnv{logs: mock.NewMockAuditLogWriter(ctrl), metrics: mock.NewMockAuditMetrics(ctrl), tx: &fakeTx{}}
	mirrorID := func(source, target uuid.UUID) uuid.UUID {
		e.mirrors = append(e.mirrors, source, target)
		return ingestMirror
	}
	return biz.NewAuditIngest(e.tx, e.logs, e.metrics, clock.NewFake(ingestNow), mirrorID, ingestCfg), e
}

func TestAuditIngestRejects(t *testing.T) {
	t.Parallel()
	third := uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a9")
	tests := []struct {
		name   string
		mutate func(m *biz.AuditMessage)
		want   string
	}{
		{"缺少记录", func(m *biz.AuditMessage) { m.Record = nil }, "缺少审计记录"},
		{"主题段数不对", func(m *biz.AuditMessage) { m.Subject = "audit.iam.user" }, "不是 audit."},
		{"主题前缀不是 audit", func(m *biz.AuditMessage) { m.Subject = "dom.iam.user.updated" }, "不是 audit."},
		{"主题实体段非法", func(m *biz.AuditMessage) { m.Subject = "audit.iam.User.updated" }, "不是 audit."},
		{"source 与主题第 2 段不符", withRecord(func(r *biz.AuditRecord) { r.Source = "device" }), "source"},
		{"action 与主题末段不符", withRecord(func(r *biz.AuditRecord) { r.Action = "created" }), "action"},
		{"ID 不是 UUIDv7", withRecord(func(r *biz.AuditRecord) { r.ID = uuid.New() }), "不是 UUIDv7"},
		{"ID 与 ce-id 不一致", func(m *biz.AuditMessage) { m.MessageID = idgen.NewV7At(ingestOccur).String() }, "ce-id"},
		{"ce-id 非法", func(m *biz.AuditMessage) { m.MessageID = "x" }, "ce-id"},
		{"缺少发生时间", withRecord(func(r *biz.AuditRecord) { r.CreatedAt = time.Time{} }), "缺少发生时间"},
		{"ID 时间与发生时间相差超过 1 天", withRecord(func(r *biz.AuditRecord) {
			r.CreatedAt = ingestOccur.Add(-25 * time.Hour)
		}), "相差超过 1 天"},
		{"ID 时间早于发生时间超过 1 天", withRecord(func(r *biz.AuditRecord) {
			r.CreatedAt = ingestOccur.Add(25 * time.Hour)
		}), "相差超过 1 天"},
		{"缺少 tenant_id", withRecord(func(r *biz.AuditRecord) { r.TenantID = uuid.Nil }), "缺少 tenant_id"},
		{"tenant_id 与 ce-tenant 不一致", func(m *biz.AuditMessage) { m.MessageTenant = ingestOther }, "ce-tenant"},
		{"缺少 ce-tenant", func(m *biz.AuditMessage) { m.MessageTenant = uuid.Nil }, "ce-tenant"},
		{"操作者租户为第三个租户", withRecord(func(r *biz.AuditRecord) { r.ActorTenantID = third }), "操作者租户"},
		{"操作者类型非法", withRecord(func(r *biz.AuditRecord) { r.ActorType = "robot" }), "操作者类型"},
		{"结果非法", withRecord(func(r *biz.AuditRecord) { r.Result = "" }), "结果"},
		{"缺少操作者 ID", withRecord(func(r *biz.AuditRecord) { r.ActorID = "" }), "操作者 ID"},
		{"actor_id 过长", withRecord(func(r *biz.AuditRecord) { r.ActorID = strings.Repeat("名", 129) }), "actor_id"},
		{"session_id 过长", withRecord(func(r *biz.AuditRecord) { r.SessionID = strings.Repeat("s", 65) }), "session_id"},
		{"缺少 resource_type", withRecord(func(r *biz.AuditRecord) { r.ResourceType = "" }), "resource_type"},
		{"resource_type 过长", withRecord(func(r *biz.AuditRecord) {
			r.ResourceType = strings.Repeat("t", 129)
		}), "resource_type"},
		{"resource_name 过长", withRecord(func(r *biz.AuditRecord) {
			r.ResourceName = strings.Repeat("n", 513)
		}), "resource_name"},
		{
			"发生时间早于接收窗口", func(m *biz.AuditMessage) { setOccur(m, ingestNow.Add(-ingestCfg.MaxAge-time.Millisecond)) },
			"接收窗口",
		},
		{"发生时间晚于接收窗口", func(m *biz.AuditMessage) {
			setOccur(m, ingestNow.Add(ingestCfg.MaxFutureSkew+time.Millisecond))
		}, "接收窗口"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			uc, e := newIngest(t)
			e.metrics.EXPECT().AuditRecord(biz.AuditIngestRejected)

			err := uc.Ingest(t.Context(), ingestMessage(tt.mutate))
			require.ErrorIs(t, err, biz.ErrAuditRejected)
			assert.Contains(t, err.Error(), tt.want)
			assert.Empty(t, e.tx.tenants, "校验失败不开事务")
		})
	}
}

// setOccur 把记录的发生时间与 ID（及 ce-id）一起改为 at。
func setOccur(m *biz.AuditMessage, at time.Time) {
	id := idgen.NewV7At(at)
	m.Record.ID, m.Record.CreatedAt, m.MessageID = id, at, id.String()
}

func TestAuditIngestWrites(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	rejected := errors.Join(biz.ErrAuditRejected, errors.New("23514"))
	platformActor := withRecord(func(r *biz.AuditRecord) { r.ActorTenantID = biz.PlatformTenantID })
	occur := ingestOccur.Truncate(time.Microsecond)
	tests := []struct {
		name      string
		mutate    func(m *biz.AuditMessage)
		setup     func(e *ingestEnv, id uuid.UUID)
		wantErr   error
		rejected  bool
		txTenants []uuid.UUID
	}{
		{
			name: "新写入",
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestInserted)
			},
			txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name: "重复投递：本租户可见",
			setup: func(e *ingestEnv, id uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, nil)
				e.logs.EXPECT().AuditLogExists(gomock.Any(), ingestTenant, id, occur).Return(true, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestDuplicate)
			},
			txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name: "主键被其他租户占用",
			setup: func(e *ingestEnv, id uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, nil)
				e.logs.EXPECT().AuditLogExists(gomock.Any(), ingestTenant, id, occur).Return(false, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestTenantMismatch)
			},
			txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name: "边界：发生时间恰为接收窗口下界，服务主体无操作者租户",
			mutate: func(m *biz.AuditMessage) {
				setOccur(m, ingestNow.Add(-ingestCfg.MaxAge))
				m.Record.ActorTenantID, m.Record.ActorType, m.Record.SessionID = uuid.Nil, biz.AuditActorService, ""
			},
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestInserted)
			},
			txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name:   "边界：发生时间恰为接收窗口上界",
			mutate: func(m *biz.AuditMessage) { setOccur(m, ingestNow.Add(ingestCfg.MaxFutureSkew)) },
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestInserted)
			},
			txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name:   "平台人员跨租户操作：原记录与副本都新写入",
			mutate: platformActor,
			setup: func(e *ingestEnv, id uuid.UUID) {
				gomock.InOrder(
					e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil),
					e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).
						DoAndReturn(func(_ context.Context, r *biz.AuditRecord) (bool, error) {
							assert.Equal(t, ingestMirror, r.ID)
							assert.Equal(t, biz.PlatformTenantID, r.TenantID)
							assert.Equal(t, id, r.SourceID)
							assert.Equal(t, ingestTenant, r.OriginTenantID)
							assert.Equal(t, biz.PlatformTenantID, r.ActorTenantID, "操作者租户保持原值")
							assert.True(t, r.IsMirror())
							assert.True(t, r.CreatedAt.Equal(occur))
							return true, nil
						}),
				)
				e.metrics.EXPECT().AuditMirrored()
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestInserted)
			},
			txTenants: []uuid.UUID{ingestTenant, biz.PlatformTenantID},
		},
		{
			name:   "平台人员跨租户操作重投：原记录与副本都已存在",
			mutate: platformActor,
			setup: func(e *ingestEnv, id uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, nil).Times(2)
				gomock.InOrder(
					e.logs.EXPECT().AuditLogExists(gomock.Any(), ingestTenant, id, occur).Return(true, nil),
					e.logs.EXPECT().AuditLogExists(gomock.Any(), biz.PlatformTenantID, ingestMirror, occur).Return(true, nil),
				)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestDuplicate)
			},
			txTenants: []uuid.UUID{ingestTenant, biz.PlatformTenantID},
		},
		{
			name:   "原记录已存在、副本缺失（上次两个事务之间中断）：补写副本",
			mutate: platformActor,
			setup: func(e *ingestEnv, id uuid.UUID) {
				gomock.InOrder(
					e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, nil),
					e.logs.EXPECT().AuditLogExists(gomock.Any(), ingestTenant, id, occur).Return(true, nil),
					e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil),
				)
				e.metrics.EXPECT().AuditMirrored()
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestDuplicate)
			},
			txTenants: []uuid.UUID{ingestTenant, biz.PlatformTenantID},
		},
		{
			name:   "副本主键被其他租户占用",
			mutate: platformActor,
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil)
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, nil)
				e.logs.EXPECT().AuditLogExists(gomock.Any(), biz.PlatformTenantID, ingestMirror, occur).Return(false, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestTenantMismatch)
			},
			txTenants: []uuid.UUID{ingestTenant, biz.PlatformTenantID},
		},
		{
			name:   "原记录主键被其他租户占用时不写副本",
			mutate: platformActor,
			setup: func(e *ingestEnv, id uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, nil)
				e.logs.EXPECT().AuditLogExists(gomock.Any(), ingestTenant, id, occur).Return(false, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestTenantMismatch)
			},
			txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name: "平台租户自身的平台运维记录不写副本",
			mutate: func(m *biz.AuditMessage) {
				m.MessageTenant = biz.PlatformTenantID
				m.Record.TenantID, m.Record.ActorTenantID = biz.PlatformTenantID, biz.PlatformTenantID
			},
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestInserted)
			},
			txTenants: []uuid.UUID{biz.PlatformTenantID},
		},
		{
			name: "数据库拒绝原记录",
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, rejected)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestRejected)
			},
			wantErr: biz.ErrAuditRejected, rejected: true, txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name: "写入原记录的暂时性错误不记指标",
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, boom)
			},
			wantErr: boom, txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name: "回查的暂时性错误不记指标",
			setup: func(e *ingestEnv, id uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, nil)
				e.logs.EXPECT().AuditLogExists(gomock.Any(), ingestTenant, id, occur).Return(false, boom)
			},
			wantErr: boom, txTenants: []uuid.UUID{ingestTenant},
		},
		{
			name:   "写入副本的暂时性错误不记指标（重投时补写）",
			mutate: platformActor,
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil)
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, boom)
			},
			wantErr: boom, txTenants: []uuid.UUID{ingestTenant, biz.PlatformTenantID},
		},
		{
			name:   "数据库拒绝副本",
			mutate: platformActor,
			setup: func(e *ingestEnv, _ uuid.UUID) {
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(true, nil)
				e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, rejected)
				e.metrics.EXPECT().AuditRecord(biz.AuditIngestRejected)
			},
			wantErr: biz.ErrAuditRejected, rejected: true, txTenants: []uuid.UUID{ingestTenant, biz.PlatformTenantID},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			uc, e := newIngest(t)
			m := ingestMessage(tt.mutate)
			tt.setup(e, m.Record.ID)

			err := uc.Ingest(t.Context(), m)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.rejected, errors.Is(err, biz.ErrAuditRejected), "是否拒绝")
			assert.Equal(t, tt.txTenants, e.tx.tenants, "事务租户与顺序")
			if len(e.mirrors) > 0 {
				assert.Equal(t, []uuid.UUID{m.Record.ID, biz.PlatformTenantID}, e.mirrors, "副本 ID 由源 ID 与平台租户派生")
			}
		})
	}
}

// TestAuditIngestFillsColumns 断言写入的原记录：发生时间截断到微秒，接收时间取注入时钟，写入主体为 system:iam，
// 副本列为空（忽略调用方的取值），调用方的记录不被修改。
func TestAuditIngestFillsColumns(t *testing.T) {
	t.Parallel()
	uc, e := newIngest(t)
	m := ingestMessage(withRecord(func(r *biz.AuditRecord) {
		r.SourceID, r.OriginTenantID, r.CreatedBy = ingestOther, ingestOther, "user:x"
	}))
	var got *biz.AuditRecord
	e.logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, r *biz.AuditRecord) (bool, error) {
			got = r
			return true, nil
		})
	e.metrics.EXPECT().AuditRecord(biz.AuditIngestInserted)

	require.NoError(t, uc.Ingest(t.Context(), m))
	require.NotNil(t, got)
	assert.Equal(t, ingestOccur.Truncate(time.Microsecond), got.CreatedAt)
	assert.Equal(t, ingestNow, got.ReceivedAt)
	assert.Equal(t, ingestNow, got.UpdatedAt)
	assert.Equal(t, biz.AuditCreatedBy, got.CreatedBy)
	assert.Equal(t, biz.AuditCreatedBy, got.UpdatedBy)
	assert.Equal(t, uuid.Nil, got.SourceID)
	assert.Equal(t, uuid.Nil, got.OriginTenantID)
	assert.False(t, got.IsMirror())
	assert.Equal(t, m.Record.ActorDisplayName, got.ActorDisplayName)
	assert.Equal(t, m.Record.NewValue, got.NewValue)
	assert.Equal(t, ingestOccur, m.Record.CreatedAt, "调用方的记录不被修改")
	assert.Equal(t, ingestOther, m.Record.SourceID)
}

func TestAuditIngestReject(t *testing.T) {
	t.Parallel()
	uc, e := newIngest(t)
	cause := errors.New("解码失败")
	e.metrics.EXPECT().AuditRecord(biz.AuditIngestRejected)

	err := uc.Reject(cause)
	require.ErrorIs(t, err, biz.ErrAuditRejected)
	require.ErrorIs(t, err, cause)
}
