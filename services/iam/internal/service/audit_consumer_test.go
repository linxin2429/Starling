package service

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

var (
	consumerNow    = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	consumerOccur  = consumerNow.Add(-time.Minute)
	consumerTenant = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000b1")
)

// consumerRecord 返回一条合法的审计记录消息体。
func consumerRecord() *eventv1.AuditRecord {
	newValue, err := structpb.NewStruct(map[string]any{"display_name": "Bob", "n": 2})
	if err != nil {
		panic(err)
	}
	return &eventv1.AuditRecord{
		Id: idgen.NewV7At(consumerOccur).String(), Source: "iam", TenantId: consumerTenant.String(),
		Actor: &eventv1.Actor{
			Type: commonv1.PrincipalType_PRINCIPAL_TYPE_APP, Id: "app-1", DisplayName: "App",
		},
		ActorTenantId: consumerTenant.String(), Method: "/iot.iam.v1.UserService/UpdateUser",
		Permission: "iam:user:update", Action: "updated", ResourceType: "iam.iot/User", ResourceName: "users/u-1",
		NewValue: newValue, ChangedFields: []string{"display_name"}, Truncated: true, ErrorReason: "",
		RequestId: "req-1", TraceId: strings.Repeat("ab", 16), ClientIp: "2001:db8::1",
		OccurTime: timestamppb.New(consumerOccur),
	}
}

// consumerDelivery 构造一条投递：ce-type 为审计记录，ce-id 与 ce-tenant 取自记录。
func consumerDelivery(t *testing.T, rec *eventv1.AuditRecord) *mq.Delivery {
	t.Helper()
	data, err := proto.Marshal(rec)
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{
		Subject: "audit." + rec.GetSource() + ".user." + rec.GetAction(),
		Header: nats.Header{
			mq.HeaderType: {audit.CEType}, mq.HeaderID: {rec.GetId()}, mq.HeaderTenant: {rec.GetTenantId()},
		},
		Data: data,
	}}
}

// newConsumerUnderTest 返回处理器与 mock：事务直接执行，副本 ID 固定。
func newConsumerUnderTest(t *testing.T) (*AuditConsumer, *mock.MockAuditLogWriter, *mock.MockAuditMetrics) {
	t.Helper()
	ctrl := gomock.NewController(t)
	logs, metrics := mock.NewMockAuditLogWriter(ctrl), mock.NewMockAuditMetrics(ctrl)
	ingest := biz.NewAuditIngest(snapshotTx{}, logs, metrics, clock.NewFake(consumerNow), audit.MirrorID,
		biz.AuditIngestConfig{MaxAge: 30 * 24 * time.Hour, MaxFutureSkew: 5 * time.Minute})
	return NewAuditConsumer(ingest), logs, metrics
}

// handleOne 处理只有一条消息的批次。
func handleOne(t *testing.T, c *AuditConsumer, d *mq.Delivery) error {
	t.Helper()
	errs := c.HandleBatch(t.Context(), []*mq.Delivery{d})
	require.Len(t, errs, 1)
	return errs[0]
}

func TestAuditConsumerConverts(t *testing.T) {
	t.Parallel()
	c, logs, metrics := newConsumerUnderTest(t)
	pb := consumerRecord()
	var got *biz.AuditRecord
	logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, r *biz.AuditRecord) (bool, error) {
			got = r
			return true, nil
		})
	metrics.EXPECT().AuditRecord(biz.AuditIngestInserted)

	require.NoError(t, handleOne(t, c, consumerDelivery(t, pb)))
	require.NotNil(t, got)
	assert.Equal(t, pb.GetId(), got.ID.String())
	assert.Equal(t, consumerTenant, got.TenantID)
	assert.Equal(t, consumerTenant, got.ActorTenantID)
	assert.Equal(t, biz.AuditActorApp, got.ActorType)
	assert.Equal(t, "app-1", got.ActorID)
	assert.Equal(t, "App", got.ActorDisplayName)
	assert.Empty(t, got.SessionID)
	assert.Equal(t, pb.GetMethod(), got.Method)
	assert.Equal(t, pb.GetPermission(), got.Permission)
	assert.Equal(t, "updated", got.Action)
	assert.Equal(t, "iam.iot/User", got.ResourceType)
	assert.Equal(t, "users/u-1", got.ResourceName)
	assert.Nil(t, got.OldValue, "缺失的前值为 NULL")
	assert.JSONEq(t, `{"display_name":"Bob","n":2}`, string(got.NewValue))
	assert.Equal(t, []string{"display_name"}, got.ChangedFields)
	assert.True(t, got.Truncated)
	assert.Equal(t, biz.LogResultSucceeded, got.Result, "RESULT_UNSPECIFIED 按成功处理")
	assert.Equal(t, "req-1", got.RequestID)
	assert.Equal(t, pb.GetTraceId(), got.TraceID)
	assert.Equal(t, netip.MustParseAddr("2001:db8::1"), got.ClientIP)
	assert.True(t, got.CreatedAt.Equal(consumerOccur))
	assert.Equal(t, consumerNow, got.ReceivedAt)
}

func TestAuditRecordFromProtoMappings(t *testing.T) {
	t.Parallel()
	for pt, want := range map[commonv1.PrincipalType]biz.AuditActorType{
		commonv1.PrincipalType_PRINCIPAL_TYPE_UNSPECIFIED: biz.AuditActorUnspecified,
		commonv1.PrincipalType_PRINCIPAL_TYPE_USER:        biz.AuditActorUser,
		commonv1.PrincipalType_PRINCIPAL_TYPE_APP:         biz.AuditActorApp,
		commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE:     biz.AuditActorService,
		commonv1.PrincipalType_PRINCIPAL_TYPE_DEVICE:      biz.AuditActorDevice,
	} {
		pb := consumerRecord()
		pb.Actor.Type = pt
		r, err := auditRecordFromProto(pb)
		require.NoError(t, err)
		assert.Equal(t, want, r.ActorType, pt.String())
	}
	for res, want := range map[eventv1.AuditRecord_Result]biz.LogResult{
		eventv1.AuditRecord_RESULT_UNSPECIFIED: biz.LogResultSucceeded,
		eventv1.AuditRecord_RESULT_SUCCEEDED:   biz.LogResultSucceeded,
		eventv1.AuditRecord_RESULT_FAILED:      biz.LogResultFailed,
	} {
		pb := consumerRecord()
		pb.Result = res
		r, err := auditRecordFromProto(pb)
		require.NoError(t, err)
		assert.Equal(t, want, r.Result, res.String())
	}
	// 服务主体：操作者租户、客户端 IP 为空时为零值；IPv4 照常解析。
	pb := consumerRecord()
	pb.ActorTenantId, pb.ClientIp = "", ""
	r, err := auditRecordFromProto(pb)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, r.ActorTenantID)
	assert.False(t, r.ClientIP.IsValid())
	pb.ClientIp = "192.0.2.7"
	r, err = auditRecordFromProto(pb)
	require.NoError(t, err)
	assert.Equal(t, netip.MustParseAddr("192.0.2.7"), r.ClientIP)
}

func TestAuditConsumerRejects(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("x", audit.MaxValueBytes)
	tests := []struct {
		name   string
		mutate func(pb *eventv1.AuditRecord, d *mq.Delivery)
		want   string
	}{
		{"消息体无法解码", func(_ *eventv1.AuditRecord, d *mq.Delivery) { d.Data = []byte{0xff, 0xff} }, "解码"},
		{"id 非法", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.Id = "x" }, "id"},
		{"tenant_id 非法", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.TenantId = "x" }, "tenant_id"},
		{"actor_tenant_id 非法", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.ActorTenantId = "x" }, "actor_tenant_id"},
		{"缺少 actor", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.Actor = nil }, "actor"},
		{"actor.type 未知", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.Actor.Type = 99 }, "actor.type"},
		{"result 未知", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.Result = 9 }, "result"},
		{"缺少 occur_time", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.OccurTime = nil }, "occur_time"},
		{"occur_time 非法", func(pb *eventv1.AuditRecord, _ *mq.Delivery) {
			pb.OccurTime = &timestamppb.Timestamp{Seconds: math.MaxInt64}
		}, "occur_time"},
		{"new_value 超过上限", func(pb *eventv1.AuditRecord, _ *mq.Delivery) {
			pb.NewValue = &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewStringValue(big)}}
		}, "new_value"},
		{"old_value 含 NaN 无法编码为 JSON", func(pb *eventv1.AuditRecord, _ *mq.Delivery) {
			pb.OldValue = &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewNumberValue(math.NaN())}}
		}, "old_value"},
		{"client_ip 非法", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.ClientIp = "1.2.3" }, "client_ip"},
		{"client_ip 带 zone", func(pb *eventv1.AuditRecord, _ *mq.Delivery) { pb.ClientIp = "fe80::1%eth0" }, "client_ip"},
		{"biz 校验失败：tenant 与 ce-tenant 不符", func(_ *eventv1.AuditRecord, d *mq.Delivery) {
			d.Header.Set(mq.HeaderTenant, uuid.NewString())
		}, "ce-tenant"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c, _, metrics := newConsumerUnderTest(t)
			pb := consumerRecord()
			d := consumerDelivery(t, pb)
			// 消息体在 mutate 之后重新编码；mutate 直接改写 d.Data 的用例保留其取值。
			d.Data = nil
			tt.mutate(pb, d)
			if d.Data == nil {
				data, err := proto.Marshal(pb)
				require.NoError(t, err)
				d.Data = data
			}
			metrics.EXPECT().AuditRecord(biz.AuditIngestRejected)

			err := handleOne(t, c, d)
			assert.True(t, mq.IsPermanent(err), "进 DLQ：%v", err)
			require.ErrorIs(t, err, biz.ErrAuditRejected)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

func TestAuditConsumerSkipsAndRetries(t *testing.T) {
	t.Parallel()
	t.Run("ce-type 不是审计记录时跳过", func(t *testing.T) {
		t.Parallel()
		c, _, _ := newConsumerUnderTest(t)
		d := consumerDelivery(t, consumerRecord())
		d.Header.Set(mq.HeaderType, "iot.iam.user.created.v1")
		require.ErrorIs(t, handleOne(t, c, d), mq.ErrSkip)
	})
	t.Run("暂时性错误原样返回（退避重投）", func(t *testing.T) {
		t.Parallel()
		c, logs, _ := newConsumerUnderTest(t)
		boom := errors.New("boom")
		logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).Return(false, boom)
		err := handleOne(t, c, consumerDelivery(t, consumerRecord()))
		require.ErrorIs(t, err, boom)
		assert.False(t, mq.IsPermanent(err))
	})
	t.Run("数据库拒绝映射为永久错误", func(t *testing.T) {
		t.Parallel()
		c, logs, metrics := newConsumerUnderTest(t)
		logs.EXPECT().InsertAuditLog(gomock.Any(), gomock.Any()).
			Return(false, errors.Join(biz.ErrAuditRejected, errors.New("23514")))
		metrics.EXPECT().AuditRecord(biz.AuditIngestRejected)
		err := handleOne(t, c, consumerDelivery(t, consumerRecord()))
		assert.True(t, mq.IsPermanent(err))
	})
}

// TestAuditConsumerBatch 断言一批中跳过与解码失败的消息不影响其余消息，结果与投递等长同序。
func TestAuditConsumerBatch(t *testing.T) {
	t.Parallel()
	c, logs, metrics := newConsumerUnderTest(t)
	skipped := consumerDelivery(t, consumerRecord())
	skipped.Header.Set(mq.HeaderType, "iot.iam.user.created.v1")
	broken := consumerDelivery(t, consumerRecord())
	broken.Data = []byte{0xff, 0xff}
	logs.EXPECT().InsertAuditLogs(gomock.Any(), gomock.Len(2)).Return(2, nil)
	metrics.EXPECT().AuditRecord(biz.AuditIngestInserted).Times(2)
	metrics.EXPECT().AuditRecord(biz.AuditIngestRejected)

	errs := c.HandleBatch(t.Context(), []*mq.Delivery{
		consumerDelivery(t, consumerRecord()), skipped, broken, consumerDelivery(t, consumerRecord()),
	})
	require.Len(t, errs, 4)
	require.NoError(t, errs[0])
	require.ErrorIs(t, errs[1], mq.ErrSkip)
	assert.True(t, mq.IsPermanent(errs[2]))
	require.NoError(t, errs[3])
}
