package data_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/google/go-cmp/cmp"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// connOf 是固定的 NATS 连接来源（nil 表示尚未连接）。
type connOf struct{ c *mq.Conn }

func (c connOf) Conn() (*mq.Conn, bool) { return c.c, c.c != nil }

func TestAuditPublisher(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	conn, err := mq.Connect(ctx, cfg, mq.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(), mq.AuditStream(mq.StreamOptions{})))

	occur := time.Date(2026, 12, 5, 8, 0, 0, 123e6, time.UTC)
	rec := biz.DelegationAuditRecord{
		ID: idgen.NewV7At(occur), OccurTime: occur, TenantID: uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a1"),
		ActorID: "u1", ActorTenantID: "00000000-0000-7000-8000-000000000001", SessionID: "s1",
		Method: "/iot.iam.v1.UserService/GetUser", Permission: "iam:user:read", Action: biz.DelegationAuditAction,
		ResourceType: "/api/v1/{name=users/*}", ResourceName: "users/abc", Succeeded: false, ErrorReason: "NOT_FOUND",
		RequestID: "req-1", TraceID: "abc", ClientIP: "203.0.113.9",
	}
	pub, err := data.NewAuditPublisher(connOf{conn})
	require.NoError(t, err)
	require.NoError(t, pub.PublishDelegationAudit(ctx, rec))

	stream, err := conn.JetStream().Stream(ctx, mq.StreamAudit)
	require.NoError(t, err)
	msg, err := stream.GetLastMsgForSubject(ctx, "audit.apigw.delegation.access")
	require.NoError(t, err)
	assert.Equal(t, rec.ID.String(), msg.Header.Get(mq.HeaderMsgID), "Nats-Msg-Id = 记录 ID")
	assert.Equal(t, rec.ID.String(), msg.Header.Get(mq.HeaderID))
	assert.Equal(t, rec.TenantID.String(), msg.Header.Get(mq.HeaderTenant))
	assert.Equal(t, "iot.audit.record.created.v1", msg.Header.Get(mq.HeaderType))
	var got eventv1.AuditRecord
	require.NoError(t, (&mq.Message{Data: msg.Data}).Unmarshal(&got))
	want := &eventv1.AuditRecord{
		Id: rec.ID.String(), Source: "apigw", TenantId: rec.TenantID.String(),
		Actor:         &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: "u1"},
		ActorTenantId: rec.ActorTenantID, SessionId: "s1", Method: rec.Method, Permission: rec.Permission,
		Action: "access", ResourceType: rec.ResourceType, ResourceName: rec.ResourceName,
		Result: eventv1.AuditRecord_RESULT_FAILED, ErrorReason: "NOT_FOUND", RequestId: "req-1", TraceId: "abc",
		ClientIp: "203.0.113.9", OccurTime: timestamppb.New(occur),
	}
	assert.Empty(t, cmp.Diff(want, &got, protocmp.Transform()))

	// 同一 Nats-Msg-Id 重发由 JetStream 去重
	require.NoError(t, pub.PublishDelegationAudit(ctx, rec))
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), info.State.Msgs)

	// 成功结果
	rec.ID, rec.Succeeded, rec.ErrorReason = idgen.NewV7At(occur), true, ""
	require.NoError(t, pub.PublishDelegationAudit(ctx, rec))
	msg, err = stream.GetLastMsgForSubject(ctx, "audit.apigw.delegation.access")
	require.NoError(t, err)
	require.NoError(t, (&mq.Message{Data: msg.Data}).Unmarshal(&got))
	assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, got.GetResult())
}

func TestAuditPublisherFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pub, err := data.NewAuditPublisher(connOf{})
	require.NoError(t, err)
	require.ErrorIs(t, pub.PublishDelegationAudit(ctx, biz.DelegationAuditRecord{}), data.ErrNATSNotConnected)

	// 没有 AUDIT stream：发布不到 PubAck
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	conn, err := mq.Connect(ctx, cfg, mq.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	pub, err = data.NewAuditPublisher(connOf{conn})
	require.NoError(t, err)
	tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err = pub.PublishDelegationAudit(tctx, biz.DelegationAuditRecord{
		ID: idgen.New(), OccurTime: time.Now(), TenantID: idgen.New(), Action: biz.DelegationAuditAction,
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, jetstream.ErrNoStreamResponse)

	_, err = data.NewAuditPublisher(nil)
	require.Error(t, err)
}
