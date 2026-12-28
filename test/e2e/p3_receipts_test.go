//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/test/internal/subscriptionclient"
)

func p3PullRequest(g *rulev1.SubscriptionGroup, count int32) *rulev1.PullSubscriptionMessagesRequest {
	return &rulev1.PullSubscriptionMessagesRequest{Etag: g.GetEtag(), MaxMessages: count, RequestId: uuid.NewV4().String()}
}

func p3PullDenied(t *testing.T, c *subscriptionclient.Client, g *rulev1.SubscriptionGroup, status int, reason string) {
	t.Helper()
	var page rulev1.PullSubscriptionMessagesResponse
	err := c.Post(probeCtx(t), g.GetName()+":pull", p3PullRequest(g, 1), &page)
	p3AppDenied(t, err, status, reason)
	require.Zero(t, len(page.GetMessages()))
}

func (s p3Subscription) pull(t *testing.T, g *rulev1.SubscriptionGroup, count int32) []*rulev1.SubscriptionDelivery {
	t.Helper()
	var page rulev1.PullSubscriptionMessagesResponse
	req := p3PullRequest(g, count)
	require.NoError(t, s.client.Post(probeCtx(t), g.GetName()+":pull", req, &page))
	require.Equal(t, g.GetGeneration(), page.GetGeneration())
	require.Equal(t, rulev1.PullSubscriptionMessagesResponse_STATE_READY, page.GetState())
	require.EqualValues(t, count, len(page.GetMessages()))
	return page.GetMessages()
}

func p3Receipt(m *rulev1.SubscriptionDelivery) *rulev1.SubscriptionReceipt {
	return &rulev1.SubscriptionReceipt{Position: m.GetPosition(), ReceiptToken: m.GetReceiptToken()}
}

func (s p3Subscription) ack(t *testing.T, g *rulev1.SubscriptionGroup, m *rulev1.SubscriptionDelivery, expected rulev1.SubscriptionReceiptResult_Result, committed int64) {
	t.Helper()
	req := &rulev1.AckSubscriptionMessagesRequest{
		Etag: g.GetEtag(), Generation: g.GetGeneration(), RequestId: uuid.NewV4().String(),
		Receipts: []*rulev1.SubscriptionReceipt{p3Receipt(m)},
	}
	var batch rulev1.SubscriptionReceiptBatch
	require.NoError(t, s.client.Post(probeCtx(t), g.GetName()+":ack", req, &batch))
	require.EqualValues(t, 1, len(batch.GetResults()))
	result := batch.GetResults()[0]
	require.Equal(t, m.GetPosition(), result.GetPosition())
	require.Equal(t, expected, result.GetResult())
	require.Equal(t, g.GetGeneration(), batch.GetGeneration())
	require.Equal(t, committed, batch.GetCommitted())
}

// 只检查温度。上行同时上报的 seq 不属于授权投影，不允许进入拉取消费的业务字节。
func (s p3Subscription) temperatures(t *testing.T, list []*rulev1.SubscriptionDelivery) {
	t.Helper()
	distinct := make(map[string]bool)
	temps := make([]float64, 0, len(list))
	for i, m := range list {
		require.NotEmpty(t, m.GetMessageId())
		require.False(t, distinct[m.GetMessageId()])
		distinct[m.GetMessageId()] = true
		require.EqualValues(t, i+1, m.GetPosition())
		require.EqualValues(t, 1, m.GetDeliveryCount())
		require.Equal(t, s.sub.GetSchemaRevision(), m.GetSchemaRevision())
		require.Equal(t, "application/json", m.GetContentType())
		require.True(t, len(m.GetReceiptToken()) == 43)
		require.True(t, m.GetLeaseExpireTime().AsTime().After(clock.Real().Now()))
		var sample map[string]float64
		require.True(t, json.Unmarshal(m.GetPayload(), &sample) == nil)
		require.Equal(t, 1, len(sample))
		temp, ok := sample["temp"]
		require.True(t, ok)
		temps = append(temps, temp)
	}
	require.ElementsMatch(t, []float64{6.5, 7.5, 8.5}, temps)
}

// 移除一个成员会撤销所有活跃租约。已确认的第二条不得重投，第一条确认后连续游标应推进至第二条。
func (s p3Subscription) narrow(t *testing.T, g *rulev1.SubscriptionGroup, keep string, list []*rulev1.SubscriptionDelivery) {
	t.Helper()
	generation, revision := g.GetGeneration(), g.GetGroupRevision()
	query := url.Values{"updateMask": {"apps"}, "reason": {"收回仅有领取权限的应用"}}
	patch := &rulev1.SubscriptionGroup{Apps: []string{keep}, Etag: g.GetEtag()}
	s.owner.call(t, http.MethodPatch, "/api/v1/"+g.GetName()+"?"+query.Encode(), patch).decodePrivate(t, g)
	require.Equal(t, generation, g.GetGeneration())
	require.Equal(t, revision+1, g.GetGroupRevision())
	require.NotEqual(t, patch.GetEtag(), g.GetEtag())
	require.Equal(t, patch.GetApps(), g.GetApps())
	require.Zero(t, g.GetCommitted())
	require.EqualValues(t, 3, g.GetIssued())
	s.ack(t, g, list[0], rulev1.SubscriptionReceiptResult_RESULT_STALE_RECEIPT, 0)
	s.ack(t, g, list[2], rulev1.SubscriptionReceiptResult_RESULT_STALE_RECEIPT, 0)
	again := s.pull(t, g, 2)
	for i, pos := range []int{0, 2} {
		prior := list[pos]
		require.Equal(t, prior.GetPosition(), again[i].GetPosition())
		require.Equal(t, prior.GetMessageId(), again[i].GetMessageId())
		require.EqualValues(t, 2, again[i].GetDeliveryCount())
		require.True(t, prior.GetReceiptToken() != again[i].GetReceiptToken())
		list[pos] = again[i]
	}
}

// 先确认第二条，连续游标必须等第一条也完成。第三条否定确认后只接受新租约令牌。
func (s p3Subscription) httpReceipts(t *testing.T, g *rulev1.SubscriptionGroup, keep string) []*rulev1.SubscriptionDelivery {
	t.Helper()
	list := s.pull(t, g, 3)
	s.temperatures(t, list)
	s.ack(t, g, list[1], rulev1.SubscriptionReceiptResult_RESULT_ACKED, 0)
	s.ack(t, g, list[1], rulev1.SubscriptionReceiptResult_RESULT_ALREADY_ACKED, 0)
	s.narrow(t, g, keep, list)
	s.ack(t, g, list[0], rulev1.SubscriptionReceiptResult_RESULT_ACKED, 2)
	last := list[2]
	nack := &rulev1.NackSubscriptionMessagesRequest{
		Etag: g.GetEtag(), Generation: g.GetGeneration(), RequestId: uuid.NewV4().String(),
		Receipts: []*rulev1.SubscriptionNack{{
			Position: last.GetPosition(), ReceiptToken: last.GetReceiptToken(),
			Reason: rulev1.SubscriptionNackReason_SUBSCRIPTION_NACK_REASON_BUSY,
		}},
	}
	var batch rulev1.SubscriptionReceiptBatch
	require.NoError(t, s.client.Post(probeCtx(t), g.GetName()+":nack", nack, &batch))
	require.Len(t, batch.GetResults(), 1)
	require.Equal(t, rulev1.SubscriptionReceiptResult_RESULT_REQUEUED, batch.GetResults()[0].GetResult())
	require.EqualValues(t, 2, batch.GetCommitted())
	retry := s.pull(t, g, 1)[0]
	require.Equal(t, last.GetPosition(), retry.GetPosition())
	require.Equal(t, last.GetMessageId(), retry.GetMessageId())
	require.EqualValues(t, 3, retry.GetDeliveryCount())
	require.True(t, last.GetReceiptToken() != retry.GetReceiptToken())
	s.ack(t, g, last, rulev1.SubscriptionReceiptResult_RESULT_STALE_RECEIPT, 2)
	extend := &rulev1.ExtendSubscriptionLeasesRequest{
		Etag: g.GetEtag(), Generation: g.GetGeneration(), RequestId: uuid.NewV4().String(),
		Receipts: []*rulev1.SubscriptionExtension{{Position: retry.GetPosition(), ReceiptToken: retry.GetReceiptToken(), Extension: durationpb.New(10 * time.Second)}},
	}
	require.NoError(t, s.client.Post(probeCtx(t), g.GetName()+":extend", extend, &batch))
	require.Len(t, batch.GetResults(), 1)
	require.Equal(t, rulev1.SubscriptionReceiptResult_RESULT_EXTENDED, batch.GetResults()[0].GetResult())
	require.True(t, batch.GetResults()[0].GetLeaseExpireTime().AsTime().After(retry.GetLeaseExpireTime().AsTime()))
	s.ack(t, g, retry, rulev1.SubscriptionReceiptResult_RESULT_ACKED, 3)
	list[2] = retry
	return list
}

func p3RequireRevoked(t *testing.T, err error) {
	t.Helper()
	closed, ok := errors.AsType[*subscriptionclient.Closed](err)
	require.True(t, ok, "应返回明确的关闭状态，得到 %v", err)
	require.Equal(t, websocket.StatusPolicyViolation, closed.Code)
}

// 同一请求 ID 不得重新披露已签发的票据。票据只允许完成一次握手。
func (s p3Subscription) open(t *testing.T, g *rulev1.SubscriptionGroup) *subscriptionclient.Session {
	t.Helper()
	req := &rulev1.IssueSubscriptionGroupTicketRequest{Etag: g.GetEtag(), RequestId: uuid.NewV4().String()}
	var ticket, duplicate rulev1.IssueSubscriptionGroupTicketResponse
	require.NoError(t, s.client.Post(probeCtx(t), g.GetName()+":issueTicket", req, &ticket))
	require.Equal(t, g.GetGroupRevision(), ticket.GetGroupRevision())
	require.True(t, ticket.GetExpireTime().AsTime().After(clock.Real().Now()))
	p3AppDenied(t, s.client.Post(probeCtx(t), g.GetName()+":issueTicket", req, &duplicate), http.StatusConflict, errorx.ReasonConflict)
	require.True(t, duplicate.GetTicket() == "")
	session, ready, err := s.client.Open(probeCtx(t), g.GetName(), ticket.GetTicket())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, session.Close()) })
	require.Equal(t, g.GetGeneration(), ready.GetGeneration())
	require.Equal(t, g.GetGroupRevision(), ready.GetGroupRevision())
	require.NotEmpty(t, ready.GetSessionId())
	require.True(t, ready.GetExpireTime().AsTime().After(clock.Real().Now()))
	replay, _, err := s.client.Open(probeCtx(t), g.GetName(), ticket.GetTicket())
	if replay != nil {
		require.NoError(t, replay.Close())
	}
	p3RequireRevoked(t, err)
	return session
}

func (s p3Subscription) wsReceipts(t *testing.T, g *rulev1.SubscriptionGroup, original []*rulev1.SubscriptionDelivery) *subscriptionclient.Session {
	t.Helper()
	session := s.open(t, g)
	list := p3WSPull(t, session, g, 3)
	s.temperatures(t, list)
	for i, m := range list {
		require.Equal(t, original[i].GetMessageId(), m.GetMessageId())
		require.True(t, bytes.Equal(original[i].GetPayload(), m.GetPayload()))
		require.Equal(t, original[i].GetEventTime().AsTime(), m.GetEventTime().AsTime())
		require.True(t, original[i].GetReceiptToken() != m.GetReceiptToken())
	}

	// 第一条故意混入另一消费组的收据，同批有效位置应独立成功。断线时第一条仍是未确认状态。
	result := p3WSAck(t, session, g, original[0], list[1], list[2])
	require.Zero(t, result.GetCommitted())
	require.Equal(t, rulev1.SubscriptionReceiptResult_RESULT_STALE_RECEIPT, result.GetResults()[0].GetResult())
	for _, item := range result.GetResults()[1:] {
		require.Equal(t, rulev1.SubscriptionReceiptResult_RESULT_ACKED, item.GetResult())
	}
	require.NoError(t, session.Close())
	expiry := list[0].GetLeaseExpireTime().AsTime()
	require.WithinDuration(t, clock.Real().Now(), expiry, g.GetLeaseDuration().AsDuration()+time.Second)
	p3At(t, expiry.Add(100*time.Millisecond))

	// 重新签票与建连后，不得重复下发已经确认的消息。新租约的令牌要与原令牌区分。
	reconnected := s.open(t, g)
	retry := p3WSPull(t, reconnected, g, 1)[0]
	require.Equal(t, list[0].GetMessageId(), retry.GetMessageId())
	require.Equal(t, list[0].GetPosition(), retry.GetPosition())
	require.True(t, list[0].GetReceiptToken() != retry.GetReceiptToken())
	require.EqualValues(t, 2, retry.GetDeliveryCount())
	result = p3WSAck(t, reconnected, g, list[0])
	require.Zero(t, result.GetCommitted())
	require.Equal(t, rulev1.SubscriptionReceiptResult_RESULT_STALE_RECEIPT, result.GetResults()[0].GetResult())
	result = p3WSAck(t, reconnected, g, retry)
	require.Equal(t, rulev1.SubscriptionReceiptResult_RESULT_ACKED, result.GetResults()[0].GetResult())
	require.EqualValues(t, 3, result.GetCommitted())
	return reconnected
}

func p3WSPull(t *testing.T, session *subscriptionclient.Session, g *rulev1.SubscriptionGroup, count int) []*rulev1.SubscriptionDelivery {
	t.Helper()
	frame, err := session.Call(probeCtx(t), &rulev1.ClientFrame{Operation: &rulev1.ClientFrame_Pull_{Pull: &rulev1.ClientFrame_Pull{MaxMessages: 3}}})
	require.NoError(t, err)
	page := frame.GetMessages()
	require.Equal(t, g.GetGeneration(), page.GetGeneration())
	require.Zero(t, page.GetCommitted())
	require.Equal(t, count, len(page.GetMessages()))
	return page.GetMessages()
}

func p3WSAck(t *testing.T, session *subscriptionclient.Session, g *rulev1.SubscriptionGroup,
	list ...*rulev1.SubscriptionDelivery,
) *rulev1.SubscriptionReceiptBatch {
	t.Helper()
	ack := &rulev1.ClientFrame_Ack{Generation: g.GetGeneration()}
	for _, delivery := range list {
		ack.Receipts = append(ack.Receipts, p3Receipt(delivery))
	}
	frame, err := session.Call(probeCtx(t), &rulev1.ClientFrame{Operation: &rulev1.ClientFrame_Ack_{Ack: ack}})
	require.NoError(t, err)
	result := frame.GetResult()
	require.Equal(t, g.GetGeneration(), result.GetGeneration())
	require.Len(t, result.GetResults(), len(list))
	for i, item := range result.GetResults() {
		require.Equal(t, list[i].GetPosition(), item.GetPosition())
	}
	return result
}

func (s p3Subscription) revoke(t *testing.T, app *iamv1.App, session *subscriptionclient.Session) {
	t.Helper()
	s.owner.p3Post(t, app.GetName()+":disable", &iamv1.DisableAppRequest{Etag: app.GetEtag(), RequestId: uuid.NewV4().String()}, app)
	require.Equal(t, iamv1.App_STATE_DISABLED, app.GetState())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p3RequireRevoked(t, session.WaitClosed(ctx))
}
