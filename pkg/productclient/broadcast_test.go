package productclient

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// changedEvent 返回 product outbox 格式的 product.changed 消息体（DomainEvent + ProductChangedPayload）。
func changedEvent(t *testing.T, aggregateID string, p *productv1.ProductChangedPayload) []byte {
	t.Helper()
	body, err := anypb.New(p)
	require.NoError(t, err)
	data, err := proto.Marshal(&eventv1.DomainEvent{
		Id: "e1", TenantId: tenantA.String(), Source: "/iot/product", AggregateType: "product",
		AggregateId: aggregateID, AggregateVersion: p.GetRevision(), Payload: body,
	})
	require.NoError(t, err)
	return data
}

func changedMessage(t *testing.T, ceType, aggregateID string, p *productv1.ProductChangedPayload) *mq.Message {
	t.Helper()
	h := nats.Header{}
	h.Set(mq.HeaderType, ceType)
	h.Set(mq.HeaderTenant, tenantA.String())
	return &mq.Message{Subject: SubjectProductChanged, Header: h, Data: changedEvent(t, aggregateID, p)}
}

func TestChangedHandler(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	h := NewChangedHandler(e.cache)
	assert.Equal(t, SubjectProductChanged, h.Subject())
	e.res.returns(keyA, cfgAt(3), cfgAt(4))
	e.res.returns(idKeyA, cfgAt(3), cfgAt(4))
	assert.Equal(t, int64(3), e.revision(t, keyA))
	assert.Equal(t, int64(3), e.revision(t, idKeyA))

	payload := func(revision int64) *productv1.ProductChangedPayload {
		return &productv1.ProductChangedPayload{
			ProductKey: pkA, Revision: revision, Change: changeUpdated, ThingModelVersion: 1,
		}
	}
	ctx := context.Background()
	require.NoError(t, h.Handle(ctx, changedMessage(t, TypeProductChanged, productA.String(), payload(4))))
	assert.Equal(t, int64(4), e.revision(t, keyA), "按 productKey 的条目失效")
	assert.Equal(t, int64(4), e.revision(t, idKeyA), "按（租户, 产品 ID）的条目失效")
	require.ErrorIs(t, h.Handle(ctx, changedMessage(t, TypeProductChanged, productA.String(), payload(4))),
		broadcast.ErrIgnored, "revision 未变大")

	invalid := map[string]*mq.Message{
		"ce-type 不符":      changedMessage(t, "iot.product.other.v1", productA.String(), payload(5)),
		"aggregate_id 非法": changedMessage(t, TypeProductChanged, "not-a-uuid", payload(5)),
		"缺少 product_key":  changedMessage(t, TypeProductChanged, productA.String(), &productv1.ProductChangedPayload{Revision: 5}),
		"revision 不是正数":   changedMessage(t, TypeProductChanged, productA.String(), payload(0)),
	}
	badTenant := changedMessage(t, TypeProductChanged, productA.String(), payload(5))
	ev := &eventv1.DomainEvent{}
	require.NoError(t, proto.Unmarshal(badTenant.Data, ev))
	ev.TenantId = "tenant-x"
	badTenant.Data, _ = proto.Marshal(ev)
	badTenant.Header.Set(mq.HeaderTenant, "tenant-x")
	invalid["租户 ID 非法"] = badTenant
	for name, m := range invalid {
		err := h.Handle(ctx, m)
		require.Error(t, err, name)
		assert.NotErrorIs(t, err, broadcast.ErrIgnored, name)
	}
	assert.Equal(t, int64(4), e.revision(t, keyA), "非法消息不影响缓存")

	// Reset 只标记待复核：条目照常命中，已观测 revision 保留
	h.Reset()
	assert.Equal(t, int64(4), e.revision(t, keyA))
	require.ErrorIs(t, h.Handle(ctx, changedMessage(t, TypeProductChanged, productA.String(), payload(4))),
		broadcast.ErrIgnored, "重置后已观测 revision 仍在")
	key, ok := e.cache.nextPending()
	require.True(t, ok)
	assert.Contains(t, []Key{keyA, idKeyA}, key)
}

// TestBroadcastComponent 经 NATS 走通订阅组件：组件名与指标契约、收到广播后失效缓存、订阅确认后标记待复核。
func TestBroadcastComponent(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, err := NewBroadcast(nil, logger, nil)
	require.Error(t, err, "需要缓存")

	url := mqtest.RunServer(t)
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(logger))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	pub, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(pub.Close)

	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(3), cfgAt(9))
	assert.Equal(t, int64(3), e.revision(t, keyA))
	reg := prometheus.NewRegistry()
	b, err := NewBroadcast(conn, logger, e.cache, WithRegisterer(reg))
	require.NoError(t, err)
	assert.Equal(t, "product-broadcast", b.Name())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	// 订阅经服务器确认后 Reset：已有条目标记待复核
	require.Eventually(t, func() bool {
		e.cache.mu.Lock()
		defer e.cache.mu.Unlock()
		return e.cache.generation == 1
	}, 5*time.Second, 10*time.Millisecond)

	msg := nats.NewMsg(SubjectProductChanged)
	msg.Header.Set(mq.HeaderType, TypeProductChanged)
	msg.Header.Set(mq.HeaderTenant, tenantA.String())
	msg.Data = changedEvent(t, productA.String(), &productv1.ProductChangedPayload{
		ProductKey: pkA, Revision: 9, Change: changeUpdated,
	})
	require.NoError(t, pub.PublishMsg(msg))
	require.NoError(t, pub.Flush())
	require.Eventually(t, func() bool { return e.revision(t, keyA) == 9 }, 5*time.Second, 10*time.Millisecond)

	help := map[string]string{}
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		help[mf.GetName()] = mf.GetHelp()
	}
	assert.Equal(t, "product 缓存失效广播的处理次数，result 为 applied / ignored / invalid。",
		help["iot_productclient_broadcast_messages_total"])
}
