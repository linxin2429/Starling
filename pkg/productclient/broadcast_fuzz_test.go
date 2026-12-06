package productclient

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

// FuzzChangedHandler 以任意的 ce-type、ce-tenant 与消息体调用广播处理器：不 panic；被拒的消息不改变已观测 revision，
// 接受的消息恰好记录产品的两种键。
func FuzzChangedHandler(f *testing.F) {
	body, err := anypb.New(&productv1.ProductChangedPayload{ProductKey: pkA, Revision: 3, Change: changeUpdated})
	require.NoError(f, err)
	valid, err := proto.Marshal(&eventv1.DomainEvent{
		TenantId: tenantA.String(), AggregateId: productA.String(), AggregateVersion: 3, Payload: body,
	})
	require.NoError(f, err)
	f.Add(TypeProductChanged, tenantA.String(), valid)
	f.Add(TypeProductChanged, tenantA.String(), valid[:len(valid)/2])
	f.Add(TypeProductChanged, "", []byte{0xff, 0x01})
	f.Add("iot.product.other.v1", tenantA.String(), valid)
	f.Fuzz(func(t *testing.T, ceType, tenant string, data []byte) {
		c, err := NewCache(newFakeResolver(), DefaultOptions())
		require.NoError(t, err)
		h := nats.Header{}
		h.Set(mq.HeaderType, ceType)
		h.Set(mq.HeaderTenant, tenant)
		err = NewChangedHandler(c).Handle(context.Background(),
			&mq.Message{Subject: SubjectProductChanged, Header: h, Data: data})
		c.mu.Lock()
		n := c.observed.len()
		c.mu.Unlock()
		if err != nil {
			assert.Zero(t, n, "被拒的消息不改变已观测 revision")
			return
		}
		assert.Equal(t, 2, n, "按 productKey 与（租户, 产品 ID）各记录一次")
	})
}
