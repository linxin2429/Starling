//go:build spike

package mqttspike

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	"github.com/dengxinlin/iot-platform/pkg/mq"
)

// 下行用例的规模：设备 Receive Maximum 为 10。
const (
	downlinkCount  = 200
	downlinkWindow = 10
)

// TestSpikeDownlinkReceipts 在真实的 NATS 上验证 QoS1 下行的「已送达」回执，并量化 mochi 报文标识符冲突的影响。
// 设备采用常见的「先回复、后确认」写法：收到指令后先以 QoS1 发布应答，再回 PUBACK。客户端与服务端的报文标识符
// 都是递增计数器，计数器对齐时（本用例刻意对齐，长连接上计数器回绕后必然周期性对齐）每条应答都与在途指令同号。
//   - 规避开启：每条下行恰好一个回执，且都在设备确认之后；
//   - 规避关闭：每次冲突产生一个提前的错误回执、设备真正的确认被忽略、发送配额泄漏 1。配额泄漏到 0 后
//     mochi 只暂存后续下行（配额永远不会恢复，暂存报文也永远等不到写出时机），原型撤回暂存报文并回 ERROR，下行停滞。
func TestSpikeDownlinkReceipts(t *testing.T) {
	lines := []string{
		"| 冲突规避 | 计划下行 | 已投递（WRITTEN） | 回执 | 提前（错误）回执 | 报文标识符冲突 | 配额停滞 |",
		"|---|---|---|---|---|---|---|",
	}
	for _, guard := range []bool{true, false} {
		t.Run(fmt.Sprintf("guard=%t", guard), func(t *testing.T) {
			e := newSpikeEnv(t)
			var got receipts
			n := e.startNode(t, Config{Node: "a", DisableCollisionGuard: !guard}, "", got.add)
			vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{receiveMaximum: downlinkWindow, manualAck: true})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1)) // 客户端报文标识符 1
			require.NoError(t, err)
			r := replyBeforeAck(t, e, n, vc, &got, guard)

			st := n.Stats()
			if guard {
				assert.Equal(t, downlinkCount, r.written)
				assert.Zero(t, r.early)
				assert.Zero(t, st.QuotaStalls)
				assert.Equal(t, int64(downlinkCount), st.Collisions)
			} else {
				assert.Equal(t, downlinkWindow, r.written, "泄漏 %d 次后配额耗尽", downlinkWindow)
				assert.Equal(t, downlinkWindow, r.early)
				assert.Equal(t, int64(1), st.QuotaStalls)
			}
			lines = append(lines, fmt.Sprintf("| %t | %d | %d | %d | %d | %d | %d |", guard, downlinkCount,
				r.written, len(got.mids())-1, r.early, st.Collisions, st.QuotaStalls))
		})
	}
	spikeReport.section(t, "QoS1 下行回执（OnQosComplete）与报文标识符冲突", lines)
}

type replyResult struct {
	written int // WRITTEN 的指令数
	early   int // 设备确认之前就产生的回执数
}

// replyBeforeAck 先投递并确认一条对齐用的下行（服务端报文标识符 1），然后逐条投递指令；设备收到指令后先发布 QoS1
// 应答（与指令同号），再确认指令。投递返回非 WRITTEN（配额耗尽）时停止。
func replyBeforeAck(t *testing.T, e *env, n *Node, vc *v5Client, got *receipts, guard bool) replyResult {
	t.Helper()
	pub := mq.NewPublisher(e.connect(t, e.natsURL), mq.PublisherOptions{Service: "command"})
	var r replyResult
	for i := -1; i < downlinkCount; i++ {
		mid := "cmd-" + strconv.Itoa(i)
		ack := requestDownlink(t, pub, n.ID(), mid)
		if ack.GetResult() != eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN {
			require.Equal(t, DetailSendQuotaExhausted, ack.GetDetail())
			return r
		}
		require.Eventually(t, func() bool { return len(vc.receivedCopy()) == i+2 }, waitFor, tick)
		cmd := vc.receivedCopy()[i+1]
		if i >= 0 {
			r.written++
			ctx, cancel := context.WithTimeout(context.Background(), waitFor)
			_, err := vc.Publish(ctx, &paho.Publish{Topic: postTopic("pk.dn") + "_reply", QoS: 1, Payload: payload(mid, 0)})
			cancel()
			require.NoError(t, err)
			if slices.Contains(got.mids(), mid) {
				r.early++
			}
		}
		require.NoError(t, vc.Ack(cmd))
		if guard || i < 0 {
			require.Eventually(t, func() bool { return slices.Contains(got.mids(), mid) }, waitFor, tick)
		}
	}
	return r
}

func requestDownlink(t *testing.T, pub *mq.Publisher, node, mid string) *eventv1.DeliveryAck {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	resp, err := pub.Request(ctx, mq.Event{
		Subject: mq.DownSubject(node), Type: typeDownlink,
		Payload: downlink(mid, "pk.dn", 1),
	})
	require.NoError(t, err)
	var ack eventv1.DeliveryAck
	require.NoError(t, resp.Unmarshal(&ack))
	return &ack
}
