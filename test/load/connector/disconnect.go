package connector

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Bus 直连已通过 pipeline.Prepare 校验的本机压测项目。所有权归调用方。
func Bus() (*nats.Conn, error) {
	if os.Getenv("IOT_TEST_SUITE") != "load" {
		return nil, errors.New("只允许访问独立压测项目的消息总线")
	}
	port, err := Port("IOT_NATS_PORT", 4222)
	if err != nil {
		return nil, err
	}
	return nats.Connect("nats://127.0.0.1:"+port,
		nats.IgnoreDiscoveredServers(), nats.NoReconnect(), nats.Name("connector-acceptance"),
		nats.UserInfo("iotctl", os.Getenv("IOT_NATS_IOTCTL_PASSWORD")))
}

// Disconnects 通过 Core 订阅观察指定节点的全部下线信封，不参与 UPLINK 的消费和确认。
// 同一设备与 epoch 的重发只计一次。持久化是否成功仍须结合回收指标或客户端确认判断。
type Disconnects struct {
	mu           sync.Mutex
	node, reason string
	devices      map[string]int64
	missing      int
	err          error
}

// WatchDisconnects 为一组设备登记观察，返回时订阅已经生效。检查结束后由调用方关闭专用连接。
func WatchDisconnects(ctx context.Context, nc *nats.Conn, node, reason string, ds []Device) (*Disconnects, error) {
	observer := newDisconnects(node, reason, ds)
	if _, err := nc.Subscribe("iot.up.*", observer.receive); err != nil {
		return nil, err
	}
	ready, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := nc.FlushWithContext(ready); err != nil {
		return nil, err
	}
	return observer, nil
}

func newDisconnects(node, reason string, ds []Device) *Disconnects {
	byDevice := make(map[string]int64, len(ds))
	for _, d := range ds {
		byDevice[d.ID()] = 0
	}
	return &Disconnects{node: node, reason: reason, devices: byDevice, missing: len(ds)}
}

func (o *Disconnects) receive(msg *nats.Msg) {
	var env eventv1.UplinkEnvelope
	err := proto.Unmarshal(msg.Data, &env)
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return
	}
	if err != nil {
		o.err = err
		return
	}
	if env.GetNode() != o.node || env.GetKind() != eventv1.UplinkKind_UPLINK_KIND_DISCONNECT {
		return
	}
	id := env.GetProductKey() + "." + env.GetDeviceName()
	mid := env.GetMid()
	previous, ok := o.devices[id]
	switch {
	case !ok:
		o.err = fmt.Errorf("节点 %s 出现未登记设备的下线信封", o.node)
	case env.GetReason() != o.reason:
		o.err = fmt.Errorf("设备 %s 的下线原因 %q，期望 %q", id, env.GetReason(), o.reason)
	case !validMid(mid, msg.Header) || env.GetEpoch() <= 0:
		o.err = fmt.Errorf("设备 %s 的下线 mid 或 epoch 无效", id)
	case previous == 0:
		o.devices[id] = env.GetEpoch()
		o.missing--
	case previous != env.GetEpoch():
		o.err = fmt.Errorf("设备 %s 收到多个不同 epoch 的下线信封", id)
	}
}

func validMid(mid string, headers nats.Header) bool {
	_, err := idgen.Parse(mid)
	return err == nil && headers.Get(nats.MsgIdHdr) == mid && headers.Get(mq.HeaderID) == mid
}

// Check 只在每台设备都收到一种正确的下线原因、且没有额外下线时成功。
func (o *Disconnects) Check() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return o.err
	}
	if o.missing != 0 {
		return fmt.Errorf("节点 %s 仍缺少 %d 个 %s 下线信封", o.node, o.missing, o.reason)
	}
	return nil
}
