//go:build integration

package server

import (
	"context"
	"errors"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TestReplyDuringShutdown 只运行一个 command 副本，入口停止接收新连接后再由设备发布业务应答。
func TestReplyDuringShutdown(t *testing.T) {
	e := startStack(t)
	e.connect(t, 51)
	received := make(chan *eventv1.DownlinkMessage, 1)
	e.serve(t, node, func(ctx context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		select {
		case received <- msg:
		case <-ctx.Done():
		}
		return written()
	})
	ctx, cancel := context.WithTimeout(e.user(t), 9*time.Second)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	request := &commandv1.FetchDevicePropertiesRequest{
		Device: e.set().GetDevice(), RequestId: idgen.NewString(), Timeout: durationpb.New(6 * time.Second),
	}
	type response struct {
		cmd *commandv1.Command
		err error
	}
	done := make(chan response, 1)
	wg.Go(func() {
		cmd, err := e.commands.FetchDeviceProperties(ctx, request)
		done <- response{cmd: cmd, err: err}
	})
	var down *eventv1.DownlinkMessage
	select {
	case down = <-received:
	case r := <-done:
		t.Fatalf("未投递就返回，err=%v", r.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	sent := e.wait(t, "commands/"+down.GetMid(), commandv1.Command_STATE_SENT)
	deadline := sent.GetCreateTime().AsTime().Add(request.GetTimeout().AsDuration())
	e.stopServer()
	// readyz 变为不可用时尚未结束摘流等待。必须等监听器关闭，才能复现原先与消费者同时取消的时序。
	require.Eventually(t, func() bool {
		conn, err := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(ctx, "tcp", e.grpcAddr)
		if err != nil {
			return errors.Is(err, syscall.ECONNREFUSED)
		}
		_ = conn.Close()
		return false
	}, 2*time.Second, 20*time.Millisecond)
	require.NoError(t, e.answer(ctx, down, 200))
	select {
	case r := <-done:
		require.NoError(t, r.err)
		// 截止时还会回查数据库。即使已写入成功，也必须在此前通过通知唤醒原请求。
		require.True(t, clock.Real().Now().Before(deadline), "未在指令截止前收到应答通知")
		require.Equal(t, "commands/"+down.GetMid(), r.cmd.GetName())
		require.Equal(t, commandv1.Command_STATE_SUCCEEDED, r.cmd.GetState())
		require.EqualValues(t, 200, r.cmd.GetReplyCode())
		require.True(t, r.cmd.GetOutput().GetStructValue().GetFields()["light"].GetBoolValue())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
