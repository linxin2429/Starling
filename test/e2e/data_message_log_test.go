//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestAbnormalMessageLogsOverGateway 使用没有开启调试的产品，核对成功的上行与指令应答不留处理记录，被拒绝与重复的报文逐条可查。
func TestAbnormalMessageLogsOverGateway(t *testing.T) {
	_, owner := newGateway(t).tenantAdmin(t)
	s := sdkProduct(t, owner, false)
	require.False(t, s.product.GetRuntime().GetDebugEnabled())
	d, cfg := s.device(t, "abnormal-logs")
	replies, hooks := uplinkReplies(t)
	c, err := device.New(cfg, hooks)
	require.NoError(t, err)
	require.NoError(t, c.HandleService("echo", func(_ context.Context, req device.ServiceCall) (any, error) {
		return req.Params, nil
	}))
	start := clock.Real().Now().Add(-time.Second)
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	s.checkDataConnection(t, d, start)

	command := s.invoke(t, d, "echo", map[string]any{"n": 29})
	s.success(t, command)
	now := clock.Real().Now().Truncate(time.Millisecond)
	sample := dataPoint{at: now, seq: 83, v1: 6.5}
	accepted := batchUplink(t, d, sample, 29)
	accepted.send(t, c, replies, alink.CodeOK)
	s.checkDataLatest(t, d, sample)
	s.events(t, d, now.Add(-time.Second), "29")
	// 数据落库后依次发送重复与被拒绝的报文。同一设备的追踪在同一分区内按发布次序写入，被拒绝报文的记录可见时，
	// 前面的成功报文若有记录也已经可见，因此不需要等待固定时长。
	accepted.send(t, c, replies, alink.CodeOK)
	rejected := newUplink(t, d, topic.KindPropertyPost, now, `{"v1":"text"}`)
	rejected.send(t, c, replies, alink.CodePropertyType)

	q := dataRange(start, clock.Real().Now().Add(time.Minute))
	path := "/api/v1/" + d.GetName()
	var messages datav1.ListMessageLogsResponse
	var repeat, reject *datav1.MessageLog
	s.poll(t, path+"/messageLogs?"+q.Encode(), &messages, func() bool {
		repeat, reject = nil, nil
		for _, row := range messages.GetMessageLogs() {
			switch {
			case row.GetDeviceMessageId() == rejected.id:
				reject = row
			case row.GetDeviceMessageId() == accepted.id && row.GetDuplicate():
				repeat = row
			}
		}
		return repeat != nil && reject != nil
	})
	for _, row := range messages.GetMessageLogs() {
		require.True(t, row.GetDuplicate() || row.GetCode() != int32(alink.CodeOK), "成功报文留下了处理记录：%s", row)
	}
	checkRejected(t, rejected, reject)
	checkRepeated(t, accepted, repeat)
	s.checkBareTraces(t, d, strings.TrimPrefix(command.GetName(), "commands/"), start)
}

func checkRejected(t *testing.T, up rawUplink, msg *datav1.MessageLog) {
	t.Helper()
	require.Equal(t, up.topic, msg.GetTopic())
	require.EqualValues(t, alink.CodePropertyType, msg.GetCode())
	require.NotEmpty(t, msg.GetReason())
	require.False(t, msg.GetDuplicate())
	require.False(t, msg.GetSimulated())
	require.Zero(t, msg.GetEventCount())
	require.Equal(t, up.body, msg.GetPayload())
}

func checkRepeated(t *testing.T, up rawUplink, msg *datav1.MessageLog) {
	t.Helper()
	require.Equal(t, up.topic, msg.GetTopic())
	require.EqualValues(t, alink.CodeOK, msg.GetCode())
	require.False(t, msg.GetSimulated())
	require.Zero(t, msg.GetEventCount())
	require.EqualValues(t, len(up.body), msg.GetPayloadSizeBytes())
	require.Empty(t, msg.GetPayload(), "没有开启调试时，重复报文只保存元数据")
}

// checkBareTraces 核对来源报文没有处理记录时，事件 mid 只返回事件，指令 mid 只返回指令流水。
func (s *sdkTestProduct) checkBareTraces(t *testing.T, d *devicev1.Device, command string, start time.Time) {
	t.Helper()
	q := dataRange(start, clock.Real().Now().Add(time.Minute))
	var events datav1.ListEventLogsResponse
	s.owner.call(t, http.MethodGet, "/api/v1/"+d.GetName()+"/eventLogs?"+q.Encode(), nil).decode(t, &events)
	require.Len(t, events.GetEventLogs(), 1)
	event := events.GetEventLogs()[0]
	var trace datav1.MessageTrace
	s.owner.call(t, http.MethodGet, "/api/v1/messageTraces/"+event.GetMid(), nil).decode(t, &trace)
	require.Equal(t, d.GetName(), trace.GetDevice())
	require.Empty(t, trace.GetMessageLogs())
	require.Len(t, trace.GetEventLogs(), 1)
	require.Empty(t, cmp.Diff(event, trace.GetEventLogs()[0], protocmp.Transform()))

	s.poll(t, "/api/v1/messageTraces/"+command, &trace, func() bool {
		return trace.GetCommandLog().GetState() == datav1.CommandLog_STATE_SUCCEEDED
	})
	require.Equal(t, d.GetName(), trace.GetDevice())
	require.EqualValues(t, alink.CodeOK, trace.GetCommandLog().GetReplyCode())
	require.JSONEq(t, `{"n":29}`, trace.GetCommandLog().GetOutputJson())
	// 平台收到多条应答时，只有重复的应答留下记录。
	for _, row := range trace.GetMessageLogs() {
		require.True(t, row.GetDuplicate(), "成功应答留下了处理记录：%s", row)
	}
}
