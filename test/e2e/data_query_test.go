//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/topic"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestDataQueriesOverGateway 只使用设备 SDK 与北向 REST，核对同一台设备的历史、聚合、上行和指令追踪。
// 产品开启调试，成功的上行与指令应答都有处理记录。没有开启调试的产品见 TestAbnormalMessageLogsOverGateway。
func TestDataQueriesOverGateway(t *testing.T) {
	g := newGateway(t)
	_, owner := g.tenantAdmin(t)
	_, outsider := g.tenantAdmin(t)
	s := sdkDebugProduct(t, owner)
	d, cfg := s.device(t, "data-query")
	c, err := device.New(cfg)
	require.NoError(t, err)
	require.NoError(t, c.HandleService("echo", func(_ context.Context, req device.ServiceCall) (any, error) {
		return req.Params, nil
	}))
	beforeConnect := clock.Real().Now().Add(-time.Second)
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	// 先核对建连及其状态事件，也确认新租户的时序库路由已经生效。
	conn := s.checkDataConnection(t, d, beforeConnect)

	// 取已结束的 UTC 分钟。前两点同窗，中间一窗留空，最后一点恰好落在第三窗左边界。
	// seq 使用超出 double 精确表示范围的 long，确保最新值与时序查询都能无损返回。
	start := clock.Real().Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	points := []dataPoint{
		{start, 1<<53 + 1, 11.5},
		{start.Add(10 * time.Second), 1<<53 + 2, 13.5},
		{start.Add(30 * time.Second), 1<<53 + 3, 24.5},
	}
	up := s.checkDataUplink(t, c, d, points)
	cmd := s.checkDataCommand(t, d)
	s.checkDataLatest(t, d, points[len(points)-1])
	history := s.checkDataHistory(t, d, points)
	aggregate := s.checkDataAggregate(t, d, start)

	// 新租户的存储档位异步可见。先用不存在的 mid 等待该租户能查询，再直接检查已有资源的隔离。
	g.eventually(t, sdkWait, "/api/v1/messageTraces/"+idgen.NewString(), outsider.auth,
		http.StatusNotFound, "MESSAGE_TRACE_NOT_FOUND")
	// 此设备没有上报设备日志、执行任务或改变固件版本。空页也须通过对象权限核对。
	q := dataRange(start, clock.Real().Now().Add(time.Minute))
	for suffix, page := range map[string]proto.Message{
		"deviceLogs": new(datav1.ListDeviceLogsResponse),
		"jobLogs":    new(datav1.ListJobLogsResponse),
		"otaLogs":    new(datav1.ListOtaLogsResponse),
	} {
		path := "/api/v1/" + d.GetName() + "/" + suffix + "?" + q.Encode()
		owner.call(t, http.MethodGet, path, nil).decode(t, page)
		require.Zero(t, proto.Size(page), suffix)
		resp := outsider.call(t, http.MethodGet, path, nil)
		require.Equal(t, http.StatusNotFound, resp.status, suffix)
		require.Equal(t, "DATA_DEVICE_NOT_FOUND", resp.body.Reason, suffix)
	}
	for _, filter := range []string{"module", "code"} {
		path := "/api/v1/" + d.GetName() + "/deviceLogs?" + q.Encode() + "&" + filter + "=a%00b"
		resp := owner.call(t, http.MethodGet, path, nil)
		require.Equal(t, http.StatusBadRequest, resp.status, filter)
		require.Equal(t, "INVALID_ARGUMENT", resp.body.Reason, filter)
	}
	for _, tc := range []struct {
		reason string
		paths  []string
	}{
		{"MESSAGE_TRACE_NOT_FOUND", []string{"/api/v1/" + up, "/api/v1/" + cmd, "/api/v1/" + conn}},
		{"DATA_DEVICE_NOT_FOUND", []string{"/api/v1/" + d.GetName() + "/latestProperties", history, aggregate}},
	} {
		for _, path := range tc.paths {
			resp := outsider.call(t, http.MethodGet, path, nil)
			require.Equal(t, http.StatusNotFound, resp.status, "%s 返回 %s", path, resp.raw)
			require.Equal(t, tc.reason, resp.body.Reason, resp.raw)
		}
	}
}

type dataPoint struct {
	at  time.Time
	seq int64
	v1  float64
}

func dataRange(start, end time.Time) url.Values {
	return url.Values{
		"startTime": {start.UTC().Format(time.RFC3339Nano)},
		"endTime":   {end.UTC().Format(time.RFC3339Nano)},
	}
}

// 查询报文 ID 和按 mid 取全链路共用一个截止时间，避免两次轮询各放宽 5 秒。
func (p tenantAPI) awaitData(ctx context.Context, t *testing.T, path string, dst proto.Message, ready func() bool) {
	t.Helper()
	tick := clock.Real().NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		resp, err := p.g.tryCall(ctx, http.MethodGet, path, nil, p.auth)
		require.NoError(t, err)
		if resp.status == http.StatusOK {
			resp.decode(t, dst)
			if ready() {
				return
			}
		} else if resp.body.Reason != "MESSAGE_TRACE_NOT_FOUND" && resp.status != http.StatusServiceUnavailable {
			t.Fatalf("查询 %s 失败，HTTP %d，%s", path, resp.status, resp.raw)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待 %s 超时，最后响应为 %s", path, resp.raw)
		case <-tick.C():
		}
	}
}

func (s *sdkTestProduct) checkDataUplink(t *testing.T, c *device.Client, d *devicev1.Device, points []dataPoint) string {
	t.Helper()
	batch := device.NewBatch()
	for _, pt := range points {
		batch.AddProperties(pt.at, device.Properties{"seq": pt.seq, "v1": pt.v1})
	}
	eventTime := points[0].at.Add(31 * time.Second)
	batch.AddEvent(eventTime, "sample", map[string]int{"n": 31})
	send, finish := context.WithTimeout(t.Context(), sdkWait)
	defer finish()
	receipt, err := c.ReportBatch(send, batch)
	require.NoError(t, err)
	require.True(t, receipt.Committed)
	require.NotNil(t, receipt.Reply)
	require.NotEmpty(t, receipt.ID)
	require.Equal(t, receipt.ID, receipt.Reply.ID)
	require.EqualValues(t, 200, receipt.Reply.Code)

	const limit = 5 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	q := dataRange(points[0].at, clock.Real().Now().Add(time.Minute))
	var messages datav1.ListMessageLogsResponse
	var msg *datav1.MessageLog
	s.owner.awaitData(ctx, t, "/api/v1/"+d.GetName()+"/messageLogs?"+q.Encode(), &messages, func() bool {
		for _, row := range messages.GetMessageLogs() {
			if row.GetDeviceMessageId() == receipt.ID && !row.GetDuplicate() {
				msg = row
				return true
			}
		}
		return false
	})
	require.Equal(t, "thing.batch.post", msg.GetMethod())
	require.Equal(t, topic.Build(topic.KindBatchPost, d.GetProductKey(), d.GetDeviceName(), ""), msg.GetTopic())
	require.EqualValues(t, len(points)+1, msg.GetEventCount())
	checkDataMessage(t, msg)
	mid, err := idgen.Parse(msg.GetMid())
	require.NoError(t, err)
	var trace datav1.MessageTrace
	path := "/api/v1/messageTraces/" + msg.GetMid()
	s.owner.awaitData(ctx, t, path, &trace, func() bool { return len(trace.GetEventLogs()) != 0 })
	// G9 从 processor 完成时起算，包括设备收到应答前的耗时。
	completed := msg.GetReceiveTime().AsTime().Add(msg.GetProcessLatency().AsDuration())
	delay := clock.Real().Since(completed)
	require.GreaterOrEqual(t, delay, time.Duration(0))
	require.LessOrEqual(t, delay, limit)
	require.Equal(t, "messageTraces/"+msg.GetMid(), trace.GetName())
	require.Equal(t, d.GetName(), trace.GetDevice())
	require.Nil(t, trace.GetCommandLog())
	require.Len(t, trace.GetMessageLogs(), 1)
	require.Empty(t, cmp.Diff(msg, trace.GetMessageLogs()[0], protocmp.Transform()))
	require.Len(t, trace.GetEventLogs(), 1)
	event := trace.GetEventLogs()[0]
	require.Equal(t, idgen.Derive(mid, uint32(len(points))).String(), event.GetMid())
	require.Equal(t, "sample", event.GetEventId())
	require.Equal(t, "info", event.GetLevel())
	require.JSONEq(t, `{"n":31}`, event.GetParamsJson())
	require.Equal(t, eventTime, event.GetEventTime().AsTime())
	require.False(t, event.GetEventTimeCorrected())
	require.Equal(t, msg.GetReceiveTime().AsTime(), event.GetReceiveTime().AsTime())
	var reverse datav1.MessageTrace
	s.owner.call(t, http.MethodGet, "/api/v1/messageTraces/"+event.GetMid(), nil).decode(t, &reverse)
	require.Equal(t, "messageTraces/"+event.GetMid(), reverse.GetName())
	require.Empty(t, cmp.Diff(&trace, &reverse, protocmp.Transform(), protocmp.IgnoreFields(&trace, "name")))
	return trace.GetName()
}

// checkDataMessage 核对开启调试的产品留下的成功记录，原文未超过 16 KiB 时完整保存。
func checkDataMessage(t *testing.T, msg *datav1.MessageLog) {
	t.Helper()
	require.NotEmpty(t, msg.GetMid())
	require.NotEmpty(t, msg.GetNode())
	require.Equal(t, "mqtt", msg.GetProtocol())
	require.EqualValues(t, 200, msg.GetCode())
	require.NotNil(t, msg.GetReceiveTime())
	require.NotNil(t, msg.GetProcessLatency())
	require.Positive(t, msg.GetPayloadSizeBytes())
	require.Len(t, msg.GetPayload(), int(msg.GetPayloadSizeBytes()))
	require.False(t, msg.GetSimulated())
	require.False(t, msg.GetDuplicate())
	require.Zero(t, msg.GetDroppedCount())
	require.Empty(t, msg.GetDropped())
}

func (s *sdkTestProduct) checkDataCommand(t *testing.T, d *devicev1.Device) string {
	t.Helper()
	result := s.invoke(t, d, "echo", map[string]any{"n": 23})
	require.Equal(t, commandv1.Command_MODE_SYNC, result.GetMode())
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, result.GetState())
	require.EqualValues(t, 200, result.GetReplyCode())
	mid := strings.TrimPrefix(result.GetName(), "commands/")
	ctx, cancel := context.WithTimeout(t.Context(), sdkWait)
	defer cancel()
	// SDK 以 QoS 1 订阅。业务应答可能先于写出记录或 PUBACK 到达，后两者补记都会递增修订号。
	// 等 command 的 GET 同时具备三项记录，再以此版本检查 cmd_log，避免把中途的成功版本当成最终归档。
	var cmd commandv1.Command
	s.owner.awaitData(ctx, t, "/api/v1/"+result.GetName(), &cmd, func() bool {
		return cmd.GetSentTime() != nil && cmd.GetDeliveredTime() != nil && cmd.GetFinishTime() != nil
	})
	require.Equal(t, result.GetName(), cmd.GetName())
	require.Equal(t, result.GetState(), cmd.GetState())
	require.Equal(t, result.GetReplyCode(), cmd.GetReplyCode())
	require.Empty(t, cmp.Diff(result.GetOutput(), cmd.GetOutput(), protocmp.Transform()))
	require.Equal(t, d.GetName(), cmd.GetDevice())
	require.Equal(t, commandv1.Command_TYPE_SERVICE_INVOKE, cmd.GetType())
	require.Equal(t, commandv1.Command_MODE_SYNC, cmd.GetMode())
	require.Equal(t, "thing.service.echo", cmd.GetMethod())
	require.EqualValues(t, 1, cmd.GetQos())
	require.Positive(t, cmd.GetRevision())
	require.Positive(t, cmd.GetAttempts())
	require.NotNil(t, cmd.GetCreateTime())
	require.False(t, cmd.GetDeliveryUnconfirmed())
	require.Equal(t, map[string]any{"n": float64(23)}, cmd.GetParams().GetStructValue().AsMap())
	require.Equal(t, map[string]any{"n": float64(23)}, cmd.GetOutput().GetStructValue().AsMap())

	var trace datav1.MessageTrace
	var reply *datav1.MessageLog
	s.owner.awaitData(ctx, t, "/api/v1/messageTraces/"+mid, &trace, func() bool {
		if trace.GetCommandLog().GetRevision() != cmd.GetRevision() {
			return false
		}
		for _, row := range trace.GetMessageLogs() {
			if !row.GetDuplicate() {
				reply = row
				return true
			}
		}
		return false
	})
	require.Equal(t, d.GetName(), trace.GetDevice())
	require.Equal(t, "messageTraces/"+mid, trace.GetName())
	log := trace.GetCommandLog()
	require.Equal(t, mid, log.GetMid())
	require.Equal(t, mid, log.GetDeviceMessageId())
	checkCommandArchive(t, &cmd, log)
	// 同一指令可能收到多条应答。每条都必须归属该指令，反查单条报文只返回该报文本身。
	require.LessOrEqual(t, len(trace.GetMessageLogs()), 10)
	for _, row := range trace.GetMessageLogs() {
		require.NotEqual(t, mid, row.GetMid())
		require.Equal(t, mid, row.GetDeviceMessageId())
		require.Equal(t, log.GetMethod(), row.GetMethod())
		require.Equal(t, log.GetTopic()+"_reply", row.GetTopic())
		require.False(t, row.GetSimulated())
	}
	checkDataMessage(t, reply)
	require.EqualValues(t, 1, reply.GetEventCount())
	var reverse datav1.MessageTrace
	s.owner.call(t, http.MethodGet, "/api/v1/messageTraces/"+reply.GetMid(), nil).decode(t, &reverse)
	require.Equal(t, "messageTraces/"+reply.GetMid(), reverse.GetName())
	require.Equal(t, d.GetName(), reverse.GetDevice())
	require.Len(t, reverse.GetMessageLogs(), 1)
	require.Empty(t, cmp.Diff(reply, reverse.GetMessageLogs()[0], protocmp.Transform()))
	require.Empty(t, cmp.Diff(log, reverse.GetCommandLog(), protocmp.Transform()))
	// 验证归档比对期间 command 没有再出现补记。
	final := s.commandRecord(t, result.GetName())
	require.Equal(t, final.GetRevision(), reverse.GetCommandLog().GetRevision())
	require.Empty(t, cmp.Diff(&cmd, final, protocmp.Transform()))
	return trace.GetName()
}

func checkCommandArchive(t *testing.T, cmd *commandv1.Command, log *datav1.CommandLog) {
	t.Helper()
	require.Equal(t, cmd.GetRevision(), log.GetRevision())
	require.Equal(t, cmd.GetState().String(), log.GetState().String())
	require.Equal(t, cmd.GetType().String(), log.GetType().String())
	require.Equal(t, cmd.GetMode().String(), log.GetMode().String())
	require.Equal(t, cmd.GetMethod(), log.GetMethod())
	require.Equal(t, cmd.GetTopic(), log.GetTopic())
	require.Equal(t, cmd.GetQos(), log.GetQos())
	require.Equal(t, cmd.GetReplyCode(), log.GetReplyCode())
	require.Equal(t, cmd.GetReplyMessage(), log.GetReplyMessage())
	require.Equal(t, cmd.GetErrorReason(), log.GetErrorReason())
	require.Equal(t, cmd.GetCreator(), log.GetCreator())
	require.Equal(t, cmd.GetAttempts(), log.GetAttemptCount())
	require.JSONEq(t, `{"n":23}`, log.GetParamsJson())
	require.JSONEq(t, `{"n":23}`, log.GetOutputJson())
	require.Equal(t, cmd.GetCreateTime().AsTime().UnixMilli(), log.GetCreateTime().AsTime().UnixMilli())
	require.Equal(t, cmd.GetSentTime().AsTime().UnixMilli(), log.GetSendTime().AsTime().UnixMilli())
	require.Equal(t, cmd.GetDeliveredTime().AsTime().UnixMilli(), log.GetDeliverTime().AsTime().UnixMilli())
	require.Equal(t, cmd.GetFinishTime().AsTime().UnixMilli(), log.GetFinishTime().AsTime().UnixMilli())
	require.Nil(t, log.GetExpireTime())
}

func (s *sdkTestProduct) checkDataConnection(t *testing.T, d *devicev1.Device, start time.Time) string {
	t.Helper()
	q := dataRange(start, clock.Real().Now().Add(time.Minute))
	var page datav1.ListConnectionLogsResponse
	var conn *datav1.ConnectionLog
	s.poll(t, "/api/v1/"+d.GetName()+"/connectionLogs?"+q.Encode(), &page, func() bool {
		for _, row := range page.GetConnectionLogs() {
			if row.GetKind() == datav1.ConnectionLog_KIND_CONNECTED {
				conn = row
				return true
			}
		}
		return false
	})
	require.Positive(t, conn.GetEpoch())
	require.NotEmpty(t, conn.GetNode())
	name := "messageTraces/" + conn.GetMid()
	var trace datav1.MessageTrace
	s.poll(t, "/api/v1/"+name, &trace, func() bool {
		return trace.GetConnectionLog() != nil && trace.GetStatusLog() != nil
	})
	require.Equal(t, name, trace.GetName())
	require.Equal(t, d.GetName(), trace.GetDevice())
	require.Empty(t, cmp.Diff(conn, trace.GetConnectionLog(), protocmp.Transform()))
	status := trace.GetStatusLog()
	require.Equal(t, conn.GetMid(), status.GetMid())
	require.Equal(t, conn.GetEpoch(), status.GetEpoch())
	require.Equal(t, datav1.StatusLog_STATE_ONLINE, status.GetState())
	require.Equal(t, "connect", status.GetReason())
	require.Equal(t, conn.GetOccurTime().AsTime(), status.GetChangeTime().AsTime())
	return trace.GetName()
}

func (s *sdkTestProduct) checkDataLatest(t *testing.T, d *devicev1.Device, want dataPoint) {
	t.Helper()
	name := d.GetName() + "/latestProperties"
	var latest datav1.LatestProperties
	s.poll(t, "/api/v1/"+name, &latest, func() bool {
		rows := latest.GetSamples()
		return !latest.GetIncomplete() && len(rows) == 2 &&
			rows[0].GetTs() == want.at.UnixMilli() && rows[1].GetTs() == want.at.UnixMilli()
	})
	require.Equal(t, name, latest.GetName())
	seq, value := latest.GetSamples()[0], latest.GetSamples()[1]
	require.Equal(t, "seq", seq.GetPropertyId())
	require.Equal(t, want.seq, seq.GetValue().GetIntValue())
	require.Equal(t, "v1", value.GetPropertyId())
	require.Equal(t, want.v1, value.GetValue().GetDoubleValue())
}

func (s *sdkTestProduct) checkDataHistory(t *testing.T, d *devicev1.Device, points []dataPoint) string {
	t.Helper()
	q := dataRange(points[0].at, points[0].at.Add(45*time.Second))
	q["propertyIds"] = []string{"seq", "v1"}
	q.Set("sortDirection", datav1.SortDirection_SORT_DIRECTION_ASCENDING.String())
	q.Set("pageSize", "2")
	path := "/api/v1/" + d.GetName() + "/propertyRecords?"
	first := path + q.Encode()
	var page datav1.ListPropertyRecordsResponse
	// 三个时刻异步写入。等第一页出现游标，再检查跨页边界，避免把尚未到达的末行当作重复或遗漏。
	s.poll(t, first, &page, func() bool { return page.GetNextPageToken() != "" })
	require.Len(t, page.GetPropertyRecords(), 2)
	q.Set("pageToken", page.GetNextPageToken())
	var last datav1.ListPropertyRecordsResponse
	s.owner.call(t, http.MethodGet, path+q.Encode(), nil).decode(t, &last)
	require.Len(t, last.GetPropertyRecords(), 1)
	require.Empty(t, last.GetNextPageToken())
	for i, row := range slices.Concat(page.GetPropertyRecords(), last.GetPropertyRecords()) {
		require.Equal(t, points[i].at.UnixMilli(), row.GetTs())
		require.Len(t, row.GetValues(), 2)
		require.Equal(t, points[i].seq, row.GetValues()["seq"].GetIntValue())
		require.Equal(t, points[i].v1, row.GetValues()["v1"].GetDoubleValue())
	}
	return first
}

func (s *sdkTestProduct) checkDataAggregate(t *testing.T, d *devicev1.Device, start time.Time) string {
	t.Helper()
	const interval = 15 * time.Second
	q := dataRange(start, start.Add(3*interval))
	q.Set("interval", interval.String())
	q.Set("fill", datav1.AggregatePropertyRecordsRequest_FILL_MODE_PREVIOUS.String())
	q.Set("devices", d.GetName())
	q.Set("propertyPaths", "v1")
	count := datav1.AggregateFunction_AGGREGATE_FUNCTION_COUNT
	avg := datav1.AggregateFunction_AGGREGATE_FUNCTION_AVG
	sum := datav1.AggregateFunction_AGGREGATE_FUNCTION_SUM
	q["functions"] = []string{count.String(), avg.String(), sum.String()}
	path := "/api/v1/" + s.product.GetName() + "/propertyRecords:aggregate?" + q.Encode()
	var agg datav1.AggregatePropertyRecordsResponse
	s.owner.call(t, http.MethodGet, path, nil).decode(t, &agg)
	integer := func(n int64) *datav1.PropertyValue {
		return &datav1.PropertyValue{Value: &datav1.PropertyValue_IntValue{IntValue: n}}
	}
	decimal := func(v float64) *datav1.PropertyValue {
		return &datav1.PropertyValue{Value: &datav1.PropertyValue_DoubleValue{DoubleValue: v}}
	}
	series := func(fn datav1.AggregateFunction, values ...*datav1.PropertyValue) *datav1.PropertySeries {
		out := &datav1.PropertySeries{Device: d.GetName(), PropertyPath: "v1", AggregateFunction: fn}
		for i, v := range values {
			at := start.Add(time.Duration(i) * interval)
			out.Windows = append(out.Windows, &datav1.PropertyWindow{Ts: at.UnixMilli(), Value: v})
		}
		return out
	}
	// COUNT 不参与 PREVIOUS 填充，空窗口必须返回整型 0，不能复制上一窗口的 2。
	want := &datav1.AggregatePropertyRecordsResponse{Series: []*datav1.PropertySeries{
		series(count, integer(2), integer(0), integer(1)),
		series(avg, decimal(12.5), decimal(12.5), decimal(24.5)),
		series(sum, decimal(25), decimal(25), decimal(24.5)),
	}}
	require.Empty(t, cmp.Diff(want, &agg, protocmp.Transform()))
	return path
}
