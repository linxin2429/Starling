//go:build e2e

package e2e

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/httpx"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestCommand 从北向发起请求，在测试进程内通过设备 SDK 接收 MQTT 下行，再回查指令终态。
func TestCommand(t *testing.T) {
	_, owner := newGateway(t).tenantAdmin(t)
	s := sdkProduct(t, owner, false)
	t.Run("设置后主动读取并更新最新值", s.commandProperties)
	t.Run("回放与请求幂等", s.commandIdempotency)
	t.Run("同步业务错误与超时后补记", s.commandTimeout)
	t.Run("离线队列过期、取消与按序补发", s.commandQueue)
	t.Run("自定义下行与跨节点广播", s.commandBroadcast)
	t.Run("透传数字标识", func(t *testing.T) {
		sdkProduct(t, owner, true).commandRaw(t)
	})
}

func commandArgs(t *testing.T, key string, value any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(map[string]any{key: value})
	require.NoError(t, err)
	return s
}

func (s *sdkTestProduct) commandRecord(t *testing.T, name string) *commandv1.Command {
	t.Helper()
	require.True(t, strings.HasPrefix(name, "commands/"), name)
	var out commandv1.Command
	s.owner.call(t, http.MethodGet, "/api/v1/"+name, nil).decode(t, &out)
	require.Equal(t, name, out.GetName())
	return &out
}

func commandMetadata(t *testing.T, r gwReply, reason string) map[string]string {
	t.Helper()
	require.Equal(t, reason, r.body.Reason, r.raw)
	var body struct {
		Details []httpx.ErrorInfoDetail `json:"details"`
	}
	require.NoError(t, json.Unmarshal([]byte(r.raw), &body))
	require.NotEmpty(t, body.Details)
	require.Equal(t, reason, body.Details[0].Reason)
	return body.Details[0].Metadata
}

func (s *sdkTestProduct) commandProperties(t *testing.T) {
	d, cfg := s.device(t, "cmd-properties")
	c, err := device.New(cfg)
	require.NoError(t, err)
	var value atomic.Int64
	require.NoError(t, c.HandlePropertySet(func(_ context.Context, req device.PropertySet) error {
		var n float64
		if err := json.Unmarshal(req.Params["v1"], &n); err != nil {
			return err
		}
		value.Store(int64(n))
		return nil
	}))
	require.NoError(t, c.HandlePropertyGet(func(_ context.Context, ids []string) (map[string]any, error) {
		if len(ids) != 1 || ids[0] != "v1" {
			return nil, device.Error(10101, "unexpected properties")
		}
		return map[string]any{"v1": value.Load()}, nil
	}))
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	set := s.call(t, d, "setProperties", &commandv1.SetDevicePropertiesRequest{
		Properties: commandArgs(t, "v1", 42), RequestId: uuid.NewString(),
	})
	require.Equal(t, commandv1.Command_MODE_ASYNC, set.GetMode())
	s.success(t, set)
	get := s.call(t, d, "fetchProperties", &commandv1.FetchDevicePropertiesRequest{
		PropertyIds: []string{"v1"}, RequestId: uuid.NewString(),
	})
	require.Equal(t, commandv1.Command_MODE_SYNC, get.GetMode())
	require.Equal(t, commandv1.Command_TYPE_PROPERTY_GET, get.GetType())
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, get.GetState())
	require.EqualValues(t, 200, get.GetReplyCode())
	require.Equal(t, float64(42), get.GetOutput().GetStructValue().GetFields()["v1"].GetNumberValue())
	s.latest(t, d, 42)
	r := s.owner.call(t, http.MethodPost, "/api/v1/"+d.GetName()+":setProperties",
		&commandv1.SetDevicePropertiesRequest{Properties: commandArgs(t, "seq", 73)})
	require.Equal(t, "COMMAND_PARAMETER_INVALID", r.body.Reason, r.raw)
}

// 同一个 HTTP 幂等键返回首次响应。移除请求头后以相同 request_id 重试，验证 command 自身的去重。
func (s *sdkTestProduct) commandIdempotency(t *testing.T) {
	d, cfg := s.device(t, "cmd-retry")
	c, err := device.New(cfg)
	require.NoError(t, err)
	var runs atomic.Int32
	require.NoError(t, c.HandleService("count", func(context.Context, device.ServiceCall) (any, error) {
		return map[string]any{"n": runs.Add(1)}, nil
	}))
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	req := &commandv1.InvokeDeviceServiceRequest{ServiceId: "count", Params: &structpb.Struct{}, RequestId: uuid.NewString()}
	path := "/api/v1/" + d.GetName() + ":invokeService"
	h := gwWith(s.owner.auth, map[string]string{"Idempotency-Key": uuid.NewString()})
	var first commandv1.Command
	resp := s.owner.g.call(t, http.MethodPost, path, req, h)
	resp.decode(t, &first)
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, first.GetState())
	again := s.owner.g.call(t, http.MethodPost, path, req, h)
	require.Equal(t, "true", again.header.Get("Idempotent-Replayed"), again.raw)
	require.Equal(t, resp.raw, again.raw)
	current := s.call(t, d, "invokeService", req)
	require.Equal(t, first.GetName(), current.GetName())
	require.Equal(t, float64(1), current.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
	require.EqualValues(t, 1, runs.Load())
	changed := proto.CloneOf(req)
	changed.Timeout = durationpb.New(3 * time.Second)
	require.Equal(t, "INVALID_ARGUMENT", s.owner.call(t, http.MethodPost, path, changed).body.Reason)
	_, other := s.owner.g.tenantAdmin(t)
	require.Equal(t, "COMMAND_NOT_FOUND", other.call(t, http.MethodGet, "/api/v1/"+first.GetName(), nil).body.Reason)
	require.Equal(t, "COMMAND_DEVICE_NOT_FOUND", other.call(t, http.MethodPost, path, req).body.Reason)
	require.EqualValues(t, 1, runs.Load())
}

func (s *sdkTestProduct) commandTimeout(t *testing.T) {
	d, cfg := s.device(t, "cmd-timeout")
	c, err := device.New(cfg)
	require.NoError(t, err)
	release := make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	require.NoError(t, c.HandleService("echo", func(ctx context.Context, r device.ServiceCall) (any, error) {
		select {
		case <-release:
			return r.Params, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	require.NoError(t, c.HandleService("count", func(context.Context, device.ServiceCall) (any, error) {
		return nil, device.Error(10110, "sensor unavailable")
	}))
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	path := "/api/v1/" + d.GetName() + ":invokeService"
	bad := s.owner.call(t, http.MethodPost, path, &commandv1.InvokeDeviceServiceRequest{
		ServiceId: "count", Params: &structpb.Struct{}, RequestId: uuid.NewString(),
	})
	meta := commandMetadata(t, bad, "COMMAND_REPLY_FAILED")
	failed := s.commandRecord(t, meta["command"])
	require.Equal(t, commandv1.Command_STATE_FAILED, failed.GetState())
	require.Empty(t, failed.GetErrorReason())
	require.EqualValues(t, 10110, failed.GetReplyCode())
	require.Equal(t, "sensor unavailable", failed.GetReplyMessage())

	h := gwWith(s.owner.auth, map[string]string{"Idempotency-Key": uuid.NewString()})
	req := &commandv1.InvokeDeviceServiceRequest{
		ServiceId: "echo", Params: commandArgs(t, "n", 17), Timeout: durationpb.New(time.Second), RequestId: uuid.NewString(),
	}
	timeout := s.owner.g.call(t, http.MethodPost, path, req, h)
	require.Equal(t, http.StatusGatewayTimeout, timeout.status, timeout.raw)
	cmd := s.commandRecord(t, commandMetadata(t, timeout, "TIMEOUT")["command"])
	require.Equal(t, commandv1.Command_STATE_TIMEOUT, cmd.GetState())
	require.Zero(t, cmd.GetReplyCode())
	retry := s.owner.g.call(t, http.MethodPost, path, req, h)
	require.Equal(t, http.StatusConflict, retry.status, retry.raw)
	require.Equal(t, "outcome_unknown", commandMetadata(t, retry, "CONFLICT")["idempotency_state"])
	finish()
	var late commandv1.Command
	s.poll(t, "/api/v1/"+cmd.GetName(), &late, func() bool { return late.GetReplyCode() == 200 })
	require.Equal(t, commandv1.Command_STATE_TIMEOUT, late.GetState())
	require.Greater(t, late.GetRevision(), cmd.GetRevision())
	require.Equal(t, float64(17), late.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
}

func (s *sdkTestProduct) commandQueue(t *testing.T) {
	d, cfg := s.device(t, "cmd-queue")
	expired := s.commandExpire(t, d)
	path := "/api/v1/" + d.GetName() + ":fetchProperties"
	offline := s.owner.call(t, http.MethodPost, path, &commandv1.FetchDevicePropertiesRequest{
		PropertyIds: []string{"v1"}, RequestId: uuid.NewString(),
	})
	cmd := s.commandRecord(t, commandMetadata(t, offline, "DEVICE_OFFLINE")["command"])
	require.Equal(t, commandv1.Command_STATE_FAILED, cmd.GetState())
	require.Equal(t, "DEVICE_OFFLINE", cmd.GetErrorReason())
	names := make([]string, 3)
	for i := range names {
		c := s.invoke(t, d, "slow", map[string]any{"n": i + 1})
		require.Equal(t, commandv1.Command_STATE_QUEUED, c.GetState())
		require.False(t, c.GetDeliveryUnconfirmed())
		require.Equal(t, commandv1.Command_MODE_ASYNC, c.GetMode())
		names[i] = c.GetName()
	}
	s.checkQueuePages(t, d, names)
	var canceled commandv1.Command
	for range 2 {
		s.owner.call(t, http.MethodPost, "/api/v1/"+names[1]+":cancel",
			&commandv1.CancelCommandRequest{RequestId: uuid.NewString()}).decode(t, &canceled)
		require.Equal(t, commandv1.Command_STATE_CANCELED, canceled.GetState())
	}
	s.checkResend(t, cfg, d, names)
	r := s.owner.call(t, http.MethodPost, "/api/v1/"+names[0]+":cancel", &commandv1.CancelCommandRequest{})
	require.Equal(t, "COMMAND_NOT_CANCELABLE", r.body.Reason, r.raw)
	require.Equal(t, commandv1.Command_STATE_CANCELED, s.commandRecord(t, names[1]).GetState())
	after := s.commandRecord(t, expired.GetName())
	require.Equal(t, commandv1.Command_STATE_EXPIRED, after.GetState())
	require.Equal(t, expired.GetRevision(), after.GetRevision())
	require.Nil(t, after.GetSentTime())
	require.Zero(t, after.GetReplyCode())
}

// 先排入一条短有效期指令。它在上线前过期，补发时设备应直接收到之后两条未取消的指令。
func (s *sdkTestProduct) commandExpire(t *testing.T, d *devicev1.Device) *commandv1.Command {
	t.Helper()
	const ttl = 10 * time.Second
	req := &commandv1.InvokeDeviceServiceRequest{
		ServiceId: "slow", Params: commandArgs(t, "n", -1), Ttl: durationpb.New(ttl), RequestId: uuid.NewString(),
	}
	queued := s.call(t, d, "invokeService", req)
	require.Equal(t, commandv1.Command_STATE_QUEUED, queued.GetState())
	require.Equal(t, ttl, queued.GetExpireTime().AsTime().Sub(queued.GetCreateTime().AsTime()))
	var expired commandv1.Command
	path := "/api/v1/" + queued.GetName()
	s.poll(t, path, &expired, func() bool { return expired.GetState() >= commandv1.Command_STATE_SUCCEEDED })
	require.Equal(t, commandv1.Command_STATE_EXPIRED, expired.GetState())
	require.Greater(t, expired.GetRevision(), queued.GetRevision())
	require.False(t, expired.GetFinishTime().AsTime().Before(queued.GetExpireTime().AsTime()))
	require.Nil(t, expired.GetSentTime())
	require.Nil(t, expired.GetDeliveredTime())
	require.False(t, expired.GetDeliveryUnconfirmed())
	require.Empty(t, expired.GetErrorReason())
	retry := s.call(t, d, "invokeService", req)
	require.Equal(t, expired.GetName(), retry.GetName())
	require.Equal(t, commandv1.Command_STATE_EXPIRED, retry.GetState())
	cancel := s.owner.call(t, http.MethodPost, path+":cancel", &commandv1.CancelCommandRequest{})
	require.Equal(t, "COMMAND_NOT_CANCELABLE", cancel.body.Reason, cancel.raw)
	return &expired
}

func (s *sdkTestProduct) checkQueuePages(t *testing.T, d *devicev1.Device, names []string) {
	t.Helper()
	q := url.Values{
		"pageSize": {"1"},
		"filter":   {`device="` + d.GetName() + `" AND state=STATE_QUEUED`},
	}
	for i := range names {
		var page commandv1.ListCommandsResponse
		s.owner.call(t, http.MethodGet, "/api/v1/commands?"+q.Encode(), nil).decode(t, &page)
		require.Len(t, page.GetCommands(), 1)
		require.Equal(t, names[len(names)-1-i], page.GetCommands()[0].GetName())
		if i+1 < len(names) {
			require.NotEmpty(t, page.GetNextPageToken())
		} else {
			require.Empty(t, page.GetNextPageToken())
		}
		q.Set("pageToken", page.GetNextPageToken())
	}
}

func (s *sdkTestProduct) checkResend(t *testing.T, cfg device.Config, d *devicev1.Device, names []string) {
	t.Helper()
	cfg.ServiceConcurrency = 1
	received := make(chan string, 8)
	c, err := device.New(cfg)
	require.NoError(t, err)
	require.NoError(t, c.HandleService("slow", func(_ context.Context, r device.ServiceCall) (any, error) {
		received <- "commands/" + r.ID
		return r.Params, nil
	}))
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	for _, i := range []int{0, 2} {
		require.Equal(t, names[i], sdkNext(t, received))
		sent := s.commandRecord(t, names[i])
		s.success(t, sent)
		require.Equal(t, float64(i+1), sent.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
		require.False(t, sent.GetDeliveryUnconfirmed())
	}
	require.Empty(t, received)
}

func (s *sdkTestProduct) commandBroadcast(t *testing.T) {
	env := requireEnv(t, "HOST", "CONNECTOR2_MQTT_PORT")
	first, cfg := s.device(t, "cmd-first")
	second, other := s.device(t, "cmd-second")
	other.Endpoints = []string{"tcp://" + net.JoinHostPort(env["HOST"], env["CONNECTOR2_MQTT_PORT"])}
	custom := make(chan []byte, 4)
	all := make(chan string, 8)
	for i, target := range []*devicev1.Device{first, second} {
		cfgFor := cfg
		if i == 1 {
			cfgFor = other
		}
		c, err := device.New(cfgFor)
		require.NoError(t, err)
		require.NoError(t, c.HandleBroadcast(func(_ context.Context, path string, b []byte) {
			all <- target.GetName() + ":" + path + ":" + string(b)
		}))
		if i == 0 {
			require.NoError(t, c.HandleUser("telemetry", func(_ context.Context, _ string, b []byte) { custom <- b }))
		}
		sdkRun(t, c)
		s.state(t, target, devicev1.Device_STATE_ONLINE)
	}
	body := []byte{0x00, 0xff, 0x7e}
	sent := s.call(t, first, "sendMessage", &commandv1.SendDeviceMessageRequest{
		Path: "telemetry", Payload: body, Qos: new(int32(1)), RequestId: uuid.NewString(),
	})
	s.success(t, sent)
	require.Equal(t, body, sdkNext(t, custom))
	require.Equal(t, commandv1.Command_TYPE_CUSTOM, sent.GetType())
	require.Equal(t, map[string]any{"encoding": "base64", "data": base64.StdEncoding.EncodeToString(body)},
		sent.GetParams().GetStructValue().AsMap())
	r := s.owner.call(t, http.MethodPost, "/api/v1/"+first.GetName()+":sendMessage",
		&commandv1.SendDeviceMessageRequest{Path: "unknown", Payload: body})
	require.Equal(t, "COMMAND_TOPIC_NOT_ALLOWED", r.body.Reason, r.raw)
	path := "/api/v1/broadcasts?requestId=" + uuid.NewString()
	b := &commandv1.Broadcast{ProductKey: first.GetProductKey(), Path: "status", Qos: 1, Payload: []byte("online")}
	var created, replay, record commandv1.Broadcast
	s.owner.call(t, http.MethodPost, path, b).decode(t, &created)
	s.owner.call(t, http.MethodPost, path, b).decode(t, &replay)
	require.Equal(t, created.GetName(), replay.GetName())
	s.owner.call(t, http.MethodGet, "/api/v1/"+created.GetName(), nil).decode(t, &record)
	require.Equal(t, created.GetNodeCount(), record.GetRespondedNodeCount())
	require.GreaterOrEqual(t, record.GetNodeCount(), int32(2))
	require.EqualValues(t, 2, record.GetRecipientCount())
	require.ElementsMatch(t, []string{first.GetName() + ":status:online", second.GetName() + ":status:online"},
		[]string{sdkNext(t, all), sdkNext(t, all)})
}

// 首次下发前启用数字 ID，核对编码前的请求、设备收到的二进制帧和最终指令的关联。
func (s *sdkTestProduct) commandRaw(t *testing.T) {
	var updated productv1.Product
	s.owner.call(t, http.MethodPatch, "/api/v1/"+s.product.GetName()+"?updateMask=runtime.numeric_id_compat",
		&productv1.Product{Etag: s.product.GetEtag(), Runtime: &productv1.RuntimeConfig{NumericIdCompat: true}}).
		decode(t, &updated)
	require.True(t, updated.GetRuntime().GetNumericIdCompat())
	d, cfg := s.device(t, "cmd-numeric")
	ids := make(chan string, 4)
	c, err := device.New(cfg)
	require.NoError(t, err)
	require.NoError(t, c.HandleRaw(func(ctx context.Context, frame []byte) ([]byte, error) {
		id, _ := raw4ID(frame)
		ids <- id
		return raw4Echo(ctx, frame)
	}, device.WithRawID(raw4ID)))
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	var previous uint64
	for n := range 2 {
		cmd := s.invoke(t, d, "echo", map[string]any{"n": n + 1})
		require.Equal(t, commandv1.Command_TYPE_RAW, cmd.GetType())
		require.Equal(t, commandv1.Command_STATE_SUCCEEDED, cmd.GetState())
		id := sdkNext(t, ids)
		num, err := strconv.ParseUint(id, 10, 32)
		require.NoError(t, err)
		require.Greater(t, num, previous)
		previous = num
		require.Equal(t, id, cmd.GetParams().GetStructValue().GetFields()["id"].GetStringValue())
		require.NotEqual(t, "commands/"+id, cmd.GetName())
		record := s.commandRecord(t, cmd.GetName())
		require.Equal(t, float64(n+1), record.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
	}
}
