//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestProcessorDebounce 第一次异常断开允许 SDK 自动重连，第二次断开阻止重连直到离线。
func TestProcessorDebounce(t *testing.T) {
	const debounce = 5 * time.Second
	_, owner := newGateway(t).tenantAdmin(t)
	s := sdkProductWithRuntime(t, owner, false, &productv1.RuntimeConfig{OfflineDebounce: durationpb.New(debounce)})
	require.Equal(t, debounce, s.product.GetRuntime().GetOfflineDebounce().AsDuration())
	d, cfg := s.device(t, "processor-lost")
	conn := make(chan net.Conn, 2)
	var dialed atomic.Int32
	client, err := device.New(cfg, device.WithDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
		if dialed.Load() >= 2 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err == nil {
			dialed.Add(1)
			conn <- c
		}
		return c, err
	}))
	require.NoError(t, err)
	begin := time.Now()
	sdkRun(t, client)
	var got devicev1.Device
	path := "/api/v1/" + d.GetName()
	online := func(epoch int64) {
		t.Helper()
		s.poll(t, path, &got, func() bool {
			return got.GetState() == devicev1.Device_STATE_ONLINE && got.GetConnectivity().GetEpoch() > epoch
		})
	}
	online(0)
	first := got.GetConnectivity().GetEpoch()
	lost := time.Now()
	require.NoError(t, sdkNext(t, conn).Close())
	online(first)
	second := got.GetConnectivity().GetEpoch()
	reconnected := got.GetConnectivity().GetChangeTime().AsTime()
	require.Less(t, reconnected.Sub(lost), debounce)
	// 保留第二个连接直到旧定时器过期，随后检查状态日志是否有本不应产生的旧会话离线。
	<-time.After(time.Until(lost.Add(debounce + time.Second)))
	s.owner.call(t, http.MethodGet, path, nil).decode(t, &got)
	require.Equal(t, devicev1.Device_STATE_ONLINE, got.GetState())
	require.Equal(t, second, got.GetConnectivity().GetEpoch())
	start := time.Now()
	require.NoError(t, sdkNext(t, conn).Close())
	s.state(t, d, devicev1.Device_STATE_OFFLINE)
	require.GreaterOrEqual(t, time.Since(start), debounce)
	checkDebounceLogs(t, s, path, begin, first, second)
}

func checkDebounceLogs(t *testing.T, s *sdkTestProduct, path string, begin time.Time, first, second int64) {
	t.Helper()
	q := url.Values{
		"startTime": {begin.UTC().Format(time.RFC3339Nano)},
		"endTime":   {time.Now().UTC().Format(time.RFC3339Nano)},
	}
	var got datav1.ListStatusLogsResponse
	s.poll(t, path+"/statusLogs?"+q.Encode(), &got, func() bool {
		for _, entry := range got.GetStatusLogs() {
			if entry.GetEpoch() == second && entry.GetState() == datav1.StatusLog_STATE_OFFLINE {
				return len(got.GetStatusLogs()) >= 3
			}
		}
		return false
	})
	require.Len(t, got.GetStatusLogs(), 3)
	var connected []int64
	for _, entry := range got.GetStatusLogs() {
		if entry.GetState() == datav1.StatusLog_STATE_ONLINE {
			connected = append(connected, entry.GetEpoch())
		}
	}
	require.ElementsMatch(t, []int64{first, second}, connected)
}

func TestProcessorScriptCircuit(t *testing.T) {
	tenant, owner := newGateway(t).tenantAdmin(t)
	const source = `function rawDataToProtocol(bytes) {
		return {id:"s"+bytes[0], method:"thing.property.post", sys:{ack:1},params:{v1:bytes[0]}};
	}`
	s := scriptProduct(t, owner, source, false)
	d, cfg := s.device(t, "processor-circuit")
	client, err := device.New(cfg)
	require.NoError(t, err)
	replies := make(chan []byte, 16)
	require.NoError(t, client.HandleRawReply(func(_ context.Context, v []byte) { replies <- v }))
	sdkRun(t, client)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	path := "/api/v1/" + s.product.GetName() + "/processorScriptCircuit"
	version := s.product.GetScriptVersion()
	require.Positive(t, version)
	checkCircuitScope(t, owner, path, version)
	actor := tenantAPI{g: owner.g, auth: gwWith(owner.g.padm(t), map[string]string{"X-Tenant-Id": tenant.id})}

	dev := circuitDevice{client: client, replies: replies}
	value := dev.await(t, 200)
	s.latest(t, d, float64(value))
	var record processorv1.ProcessorScriptCircuit
	actor.call(t, http.MethodPost, path+":open", &processorv1.OpenProcessorScriptCircuitRequest{
		RequestId: idgen.NewString(), ScriptVersion: version,
	}).decode(t, &record)
	reset := func() {
		t.Helper()
		actor.call(t, http.MethodPost, path+":reset", &processorv1.ResetProcessorScriptCircuitRequest{
			RequestId: idgen.NewString(), ScriptVersion: version,
		}).decode(t, &record)
		require.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_RESET, record.GetAction())
	}
	defer func() {
		if record.GetAction() == processorv1.ProcessorScriptCircuit_ACTION_OPEN {
			reset()
		}
	}()
	require.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_OPEN, record.GetAction())
	var stored processorv1.ProcessorScriptCircuit
	actor.call(t, http.MethodGet, path, nil).decode(t, &stored)
	require.True(t, proto.Equal(&record, &stored))
	dev.await(t, 6801)
	reset()
	value = dev.await(t, 200)
	s.latest(t, d, float64(value))
}

func checkCircuitScope(t *testing.T, owner tenantAPI, path string, version int64) {
	t.Helper()
	for _, tc := range []struct {
		method, suffix string
		body           proto.Message
	}{
		{http.MethodGet, "", nil},
		{http.MethodPost, ":open", &processorv1.OpenProcessorScriptCircuitRequest{
			ScriptVersion: version, RequestId: idgen.NewString(),
		}},
		{http.MethodPost, ":reset", &processorv1.ResetProcessorScriptCircuitRequest{
			ScriptVersion: version, RequestId: idgen.NewString(),
		}},
	} {
		ordinary := owner.call(t, tc.method, path+tc.suffix, tc.body)
		require.Equal(t, http.StatusForbidden, ordinary.status, ordinary.raw)
		wrong := owner.g.call(t, tc.method, path+tc.suffix, tc.body, owner.g.padm(t))
		require.Equal(t, http.StatusNotFound, wrong.status, wrong.raw)
		require.Equal(t, "PROCESSOR_PRODUCT_NOT_FOUND", wrong.body.Reason)
	}
}

type circuitDevice struct {
	client  *device.Client
	replies <-chan []byte
	value   byte
}

// 每条输入与消息 ID 一起改变，防止设备重发去重掩盖熔断状态的实际生效时间。
func (d *circuitDevice) await(t *testing.T, code int) byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		d.value++
		id := "s" + strconv.Itoa(int(d.value))
		r, err := d.client.PublishRaw(ctx, []byte{d.value}, device.WithPublicationID(id))
		require.NoError(t, err)
		require.True(t, r.Committed)
		select {
		case raw := <-d.replies:
			var response struct {
				Code int `json:"code"`
			}
			require.NoError(t, json.Unmarshal(raw, &response))
			if response.Code == code {
				return d.value
			}
			require.Contains(t, []int{200, 6801}, response.Code)
		case <-ctx.Done():
			t.Fatalf("等待设备应答 %d 超时", code)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("熔断状态未在限定时间内生效，期望设备码 %d", code)
		}
	}
}
