//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/protocol/tsl"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

const sdkWait = 45 * time.Second

type sdkTestProduct struct {
	owner     tenantAPI
	product   *productv1.Product
	validator *tsl.Validator
	endpoint  string
}

func sdkProduct(t *testing.T, owner tenantAPI, raw bool) *sdkTestProduct {
	t.Helper()
	return sdkProductWithRuntime(t, owner, raw, &productv1.RuntimeConfig{OfflineDebounce: durationpb.New(time.Second)})
}

// sdkDebugProduct 只供需要核对成功报文处理记录的用例使用，其他产品只记录异常与模拟报文。
// 调试在创建产品时开启，processor 首次加载该产品就是开启状态，不必等待配置缓存失效。
func sdkDebugProduct(t *testing.T, owner tenantAPI) *sdkTestProduct {
	t.Helper()
	s := sdkProductWithRuntime(t, owner, false, &productv1.RuntimeConfig{
		OfflineDebounce: durationpb.New(time.Second), DebugEnabled: true,
	})
	require.True(t, s.product.GetRuntime().GetDebugEnabled())
	return s
}

func sdkProductWithRuntime(t *testing.T, owner tenantAPI, raw bool, runtime *productv1.RuntimeConfig) *sdkTestProduct {
	t.Helper()
	profile := "json4"
	if raw {
		profile = "raw4"
	}
	src, err := assets.Model(profile)
	require.NoError(t, err)
	return sdkCustomProduct(t, owner, "SDK "+profile, src, raw, runtime)
}

func sdkCustomProduct(t *testing.T, owner tenantAPI, name string, src []byte, raw bool, runtime *productv1.RuntimeConfig) *sdkTestProduct {
	t.Helper()
	env := requireEnv(t, "HOST", "CONNECTOR1_MQTT_PORT")
	format := productv1.DataFormat_DATA_FORMAT_ALINK_JSON
	if raw {
		format = productv1.DataFormat_DATA_FORMAT_RAW
	}
	p := owner.createProduct(t, &productv1.Product{
		DisplayName: name, NodeType: productv1.NodeType_NODE_TYPE_DIRECT, DataFormat: format,
		Access: &productv1.AccessConfig{AuthTypes: []productv1.AuthType{
			productv1.AuthType_AUTH_TYPE_DEVICE_SECRET, productv1.AuthType_AUTH_TYPE_X509,
		}},
		Runtime: runtime,
	})
	model, err := tsl.Parse(src)
	require.NoError(t, err)
	validator, err := tsl.Compile(model)
	require.NoError(t, err)
	path := "/api/v1/" + p.GetName()
	var draft productv1.ThingModelDraft
	owner.compute(t, http.MethodPost, path+"/thingModelDraft:import", &productv1.ImportThingModelDraftRequest{
		Content: string(src),
	}).decode(t, &draft)
	var version productv1.ThingModelVersion
	owner.publish(t, p.GetName(), &productv1.PublishThingModelDraftRequest{Etag: draft.GetEtag()}).decode(t, &version)
	if raw {
		owner.publishScript(t, p.GetName(), assets.RawScript())
	} else {
		var class productv1.TopicClass
		owner.call(t, http.MethodPost, path+"/topicClasses", &productv1.TopicClass{
			Path: "telemetry", Access: productv1.TopicClass_ACCESS_ALL,
		}).decode(t, &class)
	}
	var published productv1.Product
	owner.call(t, http.MethodPost, path+":publish", &productv1.PublishProductRequest{}).decode(t, &published)
	return &sdkTestProduct{
		owner: owner, product: &published, validator: validator,
		endpoint: "tcp://" + net.JoinHostPort(env["HOST"], env["CONNECTOR1_MQTT_PORT"]),
	}
}

func (s *sdkTestProduct) device(t *testing.T, name string) (*devicev1.Device, device.Config) {
	t.Helper()
	created := s.owner.createDevice(t, s.product.GetName(), name)
	d := created.GetDevice()
	return d, device.Config{
		ProductKey: d.GetProductKey(), DeviceName: d.GetDeviceName(), ThingModel: s.validator,
		Credential: device.DeviceSecret(created.GetDeviceSecret()), Endpoints: []string{s.endpoint}, AllowInsecureTransport: true,
	}
}

func sdkRun(t *testing.T, c *device.Client) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(15 * time.Second):
			t.Error("设备停机超时")
		}
	})
	t.Cleanup(stop)
	wait, finish := context.WithTimeout(ctx, sdkWait)
	defer finish()
	require.NoError(t, c.WaitOnline(wait))
	return stop
}

func sdkNext[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(sdkWait):
		t.Fatal("等待 SDK 回调超时")
	}
	var zero T
	return zero
}

func (s *sdkTestProduct) poll(t *testing.T, path string, dst proto.Message, check func() bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		r, err := s.owner.g.tryCall(ctx, http.MethodGet, path, nil, s.owner.auth)

		return err == nil && r.status == http.StatusOK && protojson.Unmarshal([]byte(r.raw), dst) == nil && check()
	}, sdkWait, 250*time.Millisecond, "查询 %s", path)
}

func (s *sdkTestProduct) state(t *testing.T, d *devicev1.Device, want devicev1.Device_State) {
	t.Helper()
	var got devicev1.Device
	s.poll(t, "/api/v1/"+d.GetName(), &got, func() bool { return got.GetState() == want })
}

func (s *sdkTestProduct) latest(t *testing.T, d *devicev1.Device, v float64) {
	t.Helper()
	var got datav1.LatestProperties
	s.poll(t, "/api/v1/"+d.GetName()+"/latestProperties", &got, func() bool {
		for _, sample := range got.GetSamples() {
			if sample.GetPropertyId() == "v1" && sample.GetValue().GetDoubleValue() == v {
				return true
			}
		}
		return false
	})
}

func (s *sdkTestProduct) events(t *testing.T, d *devicev1.Device, start time.Time, want ...string) {
	t.Helper()
	q := url.Values{"startTime": {start.UTC().Format(time.RFC3339Nano)}, "endTime": {time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano)}, "eventId": {"sample"}}
	var got datav1.ListEventLogsResponse
	s.poll(t, "/api/v1/"+d.GetName()+"/eventLogs?"+q.Encode(), &got, func() bool { return len(got.GetEventLogs()) >= len(want) })
	values := make([]string, 0, len(got.GetEventLogs()))
	ids := make(map[string]bool)
	for _, e := range got.GetEventLogs() {
		var data map[string]any
		require.NoError(t, json.Unmarshal([]byte(e.GetParamsJson()), &data))
		values = append(values, fmt.Sprint(data["n"]))
		require.NotEmpty(t, e.GetMid())
		require.False(t, ids[e.GetMid()])
		ids[e.GetMid()] = true
	}
	require.ElementsMatch(t, want, values)
}

func (s *sdkTestProduct) call(t *testing.T, d *devicev1.Device, method string, req proto.Message) *commandv1.Command {
	t.Helper()
	var c commandv1.Command
	s.owner.call(t, http.MethodPost, "/api/v1/"+d.GetName()+":"+method, req).decode(t, &c)
	require.NotEmpty(t, c.GetName())
	return &c
}

func (s *sdkTestProduct) invoke(t *testing.T, d *devicev1.Device, id string, params map[string]any) *commandv1.Command {
	t.Helper()
	args, err := structpb.NewStruct(params)
	require.NoError(t, err)
	return s.call(t, d, "invokeService", &commandv1.InvokeDeviceServiceRequest{
		ServiceId: id, Params: args, RequestId: uuid.NewString(),
	})
}

func (s *sdkTestProduct) success(t *testing.T, c *commandv1.Command) {
	t.Helper()
	if c.GetState() != commandv1.Command_STATE_SUCCEEDED {
		s.poll(t, "/api/v1/"+c.GetName(), c, func() bool { return c.GetState() >= commandv1.Command_STATE_SUCCEEDED })
	}
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, c.GetState(), "%s %d", c.GetErrorReason(), c.GetReplyCode())
}

func TestDeviceSDK(t *testing.T) {
	_, owner := newGateway(t).tenantAdmin(t)
	s := sdkProduct(t, owner, false)
	t.Run("设备密钥与物模型", s.checkJSON)
	t.Run("设备证书", s.checkCertificate)
	t.Run("两次非正常断开分别产生遗嘱", s.checkWills)
}

func (s *sdkTestProduct) checkJSON(t *testing.T) {
	d, cfg := s.device(t, "sdk-main")
	duplicates := make(chan device.Downlink, 4)
	var count atomic.Int32
	c, err := device.New(cfg, device.WithDialer(duplicateCount), device.WithHooks(device.Hooks{
		DownlinkReceived: func(v device.Downlink) {
			if v.Method == "thing.service.count" && v.Duplicate {
				duplicates <- v
			}
		},
	}))
	require.NoError(t, err)
	custom, broadcast := make(chan string, 8), make(chan string, 8)
	require.NoError(t, c.HandleBroadcast(func(_ context.Context, path string, b []byte) { broadcast <- path + ":" + string(b) }))
	require.NoError(t, c.HandleUser("telemetry", func(_ context.Context, _ string, b []byte) { custom <- string(b) }))
	require.NoError(t, c.HandlePropertySet(func(ctx context.Context, req device.PropertySet) error {
		_, err := c.ReportProperties(ctx, device.Properties{"v1": req.Params["v1"]}, device.WithoutReply())
		return err
	}))
	for _, id := range []string{"echo", "slow"} {
		require.NoError(t, c.HandleService(id, func(_ context.Context, req device.ServiceCall) (any, error) { return req.Params, nil }))
	}
	require.NoError(t, c.HandleService("count", func(context.Context, device.ServiceCall) (any, error) {
		return map[string]any{"n": count.Add(1)}, nil
	}))
	stop := sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	s.checkUplinks(t, c, d)
	s.checkCommands(t, d, custom, broadcast)
	result := s.invoke(t, d, "count", map[string]any{})
	s.success(t, result)
	require.Equal(t, float64(1), result.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
	require.NotEmpty(t, sdkNext(t, duplicates).ID)
	require.Equal(t, int32(1), count.Load())
	stop()
	s.state(t, d, devicev1.Device_STATE_OFFLINE)
	cmd := s.invoke(t, d, "slow", map[string]any{"n": 12})
	require.Equal(t, commandv1.Command_STATE_QUEUED, cmd.GetState())
	sdkRun(t, c)
	s.success(t, cmd)
	require.Equal(t, float64(12), cmd.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
}

func (s *sdkTestProduct) checkUplinks(t *testing.T, c *device.Client, d *devicev1.Device) {
	t.Helper()
	start := time.Now().Add(-time.Minute)
	ctx, cancel := context.WithTimeout(t.Context(), sdkWait)
	defer cancel()
	check := func(r *device.Receipt, err error) {
		t.Helper()
		require.NoError(t, err)
		require.True(t, r.Committed)
		require.NotNil(t, r.Reply)
		require.EqualValues(t, 200, r.Reply.Code)
	}
	check(c.ReportProperties(ctx, device.Properties{"seq": 1, "v1": 11.5}, device.WithTimestamp(start.Add(time.Second))))
	check(c.ReportEvent(ctx, "sample", map[string]int{"n": 1}))
	batch := device.NewBatch().AddProperties(time.Now(), device.Properties{"seq": 2, "v1": 12.5}).
		AddEvent(time.Now(), "sample", map[string]int{"n": 2})
	check(c.ReportBatch(ctx, batch))
	raw, err := c.PublishUser(ctx, "telemetry", []byte("sdk-up"))
	require.NoError(t, err)
	require.True(t, raw.Committed)
	s.latest(t, d, 12.5)
	s.events(t, d, start, "1", "2")
}

func (s *sdkTestProduct) checkCommands(t *testing.T, d *devicev1.Device, custom, broadcast <-chan string) {
	t.Helper()
	values, err := structpb.NewStruct(map[string]any{"v1": 15.5})
	require.NoError(t, err)
	set := s.call(t, d, "setProperties", &commandv1.SetDevicePropertiesRequest{Properties: values, RequestId: uuid.NewString()})
	s.success(t, set)
	s.latest(t, d, 15.5)
	for _, id := range []string{"echo", "slow"} {
		cmd := s.invoke(t, d, id, map[string]any{"n": 9})
		if id == "echo" {
			require.Equal(t, commandv1.Command_MODE_SYNC, cmd.GetMode())
		} else {
			require.Equal(t, commandv1.Command_MODE_ASYNC, cmd.GetMode())
		}
		s.success(t, cmd)
		require.Equal(t, float64(9), cmd.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
	}
	sent := s.call(t, d, "sendMessage", &commandv1.SendDeviceMessageRequest{Path: "telemetry", Payload: []byte("sdk-down"), RequestId: uuid.NewString()})
	s.success(t, sent)
	require.Equal(t, "sdk-down", sdkNext(t, custom))
	var b commandv1.Broadcast
	s.owner.call(t, http.MethodPost, "/api/v1/broadcasts", &commandv1.Broadcast{
		ProductKey: d.GetProductKey(), Path: "notice", Payload: []byte("welcome"), Qos: 1,
	}).decode(t, &b)
	require.Equal(t, "notice:welcome", sdkNext(t, broadcast))
	require.GreaterOrEqual(t, b.GetRecipientCount(), int64(1))
}

func sdkRoots(t *testing.T, name string) *x509.CertPool {
	t.Helper()
	b, err := os.ReadFile(name)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(b))
	return roots
}

func (s *sdkTestProduct) checkCertificate(t *testing.T) {
	e := requireEnv(t, "HOST", "CONNECTOR1_MQTTS_PORT", "MQTT_TRUST_FILE", "PKI_TRUST_FILE")
	d, cfg := s.device(t, "sdk-x509")
	req, key := issueFor(t, d)
	var issued pkiv1.DeviceCertificate
	s.owner.call(t, http.MethodPost, certificatesPath+":issue", req).decodePrivate(t, &issued)
	leaf, intermediate := verifyDeviceLeaf(t, &issued, d, sdkRoots(t, e["PKI_TRUST_FILE"]), key)
	cfg.Credential = device.Certificate(tls.Certificate{Certificate: [][]byte{leaf.Raw, intermediate.Raw}, PrivateKey: key})
	cfg.Endpoints = []string{"tls://" + net.JoinHostPort(e["HOST"], e["CONNECTOR1_MQTTS_PORT"])}
	cfg.TLS = &tls.Config{RootCAs: sdkRoots(t, e["MQTT_TRUST_FILE"]), MinVersion: tls.VersionTLS12}
	c, err := device.New(cfg)
	require.NoError(t, err)
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	ctx, cancel := context.WithTimeout(t.Context(), sdkWait)
	defer cancel()
	r, err := c.ReportProperties(ctx, device.Properties{"v1": 19.5})
	require.NoError(t, err)
	require.True(t, r.Committed)
	s.latest(t, d, 19.5)
}

func (s *sdkTestProduct) checkWills(t *testing.T) {
	d, cfg := s.device(t, "sdk-will")
	links := make(chan net.Conn, 8)
	connected := make(chan struct{}, 8)
	c, err := device.New(cfg, device.WithWillEvent("sample", map[string]int{"n": 7}),
		device.WithDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err == nil {
				links <- raw
			}
			return raw, err
		}), device.WithHooks(device.Hooks{Connected: func(string, time.Duration, time.Time) { connected <- struct{}{} }}))
	require.NoError(t, err)
	start := time.Now().Add(-time.Minute)
	sdkRun(t, c)
	for range 2 {
		sdkNext(t, connected)
		require.NoError(t, sdkNext(t, links).Close())
	}
	sdkNext(t, connected)
	s.events(t, d, start, "7", "7")
}

// duplicateCount 仅在测试设备的接收端重放一次完整的 count 下行。副本改为 QoS0，避免向接入节点多写一条 PUBACK。
// 两条请求保留同一份应用层 ID，必须只执行一次。
func duplicateCount(ctx context.Context, network, addr string) (net.Conn, error) {
	raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return &sdkReplay{Conn: raw, reader: bufio.NewReader(raw)}, nil
}

type sdkReplay struct {
	net.Conn
	reader   *bufio.Reader
	pending  []byte
	repeated bool
}

func (s *sdkReplay) Read(dst []byte) (int, error) {
	if len(s.pending) == 0 {
		header, err := s.reader.ReadByte()
		if err != nil {
			return 0, err
		}
		length, err := binary.ReadUvarint(s.reader)
		if err != nil || length > 262144 {
			return 0, io.ErrUnexpectedEOF
		}
		data := make([]byte, length)
		if _, err = io.ReadFull(s.reader, data); err != nil {
			return 0, err
		}
		s.pending = append(binary.AppendUvarint([]byte{header}, length), data...)
		if !s.repeated && header>>4 == 3 && len(data) > 4 {
			end := 2 + int(binary.BigEndian.Uint16(data[:2]))
			if end+2 <= len(data) && bytes.HasSuffix(data[2:end], []byte("/thing/service/count")) {
				s.repeated = true
				if header&6 != 0 {
					data = slices.Delete(data, end, end+2)
				}
				s.pending = binary.AppendUvarint(append(s.pending, 0x30), uint64(len(data)))
				s.pending = append(s.pending, data...)
			}
		}
	}
	n := copy(dst, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}
