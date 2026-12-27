//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/topic"
)

// TestDeviceDebugOverGateway 覆盖 device G11。全程使用新建的未激活设备，没有真实设备上行。
// 因此每次注入都应只有模拟报文记录，属性原始数据、最新值和连接状态保持为空。
func TestDeviceDebugOverGateway(t *testing.T) {
	g := newGateway(t)
	tn, owner := g.tenantAdmin(t)
	_, outsider := g.tenantAdmin(t)
	t.Run("属性、幂等回放与模拟隔离", func(t *testing.T) {
		f := newDebugDevice(t, owner, productv1.DataFormat_DATA_FORMAT_ALINK_JSON)
		next := owner.subscribePushProperties(t, f.name)
		path := topic.Build(topic.KindPropertyPost, f.key, f.device, "")
		valid := []byte(`{"id":"debug-1","version":"1.0","method":"thing.property.post","params":{"speed":1800}}`)
		mid := f.inject(t, path, valid, true)
		assertDebugProperty(t, next(t), f.name, mid, 1800)
		f.checkTrace(t, mid, 200, 1)
		bad := []byte(`{"id":"debug-2","version":"1.0","method":"thing.property.post","params":{"speed":3300}}`)
		f.checkTrace(t, f.inject(t, path, bad, false), 6103, 0)
		f.checkCustomTopic(t)
		f.checkIsolation(t, tn)
		f.reject(t, outsider, path)
	})
	t.Run("透传上报生效且同一信封的应答无法完成指令", func(t *testing.T) {
		f := newDebugDevice(t, owner, productv1.DataFormat_DATA_FORMAT_RAW)
		f.checkRaw(t)
		f.checkIsolation(t, tn)
	})
}

// 透传解码脚本从原始字节中取出真实指令 ID，同一次解码返回一条属性上报和一条对应的成功应答。
const debugRawScript = `
function rawDataToProtocol(bytes) {
    const id = String.fromCharCode.apply(null, bytes);
    return [
        {id:"raw-debug-1",version:"1.0",method:"thing.property.post",params:{speed:1470}},
        {id:id,method:"thing.property.set",code:200,msg:"ok",data:{}}
    ];
}
function protocolToRawData(json) {
    return [1, 2, 3];
}
`

type debugDevice struct {
	api                        tenantAPI
	product, key, name, device string
	start                      time.Time
	codes                      map[string]int32
	summaries                  map[string]map[string]any
}

func newDebugDevice(t *testing.T, owner tenantAPI, format productv1.DataFormat) *debugDevice {
	t.Helper()
	product := owner.createProduct(t, &productv1.Product{
		DisplayName: "调试验收水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
		Category: productWaterPump, DataFormat: format,
	})
	draft := owner.draft(t, product.GetName())
	var model productv1.ThingModelVersion
	owner.publish(t, product.GetName(), &productv1.PublishThingModelDraftRequest{
		Etag: draft.GetEtag(), Description: "模拟上报校验",
	}).decode(t, &model)
	if format == productv1.DataFormat_DATA_FORMAT_RAW {
		owner.publishScript(t, product.GetName(), debugRawScript)
	}
	dev := owner.createDevice(t, product.GetName(), "debug-pump").GetDevice()
	require.Equal(t, devicev1.Device_STATE_INACTIVE, dev.GetState())
	return &debugDevice{
		api: owner, product: product.GetName(), key: product.GetProductKey(),
		name: dev.GetName(), device: dev.GetDeviceName(), start: time.Now().Add(-time.Minute),
		codes: make(map[string]int32), summaries: make(map[string]map[string]any),
	}
}

func (f *debugDevice) inject(t *testing.T, path string, body []byte, replay bool) string {
	t.Helper()
	endpoint := "/api/v1/" + f.name + ":debug"
	header := gwWith(f.api.auth, map[string]string{"Idempotency-Key": "debug-" + idgen.NewString()})
	req := &devicev1.DebugDeviceRequest{Topic: path, Payload: body}
	first := f.api.g.call(t, http.MethodPost, endpoint, req, header)
	var resp devicev1.DebugDeviceResponse
	first.decode(t, &resp)
	mid, err := uuid.Parse(resp.GetMid())
	require.NoError(t, err)
	assert.Equal(t, uuid.Version(7), mid.Version())
	require.NotContains(t, f.summaries, resp.GetMid())
	f.summaries[resp.GetMid()] = map[string]any{
		"mid": resp.GetMid(), "topic": path, "payload_size_bytes": float64(len(body)),
	}
	if replay {
		again := f.api.g.call(t, http.MethodPost, endpoint, req, header)
		require.Equal(t, first.status, again.status)
		assert.Equal(t, "true", again.header.Get("Idempotent-Replayed"))
		assert.JSONEq(t, first.raw, again.raw)
	}
	return resp.GetMid()
}

func (f *debugDevice) checkTrace(t *testing.T, mid string, code, events int32) {
	t.Helper()
	var trace datav1.MessageTrace
	path := "/api/v1/messageTraces/" + mid
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		res, err := f.api.g.tryCall(ctx, http.MethodGet, path, nil, f.api.auth)
		if !assert.NoError(c, err) || !assert.Equal(c, http.StatusOK, res.status, res.body.Reason) {
			return
		}
		assert.NoError(c, protojson.Unmarshal([]byte(res.raw), &trace))
		assert.Len(c, trace.GetMessageLogs(), 1)
	}, 45*time.Second, iamPollInterval)
	assert.Equal(t, f.name, trace.GetDevice())
	entry := trace.GetMessageLogs()[0]
	assert.Equal(t, mid, entry.GetMid())
	assert.True(t, entry.GetSimulated())
	assert.Equal(t, code, entry.GetCode())
	assert.Equal(t, events, entry.GetEventCount())
	if code == http.StatusForbidden {
		assert.Equal(t, "simulated_forbidden", entry.GetReason())
	}
	f.codes[mid] = code
}

func assertDebugProperty(t *testing.T, got *pushv1.PropertyUpdate, name, mid string, rpm int64) {
	t.Helper()
	assert.True(t, got.GetSimulated())
	assert.Equal(t, mid, got.GetMid())
	assert.Equal(t, name, got.GetDevice())
	require.Len(t, got.GetSamples(), 1)
	assert.Equal(t, "speed", got.GetSamples()[0].GetPropertyId())
	assert.Equal(t, rpm, got.GetSamples()[0].GetValue().GetIntValue())
}

func (f *debugDevice) checkCustomTopic(t *testing.T) {
	t.Helper()
	var class productv1.TopicClass
	f.api.call(t, http.MethodPost, "/api/v1/"+f.product+"/topicClasses", &productv1.TopicClass{
		Path: "sensor/test", Access: productv1.TopicClass_ACCESS_PUB,
	}).decode(t, &class)
	// 不等待失效广播。device 和 processor 看到旧配置时必须复核一次。
	path := topic.UserTopic(f.key, f.device, class.GetPath())
	f.checkTrace(t, f.inject(t, path, []byte{0x81, 0, 0xff}, false), 200, 1)
}

func (f *debugDevice) checkRaw(t *testing.T) {
	t.Helper()
	properties, err := structpb.NewStruct(map[string]any{"speed": 1200})
	require.NoError(t, err)
	var command commandv1.Command
	f.api.call(t, http.MethodPost, "/api/v1/"+f.name+":setProperties",
		&commandv1.SetDevicePropertiesRequest{Properties: properties}).decode(t, &command)
	commandID := strings.TrimPrefix(command.GetName(), "commands/")
	require.Equal(t, commandv1.Command_STATE_QUEUED, command.GetState())
	// 网关输出未填字段，JSON null 会解码成显式的 structpb.NullValue。
	require.IsType(t, &structpb.Value_NullValue{}, command.GetOutput().GetKind())
	next := f.api.subscribePushProperties(t, f.name)
	mid := f.inject(t, topic.Build(topic.KindUpRaw, f.key, f.device, ""), []byte(commandID), false)
	assertDebugProperty(t, next(t), f.name, mid, 1470)
	f.checkTrace(t, mid, 403, 1)
	var after commandv1.Command
	path := "/api/v1/" + command.GetName()
	f.api.call(t, http.MethodGet, path, nil).decode(t, &after)
	assert.Equal(t, command.GetState(), after.GetState())
	assert.Equal(t, command.GetRevision(), after.GetRevision())
	assert.Zero(t, after.GetReplyCode())
	assert.Empty(t, after.GetReplyMessage())
	assert.IsType(t, &structpb.Value_NullValue{}, after.GetOutput().GetKind())
	var canceled commandv1.Command
	f.api.call(t, http.MethodPost, path+":cancel", &commandv1.CancelCommandRequest{}).decode(t, &canceled)
	assert.Equal(t, commandv1.Command_STATE_CANCELED, canceled.GetState())
}

func (f *debugDevice) checkAudits(t *testing.T, tn e2eTenant) {
	t.Helper()
	// 注入者 tenant_admin 无审计查看权限。仅查询审计时使用平台管理员代租户读取原记录。
	asTenant := gwWith(f.api.g.padm(t), map[string]string{"X-Tenant-Id": tn.id})
	filter := fmt.Sprintf(`source = "device" AND action = "debug_requested" AND resource_name = %q`, f.name)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		audits, err := f.api.g.tryAuditLogs(ctx, asTenant, filter)
		if !assert.NoError(c, err) || !assert.Len(c, audits, len(f.summaries)) {
			return
		}
		seen := make(map[string]map[string]any)
		for _, rec := range audits {
			assert.Equal(c, tn.name, rec.GetTenant())
			assert.Empty(c, rec.GetSourceAuditLog())
			assert.Equal(c, commonv1.PrincipalType_PRINCIPAL_TYPE_USER, rec.GetActorType())
			assert.NotEmpty(c, rec.GetActorId())
			assert.NotEqual(c, f.api.g.admin, rec.GetActorId())
			assert.Equal(c, "device:device:debug", rec.GetPermission())
			assert.Equal(c, iamv1.AuditLog_RESULT_SUCCEEDED, rec.GetResult())
			mid := rec.GetNewValue().GetFields()["mid"].GetStringValue()
			seen[mid] = rec.GetNewValue().AsMap()
		}
		assert.Equal(c, f.summaries, seen)
	}, iamAuditWait, iamPollInterval)
}

func (f *debugDevice) checkIsolation(t *testing.T, tn e2eTenant) {
	t.Helper()
	f.checkAudits(t, tn)
	base := "/api/v1/" + f.name
	q := url.Values{
		"startTime": {f.start.UTC().Format(time.RFC3339Nano)},
		"endTime":   {time.Now().UTC().Format(time.RFC3339Nano)},
	}
	var logs datav1.ListMessageLogsResponse
	f.api.call(t, http.MethodGet, base+"/messageLogs?"+q.Encode(), nil).decode(t, &logs)
	require.Len(t, logs.GetMessageLogs(), len(f.codes))
	seen := make(map[string]int32)
	for _, entry := range logs.GetMessageLogs() {
		assert.True(t, entry.GetSimulated())
		seen[entry.GetMid()] = entry.GetCode()
	}
	assert.Equal(t, f.codes, seen)
	var latest datav1.LatestProperties
	f.api.call(t, http.MethodGet, base+"/latestProperties", nil).decode(t, &latest)
	assert.False(t, latest.GetIncomplete())
	assert.Empty(t, latest.GetSamples())
	q.Set("propertyIds", "speed")
	var raw datav1.ListPropertyRecordsResponse
	f.api.call(t, http.MethodGet, base+"/propertyRecords?"+q.Encode(), nil).decode(t, &raw)
	assert.Empty(t, raw.GetPropertyRecords())
	var got devicev1.Device
	f.api.call(t, http.MethodGet, base, nil).decode(t, &got)
	assert.Equal(t, devicev1.Device_STATE_INACTIVE, got.GetState())
	assert.Nil(t, got.GetActivateTime())
	assert.Zero(t, got.GetConnectivity().GetEpoch())
}

func (f *debugDevice) reject(t *testing.T, outsider tenantAPI, path string) {
	t.Helper()
	base := "/api/v1/" + f.name
	req := &devicev1.DebugDeviceRequest{Topic: path, Payload: []byte("{}")}
	r := outsider.call(t, http.MethodPost, base+":debug", req)
	assert.Equal(t, "DEVICE_NOT_FOUND", r.body.Reason)
	req.Topic = path + "_reply"
	r = f.api.call(t, http.MethodPost, base+":debug", req)
	assert.Equal(t, "DEVICE_DEBUG_TOPIC_NOT_ALLOWED", r.body.Reason)
	req.Topic = path
	var disabled devicev1.Device
	f.api.call(t, http.MethodPost, base+":disable", &devicev1.DisableDeviceRequest{}).decode(t, &disabled)
	r = f.api.call(t, http.MethodPost, base+":debug", req)
	assert.Equal(t, "DEVICE_DISABLED", r.body.Reason)
}
