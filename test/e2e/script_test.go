//go:build e2e

package e2e

import (
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/protocol/tsl"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestScriptDataPlane 与 TestRaw4SDK 共用真实设备。这里同时验证解析脚本只有解码入口时的应答降级，
// 以及自定义 Topic 只写 RAW 事件、保留原文与脚本结果的行为。
func TestScriptDataPlane(t *testing.T) {
	tenant, owner := newGateway(t).tenantAdmin(t)
	t.Run("decodeOnly", func(t *testing.T) {
		const source = `function rawDataToProtocol(bytes) {
			if (bytes.length !== 9) throw new Error("invalid sample");
			const ts = Number(new DataView(bytes.buffer).getBigInt64(1));
			return {id:"sensor1",version:"1.0",method:"thing.property.post",ts:ts,sys:{ack:1},params:{v1:bytes[0]}};
		}`
		s := scriptProduct(t, owner, source, false)
		d, cfg := s.device(t, "decode-only")
		c, err := device.New(cfg)
		require.NoError(t, err)
		replies := make(chan []byte, 4)
		require.NoError(t, c.HandleRawReply(func(_ context.Context, b []byte) { replies <- b }))
		sdkRun(t, c)
		s.state(t, d, devicev1.Device_STATE_ONLINE)
		ctx, cancel := context.WithTimeout(t.Context(), sdkWait)
		defer cancel()
		sampled := clock.Real().Now().UTC().Add(-time.Second).Truncate(time.Millisecond)
		payload, err := binary.Append([]byte{37}, binary.BigEndian, sampled.UnixMilli())
		require.NoError(t, err)
		receipt, err := c.PublishRaw(ctx, payload, device.WithPublicationID("sensor1"))
		require.NoError(t, err)
		require.True(t, receipt.Committed)
		var response struct {
			ID   string `json:"id"`
			Code int    `json:"code"`
		}
		require.NoError(t, json.Unmarshal(sdkNext(t, replies), &response))
		require.Equal(t, "sensor1", response.ID)
		require.Equal(t, 200, response.Code)
		s.latest(t, d, 37)
		// 最新值可以由缓存返回。另查原始记录，核对 TDengine 中的值和透传帧携带的采样时间。
		query := url.Values{
			"propertyIds": {"v1"},
			"startTime":   {sampled.Format(time.RFC3339Nano)},
			"endTime":     {sampled.Add(time.Second).Format(time.RFC3339Nano)},
		}
		var history datav1.ListPropertyRecordsResponse
		s.poll(t, "/api/v1/"+d.GetName()+"/propertyRecords?"+query.Encode(), &history,
			func() bool { return len(history.GetPropertyRecords()) > 0 })
		require.Len(t, history.GetPropertyRecords(), 1)
		record := history.GetPropertyRecords()[0]
		require.Equal(t, sampled.UnixMilli(), record.GetTs())
		require.Equal(t, float64(37), record.GetValues()["v1"].GetDoubleValue())
	})
	t.Run("customTopic", func(t *testing.T) {
		const extra = `
			function transformPayload(topic, bytes) {
				if (bytes[0] === 255) throw new Error("invalid byte");
				return {topic:topic, measurement:bytes[0]*256+bytes[1]};
			}`
		s := scriptProduct(t, owner, assets.RawScript()+extra, true)
		d, cfg := s.device(t, "custom-payload")
		sub := scriptEvents(t, tenant.id, s.product.GetName())
		c, err := device.New(cfg)
		require.NoError(t, err)
		require.NoError(t, c.HandleRaw(raw4Echo, device.WithRawID(raw4ID)))
		sdkRun(t, c)
		s.state(t, d, devicev1.Device_STATE_ONLINE)
		ctx, cancel := context.WithTimeout(t.Context(), sdkWait)
		defer cancel()
		name := topic.UserTopic(d.GetProductKey(), d.GetDeviceName(), "telemetry")
		for _, sample := range []struct {
			payload []byte
			code    int32
		}{
			{[]byte{1, 2}, 200},
			{[]byte{255, 0}, 6801},
		} {
			receipt, err := c.PublishUser(ctx, "telemetry", sample.payload)
			require.NoError(t, err)
			require.True(t, receipt.Committed)
			msg, err := sub.NextMsgWithContext(ctx)
			require.NoError(t, err)
			var event eventv1.DeviceEvent
			require.NoError(t, proto.Unmarshal(msg.Data, &event))
			require.Equal(t, tenant.id, event.GetTenantId())
			require.Equal(t, d.GetName(), "devices/"+event.GetDeviceId())
			require.Equal(t, s.product.GetName(), "products/"+event.GetProductId())
			require.Equal(t, event.GetMid(), msg.Header.Get(mq.HeaderMsgID))
			raw := event.GetRaw()
			require.Equal(t, name, raw.GetTopic())
			require.Equal(t, sample.payload, raw.GetPayload())
			require.Equal(t, sample.code, raw.GetScriptCode())
			if sample.code == 200 {
				require.JSONEq(t, fmt.Sprintf(`{"topic":%q,"measurement":258}`, name), raw.GetContentJson())
			} else {
				require.Empty(t, raw.GetContentJson())
			}
		}
		cmd := s.invoke(t, d, "echo", map[string]any{"n": 15})
		s.success(t, cmd)
		require.Equal(t, float64(15), cmd.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
	})
}

func scriptProduct(t *testing.T, owner tenantAPI, source string, custom bool) *sdkTestProduct {
	t.Helper()
	e := requireEnv(t, "HOST", "CONNECTOR1_MQTT_PORT")
	p := owner.createProduct(t, &productv1.Product{
		DisplayName: "解析脚本", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
		DataFormat: productv1.DataFormat_DATA_FORMAT_RAW,
		Access:     &productv1.AccessConfig{AuthTypes: []productv1.AuthType{productv1.AuthType_AUTH_TYPE_DEVICE_SECRET}},
	})
	raw, err := assets.Model("raw4")
	require.NoError(t, err)
	model, err := tsl.Parse(raw)
	require.NoError(t, err)
	validator, err := tsl.Compile(model)
	require.NoError(t, err)
	path := "/api/v1/" + p.GetName()
	var draft productv1.ThingModelDraft
	owner.compute(t, http.MethodPost, path+"/thingModelDraft:import", &productv1.ImportThingModelDraftRequest{
		Content: string(raw),
	}).decode(t, &draft)
	var published productv1.ThingModelVersion
	owner.publish(t, p.GetName(), &productv1.PublishThingModelDraftRequest{Etag: draft.GetEtag()}).decode(t, &published)
	var js productv1.ScriptDraft
	owner.compute(t, http.MethodPatch, path+"/scriptDraft?updateMask=source", &productv1.ScriptDraft{Source: source}).decode(t, &js)
	if custom {
		const name = "/test/device/user/telemetry"
		var run productv1.RunScriptDraftResponse
		owner.compute(t, http.MethodPost, path+"/scriptDraft:run", &productv1.RunScriptDraftRequest{
			ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_TRANSFORM_PAYLOAD,
			Etag:           js.GetEtag(), Topic: name, Data: []byte{1, 2},
		}).decode(t, &run)
		require.Equal(t, productv1.RunScriptDraftResponse_OUTCOME_OK, run.GetOutcome(), run.GetErrorMessage())
		require.Equal(t, js.GetSourceSha256(), run.GetSourceSha256())
		require.Positive(t, run.GetDuration().AsDuration())
		require.JSONEq(t, `{"topic":"/test/device/user/telemetry","measurement":258}`, string(run.GetData()))
	}
	var v productv1.ScriptVersion
	owner.compute(t, http.MethodPost, path+"/scriptDraft:publish", &productv1.PublishScriptDraftRequest{Etag: js.GetEtag()}).decode(t, &v)
	if custom {
		var class productv1.TopicClass
		owner.call(t, http.MethodPost, path+"/topicClasses", &productv1.TopicClass{
			Path: "telemetry", Access: productv1.TopicClass_ACCESS_PUB, ScriptEnabled: true,
		}).decode(t, &class)
		require.True(t, class.GetScriptEnabled())
	} else {
		require.Equal(t, []productv1.ScriptFunction{productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL}, v.GetImplementedFunctions())
	}
	var active productv1.Product
	owner.call(t, http.MethodPost, path+":publish", &productv1.PublishProductRequest{}).decode(t, &active)
	return &sdkTestProduct{owner: owner, product: &active, validator: validator, endpoint: "tcp://" + net.JoinHostPort(e["HOST"], e["CONNECTOR1_MQTT_PORT"])}
}

// P2 不把 RAW 内容落库。只订阅当前测试创建的租户、产品，先刷新订阅再让设备上报。
func scriptEvents(t *testing.T, tenant, product string) *nats.Subscription {
	t.Helper()
	e := requireEnv(t, "HOST", "NATS_PORT", "NATS_USER", "NATS_PASSWORD")
	cfg := mq.DefaultConfig()
	cfg.Name = "iot-e2e-script"
	cfg.Servers = []string{"nats://" + net.JoinHostPort(e["HOST"], e["NATS_PORT"])}
	cfg.User, cfg.Password = e["NATS_USER"], e["NATS_PASSWORD"]
	ctx := probeCtx(t)
	c, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close(context.WithoutCancel(ctx))) })
	suffix := idgen.Compact(uuid.MustParse(tenant)) + "." + idgen.Compact(uuid.MustParse(strings.TrimPrefix(product, "products/")))
	sub, err := c.NATS().SubscribeSync("iot.evt.*." + mq.EventTypeRaw + "." + suffix)
	require.NoError(t, err)
	require.NoError(t, c.NATS().FlushWithContext(ctx))
	return sub
}
