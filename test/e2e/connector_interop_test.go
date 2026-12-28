//go:build e2e

package e2e

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/test/interop"
)

func TestConnectorInterop(t *testing.T) {
	env := requireEnv(t, "HOST", "CONNECTOR1_MQTT_PORT", "CONNECTOR1_MQTTS_PORT",
		"CONNECTOR1_WS_PORT", "CONNECTOR1_WSS_PORT", "MQTT_TRUST_FILE")
	addr := func(scheme string) string { return net.JoinHostPort(env["HOST"], env["CONNECTOR1_"+scheme+"_PORT"]) }
	pem, err := os.ReadFile(env["MQTT_TRUST_FILE"])
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(pem))
	ep := interop.Endpoints{
		TCP: addr("MQTT"), TLS: addr("MQTTS"), WS: addr("WS"), WSS: addr("WSS"),
		Trust: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
	}
	_, owner := newGateway(t).tenantAdmin(t)
	// 自定义 Topic 的成功上行不落库，只有开启调试的产品才能从处理记录核对各 QoS 是否收到。
	product := sdkDebugProduct(t, owner)
	interop.Run(t, ep, func(t *testing.T, name string) interop.Device {
		created := owner.createDevice(t, product.product.GetName(), name)
		d := created.GetDevice()
		id := d.GetProductKey() + "." + d.GetDeviceName()
		password := devicesign.NewPassword(id, id, time.Now().Add(time.Hour).Unix(), []byte(created.GetDeviceSecret()))
		topic := "/" + d.GetProductKey() + "/" + d.GetDeviceName() + "/user/telemetry"
		started := time.Now().UTC().Add(-time.Second)
		return interop.Device{
			ID: id, Password: password, Topic: topic,
			Send: func(t *testing.T, payload []byte) func(*testing.T, bool) {
				product.state(t, d, devicev1.Device_STATE_ONLINE)
				command := product.call(t, d, "sendMessage", &commandv1.SendDeviceMessageRequest{
					Path: "telemetry", Payload: payload, Qos: new(int32(1)), RequestId: uuid.NewString(),
				})
				return func(t *testing.T, acked bool) {
					if acked {
						product.success(t, command)
						product.interopUplinks(t, d, topic, started)
						return
					}
					product.poll(t, "/api/v1/"+command.GetName(), command, func() bool {
						return command.GetState() >= commandv1.Command_STATE_SENT
					})
					require.Equal(t, commandv1.Command_STATE_SENT, command.GetState(), "同号上行不能产生设备回执")
				}
			},
		}
	})
}

func (s *sdkTestProduct) interopUplinks(t *testing.T, d *devicev1.Device, topic string, start time.Time) {
	t.Helper()
	q := url.Values{"startTime": {start.Format(time.RFC3339Nano)}, "endTime": {time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano)}}
	var rows datav1.ListMessageLogsResponse
	var qos []int32
	s.poll(t, "/api/v1/"+d.GetName()+"/messageLogs?"+q.Encode(), &rows, func() bool {
		qos = qos[:0]
		for _, r := range rows.GetMessageLogs() {
			if r.GetTopic() == topic {
				qos = append(qos, r.GetQos())
			}
		}
		return len(qos) >= 3
	})
	require.ElementsMatch(t, []int32{0, 1, 2}, qos)
	for _, r := range rows.GetMessageLogs() {
		if r.GetTopic() != topic {
			continue
		}
		require.False(t, r.GetSimulated())
		require.Equal(t, "mqtt", r.GetProtocol())
		require.EqualValues(t, 200, r.GetCode())
		require.NotEmpty(t, r.GetMid())
		require.NotEmpty(t, r.GetNode())
	}
}
