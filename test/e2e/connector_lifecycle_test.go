//go:build e2e

package e2e

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/protocol/topic"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestConnectorLifecycle 在两个独立节点间验证同一设备的会话、管理权限和在线吊销。
// 各子场景使用独立的设备。最后停用本例创建的租户，不修改演示租户。
func TestConnectorLifecycle(t *testing.T) {
	e := requireEnv(t, "HOST", "CONNECTOR1_MQTT_PORT", "CONNECTOR2_MQTT_PORT")
	first := net.JoinHostPort(e["HOST"], e["CONNECTOR1_MQTT_PORT"])
	second := "tcp://" + net.JoinHostPort(e["HOST"], e["CONNECTOR2_MQTT_PORT"])
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	s := sdkProduct(t, owner, false)
	t.Run("同一设备经四种传输跨节点接管", s.checkSessionTakeover)
	t.Run("会话权限、踢线、幂等与审计", func(t *testing.T) {
		s.checkSessionManagement(t, tenant, second)
	})
	t.Run("网关子设备登录返回501", func(t *testing.T) {
		owner.checkGatewayLogin(t, first)
	})
	for _, op := range []string{"disable", "resetSecret", "delete"} {
		t.Run("在线设备/"+op, func(t *testing.T) {
			s.checkCredentialChange(t, op, second)
		})
	}
	t.Run("租户停用同时断开两个节点上的会话", func(t *testing.T) {
		s.checkTenantSuspension(t, tenant, second)
	})
}

// sessionPeer 将真实 MQTT 断开的时间和原因记录在 SDK 回调处。
// 首次上线后的断开立即停止 Run，避免 SDK 自动重连抢回已经被其他节点接管的会话。
type sessionPeer struct {
	client *device.Client
	down   <-chan credentialDisconnect
	wait   func() error
}

func connectSession(t *testing.T, cfg device.Config) sessionPeer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	down := make(chan credentialDisconnect, 1)
	cfg.ProtocolVersion = device.MQTT5
	c, err := device.New(cfg, device.WithHooks(device.Hooks{Disconnected: func(d device.Disconnect) {
		if !d.Online || d.By == "local" {
			return
		}
		select {
		case down <- credentialDisconnect{Disconnect: d, at: time.Now()}:
		default:
		}
		if d.Class != "stop" {
			cancel() // 0x8e 应由 SDK 自行停止，并返回 ErrSessionTakenOver。
		}
	}}))
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	wait := sync.OnceValue(func() error {
		select {
		case err := <-done:
			return err
		case <-time.After(probeTimeout):
			return errors.New("设备 SDK 退出超时")
		}
	})
	t.Cleanup(func() {
		cancel()
		if err := wait(); !errors.Is(err, context.Canceled) {
			assert.ErrorIs(t, err, device.ErrSessionTakenOver)
		}
	})
	ready, finish := context.WithTimeout(ctx, sdkWait)
	defer finish()
	require.NoError(t, c.WaitOnline(ready))
	return sessionPeer{client: c, down: down, wait: wait}
}

func (p sessionPeer) expectDisconnect(t *testing.T, begin time.Time, code byte) {
	t.Helper()
	select {
	case event := <-p.down:
		require.Equal(t, "server", event.By)
		require.Equal(t, code, event.Code)
		require.False(t, event.at.Before(begin), "执行操作前会话已经结束")
		require.LessOrEqual(t, event.at.Sub(begin), 5*time.Second)
		if code == 0x8e {
			require.Equal(t, "stop", event.Class)
			require.ErrorIs(t, p.wait(), device.ErrSessionTakenOver)
		} else {
			require.ErrorIs(t, p.wait(), context.Canceled)
		}
		require.Equal(t, device.StateStopped, p.client.State())
	case <-time.After(5 * time.Second):
		t.Fatal("未收到预期的 MQTT 5 DISCONNECT")
	}
}

func expectCredentialDenied(t *testing.T, cfg device.Config, code byte) {
	t.Helper()
	events, stop := startCredentialClient(t, cfg, false)
	defer stop()
	select {
	case event := <-events:
		require.False(t, event.Online)
		require.Zero(t, event.AcceptedAt)
		require.Equal(t, "server", event.By)
		require.Equal(t, code, event.Code)
		require.Equal(t, "long", event.Class)
		require.GreaterOrEqual(t, event.RetryIn, 5*time.Minute)
	case <-time.After(probeTimeout):
		t.Fatal("使用失效凭证重连没有收到预期的 CONNACK 拒绝")
	}
}

func deviceSessionName(d *devicev1.Device) string {
	return "deviceSessions/" + strings.TrimPrefix(d.GetName(), "devices/")
}

func (a tenantAPI) readSession(t *testing.T, d *devicev1.Device) *connectorv1.DeviceSession {
	t.Helper()
	name := deviceSessionName(d)
	var snapshot connectorv1.DeviceSession
	a.call(t, http.MethodGet, "/api/v1/"+name, nil).decode(t, &snapshot)
	require.Equal(t, name, snapshot.GetName())
	require.Equal(t, d.GetName(), snapshot.GetDevice())
	require.Equal(t, d.GetProductKey(), snapshot.GetProductKey())
	require.Equal(t, d.GetDeviceName(), snapshot.GetDeviceName())
	require.NotEmpty(t, snapshot.GetNode())
	require.NotEmpty(t, snapshot.GetConnectionId())
	require.Positive(t, snapshot.GetEpoch())
	require.Equal(t, "5", snapshot.GetMqttVersion())
	require.NoError(t, snapshot.GetConnectTime().CheckValid())
	return &snapshot
}

func (s *sdkTestProduct) onlineSession(t *testing.T, d *devicev1.Device) *connectorv1.DeviceSession {
	t.Helper()
	snapshot := s.owner.readSession(t, d)
	var current devicev1.Device
	s.poll(t, "/api/v1/"+d.GetName(), &current, func() bool {
		return current.GetState() == devicev1.Device_STATE_ONLINE &&
			current.GetConnectivity().GetEpoch() == snapshot.GetEpoch()
	})
	return snapshot
}

func (s *sdkTestProduct) disconnectLog(t *testing.T, snapshot *connectorv1.DeviceSession, reason string) {
	t.Helper()
	q := url.Values{
		"startTime": {snapshot.GetConnectTime().AsTime().Add(-time.Minute).UTC().Format(time.RFC3339Nano)},
		"endTime":   {time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)},
	}
	var page datav1.ListConnectionLogsResponse
	var disconnected *datav1.ConnectionLog
	s.poll(t, "/api/v1/"+snapshot.GetDevice()+"/connectionLogs?"+q.Encode(), &page, func() bool {
		for _, row := range page.GetConnectionLogs() {
			if row.GetKind() == datav1.ConnectionLog_KIND_DISCONNECTED && row.GetEpoch() == snapshot.GetEpoch() {
				disconnected = row
				return true
			}
		}
		return false
	})
	code := int32(0x98)
	if reason == "session_taken_over" {
		code = 0x8e
	}
	require.Equal(t, snapshot.GetNode(), disconnected.GetNode())
	require.Equal(t, snapshot.GetMqttVersion(), disconnected.GetMqttVersion())
	require.Equal(t, reason, disconnected.GetReason())
	require.Equal(t, code, disconnected.GetReasonCode())
}

func (s *sdkTestProduct) reportOnline(t *testing.T, d *devicev1.Device, c *device.Client, value float64) {
	t.Helper()
	receipt, err := c.ReportProperties(probeCtx(t), device.Properties{"v1": value})
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.True(t, receipt.Committed)
	require.NotNil(t, receipt.Reply)
	require.Equal(t, alink.CodeOK, receipt.Reply.Code)
	s.latest(t, d, value)
}

func (s *sdkTestProduct) checkSessionTakeover(t *testing.T) {
	t.Helper()
	e := requireEnv(t, "HOST", "CONNECTOR2_MQTTS_PORT", "CONNECTOR1_WS_PORT", "CONNECTOR2_WSS_PORT", "MQTT_TRUST_FILE")
	d, cfg := s.device(t, "life-takeover")
	original := connectSession(t, cfg)
	before := s.onlineSession(t, d)
	s.reportOnline(t, d, original.client, 20.5)

	// 从节点一的 TCP 连接开始，交替在另一节点用不同传输接管。每一代都必须写入独立的属性值。
	cfg.TLS = &tls.Config{RootCAs: sdkRoots(t, e["MQTT_TRUST_FILE"]), MinVersion: tls.VersionTLS12}
	for i, endpoint := range []string{
		"tls://" + net.JoinHostPort(e["HOST"], e["CONNECTOR2_MQTTS_PORT"]),
		"ws://" + net.JoinHostPort(e["HOST"], e["CONNECTOR1_WS_PORT"]) + "/mqtt",
		"wss://" + net.JoinHostPort(e["HOST"], e["CONNECTOR2_WSS_PORT"]) + "/mqtt",
	} {
		t.Logf("接管到 %s", endpoint)
		cfg.Endpoints = []string{endpoint}
		begin := time.Now()
		next := connectSession(t, cfg)
		original.expectDisconnect(t, begin, 0x8e)
		after := s.onlineSession(t, d)
		require.NotEqual(t, before.GetNode(), after.GetNode())
		require.NotEqual(t, before.GetConnectionId(), after.GetConnectionId())
		require.Greater(t, after.GetEpoch(), before.GetEpoch())

		// QoS0 禁止离线排队，可以直接判定旧连接已失效。
		_, err := original.client.ReportProperties(probeCtx(t), device.Properties{"v1": 7.5}, device.WithQoS0())
		require.ErrorIs(t, err, device.ErrNotConnected)
		s.reportOnline(t, d, next.client, 21.5+float64(i))
		s.disconnectLog(t, before, "session_taken_over")
		require.True(t, proto.Equal(after, s.onlineSession(t, d)), "旧连接释放时不能删除新会话")
		original, before = next, after
	}
}

func (s *sdkTestProduct) checkSessionManagement(t *testing.T, tn e2eTenant, second string) {
	t.Helper()
	d, cfg := s.device(t, "life-session")
	path := "/api/v1/" + deviceSessionName(d)
	missing := s.owner.call(t, http.MethodGet, path, nil)
	require.Equal(t, http.StatusNotFound, missing.status)
	require.Equal(t, "DEVICE_SESSION_NOT_FOUND", missing.body.Reason)
	// 首次踢线时没有会话也要记住结果。相同请求重试不能踢掉稍后上线的设备。
	noSession := &connectorv1.DisconnectDeviceSessionRequest{RequestId: uuid.NewString()}
	checkMissing := func() {
		t.Helper()
		result := s.owner.call(t, http.MethodPost, path+":disconnect", noSession)
		require.Equal(t, http.StatusNotFound, result.status, result.body.Reason)
		require.Equal(t, "DEVICE_SESSION_NOT_FOUND", result.body.Reason)
	}
	checkMissing()

	peer := connectSession(t, cfg)
	before := s.onlineSession(t, d)
	checkMissing()
	s.owner.checkSessionPermissions(t, tn, before)
	require.True(t, proto.Equal(before, s.onlineSession(t, d)), "未授权请求不能改变在线会话")

	request := &connectorv1.DisconnectDeviceSessionRequest{RequestId: uuid.NewString()}
	begin := time.Now()
	response := s.owner.call(t, http.MethodPost, path+":disconnect", request)
	var kicked connectorv1.DisconnectDeviceSessionResponse
	response.decode(t, &kicked)
	require.True(t, proto.Equal(before, kicked.GetDeviceSession()))
	peer.expectDisconnect(t, begin, 0x98)
	s.owner.g.eventually(t, probeTimeout, path, s.owner.auth, http.StatusNotFound, "DEVICE_SESSION_NOT_FOUND")
	s.state(t, d, devicev1.Device_STATE_OFFLINE)
	s.disconnectLog(t, before, "kicked")

	// 踢线不吊销凭据。换节点重新上线后，以相同 request_id 重试，必须返回第一次结果。
	cfg.Endpoints = []string{second}
	reconnected := connectSession(t, cfg)
	after := s.onlineSession(t, d)
	require.Greater(t, after.GetEpoch(), before.GetEpoch())
	var retried connectorv1.DisconnectDeviceSessionResponse
	s.owner.call(t, http.MethodPost, path+":disconnect", request).decode(t, &retried)
	require.True(t, proto.Equal(&kicked, &retried))
	other, _ := s.device(t, "life-other")
	conflict := s.owner.call(t, http.MethodPost, "/api/v1/"+deviceSessionName(other)+":disconnect", request)
	require.Equal(t, http.StatusBadRequest, conflict.status)
	require.Equal(t, errorx.ReasonInvalidArgument, conflict.body.Reason)
	require.True(t, proto.Equal(after, s.onlineSession(t, d)))
	s.reportOnline(t, d, reconnected.client, 21.5)

	// 目标租户的审计查询需要审计权限，用平台管理员代租户读取原记录。
	g := s.owner.g
	asTenant := gwWith(g.padm(t), map[string]string{"X-Tenant-Id": tn.id})
	requestID := response.header.Get(httpx.HeaderRequestID)
	require.NotEmpty(t, requestID)
	require.NotEqual(t, request.GetRequestId(), requestID)
	for _, action := range []string{"disconnect_requested", "disconnected"} {
		filter := fmt.Sprintf("source = %q AND action = %q AND resource_name = %q", "connector", action, before.GetName())
		logs := g.waitAuditLogs(t, asTenant, filter, "查找踢线审计")
		require.Len(t, logs, 1)
		log := logs[0]
		require.Equal(t, requestID, log.GetRequestId())
		require.Equal(t, iamv1.AuditLog_RESULT_SUCCEEDED, log.GetResult())
		require.Empty(t, log.GetNewValue().GetFields())
		if action == "disconnect_requested" {
			raw, err := protojson.Marshal(log.GetOldValue())
			require.NoError(t, err)
			var audited connectorv1.DeviceSession
			require.NoError(t, protojson.Unmarshal(raw, &audited))
			require.True(t, proto.Equal(before, &audited), "审计应包含完整的断开前会话")
		}
	}
}

const (
	readSession = "connector:deviceSession:read"
	kickSession = "connector:deviceSession:disconnect"
)

func (a tenantAPI) checkSessionPermissions(t *testing.T, tn e2eTenant, session *connectorv1.DeviceSession) {
	t.Helper()
	path := "/api/v1/" + session.GetName()
	_, outsider := a.g.tenantAdmin(t)
	scoped := a.tenantOperator(t, tn, &iamv1.Role{
		Code: "sessionowner", DisplayName: "本人设备会话", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{readSession, kickSession},
	})
	guest := a.tenantOperator(t, tn, &iamv1.Role{
		Code: "deviceonly", DisplayName: "仅可读设备", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"device:device:read"},
	})

	for _, test := range []struct {
		caller tenantAPI
		status int
		reason string
	}{
		{outsider, http.StatusNotFound, "DEVICE_SESSION_NOT_FOUND"},
		{scoped, http.StatusNotFound, "DEVICE_SESSION_NOT_FOUND"},
		{guest, http.StatusForbidden, errorx.ReasonPermissionDenied},
	} {
		for _, response := range []gwReply{
			test.caller.call(t, http.MethodGet, path, nil),
			test.caller.call(t, http.MethodPost, path+":disconnect", &connectorv1.DisconnectDeviceSessionRequest{}),
		} {
			require.Equal(t, test.status, response.status, response.raw)
			require.Equal(t, test.reason, response.body.Reason)
		}
	}
	a.checkSessionAppScope(t, session)
	checkSessionServiceDenied(t, session.GetName())
}

// 应用角色含两种权限，AK 只能使用应用范围内的查询权限。
func (a tenantAPI) checkSessionAppScope(t *testing.T, session *connectorv1.DeviceSession) {
	t.Helper()
	var role iamv1.Role
	a.call(t, http.MethodPost, "/api/v1/roles", &iamv1.Role{
		Code: "sessionops", DisplayName: "会话管理", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{readSession, kickSession},
	}).decode(t, &role)
	var app iamv1.App
	a.call(t, http.MethodPost, "/api/v1/apps", &iamv1.App{
		DisplayName: "会话查询应用", Roles: []string{role.GetName()}, Scopes: []string{readSession},
	}).decode(t, &app)
	var key iamv1.AccessKey
	a.call(t, http.MethodPost, "/api/v1/"+app.GetName()+"/accessKeys", &iamv1.AccessKey{}).decodePrivate(t, &key)
	path := "/api/v1/" + session.GetName()
	var current connectorv1.DeviceSession
	a.g.signed(t, &key, path).decode(t, &current)
	require.True(t, proto.Equal(session, &current))

	req, err := http.NewRequestWithContext(probeCtx(t), http.MethodPost, a.g.base+path+":disconnect", strings.NewReader("{}"))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	signer, err := authn.NewAKSKSigner(key.GetAccessKeyId(), []byte(key.GetSecretAccessKey()), clock.Real())
	require.NoError(t, err)
	require.NoError(t, signer.Sign(req))
	result, err := gwDo(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusForbidden, result.status, result.raw)
	require.Equal(t, errorx.ReasonPermissionDenied, result.body.Reason)
}

// 服务身份即使由受信任的 apigw 签发，也不属于会话管理接口允许的主体。
func checkSessionServiceDenied(t *testing.T, name string) {
	t.Helper()
	e := requireEnv(t, "KEYS_DIR", "CONNECTOR1_GRPC_ADDR")
	cfg := grpcx.DefaultClientConfig("passthrough:///" + e["CONNECTOR1_GRPC_ADDR"])
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, backendTokens(t, e, "apigwdev1", "apigw"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	api := connectorv1.NewDeviceSessionServiceClient(conn)
	_, err = api.GetDeviceSession(probeCtx(t), &connectorv1.GetDeviceSessionRequest{Name: name})
	require.Equal(t, errorx.ReasonPermissionDenied, errorx.ReasonOf(err))
	_, err = api.DisconnectDeviceSession(probeCtx(t), &connectorv1.DisconnectDeviceSessionRequest{Name: name})
	require.Equal(t, errorx.ReasonPermissionDenied, errorx.ReasonOf(err))
}

func (s *sdkTestProduct) checkCredentialChange(t *testing.T, op, second string) {
	t.Helper()
	d, cfg := s.device(t, "life-"+op)
	// 让两个节点都用过旧凭证。变更后再回到第二个节点，覆盖缓存尚未自然过期的重连。
	remote := cfg
	remote.Endpoints = []string{second}
	warm := connectSession(t, remote)
	takeover := time.Now()
	peer := connectSession(t, cfg)
	warm.expectDisconnect(t, takeover, 0x8e)
	before := s.onlineSession(t, d)
	path := "/api/v1/" + d.GetName()
	begin := time.Now()
	code := byte(0x86)
	var reset devicev1.ResetDeviceSecretResponse
	switch op {
	case "disable":
		var disabled devicev1.Device
		s.owner.call(t, http.MethodPost, path+":disable", &devicev1.DisableDeviceRequest{}).decode(t, &disabled)
		require.Equal(t, devicev1.Device_STATE_DISABLED, disabled.GetState())
		code = 0x87
	case "resetSecret":
		s.owner.call(t, http.MethodPost, path+":resetSecret", &devicev1.ResetDeviceSecretRequest{}).decodePrivate(t, &reset)
		require.NotEmpty(t, reset.GetDeviceSecret())
	case "delete":
		res := s.owner.call(t, http.MethodDelete, path, nil)
		require.Equal(t, 2, res.status/100, res.body.Reason)
	default:
		t.Fatalf("未知操作 %q", op)
	}
	peer.expectDisconnect(t, begin, 0x98)
	s.owner.g.eventually(t, probeTimeout, "/api/v1/"+before.GetName(), s.owner.auth,
		http.StatusNotFound, "DEVICE_SESSION_NOT_FOUND")

	expectCredentialDenied(t, remote, code)

	switch op {
	case "disable":
		s.disconnectLog(t, before, "disabled")
	case "resetSecret":
		s.disconnectLog(t, before, "credential_reset")
		remote.Credential = device.DeviceSecret(reset.GetDeviceSecret())
		replacement := connectSession(t, remote)
		require.Greater(t, s.onlineSession(t, d).GetEpoch(), before.GetEpoch())
		s.reportOnline(t, d, replacement.client, 21.5)
	case "delete":
		r := s.owner.call(t, http.MethodGet, path, nil)
		require.Equal(t, http.StatusNotFound, r.status)
		require.Equal(t, "DEVICE_NOT_FOUND", r.body.Reason)
	}
}

func (s *sdkTestProduct) checkTenantSuspension(t *testing.T, tenant e2eTenant, second string) {
	t.Helper()
	d1, cfg1 := s.device(t, "suspend-1")
	d2, cfg2 := s.device(t, "suspend-2")
	cfg2.Endpoints = []string{second}
	first := connectSession(t, cfg1)
	next := connectSession(t, cfg2)
	before1 := s.onlineSession(t, d1)
	before2 := s.onlineSession(t, d2)
	require.NotEqual(t, before1.GetNode(), before2.GetNode())

	g := s.owner.g
	begin := time.Now()
	g.call(t, http.MethodPost, "/api/v1/"+tenant.name+":disable",
		&iamv1.DisableTenantRequest{}, g.padm(t)).decode(t, new(iamv1.Tenant))
	first.expectDisconnect(t, begin, 0x98)
	next.expectDisconnect(t, begin, 0x98)
	expectCredentialDenied(t, cfg1, 0x97)
	expectCredentialDenied(t, cfg2, 0x97)

	// 停用后原用户令牌失效，平台管理员仍可代租户只读核实断开原因。
	platform := *s
	platform.owner = tenantAPI{g: g, auth: gwWith(g.padm(t), map[string]string{"X-Tenant-Id": tenant.id})}
	for _, snapshot := range []*connectorv1.DeviceSession{before1, before2} {
		platform.disconnectLog(t, snapshot, "tenant_suspended")
		g.eventually(t, probeTimeout, "/api/v1/"+snapshot.GetName(), platform.owner.auth,
			http.StatusNotFound, "DEVICE_SESSION_NOT_FOUND")
	}
}

// combineDevice 创建启用设备密钥的网关或子设备，用标准品类模板发布物模型。
func (a tenantAPI) combineDevice(t *testing.T, node productv1.NodeType, name string) *devicev1.CreateDeviceResponse {
	t.Helper()
	p := a.createProduct(t, &productv1.Product{
		DisplayName: name, NodeType: node, Category: productWaterPump,
	})
	draft := a.draft(t, p.GetName())
	a.publish(t, p.GetName(), &productv1.PublishThingModelDraftRequest{Etag: draft.GetEtag()}).decode(t, new(productv1.ThingModelVersion))
	a.call(t, http.MethodPost, "/api/v1/"+p.GetName()+":publish", &productv1.PublishProductRequest{}).decode(t, new(productv1.Product))
	return a.createDevice(t, p.GetName(), name)
}

// P2 设备 SDK 只订阅直连设备的系统应答。用 Paho 直接验证网关专用的 /ext/session 应答。
func (a tenantAPI) checkGatewayLogin(t *testing.T, addr string) {
	t.Helper()
	parent := a.combineDevice(t, productv1.NodeType_NODE_TYPE_GATEWAY, "life-gateway")
	child := a.combineDevice(t, productv1.NodeType_NODE_TYPE_SUB_DEVICE, "life-sensor")
	gatewayDevice, sensor := parent.GetDevice(), child.GetDevice()
	// 直连签名与代理签名相同。正确签名也不能让子设备直接建立会话。
	expectCredentialDenied(t, device.Config{
		ProductKey: sensor.GetProductKey(), DeviceName: sensor.GetDeviceName(),
		Credential: device.DeviceSecret(child.GetDeviceSecret()), Endpoints: []string{"tcp://" + addr}, AllowInsecureTransport: true,
	}, 0x87)

	et := time.Now().Add(time.Hour).Unix()
	id := gatewayDevice.GetProductKey() + "." + gatewayDevice.GetDeviceName()
	subID := sensor.GetProductKey() + "." + sensor.GetDeviceName()
	params, err := json.Marshal(map[string]any{
		"productKey": sensor.GetProductKey(), "deviceName": sensor.GetDeviceName(), "clientId": subID,
		"v": "1", "et": et, "m": "hmacsha256", "s": devicesign.Sign(subID, subID, et, []byte(child.GetDeviceSecret())),
	})
	require.NoError(t, err)
	requestID := idgen.NewString()
	payload, err := alink.EncodeRequest(alink.Request{ID: requestID, Method: "combine.login", Params: params})
	require.NoError(t, err)
	target := topic.Build(topic.KindCombineLogin, gatewayDevice.GetProductKey(), gatewayDevice.GetDeviceName(), "")
	info, err := topic.Classify(target)
	require.NoError(t, err)

	ctx := probeCtx(t)
	conn, err := new(net.Dialer).DialContext(ctx, "tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	received := make(chan *paho.Publish, 1)
	client := paho.NewClient(paho.ClientConfig{
		Conn: conn, PacketTimeout: probeTimeout,
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(p paho.PublishReceived) (bool, error) {
			select {
			case received <- p.Packet:
			case <-ctx.Done():
			}
			return true, nil
		}},
	})
	ack, err := client.Connect(ctx, &paho.Connect{
		ClientID: id, UsernameFlag: true, Username: id, PasswordFlag: true,
		Password:   []byte(devicesign.NewPassword(id, id, et, []byte(parent.GetDeviceSecret()))),
		CleanStart: true, KeepAlive: 60,
	})
	require.NoError(t, err)
	require.Zero(t, ack.ReasonCode)
	t.Cleanup(func() { assert.NoError(t, client.Disconnect(&paho.Disconnect{})) })
	subscribed, err := client.Subscribe(ctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: info.ReplyTopic(), QoS: 1}}})
	require.NoError(t, err)
	require.Equal(t, []byte{1}, subscribed.Reasons)
	published, err := client.Publish(ctx, &paho.Publish{Topic: target, QoS: 1, Payload: payload})
	require.NoError(t, err)
	require.Zero(t, published.ReasonCode)
	select {
	case packet := <-received:
		require.Equal(t, info.ReplyTopic(), packet.Topic)
		require.Equal(t, byte(1), packet.QoS)
		reply, err := alink.ParseReply(packet.Payload)
		require.NoError(t, err)
		require.Equal(t, requestID, reply.ID)
		require.Equal(t, alink.CodeUnsupported, reply.Code)
	case <-ctx.Done():
		t.Fatal("未收到网关 combine/login 应答")
	}
	absent := a.call(t, http.MethodGet, "/api/v1/"+deviceSessionName(sensor), nil)
	require.Equal(t, http.StatusNotFound, absent.status)
	require.Equal(t, "DEVICE_SESSION_NOT_FOUND", absent.body.Reason)
}
