//go:build integration

package server

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/coder/websocket"
	googleuuid "github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/push/conf"
	"github.com/linxin2429/Starling/services/push/internal/biz"
	"github.com/linxin2429/Starling/services/push/internal/data"
	"github.com/linxin2429/Starling/services/push/internal/service"
)

type backend struct {
	verifier *authn.PrincipalTokenVerifier
}

func (b *backend) authorize(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	token := md.Get(grpcx.HeaderPrincipal)
	if len(token) != 1 || len(md.Get("baggage")) > 0 {
		return errors.New("入站令牌或 baggage 不符合约定")
	}
	p, err := b.verifier.VerifyPrincipalToken(ctx, token[0])
	if err != nil {
		return err
	}
	if !p.IsService() || p.ID != conf.Name {
		return errors.New("没有以 push 服务身份访问")
	}
	return nil
}

type iamBackend struct {
	iamv1.UnimplementedInternalServiceServer
	backend
	pv atomic.Int64
}

func (i *iamBackend) ResolveRolePermissions(ctx context.Context, req *iamv1.ResolveRolePermissionsRequest) (
	*iamv1.ResolveRolePermissionsResponse, error,
) {
	if err := i.authorize(ctx); err != nil {
		return nil, err
	}
	if req.GetTenantId() == "" || req.GetRole() != "viewer" {
		return nil, errors.New("权限参数缺失")
	}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: biz.PermissionCodes(), PermVersion: i.pv.Load()}, nil
}

type deviceBackend struct {
	devicev1.UnimplementedInternalServiceServer
	backend
	denied atomic.Bool
}

func (d *deviceBackend) ResolveDeviceTargets(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest) (
	*devicev1.ResolveDeviceTargetsResponse, error,
) {
	if err := d.authorize(ctx); err != nil {
		return nil, err
	}
	if req.GetTenantId() == "" || len(req.GetScope().GetDepartmentIds()) != 1 ||
		int32(req.GetScope().GetDataScope()) != int32(principal.ScopeOrgAndBelow) {
		return nil, errors.New("设备目录未收到完整的数据范围")
	}
	var resp devicev1.ResolveDeviceTargetsResponse
	if !d.denied.Load() {
		for _, id := range req.GetDeviceIds().GetDeviceIds() {
			resp.Targets = append(resp.Targets, &devicev1.DeviceTarget{DeviceId: id})
		}
	}
	return &resp, nil
}

func startNATS(t *testing.T) (string, string, *nats.Conn) {
	t.Helper()
	access, publisher := rand.Text(), rand.Text()
	config := fmt.Sprintf(`port: 4222
jetstream { store_dir: "/data" }
authorization {
  users: [
    { user: "push", password: "%s", permissions: {
      publish: { allow: ["$JS.API.INFO"] }
      subscribe: { allow: ["rt.>", "dom.iam.permission.changed", "dom.iam.token.revoked", "dom.iam.tenant.disabled", "_INBOX.>"] }
    } },
    { user: "missing-revocations", password: "%s", permissions: {
      publish: { allow: ["$JS.API.INFO"] }
      subscribe: { allow: ["rt.>", "dom.iam.permission.changed", "dom.iam.tenant.disabled", "_INBOX.>"] }
    } },
    { user: "source", password: "%s" }
  ]
}
`, access, access, publisher)
	ctx := t.Context()
	ctr, err := testcontainers.Run(ctx, testutil.NATSImage,
		testcontainers.WithExposedPorts("4222/tcp"),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader: strings.NewReader(config), ContainerFilePath: "/push.conf", FileMode: 0o644,
		}),
		testcontainers.WithCmd("-c", "/push.conf"),
		testcontainers.WithWaitStrategy(wait.ForLog("Server is ready")))
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	url, err := ctr.PortEndpoint(ctx, "4222/tcp", "nats")
	require.NoError(t, err)
	pub, err := nats.Connect(url, nats.UserInfo("source", publisher))
	require.NoError(t, err)
	t.Cleanup(pub.Close)
	return url, access, pub
}

type environment struct {
	cfg      conf.Config
	pub      *nats.Conn
	proxy    *mqtest.Proxy
	iam      *iamBackend
	device   *deviceBackend
	signing  *authn.KeySet
	replicas []*replica
	target   string
}

type replica struct {
	h      *Handle
	cancel context.CancelFunc
}

func setup(t *testing.T) *environment {
	t.Helper()
	url, pass, publisher := startNATS(t)
	i := &environment{
		pub: publisher, proxy: mqtest.NewProxy(t, strings.TrimPrefix(url, "nats://")),
		iam: &iamBackend{}, device: &deviceBackend{}, target: idgen.NewString(),
	}
	i.iam.pv.Store(1)
	userKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	i.signing, err = authn.NewKeySet(&userKey)
	require.NoError(t, err)
	jwks := httptest.NewServer(authn.JWKSHandler(i.signing, time.Minute))
	t.Cleanup(jwks.Close)
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	key.ID = "pushdev1"
	keys, err := authn.NewKeySet(&key)
	require.NoError(t, err)
	private, err := key.MarshalPEM()
	require.NoError(t, err)

	cfg := conf.DefaultConfig()
	cfg.App.Shutdown.DrainDelay = 0
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.HTTP.Addr = "127.0.0.1:0"
	cfg.IAM.Target = "passthrough:///iam"
	cfg.Device.Target = "passthrough:///device"
	cfg.JWKS.URL = jwks.URL
	cfg.NATS.Servers = []string{url}
	cfg.NATS.Password = pass
	cfg.NATS.ReconnectWait = 40 * time.Millisecond
	cfg.NATS.ReconnectJitter = 10 * time.Millisecond
	cfg.ServiceToken.Keys = map[string]conf.SigningKey{key.ID: {PrivateKey: string(private)}}
	cfg.Realtime.UnsubscribeDelay = 200 * time.Millisecond
	cfg.Visibility.OrgTreeDelay = 30 * time.Millisecond
	cfg.Visibility.OrgTreeJitter = 0
	cfg.Visibility.OrgTreeRecheckAfter = 150 * time.Millisecond
	cfg.Session.DrainWindow = 3 * time.Second
	i.cfg = cfg
	for _, b := range []struct {
		b        *backend
		audience string
	}{{&i.iam.backend, authn.AudienceInternalIAM}, {&i.device.backend, "iot-internal"}} {
		tc := cfg.ServiceToken.PrincipalTokenConfig
		tc.Audience = b.audience
		b.b.verifier, err = authn.NewPrincipalTokenVerifier(tc, keys, clock.Real())
		require.NoError(t, err)
	}
	listener := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(s, i.iam)
	devicev1.RegisterInternalServiceServer(s, i.device)
	var g errgroup.Group
	g.Go(func() error { return s.Serve(listener) })
	t.Cleanup(func() { s.Stop(); require.NoError(t, g.Wait()) })
	dial := []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	})}
	t.Run("缺少吊销订阅权限时启动失败", func(t *testing.T) {
		c := cfg
		c.NATS.User = "missing-revocations"
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		a, err := app.New(ctx, c.App, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
		require.NoError(t, err)
		h, err := register(ctx, a, &c, clientOptions{iam: dial, device: dial})
		if err != nil {
			require.NoError(t, a.Close(t.Context()))
			t.Fatal(err)
		}
		require.ErrorIs(t, h.Run(ctx), nats.ErrPermissionViolation)
	})
	for n := range 2 {
		c := cfg
		if n == 0 {
			c.NATS.Servers = []string{"nats://" + i.proxy.Addr()}
		}
		i.replicas = append(i.replicas, startReplica(t, &c, dial))
	}
	return i
}

func startReplica(t *testing.T, cfg *conf.Config, opts []grpc.DialOption) *replica {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	a, err := app.New(ctx, cfg.App, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	h, err := register(ctx, a, cfg, clientOptions{iam: opts, device: opts})
	if err != nil {
		cancel()
		require.NoError(t, a.Close(t.Context()))
		t.Fatal(err)
	}
	var group errgroup.Group
	group.Go(func() error { return h.Run(ctx) })
	t.Cleanup(func() { cancel(); require.NoError(t, group.Wait()) })
	r := &replica{h: h, cancel: cancel}
	require.Eventually(t, func() bool { return r.ready(t) }, 8*time.Second, 30*time.Millisecond)
	return r
}

func (r *replica) ready(t *testing.T) bool {
	t.Helper()
	addr := r.h.AdminAddr()
	if addr == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/readyz", http.NoBody)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (r *replica) metric(name string, want map[string]string) float64 {
	groups, err := r.h.app.Metrics().Gather()
	if err != nil {
		return -1
	}
	var value float64
	for _, g := range groups {
		if g.GetName() != name {
			continue
		}
		for _, m := range g.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			ok := true
			for key, v := range want {
				ok = ok && labels[key] == v
			}
			if ok {
				value += m.GetGauge().GetValue() + m.GetCounter().GetValue()
			}
		}
	}
	return value
}

func newClaims() authn.UserClaims {
	return authn.UserClaims{
		TenantID: idgen.NewString(), SessionID: idgen.NewString(), Subject: idgen.NewString(),
		Roles: []string{"viewer"}, PermVersion: 1, UserVersion: 1,
		DataScope: principal.ScopeOrgAndBelow, OrgIDs: []string{idgen.NewString()},
	}
}

func (i *environment) issue(t *testing.T, c authn.UserClaims, ttl time.Duration) string {
	t.Helper()
	cfg := authn.DefaultUserTokenConfig()
	if ttl > 0 {
		cfg.TTL = ttl
	}
	issuer, err := authn.NewUserTokenIssuer(cfg, i.signing, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	token, _, err := issuer.Issue(c)
	require.NoError(t, err)
	return token
}

func (r *replica) dial(t *testing.T, token string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ws, resp, err := websocket.Dial(ctx, "http://"+r.h.HTTPAddr()+service.WebSocketPath, &websocket.DialOptions{
		HTTPHeader: http.Header{"Baggage": {"untrusted=value"}},
	})
	if resp != nil && resp.Body != nil {
		require.NoError(t, resp.Body.Close())
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = ws.CloseNow() })
	authenticate(t, ws, token)
	return ws
}

func authenticate(t *testing.T, ws *websocket.Conn, token string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	raw := `{"id":"a","authenticate":{"accessToken":"` + token + `"}}`
	require.NoError(t, ws.Write(ctx, websocket.MessageText, []byte(raw)))
}

func next(ctx context.Context, c *websocket.Conn) (*pushv1.ServerFrame, error) {
	_, raw, err := c.Read(ctx)
	if err != nil {
		return nil, err
	}
	f := &pushv1.ServerFrame{}
	if err := protojson.Unmarshal(raw, f); err != nil {
		return nil, err
	}
	return f, nil
}

func frame(t *testing.T, c *websocket.Conn) *pushv1.ServerFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f, err := next(ctx, c)
	require.NoError(t, err)
	return f
}

func (i *environment) watch(t *testing.T, r *replica, token string) *websocket.Conn {
	t.Helper()
	c := r.dial(t, token)
	f := frame(t, c)
	require.Nil(t, f.GetError(), f.String())
	require.Equal(t, pushv1.SessionStatus_STATE_ACTIVE, f.GetSession().GetState())
	raw := `{"id":"s","subscribe":{"subscriptionId":"watch","types":["UPDATE_TYPE_PROPERTY"],"devices":["devices/` + i.target + `"]}}`
	require.NoError(t, c.Write(t.Context(), websocket.MessageText, []byte(raw)))
	f = frame(t, c)
	require.Nil(t, f.GetError(), f.String())
	require.Equal(t, []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY}, f.GetSubscription().GetActiveTypes())
	require.Empty(t, f.GetSubscription().GetUnavailableDevices())
	return c
}

func (i *environment) publish(t *testing.T, tenant, subject, typ string, payload proto.Message) {
	t.Helper()
	body, err := proto.Marshal(payload)
	require.NoError(t, err)
	m := nats.NewMsg(subject)
	m.Header[mq.HeaderTenant] = []string{tenant}
	m.Header[mq.HeaderType] = []string{typ}
	m.Header[mq.HeaderID] = []string{idgen.NewString()}
	m.Data = body
	require.NoError(t, i.pub.PublishMsg(m))
	require.NoError(t, i.pub.FlushTimeout(time.Second))
}

func property(tenant, device string) *eventv1.DeviceEvent {
	now := timestamppb.Now()
	return &eventv1.DeviceEvent{
		Mid: idgen.NewString(), TenantId: tenant, DeviceId: device, Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		ReceiveTime: now, EventTime: now, Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			Points: []*eventv1.PropertyPoint{{PropertyId: "temperature", SampleTime: now, Value: &eventv1.PropertyValue{
				Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 23.5},
			}}},
		}},
	}
}

func (i *environment) signal(t *testing.T, tenant, entity, action string, payload proto.Message, age time.Duration) {
	t.Helper()
	anyValue, err := anypb.New(payload)
	require.NoError(t, err)
	body := &eventv1.DomainEvent{Id: idgen.NewString(), TenantId: tenant, OccurTime: timestamppb.New(time.Now().Add(-age)), Payload: anyValue}
	i.publish(t, tenant, mq.DomainSubject("iam", entity, action), "iot.iam."+entity+"."+action+".v1", body)
}

func (i *environment) revoke(t *testing.T, c authn.UserClaims, age time.Duration) {
	t.Helper()
	i.signal(t, c.TenantID, "token", "revoked", &iamv1.TokenRevokedPayload{UserId: c.Subject, SessionIds: []string{c.SessionID}}, age)
}

func (r *replica) sse(t *testing.T, token string) *bufio.Reader {
	t.Helper()
	return r.sseFor(t, token, `{"subscriptions":[{"subscriptionId":"one","types":["UPDATE_TYPE_TASK"]}]}`)
}

func (r *replica) sseFor(t *testing.T, token, body string) *bufio.Reader {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+r.h.HTTPAddr()+service.SSEPath,
		strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
	return bufio.NewReader(resp.Body)
}

func TestRealtime(t *testing.T) {
	i := setup(t)
	t.Run("两副本接收与对象权限变更", i.checkFanout)
	t.Run("告警与个人提示跨用户隔离", i.checkHints)
	t.Run("吊销与授权版本提升", i.checkRevocation)
	t.Run("租户停用", i.checkDisable)
	t.Run("断开恢复与到期兜底", i.checkReconnect)
	t.Run("上游丢弃计数", i.checkDrops)
	// 最后一个场景会关闭一个副本。
	t.Run("分散退出期间吊销仍生效", i.checkDrain)
}

func (i *environment) checkFanout(t *testing.T) {
	claims := newClaims()
	token := i.issue(t, claims, 0)
	a := i.watch(t, i.replicas[0], token)
	b := i.watch(t, i.replicas[1], token)
	conns := []*websocket.Conn{a, b}
	subject := mq.RealtimeSubject(googleuuid.MustParse(claims.TenantID), mq.EventTypeProp)
	event := property(claims.TenantID, i.target)
	i.publish(t, claims.TenantID, subject, mq.CETypePropertyReported, event)
	for _, c := range conns {
		require.Equal(t, event.GetMid(), frame(t, c).GetProperty().GetMid())
	}
	for _, r := range i.replicas {
		require.Equal(t, 1.0, r.metric("iot_push_tenant_subscriptions", nil))
		require.Equal(t, 1.0, r.metric("iot_http_requests_total", map[string]string{
			"route": service.WebSocketPath, "code": "101", "server": "realtime",
		}))
	}
	i.device.denied.Store(true)
	i.signal(t, claims.TenantID, "permission", "changed", &iamv1.PermissionChangedPayload{PermVersion: 1, OrgTreeVersion: 1}, 0)
	for _, c := range conns {
		require.Equal(t, []string{"devices/" + i.target}, frame(t, c).GetSubscription().GetUnavailableDevices())
	}
	i.publish(t, claims.TenantID, subject, mq.CETypePropertyReported, event)
	i.device.denied.Store(false)
	i.signal(t, claims.TenantID, "permission", "changed", &iamv1.PermissionChangedPayload{PermVersion: 1, OrgTreeVersion: 2}, 0)
	for _, c := range conns {
		change := frame(t, c)
		require.NotNil(t, change.GetSubscription())
		require.Empty(t, change.GetSubscription().GetUnavailableDevices())
	}
	for _, c := range conns {
		require.NoError(t, c.CloseNow())
	}
	for _, r := range i.replicas {
		require.Eventually(t, func() bool { return r.metric("iot_push_tenant_subscriptions", nil) == 0 }, 5*time.Second, 25*time.Millisecond)
	}
}

func (i *environment) checkRevocation(t *testing.T) {
	c := newClaims()
	token := i.issue(t, c, 0)
	ws := []*websocket.Conn{i.watch(t, i.replicas[0], token), i.watch(t, i.replicas[1], token)}
	sse := i.replicas[0].sse(t, token)
	i.revoke(t, c, 21*time.Minute)
	for _, r := range i.replicas {
		require.Eventually(t, func() bool {
			return r.metric("iot_iamclient_broadcast_messages_total", map[string]string{
				"subject": mq.DomainSubject("iam", "token", "revoked"), "result": "ignored",
			}) > 0
		}, 3*time.Second, 20*time.Millisecond)
	}
	i.signal(t, c.TenantID, "token", "revoked", &iamv1.TokenRevokedPayload{
		UserId: c.Subject, RefreshAllowed: true, MinUserVersion: 2,
	}, 0)
	for _, conn := range ws {
		status := frame(t, conn).GetSession()
		require.Equal(t, pushv1.SessionStatus_STATE_REAUTHENTICATION_REQUIRED, status.GetState())
		require.True(t, status.GetReauthenticationDeadlineTime().IsValid())
	}
	raw, err := io.ReadAll(sse)
	require.NoError(t, err)
	require.Contains(t, string(raw), "TOKEN_REFRESH_REQUIRED")
	c.UserVersion = 2
	fresh := i.issue(t, c, 0)
	for _, conn := range ws {
		authenticate(t, conn, token)
		require.Equal(t, "TOKEN_REFRESH_REQUIRED", frame(t, conn).GetError().GetReason())
		authenticate(t, conn, fresh)
		require.Equal(t, pushv1.SessionStatus_STATE_ACTIVE, frame(t, conn).GetSession().GetState())
	}
	i.revoke(t, c, 0)
	for n, conn := range ws {
		require.Equal(t, "SESSION_REVOKED", frame(t, conn).GetError().GetReason())
		retry := i.replicas[n].dial(t, fresh)
		require.Equal(t, "SESSION_REVOKED", frame(t, retry).GetError().GetReason())
	}
}

func (i *environment) checkDisable(t *testing.T) {
	c := newClaims()
	token := i.issue(t, c, 0)
	ws := []*websocket.Conn{i.watch(t, i.replicas[0], token), i.watch(t, i.replicas[1], token)}
	i.signal(t, c.TenantID, "tenant", "disabled", &iamv1.TenantStateChangedPayload{Disabled: true, ChangeTime: timestamppb.Now()}, 0)
	for n, conn := range ws {
		require.Equal(t, "TENANT_DISABLED", frame(t, conn).GetError().GetReason())
		retry := i.replicas[n].dial(t, token)
		require.Equal(t, "TENANT_DISABLED", frame(t, retry).GetError().GetReason())
	}
}

func (i *environment) checkReconnect(t *testing.T) {
	r := i.replicas[0]
	c := newClaims()
	token := i.issue(t, c, 5*time.Second)
	ws := i.watch(t, r, token)
	second := i.watch(t, i.replicas[1], token)
	i.proxy.Cut()
	defer i.proxy.Restore()
	require.Eventually(t, func() bool {
		return r.metric("iot_mq_connection_events_total", map[string]string{"event": "disconnected"}) > 0
	}, 2*time.Second, 20*time.Millisecond)
	i.revoke(t, c, 0)
	require.Equal(t, "SESSION_REVOKED", frame(t, second).GetError().GetReason())
	i.proxy.Restore()
	loss := frame(t, ws).GetDataLoss()
	require.Equal(t, pushv1.DataLoss_CAUSE_UPSTREAM_INTERRUPTED, loss.GetCause())
	require.Equal(t, []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY}, loss.GetTypes())
	require.Eventually(t, func() bool {
		return r.metric("iot_iamclient_broadcast_resets_total", map[string]string{
			"subject": iamclient.SubjectPermissionChanged, "reason": "reconnected",
		}) > 0
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, "TOKEN_EXPIRED", frame(t, ws).GetError().GetReason())
}

func (i *environment) checkDrops(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := mq.Connect(ctx, i.cfg.NATS)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	metric, err := data.NewMetrics(prometheus.NewRegistry(), i.cfg.Limits.Capacity)
	require.NoError(t, err)
	rt := data.Realtime{Conn: conn, Clock: clock.Real(), Metrics: metric, Options: biz.RealtimeOptions{
		PendingMessages: 2, PendingBytes: 4096,
	}}
	start := make(chan struct{}, 1)
	gate := make(chan struct{})
	tid := idgen.New()
	stream, err := rt.Subscribe(ctx, uuid.UUID(tid), func(*biz.Update) {
		select {
		case start <- struct{}{}:
		default:
		}
		select {
		case <-ctx.Done():
		case <-gate:
		}
	})
	require.NoError(t, err)
	defer func() { close(gate); require.NoError(t, stream.Close()) }()
	subject := mq.RealtimeSubject(tid, mq.EventTypeProp)
	event := property(tid.String(), i.target)
	i.publish(t, tid.String(), subject, mq.CETypePropertyReported, event)
	select {
	case <-ctx.Done():
		t.Fatal("订阅确认后未收到第一条消息")
	case <-start:
	}
	for range 12 {
		i.publish(t, tid.String(), subject, mq.CETypePropertyReported, event)
	}
	require.Eventually(t, func() bool {
		n, err := stream.Dropped()
		return err == nil && n > 0
	}, 2*time.Second, 10*time.Millisecond)
}

func (i *environment) checkDrain(t *testing.T) {
	r := i.replicas[0]
	c := newClaims()
	token := i.issue(t, c, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	results := make(chan string, 6)
	var readers errgroup.Group
	for range cap(results) {
		ws := i.watch(t, r, token)
		readers.Go(func() error {
			v, err := next(ctx, ws)
			if err != nil {
				return err
			}
			results <- v.GetError().GetReason()
			_, _, err = ws.Read(ctx)
			if websocket.CloseStatus(err) < 0 {
				return err
			}
			return nil
		})
	}
	r.cancel()
	select {
	case <-ctx.Done():
		t.Fatal("副本没有进入退出流程")
	case reason := <-results:
		require.Equal(t, "UNAVAILABLE", reason)
	}
	i.revoke(t, c, 0)
	require.NoError(t, readers.Wait())
	close(results)
	found := 0
	for reason := range results {
		if reason == "SESSION_REVOKED" {
			found++
		}
	}
	require.Positive(t, found)
}
