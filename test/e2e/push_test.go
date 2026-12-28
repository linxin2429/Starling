//go:build e2e

package e2e

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	device "github.com/linxin2429/Starling/sdk/device-go"
	"github.com/linxin2429/Starling/test/internal/pushclient"
)

func (p tenantAPI) pushSocket(t *testing.T, sub *pushv1.Subscription) *pushclient.Socket {
	t.Helper()
	base := requireEnv(t, "PUSH_URL")["PUSH_URL"]
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	conn, err := pushclient.Dial(ctx, base, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("关闭推送连接: %v", err)
		}
	})
	token := strings.TrimPrefix(p.auth["Authorization"], "Bearer ")
	require.NoError(t, conn.Authenticate(ctx, "auth", token))
	frame, err := conn.Read(ctx)
	require.NoError(t, err)
	require.NoError(t, pushclient.FrameError(frame))
	require.Equal(t, pushv1.SessionStatus_STATE_ACTIVE, frame.GetSession().GetState())
	require.NoError(t, conn.Subscribe(ctx, "sub", sub))
	frame, err = conn.Read(ctx)
	require.NoError(t, err)
	require.NoError(t, pushclient.FrameError(frame))
	status := frame.GetSubscription()
	require.Equal(t, sub.GetSubscriptionId(), status.GetSubscriptionId())
	require.ElementsMatch(t, sub.GetTypes(), status.GetActiveTypes())
	require.Empty(t, status.GetUnavailableDevices())
	return conn
}

// subscribePushProperties 在注入调试消息之前确认订阅已生效，避免把注入和服务端建立索引的先后当成测试条件。
func (p tenantAPI) subscribePushProperties(t *testing.T, resource string) func(*testing.T) *pushv1.PropertyUpdate {
	t.Helper()
	conn := p.pushSocket(t, &pushv1.Subscription{
		SubscriptionId: "debug", Devices: []string{resource},
		Types: []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY},
	})
	return func(t *testing.T) *pushv1.PropertyUpdate {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		for {
			frame, err := conn.Read(ctx)
			require.NoError(t, err)
			require.NoError(t, pushclient.FrameError(frame))
			if frame.GetProperty() != nil {
				return frame.GetProperty()
			}
		}
	}
}

// 双通道从订阅确认开始分别记录到达时间，断线后不以回读的基线代替实际投递。
type pushDelivery struct {
	at    time.Time
	frame *pushv1.ServerFrame
	err   error
}

type pushLink struct {
	inbox chan pushDelivery
	first chan net.Conn
}

type pushPair [2]pushLink

func (p tenantAPI) pushClients(t *testing.T, sub *pushv1.Subscription) pushPair {
	t.Helper()
	links := p.startPushClients(t, sub)
	links.subscribed(t, sub)
	return links
}

// startPushClients 允许隔离测试逐项核对部分授权的订阅结果。
func (p tenantAPI) startPushClients(t *testing.T, sub *pushv1.Subscription) pushPair {
	t.Helper()
	endpoint := requireEnv(t, "PUSH_URL")["PUSH_URL"]
	login := pushclient.NewLogin(strings.TrimPrefix(p.auth["Authorization"], "Bearer "), nil)
	var links pushPair
	ctx, cancel := context.WithCancel(t.Context())
	var group sync.WaitGroup
	t.Cleanup(func() { cancel(); group.Wait() })
	for idx := range links {
		link := pushLink{inbox: make(chan pushDelivery, 64), first: make(chan net.Conn, 1)}
		links[idx] = link
		var once sync.Once
		transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := new(net.Dialer).DialContext(ctx, network, address)
			if err == nil {
				once.Do(func() { link.first <- conn })
			}
			return conn, err
		}}
		t.Cleanup(transport.CloseIdleConnections)
		record := func(d pushDelivery) {
			select {
			case <-ctx.Done():
			case link.inbox <- d:
			}
		}
		c := pushclient.Client{
			Endpoints: []string{endpoint}, Login: login, SSE: idx == 1, Subscriptions: []*pushv1.Subscription{sub},
			HTTP:         &http.Client{Transport: transport},
			OnFrame:      func(f *pushv1.ServerFrame) { record(pushDelivery{at: time.Now(), frame: f}) },
			OnDisconnect: func(err error) { record(pushDelivery{err: err}) },
		}
		group.Go(func() {
			if err := c.Run(ctx); err != nil {
				record(pushDelivery{err: err})
			}
		})
	}
	return links
}

func (l pushPair) subscribed(t *testing.T, sub *pushv1.Subscription) {
	t.Helper()
	l.expect(t, 20*time.Second, func(f *pushv1.ServerFrame) bool {
		if s := f.GetSubscription(); s != nil {
			require.Equal(t, sub.GetSubscriptionId(), s.GetSubscriptionId())
			require.ElementsMatch(t, sub.GetTypes(), s.GetActiveTypes())
			require.Empty(t, s.GetUnavailableDevices())
			return true
		}
		return false
	})
}

// 只切断两条真实 TCP 连接，保留同一登录会话和客户端循环。两端均应自动重新订阅。
func (l pushPair) disconnect(t *testing.T, sub *pushv1.Subscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for idx, link := range l {
		select {
		case conn := <-link.first:
			require.NoError(t, conn.Close())
		case <-ctx.Done():
			t.Fatalf("推送通道 %d 未取得首条 TCP 连接", idx)
		}
	}
	for idx, link := range l {
		for {
			select {
			case <-ctx.Done():
				t.Fatalf("推送通道 %d 未感知断线", idx)
			case d := <-link.inbox:
				if d.frame.GetHeartbeat() != nil {
					continue
				}
				require.Error(t, d.err)
			}
			break
		}
	}
	l.subscribed(t, sub)
}

func (l pushPair) expect(t *testing.T, limit time.Duration, match func(*pushv1.ServerFrame) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	for idx, link := range l {
		for {
			select {
			case <-ctx.Done():
				t.Fatalf("推送通道 %d 未收到期望的消息", idx)
			case d := <-link.inbox:
				require.NoError(t, d.err)
				require.NoError(t, pushclient.FrameError(d.frame))
				require.Nil(t, d.frame.GetDataLoss())
				if !match(d.frame) {
					continue
				}
			}
			break
		}
	}
}

func TestPushDeviceUpdates(t *testing.T) {
	_, owner := newGateway(t).tenantAdmin(t)
	p := sdkProduct(t, owner, false)
	d, cfg := p.device(t, "push-device")
	c, err := device.New(cfg)
	require.NoError(t, err)
	require.NoError(t, c.HandleService("echo", func(_ context.Context, req device.ServiceCall) (any, error) { return req.Params, nil }))
	sub := &pushv1.Subscription{
		SubscriptionId: "monitor", Devices: []string{d.GetName()},
		Types: []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY, pushv1.UpdateType_UPDATE_TYPE_STATUS, pushv1.UpdateType_UPDATE_TYPE_COMMAND},
	}
	links := owner.pushClients(t, sub)
	state := func(want devicev1.DeviceConnectivity_State) {
		links.expect(t, sdkWait, func(f *pushv1.ServerFrame) bool {
			got := f.GetStatus()
			return got.GetDevice() == d.GetName() && got.GetEpoch() > 0 && got.GetState() == want
		})
	}
	stop := sdkRun(t, c)
	state(devicev1.DeviceConnectivity_STATE_ONLINE)
	report := func(value float64) {
		ctx, cancel := context.WithTimeout(t.Context(), sdkWait)
		defer cancel()
		receipt, err := c.ReportProperties(ctx, device.Properties{"v1": value})
		require.NoError(t, err)
		require.True(t, receipt.Committed)
		links.expect(t, sdkWait, func(f *pushv1.ServerFrame) bool {
			u := f.GetProperty()
			if u.GetDevice() != d.GetName() {
				return false
			}
			require.NotEmpty(t, u.GetMid())
			require.False(t, u.GetSimulated())
			require.Len(t, u.GetSamples(), 1)
			require.Equal(t, value, u.GetSamples()[0].GetValue().GetDoubleValue())
			return true
		})
	}
	report(14.5)
	links.disconnect(t, sub)
	report(15.5)
	p.state(t, d, devicev1.Device_STATE_ONLINE)
	cmd := p.invoke(t, d, "echo", map[string]any{"n": 12})
	links.expect(t, sdkWait, func(f *pushv1.ServerFrame) bool {
		u := f.GetCommand()
		if u.GetCommand() != cmd.GetName() || u.GetState() != commandv1.Command_STATE_SUCCEEDED {
			return false
		}
		require.Equal(t, d.GetName(), u.GetDevice())
		require.Positive(t, u.GetRevision())
		require.EqualValues(t, 200, u.GetReplyCode())
		return true
	})
	stop()
	state(devicev1.DeviceConnectivity_STATE_OFFLINE)
}

func (l pushPair) task(t *testing.T, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	for idx, link := range l {
		var progress, finished bool
		for !progress || !finished {
			select {
			case <-ctx.Done():
				t.Fatalf("通道 %d 未收到任务 %s 的进度和终态，进度=%v 终态=%v", idx, name, progress, finished)
			case d := <-link.inbox:
				require.NoError(t, d.err)
				require.NoError(t, pushclient.FrameError(d.frame))
				require.Nil(t, d.frame.GetDataLoss())
				u := d.frame.GetTask()
				if u.GetTask() != name {
					continue
				}
				require.NotNil(t, u.GetUpdateTime())
				require.NoError(t, u.GetUpdateTime().CheckValid())
				require.WithinDuration(t, u.GetUpdateTime().AsTime(), d.at, 5*time.Second)
				if u.GetState() >= eventv1.TaskUpdate_STATE_SUCCEEDED {
					require.Equal(t, eventv1.TaskUpdate_STATE_SUCCEEDED, u.GetState(), u.GetErrorReason())
					require.EqualValues(t, 100, u.GetProgressPercent())
					finished = true
				} else if u.GetState() == eventv1.TaskUpdate_STATE_RUNNING && u.GetProgressPercent() > 0 {
					require.Less(t, u.GetProgressPercent(), int32(100))
					progress = true
				}
			}
		}
	}
}

func TestPushTaskUpdates(t *testing.T) {
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	product := sdkProduct(t, owner, false)
	sub := &pushv1.Subscription{SubscriptionId: "tasks", Types: []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_TASK}}
	links := owner.pushClients(t, sub)
	body := []byte("deviceName,displayName,tags\npush-import,pump,region=sh\n")
	var upload devicev1.GenerateDeviceImportUploadUrlResponse
	owner.call(t, http.MethodPost, "/api/v1/deviceImportTasks:generateUploadUrl",
		&devicev1.GenerateDeviceImportUploadUrlRequest{ContentLengthBytes: int64(len(body))}).decodePrivate(t, &upload)
	taskObject(t, requireEnv(t, "S3_ENDPOINT")["S3_ENDPOINT"], upload.GetUploadUrl(), upload.GetHeaders(), body)
	var imp devicev1.DeviceImportTask
	owner.call(t, http.MethodPost, "/api/v1/deviceImportTasks", &devicev1.DeviceImportTask{
		Product: product.product.GetName(), UploadId: upload.GetUploadId(),
	}).decode(t, &imp)
	links.task(t, imp.GetName())
	var exp devicev1.DeviceExportTask
	owner.call(t, http.MethodPost, "/api/v1/deviceExportTasks", &devicev1.DeviceExportTask{Filter: `device_name="push-import"`}).decode(t, &exp)
	links.task(t, exp.GetName())

	platform := tenantAPI{g: g, auth: g.padm(t)}
	replayLinks := platform.pushClients(t, sub)
	// 批量重放只选择本轮创建的合法属性死信。截断事件只在最后的独立验收阶段注入。
	g.replayPropertyDLQ(t, tenant, owner, platform.auth, func(msg *datav1.DlqMessage) {
		var replay datav1.DlqReplayTask
		platform.call(t, http.MethodPost, "/api/v1/dlqReplayTasks", &datav1.DlqReplayTask{
			Consumer: msg.GetConsumer(), MessageStartTime: msg.GetCreateTime(),
		}).decode(t, &replay)
		replayLinks.task(t, replay.GetName())
		var completed datav1.DlqReplayTask
		platform.call(t, http.MethodGet, "/api/v1/"+replay.GetName(), nil).decode(t, &completed)
		require.Equal(t, datav1.DlqReplayTask_STATE_SUCCEEDED, completed.GetState())
		result := completed.GetResult()
		require.EqualValues(t, 1, result.GetReplayedCount())
		require.Zero(t, result.GetRejectedCount())
		require.Zero(t, result.GetUnconfirmedCount())
		require.Equal(t, result.GetTotalCount(), result.GetReplayedCount()+result.GetSkippedCount())
	})
}

func waitPushSession(t *testing.T, ws *pushclient.Socket, state pushv1.SessionStatus_State) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		f, err := ws.Read(ctx)
		require.NoError(t, err)
		require.NoError(t, pushclient.FrameError(f))
		if f.GetSession().GetState() == state {
			return
		}
	}
}

func (g *gateway) renewPush(t *testing.T, ws *pushclient.Socket, s userSession) userSession {
	t.Helper()
	waitPushSession(t, ws, pushv1.SessionStatus_STATE_REAUTHENTICATION_REQUIRED)
	var updated iamv1.RefreshTokenResponse
	g.call(t, http.MethodPost, "/api/v1/auth:refreshToken", &iamv1.RefreshTokenRequest{RefreshToken: s.refresh}, nil).decodePrivate(t, &updated)
	tokens := updated.GetTokens()
	require.NotEmpty(t, tokens.GetAccessToken())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, ws.Authenticate(ctx, "renew", tokens.GetAccessToken()))
	waitPushSession(t, ws, pushv1.SessionStatus_STATE_ACTIVE)
	return userSession{access: tokens.GetAccessToken(), refresh: tokens.GetRefreshToken()}
}

func assertPushTermination(t *testing.T, ws *pushclient.Socket, token, reason string, sub *pushv1.Subscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		f, err := ws.Read(ctx)
		require.NoError(t, err)
		if e := f.GetError(); e != nil {
			require.Equal(t, reason, e.GetReason())
			require.True(t, e.GetClosing())
			break
		}
	}
	_, err := ws.Read(ctx)
	require.Error(t, err)
	require.NoError(t, ctx.Err())
	endpoint := requireEnv(t, "PUSH_URL")["PUSH_URL"]
	next, err := pushclient.Dial(ctx, endpoint, nil)
	require.NoError(t, err)
	defer next.Close()
	require.NoError(t, next.Authenticate(ctx, "a", token))
	f, err := next.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, reason, f.GetError().GetReason())
	stream, err := pushclient.OpenStream(ctx, endpoint, nil, token, sub)
	if stream != nil {
		require.NoError(t, stream.Close())
	}
	require.ErrorContains(t, err, reason)
}

func TestPushPermissionChanges(t *testing.T) {
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	p := sdkProduct(t, owner, false)
	d, cfg := p.device(t, "push-permission")
	c, err := device.New(cfg)
	require.NoError(t, err)
	sdkRun(t, c)
	role := func(code string) *iamv1.Role {
		var got iamv1.Role
		owner.call(t, http.MethodPost, "/api/v1/roles", &iamv1.Role{
			Code: code, DisplayName: code, DataScope: iamv1.DataScope_DATA_SCOPE_ALL, Permissions: []string{"data:property:read"},
		}).decode(t, &got)
		return &got
	}
	first, second := role("push_first"), role("push_second")
	var user iamv1.User
	owner.call(t, http.MethodPost, "/api/v1/users", &iamv1.User{
		Username: "watcher", DisplayName: "推送读者", Password: iamInitialPassword, Roles: []string{first.GetName()},
	}).decode(t, &user)
	session := g.firstLogin(t, tenant.code, user.GetUsername())
	sub := &pushv1.Subscription{
		SubscriptionId: "permission", Devices: []string{d.GetName()}, Types: []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY},
	}
	ws := tenantAPI{g: g, auth: session.auth()}.pushSocket(t, sub)
	verify := func(value float64) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		_, err := c.ReportProperties(ctx, device.Properties{"v1": value})
		require.NoError(t, err)
		for {
			f, err := ws.Read(ctx)
			require.NoError(t, err)
			require.NoError(t, pushclient.FrameError(f))
			if f.GetProperty() == nil {
				continue
			}
			require.Equal(t, d.GetName(), f.GetProperty().GetDevice())
			require.Len(t, f.GetProperty().GetSamples(), 1)
			require.Equal(t, value, f.GetProperty().GetSamples()[0].GetValue().GetDoubleValue())
			return
		}
	}
	verify(10.5)
	owner.call(t, http.MethodPatch, "/api/v1/"+first.GetName()+"?updateMask=permissions",
		&iamv1.Role{Permissions: []string{"data:property:read", "data:statusLog:read"}, Etag: first.GetEtag()}).decode(t, &iamv1.Role{})
	session = g.renewPush(t, ws, session)
	verify(11.5)

	// 租户权限版本对管理员同样生效，使用更新后的声明继续操作。
	var admin iamv1.LoginResponse
	g.login(t, tenant.code, "admin", iamFirstPassword, nil).decodePrivate(t, &admin)
	adminToken := admin.GetTokens().GetAccessToken()
	owner.auth = gwBearer(adminToken)
	owner.call(t, http.MethodPost, "/api/v1/"+user.GetName()+":assignRoles",
		&iamv1.AssignUserRolesRequest{Roles: []string{second.GetName()}}).decode(t, &iamv1.User{})
	session = g.renewPush(t, ws, session)
	verify(12.5)
	owner.call(t, http.MethodPost, "/api/v1/"+user.GetName()+":forceLogout", &iamv1.ForceLogoutUserRequest{}).
		decode(t, &iamv1.ForceLogoutUserResponse{})
	assertPushTermination(t, ws, session.access, "SESSION_REVOKED", sub)
	adminWS := owner.pushSocket(t, sub)
	g.call(t, http.MethodPost, "/api/v1/"+tenant.name+":disable", &iamv1.DisableTenantRequest{}, g.padm(t)).decode(t, &iamv1.Tenant{})
	assertPushTermination(t, adminWS, adminToken, "TENANT_DISABLED", sub)
}
