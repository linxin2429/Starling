//go:build integration

package server

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// T2 的装配与消息集成测试（设计第 16 节）：共享 Valkey 容器（开启 AOF，每个测试独占一个逻辑库）、每个测试一个进程内
// NATS（DOMAIN、DLQ、AUDIT）、TCP 上的假 iam InternalService（ListTenantStates），后端仍为 bufconn 假 iam。

var (
	aofOnce sync.Once
	errAOF  error
)

// enableAOF 在共享容器上开启 appendonly 并等待首次重写完成（WAITAOF 的前提）。
func enableAOF(t *testing.T) {
	t.Helper()
	aofOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		c := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password})
		defer func() { _ = c.Close() }()
		if errAOF = c.ConfigSet(ctx, "appendonly", "yes").Err(); errAOF != nil {
			return
		}
		for {
			info, err := c.Info(ctx, "persistence").Result()
			if err != nil {
				errAOF = err
				return
			}
			if strings.Contains(info, "aof_enabled:1") && strings.Contains(info, "aof_rewrite_in_progress:0") &&
				!strings.Contains(info, "aof_rewrite_scheduled:1") {
				return
			}
			select {
			case <-ctx.Done():
				errAOF = ctx.Err()
				return
			case <-time.After(50 * time.Millisecond): // 等待容器内的 AOF 重写（外部进程）
			}
		}
	})
	require.NoError(t, errAOF)
}

// freeDBs 是可分配的逻辑库（1～15；0 留给 T1 的用例）。
var freeDBs = func() chan int {
	c := make(chan int, 15)
	for db := 1; db <= 15; db++ {
		c <- db
	}
	return c
}()

// allocDB 分配一个独占的逻辑库（没有空闲时等待），测试结束时清空并归还。
func allocDB(t *testing.T) int {
	t.Helper()
	db := <-freeDBs
	t.Cleanup(func() {
		c := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password, DB: db})
		defer func() { _ = c.Close() }()
		assert.NoError(t, c.FlushDB(context.Background()).Err())
		freeDBs <- db
	})
	return db
}

// newNATS 启动进程内 NATS 并创建 DOMAIN、DLQ、AUDIT，返回客户端地址。
func newNATS(t *testing.T) string {
	t.Helper()
	url := mqtest.RunServer(t)
	conn := natsConn(t, url)
	o := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(context.Background(), conn.JetStream(), mq.DomainStream(o),
		mq.DLQStream(o), mq.AuditStream(o)))
	return url
}

func natsConn(t *testing.T, url string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	c, err := mq.Connect(context.Background(), cfg, mq.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// fakeInternal 是 TCP 上的假 iam InternalService：ListTenantStates 一页返回全部租户；gate 非 nil 时阻塞到关闭。
type fakeInternal struct {
	iamv1.UnimplementedInternalServiceServer
	mu     sync.Mutex
	states map[uuid.UUID]*iamv1.TenantState
	gate   chan struct{}
	calls  int
}

func newFakeInternal() *fakeInternal {
	return &fakeInternal{states: map[uuid.UUID]*iamv1.TenantState{}}
}

func (f *fakeInternal) set(id uuid.UUID, state iamv1.Tenant_State, version int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states[id] = &iamv1.TenantState{TenantId: id.String(), State: state, AggregateVersion: version}
}

// block 使之后的 ListTenantStates 阻塞，返回放行函数。
func (f *fakeInternal) block() (release func()) {
	gate := make(chan struct{})
	f.mu.Lock()
	f.gate = gate
	f.mu.Unlock()
	return func() {
		f.mu.Lock()
		f.gate = nil
		f.mu.Unlock()
		close(gate)
	}
}

func (f *fakeInternal) ListTenantStates(ctx context.Context, _ *iamv1.ListTenantStatesRequest,
) (*iamv1.ListTenantStatesResponse, error) {
	f.mu.Lock()
	f.calls++
	gate := f.gate
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &iamv1.ListTenantStatesResponse{}
	for _, s := range f.states {
		resp.TenantStates = append(resp.TenantStates, proto.CloneOf(s))
	}
	slices.SortFunc(resp.TenantStates, func(a, b *iamv1.TenantState) int {
		return strings.Compare(a.GetTenantId(), b.GetTenantId())
	})
	return resp, nil
}

func startInternal(t *testing.T, f *fakeInternal) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 测试监听
	require.NoError(t, err)
	gs := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(gs, f)
	go func() { _ = gs.Serve(l) }()
	t.Cleanup(gs.Stop)
	return l.Addr().String()
}

// offsetClock 是偏移固定时长的时钟（签发 iat 在未来或过去的令牌）。
type offsetClock struct {
	clock.Clock
	d time.Duration
}

func (c offsetClock) Now() time.Time { return c.Clock.Now().Add(c.d) }

// t2Env 是带真实状态判定的 apigw 实例与它的依赖。
type t2Env struct {
	*env
	internal *fakeInternal
	natsURL  string
	js       jetstream.JetStream
	pub      *mq.Publisher
	rdb      *redis.Client
	db       int
	// future 签发 iat 晚于当前 2 分钟的令牌：不受测试期间纪元初始化与覆盖的影响（user_token.leeway 设为 5 分钟）。
	future *authn.UserTokenIssuer
	// past 签发 iat 早于当前 1 分钟的令牌：纪元恢复窗口内须刷新。
	past *authn.UserTokenIssuer
}

type t2Options struct {
	natsURL    string // 为空时新建进程内 NATS
	serverURL  string // 测试直连的 NATS 地址（发布与断言），为空时等于 natsURL
	valkeyAddr string // 为空时使用共享容器
	db         int    // 为 0 时分配新的逻辑库
	internal   *fakeInternal
	mutate     func(*conf.Config)
	listeners  map[string]*bufconn.Listener
}

func startT2(t *testing.T, o t2Options) *t2Env {
	t.Helper()
	enableAOF(t)
	if o.natsURL == "" {
		o.natsURL = newNATS(t)
	}
	if o.db == 0 {
		o.db = allocDB(t)
	}
	if o.internal == nil {
		o.internal = newFakeInternal()
	}
	internalAddr := startInternal(t, o.internal)
	e := startEnv(t, envOptions{keepGuard: true, listeners: o.listeners, mutate: func(c *conf.Config) {
		c.NATS.Servers = []string{o.natsURL}
		c.Cache.DB = o.db
		if o.valkeyAddr != "" {
			c.Cache.Addrs = []string{o.valkeyAddr}
		}
		c.IAMInternal.Target = "passthrough:///" + internalAddr
		c.UserToken.Leeway = 5 * time.Minute
		c.TenantState.RebuildMinInterval = 100 * time.Millisecond
		if o.mutate != nil {
			o.mutate(c)
		}
	}})
	if o.serverURL == "" {
		o.serverURL = o.natsURL
	}
	conn := natsConn(t, o.serverURL)
	rdb := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password, DB: o.db})
	t.Cleanup(func() { _ = rdb.Close() })
	te := &t2Env{
		env: e, internal: o.internal, natsURL: o.natsURL, js: conn.JetStream(),
		pub: mq.NewPublisher(conn, mq.PublisherOptions{Service: "iam"}), rdb: rdb, db: o.db,
	}
	var err error
	te.future, err = authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), e.jwks.keys,
		offsetClock{clock.Real(), 2 * time.Minute}, idgen.V7{})
	require.NoError(t, err)
	te.past, err = authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), e.jwks.keys,
		offsetClock{clock.Real(), -time.Minute}, idgen.V7{})
	require.NoError(t, err)
	return te
}

// ident 是令牌的身份。
type ident struct {
	tenant, user, session uuid.UUID
	padm                  bool
	uv                    int64
}

func newIdent(tenant uuid.UUID) ident {
	return ident{tenant: tenant, user: idgen.New(), session: idgen.New(), uv: 3}
}

func (e *t2Env) auth(t *testing.T, id ident) map[string]string {
	t.Helper()
	return e.authWith(t, e.future, id)
}

func (e *t2Env) authWith(t *testing.T, iss *authn.UserTokenIssuer, id ident) map[string]string {
	t.Helper()
	tok, _, err := iss.Issue(authn.UserClaims{
		Subject: id.user.String(), TenantID: id.tenant.String(), SessionID: id.session.String(),
		Roles: []string{"r1"}, UserVersion: id.uv, PlatformAdmin: id.padm,
	})
	require.NoError(t, err)
	return map[string]string{"Authorization": "Bearer " + tok}
}

// eventually 等待 GET path 的状态码为 want（以租户状态表、消费者等后台处理为前提的断言）。
func (e *t2Env) eventually(t *testing.T, path string, headers map[string]string, want int, reason string) reply {
	t.Helper()
	var last reply
	require.Eventually(t, func() bool {
		last = e.do(t, http.MethodGet, path, "", headers)
		return last.status == want && (reason == "" || last.body.Reason == reason)
	}, 20*time.Second, 50*time.Millisecond, "期望 %d %s", want, reason)
	return last
}

// publish 以 iam 的身份发布一条 DOMAIN 事件；ceTenant 为 ce-tenant（通常等于 tenant）。
func (e *t2Env) publish(t *testing.T, entity, action string, tenant, ceTenant uuid.UUID, version int64,
	occur time.Time, payload proto.Message,
) {
	t.Helper()
	a, err := anypb.New(payload)
	require.NoError(t, err)
	_, err = e.pub.Publish(context.Background(), mq.Event{
		Subject: mq.DomainSubject("iam", entity, action), Type: "iot.iam." + entity + "." + action + ".v1",
		Tenant: ceTenant,
		Payload: &eventv1.DomainEvent{
			Id: idgen.NewString(), Type: "iam." + entity + "." + action, Source: "iam", TenantId: tenant.String(),
			AggregateVersion: version, OccurTime: timestamppb.New(occur), Payload: a,
		},
	})
	require.NoError(t, err)
}

func (e *t2Env) revoke(t *testing.T, id ident, occur time.Time) {
	t.Helper()
	e.publish(t, "token", "revoked", id.tenant, id.tenant, 0, occur, &iamv1.TokenRevokedPayload{
		UserId: id.user.String(), SessionIds: []string{id.session.String()},
		Reason: iamv1.TokenRevokedPayload_REASON_FORCE_LOGOUT,
	})
}

func (e *t2Env) tenantEvent(t *testing.T, tenant uuid.UUID, action string, version int64) {
	t.Helper()
	var payload proto.Message = &iamv1.TenantStateChangedPayload{Disabled: action == "disabled"}
	if action == "created" {
		payload = &iamv1.TenantCreatedPayload{Code: "c"}
	}
	e.publish(t, "tenant", action, tenant, tenant, version, time.Now(), payload)
}

// waitDurable 等待 durable 被 apigw 创建。
func (e *t2Env) waitDurable(t *testing.T, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := e.js.Consumer(context.Background(), mq.StreamDomain, name)
		return err == nil
	}, 45*time.Second, 50*time.Millisecond, "durable %s 未创建", name)
}

// waitSettled 等待启动阶段的后台处理结束：两个 durable 已创建（durable 只在缺口回调成功之后创建，apigw-dom-token 的
// 回调覆盖纪元，apigw-dom-tenant 的回调删除 _synced 与 _gen），之后以 headers 访问 usersPath 得到 200（表已重新同步）。
// 只等一次 200 不够：负载高时缺口回调的写入（新建连与 WAITAOF）可能晚于启动重建落地，表随后短暂回到未同步。
func (e *t2Env) waitSettled(t *testing.T, headers map[string]string) {
	t.Helper()
	e.waitDurable(t, durableRevocations)
	e.waitDurable(t, durableTenantStates)
	e.eventually(t, usersPath, headers, http.StatusOK, "")
}

// metric 返回名为 name、标签包含全部 labels（形如 result="ok"）的序列之和。
func (e *t2Env) metric(t *testing.T, name string, labels ...string) float64 {
	t.Helper()
	var sum float64
	for l := range strings.Lines(e.metrics(t)) {
		series, value, ok := strings.Cut(strings.TrimSpace(l), " ")
		if !ok || strings.HasPrefix(l, "#") {
			continue
		}
		base, _, _ := strings.Cut(series, "{")
		if base != name {
			continue
		}
		match := true
		for _, lb := range labels {
			match = match && strings.Contains(series, lb)
		}
		if match {
			v, err := strconv.ParseFloat(value, 64)
			require.NoError(t, err, l)
			sum += v
		}
	}
	return sum
}

func (e *t2Env) waitMetric(t *testing.T, minValue float64, name string, labels ...string) {
	t.Helper()
	require.Eventually(t, func() bool { return e.metric(t, name, labels...) >= minValue }, 45*time.Second,
		50*time.Millisecond, "%s%v 未达到 %v", name, labels, minValue)
}

func (e *t2Env) epochMillis(t *testing.T) int64 {
	t.Helper()
	v, err := e.rdb.Get(context.Background(), data.KeyEpoch).Int64()
	require.NoError(t, err)
	return v
}

const usersPath = "/api/v1/users"

func TestRevocationEvents(t *testing.T) {
	t.Parallel()
	e := startT2(t, t2Options{})
	home := idgen.New()
	e.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	a, b, c := newIdent(home), newIdent(home), newIdent(home)
	e.waitSettled(t, e.auth(t, a))
	e.waitMetric(t, 1, "iot_apigw_revocation_epoch_resets_total", `reason="consumer_gap"`)

	// 强制下线：会话吊销条目写入后旧令牌被拒（同用户的其他会话不受影响）
	e.revoke(t, a, time.Now())
	r := e.eventually(t, usersPath, e.auth(t, a), http.StatusUnauthorized, "SESSION_REVOKED")
	assert.Empty(t, r.header.Get("Retry-After"))
	e.eventually(t, usersPath, e.auth(t, b), http.StatusOK, "")
	e.revoke(t, a, time.Now()) // 重复投递幂等

	// 角色变化：uv 下限提升后旧令牌需刷新，带新 uv 的令牌放行
	e.publish(t, "token", "revoked", home, home, 0, time.Now(), &iamv1.TokenRevokedPayload{
		UserId: b.user.String(), RefreshAllowed: true, MinUserVersion: 5,
		Reason: iamv1.TokenRevokedPayload_REASON_USER_ROLES_CHANGED,
	})
	e.eventually(t, usersPath, e.auth(t, b), http.StatusUnauthorized, "TOKEN_REFRESH_REQUIRED")
	b.uv = 5
	e.eventually(t, usersPath, e.auth(t, b), http.StatusOK, "")

	// 超过 entry_ttl 的事件跳过（受影响的令牌都已过期）
	e.revoke(t, c, time.Now().Add(-21*time.Minute))
	e.waitMetric(t, 1, "iot_apigw_revocation_events_total", `result="expired"`)
	e.eventually(t, usersPath, e.auth(t, c), http.StatusOK, "")

	// 永久错误（tenant_id 与 ce-tenant 不一致）转入 DLQ，后台覆盖纪元
	before := e.epochMillis(t)
	e.publish(t, "token", "revoked", home, idgen.New(), 0, time.Now(), &iamv1.TokenRevokedPayload{
		UserId: c.user.String(), SessionIds: []string{c.session.String()},
	})
	e.waitMetric(t, 1, "iot_apigw_revocation_epoch_resets_total", `reason="dlq"`)
	assert.GreaterOrEqual(t, e.epochMillis(t), before)
	assert.Equal(t, float64(1), e.metric(t, "iot_mq_dlq_messages_total", `consumer="apigw-dom-token"`,
		`reason="permanent"`))

	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_revocation_events_total", `kind="session"`, `result="applied"`),
		float64(2))
	assert.Equal(t, float64(1), e.metric(t, "iot_apigw_revocation_events_total", `kind="user_version"`,
		`result="applied"`))
	assert.Equal(t, float64(1), e.metric(t, "iot_apigw_revocation_events_total", `result="invalid"`))
	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_revocation_lag_seconds_count"), float64(3))
}

func TestTenantStateEvents(t *testing.T) {
	t.Parallel()
	e := startT2(t, t2Options{})
	home, other := idgen.New(), idgen.New()
	e.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	u := newIdent(home)
	e.waitSettled(t, e.auth(t, u))
	e.waitMetric(t, 1, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`, `trigger="startup"`)

	e.tenantEvent(t, home, "disabled", 2)
	e.eventually(t, usersPath, e.auth(t, u), http.StatusBadRequest, "TENANT_DISABLED")
	e.tenantEvent(t, home, "enabled", 3)
	e.eventually(t, usersPath, e.auth(t, u), http.StatusOK, "")

	// 伪造的极大版本 enabled 被跳变上限拦截（并触发对账），之后真实的 disabled 仍然生效。跳变触发的重建可能并入已排队的
	// 重建（设计第 5.7 节的合并语义），这里只断言之后有一次成功的重建，触发原因由 biz 单测覆盖
	rebuilds := e.metric(t, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`)
	e.tenantEvent(t, home, "enabled", 1_000_000)
	e.waitMetric(t, 1, "iot_apigw_tenant_state_events_total", `result="rejected_jump"`)
	e.waitMetric(t, rebuilds+1, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`)
	e.tenantEvent(t, home, "disabled", 4)
	e.eventually(t, usersPath, e.auth(t, u), http.StatusBadRequest, "TENANT_DISABLED")

	// tenant.created 使新租户进入表中
	e.tenantEvent(t, other, "created", 1)
	require.Eventually(t, func() bool {
		v, err := e.rdb.HGet(context.Background(), data.KeyTenantStates, idgen.Compact(other)).Result()
		return err == nil && v == "1:1"
	}, 20*time.Second, 50*time.Millisecond)

	// 永久错误（enabled 的载荷为停用）转入 DLQ，后台在已同步的表上全量重建
	e.publish(t, "tenant", "enabled", home, home, 5, time.Now(), &iamv1.TenantStateChangedPayload{Disabled: true})
	e.waitMetric(t, 1, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`, `trigger="dlq"`)

	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_tenant_state_events_total", `result="applied"`), float64(4))
	assert.Equal(t, float64(1), e.metric(t, "iot_apigw_tenant_state_events_total", `result="invalid"`))
	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_tenant_state_lag_seconds_count"), float64(4))
}

func TestStateLossRecovery(t *testing.T) {
	t.Parallel()
	e := startT2(t, t2Options{})
	ctx := context.Background()
	home := idgen.New()
	e.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	u := newIdent(home)
	e.waitSettled(t, e.auth(t, u))

	// 删除封禁哈希：已认证请求 503 并触发重建，重建后恢复。删除前阻塞 ListTenantStates，排队中的重建（缺口回调或此前
	// 未同步的请求触发）不能在断言之前写回 _synced
	release := e.internal.block()
	require.NoError(t, e.rdb.Del(ctx, data.KeyTenantStates).Err())
	r := e.do(t, http.MethodGet, usersPath, "", e.auth(t, u))
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "1", r.header.Get("Retry-After"))
	release()
	e.eventually(t, usersPath, e.auth(t, u), http.StatusOK, "")
	e.waitMetric(t, 1, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`, `trigger="unsynced"`)

	// 删除纪元：签发早于新纪元的令牌须刷新，之后签发的令牌放行
	require.NoError(t, e.rdb.Del(ctx, data.KeyEpoch).Err())
	resets := e.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="missing"`)
	e.eventually(t, usersPath, e.authWith(t, e.past, u), http.StatusUnauthorized, "TOKEN_REFRESH_REQUIRED")
	e.eventually(t, usersPath, e.auth(t, u), http.StatusOK, "")
	assert.Equal(t, resets+1, e.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="missing"`))

	// 停用发生在表丢失期间（没有收到事件）：重建后按 iam 的状态拒绝
	e.internal.set(home, iamv1.Tenant_STATE_DISABLED, 2)
	require.NoError(t, e.rdb.Del(ctx, data.KeyTenantStates).Err())
	e.eventually(t, usersPath, e.auth(t, u), http.StatusBadRequest, "TENANT_DISABLED")
}

func TestDelegation(t *testing.T) {
	t.Parallel()
	e := startT2(t, t2Options{})
	platform, target, stopped, fresh := idgen.New(), idgen.New(), idgen.New(), idgen.New()
	e.internal.set(platform, iamv1.Tenant_STATE_ACTIVE, 1)
	e.internal.set(target, iamv1.Tenant_STATE_ACTIVE, 1)
	e.internal.set(stopped, iamv1.Tenant_STATE_DISABLED, 2)
	padm := newIdent(platform)
	padm.padm = true
	as := func(tenant uuid.UUID) map[string]string {
		return merge(e.auth(t, padm), map[string]string{"X-Tenant-Id": tenant.String()})
	}
	e.waitSettled(t, e.auth(t, padm))
	audits := func() uint64 {
		s, err := e.js.Stream(context.Background(), mq.StreamAudit)
		require.NoError(t, err)
		info, err := s.Info(context.Background())
		require.NoError(t, err)
		return info.State.Msgs
	}

	// 非 padm 带头一律 TENANT_MISMATCH；格式非法 INVALID_ARGUMENT
	r := e.do(t, http.MethodGet, usersPath, "", merge(e.auth(t, newIdent(target)),
		map[string]string{"X-Tenant-Id": platform.String()}))
	assert.Equal(t, http.StatusForbidden, r.status, r.raw)
	assert.Equal(t, "TENANT_MISMATCH", r.body.Reason)
	r = e.do(t, http.MethodGet, usersPath, "", merge(e.auth(t, padm), map[string]string{"X-Tenant-Id": "t9"}))
	assert.Equal(t, http.StatusBadRequest, r.status, r.raw)
	assert.Equal(t, "INVALID_ARGUMENT", r.body.Reason)

	// 代租户读：主体改写，apigw 写审计
	e.eventually(t, usersPath, as(target), http.StatusOK, "")
	c := e.iam.last(t)
	p := e.verifyPrincipal(t, c.md)
	assert.Equal(t, target.String(), p.TenantID)
	assert.Equal(t, platform.String(), p.HomeTenantID)
	assert.Empty(t, p.Roles)
	assert.Equal(t, principal.ScopeAll, p.DataScope)
	assert.Equal(t, uint64(1), audits())
	s, err := e.js.Stream(context.Background(), mq.StreamAudit)
	require.NoError(t, err)
	msg, err := s.GetLastMsgForSubject(context.Background(), "audit.apigw.delegation.access")
	require.NoError(t, err)
	assert.Equal(t, target.String(), msg.Header.Get(mq.HeaderTenant))
	var rec eventv1.AuditRecord
	require.NoError(t, proto.Unmarshal(msg.Data, &rec))
	assert.Equal(t, "apigw", rec.GetSource())
	assert.Equal(t, platform.String(), rec.GetActorTenantId())
	assert.Equal(t, padm.user.String(), rec.GetActor().GetId())
	assert.Equal(t, "/iot.iam.v1.UserService/ListUsers", rec.GetMethod())
	assert.Equal(t, "access", rec.GetAction())
	assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, rec.GetResult())
	assert.Equal(t, "127.0.0.1", rec.GetClientIp())

	// 后端审计的方法（audit = true）不重复写
	userPath := usersPath + "/" + idgen.NewString()
	r = e.do(t, http.MethodDelete, userPath, "", as(target))
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Equal(t, uint64(1), audits())

	// 目标租户已停用：GET 放行，非 GET 拒绝
	e.eventually(t, usersPath, as(stopped), http.StatusOK, "")
	r = e.do(t, http.MethodDelete, userPath, "", as(stopped))
	assert.Equal(t, http.StatusBadRequest, r.status, r.raw)
	assert.Equal(t, "TENANT_DISABLED", r.body.Reason)

	// 新建租户尚未收到 tenant.created：回源后放行；确定不存在：404。
	// 回源请求会并入尚未开始的其他重建（如 durable 创建后的 unsynced），也可能由期间完成的其他重建放行，
	// 因此只断言放行前有一次在 iam 写入之后成功完成的重建，不断言 trigger
	rebuilds := e.metric(t, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`)
	e.internal.set(fresh, iamv1.Tenant_STATE_ACTIVE, 1)
	e.eventually(t, usersPath, as(fresh), http.StatusOK, "")
	assert.Greater(t, e.metric(t, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`), rebuilds)
	missing := idgen.New()
	r = e.eventually(t, usersPath, as(missing), http.StatusNotFound, "TENANT_NOT_FOUND")
	assert.Contains(t, r.raw, missing.String())

	// 审计发布失败：丢弃后端响应，503
	require.NoError(t, e.js.DeleteStream(context.Background(), mq.StreamAudit))
	calls := e.iam.count()
	r = e.do(t, http.MethodGet, usersPath, "", as(target))
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "UNAVAILABLE", r.body.Reason)
	assert.NotContains(t, r.raw, "alice", "后端响应不返回给客户端")
	assert.Equal(t, calls+1, e.iam.count())
	assert.Equal(t, float64(1), e.metric(t, "iot_apigw_delegation_audit_total", `result="error"`))
	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_delegation_audit_total", `result="ok"`), float64(3))
}

// TestNATSRecovery：NATS 不可用时 apigw 启动、就绪并处理已认证请求（代租户审计 503）；NATS 恢复后在后台建立连接、
// 创建 durable（覆盖纪元）并追平事件。
func TestNATSRecovery(t *testing.T) {
	t.Parallel()
	srv := newNATS(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(srv, "nats://"))
	proxy.Cut()
	e := startT2(t, t2Options{natsURL: "nats://" + proxy.Addr(), serverURL: srv, mutate: func(c *conf.Config) {
		c.NATS.ConnectTimeout = 500 * time.Millisecond
	}})
	home, target := idgen.New(), idgen.New()
	e.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	e.internal.set(target, iamv1.Tenant_STATE_ACTIVE, 1)
	u := newIdent(home)
	u.padm = true
	e.eventually(t, usersPath, e.auth(t, u), http.StatusOK, "")
	assert.True(t, e.ready())
	r := e.do(t, http.MethodGet, usersPath, "", merge(e.auth(t, u), map[string]string{"X-Tenant-Id": target.String()}))
	assert.Equal(t, http.StatusServiceUnavailable, r.status, "NATS 未连接时代租户审计发布失败")
	_, err := e.js.Consumer(context.Background(), mq.StreamDomain, durableRevocations)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)

	proxy.Restore()
	e.waitDurable(t, durableRevocations)
	e.waitDurable(t, durableTenantStates)
	e.waitMetric(t, 1, "iot_apigw_revocation_epoch_resets_total", `reason="consumer_gap"`)
	e.revoke(t, u, time.Now())
	e.eventually(t, usersPath, e.auth(t, u), http.StatusUnauthorized, "SESSION_REVOKED")
	e.eventually(t, usersPath, merge(e.auth(t, newIdent(home)), map[string]string{}), http.StatusOK, "")
}

// startWithConsumerGap 构造相同的 DOMAIN 保留边界和阻塞的启动重建，只改变上次同步时间。
func startWithConsumerGap(t *testing.T, synced int64) (*t2Env, uuid.UUID, func()) {
	t.Helper()
	enableAOF(t)
	ctx := context.Background()
	srv := newNATS(t)
	js := natsConn(t, srv).JetStream()
	domain, err := js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	for name, subjects := range map[string][]string{
		durableRevocations:  {"dom.iam.token.revoked"},
		durableTenantStates: {"dom.iam.tenant.created", "dom.iam.tenant.disabled", "dom.iam.tenant.enabled"},
	} {
		_, err := domain.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
			Durable: name, DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckExplicitPolicy,
			FilterSubjects: subjects,
		})
		require.NoError(t, err)
	}
	pub := mq.NewPublisher(natsConn(t, srv), mq.PublisherOptions{Service: "iam"})
	home := idgen.New()
	for _, action := range []string{"token.revoked", "tenant.disabled", "user.created", "user.created"} {
		entity, act, _ := strings.Cut(action, ".")
		_, err := pub.Publish(ctx, mq.Event{
			Subject: mq.DomainSubject("iam", entity, act), Type: "iot.iam." + action + ".v1", Tenant: home,
			Payload: &eventv1.DomainEvent{TenantId: home.String()},
		})
		require.NoError(t, err)
	}
	// 停机超过保留期后，未消费的最早两条消息被删除。流的保留配置保持不变，否则启动核对会拒绝接入。
	require.NoError(t, domain.Purge(ctx, jetstream.WithPurgeSequence(3)))
	info, err := domain.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(3), info.State.FirstSeq, "最早的两条消息已被删除：FirstSeq > AckFloor + 1")

	db := allocDB(t)
	rdb := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password, DB: db})
	t.Cleanup(func() { assert.NoError(t, rdb.Close()) })
	require.NoError(t, rdb.Set(ctx, data.KeyEpoch, "1000", 0).Err())
	require.NoError(t, rdb.HSet(ctx, data.KeyTenantStates, "_synced", synced, "_gen", "old",
		idgen.Compact(home), "1:1").Err())

	internal := newFakeInternal()
	internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	release := sync.OnceFunc(internal.block())
	t.Cleanup(release)
	e := startT2(t, t2Options{natsURL: srv, db: db, internal: internal})
	require.Eventually(t, func() bool {
		v, err := rdb.Get(ctx, data.KeyEpoch).Int64()
		return err == nil && v > 1000
	}, 45*time.Second, 50*time.Millisecond, "刚被删除的吊销事件不在令牌覆盖窗口内，须覆盖纪元")
	return e, home, release
}

// TestConsumerGapOnStart：durable 已存在但未消费的消息已被删除（停机超过保留期）时，启动后覆盖纪元、删除 _synced 与
// _gen（请求 503），随后的重建完成后恢复。
func TestConsumerGapOnStart(t *testing.T) {
	t.Parallel()
	e, home, release := startWithConsumerGap(t, 1)
	require.Eventually(t, func() bool {
		n, err := e.rdb.HExists(t.Context(), data.KeyTenantStates, "_synced").Result()
		return err == nil && !n
	}, 45*time.Second, 50*time.Millisecond, "缺口回调删除 _synced")
	r := e.do(t, http.MethodGet, usersPath, "", e.auth(t, newIdent(home)))
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	release()
	e.eventually(t, usersPath, e.auth(t, newIdent(home)), http.StatusOK, "")
	e.waitMetric(t, 1, "iot_apigw_revocation_epoch_resets_total", `reason="consumer_gap"`)
}

// TestConsumerGapCoveredByTenantSync 用未来两小时的同步时间模拟已覆盖相同删除区间的租户表。
// 阻塞启动重建，直到一条新事件确实由该 durable 消费，避免只观察到回调前的旧状态。
func TestConsumerGapCoveredByTenantSync(t *testing.T) {
	t.Parallel()
	synced := time.Now().Add(2 * time.Hour).UnixMilli()
	e, home, release := startWithConsumerGap(t, synced)
	defer release()
	e.tenantEvent(t, home, "enabled", 2)
	require.Eventually(t, func() bool {
		state, err := e.rdb.HGet(t.Context(), data.KeyTenantStates, idgen.Compact(home)).Result()
		return err == nil && state == "1:2"
	}, 45*time.Second, 50*time.Millisecond, "保留全量同步结果时仍须合并新租户事件")
	got, err := e.rdb.HMGet(t.Context(), data.KeyTenantStates, "_synced", "_gen").Result()
	require.NoError(t, err)
	assert.Equal(t, []any{strconv.FormatInt(synced, 10), "old"}, got)
	r := e.do(t, http.MethodGet, usersPath, "", e.auth(t, newIdent(home)))
	assert.Equal(t, http.StatusOK, r.status, r.raw)
}

// TestReplicas：两个副本共用 NATS 与 Valkey 同时运行都能就绪；第二个副本在已同步的表上重建期间（回源被阻塞）
// 两个副本都不返回 503；运行中删除 durable 后由消费者组件重建并覆盖纪元。
func TestReplicas(t *testing.T) {
	t.Parallel()
	srv := newNATS(t)
	a := startT2(t, t2Options{natsURL: srv})
	home := idgen.New()
	a.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	u := newIdent(home)
	a.waitSettled(t, a.auth(t, u))

	blocked := newFakeInternal()
	blocked.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	blocked.gate = make(chan struct{})
	t.Cleanup(func() { close(blocked.gate) })
	b := startT2(t, t2Options{natsURL: srv, db: a.db, internal: blocked})
	require.Eventually(t, func() bool {
		blocked.mu.Lock()
		defer blocked.mu.Unlock()
		return blocked.calls > 0
	}, 20*time.Second, 50*time.Millisecond, "第二个副本的启动重建已开始")
	for _, e := range []*t2Env{a, b} {
		r := e.do(t, http.MethodGet, usersPath, "", e.auth(t, u)) // 每个副本的测试 JWKS 不同，令牌由各自的签发器签发
		assert.Equal(t, http.StatusOK, r.status, r.raw)
	}

	// 运行中删除 durable：消费者组件退避后重建，durable 将新建，覆盖纪元
	before := a.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="consumer_gap"`) +
		b.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="consumer_gap"`)
	require.NoError(t, a.js.DeleteConsumer(context.Background(), mq.StreamDomain, durableRevocations))
	require.Eventually(t, func() bool {
		return a.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="consumer_gap"`)+
			b.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="consumer_gap"`) > before
	}, 45*time.Second, 100*time.Millisecond)
	a.waitDurable(t, durableRevocations)
	a.revoke(t, u, time.Now())
	b.eventually(t, usersPath, b.auth(t, u), http.StatusUnauthorized, "SESSION_REVOKED")
}

// TestValkeyOutage：Valkey 中断期间已认证请求 503、匿名路由可用；期间的租户事件超过 MaxDeliver、非法吊销事件 Permanent
// 分别转入两个 durable 的 DLQ，两者的 DLQ 处置（表重建、纪元覆盖）在 Valkey 恢复后完成；吊销事件退避重投，恢复后生效。
func TestValkeyOutage(t *testing.T) {
	t.Parallel()
	proxy := mqtest.NewProxy(t, valkey.Addr)
	e := startT2(t, t2Options{valkeyAddr: proxy.Addr(), mutate: func(c *conf.Config) {
		c.TenantState.Consumer.MaxDeliver = 2
		c.TenantState.Consumer.RetryMax = time.Second
	}})
	home := idgen.New()
	e.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	a, b := newIdent(home), newIdent(home)
	e.eventually(t, usersPath, e.auth(t, a), http.StatusOK, "")
	e.waitDurable(t, durableTenantStates)
	e.waitDurable(t, durableRevocations)

	proxy.Cut()
	start := time.Now()
	r := e.do(t, http.MethodGet, usersPath, "", e.auth(t, a))
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Less(t, time.Since(start), time.Second, "单次调用上限使 503 远早于截止时间")
	r = e.do(t, http.MethodPost, "/api/v1/auth:login", `{"username":"a","password":"b"}`, nil)
	assert.Equal(t, http.StatusOK, r.status, r.raw)

	e.revoke(t, a, time.Now())
	e.internal.set(home, iamv1.Tenant_STATE_DISABLED, 2) // 列表中的状态（重建结果）
	e.tenantEvent(t, home, "disabled", 2)
	e.waitMetric(t, 1, "iot_mq_dlq_messages_total", `consumer="apigw-dom-tenant"`)
	e.waitMetric(t, 1, "iot_apigw_tenant_state_rebuilds_total", `result="error"`, `trigger="dlq"`)

	// 吊销侧：非法事件（tenant_id 与 ce-tenant 不一致）在 Valkey 中断期间转入 DLQ，纪元覆盖等到恢复后才完成
	before := e.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="dlq"`)
	published := time.Now()
	e.publish(t, "token", "revoked", home, idgen.New(), 0, published, &iamv1.TokenRevokedPayload{
		UserId: a.user.String(), SessionIds: []string{a.session.String()},
	})
	e.waitMetric(t, 1, "iot_mq_dlq_messages_total", `consumer="apigw-dom-token"`, `reason="permanent"`)
	assert.Equal(t, before, e.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="dlq"`),
		"Valkey 中断期间纪元覆盖不能完成")

	proxy.Restore()
	require.Eventually(t, func() bool {
		return e.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="dlq"`) > before
	}, 45*time.Second, 50*time.Millisecond, "恢复后 DLQ 处置未覆盖纪元（退避上限 30s）")
	assert.Greater(t, e.epochMillis(t), published.UnixMilli(), "纪元晚于 DLQ 事件的发布时间")
	e.waitMetric(t, 1, "iot_apigw_tenant_state_rebuilds_total", `result="ok"`, `trigger="dlq"`)
	e.eventually(t, usersPath, e.auth(t, a), http.StatusUnauthorized, "SESSION_REVOKED")
	e.eventually(t, usersPath, e.auth(t, b), http.StatusBadRequest, "TENANT_DISABLED")
	assert.Positive(t, e.metric(t, "iot_apigw_state_store_errors_total", `op="read"`))
	assert.Positive(t, e.metric(t, "iot_apigw_state_store_errors_total", `op="write"`))
	assert.Positive(t, e.metric(t, "iot_apigw_revocation_events_total", `result="error"`))
	assert.Positive(t, e.metric(t, "iot_apigw_tenant_state_events_total", `result="error"`))
}

// TestRevocationMaxDeliverDLQ：Valkey 中断期间吊销事件耗尽 MaxDeliver 转入 DLQ（缩短令牌寿命、entry_ttl 与退避），
// Valkey 恢复后 DLQ 处置覆盖纪元。
func TestRevocationMaxDeliverDLQ(t *testing.T) {
	t.Parallel()
	proxy := mqtest.NewProxy(t, valkey.Addr)
	e := startT2(t, t2Options{valkeyAddr: proxy.Addr(), mutate: func(c *conf.Config) {
		// 缩短令牌寿命与 entry_ttl，使 apigw-dom-token 的累计重投可在测试内耗尽（校验：entry_ttl ≥ ttl+leeway，MinRetryWindow ≥ entry_ttl）
		c.UserToken.TTL = time.Second
		c.UserToken.Leeway = 0
		c.Revocation.EntryTTL = 3 * time.Second
		c.Revocation.Consumer.RetryBase = time.Second
		c.Revocation.Consumer.RetryMax = time.Second
		c.Revocation.Consumer.MaxDeliver = 7 // 最短累计退避 6 × 500ms = 3s
	}})
	e.waitDurable(t, durableRevocations)
	proxy.Cut()
	// occur_time 在未来：不会因超过 entry_ttl 被跳过，只能耗尽 MaxDeliver 进入 DLQ
	e.revoke(t, newIdent(idgen.New()), time.Now().Add(time.Hour))
	e.waitMetric(t, 1, "iot_mq_dlq_messages_total", `consumer="apigw-dom-token"`, `reason="max_deliver"`)
	assert.Zero(t, e.metric(t, "iot_apigw_revocation_events_total", `result="expired"`))
	assert.Zero(t, e.metric(t, "iot_apigw_revocation_epoch_resets_total", `reason="dlq"`), "Valkey 中断期间纪元覆盖不能完成")
	proxy.Restore()
	e.waitMetric(t, 1, "iot_apigw_revocation_epoch_resets_total", `reason="dlq"`)
}

// TestValkeyBlackhole：Valkey 接受连接但不响应时，已认证请求在 1 秒内返回 503 而不是 504。
func TestValkeyBlackhole(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 只接受连接、从不应答
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		var held []net.Conn
		defer func() {
			for _, c := range held {
				_ = c.Close()
			}
		}()
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			held = append(held, c)
		}
	}()
	e := startT2(t, t2Options{valkeyAddr: l.Addr().String()})
	start := time.Now()
	r := e.do(t, http.MethodGet, usersPath, "", e.auth(t, newIdent(idgen.New())))
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Less(t, time.Since(start), time.Second)
	r = e.do(t, http.MethodPost, "/api/v1/auth:login", `{"username":"a","password":"b"}`, nil)
	assert.Equal(t, http.StatusOK, r.status, r.raw)
}

func TestResetEpochCommand(t *testing.T) {
	t.Parallel()
	enableAOF(t)
	ctx := context.Background()
	db := allocDB(t)
	rdb := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password, DB: db})
	t.Cleanup(func() { _ = rdb.Close() })
	require.NoError(t, rdb.Set(ctx, data.KeyEpoch, "1000", 0).Err())
	cfg := testConfig("http://127.0.0.1:1/.well-known/jwks.json", "unused")
	cfg.Cache.DB = db

	root := &cobra.Command{Use: "apigw"}
	root.PersistentFlags().String("config", "", "")
	root.AddCommand(revocationCommands(func(string) (conf.Config, error) { return cfg, nil })...)
	var out bytes.Buffer
	root.SetArgs([]string{"revocation", "reset-epoch"})
	root.SetOut(&out)
	root.SetErr(io.Discard)
	require.NoError(t, root.ExecuteContext(ctx))
	v, err := rdb.Get(ctx, data.KeyEpoch).Int64()
	require.NoError(t, err)
	assert.Greater(t, v, int64(1000))
	assert.Contains(t, out.String(), strconv.FormatInt(v, 10))

	// Valkey 不可用时失败
	cfg.Cache.Addrs = []string{unreachableAddr}
	require.Error(t, resetEpoch(ctx, io.Discard, &cfg))
}

// TestRevocationDuplicateDLQResetsEpoch 回归 0038 窗口：吊销事件写入 DLQ 后、执行 OnDeadLetter 与 Term 前
// 进程退出，重投命中 DLQ 去重窗口（dup=true）时仍必须触发 OnDeadLetter 覆盖纪元，使旧访问令牌立即要求刷新。
func TestRevocationDuplicateDLQResetsEpoch(t *testing.T) {
	t.Parallel()
	e := startT2(t, t2Options{})
	ctx := t.Context()
	home := idgen.New()
	e.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
	u := newIdent(home)
	e.waitSettled(t, e.auth(t, u))

	domain, err := e.js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	info, err := domain.Info(ctx)
	require.NoError(t, err)
	nextSeq := info.State.LastSeq + 1

	// 预写入相同 Nats-Msg-Id 的死信，模拟上一实例 publishDLQ 成功但在 OnDeadLetter 与 Term 前崩溃退出。
	dlqMsg := &nats.Msg{
		Subject: mq.DLQSubject(conf.Name, durableRevocations),
		Header: nats.Header{
			mq.HeaderMsgID: []string{"dlq-" + mq.StreamDomain + "-" + strconv.FormatUint(nextSeq, 10) + "-" + durableRevocations},
		},
		Data: []byte("prior-dlq"),
	}
	dlqAck, err := e.js.PublishMsg(ctx, dlqMsg)
	require.NoError(t, err)
	require.False(t, dlqAck.Duplicate)

	before := e.epochMillis(t)
	// 发布一条 Permanent 错误的吊销事件（tenant_id 与 ce-tenant 不一致），使其落入 nextSeq。
	e.publish(t, "token", "revoked", home, idgen.New(), 0, time.Now(), &iamv1.TokenRevokedPayload{
		UserId: u.user.String(), SessionIds: []string{u.session.String()},
	})

	// 消费者命中去重窗口并终止消息，不重复增加 DLQ 计数，但仍必须触发 OnDeadLetter 覆盖纪元。
	e.waitMetric(t, 1, "iot_mq_messages_handled_total", `consumer="apigw-dom-token"`, `result="term"`)
	e.waitMetric(t, 1, "iot_apigw_revocation_epoch_resets_total", `reason="dlq"`)
	assert.GreaterOrEqual(t, e.epochMillis(t), before)
	assert.Zero(t, e.metric(t, "iot_mq_dlq_messages_total", `consumer="apigw-dom-token"`, `reason="permanent"`))
	e.eventually(t, usersPath, e.authWith(t, e.past, u), http.StatusUnauthorized, "TOKEN_REFRESH_REQUIRED")
}
