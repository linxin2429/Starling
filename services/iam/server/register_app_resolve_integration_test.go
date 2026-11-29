//go:build integration

package server

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/mq"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// appResolveITMethod 是 ResolveAccessKey 的完整方法名（iot_iam_internal_calls_total 的 method 标签）。
const appResolveITMethod = "/iot.iam.v1.InternalService/ResolveAccessKey"

// appResolveIT 是 ResolveAccessKey 装配用例的环境：standard 租户（appITEnv）与 apigw 的内部客户端。
type appResolveIT struct {
	*appITEnv
	internal iamv1.InternalServiceClient
	// gw 为 apigw 服务主体令牌的出站 context。
	gw context.Context
}

func newAppResolveIT(t *testing.T, e *testEnv) *appResolveIT {
	t.Helper()
	return &appResolveIT{
		appITEnv: newAppITEnv(t, e, "standard"), internal: iamv1.NewInternalServiceClient(e.conn),
		gw: withToken(e.apigw.token(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"})),
	}
}

// resolve 以 apigw 身份解析 AK。
func (x *appResolveIT) resolve(ak string) (*iamv1.ResolveAccessKeyResponse, error) {
	return x.internal.ResolveAccessKey(x.gw, &iamv1.ResolveAccessKeyRequest{AccessKeyId: ak})
}

// hit 断言 AK 命中并返回响应。
func (x *appResolveIT) hit(t *testing.T, ak string) *iamv1.ResolveAccessKeyResponse {
	t.Helper()
	resp, err := x.resolve(ak)
	require.NoError(t, err, ak)
	return resp
}

// miss 断言 AK 未命中：ACCESS_KEY_NOT_FOUND，且 not_found 计数恰好增加 1。
func (x *appResolveIT) miss(t *testing.T, ak, why string) {
	t.Helper()
	before := appResolveITCounter(t, x.e, "iot_iam_access_key_resolves_total", `result="not_found"`)
	_, err := x.resolve(ak)
	appITErr(t, err, "ACCESS_KEY_NOT_FOUND", nil)
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(grpcx.FromError(err)), why)
	after := appResolveITCounter(t, x.e, "iot_iam_access_key_resolves_total", `result="not_found"`)
	assert.InDelta(t, 1, after-before, 0, "not_found 计数：%s", why)
}

// app 经 padm 创建应用（负责人 owner、角色 roles），并签发一个长期有效的密钥。
func (x *appResolveIT) app(t *testing.T, name, owner string, roles ...string) (*iamv1.App, *iamv1.AccessKey) {
	t.Helper()
	a := x.createApp(t, name, owner, roles...)
	return a, x.issueKey(t, a.GetName())
}

// role 经 padm 创建数据范围为 ds 的自定义角色，返回资源名。
func (x *appResolveIT) role(t *testing.T, code string, ds iamv1.DataScope, perms ...string) string {
	t.Helper()
	r, err := iamv1.NewRoleServiceClient(x.e.conn).CreateRole(x.padm, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: code, DisplayName: code, DataScope: ds, Permissions: perms,
	}})
	require.NoError(t, err)
	return r.GetName()
}

// appResolveITWithTenant 把 AK 的租户段替换为 tenant（其余不变）。
func appResolveITWithTenant(ak string, tenant uuid.UUID) string {
	const prefix = "ak1-"
	return prefix + strings.ReplaceAll(tenant.String(), "-", "") + ak[len(prefix)+32:]
}

// appResolveITCounter 读取 iam /metrics 中名为 name、且包含全部 labels（形如 `k="v"`）的样本之和；不存在时为 0。
func appResolveITCounter(t *testing.T, e *testEnv, name string, labels ...string) float64 {
	t.Helper()
	resp, err := http.Get("http://" + e.handle.AdminAddr() + "/metrics") //nolint:noctx // 测试
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var sum float64
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, name+"{") {
			continue
		}
		matched := true
		for _, l := range labels {
			matched = matched && strings.Contains(line, l)
		}
		if !matched {
			continue
		}
		v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64)
		require.NoError(t, err, line)
		sum += v
	}
	require.NoError(t, sc.Err())
	return sum
}

// appResolveITLookup 以 ResolveAccessKey 实现 authn.SecretLookup（apigw 的做法）：gRPC 错误经 grpcx.FromError 还原，
// 使 NOT_FOUND 被校验方映射为 SIGNATURE_INVALID。ctx 须携带 apigw 的服务令牌。
type appResolveITLookup struct{ c iamv1.InternalServiceClient }

func (l appResolveITLookup) SecretKey(ctx context.Context, accessKey string) ([]byte, error) {
	resp, err := l.c.ResolveAccessKey(ctx, &iamv1.ResolveAccessKeyRequest{AccessKeyId: accessKey})
	if err != nil {
		return nil, grpcx.FromError(err)
	}
	return []byte(resp.GetSecretAccessKey()), nil
}

// TestRegisterAppResolve 覆盖规格 8.2：ResolveAccessKey 的调用方矩阵、成功响应、未命中条件、AK/SK 端到端验签与
// dom.iam.app.changed 的 core 订阅广播。
func TestRegisterAppResolve(t *testing.T) {
	e := startServer(t)
	e.db.CreateTenant(t, testutil.TenantSpec{
		ID: biz.PlatformTenantID, Code: biz.PlatformTenantCode, Plan: "platform", Platform: true,
	})
	t.Run("调用方矩阵", func(t *testing.T) { appResolveITCallers(t, e) })
	t.Run("成功响应", func(t *testing.T) { appResolveITFound(t, e) })
	t.Run("未命中", func(t *testing.T) { appResolveITMisses(t, e) })
	t.Run("AK/SK 端到端验签", func(t *testing.T) { appResolveITSignature(t, e) })
	t.Run("app.changed 广播", func(t *testing.T) { appResolveITBroadcast(t, e) })
}

// appResolveITCallers：只有 apigw 能解析；device、data 不在白名单，rogue 未登记（caller = unknown），用户主体与
// 受众为 iot-internal 的令牌在 grpcx 被拒。
func appResolveITCallers(t *testing.T, e *testEnv) {
	x := newAppResolveIT(t, e)
	_, key := x.app(t, "调用方", x.owner, x.lowRole)
	req := &iamv1.ResolveAccessKeyRequest{AccessKeyId: key.GetAccessKeyId()}
	calls := func(caller, result string) float64 {
		return appResolveITCounter(t, e, "iot_iam_internal_calls_total",
			`caller="`+caller+`"`, `method="`+appResolveITMethod+`"`, `result="`+result+`"`)
	}
	found := func() float64 {
		return appResolveITCounter(t, e, "iot_iam_access_key_resolves_total", `result="found"`)
	}

	allowed, hits := calls("apigw", "allowed"), found()
	x.hit(t, key.GetAccessKeyId())
	assert.InDelta(t, 1, calls("apigw", "allowed")-allowed, 0, "apigw 的调用计为 allowed")
	assert.InDelta(t, 1, found()-hits, 0, "命中计为 found")

	for _, c := range []*struct {
		s      signer
		name   string
		caller string
	}{
		{s: e.device, name: "device", caller: "device"},
		{s: e.data, name: "data", caller: "data"},
		{s: e.rogue, name: "rogue", caller: "unknown"},
	} {
		denied := calls(c.caller, "denied")
		ctx := withToken(c.s.token(t, &principal.Principal{Type: principal.TypeService, ID: c.name}))
		_, err := x.internal.ResolveAccessKey(ctx, req)
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)), c.name)
		assert.InDelta(t, 1, calls(c.caller, "denied")-denied, 0, "%s 的调用计为 denied", c.name)
	}

	_, err := x.internal.ResolveAccessKey(x.padm, req)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)), "内部方法只接受服务主体")

	// 受众为 iot-internal 的 apigw 令牌（grpcx 透传给业务服务的令牌）重放到 iam 被拒（ADR-0027）。
	ks, err := authn.NewKeySet(&e.apigw.key)
	require.NoError(t, err)
	foreign, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	replayed, _, err := foreign.Issue(&principal.Principal{Type: principal.TypeService, ID: "apigw"})
	require.NoError(t, err)
	_, err = x.internal.ResolveAccessKey(withToken(replayed), req)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(grpcx.FromError(err)))
}

// appResolveITFound：响应字段、数据范围按负责人部门合成、scopes 未收窄为 *、轮换宽限中的旧密钥带过期时间。
func appResolveITFound(t *testing.T, e *testEnv) {
	x := newAppResolveIT(t, e)
	below := x.role(t, "zz_below", iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, "device:*:read")
	exact := x.role(t, "aa_dept", iamv1.DataScope_DATA_SCOPE_DEPARTMENT, "device:thing:read")
	a, err := x.apps.CreateApp(x.padm, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "解析", Roles: []string{below, exact}, Owner: x.owner,
		IpAllowlist: []string{"192.0.2.1", "10.0.0.0/8"},
		RateLimit:   &iamv1.App_RateLimit{RequestsPerSecond: 50, Burst: 100},
	}})
	require.NoError(t, err)
	key := x.issueKey(t, a.GetName())

	resp := x.hit(t, key.GetAccessKeyId())
	assert.Equal(t, key.GetSecretAccessKey(), resp.GetSecretAccessKey(), "SK 与签发时相同")
	assert.Equal(t, x.tenant.String(), resp.GetTenantId())
	assert.Equal(t, t2ID(t, a.GetName()).String(), resp.GetAppId())
	assert.Equal(t, "解析", resp.GetAppDisplayName())
	assert.Equal(t, []string{"aa_dept", "zz_below"}, resp.GetRoleCodes(), "角色编码升序")
	assert.Equal(t, []string{"*"}, resp.GetScopes(), "未收窄时为 *")
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, resp.GetDataScope())
	assert.Equal(t, []string{t2ID(t, x.d1).String()}, resp.GetDepartmentIds(), "部门类按负责人部门 D1")
	assert.Equal(t, []string{"10.0.0.0/8", "192.0.2.1/32"}, resp.GetIpAllowlist())
	assert.Equal(t, a.GetIpAllowlist(), resp.GetIpAllowlist(), "白名单与应用表示一致")
	assert.True(t, proto.Equal(a.GetRateLimit(), resp.GetRateLimit()), "%v", resp.GetRateLimit())
	assert.Nil(t, resp.GetExpireTime(), "长期有效")

	// scopes 原样、限流为空时省略。
	b := x.createApp(t, "收窄", x.owner, x.lowRole)
	_, err = x.apps.UpdateApp(x.padm, &iamv1.UpdateAppRequest{
		App:        &iamv1.App{Name: b.GetName(), Scopes: []string{"device:thing:read"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"scopes"}},
	})
	require.NoError(t, err)
	resp = x.hit(t, x.issueKey(t, b.GetName()).GetAccessKeyId())
	assert.Equal(t, []string{"device:thing:read"}, resp.GetScopes())
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_ALL, resp.GetDataScope())
	assert.Empty(t, resp.GetDepartmentIds())
	assert.Nil(t, resp.GetRateLimit(), "未设置限流时省略")
	assert.Empty(t, resp.GetIpAllowlist())

	// 轮换（默认宽限）：旧密钥仍可解析且带宽限期结束时间，新密钥长期有效。
	rot, err := x.apps.RotateAccessKey(x.padm, &iamv1.RotateAccessKeyRequest{Name: key.GetName()})
	require.NoError(t, err)
	old := x.hit(t, key.GetAccessKeyId())
	require.NotNil(t, old.GetExpireTime(), "宽限中的旧密钥带 expire_time")
	assert.WithinDuration(t, time.Now().Add(biz.DefaultRotateGracePeriod), old.GetExpireTime().AsTime(), time.Minute)
	assert.Equal(t, key.GetSecretAccessKey(), old.GetSecretAccessKey())
	fresh := x.hit(t, rot.GetNewAccessKey().GetAccessKeyId())
	assert.Nil(t, fresh.GetExpireTime())
	assert.Equal(t, rot.GetNewAccessKey().GetSecretAccessKey(), fresh.GetSecretAccessKey())
}

// appResolveITMisses：每个未命中条件都返回 ACCESS_KEY_NOT_FOUND 并计 not_found；可恢复的条件恢复后重新命中。
func appResolveITMisses(t *testing.T, e *testEnv) {
	x := newAppResolveIT(t, e)
	_, key := x.app(t, "未命中", x.owner, x.lowRole)
	ak := key.GetAccessKeyId()
	x.hit(t, ak)

	unknown, _ := data.NewCredentialGenerator().NewCredentials(x.tenant)
	x.miss(t, unknown, "不存在的 AK")
	x.miss(t, "ak2-"+ak[4:], "前缀不是 ak1")
	x.miss(t, "not_an.access-key", "通过 proto pattern 但不是 AK 格式")
	other := e.db.CreateTenant(t, testutil.TenantSpec{Plan: "standard"})
	x.miss(t, appResolveITWithTenant(ak, other), "租户段换成另一个 standard 租户")
	x.miss(t, appResolveITWithTenant(ak, biz.PlatformTenantID), "伪造平台租户 ID")

	// 以 SQL 使密钥过期（保持在 30 天保留期内）。
	_, expiring := x.app(t, "过期", x.owner, x.lowRole)
	x.exec(t, "UPDATE app_access_key SET expire_at = now() - interval '1 hour' WHERE tenant_id = ? AND id = ?",
		x.tenant, appITKeyID(t, expiring.GetName()))
	x.miss(t, expiring.GetAccessKeyId(), "密钥已过期")

	// DisableApp 之后未命中，EnableApp 后恢复。
	a, k := x.app(t, "禁用", x.owner, x.lowRole)
	_, err := x.apps.DisableApp(x.padm, &iamv1.DisableAppRequest{Name: a.GetName()})
	require.NoError(t, err)
	x.miss(t, k.GetAccessKeyId(), "应用已禁用")
	_, err = x.apps.EnableApp(x.padm, &iamv1.EnableAppRequest{Name: a.GetName()})
	require.NoError(t, err)
	x.hit(t, k.GetAccessKeyId())

	// DisableUser 禁用负责人（联动禁用应用）之后未命中。
	owner := x.user(t, "resolve-owner", x.d1)
	_, owned := x.app(t, "负责人", owner, x.lowRole)
	x.hit(t, owned.GetAccessKeyId())
	_, err = x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: owner})
	require.NoError(t, err)
	x.miss(t, owned.GetAccessKeyId(), "负责人已禁用")

	// 以 SQL 停用租户之后未命中，恢复后命中。
	setTenantState := func(state string) {
		require.NoError(t, e.db.App.Conn(context.Background()).
			Exec("UPDATE tenant SET state = ? WHERE id = ?", state, x.tenant).Error)
	}
	setTenantState("disabled")
	x.miss(t, ak, "租户已停用")
	setTenantState("active")
	x.hit(t, ak)

	// padm 经 TenantService 把套餐改为 basic（关闭 open_api）之后未命中，改回 standard 后恢复。
	tenants := iamv1.NewTenantServiceClient(e.conn)
	setPlan := func(plan string) {
		_, err := tenants.UpdateTenant(x.padm, &iamv1.UpdateTenantRequest{
			Tenant:     &iamv1.Tenant{Name: "tenants/" + x.tenant.String(), Plan: "plans/" + plan},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"plan"}},
		})
		require.NoError(t, err, plan)
	}
	setPlan("basic")
	x.miss(t, ak, "租户未开通 open_api")
	setPlan("standard")
	x.hit(t, ak)
}

// appResolveITSignature：以 ResolveAccessKey 实现 SecretLookup，用 AK/SK 签名的请求校验通过；错误 SK 或删除密钥后
// 为 SIGNATURE_INVALID。
func appResolveITSignature(t *testing.T, e *testEnv) {
	x := newAppResolveIT(t, e)
	_, key := x.app(t, "验签", x.owner, x.lowRole)
	nonces, err := authn.NewMemoryNonceStore(clock.Real(), 1000)
	require.NoError(t, err)
	verifier, err := authn.NewAKSKVerifier(authn.DefaultAKSKConfig(), appResolveITLookup{c: x.internal}, nonces,
		clock.Real())
	require.NoError(t, err)
	signed := func(ak string, sk []byte) *http.Request {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
			"https://api.example.com/api/v1/devices?page_size=10", strings.NewReader(`{"name":"d1"}`))
		r.Header.Set("Content-Type", "application/json")
		s, err := authn.NewAKSKSigner(ak, sk, clock.Real())
		require.NoError(t, err)
		require.NoError(t, s.Sign(r))
		return r
	}
	ak, sk := key.GetAccessKeyId(), []byte(key.GetSecretAccessKey())

	got, err := verifier.Verify(x.gw, signed(ak, sk))
	require.NoError(t, err)
	assert.Equal(t, ak, got, "校验通过并返回 AK")

	_, err = verifier.Verify(x.gw, signed(ak, []byte("wrong-secret-0123456789")))
	require.ErrorIs(t, err, authn.ErrSignatureInvalid, "错误 SK")

	_, err = x.apps.DeleteAccessKey(x.padm, &iamv1.DeleteAccessKeyRequest{Name: key.GetName()})
	require.NoError(t, err)
	_, err = verifier.Verify(x.gw, signed(ak, sk))
	require.ErrorIs(t, err, authn.ErrSignatureInvalid, "删除密钥之后")
}

// appResolveITBroadcast：两个独立的 NATS core 订阅在 DisableApp 后都收到 dom.iam.app.changed（apigw 各副本据此失效缓存）。
func appResolveITBroadcast(t *testing.T, e *testEnv) {
	x := newAppResolveIT(t, e)
	a, k1 := x.app(t, "广播", x.owner, x.lowRole)
	k2 := x.issueKey(t, a.GetName())
	appID := t2ID(t, a.GetName()).String()

	subs := make([]chan *nats.Msg, 2)
	for i := range subs {
		nc, err := nats.Connect(natsURL)
		require.NoError(t, err)
		t.Cleanup(nc.Close)
		subs[i] = make(chan *nats.Msg, 64)
		sub, err := nc.ChanSubscribe("dom.iam.app.changed", subs[i])
		require.NoError(t, err)
		t.Cleanup(func() { _ = sub.Unsubscribe() })
		require.NoError(t, nc.Flush())
	}

	_, err := x.apps.DisableApp(x.padm, &iamv1.DisableAppRequest{Name: a.GetName()})
	require.NoError(t, err)

	for i, ch := range subs {
		var (
			payload *iamv1.AppChangedPayload
			header  nats.Header
		)
		require.Eventually(t, func() bool {
			for {
				select {
				case m := <-ch:
					ev := &eventv1.DomainEvent{}
					p := &iamv1.AppChangedPayload{}
					if proto.Unmarshal(m.Data, ev) != nil || ev.GetPayload().UnmarshalTo(p) != nil ||
						p.GetAppId() != appID {
						continue
					}
					payload, header = p, m.Header
					return true
				default:
					return false
				}
			}
		}, 20*time.Second, 50*time.Millisecond, "订阅 %d 应收到 dom.iam.app.changed", i)
		assert.Equal(t, iamv1.AppChangedPayload_CHANGE_DISABLED, payload.GetChange(), "订阅 %d", i)
		assert.ElementsMatch(t, []string{k1.GetAccessKeyId(), k2.GetAccessKeyId()}, payload.GetAccessKeyIds(), "订阅 %d", i)
		assert.Equal(t, x.tenant.String(), header.Get(mq.HeaderTenant), "订阅 %d 的 ce-tenant", i)
	}
}
