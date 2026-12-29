package server

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/iam/egress/v1" // 外部身份源的调用不经网关。
	_ "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"  // 调度接口只供内部调用。
	_ "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"     // 脚本执行接口不经网关。
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// 后端登记表固定，构建出的只读路由表可供并行用例共用。
var loadGatewayRoutes = sync.OnceValues(func() (*biz.RouteTable, error) {
	return service.BuildRoutes(backends())
})

func gatewayRoutes(t *testing.T) *biz.RouteTable {
	t.Helper()
	tbl, err := loadGatewayRoutes()
	require.NoError(t, err)
	return tbl
}

// splitRPC 把 RPC 全名 /<包>.<服务>/<方法> 拆为服务全名与方法名。
func splitRPC(t *testing.T, rpc string) (svc, method string) {
	t.Helper()
	svc, method, ok := strings.Cut(strings.TrimPrefix(rpc, "/"), "/")
	require.True(t, ok && strings.HasPrefix(rpc, "/") && svc != "" && method != "", "RPC 全名非法：%s", rpc)
	return svc, method
}

// TestBackendRoutes 校验路由表（设计第 8.1、8.2 节）：每个后端的路由数、每条路由的 RPC 属于
// 该后端登记的服务、匿名方法与限流类别、InternalService 不可达。
func TestBackendRoutes(t *testing.T) {
	t.Parallel()
	owner := map[string]string{} // 服务全名 → 后端名
	for _, b := range backends() {
		for _, s := range b.Services {
			owner[string(s.FullName)] = b.Name
		}
	}
	tbl := gatewayRoutes(t)
	perBackend := map[string]int{}
	anonymous := map[string]biz.AnonymousClass{}
	for _, r := range tbl.Routes() {
		svc, _ := splitRPC(t, r.RPC)
		assert.Equal(t, owner[svc], r.Backend, "%s 路由到登记该服务的后端", r.RPC)
		assert.NotContains(t, r.RPC, "InternalService")
		requireApp := r.Backend == "rule" || r.Backend == "notify" || r.Backend == "alarm" ||
			svc == "iot.data.v1.AnalysisService" || svc == "iot.data.v1.RollupPolicyService" ||
			svc == "iot.data.v1.DataExportTaskService"
		assert.Equal(t, requireApp, r.RequireAppIdentity, "%s 的密钥引用要求", r.RPC)
		perBackend[r.Backend]++
		if r.Anonymous {
			anonymous[r.RPC] = r.AnonymousClass
		}
	}
	assert.Equal(t, expectedBackendRoutes(), perBackend)
	assert.Equal(t, 418, tbl.Len())
	assert.Equal(t, map[string]biz.AnonymousClass{
		"/iot.iam.v1.AuthService/GenerateCaptcha":            biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/Login":                      biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/ChangeExpiredPassword":      biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/VerifyLoginMfa":             biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/StartLoginMfaEnrollment":    biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/CompleteLoginMfaEnrollment": biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/GetLoginOptions":            biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/StartOidcLogin":             biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/CompleteOidcLogin":          biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/LoginWithLdap":              biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/RefreshToken":               biz.AnonymousClassRefresh,
	}, anonymous, "只有 iam 开放匿名方法")

	specs := map[string]string{}
	for _, b := range backends() {
		specs[b.Name] = b.Audience
	}
	assert.Equal(t, map[string]string{
		"iam": authn.AudienceInternalIAM, "product": audienceInternal, "device": audienceInternal, "pki": audienceInternal,
		"connector": audienceInternal, "processor": audienceInternal, "data": audienceInternal, "command": audienceInternal,
		"rule": audienceInternal, "alarm": audienceInternal, "notify": audienceInternal,
	}, specs, "发往 iam 以外后端的内部令牌受众为 iot-internal（D16）")
	assert.Equal(t, authn.DefaultPrincipalTokenConfig().Audience, audienceInternal, "与业务服务校验的受众一致")
	require.NoError(t, checkBackendConfig(backends(), validTestBackends()))
	require.Error(t, checkBackendConfig(backends(), nil), "缺少全部后端")
	for name := range expectedBackendRoutes() {
		cfgs := validTestBackends()
		delete(cfgs, name)
		require.Error(t, checkBackendConfig(backends(), cfgs), "缺少 %s", name)
	}
}

func TestRequestRouteGroups(t *testing.T) {
	t.Parallel()
	table := gatewayRoutes(t)
	groups := requestRouteGroups(table)
	pairs := map[biz.RouteKey]bool{}
	var grouped int
	for _, r := range table.Routes() {
		key := r.Key()
		group := groups[r.Template]
		require.Equal(t, r.RequestGroup, group, "使用相同模板的所有方法必须使用相同分组")
		if group != "" {
			grouped++
			key.Template = group
			require.Equal(t, "/api/v1/"+r.Backend+"/*", group)
		}
		pairs[key] = true
	}
	require.Equal(t, 214, grouped)
	require.Equal(t, 204+15, len(pairs))
	require.LessOrEqual(t, (len(pairs)+12)*4, 1000, "另计 JWKS、文档和未匹配方法，按四种常见状态码估算")
	for _, route := range syncWaitRoutes() {
		require.NotContains(t, groups, route, "同步命令的可用性规则依赖完整路由")
	}
}

func expectedBackendRoutes() map[string]int {
	return map[string]int{
		"iam": 91, "product": 36, "device": 33, "pki": 5,
		"connector": 2, "processor": 3, "data": 33, "command": 13,
		"rule": 89, "alarm": 46, "notify": 67,
	}
}

// TestSyncWaitSelectors 用 Prometheus 的整串匹配语义核对每个 504 选择器，防止新路由意外被排除。
func TestSyncWaitSelectors(t *testing.T) {
	t.Parallel()
	routes := gatewayRoutes(t).Routes()
	selector := regexp.MustCompile(`iot_http_requests_total\{[^}]*code="504"[^}]*\}`)
	label := regexp.MustCompile(`route=~"([^"]+)"`)
	for file, count := range map[string]int{
		"prometheus/rules/apigw.rules.yaml": 7, "slo/apigw.yaml": 1,
	} {
		b, err := os.ReadFile("../../../deploy/observability/" + file)
		require.NoError(t, err)
		selectors := selector.FindAllString(string(b), -1)
		require.Len(t, selectors, count, file)
		for _, expr := range selectors {
			parts := label.FindStringSubmatch(expr)
			require.Len(t, parts, 2, expr)
			re, err := regexp.Compile("^(?:" + parts[1] + ")$")
			require.NoError(t, err)
			var matched []string
			for _, route := range routes {
				if re.MatchString(route.Template) {
					assert.Equal(t, "command", route.Backend)
					assert.Equal(t, http.MethodPost, route.Method)
					matched = append(matched, route.Template)
				}
			}
			assert.ElementsMatch(t, syncWaitRoutes(), matched, expr)
		}
	}
}

func validTestBackends() map[string]conf.BackendConfig {
	cfg := make(map[string]conf.BackendConfig)
	for name := range expectedBackendRoutes() {
		cfg[name] = conf.BackendConfig{ClientConfig: grpcx.DefaultClientConfig("passthrough:///" + name)}
	}
	return cfg
}

// TestRouteTableConsistency：已认证且非 GET 的路由中，不可回放的恰好是 iam 的 CreateAccessKey、RotateAccessKey（响应含 SK）、
// product 的 ResetProductSecret、RevealProductSecret（响应含 productSecret，product 设计第 9.1 节）与 device 返回明文密钥
// 或预签名 URL 的 8 个方法（D19），pki 返回一次性私钥的方法，以及 P3 的下载、脚本试跑、订阅签票和拉取。
// 所有已认证非 GET 方法都带 audit = true（代租户审计只补写 audit = false
// 的读方法，设计第 5.4、8.2 节）。登记新服务导致集合变化时需人工确认。
func TestRouteTableConsistency(t *testing.T) {
	t.Parallel()
	var notReplayable []string
	tbl := gatewayRoutes(t)
	note, ok := tbl.Lookup(http.MethodGet, "/api/v1/{name=alarmNotes/*}")
	require.True(t, ok)
	assert.False(t, note.Replayable, "私密告警备注不能缓存")
	for _, r := range tbl.Routes() {
		if r.Anonymous || r.Method == http.MethodGet {
			continue
		}
		assert.True(t, r.Audit, "%s 已认证且非 GET，须由后端审计", r.RPC)
		if !r.Replayable {
			notReplayable = append(notReplayable, r.RPC)
		}
	}
	slices.Sort(notReplayable)
	assert.Equal(t, []string{
		"/iot.alarm.v1.AlarmExportTaskService/GenerateAlarmExportTaskDownloadUrl",
		"/iot.data.v1.DataExportTaskService/GenerateDataExportTaskDownloadUrl",
		"/iot.device.v1.DeviceExportTaskService/GenerateDeviceExportTaskDownloadUrl",
		"/iot.device.v1.DeviceImportTaskService/GenerateDeviceImportTaskDownloadUrl",
		"/iot.device.v1.DeviceImportTaskService/GenerateDeviceImportUploadUrl",
		"/iot.device.v1.DeviceService/BatchCreateDevices",
		"/iot.device.v1.DeviceService/BatchRevealDeviceSecrets",
		"/iot.device.v1.DeviceService/CreateDevice",
		"/iot.device.v1.DeviceService/ResetDeviceSecret",
		"/iot.device.v1.DeviceService/RevealDeviceSecret",
		"/iot.iam.v1.AccountService/CompleteAccountMfaEnrollment",
		"/iot.iam.v1.AccountService/RegenerateAccountRecoveryCodes",
		"/iot.iam.v1.AccountService/StartAccountIdentityLink",
		"/iot.iam.v1.AccountService/StartAccountMfaEnrollment",
		"/iot.iam.v1.AppService/CreateAccessKey", "/iot.iam.v1.AppService/RotateAccessKey",
		"/iot.iam.v1.UserService/AppointUserOfficer",
		"/iot.iam.v1.UserService/BatchResetUserPasswords",
		"/iot.pki.v1.DeviceCertificateService/GenerateDeviceCertificate",
		"/iot.product.v1.ProductService/ResetProductSecret", "/iot.product.v1.ProductService/RevealProductSecret",
		"/iot.rule.v1.RuleService/TestRuleScript",
		"/iot.rule.v1.SubscriptionService/IssueSubscriptionGroupTicket",
		"/iot.rule.v1.SubscriptionService/PullSubscriptionMessages",
	}, notReplayable)
}

// recordingBackend 是接受任意方法的 bufconn 后端：记录方法名与最近一次请求的编码，回复空消息（客户端按响应类型的零值解码）。
type recordingBackend struct {
	mu      sync.Mutex
	methods []string
	request []byte
}

func (b *recordingBackend) handle(_ any, stream grpc.ServerStream) error {
	m, _ := grpc.MethodFromServerStream(stream)
	req := &emptypb.Empty{}
	err := stream.RecvMsg(req)
	b.mu.Lock()
	b.methods = append(b.methods, m)
	b.request = req.ProtoReflect().GetUnknown() // 全部字段对 Empty 都是未知字段，即请求的原始编码
	b.mu.Unlock()
	if err != nil {
		return err
	}
	return stream.SendMsg(&emptypb.Empty{})
}

// lastRequest 按 RPC 的请求类型解码最近一次请求。
func (b *recordingBackend) lastRequest(t *testing.T, rpc string) protoreflect.Message {
	t.Helper()
	svc, method := splitRPC(t, rpc)
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(svc + "." + method))
	require.NoError(t, err)
	md, ok := d.(protoreflect.MethodDescriptor)
	require.True(t, ok, rpc)
	msg := dynamicpb.NewMessage(md.Input())
	b.mu.Lock()
	defer b.mu.Unlock()
	require.NoError(t, proto.Unmarshal(b.request, msg))
	return msg
}

func (b *recordingBackend) take() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.methods
	b.methods = nil
	return out
}

// testUsers 只接受令牌 good。
type testUsers struct{}

func (testUsers) Verify(_ context.Context, token string) (biz.UserToken, error) {
	if token != "good" {
		return biz.UserToken{}, biz.ErrTokenInvalid
	}
	return biz.UserToken{Subject: "u1", TenantID: "t1", SessionID: "s1"}, nil
}

func (testUsers) Check(_ context.Context, tok biz.UserToken, _ biz.UserRequest) (*principal.Principal, error) {
	return tok.Principal(), nil
}

// testAccessKeys 只接受路由解析测试指定的 AK；真实签名另有集成测试。
type testAccessKeys struct{}

func (testAccessKeys) Authenticate(r *http.Request, _ biz.Route) (*principal.Principal, *biz.AppRateLimit, error) {
	if r.Header.Get(authn.HeaderAccessKey) == "test-app" {
		return &principal.Principal{
			Type: principal.TypeApp, ID: "app", TenantID: "t1", AccessKeyRef: sampleID, AppRevision: 1,
		}, nil, nil
	}
	return nil, nil, biz.ErrUnauthenticated
}

// routedGateway 返回注册了全部已登记后端 handler 的 grpc-gateway，后端为 recordingBackend；spy 在认证之后记录解析到的路由。
func routedGateway(t *testing.T) (http.Handler, *recordingBackend, *[]string) {
	t.Helper()
	backend := &recordingBackend{}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.UnknownServiceHandler(backend.handle))
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	var (
		mu       sync.Mutex
		resolved []string
	)
	spy := func(next runtime.HandlerFunc) runtime.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request, p map[string]string) {
			res, _ := service.AuthResultFrom(r.Context())
			mu.Lock()
			resolved = append(resolved, res.Route.RPC)
			mu.Unlock()
			next(w, r, p)
		}
	}
	users, err := biz.NewAuthenticator(testUsers{}, testUsers{})
	require.NoError(t, err)
	ew := httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: "apigw.iot"}
	mux, err := service.NewGatewayMux(service.GatewayConfig{
		BackendTimeouts: backendTimeouts(conf.DefaultConfig()),
		Routes:          gatewayRoutes(t), Users: users, AccessKeys: testAccessKeys{}, Limiter: noLimits{},
		After: []runtime.Middleware{spy}, ErrorWriter: ew, Metrics: (*data.Metrics)(nil), Clock: clock.Real(),
	})
	require.NoError(t, err)
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = authn.AudienceInternalIAM
	issuer, err := authn.NewPrincipalTokenIssuer(cfg, ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	svc, err := authn.NewServiceTokenSource(issuer, "apigw", authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	tokens, err := service.NewBackendTokens("iam", issuer, svc, (*data.Metrics)(nil), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	cc := grpcx.DefaultClientConfig("passthrough:///bufnet")
	cc.MaxAttempts = 1
	conn, err := grpcx.Dial(cc, tokens,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithChainUnaryInterceptor(service.OutboundMetadata))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	for _, b := range backends() {
		for _, s := range b.Services {
			require.NoError(t, s.Register(context.Background(), mux, conn))
		}
	}
	return mux, backend, &resolved
}

// varPattern 匹配路由模板中的变量：{x} 或 {x=模式}。
var varPattern = regexp.MustCompile(`\{([^=}]+)(?:=([^}]*))?\}`)

const sampleID = "0190a6b2-6c1e-7cc0-8000-000000000001"

// samplePath 由路由模板构造示例路径：单段变量与模式中的 * 填 UUID，字面量保持原样。
func samplePath(template string) string {
	return varPattern.ReplaceAllStringFunc(template, func(m string) string {
		sub := varPattern.FindStringSubmatch(m)
		if sub[2] == "" {
			return sampleID
		}
		return strings.ReplaceAll(strings.ReplaceAll(sub[2], "**", sampleID), "*", sampleID)
	})
}

// TestGatewayResolvesEveryRoute 校验 D2：对路由表中的每条路由构造示例请求，认证中间件解析到的 RPC 与生成的 handler
// 实际调用的 RPC 一致；对只有 GET 的路由发送 form POST 返回 405，不进入认证中间件，也不到达后端。
func TestGatewayResolvesEveryRoute(t *testing.T) {
	t.Parallel()
	h, backend, resolved := routedGateway(t)
	routes := gatewayRoutes(t).Routes()
	posts := map[string]bool{}
	for _, r := range routes {
		if r.Method == http.MethodPost {
			posts[r.Template] = true
		}
	}
	for _, r := range routes {
		body := "{}"
		if r.RPC == "/iot.rule.v1.RuleService/TriggerRuleWebhook" {
			body = `{"sourceEventId":"36090cef-0af3-4f19-9a53-4ab75ec65c12","inputJson":"{}"}`
		}
		req := httptest.NewRequestWithContext(t.Context(), r.Method, samplePath(r.Template), strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if r.RequiredType == principal.TypeApp {
			req.Header.Set(authn.HeaderAccessKey, "test-app")
		} else if !r.Anonymous {
			req.Header.Set("Authorization", "Bearer good")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.Equal(t, http.StatusOK, w.Code, "%s %s: %s", r.Method, r.Template, w.Body.String())
		if !r.Replayable {
			assert.Equal(t, "no-store", w.Header().Get("Cache-Control"), r.RPC)
		}
		assert.Equal(t, []string{r.RPC}, *resolved, "%s %s 解析到的路由", r.Method, r.Template)
		assert.Equal(t, []string{r.RPC}, backend.take(), "%s %s 调用的 RPC", r.Method, r.Template)
		*resolved = nil
	}

	formPosts := 0
	for _, r := range routes {
		if r.Method != http.MethodGet || posts[r.Template] {
			continue
		}
		formPosts++
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, samplePath(r.Template),
			strings.NewReader("a=b"))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Authorization", "Bearer good")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.Equal(t, http.StatusMethodNotAllowed, w.Code, "form POST %s: %s", r.Template, w.Body.String())
		assert.Contains(t, w.Body.String(), "METHOD_NOT_ALLOWED")
		assert.Empty(t, *resolved, "form POST %s 不应进入认证中间件", r.Template)
		assert.Empty(t, backend.take(), "form POST %s 不应到达后端", r.Template)
	}
	assert.Positive(t, formPosts)

	// 方法覆盖不改变路由到的 RPC：GET 带 X-HTTP-Method-Override: DELETE 仍是 GetUser
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/users/"+sampleID, http.NoBody)
	req.Header.Set("Authorization", "Bearer good")
	req.Header.Set("X-HTTP-Method-Override", http.MethodDelete)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, []string{"/iot.iam.v1.UserService/GetUser"}, backend.take())

	// 按全局描述符枚举所有后端的内部方法，检查升级后新增的方法同样不可从 HTTP 调用。
	for _, p := range internalMethods(t) {
		req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, p, http.NoBody)
		w = httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.Equal(t, http.StatusNotFound, w.Code, p)
	}
	assert.Empty(t, backend.take())
}

func internalMethods(t *testing.T) []string {
	t.Helper()
	var rpcs []string
	protoregistry.GlobalFiles.RangeFiles(func(f protoreflect.FileDescriptor) bool {
		svc := f.Services().ByName("InternalService")
		if svc == nil || !strings.HasPrefix(string(f.Package()), "iot.") {
			return true
		}
		methods := svc.Methods()
		for i := range methods.Len() {
			method := methods.Get(i)
			auth, _ := proto.GetExtension(method.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			assert.True(t, auth.GetInternal(), "%s 不是内部方法", method.FullName())
			assert.False(t, proto.HasExtension(method.Options(), annotations.E_Http), "%s 不能声明 HTTP 路由", method.FullName())
			rpcs = append(rpcs, "/"+string(svc.FullName())+"/"+string(method.Name()))
		}
		return true
	})
	require.Contains(t, rpcs, "/iot.device.v1.InternalService/ReportSecurityWindow")
	require.Contains(t, rpcs, "/iot.iam.v1.InternalService/ResolveAccessKey")
	require.Contains(t, rpcs, "/iot.scheduler.v1.InternalService/ScheduleTimers")
	require.Contains(t, rpcs, "/iot.scheduler.v1.InternalService/ScheduleTimerIntents")
	require.Contains(t, rpcs, "/iot.script.v1.InternalService/BatchTransformRule")
	require.Contains(t, rpcs, "/iot.iam.egress.v1.InternalService/ExchangeOidcCode")
	require.Contains(t, rpcs, "/iot.ota.v1.InternalService/PrepareUpgrades")
	require.Contains(t, rpcs, "/iot.rule.v1.InternalService/AuthorizeSinkAttempt")
	return rpcs
}

// TestPatchMaskOnlyFromQuery 校验 API-31：每个 PATCH 接口的掩码只取自查询参数 updateMask。省略时后端收到空掩码，由后端只更新
// 有值的字段，因此请求体可以携带 etag；若网关从请求体推断掩码，etag 会进入掩码而被后端以 INVALID_ARGUMENT 拒绝。
// 后端按 snake_case 的字段名匹配，camelCase 路径由网关转换。
func TestPatchMaskOnlyFromQuery(t *testing.T) {
	t.Parallel()
	h, backend, _ := routedGateway(t)
	withEtag := 0
	for _, r := range gatewayRoutes(t).Routes() {
		if r.Method != http.MethodPatch {
			continue
		}
		for query, want := range map[string]string{
			"": "", "?updateMask=a,b": "a,b", "?updateMask=*": "*",
			"?updateMask=user.displayName,time_zone": "user.display_name,time_zone",
		} {
			for _, body := range []string{"{}", `{"etag":"\"1\""}`} {
				req := httptest.NewRequestWithContext(context.Background(), r.Method, samplePath(r.Template)+query,
					strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer good")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if body != "{}" && w.Code == http.StatusBadRequest {
					continue // 资源没有 etag 字段
				}
				require.Equal(t, http.StatusOK, w.Code, "%s %s: %s", r.RPC, body, w.Body.String())
				if body != "{}" {
					withEtag++
				}
				msg := backend.lastRequest(t, r.RPC)
				mask := msg.Get(msg.Descriptor().Fields().ByName("update_mask")).Message()
				paths := mask.Get(mask.Descriptor().Fields().ByName("paths")).List()
				got := make([]string, 0, paths.Len())
				for i := range paths.Len() {
					got = append(got, paths.Get(i).String())
				}
				assert.Equal(t, want, strings.Join(got, ","), "%s%s %s", r.RPC, query, body)
			}
		}
	}
	assert.Positive(t, withEtag, "至少一个 PATCH 资源带 etag")
}

func TestSamplePath(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "/api/v1/users/"+sampleID+"/sessions/"+sampleID+":revoke",
		samplePath("/api/v1/{name=users/*/sessions/*}:revoke"))
	assert.Equal(t, "/api/v1/account", samplePath("/api/v1/{account.name=account}"))
	assert.Equal(t, "/api/v1/x/"+sampleID, samplePath("/api/v1/x/{id}"))
}

func TestAppAndUserRouteIsolation(t *testing.T) {
	t.Parallel()
	h, backend, resolved := routedGateway(t)
	for _, r := range gatewayRoutes(t).Routes() {
		if r.Anonymous || r.RequiredType == principal.TypeUnspecified {
			continue
		}
		req := httptest.NewRequestWithContext(t.Context(), r.Method, samplePath(r.Template), strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "wrong-identity")
		if r.RequiredType == principal.TypeApp {
			req.Header.Set("Authorization", "Bearer good")
		} else {
			req.Header.Set(authn.HeaderAccessKey, "test-app")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusForbidden, rec.Code, r.RPC)
		assert.Empty(t, *resolved, "主体错误不得进入幂等或授权后的处理")
		assert.Empty(t, backend.take(), r.RPC)
	}
}

func TestPrivateAndDirectEndpointsStayOutsideGateway(t *testing.T) {
	t.Parallel()
	h, backend, _ := routedGateway(t)
	for _, path := range []string{
		"/ws/v1/ruleSubscriptions/" + sampleID + "/groups/" + sampleID,
		"/api/v1/realtime/ws", "/api/v1/realtime/sse",
		"/api/v1/notify:callback", "/api/v1/rule:authorizeSinkAttempt",
	} {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), method, path, http.NoBody)
			req.Header.Set("Authorization", "Bearer good")
			h.ServeHTTP(rec, req)
			assert.Equal(t, http.StatusNotFound, rec.Code, path)
		}
	}
	assert.Empty(t, backend.take())
}
