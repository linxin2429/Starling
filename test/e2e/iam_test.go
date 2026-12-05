//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// iam 经 apigw 的 REST e2e（iam 遗留 N-14，场景清单见 apigw 设计第 16 节）：全部调用经本地全栈的 apigw 北向入口。
//
// 平台超级管理员的访问令牌：平台租户的验证码恒为 ALWAYS（iam 设计第 6.1 节），bootstrap 的初始口令首次登录后即失效，
// e2e 无法自动登录平台租户。因此平台管理员的访问令牌由测试以本地全栈的用户令牌签名密钥（make env 生成的
// keys/iamdev1.key）按 iam 登录时的声明签发，主体为 bootstrap 创建的平台超级管理员 admin；租户内的用户一律经 apigw 登录。
// 测试租户的编码以 e2e- 开头，结束时停用（iam 设计 Q5，P4 改为注销 saga）。

const (
	// iamTenantPrefix 是测试租户编码的前缀（iam 设计 Q5）。
	iamTenantPrefix = "e2e-"
	// iamPlatformTenantID 是平台租户的固定 ID（iam 迁移 tenant.id 的注释）；iamPlatformAdmin 是 bootstrap 创建的超级管理员。
	iamPlatformTenantID = "00000000-0000-7000-8000-000000000001"
	iamPlatformAdmin    = "admin"
	// iamInitialPassword 是管理员设置的初始口令，iamFirstPassword 是首次登录改后的口令（都满足默认口令策略）。
	iamInitialPassword = "E2e-Init1al!Secret"
	iamFirstPassword   = "E2e-F1rst!Secret-Changed"
	// iamEffectWait 是吊销、停用与启用经事件到达 apigw 后生效的期限（apigw 设计第 2 节：5 秒内）。
	iamEffectWait = 5 * time.Second
	// iamAccessKeyWait 是 AK 失效的期限（iam 设计 G4：60 秒内）；iamAuditWait 是审计经 AUDIT 流落库的等待上限。
	iamAccessKeyWait = 60 * time.Second
	iamAuditWait     = 30 * time.Second
	// iamTenantWait 是新建租户进入 apigw 租户状态表的等待上限（outbox 空闲轮询 ≤ 2s，重建最小间隔 5s）。
	iamTenantWait   = 15 * time.Second
	iamPollInterval = 200 * time.Millisecond
	// iamRebuildQuiet 是确认 apigw 没有全量重建所需的静默时长（rebuild_min_interval 5s 加余量），iamRebuildQuietWait 是
	// 等待静默的上限。
	iamRebuildQuiet     = 6 * time.Second
	iamRebuildQuietWait = 30 * time.Second
	// iamRebuildMetric 是 apigw 租户状态全量重建的计数（按 trigger、result 分组）。
	iamRebuildMetric = "iot_apigw_tenant_state_rebuilds_total"
)

// gateway 是经 apigw 访问 iam 的 REST 客户端。
type gateway struct {
	base string
	// adminURL 是 apigw 管理端口（/metrics）。
	adminURL string
	// users 以本地全栈的 iam 用户令牌签名密钥签发平台超级管理员的访问令牌。
	users *authn.UserTokenIssuer
	// admin 是平台超级管理员的用户 ID。
	admin string
}

// newGateway 读取 IOT_E2E_APIGW_URL、IOT_E2E_APIGW_ADMIN_URL、用户令牌签名密钥与 PostgreSQL 连接参数，查询平台超级
// 管理员的用户 ID。
func newGateway(t *testing.T) *gateway {
	t.Helper()
	e := requireEnv(t, "APIGW_URL", "APIGW_ADMIN_URL", "IAM_JWT_KEY_FILE", "HOST", "PG_PORT", "PG_APP_PASSWORD")
	keyPEM, err := os.ReadFile(e["IAM_JWT_KEY_FILE"])
	require.NoError(t, err, "读取 iam 用户令牌签名密钥（make env 生成）")
	kid := strings.TrimSuffix(filepath.Base(e["IAM_JWT_KEY_FILE"]), ".key")
	ks, err := authn.NewKeySetFromConfig(authn.KeySetConfig{
		Active: kid, Keys: []authn.KeyConfig{{ID: kid, PrivateKey: string(keyPEM)}},
	})
	require.NoError(t, err)
	g := &gateway{base: e["APIGW_URL"], adminURL: e["APIGW_ADMIN_URL"]}
	g.users, err = authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	g.admin = platformAdminID(t, e)
	return g
}

// platformAdminID 以 iam_app 账号（受 RLS 约束，事务内设置平台租户）查询平台超级管理员的用户 ID。
func platformAdminID(t *testing.T, e map[string]string) string {
	t.Helper()
	ctx := probeCtx(t)
	cfg := db.DefaultConfig("iot-e2e")
	cfg.DSN = (&url.URL{
		Scheme: "postgres", User: url.User("iam_app"), Host: net.JoinHostPort(e["HOST"], e["PG_PORT"]),
		Path: "iot_iam", RawQuery: "sslmode=disable",
	}).String()
	cfg.Password = e["PG_APP_PASSWORD"]
	d, err := db.Open(ctx, cfg, db.WithName("iot_iam"))
	require.NoError(t, err)
	defer d.Close()
	var id uuid.UUID
	err = d.InTx(db.WithTenant(ctx, iamPlatformTenantID), func(ctx context.Context) error {
		return d.Conn(ctx).Raw("SELECT id FROM iam_user WHERE tenant_id = ? AND username = ?", iamPlatformTenantID,
			iamPlatformAdmin).Row().Scan(&id)
	})
	require.NoError(t, err, "平台超级管理员 %s 不存在（make up 的 iam-bootstrap 创建）", iamPlatformAdmin)
	return id.String()
}

// padm 返回平台超级管理员的 Authorization 头：声明与 iam 登录时签发的一致，每次调用签发新令牌（新会话 ID）。
func (g *gateway) padm(t *testing.T) map[string]string {
	t.Helper()
	tok, _, err := g.users.Issue(authn.UserClaims{
		Subject: g.admin, TenantID: iamPlatformTenantID, SessionID: idgen.NewString(),
		Roles: []string{"platform_super_admin"}, DataScope: principal.ScopeAll, AMR: []string{"pwd"},
		PlatformAdmin: true,
	})
	require.NoError(t, err)
	return gwBearer(tok)
}

// gwBearer 返回携带用户访问令牌的请求头。
func gwBearer(token string) map[string]string {
	return map[string]string{"Authorization": "Bearer " + token}
}

// gwWith 返回 h 加上 extra 的新请求头。
func gwWith(h, extra map[string]string) map[string]string {
	out := make(map[string]string, len(h)+len(extra))
	for k, v := range h {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// gwReply 是一次北向调用的结果；4xx / 5xx 时 body 为统一错误体。
type gwReply struct {
	status int
	header http.Header
	raw    string
	body   struct {
		Code    int    `json:"code"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	}
}

// decode 把 2xx 响应体解析为 m。
func (r gwReply) decode(t *testing.T, m proto.Message) {
	t.Helper()
	require.Equal(t, 2, r.status/100, r.raw)
	require.NoError(t, protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal([]byte(r.raw), m), r.raw)
}

// call 经 apigw 发送请求，失败即终止测试。轮询条件在另一个 goroutine 中执行，不能调用 require，改用 tryCall。
func (g *gateway) call(t *testing.T, method, path string, body proto.Message, headers map[string]string) gwReply {
	t.Helper()
	r, err := g.tryCall(probeCtx(t), method, path, body, headers)
	require.NoError(t, err)
	return r
}

// tryCall 经 apigw 发送请求：body 为 nil 时不带请求体，否则按 protojson 编码（与 grpc-gateway 的 body 映射一致）。
func (g *gateway) tryCall(ctx context.Context, method, path string, body proto.Message, headers map[string]string,
) (gwReply, error) {
	var payload io.Reader = http.NoBody
	if body != nil {
		raw, err := protojson.Marshal(body)
		if err != nil {
			return gwReply{}, fmt.Errorf("编码请求体: %w", err)
		}
		payload = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, g.base+path, payload)
	if err != nil {
		return gwReply{}, fmt.Errorf("构造请求 %s %s: %w", method, path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return gwDo(req)
}

// gwDo 发送请求并读取响应；4xx / 5xx 时解析统一错误体。
func gwDo(req *http.Request) (gwReply, error) {
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return gwReply{}, fmt.Errorf("%s %s: %w", req.Method, req.URL.Path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return gwReply{}, fmt.Errorf("读取 %s %s 的响应: %w", req.Method, req.URL.Path, err)
	}
	r := gwReply{status: resp.StatusCode, header: resp.Header, raw: string(raw)}
	if resp.StatusCode >= 400 {
		if err := json.Unmarshal(raw, &r.body); err != nil {
			return r, fmt.Errorf("解析错误体（%d %s）: %w", r.status, r.raw, err)
		}
	}
	return r, nil
}

// signed 以 AK/SK 签名发送 GET path，失败即终止测试；轮询条件中改用 trySigned。
func (g *gateway) signed(t *testing.T, key *iamv1.AccessKey, path string) gwReply {
	t.Helper()
	r, err := g.trySigned(probeCtx(t), key, path)
	require.NoError(t, err)
	return r
}

// trySigned 以 AK/SK 签名发送 GET path。
func (g *gateway) trySigned(ctx context.Context, key *iamv1.AccessKey, path string) (gwReply, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.base+path, http.NoBody)
	if err != nil {
		return gwReply{}, fmt.Errorf("构造请求 GET %s: %w", path, err)
	}
	signer, err := authn.NewAKSKSigner(key.GetAccessKeyId(), []byte(key.GetSecretAccessKey()), clock.Real())
	if err != nil {
		return gwReply{}, fmt.Errorf("创建签名器: %w", err)
	}
	if err := signer.Sign(req); err != nil {
		return gwReply{}, fmt.Errorf("签名: %w", err)
	}
	return gwDo(req)
}

// eventually 在 wait 内轮询 GET path，直到状态码为 want 且 reason 一致（reason 为空时不比较）。
func (g *gateway) eventually(t *testing.T, wait time.Duration, path string, h map[string]string, want int,
	reason string,
) {
	t.Helper()
	var (
		last    gwReply
		lastErr error
	)
	if !assert.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		last, lastErr = g.tryCall(ctx, http.MethodGet, path, nil, h)
		return lastErr == nil && last.status == want && (reason == "" || last.body.Reason == reason)
	}, wait, iamPollInterval, "期望 %s 在 %s 内返回 %d %s", path, wait, want, reason) {
		t.Fatalf("最后一次：err=%v status=%d body=%s", lastErr, last.status, last.raw)
	}
}

// awaitSignedRejected 在 iamAccessKeyWait 内以 key 签名轮询 GET /api/v1/users，直到返回 401，返回该响应。
func (g *gateway) awaitSignedRejected(t *testing.T, key *iamv1.AccessKey, msg string) gwReply {
	t.Helper()
	var (
		last    gwReply
		lastErr error
	)
	if !assert.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		last, lastErr = g.trySigned(ctx, key, "/api/v1/users")
		return lastErr == nil && last.status == http.StatusUnauthorized
	}, iamAccessKeyWait, iamPollInterval, msg) {
		t.Fatalf("最后一次：err=%v status=%d body=%s", lastErr, last.status, last.raw)
	}
	return last
}

// awaitRebuildQuiet 等待 apigw 在 iamRebuildQuiet 内没有完成任何全量重建（/metrics 中 iamRebuildMetric 各标签组合之和
// 不变）：重建两次开始之间至少间隔 rebuild_min_interval，静默之后新租户的首个代租户请求触发的重建能立即开始。
func (g *gateway) awaitRebuildQuiet(t *testing.T) {
	t.Helper()
	var (
		lastSum     float64
		lastChange  time.Time
		lastErr     error
		initialized bool
	)
	if !assert.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		sum, err := g.tryRebuildCount(ctx)
		if err != nil {
			lastErr = err
			return false
		}
		now := time.Now()
		if !initialized || sum != lastSum {
			lastSum, lastChange, initialized = sum, now, true
		}
		return now.Sub(lastChange) >= iamRebuildQuiet
	}, iamRebuildQuietWait, iamPollInterval, "apigw 在 %s 内没有出现 %s 的静默期", iamRebuildQuietWait, iamRebuildQuiet) {
		t.Fatalf("最后一次：err=%v 重建计数=%v", lastErr, lastSum)
	}
}

// tryRebuildCount 读取 apigw /metrics，返回 iamRebuildMetric 全部样本之和（文本格式逐行匹配指标名）。
func (g *gateway) tryRebuildCount(ctx context.Context) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.adminURL+"/metrics", http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("构造 /metrics 请求: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("读取 apigw /metrics: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("apigw /metrics 返回 %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("读取 apigw /metrics 响应: %w", err)
	}
	var (
		sum   float64
		found bool
	)
	for line := range strings.Lines(string(raw)) {
		rest, ok := strings.CutPrefix(line, iamRebuildMetric)
		if !ok || rest == "" || (rest[0] != '{' && rest[0] != ' ') {
			continue
		}
		// 样本行为「名称{标签} 值 [时间戳]」：值是标签之后的第一个字段
		if i := strings.LastIndexByte(rest, '}'); i >= 0 {
			rest = rest[i+1:]
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return 0, fmt.Errorf("样本缺少值：%q", strings.TrimSpace(line))
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return 0, fmt.Errorf("解析样本 %q: %w", strings.TrimSpace(line), err)
		}
		sum += v
		found = true
	}
	if !found {
		return 0, fmt.Errorf("apigw /metrics 中没有 %s", iamRebuildMetric)
	}
	return sum, nil
}

// e2eTenant 是测试租户。
type e2eTenant struct {
	code string
	// name 为资源名 tenants/<ID>，id 为租户 ID。
	name, id string
}

// newTenant 由平台超级管理员创建测试租户（standard 套餐，初始管理员 admin），测试结束时停用。
func (g *gateway) newTenant(t *testing.T) e2eTenant {
	t.Helper()
	b := make([]byte, 4)
	_, err := rand.Read(b)
	require.NoError(t, err)
	code := iamTenantPrefix + hex.EncodeToString(b)
	var tn iamv1.Tenant
	g.call(t, http.MethodPost, "/api/v1/tenants", &iamv1.Tenant{
		Code: code, DisplayName: "e2e " + code, Plan: "plans/standard",
		InitialAdmin: &iamv1.Tenant_InitialAdmin{
			Username: "admin", DisplayName: "管理员", Password: iamInitialPassword, Email: "admin@" + code + ".example.com",
		},
	}, g.padm(t)).decode(t, &tn)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.base+"/api/v1/"+tn.GetName()+":disable",
			strings.NewReader("{}"))
		if !assert.NoError(t, err) {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range g.padm(t) {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if assert.NoError(t, err, "停用测试租户 %s", code) {
			_ = resp.Body.Close()
			assert.Equal(t, http.StatusOK, resp.StatusCode, "停用测试租户 %s", code)
		}
	})
	return e2eTenant{code: code, name: tn.GetName(), id: tn.GetName()[len("tenants/"):]}
}

// userSession 是经 apigw 登录的用户会话。
type userSession struct {
	access, refresh string
}

func (s userSession) auth() map[string]string { return gwBearer(s.access) }

// login 经 apigw 调用 Login；extra 为附加请求头。
func (g *gateway) login(t *testing.T, tenant, username, password string, extra map[string]string) gwReply {
	t.Helper()
	return g.call(t, http.MethodPost, "/api/v1/auth:login", &iamv1.LoginRequest{
		Tenant: tenant, Username: username, Password: password,
	}, extra)
}

// firstLogin 完成管理员创建的账号的首次登录：Login 返回 PASSWORD_EXPIRED，经 ChangeExpiredPassword 改密后取得令牌。
func (g *gateway) firstLogin(t *testing.T, tenant, username string) userSession {
	t.Helper()
	r := g.login(t, tenant, username, iamInitialPassword, nil)
	require.Equal(t, http.StatusBadRequest, r.status, r.raw)
	require.Equal(t, "PASSWORD_EXPIRED", r.body.Reason, "管理员创建的账号首次登录必须改密")
	var resp iamv1.ChangeExpiredPasswordResponse
	g.call(t, http.MethodPost, "/api/v1/auth:changeExpiredPassword", &iamv1.ChangeExpiredPasswordRequest{
		Tenant: tenant, Username: username, Password: iamInitialPassword, NewPassword: iamFirstPassword,
	}, nil).decode(t, &resp)
	return userSession{access: resp.GetTokens().GetAccessToken(), refresh: resp.GetTokens().GetRefreshToken()}
}

// usernames 以 h 的身份列出可见用户的登录名。
func (g *gateway) usernames(t *testing.T, h map[string]string) []string {
	t.Helper()
	var resp iamv1.ListUsersResponse
	g.call(t, http.MethodGet, "/api/v1/users?pageSize=100", nil, h).decode(t, &resp)
	out := make([]string, 0, len(resp.GetUsers()))
	for _, u := range resp.GetUsers() {
		out = append(out, u.GetUsername())
	}
	return out
}

// tryAuditLogs 以 h 的身份查询过滤条件为 filter 的审计日志（filter 经查询参数编码）；非 2xx 返回错误。
func (g *gateway) tryAuditLogs(ctx context.Context, h map[string]string, filter string) ([]*iamv1.AuditLog, error) {
	r, err := g.tryCall(ctx, http.MethodGet, "/api/v1/auditLogs?"+url.Values{"filter": {filter}}.Encode(), nil, h)
	if err != nil {
		return nil, err
	}
	if r.status/100 != 2 {
		return nil, fmt.Errorf("查询审计返回 %d：%s", r.status, r.raw)
	}
	var resp iamv1.ListAuditLogsResponse
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal([]byte(r.raw), &resp); err != nil {
		return nil, fmt.Errorf("解析审计查询响应 %s: %w", r.raw, err)
	}
	return resp.GetAuditLogs(), nil
}

// waitAuditLogs 在 iamAuditWait 内轮询审计查询，直到有记录；查询失败（含非 2xx）继续重试，超时后报告最后一次的错误。
func (g *gateway) waitAuditLogs(t *testing.T, h map[string]string, filter, msg string) []*iamv1.AuditLog {
	t.Helper()
	var (
		logs    []*iamv1.AuditLog
		lastErr error
	)
	if !assert.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		logs, lastErr = g.tryAuditLogs(ctx, h, filter)
		return lastErr == nil && len(logs) > 0
	}, iamAuditWait, iamPollInterval, "%s：%s", msg, filter) {
		t.Fatalf("最后一次：err=%v", lastErr)
	}
	return logs
}

// TestIAMOverGateway 经 apigw 走通 iam 的 REST 场景（apigw 设计第 16 节 e2e 行）。子测试按顺序执行，共用两个测试租户：
// A 用于登录、RBAC、数据范围、AK/SK、限流、强制下线与停用；B 用于代租户、BOLA 与登录 IP 白名单。
func TestIAMOverGateway(t *testing.T) {
	g := newGateway(t)

	// 新建租户 B 后立即代租户开通用户与设置登录 IP 白名单，不加重试。apigw 对尚未收到 tenant.created 的租户触发重建，
	// 最多等待 unknown_wait（1s，设计第 5.4 节）；等待只在重建完成时唤醒，tenant.created 先到也不会缩短等待。两次重建的
	// 开始至少间隔 rebuild_min_interval（5s），间隔内已有重建开始时只能复用它，B 不在其结果中即返回 503。因此创建 B 之前
	// 先经 apigw /metrics 确认 rebuild_min_interval 内没有全量重建（周期对账、启动或缺口重建、其他客户端的回源都会触发），
	// B 的首个代租户请求触发的重建就能在 unknown_wait 内开始。确认之后到该请求之间（约 100ms）仍可能有重建开始（周期对账
	// resync_interval 10m，或并行运行的 test/e2e/security），此时得到 503，概率约为每次运行 0.1s / 600s；测试有意不重试。
	g.awaitRebuildQuiet(t)
	b := g.newTenant(t)
	asB := gwWith(g.padm(t), map[string]string{"X-Tenant-Id": b.id})
	var dave iamv1.User
	r := g.call(t, http.MethodPost, "/api/v1/users", &iamv1.User{
		Username: "dave", DisplayName: "dave", Password: iamInitialPassword,
	}, asB)
	require.NotEqualf(t, http.StatusServiceUnavailable, r.status,
		"新建租户后立即代租户写得到 503：确认静默之后到本请求之间有重建开始（周期对账或共享全栈上其他客户端触发），"+
			"且 tenant.created 尚未被 apigw 消费（apigw 设计第 5.4 节的已知性质，见 local-environment.md 排障表）：%s", r.raw)
	r.decode(t, &dave)
	var policy iamv1.SecurityPolicy
	g.call(t, http.MethodPatch, "/api/v1/securityPolicy?updateMask=login_ip_allowlist", &iamv1.SecurityPolicy{
		LoginIpAllowlist: []string{"198.51.100.0/24"},
	}, asB).decode(t, &policy)
	require.Equal(t, []string{"198.51.100.0/24"}, policy.GetLoginIpAllowlist())

	// 租户 A：等 apigw 的租户状态表出现 A（tenant.created 经 outbox 与 apigw-dom-tenant 到达，或最小间隔后的重建）
	a := g.newTenant(t)
	g.eventually(t, iamTenantWait, "/api/v1/users", gwWith(g.padm(t), map[string]string{"X-Tenant-Id": a.id}),
		http.StatusOK, "")
	var admin userSession

	t.Run("登录与首次改密", func(t *testing.T) {
		admin = g.firstLogin(t, a.code, "admin")
		var acct iamv1.Account
		g.call(t, http.MethodGet, "/api/v1/account", nil, admin.auth()).decode(t, &acct)
		assert.Equal(t, "admin", acct.GetUser().GetUsername())
		assert.Equal(t, a.name, acct.GetTenant())
		assert.Equal(t, []string{"tenant_admin"}, acct.GetRoleCodes())
	})
	require.NotEmpty(t, admin.access, "后续子测试依赖租户管理员登录")

	// 组织：总部 → 研发部 → 前端组；总部 → 销售部。角色 reader：本部门及下级的用户只读。
	dept := func(name, parent string) string {
		var d iamv1.Department
		g.call(t, http.MethodPost, "/api/v1/departments", &iamv1.Department{DisplayName: name, Parent: parent},
			admin.auth()).decode(t, &d)
		return d.GetName()
	}
	hq := dept("总部", "")
	rd := dept("研发部", hq)
	fe := dept("前端组", rd)
	sales := dept("销售部", hq)
	var reader iamv1.Role
	g.call(t, http.MethodPost, "/api/v1/roles", &iamv1.Role{
		Code: "reader", DisplayName: "部门只读", DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW,
		Permissions: []string{"iam:user:read"},
	}, admin.auth()).decode(t, &reader)
	user := func(username, department string, roles ...string) string {
		var u iamv1.User
		g.call(t, http.MethodPost, "/api/v1/users", &iamv1.User{
			Username: username, DisplayName: username, Department: department, Password: iamInitialPassword,
			Roles: roles,
		}, admin.auth()).decode(t, &u)
		return u.GetName()
	}
	alice := user("alice", rd, reader.GetName())
	user("carol", fe)
	bob := user("bob", sales)
	var aliceSession userSession

	t.Run("RBAC 与数据范围", func(t *testing.T) {
		aliceSession = g.firstLogin(t, a.code, "alice")
		assert.ElementsMatch(t, []string{"alice", "carol"}, g.usernames(t, aliceSession.auth()), "研发部及下级")
		assert.Subset(t, g.usernames(t, admin.auth()), []string{"admin", "alice", "bob", "carol"}, "租户管理员 ALL")
		r := g.call(t, http.MethodGet, "/api/v1/"+bob, nil, aliceSession.auth())
		assert.Equal(t, http.StatusNotFound, r.status, "数据范围外的用户不可见：%s", r.raw)
		r = g.call(t, http.MethodPost, "/api/v1/users", &iamv1.User{
			Username: "mallory", DisplayName: "mallory", Password: iamInitialPassword,
		}, aliceSession.auth())
		assert.Equal(t, http.StatusForbidden, r.status, r.raw)
		assert.Equal(t, "PERMISSION_DENIED", r.body.Reason, "没有 iam:user:create")
	})

	t.Run("代租户、BOLA 与登录 IP 白名单", func(t *testing.T) {
		as := gwWith(g.padm(t), map[string]string{"X-Tenant-Id": b.id})
		// 非 padm 带 X-Tenant-Id 一律 TENANT_MISMATCH；他租户资源对本租户管理员不可见（BOLA）
		r := g.call(t, http.MethodGet, "/api/v1/users", nil, gwWith(admin.auth(), map[string]string{"X-Tenant-Id": b.id}))
		assert.Equal(t, http.StatusForbidden, r.status, r.raw)
		assert.Equal(t, "TENANT_MISMATCH", r.body.Reason)
		r = g.call(t, http.MethodGet, "/api/v1/"+dave.GetName(), nil, admin.auth())
		assert.Equal(t, http.StatusNotFound, r.status, "他租户的用户：%s", r.raw)

		// 伪造 X-Forwarded-For 不能绕过登录 IP 白名单：本地 apigw 没有可信代理，客户端 IP 取对端地址
		r = g.login(t, b.code, "admin", iamInitialPassword, map[string]string{"X-Forwarded-For": "198.51.100.7"})
		assert.Equal(t, http.StatusForbidden, r.status, r.raw)
		assert.Equal(t, "LOGIN_IP_DENIED", r.body.Reason)

		// padm 代租户读用户：apigw 写审计（source = apigw），目标租户与平台租户中都能查到
		var got iamv1.User
		g.call(t, http.MethodGet, "/api/v1/"+dave.GetName(), nil, as).decode(t, &got)
		assert.Equal(t, "dave", got.GetUsername())
		filter := `source = "apigw" AND action = "access" AND resource_name = "` + dave.GetName() + `"`
		logs := g.waitAuditLogs(t, as, filter, "目标租户中的代租户审计")
		assert.Equal(t, g.admin, logs[0].GetActorId())
		assert.Equal(t, "tenants/"+iamPlatformTenantID, logs[0].GetActorTenant())
		assert.Equal(t, "/iot.iam.v1.UserService/GetUser", logs[0].GetMethod())
		logs = g.waitAuditLogs(t, g.padm(t), filter, "平台租户中的代租户审计副本")
		assert.Equal(t, b.name, logs[0].GetTenant())
		assert.Equal(t, g.admin, logs[0].GetActorId())
	})

	t.Run("AK/SK 签名调用、轮换宽限与禁用后失效", func(t *testing.T) {
		var app iamv1.App
		g.call(t, http.MethodPost, "/api/v1/apps", &iamv1.App{
			DisplayName: "数据看板", Roles: []string{reader.GetName()}, Owner: alice,
		}, admin.auth()).decode(t, &app)
		var k1 iamv1.AccessKey
		g.call(t, http.MethodPost, "/api/v1/"+app.GetName()+"/accessKeys", &iamv1.AccessKey{}, admin.auth()).
			decode(t, &k1)
		r := g.signed(t, &k1, "/api/v1/users")
		require.Equal(t, http.StatusOK, r.status, r.raw)
		var users iamv1.ListUsersResponse
		r.decode(t, &users)
		assert.Len(t, users.GetUsers(), 2, "按负责人 alice 的部门：研发部及下级")

		// 轮换（宽限 1 小时）：宽限期内新旧密钥都可用
		var rot iamv1.RotateAccessKeyResponse
		g.call(t, http.MethodPost, "/api/v1/"+k1.GetName()+":rotate", &iamv1.RotateAccessKeyRequest{
			GracePeriod: durationpb.New(time.Hour),
		}, admin.auth()).decode(t, &rot)
		k2 := rot.GetNewAccessKey()
		assert.Equal(t, http.StatusOK, g.signed(t, k2, "/api/v1/users").status)
		assert.Equal(t, http.StatusOK, g.signed(t, &k1, "/api/v1/users").status, "宽限期内旧密钥可用")
		// 再轮换 k2（宽限 0）：k2 立即过期
		g.call(t, http.MethodPost, "/api/v1/"+k2.GetName()+":rotate", &iamv1.RotateAccessKeyRequest{
			GracePeriod: durationpb.New(0),
		}, admin.auth()).decode(t, &rot)
		k3 := rot.GetNewAccessKey()
		g.awaitSignedRejected(t, k2, "宽限期结束后旧密钥失效")
		assert.Equal(t, http.StatusOK, g.signed(t, k3, "/api/v1/users").status)

		// 禁用应用：全部密钥失效
		g.call(t, http.MethodPost, "/api/v1/"+app.GetName()+":disable", &iamv1.DisableAppRequest{}, admin.auth()).
			decode(t, &iamv1.App{})
		for _, k := range []*iamv1.AccessKey{&k1, k3} {
			r = g.awaitSignedRejected(t, k, "禁用应用后 "+k.GetAccessKeyId()+" 失效")
			assert.Equal(t, "SIGNATURE_INVALID", r.body.Reason)
		}
	})

	t.Run("应用级限流 429 与 Retry-After", func(t *testing.T) {
		var app iamv1.App
		g.call(t, http.MethodPost, "/api/v1/apps", &iamv1.App{
			DisplayName: "限流应用", Roles: []string{reader.GetName()}, Owner: alice,
			RateLimit: &iamv1.App_RateLimit{RequestsPerSecond: 1, Burst: 1},
		}, admin.auth()).decode(t, &app)
		var key iamv1.AccessKey
		g.call(t, http.MethodPost, "/api/v1/"+app.GetName()+"/accessKeys", &iamv1.AccessKey{}, admin.auth()).
			decode(t, &key)
		var r gwReply
		for range 5 {
			if r = g.signed(t, &key, "/api/v1/users"); r.status != http.StatusOK {
				break
			}
		}
		require.Equal(t, http.StatusTooManyRequests, r.status, "突发 1、每秒 1 次：%s", r.raw)
		assert.Equal(t, "RATE_LIMITED", r.body.Reason)
		assert.NotEmpty(t, r.header.Get("Retry-After"))
	})

	t.Run("强制下线后旧令牌在期限内被拒", func(t *testing.T) {
		require.NotEmpty(t, aliceSession.access, "依赖「RBAC 与数据范围」中的登录")
		g.call(t, http.MethodPost, "/api/v1/"+alice+":forceLogout", &iamv1.ForceLogoutUserRequest{}, admin.auth()).
			decode(t, &iamv1.ForceLogoutUserResponse{})
		g.eventually(t, iamEffectWait, "/api/v1/account", aliceSession.auth(), http.StatusUnauthorized, "SESSION_REVOKED")
	})

	t.Run("停用租户后拒绝与启用后恢复", func(t *testing.T) {
		as := gwWith(g.padm(t), map[string]string{"X-Tenant-Id": a.id})
		g.call(t, http.MethodPost, "/api/v1/"+a.name+":disable", &iamv1.DisableTenantRequest{}, g.padm(t)).
			decode(t, &iamv1.Tenant{})
		g.eventually(t, iamEffectWait, "/api/v1/account", admin.auth(), http.StatusBadRequest, "TENANT_DISABLED")
		// 目标租户已停用：代租户只读放行，写被拒
		assert.Equal(t, http.StatusOK, g.call(t, http.MethodGet, "/api/v1/users", nil, as).status)
		r := g.call(t, http.MethodPost, "/api/v1/departments", &iamv1.Department{DisplayName: "停用期间"}, as)
		assert.Equal(t, http.StatusBadRequest, r.status, r.raw)
		assert.Equal(t, "TENANT_DISABLED", r.body.Reason)

		g.call(t, http.MethodPost, "/api/v1/"+a.name+":enable", &iamv1.EnableTenantRequest{}, g.padm(t)).
			decode(t, &iamv1.Tenant{})
		g.eventually(t, iamEffectWait, "/api/v1/account", admin.auth(), http.StatusOK, "")
		r = g.call(t, http.MethodPost, "/api/v1/departments", &iamv1.Department{DisplayName: "启用之后"}, as)
		assert.Equal(t, http.StatusOK, r.status, "启用后代租户写恢复：%s", r.raw)
	})
}
