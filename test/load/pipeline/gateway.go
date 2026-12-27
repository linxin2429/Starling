package pipeline

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// 平台租户和管理员与本机 iam-bootstrap 一致。平台账号验证码为 ALWAYS，使用与 IAM e2e 相同的本机测试签发器。
const platformTenant = "00000000-0000-7000-8000-000000000001"

type gateway struct {
	base          string
	client        *http.Client
	platformToken func() (string, error)
}

func localURL(key string, fallback int) (string, error) {
	p, err := port(key, fallback)
	if err != nil {
		return "", err
	}
	return "http://127.0.0.1:" + p, nil
}

func postgresURL(database, user, password string) (string, error) {
	p, err := port("IOT_PG_PORT", 5432)
	if err != nil {
		return "", err
	}
	u := &url.URL{
		Scheme: "postgres", Host: net.JoinHostPort("127.0.0.1", p),
		Path: database, RawQuery: "sslmode=disable", User: url.User(user),
	}
	if password != "" {
		u.User = url.UserPassword(user, password)
	}
	return u.String(), nil
}

func devKey(root, key string) ([]byte, error) {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	return dir.ReadFile(filepath.Join("deploy", "compose", "data", "secrets", "keys", key+".key"))
}

func platformIssuer(ctx context.Context, root string) (func() (string, error), error) {
	pem, err := devKey(root, "iamdev1")
	if err != nil {
		return nil, err
	}
	keys, err := authn.NewKeySetFromConfig(authn.KeySetConfig{
		Active: "iamdev1",
		Keys:   []authn.KeyConfig{{ID: "iamdev1", PrivateKey: string(pem)}},
	})
	if err != nil {
		return nil, err
	}
	issuer, err := authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), keys, clock.Real(), idgen.V7{})
	if err != nil {
		return nil, err
	}
	cfg := db.DefaultConfig("load-pipeline")
	cfg.DSN, err = postgresURL("iot_iam", "iam_app", "")
	if err != nil {
		return nil, err
	}
	cfg.Password = os.Getenv("IOT_PG_APP_PASSWORD")
	d, err := db.Open(ctx, cfg, db.WithName("iot_iam"))
	if err != nil {
		return nil, err
	}
	defer d.Close()
	var admin uuid.UUID
	err = d.InTx(db.WithTenant(ctx, platformTenant), func(ctx context.Context) error {
		const query = "SELECT id FROM iam_user WHERE tenant_id = ? AND username = ?"
		return d.Conn(ctx).Raw(query, platformTenant, "admin").Row().Scan(&admin)
	})
	if err != nil {
		return nil, fmt.Errorf("查询平台管理员: %w", err)
	}
	return func() (string, error) {
		token, _, err := issuer.Issue(authn.UserClaims{
			Subject: admin.String(), TenantID: platformTenant,
			SessionID: idgen.NewString(), Roles: []string{"platform_super_admin"}, DataScope: principal.ScopeAll,
			AMR: []string{"pwd"}, PlatformAdmin: true,
		})
		return token, err
	}, nil
}

func localClient() *http.Client {
	// 限定本机 compose 的管理入口，不继承主机 HTTP 代理，不携带认证信息跟随跳转。
	return &http.Client{
		Timeout: 15 * time.Second, Transport: &http.Transport{IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func openGateway(ctx context.Context, root string) (*gateway, error) {
	base, err := localURL("IOT_APIGW_HTTP_PORT", 18082)
	if err != nil {
		return nil, err
	}
	issue, err := platformIssuer(ctx, root)
	if err != nil {
		return nil, err
	}
	return &gateway{base: base, client: localClient(), platformToken: issue}, nil
}

type statusError struct {
	status int
	reason string
}

func (e statusError) Error() string { return fmt.Sprintf("HTTP %d (%s)", e.status, e.reason) }

func (g *gateway) request(ctx context.Context, method, path, token string, in, out proto.Message) error {
	var body io.Reader = http.NoBody
	if in != nil {
		b, err := protojson.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	//nolint:gosec // G704 地址固定为回环上的本机网关，资源路径始终加 /api/v1/ 前缀。
	req, err := http.NewRequestWithContext(ctx, method, g.base+"/api/v1/"+path, body)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := g.client.Do(req) //nolint:gosec // G704 本机客户端禁止重定向与代理。
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return err
	}
	if res.StatusCode/100 != 2 {
		var reply struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil {
			reply.Reason = "INVALID_RESPONSE"
		}
		return statusError{res.StatusCode, reply.Reason}
	}
	if out != nil {
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, out); err != nil {
			return errors.New("解析北向接口响应失败")
		}
	}
	return nil
}

func (g *gateway) platform(ctx context.Context, method, path string, in, out proto.Message) error {
	token, err := g.platformToken()
	if err != nil {
		return err
	}
	return g.request(ctx, method, path, token, in, out)
}

func (g *gateway) createTenant(ctx context.Context) (*iamv1.Tenant, string, error) {
	code := "load-" + idgen.Compact(idgen.New())[14:28]
	password := rand.Text() + "Aa1!"
	req := &iamv1.Tenant{
		Code: code, DisplayName: "压测 " + code, Plan: "plans/standard",
		InitialAdmin: &iamv1.Tenant_InitialAdmin{
			Username: "admin", DisplayName: "压测管理员", Password: password,
			Email: "admin@" + code + ".example.com",
		},
	}
	out := new(iamv1.Tenant)
	if err := g.platform(ctx, http.MethodPost, "tenants", req, out); err != nil {
		return nil, "", err
	}
	return out, password, nil
}

// auth 只重试被限流的认证请求。登录和首次改密共用每 IP 的 30 次/分钟预算，多租户准备可能用尽首批额度。
func (g *gateway) auth(ctx context.Context, path string, in, out proto.Message) error {
	return retryStatus(ctx, 65*time.Second, http.StatusTooManyRequests, func(ctx context.Context) error {
		return g.request(ctx, http.MethodPost, path, "", in, out)
	})
}

// awaitTenant 等待网关得知令牌所属租户的状态。租户创建事件到达前，已认证请求返回可重试的 503，
// 这里只重试读请求，避免重复创建资源。
func (g *gateway) awaitTenant(ctx context.Context, token string) error {
	return retryStatus(ctx, 15*time.Second, http.StatusServiceUnavailable, func(ctx context.Context) error {
		return g.request(ctx, http.MethodGet, "account", token, nil, nil)
	})
}

// retryStatus 在返回指定状态码时每 2 秒重发一次，直到得到其他结果或超过 limit。
func retryStatus(ctx context.Context, limit time.Duration, status int, send func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for {
		err := send(ctx)
		if reply, ok := errors.AsType[statusError](err); !ok || reply.status != status {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}

func (g *gateway) login(ctx context.Context, code, password string) (string, error) {
	resp := new(iamv1.LoginResponse)
	err := g.auth(ctx, "auth:login",
		&iamv1.LoginRequest{Tenant: code, Username: "admin", Password: password}, resp)
	if err != nil {
		return "", err
	}
	if resp.GetTokens().GetAccessToken() == "" {
		return "", errors.New("本机管理员未取得访问令牌")
	}
	return resp.GetTokens().GetAccessToken(), nil
}

// activate 等待租户创建事件到达网关，新租户初始口令必须在第一次登录时更换。
func (g *gateway) activate(ctx context.Context, code, password string) (string, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		token, err := g.login(ctx, code, password)
		if err == nil {
			return token, password, nil
		}
		reply, ok := errors.AsType[statusError](err)
		if !ok {
			return "", "", err
		}
		if reply.reason == "PASSWORD_EXPIRED" {
			break
		}
		if reply.status < 500 && !strings.HasPrefix(reply.reason, "TENANT_") {
			return "", "", err
		}
		select {
		case <-ctx.Done():
			return "", "", errors.Join(err, ctx.Err())
		case <-ticker.C:
		}
	}
	replacement := rand.Text() + "Aa2!"
	resp := new(iamv1.ChangeExpiredPasswordResponse)
	err := g.auth(ctx, "auth:changeExpiredPassword", &iamv1.ChangeExpiredPasswordRequest{
		Tenant: code, Username: "admin", Password: password, NewPassword: replacement,
	}, resp)
	if err != nil {
		return "", "", err
	}
	if resp.GetTokens().GetAccessToken() == "" {
		return "", "", errors.New("首次改密未取得访问令牌")
	}
	return resp.GetTokens().GetAccessToken(), replacement, nil
}

func (g *gateway) demo(ctx context.Context) (*iamv1.Tenant, string, error) {
	token, err := g.login(ctx, "demo", os.Getenv("IOT_IAM_SEED_PASSWORD"))
	if err != nil {
		return nil, "", fmt.Errorf("登录演示租户（需要 make seed）: %w", err)
	}
	account := new(iamv1.Account)
	if err := g.request(ctx, http.MethodGet, "account", token, nil, account); err != nil {
		return nil, "", err
	}
	if account.GetTenantCode() != "demo" {
		return nil, "", errors.New("smoke 只能在 demo 租户运行")
	}
	tenant := new(iamv1.Tenant)
	if err := g.platform(ctx, http.MethodGet, account.GetTenant(), nil, tenant); err != nil {
		return nil, "", err
	}
	return tenant, token, nil
}

func storageDB(tier iamv1.StorageTier) (string, error) {
	name := strings.ToLower(strings.TrimPrefix(tier.String(), "STORAGE_TIER_"))
	spec, ok := tdx.DatabaseForTier(name)
	if !ok {
		return "", fmt.Errorf("缺少保留档位 %s 对应的设备库", name)
	}
	return spec.Name, nil
}

func permissions() []string {
	return []string{
		"product:product:create", "product:product:publish", "product:thingModel:import", "product:thingModel:publish",
		"product:topicClass:create", "product:script:update", "product:script:publish",
		"device:device:create", "device:device:read", "pki:deviceCertificate:issue",
		"command:property:set", "command:service:invoke", "command:command:read", "data:property:read",
	}
}

func (g *gateway) createRole(ctx context.Context, token string) (string, error) {
	req := &iamv1.Role{
		Code: "load_" + idgen.Compact(idgen.New())[14:28], DisplayName: "压测角色",
		DataScope: iamv1.DataScope_DATA_SCOPE_ALL, Permissions: permissions(),
	}
	role := new(iamv1.Role)
	err := g.request(ctx, http.MethodPost, "roles", token, req, role)
	return role.GetName(), err
}

func (g *gateway) createApp(ctx context.Context, token, role string) (string, error) {
	req := &iamv1.App{
		DisplayName: "设备压测", Roles: []string{role}, Scopes: permissions(),
		RateLimit: &iamv1.App_RateLimit{RequestsPerSecond: 200, Burst: 400},
	}
	app := new(iamv1.App)
	err := g.request(ctx, http.MethodPost, "apps", token, req, app)
	return app.GetName(), err
}
