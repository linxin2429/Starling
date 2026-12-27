package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"
	"google.golang.org/protobuf/types/known/emptypb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// 每个独立场景复用自己的租户与应用。管理员口令只留在 0600 的准备记录中，不传递给模拟器。
type account struct {
	ID        string `json:"tenant_id"`
	Code      string `json:"code"`
	Pool      string `json:"pool"`
	DB        string `json:"storage_db"`
	Password  string `json:"password,omitempty"`
	Role      string `json:"role"`
	App       string `json:"app"`
	AccessKey string `json:"access_key"`
}

func (a *account) admin(ctx context.Context, g *gateway) (string, error) {
	password := a.Password
	if a.Code == "demo" {
		password = os.Getenv("IOT_IAM_SEED_PASSWORD")
	}
	return g.login(ctx, a.Code, password)
}

type accounts map[string]*account

func (l *layout) manifest() string {
	if l.Name == smoke {
		return filepath.Join(l.work, "smoke.json")
	}
	return filepath.Join(l.dir, "accounts.json")
}
func (l *layout) secret(name string) string { return filepath.Join(l.dir, name+".secret") }

func writeJSON(path string, data any) error {
	body, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	return privateWrite(path, body)
}

func readJSON(path string, v any) error {
	//nolint:gosec // G703 路径只由固定场景名和本地运行编号构成。
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("%s 的 JSON 格式无效", path)
	}
	return nil
}

func (l *layout) createAccount(ctx context.Context, g *gateway) (*iamv1.Tenant, string, string, error) {
	if l.Name == smoke {
		t, token, err := g.demo(ctx)
		return t, token, "", err
	}
	t, password, err := g.createTenant(ctx)
	return t, "", password, err
}

func routePool(tenantID string) (string, error) {
	id, err := idgen.Parse(tenantID)
	if err != nil || id == [16]byte{} || id.String() != tenantID {
		return "", errors.New("租户 UUID 无效")
	}
	return scriptclient.RoutePool([]string{"p0", "p1"}, nil, id)
}

func (l *layout) selectTenant(ctx context.Context, g *gateway, alias string,
	pools map[string]string,
) (*account, string, error) {
	for range 32 {
		tenant, token, password, err := l.createAccount(ctx, g)
		if err != nil {
			return nil, "", err
		}
		id := strings.TrimPrefix(tenant.GetName(), "tenants/")
		pool, err := routePool(id)
		if err != nil {
			return nil, "", err
		}
		if !l.ScriptPools.matchesPool(alias, pool, pools) {
			if err := g.platform(ctx, http.MethodPost, tenant.GetName()+":disable", &emptypb.Empty{}, nil); err != nil {
				return nil, "", err
			}
			continue
		}
		dbName, err := storageDB(tenant.GetStorageTier())
		if err != nil {
			return nil, "", err
		}
		if l.Name != smoke {
			token, password, err = g.activate(ctx, tenant.GetCode(), password)
			if err != nil {
				return nil, "", err
			}
		}
		return &account{ID: id, Code: tenant.GetCode(), Pool: pool, DB: dbName, Password: password}, token, nil
	}
	return nil, "", fmt.Errorf("连续创建的租户均未满足 %s 的脚本池约束", alias)
}

func (l *layout) prepareAccounts(ctx context.Context, g *gateway) (accounts, error) {
	loaded := accounts{}
	if err := readJSON(l.manifest(), &loaded); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if loaded == nil {
		return nil, errors.New("账号记录为空")
	}
	pools := map[string]string{}
	for _, alias := range l.Tenants {
		a := loaded[alias]
		var token string
		var err error
		if a == nil {
			a, token, err = l.selectTenant(ctx, g, alias, pools)
			if err != nil {
				return nil, fmt.Errorf("准备 %s 租户: %w", alias, err)
			}
			loaded[alias] = a
			if err := writeJSON(l.manifest(), loaded); err != nil {
				return nil, err
			}
		}
		if err := l.verifyPool(alias, a, pools); err != nil {
			return nil, err
		}
		if err := l.finishAccount(ctx, g, token, alias, loaded); err != nil {
			return nil, err
		}
	}
	return loaded, nil
}

func (l *layout) finishAccount(ctx context.Context, g *gateway, token, alias string, users accounts) error {
	a := users[alias]
	if a.AccessKey != "" {
		_, err := os.Stat(l.secret(alias)) //nolint:gosec // G703 租户别名已经 validateTenants 校验。
		return err
	}
	if token == "" {
		var err error
		token, err = a.admin(ctx, g)
		if err != nil {
			return err
		}
	}
	if err := g.awaitTenant(ctx, token); err != nil {
		return fmt.Errorf("等待网关得知 %s 租户: %w", alias, err)
	}
	return l.ensureApplication(ctx, g, token, alias, users)
}

// 每拿到一个资源名即写回，支持中断后的继续准备和 smoke 回收。
func (l *layout) ensureApplication(ctx context.Context, g *gateway, token, alias string, users accounts) error {
	a := users[alias]
	var err error
	if a.Role == "" {
		a.Role, err = g.createRole(ctx, token)
		if err != nil {
			return fmt.Errorf("创建压测角色: %w", err)
		}
		if err := writeJSON(l.manifest(), users); err != nil {
			return err
		}
	}
	if a.App == "" {
		a.App, err = g.createApp(ctx, token, a.Role)
		if err != nil {
			return fmt.Errorf("创建压测应用: %w", err)
		}
		if err := writeJSON(l.manifest(), users); err != nil {
			return err
		}
	}
	key := new(iamv1.AccessKey)
	if err := g.request(ctx, http.MethodPost, a.App+"/accessKeys", token, &iamv1.AccessKey{}, key); err != nil {
		return fmt.Errorf("创建压测访问密钥: %w", err)
	}
	if key.GetAccessKeyId() == "" || key.GetSecretAccessKey() == "" {
		return errors.New("创建访问密钥的响应不完整")
	}
	if err := privateWrite(l.secret(alias), []byte(key.GetSecretAccessKey())); err != nil {
		return err
	}
	a.AccessKey = key.GetAccessKeyId()
	return writeJSON(l.manifest(), users)
}

func (l *layout) revokeSmoke(ctx context.Context, g *gateway) error {
	if l.Name != smoke {
		return errors.New("仅支持清理 smoke 应用")
	}
	var users accounts
	if err := readJSON(l.manifest(), &users); err != nil {
		return err
	}
	a := users["demo"]
	if a == nil || a.Code != "demo" {
		return errors.New("smoke 账号记录无效")
	}
	actual, token, err := g.demo(ctx)
	if err != nil {
		return err
	}
	if actual.GetName() != "tenants/"+a.ID {
		return errors.New("演示租户已变更，拒绝跨租户清理")
	}
	for _, item := range []struct{ kind, name, suffix string }{
		{"apps/", a.App, "?force=true"}, {"roles/", a.Role, ""},
	} {
		if item.name == "" {
			continue
		}
		id, present := strings.CutPrefix(item.name, item.kind)
		if _, err := idgen.Parse(id); !present || err != nil {
			return errors.New("压测资源名无效")
		}
		err := g.request(ctx, http.MethodDelete, item.name+item.suffix, token, nil, nil)
		if err != nil {
			if status, ok := errors.AsType[statusError](err); !ok || status.status != http.StatusNotFound {
				return err
			}
		}
	}
	return os.Remove(l.manifest())
}

func (l *layout) writeConfig(base string, users accounts) ([]string, error) {
	p, err := port("IOT_TDENGINE_READER_PORT", 6051)
	if err != nil {
		return nil, err
	}
	admin, err := port("IOT_LOAD_SIMULATOR_PORT", 19120)
	if err != nil {
		return nil, err
	}
	readerPassword := os.Getenv("IOT_TDENGINE_READER_PASSWORD")
	if readerPassword == "" {
		return nil, errors.New("未设置只读 TDengine 账号口令")
	}
	path := l.secret("td-reader")
	if err := privateWrite(path, []byte(readerPassword)); err != nil {
		return nil, err
	}
	env := []string{"IOT_SIMULATOR_TDENGINE__PASSWORD_FILE=" + path}
	apps := map[string]any{}
	for _, alias := range l.Tenants {
		user := users[alias]
		apps[alias] = map[string]string{"tenant_id": user.ID, "access_key": user.AccessKey, "storage_db": user.DB}
		key := "IOT_SIMULATOR_NORTHBOUND__ACCOUNTS__" + strings.ToUpper(alias) + "__SECRET_KEY_FILE="
		env = append(env, key+l.secret(alias))
	}
	model := map[string]any{
		"app": map[string]any{
			"env":   "dev",
			"admin": map[string]any{"addr": net.JoinHostPort(l.gateway, admin), "enable_pprof": false},
		},
		// 将 Go 运行时软目标设在 4 GiB 之下，为其他常驻内存保留 192 MiB。
		"memory_limit_bytes": int64(3904) << 20,
		"out_dir":            l.work, "credentials_path": l.credentialsPath(),
		"northbound":   map[string]any{"url": base, "accounts": apps},
		"script_pools": map[string]any{"names": []string{"p0", "p1"}},
		"tdengine":     map[string]any{"endpoints": []string{"127.0.0.1:" + p}, "user": tdx.ReaderAccount},
		"mqtt":         map[string]any{"allow_insecure_transport": true},
		"source":       map[string]any{"cidr": "127.0.64.0/26"},
	}
	b, err := yaml.Marshal(model)
	if err != nil {
		return nil, err
	}
	return env, privateWrite(l.configPath(), b)
}

func (l *layout) verifyPool(alias string, a *account, pools map[string]string) error {
	// 复用清单也要按真实 UUID 重新计算脚本池，避免过期的清单让故障注入打错池。
	pool, err := routePool(a.ID)
	if err != nil {
		return fmt.Errorf("%s: %w", alias, err)
	}
	if l.Name == smoke && a.Code != "demo" || l.Name != smoke && !strings.HasPrefix(a.Code, "load-") {
		return fmt.Errorf("%s 的账号与项目不匹配", alias)
	}
	if pool != a.Pool || !l.ScriptPools.matchesPool(alias, pool, pools) {
		return fmt.Errorf("%s 的账号与脚本池约束不一致", alias)
	}
	pools[alias] = pool

	return nil
}
