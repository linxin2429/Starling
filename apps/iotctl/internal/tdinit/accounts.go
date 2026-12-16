package tdinit

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// AccountConfig 只供 tdengine accounts 使用。口令均来自专用 *_FILE，其他子命令不要求提供。
type AccountConfig struct {
	// WriterPassword 是 iot_writer 的口令。
	WriterPassword string `koanf:"writer_password" secret:"optional"`
	// ReaderPassword 是 iot_reader 的口令。
	ReaderPassword string `koanf:"reader_password" secret:"optional"`
	// MeshMTLS 表示部署已按 TD-55 验证 taosAdapter 链路由服务网格 mTLS 保护，默认关闭。
	MeshMTLS bool `koanf:"mesh_mtls"`
}

type account struct {
	name, password string
}

func (c AccountConfig) accounts() [2]account {
	return [2]account{{tdx.WriterAccount, c.WriterPassword}, {tdx.ReaderAccount, c.ReaderPassword}}
}

// Validate 在连接前检查完整配置。预发布和生产的口令强度及开发指纹由 conf.Load 统一校验。
func (c AccountConfig) Validate(conn tdx.Config, strict bool) error {
	var errs []error
	if conn.User != "root" || conn.Password == "" {
		errs = append(errs, errors.New("tdengine accounts 需要 root 管理连接和口令文件"))
	}
	if strict && !conn.TLS && !c.MeshMTLS {
		errs = append(errs, errors.New("预发布和生产需要 tdengine.tls 或已验证的 td_accounts.mesh_mtls"))
	}
	// 端点只能是 host:port。禁止 URL 路径、凭据或参数进入驱动构造的 WebSocket 地址。
	for _, ep := range conn.Endpoints {
		if strings.ContainsAny(ep, "/\\?#@% \t\r\n") {
			errs = append(errs, errors.New("tdengine.endpoints 仅允许 host:port"))
			break
		}
	}
	if conn.Validate() != nil {
		errs = append(errs, errors.New("tdengine 管理连接配置无效，请核对端点与连接参数"))
	}
	if c.ReaderPassword == c.WriterPassword || c.ReaderPassword == conn.Password || c.WriterPassword == conn.Password {
		errs = append(errs, errors.New("root、iot_writer 与 iot_reader 必须分别使用独立口令"))
	}
	for _, user := range c.accounts() {
		if err := tdx.ValidateBusinessPassword(user.password); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", user.name, err))
		}
	}
	return errors.Join(errs...)
}

// AccountAdmin 仅允许检查与创建固定业务账号，没有删除、改密或授权入口。
type AccountAdmin interface {
	HasBusinessAccount(ctx context.Context, name string) (bool, error)
	CreateBusinessAccount(ctx context.Context, name, password string) (bool, error)
}

// VerifyLogin 用指定账号的独立连接验证口令。登录失败时驱动错误可能携带凭据，调用者不转发原文。
type VerifyLogin func(ctx context.Context, name, password string) error

// AccountResult 是不含口令的账号核查结果。
type AccountResult struct {
	Name    string
	Created bool
}

// EnsureAccounts 先核对所有既有账号，再补建缺失项。checkOnly 只执行只读核查。
// TDengine 不支持账号事务。中途失败时保留已建账号，修正配置后可安全重试。
func (c AccountConfig) EnsureAccounts(
	ctx context.Context, admin AccountAdmin, verify VerifyLogin, checkOnly bool,
) ([]AccountResult, error) {
	users := c.accounts()
	results := make([]AccountResult, len(users))
	for i, user := range users {
		ok, err := user.check(ctx, admin, verify)
		if err != nil {
			return nil, err
		}
		if ok {
			results[i].Name = user.name
		} else if checkOnly {
			return nil, fmt.Errorf("%s 不存在", user.name)
		}
	}
	for i, user := range users {
		if results[i].Name != "" {
			continue
		}
		created, err := admin.CreateBusinessAccount(ctx, user.name, user.password)
		if err != nil {
			return nil, fmt.Errorf("%s 创建失败，请检查管理权限和口令规则: %w", user.name, safeAccountError(err))
		}
		// 包括另一份初始化任务抢先创建的情形，不能仅凭账号存在判为成功。
		ok, err := user.check(ctx, admin, verify)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%s 创建后未查到，请检查实例后重试", user.name)
		}
		results[i] = AccountResult{Name: user.name, Created: created}
	}
	return results, nil
}

func (u account) check(ctx context.Context, admin AccountAdmin, verify VerifyLogin) (bool, error) {
	exists, err := admin.HasBusinessAccount(ctx, u.name)
	if err != nil {
		return false, fmt.Errorf("%s 核查失败: %w", u.name, safeAccountError(err))
	}
	if exists && verify(ctx, u.name, u.password) != nil {
		return false, fmt.Errorf("%s 登录核验失败，请核对端点和口令文件，已有口令保持不变", u.name)
	}
	return exists, nil
}

// 仅传递 pkg/tdx 已脱敏且不含底层驱动原因的领域错误。其他错误可能包含原始 SQL。
func safeAccountError(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if e, ok := errors.AsType[*errorx.Error](err); ok && e.Unwrap() == nil {
		return e
	}
	return errors.New("请核对 TDengine 实例及账号状态")
}
