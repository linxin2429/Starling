package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/cache"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// 运维子命令 bootstrap、seed demo、user unlock（设计文档第 4 节）与 dek rewrap（cmd_dek.go）：与 iam serve 使用相同的配置，
// 直连数据库完成公共装配（newWireCtx），不连 NATS、不起 gRPC；事件与审计写入 mq_outbox，由运行中的 iam serve 发布。

// maxSecretFileSize 是 secret 文件的大小上限（字节）。
const maxSecretFileSize = 4 << 10

// configLoader 加载并校验配置（生产为 conf.LoadConfig，测试注入内存配置）。
type configLoader func(path string) (conf.Config, error)

// opsCommands 返回使用 load 加载配置的 bootstrap、seed（子命令 demo）、user（子命令 unlock）、dek（子命令 rewrap）。
func opsCommands(load configLoader) []*cobra.Command {
	return []*cobra.Command{bootstrapCommand(load), seedCommand(load), userCommand(load), dekCommand(load)}
}

// loadToolConfig 取根命令持久标志 --config 的值并调用 load；校验只发生在 load 内。
func loadToolConfig(cmd *cobra.Command, load configLoader) (*conf.Config, error) {
	f := cmd.Flag("config")
	if f == nil {
		return nil, errors.New("iam: 缺少 --config 标志（运维子命令须挂在 iam 根命令下）")
	}
	cfg, err := load(f.Value.String())
	if err != nil {
		return nil, err
	}
	return &cfg, nil
}

// toolEnv 是一次运维子命令的装配结果。
type toolEnv struct {
	w   *wireCtx
	out io.Writer
}

// runTool 以不含平台连接池的装配执行 fn（见 runToolWith）。
func runTool(cmd *cobra.Command, cfg *conf.Config, fn func(ctx context.Context, e *toolEnv) error) error {
	return runToolWith(cmd, cfg, false, fn)
}

// runToolWith 创建 app（不 Run）→ openToolInfra（platform 为 true 时同时打开 db_platform）→ newWireCtx → 注册用到的审计编码
// （租户、用户）→ fn；结束时释放连接。
func runToolWith(cmd *cobra.Command, cfg *conf.Config, platform bool, fn func(ctx context.Context, e *toolEnv) error,
) (err error) {
	ctx := cmd.Context()
	a, err := app.New(ctx, cfg.App, app.WithLogWriter(cmd.ErrOrStderr()), app.WithoutDefaultLogger())
	if err != nil {
		return err
	}
	defer func() {
		if cerr := a.Close(context.WithoutCancel(ctx)); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	in, err := openToolInfra(ctx, a, cfg, platform)
	if err != nil {
		return err
	}
	w, err := newWireCtx(ctx, a, cfg, in)
	if err != nil {
		return err
	}
	service.RegisterTenantAudit(w.auditCodec)
	service.RegisterUserAudit(w.auditCodec)
	return fn(ctx, &toolEnv{w: w, out: cmd.OutOrStdout()})
}

// openToolInfra 打开 db、db_dek、Valkey 客户端（惰性连接，不探测）、KMS 与 data 指标，platform 为 true 时同时打开 db_platform
// （调用方须先确认已配置）；每个连接创建后立即登记关闭。不连 NATS，不打开迁移连接，不加载令牌密钥集。
func openToolInfra(ctx context.Context, a *app.App, cfg *conf.Config, platform bool) (*infra, error) {
	in := &infra{}
	var err error
	if in.metrics, err = data.NewMetrics(a.Metrics()); err != nil {
		return nil, err
	}
	type pool struct {
		name string
		cfg  *db.Config
		dst  **db.DB
	}
	pools := []pool{{"postgres", &cfg.DB, &in.db}, {"postgres-dek", &cfg.DBDEK, &in.dbDEK}}
	if platform {
		pools = append(pools, pool{"postgres-platform", &cfg.DBPlatform, &in.dbPlatform})
	}
	for _, p := range pools {
		pool, err := db.Open(ctx, *p.cfg, db.WithName(p.name), db.WithRegisterer(a.Metrics()), db.WithClock(a.Clock()))
		if err != nil {
			return nil, fmt.Errorf("iam: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dst = pool
	}
	if in.cache, err = cache.Open(cfg.Cache, cache.WithName("valkey"), cache.WithRegisterer(a.Metrics())); err != nil {
		return nil, fmt.Errorf("iam: 连接 Valkey: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return in.cache.Close() })
	if in.kms, err = crypto.NewKMS(cfg.KMS, nil); err != nil {
		return nil, fmt.Errorf("iam: 创建 KMS: %w", err)
	}
	return in, nil
}

// bootstrapFlags 是 bootstrap 的命令行参数。
type bootstrapFlags struct{ passwordFile, username, displayName, cidrs string }

func bootstrapCommand(load configLoader) *cobra.Command {
	var f bootstrapFlags
	cmd := &cobra.Command{
		Use:   "bootstrap",
		Short: "创建平台租户与超级管理员（已存在时不修改任何数据）",
		Long: "只在平台租户不存在时创建平台租户与超级管理员（首次登录必须修改口令）；平台租户已存在时不需要任何创建参数，" +
			"直接以 0 结束。发布顺序：migrate → bootstrap → serve。",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadToolConfig(cmd, load)
			if err != nil {
				return err
			}
			return runTool(cmd, cfg, func(ctx context.Context, e *toolEnv) error {
				res, err := newTenantUsecase(e.w).Bootstrap(ctx, func() (biz.BootstrapInput, error) {
					return bootstrapInput(cfg.App, f)
				})
				if err != nil {
					return err
				}
				if !res.Created {
					_, err = fmt.Fprintf(e.out, "平台租户已存在（%s），未做任何修改。\n", res.TenantID)
					return err
				}
				_, err = fmt.Fprintf(e.out, "已创建平台租户 %s（%s）与超级管理员 %s；首次登录必须修改口令。请立即删除口令 secret 文件。\n",
					biz.PlatformTenantCode, res.TenantID, res.AdminUsername)
				return err
			})
		},
	}
	fl := cmd.Flags()
	fl.StringVar(&f.passwordFile, "admin-password-file", "", "超级管理员初始口令的 secret 文件（创建时必填，用后立即删除）")
	fl.StringVar(&f.username, "admin-username", "admin", "超级管理员登录名")
	fl.StringVar(&f.displayName, "admin-display-name", "平台超级管理员", "超级管理员显示名")
	fl.StringVar(&f.cidrs, "platform-login-cidrs", "", "平台租户登录 IP 白名单（CIDR 或 IP，逗号分隔；生产环境创建时必填）")
	return cmd
}

// bootstrapInput 是 Bootstrap 的 prepare（只在平台租户不存在时调用）：读取口令文件；生产环境要求白名单；解析白名单；
// 预发布和生产环境附加部署口令检查。
func bootstrapInput(cfg app.Config, f bootstrapFlags) (biz.BootstrapInput, error) {
	if f.passwordFile == "" {
		return biz.BootstrapInput{}, errors.New("创建平台租户需要 --admin-password-file")
	}
	pw, err := readSecretFile(f.passwordFile)
	if err != nil {
		return biz.BootstrapInput{}, err
	}
	var items []string
	for _, s := range strings.Split(f.cidrs, ",") {
		if s = strings.TrimSpace(s); s != "" {
			items = append(items, s)
		}
	}
	if cfg.IsProd() && len(items) == 0 {
		return biz.BootstrapInput{}, errors.New("生产环境创建平台租户需要 --platform-login-cidrs（平台租户登录 IP 白名单）")
	}
	allowlist, err := biz.ParseAllowlist(items)
	if err != nil {
		return biz.BootstrapInput{}, fmt.Errorf("--platform-login-cidrs: %w", err)
	}
	in := biz.BootstrapInput{
		AdminUsername: f.username, AdminDisplayName: f.displayName, AdminPassword: pw, LoginAllowlist: allowlist,
	}
	if cfg.StrictSecrets() {
		in.PasswordGuard = prodPasswordGuard(cfg.DevSecretSHA256.AddTo(conf.SecretPolicy()))
	}
	return in, nil
}

// readSecretFile 读取 secret 文件：超过 4 KiB 报错（不截断），去掉末尾一个 \n 或 \r\n，为空报错。
func readSecretFile(path string) (string, error) {
	f, err := os.Open(path) //nolint:gosec // 路径来自运维命令行参数
	if err != nil {
		return "", fmt.Errorf("读取 secret 文件: %w", err)
	}
	defer func() { _ = f.Close() }() // 只读文件，关闭失败不影响读取结果
	b, err := io.ReadAll(io.LimitReader(f, maxSecretFileSize+1))
	if err != nil {
		return "", fmt.Errorf("读取 secret 文件: %w", err)
	}
	if len(b) > maxSecretFileSize {
		return "", fmt.Errorf("secret 文件 %s 超过 4 KiB", path)
	}
	s := string(b)
	if t, ok := strings.CutSuffix(s, "\n"); ok {
		s = strings.TrimSuffix(t, "\r")
	}
	if s == "" {
		return "", fmt.Errorf("secret 文件 %s 为空", path)
	}
	return s, nil
}

// prodPasswordGuard 返回预发布和生产环境的口令检查：pkg/conf.CheckSecrets（字段 admin_password，min=12）按 policy 检查已知弱口令、
// 占位符、开发前缀、禁用指纹、长度与字符种类；错误只含字段名与原因，不含口令。
func prodPasswordGuard(policy pkgconf.SecretPolicy) func(string) error {
	return func(pw string) error {
		return pkgconf.CheckSecrets(struct {
			AdminPassword string `koanf:"admin_password" secret:"min=12"`
		}{pw}, policy)
	}
}

func seedCommand(load configLoader) *cobra.Command {
	var passwordFile, tenantCode, tenantID string
	demo := &cobra.Command{
		Use:   "demo",
		Short: "创建演示租户 demo 与用户 admin、viewer（已存在时不修改任何数据；生产环境拒绝）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadToolConfig(cmd, load)
			if err != nil {
				return err
			}
			if cfg.IsProd() {
				return errors.New("生产环境禁止执行 seed")
			}
			if passwordFile == "" {
				return errors.New("seed demo 需要 --password-file")
			}
			pw, err := readSecretFile(passwordFile)
			if err != nil {
				return err
			}
			if cfg.App.StrictSecrets() {
				if err := prodPasswordGuard(cfg.App.DevSecretSHA256.AddTo(conf.SecretPolicy()))(pw); err != nil {
					return err
				}
			}
			return runTool(cmd, cfg, func(ctx context.Context, e *toolEnv) error {
				return runSeedDemo(ctx, e, pw, tenantCode, tenantID)
			})
		},
	}
	demo.Flags().StringVar(&tenantCode, "tenant-code", "", "隔离测试租户编码（与 tenant-id 同时指定，不能为 demo 或平台编码）")
	demo.Flags().StringVar(&tenantID, "tenant-id", "", "隔离测试租户 UUIDv7")
	demo.MarkFlagsRequiredTogether("tenant-code", "tenant-id")
	demo.Flags().StringVar(&passwordFile, "password-file", "", "演示用户共用口令的 secret 文件（必填）")
	return parentCommand("seed", "写入本地 / e2e 演示数据（生产拒绝执行）", demo)
}

func runSeedDemo(ctx context.Context, e *toolEnv, pw, code, tenantID string) error {
	uc := newTenantUsecase(e.w)
	var res *biz.SeedResult
	var err error
	if code == "" && tenantID == "" {
		code = biz.DemoTenantCode
		res, err = uc.SeedDemo(ctx, pw)
	} else {
		res, err = uc.SeedDemoAt(ctx, pw, code, tenantID)
	}
	if err != nil {
		return err
	}
	if !res.Created {
		_, err = fmt.Fprintf(e.out, "演示租户 %s 已存在（%s），未做任何修改。\n", code, res.TenantID)
		return err
	}
	_, err = fmt.Fprintf(e.out, "已创建演示租户 %s（%s）与用户 admin、viewer。\n", code, res.TenantID)
	return err
}

func userCommand(load configLoader) *cobra.Command {
	var (
		tenant, username string
		forceLogout      bool
	)
	unlock := &cobra.Command{
		Use:   "unlock",
		Short: "break-glass 解锁用户（库内锁定与 Valkey 锁标记），可选强制下线",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if tenant == "" || username == "" {
				return errors.New("user unlock 需要 --tenant 与 --username")
			}
			cfg, err := loadToolConfig(cmd, load)
			if err != nil {
				return err
			}
			return runTool(cmd, cfg, func(ctx context.Context, e *toolEnv) error {
				return runUnlock(ctx, e, tenant, username, forceLogout)
			})
		},
	}
	fl := unlock.Flags()
	fl.StringVar(&tenant, "tenant", "", "租户编码（必填）")
	fl.StringVar(&username, "username", "", "登录名（必填）")
	fl.BoolVar(&forceLogout, "force-logout", false, "同时吊销该用户的全部有效会话")
	return parentCommand("user", "用户运维（break-glass 解锁）", unlock)
}

// runUnlock 执行 user unlock：解析租户 →（可选）强制下线 → 解锁。Valkey 不可用时先输出提示再返回错误。
func runUnlock(ctx context.Context, e *toolEnv, tenantCode, username string, forceLogout bool) error {
	w := e.w
	bg := biz.NewBreakGlass(biz.BreakGlassDeps{
		Tx: w.tx, Tenants: w.tenants, Users: data.NewUserRepo(w.data), Versions: w.versions, Auditor: w.auditor,
		Unlocker: newUserUsecase(w, nil),
	})
	t, err := bg.ResolveTenant(ctx, tenantCode)
	if err != nil {
		return err
	}
	if forceLogout {
		n, err := bg.ForceLogout(ctx, t.ID, username)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(e.out, "已强制下线 %d 个会话\n", n); err != nil {
			return err
		}
	}
	u, err := bg.Unlock(ctx, t.ID, username)
	if biz.IsStateUnavailable(err) {
		_, _ = fmt.Fprintln(e.out, "库内已解锁，Valkey 锁标记将在 TTL 到期后消失（最长为锁定时长）；Valkey 恢复后可重新执行本命令。") // 提示写失败时仍返回原错误
		return err
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(e.out, "已解锁用户 %s（%s，租户 %s）\n", u.Username, u.ID, tenantCode)
	return err
}

// parentCommand 返回只承载子命令的父命令：不带子命令执行时报错，避免部署任务配错时静默成功。
func parentCommand(use, short string, sub *cobra.Command) *cobra.Command {
	cmd := &cobra.Command{
		Use: use, Short: short, Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return fmt.Errorf("缺少子命令（可用：%s）", sub.Name())
		},
	}
	cmd.AddCommand(sub)
	return cmd
}
