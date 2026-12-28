package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/data"
	"github.com/linxin2429/Starling/services/notify/internal/service"
)

// RepairCommand 创建受控修复命令。审批公钥只读取固定只读挂载，不接受工单自行提供的信任根。
func RepairCommand() *cobra.Command {
	return repairCommand("/etc/iot/notify-repair/trusted.json", runRepair)
}

type repairRunner func(context.Context, string, *biz.RepairOrder, bool) (biz.RepairResult, error)

func repairCommand(trust string, run repairRunner) *cobra.Command {
	var approval, inspector, approver, intent, isolation string
	var apply bool
	cmd := &cobra.Command{
		Use:   "repair-intake",
		Short: "双人审批后复核同一 mid 的未验证隔离候选，默认只检查",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			config, err := cmd.Flags().GetString("config")
			if err != nil {
				return err
			}
			var f service.RepairFiles
			for _, in := range []struct {
				path, name string
				max        int64
				dst        *[]byte
			}{
				{trust, "登记公钥", 64 << 10, &f.Trust},
				{approval, "工单", 4096, &f.Approval},
				{inspector, "核验签名", 64, &f.InspectorSignature},
				{approver, "审批签名", 64, &f.ApproverSignature},
				{intent, "原始意图", 8192, &f.Intent},
				{isolation, "凭据隔离记录", 64 << 10, &f.Isolation},
			} {
				if *in.dst, err = repairFile(in.path, in.max, in.dst == &f.Trust); err != nil {
					return fmt.Errorf("无法读取%s或文件不合规", in.name)
				}
			}
			order, err := f.Parse()
			if err != nil {
				return errors.New("工单、签名或所绑定的证据无效")
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second)
			defer cancel()
			result, err := run(ctx, config, order, apply)
			if err != nil {
				return repairError(err)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s request_id=%s\n", result, order.RequestID)
			return err
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&approval, "approval", "", "限时双签工单 JSON 文件")
	flags.StringVar(&inspector, "inspector-signature", "", "核验人 Ed25519 原始签名文件")
	flags.StringVar(&approver, "approver-signature", "", "审批人 Ed25519 原始签名文件")
	flags.StringVar(&intent, "intent", "", "来源服务持久化的 NotificationRequested 二进制文件")
	flags.StringVar(&isolation, "isolation-evidence", "", "已脱敏的凭据隔离与接管放量核验记录")
	flags.BoolVar(&apply, "apply", false, "提交恢复并写入审计，省略时只检查")
	return cmd
}

func repairError(err error) error {
	// 运维终端不得输出原始 RPC 错误、SQL 参数、文件路径及业务正文。
	switch {
	case errors.Is(err, biz.ErrDenied):
		return errors.New("审批时效、授权、放量或来源复核未通过")
	case errors.Is(err, biz.ErrConflict), errors.Is(err, biz.ErrNotFound):
		return errors.New("隔离证据不匹配、身份已占用或工单冲突")
	default:
		return errors.New("配置、依赖或提交异常，请用原工单核对修复凭证")
	}
}

func repairFile(path string, maxBytes int64, trust bool) ([]byte, error) {
	dir, name := filepath.Split(path)
	if dir == "" {
		dir = "."
	}
	f, err := os.OpenInRoot(dir, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > maxBytes ||
		trust && info.Mode().Perm()&0o222 != 0 {
		return nil, biz.ErrDenied
	}
	b, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil || int64(len(b)) != info.Size() {
		return nil, biz.ErrDenied
	}
	return b, nil
}

func runRepair(ctx context.Context, path string, o *biz.RepairOrder, apply bool) (biz.RepairResult, error) {
	cfg, err := conf.LoadConfig(path)
	if err != nil {
		return "", err
	}
	return runConfiguredRepair(ctx, &cfg, o, apply)
}

func runConfiguredRepair(ctx context.Context, cfg *conf.Config, o *biz.RepairOrder,
	apply bool,
) (res biz.RepairResult, err error) {
	if cfg.Units != "api" || cfg.Validate() != nil {
		return "", errors.New("notify: 修复需要完整控制面配置")
	}
	gate, err := cfg.Rollout.Compile(cfg.App.Env)
	if err != nil || !gate.Internal(o.TenantID) {
		return "", biz.ErrDenied
	}
	appConfig := cfg.App
	appConfig.Telemetry.Enabled = false
	a, err := app.New(ctx, appConfig)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, a.Close(context.WithoutCancel(ctx))) }()
	infra := &infrastructure{}
	if err := infra.clients(a, cfg); err != nil {
		return "", err
	}
	ledger, err := repairStore(ctx, a, cfg)
	if err != nil {
		return "", err
	}
	r := biz.Repairer{Ledger: ledger, Authority: infra.authority, Clock: a.Clock(), Gate: gate}
	return r.Run(ctx, o, apply)
}

// 只连接租户应用池与信封加密池，不启用平台扫描、事件总线、监听端口和派发工作者。
func repairStore(ctx context.Context, a *app.App, cfg *conf.Config) (*data.Store, error) {
	pool, err := db.Open(ctx, cfg.DB, db.WithName("notify"), db.WithClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	a.OnStop("notify", func(context.Context) error { pool.Close(); return nil })
	dek, err := db.Open(ctx, cfg.DEKDB, db.WithName("notify-dek"), db.WithClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	a.OnStop("notify-dek", func(context.Context) error { dek.Close(); return nil })
	keys, err := dekstore.New(conf.Name, dek, nil, a.Clock(), idgen.V7{})
	if err != nil {
		return nil, err
	}
	kms, err := crypto.NewKMS(cfg.KMS, nil)
	if err != nil {
		return nil, err
	}
	env, err := crypto.NewEnvelope(kms, keys, a.Clock(), cfg.Envelope)
	if err != nil {
		return nil, err
	}
	return data.New(pool, nil, env, a.Clock(), idgen.V7{}, cfg.App.InstanceID)
}
