package server

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// 运维子命令 dek rewrap（设计文档第 6.6、8.3 节，L-25）：KEK 轮换（iotctl kek rotate）后把全部 KEK 版本落后的 DEK 重新包装，
// 顺带删除孤儿 DEK。唯一的平台任务：需要 db_platform（iam_platform + AsPlatform）列出跨租户的 DEK。

const (
	// defaultDEKBatchSize 是 --batch-size 的默认值；maxDEKBatchSize 与 data 层单次列出上限一致。
	defaultDEKBatchSize = 500
	maxDEKBatchSize     = 10000
)

// errNoPlatformConfig 表示执行平台任务却未配置 db_platform。
var errNoPlatformConfig = errors.New("iam: dek rewrap 是平台任务，须配置 db_platform（iam_platform，allow_platform=true）")

// Commands 返回 iam 的运维子命令（bootstrap、seed、user、dek）；配置经 conf.LoadConfig 加载并校验，配置文件路径取自根命令的
// --config。
func Commands() []*cobra.Command {
	return opsCommands(func(p string) (conf.Config, error) { return conf.LoadConfig(p) })
}

func dekCommand(load configLoader) *cobra.Command {
	var batch int
	rewrap := &cobra.Command{
		Use:   "rewrap",
		Short: "KEK 轮换后重新包装全部 DEK，并删除孤儿 DEK（需要 db_platform）",
		Long: "先删除租户不存在且创建超过 1 小时的孤儿 DEK，再把 KEK 版本落后于 KMS 当前版本的 DEK 重新包装；每次执行在平台租户" +
			"写一条审计（经 outbox，由运行中的 iam serve 发布）。可重复执行，中断后重跑从剩余记录继续。",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if batch <= 0 || batch > maxDEKBatchSize {
				return fmt.Errorf("--batch-size 须在 1～%d 之间", maxDEKBatchSize)
			}
			cfg, err := loadToolConfig(cmd, load)
			if err != nil {
				return err
			}
			if !cfg.PlatformPoolEnabled() {
				return errNoPlatformConfig
			}
			return runToolWith(cmd, cfg, true, func(ctx context.Context, e *toolEnv) error {
				return runDEKRewrap(ctx, e, batch)
			})
		},
	}
	rewrap.Flags().IntVar(&batch, "batch-size", defaultDEKBatchSize, "每批列出与重新包装的 DEK 数")
	return parentCommand("dek", "数据密钥维护（KEK 轮换后重新包装 DEK）", rewrap)
}

// runDEKRewrap 执行 DEK 维护并把结果输出到标准输出（失败时同样输出已完成的部分，再返回错误）。
func runDEKRewrap(ctx context.Context, e *toolEnv, batch int) error {
	w := e.w
	service.RegisterDEKAudit(w.auditCodec)
	m := biz.NewDEKMaintenance(biz.DEKMaintenanceDeps{
		Tx: w.tx, Auditor: w.auditor, Orphans: data.NewOrphanDEKStore(w.infra.dbDEK, w.infra.dbPlatform),
		Rewrap: w.envelope.RewrapDEKs, KEKVersion: w.infra.kms.CurrentVersion, Metrics: w.infra.metrics,
		Clock: w.clock,
	})
	res, err := m.Rewrap(ctx, batch)
	if res != nil {
		if werr := printDEKRewrap(e.out, res); werr != nil {
			return errors.Join(err, werr)
		}
	}
	return err
}

// printDEKRewrap 输出 DEK 维护结果。
func printDEKRewrap(out io.Writer, res *biz.DEKRewrapResult) error {
	kek := "未知"
	if res.KEKVersion != 0 {
		kek = fmt.Sprint(res.KEKVersion)
	}
	if res.Failed {
		_, err := fmt.Fprintf(out, "DEK 维护失败（%s）：已删除孤儿 DEK %d 个，已重新包装 DEK %d 个（KEK 版本 %s）。\n",
			res.Error, res.OrphansDeleted, res.Rewrapped, kek)
		return err
	}
	_, err := fmt.Fprintf(out, "已删除孤儿 DEK %d 个，已重新包装 DEK %d 个（KEK 版本 %s）。\n",
		res.OrphansDeleted, res.Rewrapped, kek)
	return err
}
