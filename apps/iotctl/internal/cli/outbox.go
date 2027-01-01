package cli

import (
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/iotctl/internal/outboxops"
)

func (a *app) outboxCommand() *cobra.Command {
	root := &cobra.Command{Use: "outbox", Short: "检查和恢复已隔离的 outbox 事件"}
	var r outboxops.Request
	cmd := &cobra.Command{
		Use:   "requeue --service <服务> (--tenant-id <租户> | --platform) (--id <事件> | --all)",
		Short: "预览已隔离未发布的事件，加 --execute 和 --operator 才放回队列",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			env := a.deps.Environ()
			cfg, err := a.loadConfigFrom(cmd, env)
			if err != nil {
				return errors.New("outbox: 配置加载失败，请检查配置、环境和 Secret 文件")
			}
			if !secretFileSet(env, "OUTBOX", "PASSWORD_FILE") {
				// 由 Run 统一拒绝缺失的文件凭据，不允许 YAML、明文环境变量或 PGPASSWORD 兜底。
				cfg.Outbox.Password = ""
			}
			records, err := outboxops.Run(cmd.Context(), cfg.Outbox, r, cfg.StrictSecrets())
			if err != nil {
				return err
			}
			return a.outboxReport(cmd, r, records)
		},
	}
	f := cmd.Flags()
	f.StringVar(&r.Service, "service", "", "服务名（iam、product、device、pki、command、scheduler、data、rule、alarm、notify、ota）")
	f.StringVar(&r.TenantID, "tenant-id", "", "只选该租户的记录（UUIDv7）")
	f.BoolVar(&r.Platform, "platform", false, "只选 tenant_id 为空的事件，不跨租户")
	f.StringArrayVar(&r.IDs, "id", nil, "事件 ID（UUIDv7），多个 ID 请重复使用 --id")
	f.BoolVar(&r.All, "all", false, "选定范围内的全部隔离记录，最多 1000 条")
	f.BoolVar(&r.Execute, "execute", false, "确认根因已修复，执行放回操作")
	f.StringVar(&r.Operator, "operator", "", "执行时必填的值班人员标识（非秘密）")
	cmd.MarkFlagsMutuallyExclusive("tenant-id", "platform")
	cmd.MarkFlagsMutuallyExclusive("id", "all")
	root.AddCommand(cmd)
	return root
}

// outboxReport 只在事务成功后写出可留档的元数据。执行成功表示放回队列，发布由原服务的 relay 完成。
func (a *app) outboxReport(cmd *cobra.Command, r outboxops.Request, rows []outboxops.Record) error {
	mode, requeued := "preview", 0
	if r.Execute {
		mode, requeued = "execute", len(rows)
	}
	report := struct {
		Time     time.Time          `json:"time"`
		Mode     string             `json:"mode"`
		Operator string             `json:"operator,omitempty"`
		Service  string             `json:"service"`
		TenantID string             `json:"tenantId,omitempty"`
		Platform bool               `json:"platform"`
		All      bool               `json:"all"`
		Matched  int                `json:"matched"`
		Requeued int                `json:"requeued"`
		Records  []outboxops.Record `json:"records"`
	}{
		Time: a.deps.Clock.Now().UTC(), Mode: mode, Operator: r.Operator,
		Service: r.Service, TenantID: r.TenantID, Platform: r.Platform, All: r.All,
		Matched: len(rows), Requeued: requeued, Records: rows,
	}
	if err := writeJSON(cmd.OutOrStdout(), report); err != nil {
		return fmt.Errorf("outbox: 事务已完成但输出失败，请核对数据库状态: %w", err)
	}
	return nil
}
