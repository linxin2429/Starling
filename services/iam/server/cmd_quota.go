package server

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func quotaCommand(load configLoader) *cobra.Command {
	var before string
	var set []string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "preserve",
		Short: "为升级前的普通租户保留旧上限，列出仍超额的用户和应用",
		Long: "只补齐套餐低于旧上限且没有覆盖值的键。每个租户独立提交，可用原参数重跑。" +
			"请先用 --dry-run 核对差异，再执行写入。",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			in, err := parseQuotaPreserve(before, set, dryRun)
			if err != nil {
				return err
			}
			cfg, err := loadToolConfig(cmd, load)
			if err != nil {
				return err
			}
			return runTool(cmd, cfg, func(ctx context.Context, e *toolEnv) error {
				return newTenantUsecase(e.w).PreserveQuotas(ctx, in, func(result biz.QuotaReport) error {
					return printQuotaReport(e.out, result, dryRun)
				})
			})
		},
	}
	cmd.Flags().StringVar(&before, "before", "", "只处理创建时间早于此时间的租户（必填，RFC 3339）")
	cmd.Flags().StringArrayVar(&set, "set", nil, "指定旧上限，格式为 键=整数，可重复指定不同的键")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "只预览将补齐的键和补齐后仍超额的资源")
	return parentCommand("quota", "租户限额维护", cmd)
}

func parseQuotaPreserve(before string, set []string, dryRun bool) (biz.QuotaPreserve, error) {
	at, err := time.Parse(time.RFC3339Nano, before)
	if err != nil {
		return biz.QuotaPreserve{}, fmt.Errorf("--before 必须是 RFC 3339 时间: %w", err)
	}
	in := biz.QuotaPreserve{Before: at.UTC(), DryRun: dryRun, Set: make(map[string]int64, len(set))}
	for _, s := range set {
		key, value, ok := strings.Cut(s, "=")
		if !ok || key == "" {
			return biz.QuotaPreserve{}, fmt.Errorf("--set 需要 键=整数，收到 %q", s)
		}
		if _, ok := in.Set[key]; ok {
			return biz.QuotaPreserve{}, fmt.Errorf("--set 重复指定了 %q", key)
		}
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return biz.QuotaPreserve{}, fmt.Errorf("--set %s 的上限须为整数: %w", key, err)
		}
		in.Set[key] = n
	}
	return in, nil
}

func printQuotaReport(w io.Writer, result biz.QuotaReport, dryRun bool) error {
	if len(result.Added) > 0 {
		action := "added"
		if dryRun {
			action = "would_add"
		}
		if _, err := fmt.Fprintf(w, "tenant_id=%s %s=%s\n", result.TenantID, action,
			strings.Join(result.Added, ",")); err != nil {
			return err
		}
	}
	for _, item := range result.Excess {
		if _, err := fmt.Fprintf(w, "tenant_id=%s over=%s used=%d limit=%d\n", result.TenantID, item.Key,
			item.Used, item.Limit); err != nil {
			return err
		}
	}
	return nil
}
