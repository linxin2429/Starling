// Package biz 定义规则和订阅共同使用的领域约束。
package biz

import (
	"strconv"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// CheckQuota 仅在创建时使用，不向缺少用量读取权限的主体透露当前数量。
func CheckQuota(key string, used, limit int64) error {
	if limit <= 0 {
		return errorx.Unavailable(errorx.ReasonUnavailable, "租户限额暂不可用")
	}
	if used >= limit {
		return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "已达到租户套餐限额").
			WithMetadata("quota", key, "limit", strconv.FormatInt(limit, 10))
	}
	return nil
}
