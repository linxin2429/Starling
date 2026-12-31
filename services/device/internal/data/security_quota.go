package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

type quotaClient interface {
	BatchGetTenantQuotas(context.Context, *iamv1.BatchGetTenantQuotasRequest) (
		*iamv1.BatchGetTenantQuotasResponse, error)
}

// NewDeviceLimits 复用 iamclient 的租户集合与套餐校验，遍历租户时不占用在线请求的缓存。
func NewDeviceLimits(client quotaClient) biz.DeviceLimits {
	return func(ctx context.Context, tenants []uuid.UUID) (map[uuid.UUID]int64, error) {
		ids := make([]string, len(tenants))
		for i, tenant := range tenants {
			ids[i] = tenant.String()
		}
		resp, err := client.BatchGetTenantQuotas(ctx, &iamv1.BatchGetTenantQuotasRequest{TenantIds: ids})
		if err != nil {
			return nil, fmt.Errorf("批查设备数限额: %w", err)
		}
		limits := make(map[uuid.UUID]int64, len(resp.GetQuotas()))
		for _, row := range resp.GetQuotas() {
			id, err := uuid.Parse(row.GetTenantId())
			if err != nil {
				return nil, fmt.Errorf("解析限额租户 ID: %w", err)
			}
			limits[id] = row.GetQuotas()[quota.DevicesPerTenant]
		}
		return limits, nil
	}
}
