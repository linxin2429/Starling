package client

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Product 固定产品目录中的不可变筛选键，避免将请求字段拼进设备 DSL。
func (d DeviceCatalog) Product(ctx context.Context, tenant, product uuid.UUID) (string, schema.Directory, error) {
	cfg, err := d.Configs.Config(ctx, productclient.ByID(tenant, product))
	if err != nil {
		if errors.Is(productError(err), schema.ErrProductNotFound) {
			return "", nil, biz.ErrPropertyNotFound
		}
		return "", nil, biz.ErrUnavailable.WithCause(err)
	}
	if cfg.GetProductKey() == "" || cfg.GetThingModelVersion() <= 0 {
		return "", nil, biz.ErrPropertyNotFound
	}
	dir, err := d.Schemas.Directory(ctx, tenant, product, cfg.GetThingModelVersion())
	if err != nil {
		return "", nil, biz.ErrUnavailable.WithCause(err)
	}
	return cfg.GetProductKey(), dir, nil
}
