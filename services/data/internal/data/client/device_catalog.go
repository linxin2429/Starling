package client

import (
	"context"
	"errors"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// ProductConfigs 读取调用方已核实设备所属产品的发布版本。
type ProductConfigs interface {
	Config(context.Context, productclient.Key) (*productv1.ProductConfig, error)
}

// Directories 按租户与产品给出不低于指定版本的累积属性目录。
type Directories interface {
	Directory(context.Context, uuid.UUID, uuid.UUID, int64) (schema.Directory, error)
}

// DeviceCatalog 关联产品配置缓存与累积属性目录缓存。
type DeviceCatalog struct {
	Configs ProductConfigs
	Schemas Directories
}

// Directory 以当前发布版本作为下界。没有物模型时允许批量查询继续检查其他产品。
func (d DeviceCatalog) Directory(ctx context.Context, tenant, product uuid.UUID) (schema.Directory, error) {
	cfg, err := d.Configs.Config(ctx, productclient.ByID(tenant, product))
	if err != nil {
		if errors.Is(productError(err), schema.ErrProductNotFound) {
			return nil, nil
		}
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	dir, err := d.Schemas.Directory(ctx, tenant, product, cfg.GetThingModelVersion())
	if errors.Is(err, schema.ErrProductNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	return dir, nil
}
