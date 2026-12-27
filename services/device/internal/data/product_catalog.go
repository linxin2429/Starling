package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// reasonProductNotFound 是 product 返回的「产品不存在」原因（含已删除、属于他租户）。
var reasonProductNotFound = productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND.Reason()

// productConfigCache 是带缓存的产品配置读取（*productclient.Cache 实现，ADR-0033）。
type productConfigCache interface {
	Config(ctx context.Context, key productclient.Key) (*productv1.ProductConfig, error)
	Recheck(ctx context.Context, key productclient.Key) (*productv1.ProductConfig, bool, error)
}

// productConfigResolver 是不经缓存的产品配置读取（*productclient.Client 实现）。
type productConfigResolver interface {
	ResolveProductConfig(ctx context.Context, key productclient.Key) (*productv1.ProductConfig, error)
}

// ProductCatalog 实现 biz.ProductCatalog：读取经 productclient 的缓存，核实绕过缓存直接调用 product。
type ProductCatalog struct {
	cache  productConfigCache
	client productConfigResolver
}

var _ biz.ProductCatalog = (*ProductCatalog)(nil)

// NewProductCatalog 创建产品目录适配；cache 为 productclient.NewCache 的结果，client 为它的回源客户端。
func NewProductCatalog(cache productConfigCache, client productConfigResolver) *ProductCatalog {
	return &ProductCatalog{cache: cache, client: client}
}

// Product 实现 biz.ProductCatalog。
func (c *ProductCatalog) Product(ctx context.Context, tenantID, productID uuid.UUID) (biz.Product, error) {
	cfg, err := c.cache.Config(ctx, productclient.ByID(tenantID, productID))
	return toProduct(cfg, err, tenantID)
}

// ProductByKey 实现 biz.ProductCatalog。
func (c *ProductCatalog) ProductByKey(ctx context.Context, productKey string) (biz.Product, error) {
	cfg, err := c.cache.Config(ctx, productclient.ByProductKey(productKey))
	return toProduct(cfg, err, uuid.Nil)
}

// VerifyProduct 实现 biz.ProductCatalog。
func (c *ProductCatalog) VerifyProduct(ctx context.Context, tenantID, productID uuid.UUID) (biz.Product, error) {
	cfg, err := c.client.ResolveProductConfig(ctx, productclient.ByID(tenantID, productID))
	return toProduct(cfg, err, tenantID)
}

// toProduct 把 product 的配置转换为领域对象：PRODUCT_NOT_FOUND 映射为 biz.ErrProductNotInCatalog；tenantID 非空时要求
// 配置属于该租户（product 按租户查询，不一致说明响应异常，按内部错误处理）。
func toProduct(cfg *productv1.ProductConfig, err error, tenantID uuid.UUID) (biz.Product, error) {
	if err != nil {
		if errorx.ReasonOf(err) == reasonProductNotFound {
			return biz.Product{}, biz.ErrProductNotInCatalog
		}
		return biz.Product{}, fmt.Errorf("读取产品配置: %w", err)
	}
	tid, terr := uuid.Parse(cfg.GetTenantId())
	pid, perr := uuid.Parse(cfg.GetProductId())
	if terr != nil || perr != nil || cfg.GetProductKey() == "" {
		return biz.Product{}, errorx.Internal(errorx.ReasonInternal, "产品配置缺少租户、产品 ID 或 productKey")
	}
	if tenantID != uuid.Nil && tid != tenantID {
		return biz.Product{}, errorx.Internal(errorx.ReasonInternal, "产品配置的租户与请求不一致")
	}
	return biz.Product{
		TenantID: tid, ID: pid, ProductKey: cfg.GetProductKey(), NodeType: biz.NodeType(cfg.GetNodeType()),
		Revision: cfg.GetRevision(),
	}, nil
}

var _ biz.TopicClasses = (*ProductCatalog)(nil)

// Classes 实现 biz.TopicClasses，按设备的租户和产品读取配置。
func (c *ProductCatalog) Classes(ctx context.Context, device *biz.Device) ([]topic.Class, error) {
	cfg, err := c.cache.Config(ctx, productclient.ByID(device.TenantID, device.ProductID))
	return classesFor(device, cfg, err)
}

// RecheckClasses 让缓存按产品限频回源，调用方只在取得新版本时重新判断权限。
func (c *ProductCatalog) RecheckClasses(ctx context.Context, device *biz.Device) ([]topic.Class, bool, error) {
	cfg, changed, err := c.cache.Recheck(ctx, productclient.ByID(device.TenantID, device.ProductID))
	if !changed && err == nil {
		// 未取得新版本（包括本地复核限速时缓存已经失效），保留本次原判定。
		return nil, false, nil
	}
	classes, err := classesFor(device, cfg, err)
	return classes, err == nil, err
}

func classesFor(device *biz.Device, cfg *productv1.ProductConfig, err error) ([]topic.Class, error) {
	product, err := toProduct(cfg, err, device.TenantID)
	if err != nil {
		return nil, err
	}
	if product.ID != device.ProductID || product.ProductKey != device.ProductKey {
		return nil, errorx.Internal(errorx.ReasonInternal, "产品配置与设备登记的产品不一致")
	}
	classes := make([]topic.Class, 0, len(cfg.GetTopicClasses()))
	for _, c := range cfg.GetTopicClasses() {
		// TopicClass.Access 与 protocol/topic.Access 同序，未知权限不会被 CanPublish 放行。
		classes = append(classes, topic.Class{Path: c.GetPath(), Access: topic.Access(c.GetAccess())})
	}
	return classes, nil
}
