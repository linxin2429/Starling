package data

import (
	"context"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Products 持有共享配置缓存及不可变的分版本物模型校验器。
type Products struct {
	source   *productclient.Client
	cache    *productclient.Cache
	compiled *productclient.CompiledCache[*tsl.Validator]
}

// NewProducts 为下行服务单独限制物模型编译结果的条目数与内存。
func NewProducts(source *productclient.Client, c *productclient.Cache, o productclient.CompiledOptions) *Products {
	return &Products{source: source, cache: c, compiled: productclient.NewCompiledCache(c, compileModel, o)}
}

func compileModel(doc string) (*tsl.Validator, int64, error) {
	model, err := tsl.Parse([]byte(doc))
	if err != nil {
		return nil, 0, err
	}
	validator, err := tsl.Compile(model)
	if err != nil {
		return nil, 0, err
	}
	size := validator.Size()
	return validator, size, nil
}

// Validator 以租户、产品、模型版本为键，避免不同版本和租户间误用。
func (p *Products) Validator(ctx context.Context, product biz.Product) (*tsl.Validator, error) {
	return p.compiled.Get(ctx, product.TenantID, product.ID, product.ModelVersion)
}

// Product 查询本租户的指定产品。
func (p *Products) Product(ctx context.Context, k biz.Key) (biz.Product, error) {
	cfg, err := p.cache.Config(ctx, productclient.ByID(k.TenantID, k.ID))
	return asProduct(cfg, k, "", err)
}

// Current 绕过本地缓存，按服务身份核对管理操作的目标产品和脚本发布版本。
func (p *Products) Current(ctx context.Context, k biz.Key) (biz.Product, error) {
	cfg, err := p.source.ResolveProductConfig(ctx, productclient.ByID(k.TenantID, k.ID))
	return asProduct(cfg, k, "", err)
}

// ByKey 广播按产品键寻址，缓存命中后仍需核对租户。
func (p *Products) ByKey(ctx context.Context, tenant uuid.UUID, key string) (biz.Product, error) {
	cfg, err := p.cache.Config(ctx, productclient.ByProductKey(key))
	return asProduct(cfg, biz.Key{TenantID: tenant}, key, err)
}

// Recheck 只在发现更新时返回可替换的配置。
func (p *Products) Recheck(ctx context.Context, current biz.Product) (biz.Product, bool, error) {
	cfg, changed, err := p.cache.Recheck(ctx, productclient.ByID(current.TenantID, current.ID))
	if err == nil && !changed {
		return current, false, nil
	}
	product, err := asProduct(cfg, current.Key, "", err)
	return product, changed, err
}

func asProduct(cfg *productv1.ProductConfig, k biz.Key, pk string, err error) (biz.Product, error) {
	missing := biz.ErrProductNotFound.WithMetadata("product", "products/"+k.ID.String())
	if pk != "" {
		missing = biz.ErrProductNotFound.WithMetadata("product_key", pk)
	}
	if err != nil {
		if errorx.IsReason(err, "PRODUCT_NOT_FOUND") {
			return biz.Product{}, missing
		}
		return biz.Product{}, err
	}
	pid, parseErr := idgen.Parse(cfg.GetProductId())
	if parseErr != nil || pid == uuid.Nil || cfg.GetTenantId() != k.TenantID.String() ||
		(k.ID != uuid.Nil && k.ID != pid) || (pk != "" && cfg.GetProductKey() != pk) {
		return biz.Product{}, missing
	}
	runtime := cfg.GetRuntime()
	result := biz.Product{
		Key: biz.Key{TenantID: k.TenantID, ID: pid}, ProductKey: cfg.GetProductKey(),
		Raw:     cfg.GetDataFormat() == productv1.DataFormat_DATA_FORMAT_RAW,
		Numeric: runtime.GetNumericIdCompat(), BoolAsInt: runtime.GetBoolAsInt(),
		RejectNewest: runtime.GetOfflineQueuePolicy() == productv1.RuntimeConfig_OFFLINE_QUEUE_POLICY_REJECT_NEWEST,
		ModelVersion: cfg.GetThingModelVersion(), ScriptVersion: cfg.GetScriptVersion(),
	}
	for _, class := range cfg.GetTopicClasses() {
		if class.GetAccess() == productv1.TopicClass_ACCESS_SUB ||
			class.GetAccess() == productv1.TopicClass_ACCESS_ALL {
			result.Subscriptions = append(result.Subscriptions, class.GetPath())
		}
	}
	return result, nil
}
