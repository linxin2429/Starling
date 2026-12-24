package data

import (
	"context"
	"fmt"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// OverrideProducts 是只用于人工干预的直连客户端。配置缓存或熔断状态不能替代产品归属和当前版本核实。
type OverrideProducts struct {
	client productv1.InternalServiceClient
}

// NewOverrideProducts 使用装配了 processor 身份令牌源的 product 连接。
func NewOverrideProducts(client productv1.InternalServiceClient) *OverrideProducts {
	return &OverrideProducts{client: client}
}

// ScriptVersion 查询指定租户下产品的当前脚本版本。零值表示尚未发布。
func (p *OverrideProducts) ScriptVersion(ctx context.Context, key biz.OverrideKey) (int64, error) {
	ref := &productv1.ProductRef{TenantId: key.TenantID.String(), ProductId: key.ProductID.String()}
	// 直连 product 的 internal 方法必须以服务身份访问，不能透传管理员令牌。
	cfg, err := p.client.ResolveProductConfig(principal.WithToken(ctx, ""), &productv1.ResolveProductConfigRequest{
		Key: &productv1.ResolveProductConfigRequest_Product{Product: ref},
	})
	if err != nil {
		const missing = productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND
		if errorx.IsReasonOf(grpcx.FromError(err), missing) {
			return 0, biz.ErrOverrideProductNotFound
		}
		return 0, fmt.Errorf("processor: 核实脚本版本: %w", err)
	}
	if cfg.GetTenantId() != ref.GetTenantId() || cfg.GetProductId() != ref.GetProductId() {
		return 0, biz.ErrOverrideProductNotFound
	}
	if cfg.GetScriptVersion() < 0 {
		return 0, biz.ErrProductCorrupted
	}
	return cfg.GetScriptVersion(), nil
}
