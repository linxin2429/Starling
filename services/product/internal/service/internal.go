package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/principal"

	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// InternalService 实现 iot.product.v1.InternalService（设计第 6.3、6.4、9.2 节）：只接受服务主体，调用方白名单由
// grpcx 的鉴权器判定（D18）。租户来自请求参数或路由表，不来自调用主体（服务令牌不带租户）。
type InternalService struct {
	productv1.UnimplementedInternalServiceServer

	uc *biz.InternalUsecase
}

// NewInternalService 创建内部接口服务。
func NewInternalService(uc *biz.InternalUsecase) *InternalService {
	return &InternalService{uc: uc}
}

// productRef 解析请求中的（租户, 产品 ID）；非法或为全零时按产品不存在处理。
func productRef(ref *productv1.ProductRef) (uuid.UUID, uuid.UUID, error) {
	tenantID, err := aip.ParseID(ref.GetTenantId(), biz.ErrProductNotFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	productID, err := aip.ParseID(ref.GetProductId(), biz.ErrProductNotFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return tenantID, productID, nil
}

// 规则与告警只能按已授权的租户产品读取，不接受全局设备侧标识或隐式最新模型。
func requiresPinnedProduct(ctx context.Context) bool {
	p, ok := principal.From(ctx)
	return ok && p.Type == principal.TypeService && (p.ID == "rule" || p.ID == "alarm")
}

// ResolveProductConfig 实现 InternalService。
func (s *InternalService) ResolveProductConfig(ctx context.Context, req *productv1.ResolveProductConfigRequest,
) (*productv1.ProductConfig, error) {
	var in biz.ProductLookup
	if key := req.GetProductKey(); key != "" {
		if requiresPinnedProduct(ctx) {
			return nil, biz.InvalidField("product", "须指定租户与产品 ID")
		}
		in.ProductKey = key
	} else {
		var err error
		if in.TenantID, in.ProductID, err = productRef(req.GetProduct()); err != nil {
			return nil, err
		}
	}
	cfg, err := s.uc.ResolveConfig(ctx, in)
	if err != nil {
		return nil, err
	}
	return productConfigToProto(cfg), nil
}

// ResolveThingModel 实现 InternalService：原样返回发布时存储的规范字节。
func (s *InternalService) ResolveThingModel(ctx context.Context, req *productv1.ResolveThingModelRequest,
) (*productv1.ResolveThingModelResponse, error) {
	tenantID, productID, err := productRef(req.GetProduct())
	if err != nil {
		return nil, err
	}
	if requiresPinnedProduct(ctx) && req.GetVersion() <= 0 {
		return nil, biz.InvalidField("version", "须指定已发布物模型版本")
	}
	v, err := s.uc.ResolveThingModel(ctx, tenantID, productID, req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &productv1.ResolveThingModelResponse{
		Version: v.Version, Content: string(v.Doc.Content), ContentSha256: v.Doc.SHA256,
		PublishTime: timestamppb.New(v.CreatedAt),
	}, nil
}

// ResolveStorageSchema 实现 InternalService：与 tsl.published 载荷使用同一转换（StorageSchemaFromLedger）。
func (s *InternalService) ResolveStorageSchema(ctx context.Context, req *productv1.ResolveStorageSchemaRequest,
) (*productv1.StorageSchema, error) {
	tenantID, productID, err := productRef(req.GetProduct())
	if err != nil {
		return nil, err
	}
	l, err := s.uc.ResolveStorageSchema(ctx, tenantID, productID)
	if err != nil {
		return nil, err
	}
	return StorageSchemaFromLedger(l), nil
}

// VerifyProductSignature 实现 InternalService。
func (s *InternalService) VerifyProductSignature(ctx context.Context, req *productv1.VerifyProductSignatureRequest,
) (*productv1.VerifyProductSignatureResponse, error) {
	res, err := s.uc.VerifySignature(ctx, biz.SignatureInput{
		ProductKey: req.GetProductKey(), DeviceName: req.GetDeviceName(), ET: req.GetEt(), Nonce: req.GetNonce(),
		Signature: req.GetSignature(),
	})
	if err != nil {
		return nil, err
	}
	if !res.Valid {
		return &productv1.VerifyProductSignatureResponse{}, nil
	}
	return &productv1.VerifyProductSignatureResponse{
		Valid: true, TenantId: res.TenantID.String(), ProductId: res.ProductID.String(), Revision: res.Revision,
		DynamicRegistration: &productv1.DynamicRegistration{
			Enabled: res.DynamicRegistration.Enabled,
			Mode:    productv1.DynamicRegistration_Mode(res.DynamicRegistration.Mode),
		},
	}, nil
}

// productConfigToProto 把运行时配置快照转换为 API 表示（配置已补齐默认值，Topic 类按 path 升序）。
func productConfigToProto(c *biz.ProductConfig) *productv1.ProductConfig {
	p := c.Product
	classes := make([]*productv1.TopicClass, len(c.TopicClasses))
	for i, tc := range c.TopicClasses {
		classes[i] = topicClassToProto(tc)
	}
	return &productv1.ProductConfig{
		TenantId: p.TenantID.String(), ProductId: p.ID.String(), ProductKey: p.ProductKey,
		State: productStates[p.State], NodeType: enumKey(nodeTypes, p.NodeType),
		DataFormat: enumKey(dataFormats, p.DataFormat), Access: accessToProto(p.Access),
		Runtime: runtimeToProto(p.Runtime), TopicClasses: classes,
		ThingModelVersion: p.ThingModelVersion, ScriptVersion: p.ScriptVersion,
		Revision: p.Revision,
	}
}

// ResolveProductScript 将已发布版本的源码与摘要原样返回给 script-runner，不读取产品的接入与运行配置。
func (s *InternalService) ResolveProductScript(ctx context.Context, req *productv1.ResolveProductScriptRequest,
) (*productv1.ProductScript, error) {
	tenantID, productID, err := productRef(req.GetProduct())
	if err != nil {
		return nil, err
	}
	v, err := s.uc.ResolveProductScript(ctx, tenantID, productID, req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &productv1.ProductScript{Version: v.Version, Source: v.Source, SourceSha256: v.SourceSHA256}, nil
}
