package biz

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 内部接口用例（设计第 6.3、6.4、9.2 节，ADR-0033）：下游读取已发布配置、物模型与存储 schema，以及动态注册签名校验。
// 全部只读：按 productKey 时先经平台级路由表定位租户（ADR-0034），再在该租户的 REPEATABLE READ 只读事务中读取，
// 使返回的 revision 与内容属于同一快照；解密 productSecret 在事务之外（PG-43）。

// 签名校验结果（iot_product_signature_verifications_total 的 result，设计第 15 节）。
const (
	SignatureResultValid    = "valid"
	SignatureResultInvalid  = "invalid"
	SignatureResultDisabled = "disabled"
)

// registerSignPrefix 是动态注册待签名串的领域前缀（设备协议 §2.6）。
const registerSignPrefix = "register"

// InternalDeps 是内部接口用例的依赖。
type InternalDeps struct {
	Tx           Transactor
	Routes       RouteResolver
	Products     ProductRepo
	TopicClasses TopicClassRepo
	ThingModels  ThingModelRepo
	Secrets      ProductSecrets
	Metrics      InternalMetrics
}

// InternalUsecase 实现 InternalService 的业务规则。
type InternalUsecase struct{ d InternalDeps }

// NewInternalUsecase 创建内部接口用例。
func NewInternalUsecase(d InternalDeps) *InternalUsecase { return &InternalUsecase{d: d} }

// ProductLookup 是查找产品的键：ProductKey 非空时按 productKey 经路由表定位，否则按 TenantID 与 ProductID。
type ProductLookup struct {
	ProductKey string
	TenantID   uuid.UUID
	ProductID  uuid.UUID
}

// ProductConfig 是下游使用的产品运行时配置快照：产品（配置已补齐默认值）与 Topic 类（按 path 升序），来自同一快照。
type ProductConfig struct {
	Product      *Product
	TopicClasses []*TopicClass
}

// SignatureInput 是动态注册签名校验的输入（设备提交的原始字段，设备协议 §2.6）。
type SignatureInput struct {
	ProductKey string
	DeviceName string
	ET         string
	Nonce      string
	// Signature 为设备提交的签名（小写十六进制）。
	Signature string
}

// SignatureResult 是签名校验结果；Valid 为 false 时其余字段为空。
type SignatureResult struct {
	Valid               bool
	TenantID            uuid.UUID
	ProductID           uuid.UUID
	Revision            int64
	DynamicRegistration DynamicRegistration
}

// locate 把查找键解析为（租户, 产品 ID）。
func (uc *InternalUsecase) locate(ctx context.Context, in ProductLookup) (uuid.UUID, uuid.UUID, error) {
	if in.ProductKey == "" {
		return in.TenantID, in.ProductID, nil
	}
	r, err := uc.d.Routes.ResolveProductKey(ctx, in.ProductKey)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return r.TenantID, r.ProductID, nil
}

// getProduct 在快照中读取产品，并核对按 productKey 查找时产品行的 productKey 与路由一致（不一致为数据损坏）。
func (uc *InternalUsecase) getProduct(ctx context.Context, tenantID, productID uuid.UUID, productKey string,
) (*Product, error) {
	p, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone)
	if err != nil {
		return nil, err
	}
	if productKey != "" && p.ProductKey != productKey {
		return nil, errorx.Internal(errorx.ReasonInternal, "产品的 productKey 与路由表不一致").
			WithMetadata("product_id", productID.String())
	}
	return p, nil
}

// ResolveConfig 返回产品的运行时配置：产品行与 Topic 类在同一个 REPEATABLE READ 只读事务中读取（第 6.3 节）。
// 产品不存在、已删除或路由已写墓碑返回 PRODUCT_NOT_FOUND。
func (uc *InternalUsecase) ResolveConfig(ctx context.Context, in ProductLookup) (*ProductConfig, error) {
	tenantID, productID, err := uc.locate(ctx, in)
	if err != nil {
		return nil, err
	}
	out := &ProductConfig{}
	err = uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		p, err := uc.getProduct(ctx, tenantID, productID, in.ProductKey)
		if err != nil {
			return err
		}
		classes, err := uc.d.TopicClasses.ListTopicClasses(ctx, tenantID, productID)
		if err != nil {
			return err
		}
		for _, c := range classes {
			c.ProductKey = p.ProductKey
		}
		out.Product, out.TopicClasses = p, classes
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// thingModelNotPublished 返回产品尚未发布物模型的错误。
func thingModelNotPublished(productID uuid.UUID) error {
	return ErrThingModelNotPublished.WithMetadata("product_id", productID.String())
}

// ResolveThingModel 返回已发布物模型版本（含存储的规范字节，读出时已核对摘要）。version 为 0 时取最新版本；
// 尚未发布返回 PRODUCT_TSL_NOT_PUBLISHED，版本号大于最新版本返回 PRODUCT_TSL_VERSION_NOT_FOUND。
func (uc *InternalUsecase) ResolveThingModel(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*ThingModelVersion, error) {
	var out *ThingModelVersion
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		p, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone)
		if err != nil {
			return err
		}
		if p.ThingModelVersion == 0 {
			return thingModelNotPublished(productID)
		}
		if version == 0 {
			version = p.ThingModelVersion
		}
		if version > p.ThingModelVersion {
			return ErrThingModelVersionNotFound.WithMetadata("product_id", productID.String(),
				"version", strconv.FormatInt(version, 10))
		}
		out, err = uc.d.ThingModels.GetVersionByNumber(ctx, tenantID, productID, version, true)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ResolveStorageSchema 返回产品最新的发布台账（累积存储 schema 由 service 层转换，与 tsl.published 的载荷同源）。
// 尚未发布返回 PRODUCT_TSL_NOT_PUBLISHED；台账版本与产品的最新物模型版本不一致说明数据损坏，返回 INTERNAL。
func (uc *InternalUsecase) ResolveStorageSchema(ctx context.Context, tenantID, productID uuid.UUID,
) (*tsl.Ledger, error) {
	var out *tsl.Ledger
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		p, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone)
		if err != nil {
			return err
		}
		if p.ThingModelVersion == 0 {
			return thingModelNotPublished(productID)
		}
		l, err := uc.d.ThingModels.GetLedger(ctx, tenantID, productID)
		if err != nil {
			return err
		}
		if l.Version() != p.ThingModelVersion {
			return errorx.Internal(errorx.ReasonInternal, "发布台账版本与产品的物模型版本不一致").
				WithMetadata("product_id", productID.String(), "ledger_version", strconv.FormatInt(l.Version(), 10),
					"thing_model_version", strconv.FormatInt(p.ThingModelVersion, 10))
		}
		out = l
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// VerifySignature 校验一型一密动态注册的签名（第 6.4 节）：路由表定位产品，快照中读产品与密文，事务外解密后按协议拼接
// 待签名串并常量时间比较。产品不存在、已删除与签名错误一律返回 Valid=false；签名正确但未开启动态注册返回
// PRODUCT_DYNAMIC_REGISTRATION_DISABLED；解密失败返回 UNAVAILABLE（不计入校验结果）。
func (uc *InternalUsecase) VerifySignature(ctx context.Context, in SignatureInput) (*SignatureResult, error) {
	p, sealed, err := uc.signingProduct(ctx, in.ProductKey)
	if errorx.IsReason(err, ErrProductNotFound.Reason()) {
		uc.d.Metrics.SignatureVerified(SignatureResultInvalid)
		return &SignatureResult{}, nil
	}
	if err != nil {
		return nil, err
	}
	secret, err := uc.d.Secrets.Open(ctx, p.TenantID, p.ID, sealed)
	if err != nil {
		return nil, ErrUnavailable.WithCause(err)
	}
	if !hmac.Equal([]byte(RegisterSignature(secret, in)), []byte(in.Signature)) {
		uc.d.Metrics.SignatureVerified(SignatureResultInvalid)
		return &SignatureResult{}, nil
	}
	if !p.Access.DynamicRegistration.Enabled {
		uc.d.Metrics.SignatureVerified(SignatureResultDisabled)
		return nil, ErrDynamicRegistrationOff.WithMetadata("product_id", p.ID.String())
	}
	uc.d.Metrics.SignatureVerified(SignatureResultValid)
	return &SignatureResult{
		Valid: true, TenantID: p.TenantID, ProductID: p.ID, Revision: p.Revision,
		DynamicRegistration: p.Access.DynamicRegistration,
	}, nil
}

// signingProduct 经路由表定位产品，在快照中读取产品与 productSecret 的密文。
func (uc *InternalUsecase) signingProduct(ctx context.Context, productKey string) (*Product, SealedSecret, error) {
	r, err := uc.d.Routes.ResolveProductKey(ctx, productKey)
	if err != nil {
		return nil, SealedSecret{}, err
	}
	var (
		p      *Product
		sealed SealedSecret
	)
	err = uc.d.Tx.InSnapshot(ctx, r.TenantID, func(ctx context.Context) error {
		var err error
		if p, err = uc.getProduct(ctx, r.TenantID, r.ProductID, productKey); err != nil {
			return err
		}
		sealed, err = uc.d.Products.GetSecret(ctx, r.TenantID, r.ProductID)
		return err
	})
	if err != nil {
		return nil, SealedSecret{}, err
	}
	return p, sealed, nil
}

// RegisterSignature 返回动态注册的签名：HMAC-SHA256(productSecret, "register\n{pk}\n{dn}\n{et}\n{n}") 的小写十六进制
// （设备协议 §2.6，向量 TV-4）。待签名串由 product 按协议拼接，调用方只能提交结构化字段。
func RegisterSignature(secret string, in SignatureInput) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strings.Join([]string{registerSignPrefix, in.ProductKey, in.DeviceName, in.ET, in.Nonce}, "\n")))
	return hex.EncodeToString(mac.Sum(nil))
}
