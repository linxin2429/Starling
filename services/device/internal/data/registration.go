package data

import (
	"context"
	"fmt"
	"net/netip"
	"time"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// RegistrationGuard 与其他 device 实例共用限速和 nonce，依赖失败时拒绝注册。
type RegistrationGuard struct {
	limiter           *ratelimit.Valkey
	nonces            *authn.ValkeyNonceStore
	perIP, perProduct ratelimit.Limit
}

// NewRegistrationGuard 使用 device 专属的两个键前缀，租户在验签后才能确定（SEC-55）。
func NewRegistrationGuard(client *cache.Client, perIP, perProduct ratelimit.Limit) (*RegistrationGuard, error) {
	nonces, err := authn.NewValkeyNonceStore(client.UniversalClient, "iot:nonce:device:reg:")
	if err != nil {
		return nil, fmt.Errorf("device: 初始化注册防重放存储: %w", err)
	}
	return &RegistrationGuard{
		limiter: ratelimit.NewValkey(client.UniversalClient, ratelimit.WithKeyPrefix("iot:rl:device:reg:")),
		nonces:  nonces, perIP: perIP, perProduct: perProduct,
	}, nil
}

// AllowAddress 对归并后的来源地址限速。
func (g *RegistrationGuard) AllowAddress(ctx context.Context, address netip.Addr) error {
	return g.allow(ctx, "ip:{"+address.String()+"}", g.perIP)
}

// AllowProduct 对产品限速。
func (g *RegistrationGuard) AllowProduct(ctx context.Context, productKey string) error {
	return g.allow(ctx, "pk:{"+productKey+"}", g.perProduct)
}

func (g *RegistrationGuard) allow(ctx context.Context, key string, limit ratelimit.Limit) error {
	result, err := ratelimit.Allow(ctx, g.limiter, key, limit)
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	return result.Err()
}

// Claim 按产品、设备名和随机串去重。只有中间的设备名可能包含冒号。
func (g *RegistrationGuard) Claim(ctx context.Context, productKey, deviceName, nonce string, ttl time.Duration,
) (bool, error) {
	return g.nonces.Claim(ctx, productKey+":"+deviceName+":"+nonce, ttl)
}

// RegistrationVerifier 复用 productclient 的服务身份与 1 秒时限。
type RegistrationVerifier struct {
	client signatureClient
}

type signatureClient interface {
	VerifyProductSignature(context.Context, *productv1.VerifyProductSignatureRequest) (
		*productv1.VerifyProductSignatureResponse, error)
}

// NewRegistrationVerifier 创建验签适配器。
func NewRegistrationVerifier(client signatureClient) *RegistrationVerifier {
	return &RegistrationVerifier{client: client}
}

// VerifyRegistration 将产品未启用与签名无效分别映射为 6600、6603。
func (v *RegistrationVerifier) VerifyRegistration(ctx context.Context, proof biz.RegistrationProof,
) (biz.RegistrationIdentity, error) {
	r, err := v.client.VerifyProductSignature(ctx, &productv1.VerifyProductSignatureRequest{
		ProductKey: proof.ProductKey, DeviceName: proof.DeviceName, Et: proof.ExpireTime,
		Nonce: proof.Nonce, Signature: proof.Signature,
	})
	if err != nil {
		const disabled = productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_DYNAMIC_REGISTRATION_DISABLED
		if errorx.ReasonOf(err) == disabled.Reason() {
			return biz.RegistrationIdentity{}, biz.ErrDeviceRegistrationNotAllowed
		}
		if errorx.CodeOf(err) == errorx.CodeInvalidArgument {
			return biz.RegistrationIdentity{}, biz.ErrDeviceRegistrationSignatureInvalid
		}
		return biz.RegistrationIdentity{}, fmt.Errorf("产品验签: %w", err)
	}
	if !r.GetValid() {
		return biz.RegistrationIdentity{}, biz.ErrDeviceRegistrationSignatureInvalid
	}
	tenantID, terr := uuid.Parse(r.GetTenantId())
	productID, perr := uuid.Parse(r.GetProductId())
	if terr != nil || perr != nil || tenantID == uuid.Nil || productID == uuid.Nil ||
		!r.GetDynamicRegistration().GetEnabled() {
		return biz.RegistrationIdentity{}, errorx.Internal(errorx.ReasonInternal, "产品验签响应缺少有效身份或注册配置")
	}
	return biz.RegistrationIdentity{TenantID: tenantID, ProductID: productID}, nil
}
