package biz

import (
	"context"
	"net/netip"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

// RegistrationProof 是通过协议格式检查的注册签名，ExpireTime 保留设备提交的十进制原文。
type RegistrationProof struct {
	ProductKey, DeviceName       string
	ExpireTime, Nonce, Signature string
}

// RegistrationIdentity 只取自 product 的验签结果。
type RegistrationIdentity struct {
	TenantID, ProductID uuid.UUID
}

// RegistrationGuard 是所有注册通道与服务实例共用的限速与防重放存储。
type RegistrationGuard interface {
	AllowAddress(ctx context.Context, address netip.Addr) error
	AllowProduct(ctx context.Context, productKey string) error
	Claim(ctx context.Context, productKey, deviceName, nonce string, ttl time.Duration) (bool, error)
}

// RegistrationVerifier 校验原始签名，不允许缓存验签结果。
type RegistrationVerifier interface {
	VerifyRegistration(ctx context.Context, proof RegistrationProof) (RegistrationIdentity, error)
}

// RegistrationUsecase 在限速和时间窗口内占用 nonce，再交由 product 验签（ADR-0058）。
type RegistrationUsecase struct {
	clock    clock.Clock
	guard    RegistrationGuard
	verifier RegistrationVerifier
}

// NewRegistrationUsecase 创建注册校验用例。
func NewRegistrationUsecase(c clock.Clock, guard RegistrationGuard, verifier RegistrationVerifier,
) *RegistrationUsecase {
	return &RegistrationUsecase{clock: c, guard: guard, verifier: verifier}
}

// Authorize 在租户未知时拒绝不合法请求。验签失败也保留占位，超时不得重试同一 nonce。
func (u *RegistrationUsecase) Authorize(ctx context.Context, source string, proof RegistrationProof,
) (RegistrationIdentity, error) {
	address, err := netip.ParseAddr(source)
	if err != nil || address.Zone() != "" {
		return RegistrationIdentity{}, InvalidField("source_ip", "须为 IP 地址")
	}
	expiry, err := strconv.ParseInt(proof.ExpireTime, 10, 64)
	if err != nil {
		return RegistrationIdentity{}, InvalidField("expire_time", "须为十进制 Unix 秒")
	}
	address = address.Unmap()
	if address.Is6() {
		address = netip.PrefixFrom(address, 64).Masked().Addr()
	}
	if err := u.guard.AllowAddress(ctx, address); err != nil {
		return RegistrationIdentity{}, err
	}
	if err := u.guard.AllowProduct(ctx, proof.ProductKey); err != nil {
		return RegistrationIdentity{}, err
	}
	now := u.clock.Now().Unix()
	if expiry <= now-300 || expiry > now+600 {
		return RegistrationIdentity{}, ErrDeviceRegistrationSignatureInvalid
	}
	claimed, err := u.guard.Claim(ctx, proof.ProductKey, proof.DeviceName, proof.Nonce, 15*time.Minute)
	if err != nil {
		return RegistrationIdentity{}, ErrUnavailable.WithCause(err)
	}
	if !claimed {
		return RegistrationIdentity{}, ErrDeviceRegistrationSignatureInvalid
	}
	return u.verifier.VerifyRegistration(ctx, proof)
}
