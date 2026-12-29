package biz

import "github.com/linxin2429/Starling/pkg/errorx"

// 领域错误与 iot.pki.v1.PkiErrorReason 对应。
var (
	ErrNotFound       = errorx.NotFound("PKI_CERTIFICATE_NOT_FOUND", "证书不存在")
	ErrDeviceNotFound = errorx.NotFound("PKI_DEVICE_NOT_FOUND", "设备不存在")
	ErrDisabled       = errorx.FailedPrecondition("PKI_DEVICE_DISABLED", "设备已禁用")
	ErrCSR            = errorx.InvalidArgument("PKI_CSR_INVALID", "证书签名请求无效")
	ErrValidity       = errorx.InvalidArgument("PKI_VALIDITY_INVALID", "证书有效期不符合签发策略")
	ErrIssuer         = errorx.NotFound("PKI_ISSUER_NOT_FOUND", "签发者不存在")

	// ErrTenantCANotFound 表示租户 CA 不存在、已删除或对当前主体不可见。
	ErrTenantCANotFound = errorx.NotFound("PKI_TENANT_CA_NOT_FOUND", "租户 CA 不存在")
	// ErrTenantCAStateInvalid 表示租户 CA 当前状态不允许此操作。
	ErrTenantCAStateInvalid = errorx.FailedPrecondition("PKI_TENANT_CA_STATE_INVALID", "租户 CA 当前状态不允许此操作")
	// ErrTenantCAInvalid 表示 CA 证书不满足格式、用途、算法或有效期要求，metadata.rule 给出规则名。
	ErrTenantCAInvalid = errorx.InvalidArgument("PKI_TENANT_CA_INVALID", "租户 CA 证书无效")
	// ErrTenantCADuplicated 表示本租户已登记相同 CA 证书。
	ErrTenantCADuplicated = errorx.AlreadyExists("PKI_TENANT_CA_DUPLICATED", "本租户已登记该 CA")
	// ErrVerificationFailed 表示验证证书的主体名、签名或有效期不符合要求。
	ErrVerificationFailed = errorx.FailedPrecondition("PKI_VERIFICATION_FAILED", "租户 CA 持有证明无效")
	// ErrVerificationExpired 表示验证码已过期，须删除未验证的 CA 后重新登记。
	ErrVerificationExpired = errorx.FailedPrecondition("PKI_VERIFICATION_EXPIRED", "租户 CA 验证码已失效")
	// ErrCRLInvalid 表示吊销列表的格式、签名、编号或时间不符合要求，metadata.rule 给出规则名。
	ErrCRLInvalid = errorx.InvalidArgument("PKI_CRL_INVALID", "证书吊销列表无效")
	// ErrProductNotAllowed 表示产品不属于当前租户，或不满足 CA 的产品范围要求。
	ErrProductNotAllowed = errorx.FailedPrecondition("PKI_PRODUCT_NOT_ALLOWED", "租户 CA 不允许该产品接入")
	// ErrCertificateRevoked 表示内部校验发现指纹或序列号已吊销，不得再次绑定。
	ErrCertificateRevoked = errorx.FailedPrecondition("PKI_CERTIFICATE_REVOKED", "证书已吊销")
	// ErrCertificateBound 表示内部绑定发现指纹或同一签发者下的序列号冲突，不得改绑。
	ErrCertificateBound = errorx.FailedPrecondition("PKI_CERTIFICATE_BOUND", "证书或序列号已有其他绑定")
)

// 共享错误不带请求体、密钥或证书材料。
var (
	ErrDenied      = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权执行此证书操作")
	ErrConflict    = errorx.Aborted(errorx.ReasonConflict, "请求正在处理、已交付一次性私钥或证书版本已变更")
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "证书服务依赖暂不可用")
)
