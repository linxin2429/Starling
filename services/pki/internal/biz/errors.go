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
)

// 共享错误不带请求体、密钥或证书材料。
var (
	ErrDenied      = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权执行此证书操作")
	ErrConflict    = errorx.Aborted(errorx.ReasonConflict, "请求正在处理、已交付一次性私钥或证书版本已变更")
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "证书服务依赖暂不可用")
)
