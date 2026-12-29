package alink

// Code 是面向设备的错误码（设备协议 §4.4），与平台 API 的 reason 是两套体系。
type Code int32

// 通用码。
const (
	// CodeOK 成功。
	CodeOK Code = 200
	// CodeBadRequest 报文格式错误。
	CodeBadRequest Code = 400
	// CodeUnauthenticated 未认证。
	CodeUnauthenticated Code = 401
	// CodeForbidden 无权限。
	CodeForbidden Code = 403
	// CodeNotFound 资源不存在。
	CodeNotFound Code = 404
	// CodeConflict 冲突。
	CodeConflict Code = 409
	// CodePreconditionFailed 前置条件不满足。
	CodePreconditionFailed Code = 412
	// CodeTooLarge 报文过大。
	CodeTooLarge Code = 413
	// CodeTooManyRequests 请求过于频繁。
	CodeTooManyRequests Code = 429
	// CodeInvalidParams 参数错误（物模型以外的参数校验）。
	CodeInvalidParams Code = 460
	// CodeInternal 平台内部错误。
	CodeInternal Code = 500
	// CodeUnsupported 不支持。
	CodeUnsupported Code = 501
	// CodeUnavailable 服务不可用。
	CodeUnavailable Code = 503
	// CodeTimeout 超时。
	CodeTimeout Code = 504
)

// 领域码。
const (
	// CodeTSLNotPublished 产品物模型未发布。
	CodeTSLNotPublished Code = 6100
	// CodePropertyNotFound 属性标识符不存在。
	CodePropertyNotFound Code = 6101
	// CodePropertyType 属性值类型错误。
	CodePropertyType Code = 6102
	// CodePropertyRange 属性值超出范围。
	CodePropertyRange Code = 6103
	// CodePropertyReadOnly 属性只读。
	CodePropertyReadOnly Code = 6104
	// CodeEventNotFound 事件标识符不存在。
	CodeEventNotFound Code = 6105
	// CodeEventParams 事件参数校验失败。
	CodeEventParams Code = 6106
	// CodeServiceNotFound 服务标识符不存在。
	CodeServiceNotFound Code = 6107
	// CodeServiceParams 服务参数校验失败。
	CodeServiceParams Code = 6108
	// CodeInvalidTimestamp 时间戳不合法。
	CodeInvalidTimestamp Code = 6109
	// CodeSubDeviceNotFound 子设备不存在。
	CodeSubDeviceNotFound Code = 6200
	// CodeSubDeviceSignature 子设备签名校验失败。
	CodeSubDeviceSignature Code = 6201
	// CodeTopoNotFound 子设备与网关不存在拓扑关系。
	CodeTopoNotFound Code = 6202
	// CodeSubDeviceOffline 子设备未登录。
	CodeSubDeviceOffline Code = 6203
	// CodeSubDeviceDisabled 子设备已禁用。
	CodeSubDeviceDisabled Code = 6204
	// CodeSubDeviceQuota 网关子设备数量超限。
	CodeSubDeviceQuota Code = 6205
	// CodeSubDeviceNotAllowed 子设备产品不允许挂载到该网关。
	CodeSubDeviceNotAllowed Code = 6206
	// CodeShadowConflict 影子版本冲突。
	CodeShadowConflict Code = 6300
	// CodeShadowInvalid 影子文档格式错误。
	CodeShadowInvalid Code = 6301
	// CodeShadowTooLarge 影子文档超过大小限制。
	CodeShadowTooLarge Code = 6302
	// CodeFirmwareNotFound 升级包或升级任务不存在。
	CodeFirmwareNotFound Code = 6400
	// CodeDownloadRange 分片下载参数错误。
	CodeDownloadRange Code = 6401
	// CodeJobConflict Job 执行状态冲突。
	CodeJobConflict Code = 6402
	// CodeFileTooLarge 文件超过大小限制。
	CodeFileTooLarge Code = 6500
	// CodeUploadNotFound 上传会话不存在或已过期。
	CodeUploadNotFound Code = 6501
	// CodeRegisterNotAllowed 设备不在白名单或产品未开启动态注册。
	CodeRegisterNotAllowed Code = 6600
	// CodeRegisterActivated 设备已激活，不能重复注册。
	CodeRegisterActivated Code = 6601
	// CodeRegisterRateLimited 动态注册请求过于频繁。
	CodeRegisterRateLimited Code = 6602
	// CodeRegisterSignature 动态注册签名错误、et 越界或 nonce 重复。
	CodeRegisterSignature Code = 6603
	// CodeConfigNotFound 远程配置不存在。
	CodeConfigNotFound Code = 6700
	// CodeScriptNotFound 产品未配置解析脚本。
	CodeScriptNotFound Code = 6800
	// CodeScriptFailed 解析脚本执行失败。
	CodeScriptFailed Code = 6801
	// CodeScriptTimeout 解析脚本执行超时。
	CodeScriptTimeout Code = 6802
	// CodeQuotaExceeded 租户日消息配额或动态注册的设备数配额已用尽。
	CodeQuotaExceeded Code = 6900
	// CodeDeviceDisabled 设备已禁用。
	CodeDeviceDisabled Code = 6901
	// CodeCertificateInvalid 证书请求不合法。
	CodeCertificateInvalid Code = 6902
)

// 设备自定义错误码的区间（§4.4），只出现在设备对下行请求的应答中。
const (
	// MinDeviceCode 是设备自定义错误码的最小值。
	MinDeviceCode Code = 10000
	// MaxDeviceCode 是设备自定义错误码的最大值。
	MaxDeviceCode Code = 19999
)

// reasonCodes 是 errorx reason 的专用映射（§4.5）。
var reasonCodes = map[string]Code{
	"INVALID_ARGUMENT":                      CodeInvalidParams,
	"UNAUTHENTICATED":                       CodeUnauthenticated,
	"PERMISSION_DENIED":                     CodeForbidden,
	"TENANT_MISMATCH":                       CodeForbidden,
	"NOT_FOUND":                             CodeNotFound,
	"DEVICE_NOT_FOUND":                      CodeNotFound,
	"ALREADY_EXISTS":                        CodeConflict,
	"CONFLICT":                              CodeConflict,
	"PRECONDITION_FAILED":                   CodePreconditionFailed,
	"RATE_LIMITED":                          CodeTooManyRequests,
	"QUOTA_EXCEEDED":                        CodeQuotaExceeded,
	"DEVICE_DISABLED":                       CodeDeviceDisabled,
	"PRODUCT_TSL_NOT_PUBLISHED":             CodeTSLNotPublished,
	"PRODUCT_DYNAMIC_REGISTRATION_DISABLED": CodeRegisterNotAllowed,
	"DEVICE_REGISTRATION_NOT_ALLOWED":       CodeRegisterNotAllowed,
	"DEVICE_ALREADY_ACTIVATED":              CodeRegisterActivated,
	"DEVICE_REGISTRATION_SIGNATURE_INVALID": CodeRegisterSignature,
	"DEVICE_SHADOW_VERSION_CONFLICT":        CodeShadowConflict,
	"DEVICE_SHADOW_INVALID":                 CodeShadowInvalid,
	"DEVICE_SHADOW_TOO_LARGE":               CodeShadowTooLarge,
	"DEVICE_FILE_RANGE_INVALID":             CodeDownloadRange,
	"DEVICE_FILE_TOO_LARGE":                 CodeFileTooLarge,
	"DEVICE_FILE_UPLOAD_NOT_FOUND":          CodeUploadNotFound,
	"DEVICE_FILE_QUOTA_EXCEEDED":            CodePreconditionFailed,
	"DEVICE_PRODUCT_CONFIG_NOT_FOUND":       CodeConfigNotFound,
	"PKI_CSR_INVALID":                       CodeCertificateInvalid,
	"SCRIPT_NOT_FOUND":                      CodeScriptNotFound,
	"SCRIPT_COMPILE_FAILED":                 CodeScriptFailed,
	"SCRIPT_CIRCUIT_OPEN":                   CodeScriptFailed,
	"SCRIPT_TENANT_BUSY":                    CodeScriptFailed,
	"UNIMPLEMENTED":                         CodeUnsupported,
	"INTERNAL":                              CodeInternal,
	"UNAVAILABLE":                           CodeUnavailable,
	"TIMEOUT":                               CodeTimeout,
}

// CodeForReason 把 errorx 的 reason 转换为设备错误码（§4.5）：先查专用映射，查不到时按 gRPC 状态码兜底。
// grpcCode 是 gRPC 状态码的数值；本模块不依赖 gRPC。
func CodeForReason(reason string, grpcCode uint32) Code {
	if c, ok := reasonCodes[reason]; ok {
		return c
	}
	switch grpcCode {
	case 3, 11: // INVALID_ARGUMENT、OUT_OF_RANGE
		return CodeInvalidParams
	case 16: // UNAUTHENTICATED
		return CodeUnauthenticated
	case 7: // PERMISSION_DENIED
		return CodeForbidden
	case 5: // NOT_FOUND
		return CodeNotFound
	case 6, 10: // ALREADY_EXISTS、ABORTED
		return CodeConflict
	case 9: // FAILED_PRECONDITION
		return CodePreconditionFailed
	case 8: // RESOURCE_EXHAUSTED
		return CodeTooManyRequests
	case 12: // UNIMPLEMENTED
		return CodeUnsupported
	case 14: // UNAVAILABLE
		return CodeUnavailable
	case 4, 1: // DEADLINE_EXCEEDED、CANCELED
		return CodeTimeout
	default:
		return CodeInternal
	}
}
