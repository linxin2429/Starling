// Package biz 定义升级包、模块与升级判定的领域错误。
package biz

import "github.com/linxin2429/Starling/pkg/errorx"

// 领域错误与 iot.ota.v1.OtaErrorReason 对应。跨租户或无权查看的资源统一按不存在处理。
var (
	// ErrPackageNotFound 表示升级包不可见。
	ErrPackageNotFound = errorx.NotFound("OTA_PACKAGE_NOT_FOUND", "升级包不存在")
	// ErrProductNotFound 表示产品不可见。
	ErrProductNotFound = errorx.NotFound("OTA_PRODUCT_NOT_FOUND", "产品不存在")
	// ErrDeviceNotFound 表示设备不可见。
	ErrDeviceNotFound = errorx.NotFound("OTA_DEVICE_NOT_FOUND", "设备不存在")
	// ErrPackageDuplicated 表示产品、模块、版本和源版本与现有升级包重复。
	ErrPackageDuplicated = errorx.AlreadyExists("OTA_PACKAGE_DUPLICATED", "相同标识的升级包已存在")
	// ErrPackageStateInvalid 由调用方在 state 元数据中注明当前状态。
	ErrPackageStateInvalid = errorx.FailedPrecondition("OTA_PACKAGE_STATE_INVALID", "升级包当前状态不允许此操作")
	// ErrPackageUploadInvalid 由调用方在 rule 元数据中注明对象缺失、大小或摘要不符。
	ErrPackageUploadInvalid = errorx.FailedPrecondition("OTA_PACKAGE_UPLOAD_INVALID", "上传文件不存在或与声明不符")
	// ErrPackageInUse 由调用方在 job 元数据中注明引用升级包的任务。
	ErrPackageInUse = errorx.FailedPrecondition("OTA_PACKAGE_IN_USE", "仍有未结束的任务使用该升级包")
	// ErrPackageLimitExceeded 表示租户已用尽升级包数量限额，字节配额另用 QUOTA_EXCEEDED。
	ErrPackageLimitExceeded = errorx.ResourceExhausted("OTA_PACKAGE_LIMIT_EXCEEDED", "升级包数量已达上限")
	// ErrSigningKeyUnavailable 表示缺少所需签名密钥。
	ErrSigningKeyUnavailable = errorx.FailedPrecondition("OTA_SIGNING_KEY_UNAVAILABLE", "升级包签名密钥不可用")
	// ErrDownloadProtocolUnsupported 表示选择的下载协议与升级包不匹配。
	ErrDownloadProtocolUnsupported = errorx.FailedPrecondition(
		"OTA_DOWNLOAD_PROTOCOL_UNSUPPORTED", "超过 16 MiB 的升级包不支持 MQTT 下载")
	// ErrJobEnded 表示不能为已结束的任务准备升级。
	ErrJobEnded = errorx.FailedPrecondition("OTA_JOB_ENDED", "升级任务已结束")
)
