// Package biz 是 device 的领域层：设备注册与凭证、状态合成、数据范围判定、检索字段白名单、分组、导入导出的步骤、
// 配额与内部接口的领域模型与用例。只依赖本包定义的端口（由 internal/data 实现）与纯工具包（errorx、clock、idgen、principal、
// authz、listing、protocol），不依赖数据库、消息、加密、传输层与生成的 proto 代码（LAY-21、LAY-22，depguard 强制）。
package biz

import (
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 领域错误（reason 与 api/proto/iot/device/v1/errors.proto 的 DeviceErrorReason 一一对应，去掉 DEVICE_ERROR_REASON_ 前缀；
// 一致性由 internal/service/errors_test.go 校验）。消息为中文默认文案，英文模板见 service.RegisterMessages。
// 需要 metadata 的错误由调用方 WithMetadata 补充（键名见 proto 注释与设计第 9.6 节）。
var (
	ErrDeviceNotFound            = errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")
	ErrDeviceDisabled            = errorx.FailedPrecondition("DEVICE_DISABLED", "设备已禁用")
	ErrDeviceNameDuplicated      = errorx.AlreadyExists("DEVICE_NAME_DUPLICATED", "产品内已有同名设备")
	ErrDeviceProductNotFound     = errorx.NotFound("DEVICE_PRODUCT_NOT_FOUND", "产品不存在")
	ErrDeviceDepartmentInvalid   = errorx.InvalidArgument("DEVICE_DEPARTMENT_INVALID", "部门不存在或不在数据范围内")
	ErrDeviceNodeTypeUnsupported = errorx.FailedPrecondition("DEVICE_NODE_TYPE_UNSUPPORTED", "产品的节点类型不支持登记设备")
	// ErrDeviceDebugTopicNotAllowed 由在线调试注入返回（设计第 6.13 节，实现随 DR-3）。
	ErrDeviceDebugTopicNotAllowed = errorx.FailedPrecondition("DEVICE_DEBUG_TOPIC_NOT_ALLOWED", "该 Topic 不能用于在线调试")

	ErrDeviceGroupNotFound       = errorx.NotFound("DEVICE_GROUP_NOT_FOUND", "设备分组不存在")
	ErrDeviceGroupNameDuplicated = errorx.AlreadyExists("DEVICE_GROUP_NAME_DUPLICATED", "租户内已有同名分组")
	ErrDeviceGroupTypeMismatch   = errorx.FailedPrecondition("DEVICE_GROUP_TYPE_MISMATCH", "分组类型不支持该操作")
	// ErrDeviceGroupGranted 表示调用方无权修改已授权分组的成员。
	ErrDeviceGroupGranted = errorx.PermissionDenied("DEVICE_GROUP_GRANTED", "修改已授权分组的成员需要全部数据范围")
	// ErrDeviceGroupInUse 表示仍有资源授权引用待删除的分组。
	ErrDeviceGroupInUse = errorx.FailedPrecondition("DEVICE_GROUP_IN_USE", "删除设备分组前请先撤销相关资源授权")

	ErrDeviceImportTaskNotFound  = errorx.NotFound("DEVICE_IMPORT_TASK_NOT_FOUND", "导入任务不存在")
	ErrDeviceExportTaskNotFound  = errorx.NotFound("DEVICE_EXPORT_TASK_NOT_FOUND", "导出任务不存在")
	ErrDeviceTaskFinished        = errorx.FailedPrecondition("DEVICE_TASK_FINISHED", "任务已结束，不能取消")
	ErrDeviceImportFileInvalid   = errorx.InvalidArgument("DEVICE_IMPORT_FILE_INVALID", "导入文件不合法")
	ErrDeviceExportLimitExceeded = errorx.FailedPrecondition("DEVICE_EXPORT_LIMIT_EXCEEDED", "导出的设备数超过上限")
	ErrDeviceTaskFileUnavailable = errorx.FailedPrecondition("DEVICE_TASK_FILE_UNAVAILABLE", "任务的结果文件不可下载")
	// ErrDeviceNotGateway 表示指定的设备不属于网关产品。
	ErrDeviceNotGateway = errorx.FailedPrecondition("DEVICE_NOT_GATEWAY", "指定的设备不是网关")
	// ErrDeviceNotSubDevice 表示要操作的成员不属于子设备产品。
	ErrDeviceNotSubDevice = errorx.FailedPrecondition("DEVICE_NOT_SUB_DEVICE", "指定的设备不是子设备")
	// ErrDeviceAlreadyAttached 表示子设备已归属其他网关，平台操作须先解除。
	ErrDeviceAlreadyAttached = errorx.FailedPrecondition("DEVICE_ALREADY_ATTACHED", "子设备已挂载到其他网关")
	// ErrRuleScopeGap 表示增量水位回退、超过保留期或变更分量不连续。
	ErrRuleScopeGap = errorx.FailedPrecondition("DEVICE_RULE_SCOPE_GAP", "设备目录版本或变更不连续")
	// ErrOrgTreeChanged 表示当前部门树不再匹配授权快照。
	ErrOrgTreeChanged = errorx.FailedPrecondition("DEVICE_ORG_TREE_CHANGED", "部门树版本已变化，请重新获取授权")
	// ErrSecurityWindowClosed 表示汇总窗口已封口。
	ErrSecurityWindowClosed = errorx.FailedPrecondition("DEVICE_SECURITY_WINDOW_CLOSED", "安全采样窗口已封口")

	// ErrDeviceAlreadyActivated 表示设备已有激活时间或当前在线，不能再次动态注册。设备码 6601。
	ErrDeviceAlreadyActivated = errorx.FailedPrecondition("DEVICE_ALREADY_ACTIVATED", "设备已激活，不能再次注册")
	// ErrDeviceRegistrationNotAllowed 表示注册方式未开启、产品不可用或设备不满足预注册要求。设备码 6600。
	ErrDeviceRegistrationNotAllowed = errorx.FailedPrecondition("DEVICE_REGISTRATION_NOT_ALLOWED", "不允许注册该设备")
	// ErrDeviceRegistrationSignatureInvalid 表示签名无效、已过期或随机串重复，不区分具体原因。设备码 6603。
	ErrDeviceRegistrationSignatureInvalid = errorx.Unauthenticated("DEVICE_REGISTRATION_SIGNATURE_INVALID", "设备注册签名无效")

	// ErrShadowVersionConflict 表示影子版本冲突，请重新获取影子。
	ErrShadowVersionConflict = errorx.Aborted("DEVICE_SHADOW_VERSION_CONFLICT", "影子版本冲突，请重新获取影子")
	// ErrShadowInvalid 表示影子文档格式错误。
	ErrShadowInvalid = errorx.InvalidArgument("DEVICE_SHADOW_INVALID", "影子文档格式错误")
	// ErrShadowTooLarge 表示影子文档或参数超过大小上限。
	ErrShadowTooLarge = errorx.FailedPrecondition("DEVICE_SHADOW_TOO_LARGE", "影子文档或参数超过大小上限")
	// ErrShadowWriteExpired 表示规则写入影子的期限已过。
	ErrShadowWriteExpired = errorx.FailedPrecondition("DEVICE_SHADOW_WRITE_EXPIRED", "规则写入影子的期限已过")
	// ErrProductConfigNotFound 表示产品配置不存在或尚未发布。
	ErrProductConfigNotFound = errorx.NotFound("DEVICE_PRODUCT_CONFIG_NOT_FOUND", "产品配置不存在或尚未发布")
	// ErrProductConfigStateInvalid 表示当前发布状态不允许此操作。
	ErrProductConfigStateInvalid = errorx.FailedPrecondition("DEVICE_PRODUCT_CONFIG_STATE_INVALID", "当前发布状态不允许此操作")
	// ErrFileNotFound 表示设备文件不存在。
	ErrFileNotFound = errorx.NotFound("DEVICE_FILE_NOT_FOUND", "设备文件不存在")
	// ErrFileUploadNotFound 表示上传会话不存在、已放弃或过期。
	ErrFileUploadNotFound = errorx.NotFound("DEVICE_FILE_UPLOAD_NOT_FOUND", "上传会话不存在、已放弃或过期")
	// ErrFileTooLarge 表示设备文件超过大小上限。
	ErrFileTooLarge = errorx.InvalidArgument("DEVICE_FILE_TOO_LARGE", "设备文件超过大小上限")
	// ErrFileQuotaExceeded 表示租户或设备的文件配额已用尽。
	ErrFileQuotaExceeded = errorx.FailedPrecondition("DEVICE_FILE_QUOTA_EXCEEDED", "租户或设备的文件配额已用尽")
	// ErrFileContentMismatch 表示上传对象不存在或文件内容不符。
	ErrFileContentMismatch = errorx.InvalidArgument("DEVICE_FILE_CONTENT_MISMATCH", "上传对象不存在或文件内容不符")
	// ErrFileRangeInvalid 表示文件偏移或分片大小越界。
	ErrFileRangeInvalid = errorx.OutOfRange("DEVICE_FILE_RANGE_INVALID", "文件偏移或分片大小越界")
)

// 公共原因（errorx 预定义的 reason，不在 DeviceErrorReason 中重复，设计第 9.6 节）。
var (
	// ErrConflict 表示 etag 不匹配（ABORTED / CONFLICT）。
	ErrConflict = errorx.Aborted(errorx.ReasonConflict, "资源已被修改，请刷新后重试")
	// ErrQuotaExceeded 表示配额耗尽（RESOURCE_EXHAUSTED / QUOTA_EXCEEDED），调用方以 QuotaExceeded 补充 metadata quota。
	ErrQuotaExceeded = errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "配额已用尽")
	// ErrRateLimited 表示按租户的限流或范围查询并发超出（RESOURCE_EXHAUSTED / RATE_LIMITED），以 RateLimited 补充
	// metadata retry_after_ms；在事务之前判定，没有副作用。
	ErrRateLimited = errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过于频繁，请稍后重试")
	// ErrTimeout 表示查询超过语句超时（DEADLINE_EXCEEDED / TIMEOUT），应缩小条件后重试。
	ErrTimeout = errorx.DeadlineExceeded(errorx.ReasonTimeout, "查询超时，请缩小查询条件")
	// ErrPermissionDenied 表示鉴权之外的业务权限判定失败（PERMISSION_DENIED）：代租户主体查看密钥、非全部数据范围的
	// 调用方修改动态分组条件或删除分组等。
	ErrPermissionDenied = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "没有执行该操作的权限")
	// ErrUnavailable 表示依赖暂不可用（KMS、product、iam、对象存储），调用方可重试。
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "服务暂不可用，请稍后重试")
)

// 配额名（QUOTA_EXCEEDED 的 metadata quota，与 iot_device_quota_rejections_total 的 quota 标签相同，设计第 9.6、15 节）。
const (
	QuotaDevicesPerTenant             = "devices_per_tenant"
	QuotaDeviceGroupsPerTenant        = "device_groups_per_tenant"
	QuotaDevicesPerStaticGroup        = "devices_per_static_group"
	QuotaActiveTasksPerTenant         = "active_tasks_per_tenant"
	QuotaImportUploadsPerTenantPerDay = "import_uploads_per_tenant_per_day"
	QuotaExportTasksPerTenantPerDay   = "export_tasks_per_tenant_per_day"
)

// Quotas 是全部配额名（指标预置与校验用）。
var Quotas = []string{
	QuotaDevicesPerTenant, QuotaDeviceGroupsPerTenant, QuotaDevicesPerStaticGroup, QuotaActiveTasksPerTenant,
	QuotaImportUploadsPerTenantPerDay, QuotaExportTasksPerTenantPerDay,
}

// QuotaExceeded 返回 quota 配额耗尽的错误（metadata quota）。
func QuotaExceeded(quota string) *errorx.Error {
	return ErrQuotaExceeded.WithMetadata("quota", quota)
}

// RateLimited 返回限流错误，metadata retry_after_ms 为建议的重试等待时长（向上取整到毫秒，至少 1）。
func RateLimited(retryAfter time.Duration) *errorx.Error {
	ms := max((retryAfter+time.Millisecond-1)/time.Millisecond, 1)
	return ErrRateLimited.WithMetadata("retry_after_ms", strconv.FormatInt(int64(ms), 10))
}

// InvalidField 返回字段校验失败的 INVALID_ARGUMENT 错误（errorx.InvalidField，metadata field.<路径>）。
func InvalidField(field, message string) *errorx.Error { return errorx.InvalidField(field, message) }
