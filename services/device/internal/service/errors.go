// Package service 是 device 的传输层：gRPC 服务实现（proto ↔ 领域模型、update_mask 白名单、DSL 与 AIP-160 过滤、分页令牌、
// 资源名解析）、InternalService、消费者与任务步骤（MQ-02），以及审计值与事件载荷的编码注册。只依赖 biz 的用例与领域类型，
// 不访问数据层（LAY-20、LAY-23）。
package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// englishMessages 是 device 领域错误的英文消息模板（ERR-42）；中文消息取自 biz 中哨兵的默认文案。
// 模板中的 {name} 引用同名 metadata（键名见 errors.proto 的注释与设计第 9.6 节）。
var englishMessages = map[string]string{
	biz.ErrRuleScopeGap.Reason():               "The device scope history is incomplete",
	biz.ErrOrgTreeChanged.Reason():             "The department tree has changed. Refresh the access grant.",
	biz.ErrSecurityWindowClosed.Reason():       "The security sampling window is closed",
	biz.ErrDeviceNotGateway.Reason():           "The specified device is not a gateway",
	biz.ErrDeviceNotSubDevice.Reason():         "Device {device} is not a sub-device",
	biz.ErrDeviceAlreadyAttached.Reason():      "Device {device} is attached to another gateway",
	biz.ErrDeviceNotFound.Reason():             "Device not found",
	biz.ErrDeviceDisabled.Reason():             "The device is disabled",
	biz.ErrDeviceNameDuplicated.Reason():       "A device named {device_name} already exists in the product",
	biz.ErrDeviceProductNotFound.Reason():      "Product not found",
	biz.ErrDeviceDepartmentInvalid.Reason():    "The department does not exist or is outside your data scope",
	biz.ErrDeviceNodeTypeUnsupported.Reason():  "Devices cannot be registered under products of node type {node_type}",
	biz.ErrDeviceDebugTopicNotAllowed.Reason(): "Topic {topic} cannot be used for online debugging",
	biz.ErrDeviceGroupNotFound.Reason():        "Device group not found",
	biz.ErrDeviceGroupNameDuplicated.Reason():  "A device group named {display_name} already exists",
	biz.ErrDeviceGroupTypeMismatch.Reason():    "The operation is not supported by {type} device groups",
	biz.ErrDeviceGroupGranted.Reason():         "Changing members of a granted device group requires full data scope",
	biz.ErrDeviceGroupInUse.Reason():           "Revoke the resource grants before deleting the device group",
	biz.ErrDeviceImportTaskNotFound.Reason():   "Device import task not found",
	biz.ErrDeviceExportTaskNotFound.Reason():   "Device export task not found",
	biz.ErrDeviceTaskFinished.Reason():         "The task has finished ({state}) and cannot be canceled",
	biz.ErrDeviceImportFileInvalid.Reason():    "Invalid import file ({rule})",
	biz.ErrDeviceExportLimitExceeded.Reason():  "The export exceeds the limit of {limit} devices; narrow the filter",
	biz.ErrDeviceTaskFileUnavailable.Reason():  "The result file {file} is unavailable ({rule})",

	biz.ErrDeviceAlreadyActivated.Reason():             "An activated device cannot register again",
	biz.ErrDeviceRegistrationNotAllowed.Reason():       "Device registration is not allowed",
	biz.ErrDeviceRegistrationSignatureInvalid.Reason(): "Invalid device registration signature",
	biz.ErrShadowVersionConflict.Reason():              "Shadow version conflict. Read the current version {version}.",
	biz.ErrShadowInvalid.Reason():                      "Invalid shadow document ({rule})",
	biz.ErrShadowTooLarge.Reason():                     "The shadow document or parameters exceed the size limit",
	biz.ErrShadowWriteExpired.Reason():                 "The deadline for the rule to write the shadow has passed",
	biz.ErrProductConfigNotFound.Reason():              "Product configuration missing or unpublished",
	biz.ErrProductConfigStateInvalid.Reason():          "Configuration state {state} does not allow this operation",
	biz.ErrFileNotFound.Reason():                       "Device file not found",
	biz.ErrFileUploadNotFound.Reason():                 "Upload session missing, aborted or expired",
	biz.ErrFileTooLarge.Reason():                       "The device file exceeds the size limit",
	biz.ErrFileQuotaExceeded.Reason():                  "The file quota {quota} has reached its limit of {limit}",
	biz.ErrFileContentMismatch.Reason():                "Uploaded object missing or size or digest mismatch",
	biz.ErrFileRangeInvalid.Reason():                   "The file offset or chunk size is out of range",
}

// RegisterMessages 把 device 领域错误的英文消息注册到 catalog，在服务装配时调用。
func RegisterMessages(catalog *errorx.Catalog) {
	catalog.Register(errorx.LangEnUS, englishMessages)
}

// allErrors 是 biz 中声明的全部 device 领域错误（errors_test.go 与 proto 枚举逐一对照）。
var allErrors = []*errorx.Error{
	biz.ErrDeviceNotGateway, biz.ErrDeviceNotSubDevice, biz.ErrDeviceAlreadyAttached,
	biz.ErrDeviceAlreadyActivated, biz.ErrDeviceRegistrationNotAllowed, biz.ErrDeviceRegistrationSignatureInvalid,
	biz.ErrRuleScopeGap, biz.ErrOrgTreeChanged, biz.ErrSecurityWindowClosed,
	biz.ErrDeviceNotFound, biz.ErrDeviceDisabled, biz.ErrDeviceNameDuplicated, biz.ErrDeviceProductNotFound,
	biz.ErrDeviceDepartmentInvalid, biz.ErrDeviceNodeTypeUnsupported, biz.ErrDeviceDebugTopicNotAllowed,
	biz.ErrDeviceGroupNotFound, biz.ErrDeviceGroupNameDuplicated, biz.ErrDeviceGroupTypeMismatch,
	biz.ErrDeviceGroupGranted, biz.ErrDeviceGroupInUse,
	biz.ErrDeviceImportTaskNotFound, biz.ErrDeviceExportTaskNotFound, biz.ErrDeviceTaskFinished,
	biz.ErrDeviceImportFileInvalid, biz.ErrDeviceExportLimitExceeded, biz.ErrDeviceTaskFileUnavailable,
	biz.ErrShadowVersionConflict, biz.ErrShadowInvalid, biz.ErrShadowTooLarge,
	biz.ErrShadowWriteExpired, biz.ErrProductConfigNotFound, biz.ErrProductConfigStateInvalid,
	biz.ErrFileNotFound, biz.ErrFileUploadNotFound, biz.ErrFileTooLarge,
	biz.ErrFileQuotaExceeded, biz.ErrFileContentMismatch, biz.ErrFileRangeInvalid,
}
