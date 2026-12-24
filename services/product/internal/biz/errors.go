// Package biz 是 product 的领域层：品类、产品与配置规则、物模型草稿与发布（经 protocol/tsl）、Topic 类（经 protocol/topic）、
// 配额与内部接口的领域模型与用例。只依赖本包定义的端口（由 internal/data 实现）与纯工具包（errorx、clock、idgen、principal、
// protocol），不依赖数据库、消息、加密、传输层与生成的 proto 代码（LAY-21、LAY-22，depguard 强制）。
package biz

import (
	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 领域错误（reason 与 api/proto/iot/product/v1/errors.proto 的 ProductErrorReason 一一对应，去掉 PRODUCT_ERROR_REASON_ 前缀；
// 一致性由 internal/service/errors_test.go 校验）。消息为中文默认文案，英文模板见 service.RegisterMessages。
// 需要 metadata 的错误由调用方 WithMetadata 补充（键名见 proto 注释）。
var (
	ErrCategoryNotFound       = errorx.NotFound("CATEGORY_NOT_FOUND", "品类不存在")
	ErrCategoryCodeDuplicated = errorx.AlreadyExists("CATEGORY_CODE_DUPLICATED", "品类编码已被占用")
	ErrCategoryHasChildren    = errorx.FailedPrecondition("CATEGORY_HAS_CHILDREN", "品类有子品类，不能删除")

	ErrProductNotFound           = errorx.NotFound("PRODUCT_NOT_FOUND", "产品不存在")
	ErrProductPublishedImmutable = errorx.FailedPrecondition("PRODUCT_PUBLISHED_IMMUTABLE", "产品已发布，不允许该操作")
	ErrProductNotPublishable     = errorx.FailedPrecondition("PRODUCT_NOT_PUBLISHABLE",
		"产品不满足发布条件：须先发布物模型，透传产品还须先发布解析脚本")
	ErrProductHasDevices          = errorx.FailedPrecondition("PRODUCT_HAS_DEVICES", "产品下仍有设备，不能删除")
	ErrProductConfigInvalid       = errorx.InvalidArgument("PRODUCT_CONFIG_INVALID", "产品配置不满足跨字段规则")
	ErrDynamicRegistrationOff     = errorx.FailedPrecondition("PRODUCT_DYNAMIC_REGISTRATION_DISABLED", "产品未开启动态注册")
	ErrThingModelInvalid          = errorx.InvalidArgument("PRODUCT_TSL_INVALID", "物模型结构不合法")
	ErrThingModelIncompatible     = errorx.FailedPrecondition("PRODUCT_TSL_INCOMPATIBLE", "物模型与已发布版本不兼容")
	ErrThingModelBudgetExceeded   = errorx.FailedPrecondition("PRODUCT_TSL_BUDGET_EXCEEDED", "物模型发布后的累积预算超限")
	ErrThingModelWarningsNotAcked = errorx.FailedPrecondition("PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED",
		"物模型存在收紧项，需确认后再发布")
	ErrThingModelUnchanged       = errorx.FailedPrecondition("PRODUCT_TSL_UNCHANGED", "物模型草稿与最新已发布版本相同")
	ErrThingModelNotPublished    = errorx.FailedPrecondition("PRODUCT_TSL_NOT_PUBLISHED", "产品尚未发布物模型")
	ErrThingModelVersionNotFound = errorx.NotFound("PRODUCT_TSL_VERSION_NOT_FOUND", "物模型版本不存在")

	// 解析脚本的错误（设计第 5.7、9.5 节），由 PS-2、PS-3 的用例返回。
	ErrProductScriptNotFound  = errorx.NotFound("PRODUCT_SCRIPT_NOT_FOUND", "解析脚本版本不存在或未发布")
	ErrProductScriptInvalid   = errorx.FailedPrecondition("PRODUCT_SCRIPT_INVALID", "解析脚本草稿不能运行或发布")
	ErrProductScriptUnchanged = errorx.FailedPrecondition("PRODUCT_SCRIPT_UNCHANGED", "解析脚本草稿与最新已发布版本相同")
	ErrProductScriptRequired  = errorx.FailedPrecondition("PRODUCT_SCRIPT_REQUIRED",
		"产品没有已发布的解析脚本，或最新版本缺少需要的入口函数")

	ErrTopicClassNotFound       = errorx.NotFound("TOPIC_CLASS_NOT_FOUND", "Topic 类不存在")
	ErrTopicClassPathDuplicated = errorx.AlreadyExists("TOPIC_CLASS_PATH_DUPLICATED", "产品内已有相同路径的 Topic 类")
	ErrTopicClassInvalid        = errorx.InvalidArgument("TOPIC_CLASS_INVALID", "Topic 类不合法")
)

// 公共原因（errorx 预定义的 reason，不在 ProductErrorReason 中重复）。
var (
	// ErrConflict 表示 etag 不匹配（ABORTED / CONFLICT）。
	ErrConflict = errorx.Aborted(errorx.ReasonConflict, "资源已被修改，请刷新后重试")
	// ErrQuotaExceeded 表示配额耗尽（RESOURCE_EXHAUSTED / QUOTA_EXCEEDED），调用方以 QuotaExceeded 补充 metadata quota。
	ErrQuotaExceeded = errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "配额已用尽")
	// ErrPlatformOnly 表示平台级接口被非平台租户调用（PERMISSION_DENIED）。
	ErrPlatformOnly = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "只有平台租户可以执行该操作")
	// ErrUnavailable 表示依赖暂不可用（KMS、device 等），调用方可重试。
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "服务暂不可用，请稍后重试")
)

// 配额名（QUOTA_EXCEEDED 的 metadata quota，与 iot_product_quota_rejections_total 的 quota 标签相同，设计第 9.5、15 节）。
const (
	QuotaScriptVersionsPerProduct     = "script_versions_per_product"
	QuotaProductsPerTenant            = "products_per_tenant"
	QuotaTSLBytesPerTenant            = "tsl_bytes_per_tenant"
	QuotaTopicClassesPerProduct       = "topic_classes_per_product"
	QuotaThingModelVersionsPerProduct = "thing_model_versions_per_product"
)

// QuotaExceeded 返回 quota 配额耗尽的错误（metadata quota）。
func QuotaExceeded(quota string) *errorx.Error {
	return ErrQuotaExceeded.WithMetadata("quota", quota)
}

// InvalidField 返回字段校验失败的 INVALID_ARGUMENT 错误（errorx.InvalidField，metadata field.<路径>）。
func InvalidField(field, message string) *errorx.Error { return errorx.InvalidField(field, message) }

// CorruptedProduct 只标记能归因到单个产品的数据错误。下游据此隔离产品，避免触发全局熔断。
func CorruptedProduct(id uuid.UUID, message string) *errorx.Error {
	return errorx.Internal(errorx.ReasonInternal, message).
		WithMetadata("cause", "data_corrupted", "product_id", id.String())
}
