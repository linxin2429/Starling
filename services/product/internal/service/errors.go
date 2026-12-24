// Package service 是 product 的传输层：gRPC 服务实现（proto ↔ 领域模型、update_mask 白名单、AIP-160 过滤、分页令牌、
// proto ↔ tsl.Model 转换）、InternalService，以及审计值与事件载荷的编码注册表。只依赖 biz 的用例与领域类型，
// 不访问数据层（LAY-20、LAY-23）。
package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// englishMessages 是 product 领域错误的英文消息模板（ERR-42）；中文消息取自 biz 中哨兵的默认文案。
// 模板中的 {name} 引用同名 metadata（键名见 errors.proto 的注释）。
var englishMessages = map[string]string{
	biz.ErrCategoryNotFound.Reason():           "Category not found",
	biz.ErrCategoryCodeDuplicated.Reason():     "Category code {code} is already in use",
	biz.ErrCategoryHasChildren.Reason():        "The category has sub-categories and cannot be deleted",
	biz.ErrProductNotFound.Reason():            "Product not found",
	biz.ErrProductPublishedImmutable.Reason():  "The product is published; {field} cannot be changed",
	biz.ErrProductNotPublishable.Reason():      "The product cannot be published ({rule})",
	biz.ErrProductHasDevices.Reason():          "The product still has devices and cannot be deleted",
	biz.ErrProductConfigInvalid.Reason():       "Product configuration field {field} violates rule {rule}",
	biz.ErrDynamicRegistrationOff.Reason():     "Dynamic registration is not enabled for the product",
	biz.ErrThingModelInvalid.Reason():          "Invalid thing model at {path} ({rule})",
	biz.ErrThingModelIncompatible.Reason():     "Thing model at {path} is incompatible with published ones ({rule})",
	biz.ErrThingModelBudgetExceeded.Reason():   "Thing model exceeds the cumulative storage budget ({rule})",
	biz.ErrThingModelWarningsNotAcked.Reason(): "{count} narrowing changes in the thing model must be acknowledged",
	biz.ErrThingModelUnchanged.Reason():        "The draft is identical to the latest published version {version}",
	biz.ErrThingModelNotPublished.Reason():     "The product has no published thing model",
	biz.ErrThingModelVersionNotFound.Reason():  "Thing model version not found",
	biz.ErrProductScriptNotFound.Reason():      "Script version {version} is not found or not published",
	biz.ErrProductScriptInvalid.Reason():       "The script draft cannot be run or published ({rule})",
	biz.ErrProductScriptUnchanged.Reason():     "The script is identical to the latest published version {version}",
	biz.ErrProductScriptRequired.Reason():      "The product has no published script that implements {function}",
	biz.ErrTopicClassNotFound.Reason():         "Topic class not found",
	biz.ErrTopicClassPathDuplicated.Reason():   "A topic class with path {path} already exists in the product",
	biz.ErrTopicClassInvalid.Reason():          "Invalid topic class ({rule})",
}

// RegisterMessages 把 product 领域错误的英文消息注册到 catalog，在服务装配时调用。
func RegisterMessages(catalog *errorx.Catalog) {
	catalog.Register(errorx.LangEnUS, englishMessages)
}

// allErrors 是 biz 中声明的全部 product 领域错误（errors_test.go 与 proto 枚举逐一对照）。
var allErrors = []*errorx.Error{
	biz.ErrCategoryNotFound, biz.ErrCategoryCodeDuplicated, biz.ErrCategoryHasChildren,
	biz.ErrProductNotFound, biz.ErrProductPublishedImmutable, biz.ErrProductNotPublishable, biz.ErrProductHasDevices,
	biz.ErrProductConfigInvalid, biz.ErrDynamicRegistrationOff,
	biz.ErrThingModelInvalid, biz.ErrThingModelIncompatible, biz.ErrThingModelBudgetExceeded,
	biz.ErrThingModelWarningsNotAcked, biz.ErrThingModelUnchanged, biz.ErrThingModelNotPublished,
	biz.ErrThingModelVersionNotFound,
	biz.ErrProductScriptNotFound, biz.ErrProductScriptInvalid,
	biz.ErrProductScriptUnchanged, biz.ErrProductScriptRequired,
	biz.ErrTopicClassNotFound, biz.ErrTopicClassPathDuplicated, biz.ErrTopicClassInvalid,
}
