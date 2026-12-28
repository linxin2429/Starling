package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// RegisterMessages 提供通知领域的英文错误消息，不引用用户输入和凭据字段。
func RegisterMessages(c *errorx.Catalog) {
	c.Register(errorx.LangEnUS, map[string]string{
		biz.ErrNotFound.Reason():      "Notification resource not found",
		biz.ErrMissingResult.Reason(): "No matching notification result",
		"NOTIFY_TEMPLATE_INVALID":     "Invalid notification template or variables",
		biz.ErrSelector.Reason():      "Invalid recipient selector",
		biz.ErrName.Reason():          "A resource with this name already exists",
		biz.ErrApproval.Reason():      "Approval of the candidate is required",
		biz.ErrDisabled.Reason():      "The requested revision or a dependency is disabled",
		biz.ErrReceipt.Reason():       "Delivery receipt is unsupported",
		biz.ErrRetry.Reason():         "No delivery is eligible for retry",
		biz.ErrUnverified.Reason():    "Destination verification or consent is missing",
		"NOTIFY_EGRESS_DENIED":        "Outbound operation denied",
	})
}
