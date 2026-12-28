package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// RegisterMessages 注册告警接口的英文错误文案，默认中文由领域错误提供。
func RegisterMessages(c *errorx.Catalog) {
	c.Register(errorx.LangEnUS, map[string]string{
		biz.ErrNotFound.Reason():       "Alarm resource not found",
		biz.ErrPolicyNotFound.Reason(): "Alarm policy not found",
		biz.ErrTaskNotFound.Reason():   "Alarm export task not found",
		biz.ErrPolicy.Reason():         "Invalid alarm policy",
		biz.ErrOverride.Reason():       "Invalid device override",
		biz.ErrSchedule.Reason():       "Invalid schedule or silence period",
		biz.ErrRange.Reason():          "The requested sequence range is unavailable",
		biz.ErrSignal.Reason():         "Signal content conflicts with an existing action or sequence",
		biz.ErrState.Reason():          "The operation is unavailable in the current state",
		biz.ErrInUse.Reason():          "The revision is in use",
		biz.ErrRoute.Reason():          "The route is unavailable or has no valid approval",
		biz.ErrHistory.Reason():        "Alarm history is unavailable or incomplete",
		biz.ErrExportLimit.Reason():    "Alarm export exceeds the limit",
		biz.ErrFile.Reason():           "The exported file is unavailable or cannot be verified",
	})
}
