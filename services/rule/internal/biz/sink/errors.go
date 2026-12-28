// Package sink 定义转发目标、冻结投影、单次许可和可恢复交付的业务边界。
package sink

import "github.com/linxin2429/Starling/pkg/errorx"

// 目标管理领域错误只含受控字段与原因，禁止携带端点、密钥和协议响应。
var (
	ErrEndpoint    = errorx.InvalidArgument("RULE_SINK_ENDPOINT_INVALID", "目标配置、凭据或投影无效")
	ErrTest        = errorx.FailedPrecondition("RULE_SINK_TEST_REQUIRED", "请先完成当前修订与凭据的连接测试")
	ErrQuota       = errorx.ResourceExhausted("RULE_SINK_QUOTA", "目标或投递额度已满")
	ErrState       = errorx.FailedPrecondition("RULE_SINK_STATE_INVALID", "当前状态不允许该操作")
	ErrUnverified  = errorx.FailedPrecondition("RULE_SINK_UNVERIFIED", "目标未通过出站验收")
	ErrDenied      = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "没有目标操作权限")
	ErrConflict    = errorx.Aborted(errorx.ReasonConflict, "目标修订或尝试代次已变化")
	ErrNotFound    = errorx.NotFound(errorx.ReasonNotFound, "目标记录不存在")
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "转发依赖暂不可用")
	ErrCorrupt     = errorx.Internal(errorx.ReasonInternal, "转发记录无法核验")
)

// Messages 注册与协议错误对应的本地化消息。
func Messages(c *errorx.Catalog) {
	c.Register(errorx.LangEnUS, map[string]string{
		ErrEndpoint.Reason():   "Invalid destination, credential or projection",
		ErrTest.Reason():       "A current successful connection test is required",
		ErrQuota.Reason():      "Sink or delivery quota exceeded",
		ErrState.Reason():      "Operation not allowed in the current state",
		ErrUnverified.Reason(): "Destination has not passed egress verification",
	})
}
