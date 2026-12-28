package data

import (
	"context"
	"strings"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// 计数延后到最外层租户事务确认，防止把回滚、失效领取和失败收件视为已处理。
type (
	commitKey     struct{}
	commitActions []func(context.Context)
)

func afterCommit(ctx context.Context, fn func(context.Context)) {
	if v, ok := ctx.Value(commitKey{}).(*commitActions); ok {
		*v = append(*v, fn)
	}
}

func changeMetric(change string) string {
	switch change {
	case biz.Raised:
		return "raise"
	case biz.Counted:
		return "count"
	case biz.Handled:
		return "handle"
	case biz.Accepted:
		return "ack"
	case biz.Resolved:
		return "clear"
	case biz.Concluded:
		return "close"
	case biz.Escalated:
		return "escalate"
	default:
		return "update"
	}
}

func decisionMetric(reason string, stage int32) string {
	switch reason {
	case biz.Silenced:
		return "silent"
	case biz.Inhibited, biz.UnknownParent:
		return "parent"
	case biz.Revoked:
		return "out_of_scope"
	case biz.ResolvedInWindow:
		return "empty_clear"
	case biz.Disabled, biz.Canceled, biz.Expired, "HOP_LIMIT":
		return "suppressed"
	case biz.Allowed:
		if stage > 0 {
			return "escalated"
		}
	}
	return ""
}

func timerMetric(kind, state string) (string, string) {
	name := "escalate"
	if kind == biz.StormTimer {
		name = "bucket"
	}
	switch state {
	case biz.Registered:
		return name, "scheduled"
	case biz.Canceled:
		return name, "canceled"
	case biz.Fired:
		return name, "fired"
	case biz.Review:
		return name, "error"
	case biz.Verify:
		return name, "stale"
	default:
		return name, ""
	}
}

func receiptMetric(state, reason string) string {
	switch {
	case strings.Contains(reason, "NO_ON_CALL"):
		return "no_on_call"
	case strings.Contains(reason, "EXPIRED"):
		return "expired"
	case strings.Contains(reason, "DENIED"), strings.Contains(reason, "REVOKED"):
		return "denied"
	case state == "SUPPRESSED":
		return "suppressed"
	case state == "FAILED" || state == "PARTIAL" || state == "UNKNOWN":
		return "unavailable"
	default:
		return "ok"
	}
}
