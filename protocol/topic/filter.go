package topic

import (
	"errors"
	"strings"
)

// ErrInvalidFilter 表示订阅过滤器不合法：不满足 Topic 的长度、层级与前缀规则，或通配符用法不对。
var ErrInvalidFilter = errors.New("topic: 订阅过滤器不合法")

// ValidateFilter 校验平台接受的订阅过滤器：以 / 开头，不超过 256 字节与 12 级，没有空层级与空字符；
// + 与 # 单独占一级，# 只在末级。共享订阅（$share/…）不以 / 开头，因此不合法。
func ValidateFilter(filter string) error {
	if !validShape(filter) || !validWildcards(filter) {
		return ErrInvalidFilter
	}
	return nil
}

// IsShared 报告 filter 是否为共享订阅（$share/{group}/{filter}，不区分大小写）。平台不支持共享订阅，
// MQTT 5 以 SUBACK 0x9E 应答（设备协议 §3.4）。
func IsShared(filter string) bool {
	head, _, _ := strings.Cut(filter, "/")
	return strings.EqualFold(head, "$share")
}

// MatchFilter 报告 topic 是否匹配 filter（MQTT 5.0 §4.7）：+ 匹配一级，# 匹配其余全部层级（含父级本身），
// 以通配符开头的过滤器不匹配 $ 开头的 Topic。filter 与 topic 可以是完整的 Topic，也可以都是 Topic 类的 {path}。
// filter 的通配符用法不合法，或 topic 含通配符时返回 false。
func MatchFilter(filter, topic string) bool {
	if filter == "" || topic == "" || !validWildcards(filter) || strings.ContainsAny(topic, "+#") {
		return false
	}
	if topic[0] == '$' && (filter[0] == '+' || filter[0] == '#') {
		return false
	}
	return covers(filter, topic)
}

// covers 报告 inner 匹配的 Topic 是否全部匹配 outer。inner 可以是不含通配符的 Topic。两者的通配符用法须合法。
func covers(outer, inner string) bool {
	for {
		o, outerRest, outerMore := strings.Cut(outer, "/")
		i, innerRest, innerMore := strings.Cut(inner, "/")
		if o == "#" {
			return true
		}
		if i == "#" || (o != "+" && o != i) {
			return false
		}
		switch {
		case !innerMore:
			return !outerMore || outerRest == "#" // a/# 也匹配 a
		case !outerMore:
			return false
		default:
			outer, inner = outerRest, innerRest
		}
	}
}

// validWildcards 检查 + 与 # 单独占一级，# 只在末级。
func validWildcards(filter string) bool {
	for {
		level, rest, more := strings.Cut(filter, "/")
		if len(level) > 1 && strings.ContainsAny(level, "+#") {
			return false
		}
		if !more {
			return true
		}
		if level == "#" {
			return false
		}
		filter = rest
	}
}
