package service

import (
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// canonicalHint 是 too_long / too_deep 的补充说明：上限同时约束条件的规范形式（设计第 5.5.4 节）。
const canonicalHint = "（上限同时约束规范形式：混用 AND、OR 时补的括号与空格计入）"

// filterError 把被拒的设备检索 DSL（*dsl.Error，含 biz 判定的 group 三条规则）映射为 INVALID_ARGUMENT：metadata
// field.filter 为 "<rule> at <pos>"，消息取规则的说明（不回显取值）。其他错误原样返回。分组、导出与设备集合解析的服务
// 同样经它映射。
func filterError(err error) error {
	var de *dsl.Error
	if !errors.As(err, &de) {
		return err
	}
	msg := "检索条件不合法：" + de.Message
	if de.Rule == dsl.RuleTooLong || de.Rule == dsl.RuleTooDeep {
		msg += canonicalHint
	}
	return biz.InvalidField("filter", fmt.Sprintf("%s at %d", de.Rule, de.Pos)).WithMessage(msg)
}
