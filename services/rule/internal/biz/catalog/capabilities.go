package catalog

import (
	"reflect"
	"slices"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// 图可以尚未闭合，但不能把未知版本、能力或遗失的格式头当作空白草稿。
func (d Draft) checkFormat(enabled bool) error {
	switch d.Definition.FormatVersion {
	case 0:
		if !reflect.ValueOf(d.Definition).IsZero() || len(d.Raw) != 0 {
			return invalid("缺少规则定义格式")
		}
	case 1:
	case 2:
		if !enabled {
			return ErrDenied
		}
		if len(d.Raw) == 0 || d.Managed.PolicyID != "" || len(d.Managed.Variants) != 0 ||
			!slices.Equal(d.RequiredCapabilities, []string{ruleengine.RuntimeV2}) {
			return invalid("高级规则定义或所需能力不完整")
		}
		return nil
	default:
		return invalid("不支持的规则定义格式")
	}
	if len(d.RequiredCapabilities) != 0 {
		return invalid("旧规则不能声明高级能力")
	}
	return nil
}

// 混合启用按每个已固定的版本验证同一份能力声明。旧图允许与已确认的新版一起启用。
func (p Publish) confirm(d Draft, enabled bool) error {
	if err := d.checkFormat(enabled); err != nil {
		return err
	}
	if d.Definition.FormatVersion == 2 {
		if p.Expected <= 0 || p.CapabilityDigest != ruleengine.CapabilityDigest(d.RequiredCapabilities) {
			return ErrConflict
		}
	}
	return nil
}
