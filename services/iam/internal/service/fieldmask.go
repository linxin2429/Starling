package service

import (
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// ResolveMask 校验并规范化 update_mask（AIP-134、API-41）：
//
//   - 路径必须是 allowed 中的字段，或 allowed 中某个消息字段的子路径（如 lockout_policy.max_failures）；
//   - update_mask 为空时取 msg 中已设置的、可更新的顶层字段（隐式掩码）；
//   - "*" 表示全量替换全部可更新字段（返回 allowed 的顶层字段）。
//
// 返回去重排序后的路径；不允许的路径返回 INVALID_ARGUMENT（field.update_mask）。
func ResolveMask(mask *fieldmaskpb.FieldMask, msg proto.Message, allowed ...string) ([]string, error) {
	paths := mask.GetPaths()
	if len(paths) == 1 && paths[0] == "*" {
		return topLevel(allowed), nil
	}
	if len(paths) == 0 {
		var out []string
		m := msg.ProtoReflect()
		m.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			name := string(fd.Name())
			if slices.Contains(allowed, name) {
				out = append(out, name)
			}
			return true
		})
		slices.Sort(out)
		return out, nil
	}
	if _, err := fieldmaskpb.New(msg, paths...); err != nil {
		return nil, biz.InvalidField("update_mask", "字段路径不存在")
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if p == "*" || !pathAllowed(p, allowed) {
			return nil, biz.InvalidField("update_mask", "不支持更新字段 "+p)
		}
		out = append(out, p)
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func pathAllowed(path string, allowed []string) bool {
	for _, a := range allowed {
		if path == a || strings.HasPrefix(path, a+".") && !strings.Contains(a, ".") {
			return true
		}
	}
	return false
}

func topLevel(allowed []string) []string {
	out := make([]string, 0, len(allowed))
	for _, a := range allowed {
		top, _, _ := strings.Cut(a, ".")
		out = append(out, top)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// MaskHas 判断规范化后的掩码是否包含路径 p 或其上级 / 下级路径（用于判断某字段是否需要更新）。
func MaskHas(mask []string, p string) bool {
	for _, m := range mask {
		if m == p || strings.HasPrefix(m, p+".") || strings.HasPrefix(p, m+".") {
			return true
		}
	}
	return false
}
