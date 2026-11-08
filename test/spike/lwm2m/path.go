package lwm2m

import (
	"strconv"
	"strings"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// 错误原因（reason）。仅在技术验证范围内使用，P6 落地时迁移到 connector 的错误码清单。
const (
	ReasonInvalidPath          = "LWM2M_INVALID_PATH"
	ReasonInvalidPayload       = "LWM2M_INVALID_PAYLOAD"
	ReasonUnsupportedFormat    = "LWM2M_UNSUPPORTED_CONTENT_FORMAT"
	ReasonInvalidRegistration  = "LWM2M_INVALID_REGISTRATION"
	ReasonRegistrationNotFound = "LWM2M_REGISTRATION_NOT_FOUND"
	ReasonEndpointMismatch     = "LWM2M_ENDPOINT_IDENTITY_MISMATCH"
	ReasonDeviceUnreachable    = "LWM2M_DEVICE_UNREACHABLE"
	ReasonDeviceResponse       = "LWM2M_DEVICE_ERROR_RESPONSE"
)

// maxID 是 LwM2M 对象、实例与资源编号的上限（16 位无符号，65535 保留）。
const maxID = 65534

// Path 表示 LwM2M 路径：/{对象}/{实例}/{资源}/{资源实例}，可以只到其中某一级。
//
// 零值表示根路径 "/"。各级编号用 Depth 判断是否存在，不能用 0 判断（0 是合法编号）。
type Path struct {
	ids   [4]uint16
	depth int
}

// NewPath 用逐级编号构造路径，最多 4 级；任一编号超出 0..65534 时返回错误。
func NewPath(ids ...int) (Path, error) {
	if len(ids) > 4 {
		return Path{}, errorx.InvalidArgument(ReasonInvalidPath, "LwM2M 路径最多 4 级")
	}
	var p Path
	for _, id := range ids {
		if id < 0 || id > maxID {
			return Path{}, errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPath, "路径编号越界：%d", id)
		}
		p.ids[p.depth] = uint16(id)
		p.depth++
	}
	return p, nil
}

// MustPath 与 NewPath 相同，出错时 panic，仅用于常量路径与测试。
func MustPath(ids ...int) Path {
	p, err := NewPath(ids...)
	if err != nil {
		panic(err)
	}
	return p
}

// ParsePath 解析 "/3/0/1" 形式的路径；"/" 与空串表示根路径。
func ParsePath(s string) (Path, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "/" {
		return Path{}, nil
	}
	if !strings.HasPrefix(s, "/") {
		return Path{}, errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPath, "路径必须以 / 开头：%q", s)
	}
	parts := strings.Split(strings.TrimSuffix(s[1:], "/"), "/")
	ids := make([]int, 0, len(parts))
	for _, part := range parts {
		id, err := strconv.Atoi(part)
		if err != nil {
			return Path{}, errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPath, "路径段不是数字：%q", s).WithCause(err)
		}
		ids = append(ids, id)
	}
	return NewPath(ids...)
}

// Depth 返回路径层级：0 根、1 对象、2 对象实例、3 资源、4 资源实例。
func (p Path) Depth() int { return p.depth }

// ObjectID 返回对象编号；Depth < 1 时无意义。
func (p Path) ObjectID() uint16 { return p.ids[0] }

// InstanceID 返回对象实例编号；Depth < 2 时无意义。
func (p Path) InstanceID() uint16 { return p.ids[1] }

// ResourceID 返回资源编号；Depth < 3 时无意义。
func (p Path) ResourceID() uint16 { return p.ids[2] }

// ResourceInstanceID 返回资源实例编号；Depth < 4 时无意义。
func (p Path) ResourceInstanceID() uint16 { return p.ids[3] }

// Child 返回在当前路径下追加一级编号后的路径；已是 4 级时返回错误。
func (p Path) Child(id uint16) (Path, error) {
	if p.depth >= 4 || id > maxID {
		return Path{}, errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPath, "无法在 %s 下追加 %d", p, id)
	}
	c := p
	c.ids[c.depth] = id
	c.depth++
	return c, nil
}

// Parent 返回上一级路径；根路径的上一级仍是根路径。
func (p Path) Parent() Path {
	if p.depth == 0 {
		return p
	}
	c := p
	c.depth--
	c.ids[c.depth] = 0
	return c
}

// HasPrefix 判断 p 是否等于 prefix 或位于其下。
func (p Path) HasPrefix(prefix Path) bool {
	if prefix.depth > p.depth {
		return false
	}
	for i := range prefix.depth {
		if p.ids[i] != prefix.ids[i] {
			return false
		}
	}
	return true
}

// String 返回 "/3/0/1" 形式；根路径返回 "/"。
func (p Path) String() string {
	if p.depth == 0 {
		return "/"
	}
	var b strings.Builder
	for i := range p.depth {
		b.WriteByte('/')
		b.WriteString(strconv.Itoa(int(p.ids[i])))
	}
	return b.String()
}
