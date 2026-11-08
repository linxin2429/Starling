// Package authz 提供功能级授权（权限码）、数据范围过滤与租户校验（详见 docs/standards/security.md §6）。
//
// 三部分能力：
//
//   - 权限码：格式为 {模块}:{资源}:{动作}（API-120），授权模式支持通配，如 device:*:read、*；
//   - Authorizer：实现 grpcx.Authorizer，按主体类型与角色判定权限码，带按「租户 + 角色 + perm_ver」的缓存；
//   - ScopeFilter / CheckTenant：数据范围（BOLA）与跨租户访问防护。
//
// 与 grpcx 的组合方式：
//
//	az := authz.New(iamRoleProvider, authz.WithMetrics(m))
//	srv, _ := grpcx.NewServer(cfg, grpcx.ServerDeps{Verifier: verifier, Authorizer: az, ...})
package authz

import (
	"errors"
	"fmt"
	"strings"
)

// Wildcard 是通配段，也可单独作为「全部权限」的授权模式。
const Wildcard = "*"

// maxCodeLen 是权限码 / 授权模式的长度上限，防止异常输入占用资源。
const maxCodeLen = 256

// ErrInvalidPermission 表示权限码或授权模式格式非法。
var ErrInvalidPermission = errors.New("authz: 权限码格式非法")

// Permission 是具体的权限码（不含通配），对应 proto 方法上声明的 permission。
type Permission struct {
	// Module 为领域名，如 device。
	Module string
	// Resource 为资源名（lowerCamelCase），如 deviceGroup。
	Resource string
	// Action 为动作，如 read、create、resetSecret。
	Action string
}

// String 返回 {模块}:{资源}:{动作} 形式。
func (p Permission) String() string { return p.Module + ":" + p.Resource + ":" + p.Action }

// Parse 解析具体权限码；任一段为空、为通配或含非法字符时返回 ErrInvalidPermission。
func Parse(code string) (Permission, error) {
	segs, err := split(code)
	if err != nil {
		return Permission{}, err
	}
	for _, s := range segs {
		if s == Wildcard {
			return Permission{}, fmt.Errorf("%w: 具体权限码不能含通配 %q", ErrInvalidPermission, code)
		}
	}
	return Permission{Module: segs[0], Resource: segs[1], Action: segs[2]}, nil
}

// Pattern 是授权模式：每段为字面值或通配 *；单独的 * 等价于 *:*:*。
type Pattern struct {
	segs [3]string
}

// ParsePattern 解析授权模式，如 device:device:read、device:*:read、*。
func ParsePattern(s string) (Pattern, error) {
	if s == Wildcard {
		return Pattern{segs: [3]string{Wildcard, Wildcard, Wildcard}}, nil
	}
	segs, err := split(s)
	if err != nil {
		return Pattern{}, err
	}
	return Pattern{segs: segs}, nil
}

// Match 判断模式是否覆盖具体权限码。
func (p Pattern) Match(perm Permission) bool {
	return matchSeg(p.segs[0], perm.Module) && matchSeg(p.segs[1], perm.Resource) &&
		matchSeg(p.segs[2], perm.Action)
}

// String 返回模式的规范形式（单独的 * 返回 *）。
func (p Pattern) String() string {
	if p.segs == [3]string{Wildcard, Wildcard, Wildcard} {
		return Wildcard
	}
	return strings.Join(p.segs[:], ":")
}

func (p Pattern) exact() bool {
	return p.segs[0] != Wildcard && p.segs[1] != Wildcard && p.segs[2] != Wildcard
}

func matchSeg(pattern, value string) bool { return pattern == Wildcard || pattern == value }

// split 把权限码拆成三段并校验字符集：字母、数字、_、-，或整段为 *。
func split(code string) ([3]string, error) {
	var out [3]string
	if code == "" || len(code) > maxCodeLen {
		return out, fmt.Errorf("%w: 长度须在 1～%d 之间", ErrInvalidPermission, maxCodeLen)
	}
	parts := strings.Split(code, ":")
	if len(parts) != len(out) {
		return out, fmt.Errorf("%w: %q 应为 {模块}:{资源}:{动作}", ErrInvalidPermission, code)
	}
	for i, s := range parts {
		if !validSeg(s) {
			return out, fmt.Errorf("%w: %q 第 %d 段非法", ErrInvalidPermission, code, i+1)
		}
		out[i] = s
	}
	return out, nil
}

func validSeg(s string) bool {
	if s == Wildcard {
		return true
	}
	if s == "" {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}

// Set 是编译后的授权模式集合：精确模式用 map 查找，通配模式顺序匹配。零值为空集合，不授予任何权限。
type Set struct {
	exact    map[Permission]struct{}
	wildcard []Pattern
}

// NewSet 编译一组授权模式；任一模式非法时返回错误（fail closed，不静默忽略）。
func NewSet(patterns ...string) (*Set, error) {
	s := &Set{exact: make(map[Permission]struct{}, len(patterns))}
	for _, raw := range patterns {
		p, err := ParsePattern(strings.TrimSpace(raw))
		if err != nil {
			return nil, err
		}
		s.add(p)
	}
	return s, nil
}

// MustNewSet 与 NewSet 相同，模式非法时 panic；仅用于编译期确定的常量模式（如测试、内置角色）。
func MustNewSet(patterns ...string) *Set {
	s, err := NewSet(patterns...)
	if err != nil {
		panic(err)
	}
	return s
}

func (s *Set) add(p Pattern) {
	if p.exact() {
		s.exact[Permission{Module: p.segs[0], Resource: p.segs[1], Action: p.segs[2]}] = struct{}{}
		return
	}
	for _, w := range s.wildcard {
		if w == p {
			return
		}
	}
	s.wildcard = append(s.wildcard, p)
}

// Allows 判断集合是否授予具体权限码；nil 集合不授予任何权限。
func (s *Set) Allows(perm Permission) bool {
	if s == nil {
		return false
	}
	if _, ok := s.exact[perm]; ok {
		return true
	}
	for _, w := range s.wildcard {
		if w.Match(perm) {
			return true
		}
	}
	return false
}

// AllowsCode 解析权限码后判断；权限码非法时返回 false。
func (s *Set) AllowsCode(code string) bool {
	perm, err := Parse(code)
	return err == nil && s.Allows(perm)
}

// Len 返回集合中的模式数量。
func (s *Set) Len() int {
	if s == nil {
		return 0
	}
	return len(s.exact) + len(s.wildcard)
}
