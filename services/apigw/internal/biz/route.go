package biz

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/linxin2429/Starling/pkg/principal"
)

// AnonymousClass 是匿名路由的限流类别（设计第 8.6 节、D9）：登录类与刷新类分别计数，纪元重置时的刷新尖峰不会耗尽登录额度。
type AnonymousClass int

// 匿名限流类别。
const (
	// AnonymousClassNone 表示不是匿名路由。
	AnonymousClassNone AnonymousClass = iota
	// AnonymousClassLogin 为登录类（GenerateCaptcha、Login、ChangeExpiredPassword；未标记的匿名方法默认归此类，更严）。
	AnonymousClassLogin
	// AnonymousClassRefresh 为刷新类（RefreshToken）。
	AnonymousClassRefresh
)

// String 返回限流类别名（限流维度前缀：anon / anon_refresh）。
func (c AnonymousClass) String() string {
	switch c {
	case AnonymousClassLogin:
		return "anon"
	case AnonymousClassRefresh:
		return "anon_refresh"
	default:
		return "none"
	}
}

// refreshClassRPCs 是匿名限流类别为刷新类的方法（协议常量，设计第 10 节）；其余匿名方法归登录类。
var refreshClassRPCs = []string{"/iot.iam.v1.AuthService/RefreshToken"}

// AnonymousClassOf 返回匿名方法 rpc（形如 /iot.iam.v1.AuthService/Login）的限流类别。
func AnonymousClassOf(rpc string) AnonymousClass {
	if slices.Contains(refreshClassRPCs, rpc) {
		return AnonymousClassRefresh
	}
	return AnonymousClassLogin
}

// Route 是路由表的一项（设计第 7.2、8.2 节）：启动时由 proto 描述符构建，之后只读。
type Route struct {
	// Method 为 HTTP 方法（GET、POST、PUT、PATCH、DELETE）。
	Method string
	// Template 为规范化的路由模板（单段变量 {x=*} 写作 {x}），与 httpx.GatewayRoute 的输出一致。
	Template string
	// RPC 为 gRPC 方法全名，形如 /iot.iam.v1.UserService/ListUsers。
	RPC string
	// Backend 为后端名（与配置 backends.<名> 一致）。
	Backend string
	// RequestGroup 指定请求计数器上的固定路由分组。空值表示保留独立路由模板。
	RequestGroup string
	// Anonymous 为 AuthRule.allow_anonymous。
	Anonymous bool
	// AnonymousClass 为匿名限流类别；非匿名路由为 AnonymousClassNone。
	AnonymousClass AnonymousClass
	// Permission 为 AuthRule 的权限码（审计记录使用）。
	Permission string
	// RequiredType 为该路由唯一允许的北向主体，零值表示 USER 和 APP 均可调用。
	RequiredType principal.Type
	// RequireAppIdentity 表示 APP 签名入口要求 HTTPS、密钥引用与应用修订（P3）。
	RequireAppIdentity bool
	// Audit 为 AuthRule.audit：后端是否为该方法写业务审计。
	Audit bool
	// Replayable 表示响应中不可能输出 SENSITIVITY_SECRET 字段（INPUT_ONLY 字段不计），幂等记录可以保存响应体。
	Replayable bool
}

// Key 返回路由表的查找键。
func (r Route) Key() RouteKey { return RouteKey{Method: r.Method, Template: r.Template} }

// RouteKey 是路由表的查找键：HTTP 方法与规范化模板。
type RouteKey struct {
	Method   string
	Template string
}

// RouteTable 是只读的路由表（并发安全）。
type RouteTable struct {
	routes map[RouteKey]Route
}

// NewRouteTable 校验并建立路由表：每项须有方法、以 / 开头的模板、RPC 全名与后端，匿名路由须有限流类别；
// 键（方法 + 模板）重复即报错（跨服务的路由冲突在启动时暴露）。
func NewRouteTable(routes []Route) (*RouteTable, error) {
	t := &RouteTable{routes: make(map[RouteKey]Route, len(routes))}
	var errs []error
	for _, r := range routes {
		if err := r.validate(); err != nil {
			errs = append(errs, err)
			continue
		}
		if prev, dup := t.routes[r.Key()]; dup {
			errs = append(errs, fmt.Errorf("路由 %s %s 重复：%s 与 %s", r.Method, r.Template, prev.RPC, r.RPC))
			continue
		}
		t.routes[r.Key()] = r
	}
	if len(t.routes) == 0 && len(errs) == 0 {
		errs = append(errs, errors.New("路由表为空"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("apigw: 构建路由表: %w", err)
	}
	return t, nil
}

func (r Route) validate() error {
	switch {
	case r.Method == "" || !strings.HasPrefix(r.Template, "/"):
		return fmt.Errorf("路由 %q %q：方法不能为空，模板须以 / 开头", r.Method, r.Template)
	case !strings.HasPrefix(r.RPC, "/") || strings.Count(r.RPC, "/") != 2 || r.Backend == "":
		return fmt.Errorf("路由 %s %s：RPC 全名 %q 或后端 %q 非法", r.Method, r.Template, r.RPC, r.Backend)
	case r.Anonymous != (r.AnonymousClass != AnonymousClassNone):
		return fmt.Errorf("路由 %s %s：匿名路由与匿名限流类别不一致", r.Method, r.Template)
	default:
		return nil
	}
}

// Lookup 按 HTTP 方法与规范化模板查找路由。
func (t *RouteTable) Lookup(method, template string) (Route, bool) {
	r, ok := t.routes[RouteKey{Method: method, Template: template}]
	return r, ok
}

// Len 返回路由数。
func (t *RouteTable) Len() int { return len(t.routes) }

// Routes 返回全部路由，按模板、方法排序。
func (t *RouteTable) Routes() []Route {
	out := slices.Collect(maps.Values(t.routes))
	slices.SortFunc(out, func(a, b Route) int {
		return cmp.Or(cmp.Compare(a.Template, b.Template), cmp.Compare(a.Method, b.Method))
	})
	return out
}
