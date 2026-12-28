package p3routes_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/test/internal/p3routes"
)

// 生成的 Unimplemented 服务可以通过编译和描述符枚举。逐个核对服务接收者及其组合成员
// 实际声明的方法和注册调用，避免遗漏一个 RPC 时权限拒绝用例仍全部通过。
func TestP3Handlers(t *testing.T) {
	pending := pendingInternalMethods()
	byDomain := map[string]*handlers{}
	for _, route := range p3routes.All() {
		h := byDomain[route.Domain]
		if h == nil {
			h = handlersFor(t, route.Domain)
			byDomain[route.Domain] = h
		}
		service := string(route.Method.Parent().Name())
		t.Run(route.RPC, func(t *testing.T) {
			require.True(t, h.registered[service], "服务未注册")
			owner := h.implementations[service]
			require.NotEmpty(t, owner, "缺少服务实现")
			implemented := h.concrete(owner, string(route.Method.Name()))
			if pending[route.RPC] {
				require.True(t, route.Internal)
				require.False(t, implemented, "%s 已实现，请从待接入清单移除", route.RPC)
				delete(pending, route.RPC)
				return
			}
			require.True(t, implemented, "%s 仅继承缺省方法", owner)
		})
	}
	require.Empty(t, pending, "待接入方法必须出现在已登记服务的描述符中")
}

// pendingInternalMethods 枚举批次 1 只声明契约的方法。所有方法仍须通过授权矩阵和网关隔离检查。
// 对应服务接入具体实现时移除登记，随后按相同规则核对处理器。
func pendingInternalMethods() map[string]bool {
	return map[string]bool{
		commandv1.InternalService_BatchGetTenantUsage_FullMethodName:        true,
		commandv1.InternalService_ReportJobExecutions_FullMethodName:        true,
		devicev1.InternalService_AuthorizeDeviceRegistration_FullMethodName: true,
		devicev1.InternalService_BatchGetDeviceGateways_FullMethodName:      true,
		devicev1.InternalService_BatchGetDeviceStatus_FullMethodName:        true,
		devicev1.InternalService_BatchGetTenantUsage_FullMethodName:         true,
		devicev1.InternalService_BatchResolveSubDevices_FullMethodName:      true,
		devicev1.InternalService_BuildConfigPush_FullMethodName:             true,
		devicev1.InternalService_CheckAttachedProducts_FullMethodName:       true,
		devicev1.InternalService_GetRuleShadowWrite_FullMethodName:          true,
		devicev1.InternalService_ListTenantDeviceIds_FullMethodName:         true,
		devicev1.InternalService_ProvisionDevice_FullMethodName:             true,
		devicev1.InternalService_RegisterDevice_FullMethodName:              true,
		devicev1.InternalService_ReportPurge_FullMethodName:                 true,
		devicev1.InternalService_ResolvePurge_FullMethodName:                true,
		devicev1.InternalService_SummarizeDevices_FullMethodName:            true,
		devicev1.InternalService_WriteJobShadow_FullMethodName:              true,
		devicev1.InternalService_WriteRuleShadow_FullMethodName:             true,
		iamv1.InternalService_BatchGetTenantQuotas_FullMethodName:           true,
		iamv1.InternalService_BatchGetTenantUsage_FullMethodName:            true,
		iamv1.InternalService_ReportPurge_FullMethodName:                    true,
		iamv1.InternalService_ResolvePurge_FullMethodName:                   true,
		iamv1.InternalService_ResolveResourceGrants_FullMethodName:          true,
		productv1.InternalService_BatchGetTenantUsage_FullMethodName:        true,
		productv1.InternalService_ReportPurge_FullMethodName:                true,
		productv1.InternalService_ResolvePurge_FullMethodName:               true,
		rulev1.InternalService_BatchGetTenantUsage_FullMethodName:           true,
	}
}

type handlers struct {
	registered      map[string]bool
	implementations map[string]string
	methods         map[string]bool
	embedded        map[string][]string
}

func handlersFor(t *testing.T, domain string) *handlers {
	t.Helper()
	h := &handlers{
		registered: map[string]bool{}, implementations: map[string]string{},
		methods: map[string]bool{}, embedded: map[string][]string{},
	}
	root := filepath.Join("..", "..", "..", "services", domain)
	for _, dir := range []string{"internal/service", "server"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
				return err
			}
			f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			h.inspect(domain, filepath.Dir(path), f)
			return nil
		})
		require.NoError(t, err)
	}
	return h
}

func (h *handlers) inspect(domain, dir string, file *ast.File) {
	alias := ""
	for _, imp := range file.Imports {
		if imp.Name != nil && imp.Path.Value == strconv.Quote("github.com/linxin2429/Starling/api/gen/go/iot/"+domain+"/v1") {
			alias = imp.Name.Name
		}
	}
	ast.Inspect(file, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.CallExpr:
			if service := serviceName(n.Fun, alias, "Register"); service != "" {
				h.registered[service] = true
			}
		case *ast.TypeSpec:
			h.structType(dir, alias, n)
		case *ast.FuncDecl:
			if n.Recv != nil && n.Body != nil {
				recv := n.Recv.List[0].Type
				if ptr, ok := recv.(*ast.StarExpr); ok {
					recv = ptr.X
				}
				if id, ok := recv.(*ast.Ident); ok {
					h.methods[filepath.Join(dir, id.Name)+"."+n.Name.Name] = true
				}
			}
		}
		return true
	})
}

func (h *handlers) structType(dir, alias string, n *ast.TypeSpec) {
	typ, ok := n.Type.(*ast.StructType)
	if !ok {
		return
	}
	owner := filepath.Join(dir, n.Name.Name)
	for _, field := range typ.Fields.List {
		if len(field.Names) != 0 {
			continue
		}
		expr := field.Type
		if ptr, ok := expr.(*ast.StarExpr); ok {
			expr = ptr.X
		}
		if service := serviceName(expr, alias, "Unimplemented"); service != "" {
			h.implementations[service] = owner
			continue
		}
		switch x := expr.(type) {
		case *ast.Ident:
			h.embedded[owner] = append(h.embedded[owner], filepath.Join(dir, x.Name))
		case *ast.SelectorExpr:
			if pkg, ok := x.X.(*ast.Ident); ok {
				h.embedded[owner] = append(h.embedded[owner], filepath.Join(dir, pkg.Name, x.Sel.Name))
			}
		}
	}
}

// 默认实现下沉一层时，外层可以直接提供处理方法，也可以组合专门的处理器。
func (h *handlers) concrete(owner, method string) bool {
	if h.methods[owner+"."+method] {
		return true
	}
	for outer, fields := range h.embedded {
		if !slices.Contains(fields, owner) {
			continue
		}
		if h.methods[outer+"."+method] || slices.ContainsFunc(fields, func(id string) bool { return h.methods[id+"."+method] }) {
			return true
		}
	}
	return false
}

func serviceName(expr ast.Expr, alias, prefix string) string {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || pkg.Name != alias {
		return ""
	}
	value, ok := strings.CutPrefix(sel.Sel.Name, prefix)
	if !ok || !strings.HasSuffix(value, "ServiceServer") {
		return ""
	}
	return strings.TrimSuffix(value, "Server")
}
