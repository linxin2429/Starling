//go:build integration

package server

import (
	"context"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

type certificateCall struct {
	invoke  func(context.Context) (proto.Message, error)
	hidden  string // 对象不可见时的错误原因。按设备过滤的列表应返回空页。
	signing bool   // 签发与代生成还须拒绝平台代租户操作。
}

func (e *testEnv) certificateCalls(t *testing.T, c *pkiv1.DeviceCertificate) map[protoreflect.Name]certificateCall {
	t.Helper()
	issue, _ := newCSRRequest(t)
	return map[protoreflect.Name]certificateCall{
		"GetDeviceCertificate": {
			invoke: func(ctx context.Context) (proto.Message, error) {
				return e.api.GetDeviceCertificate(ctx, &pkiv1.GetDeviceCertificateRequest{Name: c.GetName()})
			},
			hidden: biz.ErrNotFound.Reason(),
		},
		"ListDeviceCertificates": {
			invoke: func(ctx context.Context) (proto.Message, error) {
				return e.api.ListDeviceCertificates(ctx, &pkiv1.ListDeviceCertificatesRequest{
					Filter: `product_key="` + productKey + `" AND device_name="` + deviceName + `"`,
				})
			},
		},
		"IssueDeviceCertificate": {
			invoke: func(ctx context.Context) (proto.Message, error) {
				req := proto.CloneOf(issue)
				req.RequestId = uuid.NewString()
				return e.api.IssueDeviceCertificate(ctx, req)
			},
			hidden: biz.ErrDeviceNotFound.Reason(), signing: true,
		},
		"GenerateDeviceCertificate": {
			invoke: func(ctx context.Context) (proto.Message, error) {
				return e.api.GenerateDeviceCertificate(ctx, &pkiv1.GenerateDeviceCertificateRequest{
					ProductKey: productKey, DeviceName: deviceName, RequestId: uuid.NewString(),
				})
			},
			hidden: biz.ErrDeviceNotFound.Reason(), signing: true,
		},
		"RevokeDeviceCertificate": {
			invoke: func(ctx context.Context) (proto.Message, error) {
				return e.api.RevokeDeviceCertificate(ctx, &pkiv1.RevokeDeviceCertificateRequest{
					Name: c.GetName(), Etag: c.GetEtag(), RequestId: uuid.NewString(),
				})
			},
			hidden: biz.ErrNotFound.Reason(),
		},
	}
}

func (call certificateCall) reject(ctx context.Context, t *testing.T, code errorx.Code, want string) {
	t.Helper()
	reply, err := call.invoke(ctx)
	// 不直接打印返回值，避免回归时把私钥写入测试报告。
	require.True(t, reply == nil || !reply.ProtoReflect().IsValid(), "拒绝请求不得返回响应体")
	require.Equal(t, code, errorx.CodeOf(grpcx.FromError(err)))
	reason(t, err, want)
}

func (call certificateCall) invisible(ctx context.Context, t *testing.T) {
	t.Helper()
	if call.hidden != "" {
		call.reject(ctx, t, errorx.CodeNotFound, call.hidden)
		return
	}
	reply, err := call.invoke(ctx)
	require.NoError(t, err)
	page, ok := reply.(*pkiv1.ListDeviceCertificatesResponse)
	require.True(t, ok && page != nil)
	require.Zero(t, len(page.GetDeviceCertificates()))
	require.Zero(t, page.GetTotalSize())
	require.True(t, page.GetNextPageToken() == "")
}

// 按 proto 权限码去掉一个单权限角色。保留其余权限，防止使用错误的权限码也通过测试。
func rolesWithout(t *testing.T, permission string) []string {
	t.Helper()
	var roles []string
	for role, grants := range rolePermissions {
		if role != "pki_admin" && !slices.Contains(grants, permission) {
			roles = append(roles, role)
		}
	}
	require.Len(t, roles, len(rolePermissions)-2, "除管理员外应有且仅有一个角色授予 %s", permission)
	slices.Sort(roles)
	return roles
}

func (e *testEnv) authorizationMatrix(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	calls := e.certificateCalls(t, c)
	methods := pkiv1.File_iot_pki_v1_device_certificate_service_proto.Services().ByName("DeviceCertificateService").Methods()
	require.Len(t, calls, methods.Len(), "每个对外证书 RPC 都必须有可执行的请求")
	before := e.certificateCounts(t)
	for i := range methods.Len() {
		method := methods.Get(i)
		t.Run(string(method.Name()), func(t *testing.T) {
			call, ok := calls[method.Name()]
			require.True(t, ok, "缺少 %s 的权限矩阵", method.FullName())
			rule, ok := proto.GetExtension(method.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			require.True(t, ok)
			require.NotEmpty(t, rule.GetPermission())
			e.checkPermission(t, call, rule)
		})
	}
	require.Equal(t, before, e.certificateCounts(t))
	current, err := e.api.GetDeviceCertificate(e.clientContext(t, principal.ScopeAll),
		&pkiv1.GetDeviceCertificateRequest{Name: c.GetName()})
	require.NoError(t, err)
	require.True(t, proto.Equal(c, current), "拒绝请求后原证书必须保持不变")
}

func (e *testEnv) checkPermission(t *testing.T, call certificateCall, rule *commonv1.AuthRule) {
	other := idgen.NewString()
	missing := rolesWithout(t, rule.GetPermission())
	for _, tc := range []struct{ name, tenant string }{{"缺权同租户", e.tenant}, {"缺权跨租户", other}} {
		t.Run(tc.name, func(t *testing.T) {
			user := &principal.Principal{
				Type: principal.TypeUser, ID: e.actor, TenantID: tc.tenant, Roles: missing, DataScope: principal.ScopeAll,
			}
			call.reject(e.signed(t, e.gw, user), t, errorx.CodePermissionDenied, errorx.ReasonPermissionDenied)
		})
	}
	admin := []string{"pki_admin"}
	call.invisible(e.signed(t, e.gw, &principal.Principal{
		Type: principal.TypeUser, ID: e.actor, TenantID: other, Roles: admin, DataScope: principal.ScopeAll,
	}), t)
	call.invisible(e.signed(t, e.gw, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: e.tenant, Roles: admin, DataScope: principal.ScopeSelf,
	}), t)
	call.reject(t.Context(), t, errorx.CodeUnauthenticated, errorx.ReasonUnauthenticated)
	call.reject(e.backend(t), t, errorx.CodePermissionDenied, errorx.ReasonPermissionDenied)

	// 应用须同时通过令牌范围与角色检查。仅限用户的代生成即使二者齐全也要拒绝。
	app := &principal.Principal{
		Type: principal.TypeApp, ID: e.actor, TenantID: e.tenant, Roles: admin, DataScope: principal.ScopeAll,
		Scopes: []string{rule.GetPermission()},
	}
	if slices.Contains(rule.GetPrincipalTypes(), commonv1.PrincipalType_PRINCIPAL_TYPE_APP) {
		app.Roles = missing
		call.reject(e.signed(t, e.gw, app), t, errorx.CodePermissionDenied, errorx.ReasonPermissionDenied)
		app.Roles, app.Scopes = admin, nil
	}
	call.reject(e.signed(t, e.gw, app), t, errorx.CodePermissionDenied, errorx.ReasonPermissionDenied)
	if call.signing {
		delegated := &principal.Principal{
			Type: principal.TypeUser, ID: e.actor, TenantID: e.tenant, Roles: admin, DataScope: principal.ScopeAll,
			HomeTenantID: other, PlatformAdmin: true,
		}
		call.reject(e.signed(t, e.gw, delegated), t, errorx.CodePermissionDenied, errorx.ReasonPermissionDenied)
	}
}

type certificateCounts struct {
	certificates, requests, events int64
}

func (e *testEnv) certificateCounts(t *testing.T) certificateCounts {
	t.Helper()
	var c certificateCounts
	// 排除后台 CA 到期检查，只统计与证书变更同事务写入的审计和吊销事件。
	err := e.admin.QueryRow(t.Context(), `SELECT
  (SELECT count(*) FROM device_certificate),
  (SELECT count(*) FROM pki_request),
  (SELECT count(*) FROM mq_outbox WHERE subject LIKE 'audit.pki.certificate.%'
                                    OR subject = 'dom.pki.certificate.revoked')`).
		Scan(&c.certificates, &c.requests, &c.events)
	require.NoError(t, err)
	return c
}
