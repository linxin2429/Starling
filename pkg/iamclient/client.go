// Package iamclient 是各服务调用 iam 内部接口与订阅 iam 缓存失效广播的统一客户端（iam 设计第 9.2 节、ADR-0026 / ADR-0027）：
//
//   - Client：iam InternalService 客户端。调用前清除上游主体令牌，一律以本服务身份调用；令牌受众为
//     iam 专用的 iot-internal-iam（NewTokenSource）。实现 authz.RoleProvider；
//   - OrgExpander：部门展开（「本部门及下级」的数据范围过滤），按 (租户, 部门集合) 缓存并记录 org_tree_version；
//   - QuotaCache：有效限额缓存，同一租户合并回源，Peek 异步批查。
//   - Broadcast：权限、应用和租户变更的 core 订阅广播（每个副本各收一份，无队列组），
//     NATS 重连与 slow consumer 时重置本地缓存（MQ-19 受控例外）。
//
// 典型装配（省略错误处理）：
//
//	tokens, err := iamclient.NewTokenSource(keys, cfg.PrincipalToken, "device", clk, idgen.V7{})
//	iam, err := iamclient.Dial(cfg.IAM, tokens)
//	a.OnStop("iam", iam.Close)
//	az := authz.New(iam, authz.WithMetrics(m))
//	exp := iamclient.NewOrgExpander(iam)
//	limits, err := iamclient.NewQuotaCache(iam, iamclient.QuotaCacheOptions{
//		Keys: []string{quota.DevicesPerTenant}, Clock: clk, Registerer: a.Metrics(),
//	})
//	bc, err := iamclient.NewBroadcast(conn, logger, []iamclient.Handler{
//		iamclient.NewPermissionHandler(az, exp, cfg.Broadcast.MaxVersionJump),
//		limits,
//	}, iamclient.WithRegisterer(a.Metrics()))
//	a.Add(limits, bc)
package iamclient

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// NewTokenSource 创建调用 iam 用的服务身份令牌源：沿用 cfg 的签发方、有效期与时钟偏差，受众固定为
// authn.AudienceInternalIAM。keys 为本服务自己的内部令牌签名密钥集（kid 与服务名绑定，ADR-0027）。
func NewTokenSource(keys *authn.KeySet, cfg authn.PrincipalTokenConfig, service string, clk clock.Clock,
	ids idgen.Generator,
) (*authn.ServiceTokenSource, error) {
	cfg.Audience = authn.AudienceInternalIAM
	issuer, err := authn.NewPrincipalTokenIssuer(cfg, keys, clk, ids)
	if err != nil {
		return nil, fmt.Errorf("iamclient: 创建令牌签发器: %w", err)
	}
	ts, err := authn.NewServiceTokenSource(issuer, service, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return nil, fmt.Errorf("iamclient: 创建服务身份令牌源: %w", err)
	}
	return ts, nil
}

// Client 是 iam InternalService 客户端，可并发使用。
type Client struct {
	rpc    iamv1.InternalServiceClient
	clk    clock.Clock
	conn   *grpc.ClientConn // Dial 创建时非 nil，由 Close 关闭
	grants grantBackoff
}

var _ authz.RoleProvider = (*Client)(nil)

// Dial 连接 iam。tokens 必须是 NewTokenSource 创建的服务身份令牌源（受众 iot-internal-iam）。
func Dial(cfg grpcx.ClientConfig, tokens grpcx.TokenSource, opts ...grpc.DialOption) (*Client, error) {
	if tokens == nil {
		return nil, errors.New("iamclient: 必须提供服务身份令牌源")
	}
	conn, err := grpcx.Dial(cfg, tokens, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{rpc: iamv1.NewInternalServiceClient(conn), clk: clock.Real(), conn: conn}, nil
}

// New 用已有连接创建客户端（连接须经 grpcx.Dial 创建并配置服务身份令牌源）；Close 不关闭该连接。
func New(conn grpc.ClientConnInterface) *Client {
	return &Client{rpc: iamv1.NewInternalServiceClient(conn), clk: clock.Real()}
}

// Close 关闭 Dial 创建的连接；签名与 app.OnStop 的清理函数一致。
func (c *Client) Close(context.Context) error {
	if c.conn == nil {
		return nil
	}
	if err := c.conn.Close(); err != nil {
		return fmt.Errorf("iamclient: 关闭连接: %w", err)
	}
	return nil
}

// asService 清除上游主体令牌：grpcx 出站时优先透传上游令牌，清除后改用服务身份令牌（ADR-0027）。
func asService(ctx context.Context) context.Context { return principal.WithToken(ctx, "") }

// RolePermissions 实现 authz.RoleProvider：返回角色的权限模式与租户当前权限版本。
// 角色不存在时 iam 返回 ROLE_NOT_FOUND（NOT_FOUND 类），authz 按无权限处理。
func (c *Client) RolePermissions(ctx context.Context, tenantID, role string) (authz.Grant, error) {
	resp, err := c.rpc.ResolveRolePermissions(asService(ctx), &iamv1.ResolveRolePermissionsRequest{
		TenantId: tenantID, Role: role,
	})
	if err != nil {
		return authz.Grant{}, err
	}
	return authz.Grant{Permissions: resp.GetPermissions(), Version: resp.GetPermVersion()}, nil
}

// ExpandDepartments 把部门展开为「自身 + 全部下级」，返回部门 ID 集合与租户当前部门树版本（不经缓存）。
func (c *Client) ExpandDepartments(ctx context.Context, tenantID string, departmentIDs []string,
) ([]string, int64, error) {
	resp, err := c.rpc.ExpandDepartments(asService(ctx), &iamv1.ExpandDepartmentsRequest{
		TenantId: tenantID, DepartmentIds: departmentIDs,
	})
	if err != nil {
		return nil, 0, err
	}
	return resp.GetDepartmentIds(), resp.GetOrgTreeVersion(), nil
}
