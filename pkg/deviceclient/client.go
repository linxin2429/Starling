// Package deviceclient 为 connector 提供设备认证缓存，为 rule 提供设备目录的扫描、追赶与强复核。
//
// 认证时尚未取得租户，按全局唯一且永久保留的 productKey 与产品内唯一的 deviceName 查找。
// 调用方须先经 productclient 确认产品存在并做准入限速，再经 Cache 读取；不得将明文密钥写入会话或日志。
// 广播只使进程内条目失效，凭证吊销仍须由 connector 在登记会话时核对水位并主动复核在线会话。
package deviceclient

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Resolver 是认证缓存的权威读取端。实现必须遵守 ctx 的时限。
type Resolver interface {
	ResolveDeviceAuthContext(ctx context.Context, productKey, deviceName string) (*devicev1.DeviceAuthContext, error)
}

// Client 以调用方服务身份访问 device 内部方法。各服务只获得自己需要的权限。
type Client struct {
	rpc  devicev1.InternalServiceClient
	conn *grpc.ClientConn
}

var _ Resolver = (*Client)(nil)

// Dial 建立 device 内部连接，ts 应为当前调用方的服务令牌源。
func Dial(cfg grpcx.ClientConfig, ts grpcx.TokenSource, opts ...grpc.DialOption) (*Client, error) {
	if ts == nil {
		return nil, errors.New("deviceclient: 必须提供服务身份令牌源")
	}
	conn, err := grpcx.Dial(cfg, ts, opts...)
	if err != nil {
		return nil, fmt.Errorf("deviceclient: 连接设备服务: %w", err)
	}
	return &Client{rpc: devicev1.NewInternalServiceClient(conn), conn: conn}, nil
}

// Close 关闭 Dial 创建的连接，可直接传给 app.OnStop。
func (c *Client) Close(context.Context) error {
	if c.conn == nil {
		return nil
	}
	if err := c.conn.Close(); err != nil {
		return fmt.Errorf("deviceclient: 关闭连接: %w", err)
	}
	return nil
}

// ResolveDeviceAuthContext 以本服务身份读取认证上下文。密钥不得离开 connector 进程。
func (c *Client) ResolveDeviceAuthContext(ctx context.Context, productKey, deviceName string,
) (*devicev1.DeviceAuthContext, error) {
	// 禁止旧调用链显式传入的主体头在服务令牌之前出现。
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		md.Delete(grpcx.HeaderPrincipal)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	ctx, cancel := context.WithTimeout(principal.WithToken(ctx, ""), time.Second)
	defer cancel()
	resp, err := c.rpc.ResolveDeviceAuthContext(ctx, &devicev1.ResolveDeviceAuthContextRequest{
		ProductKey: productKey, DeviceName: deviceName,
	})
	if err != nil {
		return nil, safeError(err)
	}
	return resp, nil
}

// safeError 仅透出用于判定的错误分类，不保留下游原文、元数据及底层错误中可能夹带的认证材料。
func safeError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	e := errorx.From(err)
	return errorx.New(e.Code(), e.Reason(), "读取设备认证上下文失败").WithDomain(e.Domain())
}
