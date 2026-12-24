package deviceauth

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/auth"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type products struct {
	current, next   *productv1.ProductConfig
	err, refreshErr error
	rechecks        int
}

func (p *products) Config(context.Context, productclient.Key) (*productv1.ProductConfig, error) {
	return p.current, p.err
}

func (p *products) Recheck(context.Context, productclient.Key) (*productv1.ProductConfig, bool, error) {
	p.rechecks++
	return p.next, p.next != nil, p.refreshErr
}

type devices struct {
	current         *devicev1.DeviceAuthContext
	err             error
	calls, rechecks int
}

func (d *devices) Cached(string, string, ...deviceclient.ReadOption) bool { return d.current != nil }

func (d *devices) AuthContext(context.Context, string, string, ...deviceclient.ReadOption) (deviceclient.Entry, error) {
	d.calls++
	return deviceclient.Entry{Context: d.current}, d.err
}

func (d *devices) Recheck(context.Context, string, string, ...deviceclient.ReadOption) (deviceclient.Entry, error) {
	d.rechecks++
	return deviceclient.Entry{Context: d.current}, d.err
}

func setup(t *testing.T) (*Source, *products, *devices, biz.Device) {
	t.Helper()
	k, err := biz.ParseKey("a1B2c3D4e5F.dev-0001")
	require.NoError(t, err)
	dev := biz.Device{
		Key: k, TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(), Revision: 18, CredentialRevision: 7, Gateway: true,
	}
	p := &products{current: &productv1.ProductConfig{
		TenantId: dev.TenantID.String(), ProductId: dev.ProductID.String(), ProductKey: k.ProductKey,
		NodeType: productv1.NodeType_NODE_TYPE_GATEWAY, Runtime: &productv1.RuntimeConfig{DebugEnabled: true},
		Access: &productv1.AccessConfig{AuthTypes: []productv1.AuthType{
			productv1.AuthType_AUTH_TYPE_DEVICE_SECRET, productv1.AuthType_AUTH_TYPE_X509,
		}},
	}}

	d := &devices{current: &devicev1.DeviceAuthContext{
		DeviceId: dev.DeviceID.String(), TenantId: p.current.GetTenantId(), ProductId: p.current.GetProductId(),
		DeviceSecret: idgen.Compact(idgen.New()), Revision: dev.Revision, CredentialRevision: dev.CredentialRevision,
	}}
	return &Source{Products: p, Devices: d, Log: telemetry.NewLogger(slog.New(slog.DiscardHandler), clock.Real())}, p, d, dev
}

func TestDeviceAndProductIdentity(t *testing.T) {
	s, p, d, dev := setup(t)
	ctx := t.Context()
	require.True(t, s.Cached(dev.Key, auth.Read{}))
	r, result := s.Resolve(ctx, dev.Key, auth.Read{})
	require.Equal(t, biz.Accepted, result)
	require.Equal(t, dev, r.Device)
	require.Equal(t, []byte(d.current.GetDeviceSecret()), r.Secret)
	require.Equal(t, devicesign.DefaultMaxTTL, r.PasswordTTL)
	require.True(t, r.Direct && r.Debug && r.AllowSecret && r.AllowCertificate)

	p.current.NodeType = productv1.NodeType(99)
	r, result = s.Resolve(ctx, dev.Key, auth.Read{})
	require.Equal(t, biz.Accepted, result)
	require.False(t, r.Direct, "未知节点类型不得开放直连")

	p.current.Access.PasswordMaxTtl = durationpb.New(time.Hour)
	p.current.NodeType = productv1.NodeType_NODE_TYPE_SUB_DEVICE
	d.current.Disabled = true
	r, result = s.Resolve(ctx, dev.Key, auth.Read{WithoutSecret: true, Recheck: true})
	require.Equal(t, biz.Accepted, result)
	require.False(t, r.Direct)
	require.True(t, r.Disabled)
	require.Empty(t, r.Secret)
	require.Equal(t, time.Hour, r.PasswordTTL)
	require.Equal(t, 1, d.rechecks)
	p.current.Access.PasswordMaxTtl = durationpb.New(-time.Second)
	_, result = s.Resolve(ctx, dev.Key, auth.Read{})
	require.Equal(t, biz.DependencyUnavailable, result)
	p.current.Access.PasswordMaxTtl = nil
	d.current.ProductId = idgen.New().String()
	_, result = s.Resolve(ctx, dev.Key, auth.Read{})
	require.Equal(t, biz.DependencyUnavailable, result)
	d.current.ProductId = p.current.GetProductId()
	d.current.DeviceId = "invalid"
	_, result = s.Resolve(ctx, dev.Key, auth.Read{})
	require.Equal(t, biz.DependencyUnavailable, result)
}

func TestPartialDependencyFailure(t *testing.T) {
	s, p, d, dev := setup(t)
	resolve := func() biz.Result {
		_, got := s.Resolve(t.Context(), dev.Key, auth.Read{})
		return got
	}
	p.err = errorx.NotFound(productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND.Reason(), "产品不存在")
	require.Equal(t, biz.AuthFailed, resolve())
	p.err = errors.New("产品配置读取失败")
	require.Equal(t, biz.DependencyUnavailable, resolve())
	require.Zero(t, d.calls)
	p.err = nil
	d.err = errorx.NotFound(devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_FOUND.Reason(), "设备不存在")
	require.Equal(t, biz.AuthFailed, resolve())
	d.err = errors.New("设备读取失败")
	require.Equal(t, biz.DependencyUnavailable, resolve())
	require.Equal(t, 2, d.calls)
}

func TestCustomACLRefresh(t *testing.T) {
	s, p, _, dev := setup(t)
	ctx := t.Context()
	base := "/a1B2c3D4e5F/dev-0001/user/"
	p.current.TopicClasses = []*productv1.TopicClass{
		{Path: "up", Access: productv1.TopicClass_ACCESS_PUB},
		{Path: "down/+", Access: productv1.TopicClass_ACCESS_SUB},
		{Path: "both", Access: productv1.TopicClass_ACCESS_ALL},
		{Path: "invalid"},
	}
	require.True(t, s.Allowed(ctx, dev, "/sys/a1B2c3D4e5F/dev-0001/thing/event/property/post", true))
	require.False(t, s.Allowed(ctx, dev, "/a1B2c3D4e5F/other/user/both", true))
	require.True(t, s.Allowed(ctx, dev, base+"up", true))
	require.True(t, s.Allowed(ctx, dev, base+"down/+", false))
	require.True(t, s.Allowed(ctx, dev, base+"both", true))
	require.Zero(t, p.rechecks)
	require.False(t, s.Allowed(ctx, dev, base+"invalid", true))
	require.False(t, s.Allowed(ctx, dev, base+"up", false))
	require.Equal(t, 2, p.rechecks)

	p.next = &productv1.ProductConfig{
		TenantId: dev.TenantID.String(), ProductId: dev.ProductID.String(), ProductKey: dev.ProductKey,
		TopicClasses: []*productv1.TopicClass{{Path: "up", Access: productv1.TopicClass_ACCESS_ALL}},
	}
	require.True(t, s.Allowed(ctx, dev, base+"up", false))
	p.next.TenantId = idgen.New().String()
	require.False(t, s.Allowed(ctx, dev, base+"up", false))
	p.refreshErr = errors.New("刷新失败")
	require.False(t, s.Allowed(ctx, dev, base+"up", false))
	p.current.ProductId = idgen.New().String()
	require.False(t, s.Allowed(ctx, dev, base+"up", true))
	p.err = errors.New("产品配置读取失败")
	require.False(t, s.Allowed(ctx, dev, base+"up", true))
}
