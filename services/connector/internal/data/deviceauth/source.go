// Package deviceauth 将 product 与 device 的缓存应答转换成接入领域对象。
// 来自设备的 productKey 在访问 device 前必须由 product 确认。
package deviceauth

import (
	"context"
	"slices"
	"strings"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/auth"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Products 是产品上下文和类权限缓存端口。
type Products interface {
	Config(ctx context.Context, key productclient.Key) (*productv1.ProductConfig, error)
	Recheck(ctx context.Context, key productclient.Key) (*productv1.ProductConfig, bool, error)
}

// Devices 是带权威读取起始时间的认证上下文缓存端口。
type Devices interface {
	Cached(productKey, deviceName string, opts ...deviceclient.ReadOption) bool
	AuthContext(ctx context.Context, productKey, deviceName string, opts ...deviceclient.ReadOption,
	) (deviceclient.Entry, error)
	Recheck(ctx context.Context, productKey, deviceName string, opts ...deviceclient.ReadOption,
	) (deviceclient.Entry, error)
}

// Source 为初次认证、主动复核和报文级 ACL 共享同一组有界缓存。
type Source struct {
	Products Products
	Devices  Devices
	Log      *telemetry.Logger
}

func options(read auth.Read) []deviceclient.ReadOption {
	opts := []deviceclient.ReadOption{deviceclient.LoadedAfter(read.After)}
	if read.WithoutSecret {
		opts = append(opts, deviceclient.WithoutSecret())
	}
	return opts
}

// Cached 负缓存同样可避免一次设备回源。
func (s *Source) Cached(k biz.Key, read auth.Read) bool {
	return s.Devices.Cached(k.ProductKey, k.DeviceName, options(read)...)
}

// Resolve 核对两个服务返回的身份，避免旧产品或同名设备错误复用。
func (s *Source) Resolve(ctx context.Context, k biz.Key, read auth.Read) (auth.Record, biz.Result) {
	product, err := s.Products.Config(ctx, productclient.ByProductKey(k.ProductKey))
	if err != nil {
		if errorx.IsReasonOf(err, productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND) {
			return auth.Record{}, biz.AuthFailed
		}
		s.Log.Failure(ctx, "product", err)
		return auth.Record{}, biz.DependencyUnavailable
	}
	load := s.Devices.AuthContext
	if read.Recheck {
		load = s.Devices.Recheck
	}
	entry, err := load(ctx, k.ProductKey, k.DeviceName, options(read)...)
	if err != nil {
		if errorx.IsReasonOf(err, devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_FOUND) {
			return auth.Record{}, biz.AuthFailed
		}
		s.Log.Failure(ctx, "device", err)
		return auth.Record{}, biz.DependencyUnavailable
	}
	return record(k, product, entry.Context, read.WithoutSecret)
}

func record(k biz.Key, p *productv1.ProductConfig, device *devicev1.DeviceAuthContext, withoutSecret bool,
) (auth.Record, biz.Result) {
	if p.GetProductKey() != k.ProductKey || p.GetProductId() != device.GetProductId() ||
		p.GetTenantId() != device.GetTenantId() ||
		device.GetRevision() <= 0 || device.GetCredentialRevision() <= 0 {
		return auth.Record{}, biz.DependencyUnavailable
	}
	tenant, errT := idgen.Parse(device.GetTenantId())
	product, errP := idgen.Parse(device.GetProductId())
	id, errD := idgen.Parse(device.GetDeviceId())
	if errT != nil || errP != nil || errD != nil {
		return auth.Record{}, biz.DependencyUnavailable
	}
	d := biz.Device{
		Key: k, TenantID: tenant, ProductID: product, DeviceID: id, Revision: device.GetRevision(),
		CredentialRevision: device.GetCredentialRevision(),
		Gateway:            p.GetNodeType() == productv1.NodeType_NODE_TYPE_GATEWAY,
	}
	methods := p.GetAccess().GetAuthTypes()
	r := auth.Record{
		Device: d, Disabled: device.GetDisabled(),
		Direct:           d.Gateway || p.GetNodeType() == productv1.NodeType_NODE_TYPE_DIRECT,
		AllowSecret:      slices.Contains(methods, productv1.AuthType_AUTH_TYPE_DEVICE_SECRET),
		AllowCertificate: slices.Contains(methods, productv1.AuthType_AUTH_TYPE_X509),
		Debug:            p.GetRuntime().GetDebugEnabled(), PasswordTTL: p.GetAccess().GetPasswordMaxTtl().AsDuration(),
	}
	if r.PasswordTTL == 0 {
		r.PasswordTTL = devicesign.DefaultMaxTTL
	}
	if r.PasswordTTL < 0 || r.PasswordTTL > devicesign.MaxMaxTTL {
		return auth.Record{}, biz.DependencyUnavailable
	}
	if !withoutSecret {
		r.Secret = []byte(device.GetDeviceSecret())
	}
	return r, biz.Accepted
}

// Allowed 系统主题无需访问远端。自定义主题只对本机命名空间查询，未命中时限速回源一次。
func (s *Source) Allowed(ctx context.Context, d biz.Device, name string, publish bool) bool {
	acl := topic.ACL{ProductKey: d.ProductKey, DeviceName: d.DeviceName, Gateway: d.Gateway}
	check := func() bool {
		if publish {
			_, ok := acl.CanPublish(name)
			return ok
		}
		return acl.CanSubscribe(name)
	}
	if !strings.HasPrefix(name, "/"+d.ProductKey+"/"+d.DeviceName+"/user/") {
		return check()
	}
	k := productclient.ByProductKey(d.ProductKey)
	cfg, err := s.Products.Config(ctx, k)
	if err != nil {
		s.Log.Failure(ctx, "product_acl", err)
		return false
	}
	if !classes(d, cfg, &acl) {
		return false
	}
	if check() {
		return true
	}
	cfg, changed, err := s.Products.Recheck(ctx, k)
	if err != nil {
		s.Log.Failure(ctx, "product_acl_recheck", err)
		return false
	}
	return changed && classes(d, cfg, &acl) && check()
}

func classes(d biz.Device, cfg *productv1.ProductConfig, acl *topic.ACL) bool {
	if cfg.GetTenantId() != d.TenantID.String() || cfg.GetProductId() != d.ProductID.String() ||
		cfg.GetProductKey() != d.ProductKey {
		return false
	}
	list := cfg.GetTopicClasses()
	acl.Classes = make([]topic.Class, 0, len(list))
	for _, c := range list {
		access := topic.AccessAll
		switch c.GetAccess() {
		case productv1.TopicClass_ACCESS_PUB:
			access = topic.AccessPub
		case productv1.TopicClass_ACCESS_SUB:
			access = topic.AccessSub
		case productv1.TopicClass_ACCESS_ALL:
		default:
			continue
		}
		acl.Classes = append(acl.Classes, topic.Class{Path: c.GetPath(), Access: access})
	}
	return true
}
