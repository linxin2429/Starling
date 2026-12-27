package data

import (
	"context"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type visibilityKey struct {
	device     biz.Key
	scope      [32]byte
	generation uint64
}

// Devices 为设备数据权限检查提供短期缓存。权限广播提升租户代号，避免旧的在途查询重新填入缓存。
type Devices struct {
	client      devicev1.InternalServiceClient
	cache       *cache.Local[visibilityKey, biz.Device]
	permissions iamclient.VersionObserver
	mu          sync.Mutex
	generations map[uuid.UUID]uint64
	baseline    uint64
	sequence    uint64
}

// NewDevices 按租户、范围摘要、设备缓存十秒。
func NewDevices(client devicev1.InternalServiceClient, az iamclient.VersionObserver, reg prometheus.Registerer,
	clk clock.Clock,
) (*Devices, error) {
	local, err := cache.NewLocal[visibilityKey, biz.Device](cache.LocalOptions{
		Name: "command_device", MaxSize: 20000, TTL: 10 * time.Second, Clock: clk, Registerer: reg,
	})
	if err != nil {
		return nil, err
	}
	return &Devices{client: client, permissions: az, cache: local, generations: make(map[uuid.UUID]uint64)}, nil
}

// Close 停止缓存后台任务。
func (d *Devices) Close(context.Context) error { d.cache.Close(); return nil }

func (d *Devices) generation(id uuid.UUID) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return max(d.baseline, d.generations[id])
}

// ObserveVersionBounded 同时使该租户所有设备可见性缓存失效。
func (d *Devices) ObserveVersionBounded(tenant string, version, jump int64) bool {
	id, err := idgen.Parse(tenant)
	if err != nil {
		return false
	}
	d.mu.Lock()
	d.sequence++
	d.generations[id] = d.sequence
	if len(d.generations) > 20000 {
		clear(d.generations)
		d.baseline = d.sequence
	}
	d.mu.Unlock()
	return d.permissions.ObserveVersionBounded(tenant, version, jump)
}

// Purge 在权限广播连接重建后清除角色和设备可见性。
func (d *Devices) Purge() {
	d.mu.Lock()
	d.sequence++
	d.baseline = d.sequence
	clear(d.generations)
	d.mu.Unlock()
	d.cache.InvalidateAll()
	d.permissions.Purge()
}

// Resolve 将主体范围交给 device 展开并核实设备，不可见的目标不会被缓存。
func (d *Devices) Resolve(ctx context.Context, p *principal.Principal, k biz.Key) (biz.Device, error) {
	if p == nil || p.TenantID != k.TenantID.String() {
		return biz.Device{}, biz.ErrDenied
	}
	scope := &devicev1.TargetScope{
		DataScope: iamv1.DataScope(p.DataScope), DepartmentIds: p.OrgIDs, Creator: p.Type.String() + ":" + p.ID,
	}
	bytes, err := proto.MarshalOptions{Deterministic: true}.Marshal(scope)
	if err != nil {
		return biz.Device{}, biz.ErrUnavailable.WithCause(err)
	}
	key := visibilityKey{device: k, scope: sha256.Sum256(bytes), generation: d.generation(k.TenantID)}
	device, err := d.cache.GetOrLoad(ctx, key, func(ctx context.Context, _ visibilityKey) (biz.Device, error) {
		return d.fetch(ctx, k, scope)
	})
	if d.generation(k.TenantID) != key.generation {
		return biz.Device{}, biz.ErrUnavailable
	}
	return device, err
}

func (d *Devices) fetch(ctx context.Context, k biz.Key, scope *devicev1.TargetScope) (biz.Device, error) {
	ctx, cancel := context.WithTimeout(principal.WithToken(ctx, ""), 5*time.Second)
	defer cancel()
	list := &devicev1.DeviceIdList{DeviceIds: []string{k.ID.String()}}
	resp, err := d.client.ResolveDeviceTargets(ctx, &devicev1.ResolveDeviceTargetsRequest{
		TenantId: k.TenantID.String(), Scope: scope, PageSize: 1,
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: list},
	})
	missing := biz.ErrDeviceNotFound.WithMetadata("device", "devices/"+k.ID.String())
	if err != nil {
		switch {
		case errorx.IsReason(err, errorx.ReasonRateLimited):
			return biz.Device{}, err
		case errorx.IsCode(err, errorx.CodeNotFound):
			return biz.Device{}, missing
		default:
			return biz.Device{}, biz.ErrUnavailable.WithCause(err)
		}
	}
	targets := resp.GetTargets()
	if len(targets) != 1 || targets[0].GetDeviceId() != k.ID.String() {
		return biz.Device{}, missing
	}
	product, err := idgen.Parse(targets[0].GetProductId())
	if err != nil || product == uuid.Nil || targets[0].GetDeviceName() == "" {
		return biz.Device{}, biz.ErrUnavailable
	}
	return biz.Device{ProductID: product, Name: targets[0].GetDeviceName()}, nil
}
