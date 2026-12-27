package management

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

// Store 在同一个 Valkey 上读取会话、租约并按租户保存断开请求的首次结果。
type Store struct {
	client *cache.Client
	reader *session.Reader
}

// NewStore 共享节点的 Valkey 客户端，调用方负责关闭。
func NewStore(client *cache.Client) *Store {
	return &Store{client: client, reader: session.NewReader(client)}
}

// Lookup 再次按不可变 ID 核对归属，避免同名重建设备看见旧会话。
func (s *Store) Lookup(ctx context.Context, d biz.Device) (admin.Session, error) {
	v, err := s.reader.Lookup(ctx, d.ProductKey, d.DeviceName)
	switch {
	case errors.Is(err, session.ErrNotFound):
		return admin.Session{}, admin.ErrDeviceSessionNotFound
	case err != nil:
		return admin.Session{}, admin.ErrUnavailable.WithCause(err)
	case !v.Matches(d.TenantID, d.DeviceID) || v.ProductID != d.ProductID:
		return admin.Session{}, admin.ErrDeviceSessionNotFound
	}
	return admin.Session{
		TenantID: v.TenantID, DeviceID: v.DeviceID, ProductKey: d.ProductKey, DeviceName: d.DeviceName,
		Node: v.Node, ConnectionID: v.ConnectionID, MQTTVersion: v.MQTTVersion,
		Epoch: v.Epoch, ConnectTime: v.ConnectTime,
	}, nil
}

// Alive 直接检查节点租约，索引尚未清理与租约仍有效是两种状态。
func (s *Store) Alive(ctx context.Context, node string) (bool, error) {
	lease, err := s.client.Get(ctx, "iot:node:"+node).Result()
	switch {
	case cache.IsNil(err):
		return false, nil
	case err != nil:
		return false, admin.ErrUnavailable.WithCause(cache.MapError(err))
	case lease == "reaped":
		return false, nil
	}
	value, ok := strings.CutPrefix(lease, "alive:")
	start, err := strconv.ParseInt(value, 10, 64)
	if !ok || err != nil || start <= 0 {
		return false, admin.ErrUnavailable
	}
	return true, nil
}
