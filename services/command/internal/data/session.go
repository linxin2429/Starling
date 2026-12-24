package data

import (
	"context"
	"errors"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Sessions 是会话注册表的只读适配器。
type Sessions struct{ reader *session.Reader }

// NewSessions 创建使用共享时钟的读取器。
func NewSessions(c *cache.Client, clk clock.Clock) *Sessions {
	return &Sessions{reader: session.NewReaderWithClock(c, clk)}
}

// Lookup 拒绝已删除设备同名重建后的会话，找不到或归属不符按离线处理。
func (s *Sessions) Lookup(ctx context.Context, c biz.Command) (biz.Session, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	entry, err := s.reader.Lookup(ctx, c.ProductKey, c.DeviceName)
	if errors.Is(err, session.ErrNotFound) {
		return biz.Session{}, nil
	}
	if err != nil {
		return biz.Session{}, err
	}
	if !entry.Matches(c.TenantID, c.DeviceID) || entry.ProductID != c.ProductID {
		return biz.Session{}, nil
	}
	return biz.Session{
		Node: entry.Node, ConnectionID: entry.ConnectionID, Epoch: entry.Epoch, Connected: entry.ConnectTime,
	}, nil
}

// Nodes 返回当前可接受广播的节点。
func (s *Sessions) Nodes(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	return s.reader.Nodes(ctx)
}
