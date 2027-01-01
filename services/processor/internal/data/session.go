package data

import (
	"context"
	"errors"

	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// Sessions 只查询注册表。按产品与设备名获得的会话归属交由到期判定复核。
type Sessions struct {
	reader  *session.Reader
	circuit *Circuit
}

// NewSessions 构造共享 Valkey 熔断的只读会话端口。
func NewSessions(reader *session.Reader, circuit *Circuit) *Sessions {
	return &Sessions{reader: reader, circuit: circuit}
}

// Lookup 区分连接失败与个别会话数据损坏。单条异常不能使其他设备跳过防抖。
func (s *Sessions) Lookup(ctx context.Context, devices []biz.DeviceRef) ([]biz.SessionResult, error) {
	done, err := s.circuit.allow()
	if err != nil {
		return nil, err
	}
	keys := make([]session.DeviceKey, len(devices))
	for i, d := range devices {
		keys[i] = session.DeviceKey(d)
	}
	rows, err := s.reader.LookupMany(ctx, keys)
	if err != nil && !errors.Is(err, session.ErrInvalidSession) {
		done(err)
		return nil, err
	}
	done(nil)
	res := make([]biz.SessionResult, len(rows))
	for i := range rows {
		row := &rows[i]
		res[i] = biz.SessionResult{
			Found: row.Found, Err: row.Err, TenantID: row.Session.TenantID,
			DeviceID: row.Session.DeviceID, Epoch: row.Session.Epoch, Node: row.Session.Node,
			ConnectTime: row.Session.ConnectTime,
		}
	}
	return res, nil
}

// Nodes 读取一次节点索引，返回租约尚未到期的节点。
func (s *Sessions) Nodes(ctx context.Context) ([]string, error) {
	done, err := s.circuit.allow()
	if err != nil {
		return nil, err
	}
	nodes, err := s.reader.Nodes(ctx)
	done(err)
	return nodes, err
}
