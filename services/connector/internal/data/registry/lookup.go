package registry

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// LookupMany 批量读取完整会话。整批不可用时返回 nil；单条受损时保留其余有效结果。
func (r *Registry) LookupMany(ctx context.Context, keys []biz.Key) ([]biz.Lookup, error) {
	request := make([]session.DeviceKey, len(keys))
	for i, k := range keys {
		request[i] = session.DeviceKey{ProductKey: k.ProductKey, DeviceName: k.DeviceName}
	}
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	rows, err := r.reader.LookupMany(ctx, request)
	if rows == nil || len(rows) != len(keys) {
		return nil, err
	}
	results := make([]biz.Lookup, len(rows))
	for i := range keys {
		row := &rows[i]
		s := row.Session
		results[i] = biz.Lookup{Found: row.Found, Err: row.Err, Session: biz.Session{
			Device: biz.Device{
				Key: keys[i], TenantID: s.TenantID, ProductID: s.ProductID,
				DeviceID: s.DeviceID, Revision: s.Revision,
			},
			Epoch: s.Epoch, Node: s.Node, ConnectTime: s.ConnectTime, MQTTVersion: s.MQTTVersion,
		}}
		if row.Found && s.ConnectionID != results[i].Session.ConnectionID() {
			results[i].Found = false
			results[i].Err = fmt.Errorf("%w: 连接 ID 与会话代次不符", session.ErrInvalidSession)
			if err == nil {
				err = results[i].Err
			}
		}
	}
	return results, err
}

// Mismatches 只为对账读取节点和 epoch，避免逐个回传、解码所有字段。
func (r *Registry) Mismatches(ctx context.Context, local []biz.Session) ([]biz.Session, error) {
	if len(local) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	pipe := r.client.Pipeline()
	cmds := make([]*redis.SliceCmd, len(local))
	for i := range local {
		s := &local[i]
		cmds[i] = pipe.HMGet(ctx, key(s.Key), "epoch", "node")
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("registry: 对账读取: %w", err)
	}
	var list []biz.Session
	for i, cmd := range cmds {
		fields := cmd.Val()
		if len(fields) != 2 || fields[0] != strconv.FormatInt(local[i].Epoch, 10) || fields[1] != local[i].Node {
			list = append(list, local[i])
		}
	}
	return list, nil
}

// Nodes 按租约有效期查询当前正在服务的节点。
func (r *Registry) Nodes(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	return r.reader.Nodes(ctx)
}
