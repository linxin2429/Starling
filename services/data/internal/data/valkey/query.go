// Package valkey 提供设备最新值的存储适配。
package valkey

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/data/queryvalue"
)

// Snapshots 仅使用只读句柄，不进行回填或续期。
type Snapshots struct{ Reader *latest.Reader }

// Get 单设备按属性读取，批量时使用一次跨槽 pipeline，过滤由用例按产品目录执行。
func (s Snapshots) Get(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, properties []string) (
	map[uuid.UUID]query.Snapshot, error,
) {
	var rows map[uuid.UUID]latest.Snapshot
	if len(ids) == 1 {
		row, err := s.Reader.Get(ctx, tenant, ids[0], properties)
		if err != nil {
			return nil, fmt.Errorf("读取最新值: %w", err)
		}
		rows = map[uuid.UUID]latest.Snapshot{ids[0]: row}
	} else {
		all, err := s.Reader.GetMany(ctx, tenant, ids)
		if err != nil {
			return nil, fmt.Errorf("批量读取最新值: %w", err)
		}
		rows = all
	}
	out := make(map[uuid.UUID]query.Snapshot, len(rows))
	for id, row := range rows {
		values, err := queryvalue.Samples(row.Values)
		if err != nil {
			return nil, err
		}
		out[id] = query.Snapshot{Complete: row.Complete, Values: values}
	}
	return out, nil
}
