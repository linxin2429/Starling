package usage

import (
	"context"
	"math"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Snapshot 是一个租户的五项用量。Connections 为采样时刻未过期的连接数，Daily 为指定日的累计。
type Snapshot struct {
	Connections int64
	Daily       Daily
}

// Reader 通过非事务管道只读访问 Valkey，支持多租户跨槽读取。客户端由调用方关闭。
type Reader struct{ client *cache.Client }

// NewReader 创建用量读取器。所需命令为 TIME 和两个用量前缀上的 HVALS。
func NewReader(client *cache.Client) *Reader { return &Reader{client: client} }

// Read 按页读取至多 100 个租户。at 通常取采样边界减 1 毫秒，只用于选择 UTC 日。
// 键不存在按零返回。任一命令失败、数值损坏或合计溢出时整页失败，调用方不得补零。
func (r *Reader) Read(ctx context.Context, tenants []uuid.UUID, at time.Time) (map[uuid.UUID]Snapshot, error) {
	return r.read(ctx, tenants, at, true)
}

// ReadDaily 供日结算重读累计，仅查询 processor 的键，不受节点连接数据损坏的影响。
func (r *Reader) ReadDaily(ctx context.Context, tenants []uuid.UUID, at time.Time) (map[uuid.UUID]Daily, error) {
	samples, err := r.read(ctx, tenants, at, false)
	if err != nil {
		return nil, err
	}
	daily := make(map[uuid.UUID]Daily, len(samples))
	for id, row := range samples {
		daily[id] = row.Daily
	}
	return daily, nil
}

func validatePage(tenants []uuid.UUID, at time.Time) error {
	if len(tenants) < 1 || len(tenants) > 100 {
		return errorx.InvalidField("tenant_ids", "每页需要 1 至 100 个租户")
	}
	if at.IsZero() || at.UTC().Year() < 1 || at.UTC().Year() > 9999 {
		return errorx.InvalidField("at", "需要有效的 UTC 采样日期")
	}
	return nil
}

type commands struct {
	daily, connections *redis.StringSliceCmd
}

func (r *Reader) read(ctx context.Context, tenants []uuid.UUID, at time.Time,
	connections bool,
) (map[uuid.UUID]Snapshot, error) {
	if err := validatePage(tenants, at); err != nil {
		return nil, err
	}
	pipe := r.client.Pipeline()
	var now *redis.TimeCmd
	if connections {
		// 到期时间由 connector 按 Valkey TIME 写入。用同一时钟判断，避免采样节点时钟偏移。
		now = pipe.Time(ctx)
	}
	batch := make(map[uuid.UUID]commands, len(tenants))
	for _, tenant := range tenants {
		if _, exists := batch[tenant]; tenant == uuid.Nil() || exists {
			return nil, errorx.InvalidField("tenant_ids", "租户 ID 必须非空且互异")
		}
		row := commands{daily: pipe.HVals(ctx, DailyKey(tenant, at))}
		if connections {
			row.connections = pipe.HVals(ctx, ConnectionKey(tenant))
		}
		batch[tenant] = row
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, cache.MapError(err)
	}
	result := make(map[uuid.UUID]Snapshot, len(batch))
	for id, row := range batch {
		var s Snapshot
		if err := s.sumDaily(row.daily.Val()); err != nil {
			return nil, err
		}
		if connections {
			if err := s.sumConnections(row.connections.Val(), now.Val().UnixMilli()); err != nil {
				return nil, err
			}
		}
		result[id] = s
	}
	return result, nil
}

func (s *Snapshot) sumDaily(values []string) error {
	for _, raw := range values {
		d, err := DecodeDaily(raw)
		if err != nil {
			return err
		}
		if !add(&s.Daily.Messages, d.Messages) || !add(&s.Daily.Bytes, d.Bytes) ||
			!add(&s.Daily.Points, d.Points) || !add(&s.Daily.Rejected, d.Rejected) {
			return errorx.Internal(errorx.ReasonInternal, "日累计合计溢出")
		}
	}
	return nil
}

func (s *Snapshot) sumConnections(values []string, nowMS int64) error {
	for _, raw := range values {
		c, err := DecodeConnection(raw)
		if err != nil {
			return err
		}
		if c.ExpiresMS > nowMS && !add(&s.Connections, c.Count) {
			return errorx.Internal(errorx.ReasonInternal, "连接数合计溢出")
		}
	}
	return nil
}

func add(total *int64, n int64) bool {
	if n > math.MaxInt64-*total {
		return false
	}
	*total += n
	return true
}
