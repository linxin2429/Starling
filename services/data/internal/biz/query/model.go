package query

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Catalog 按产品当前版本读取累积属性目录。
type Catalog interface {
	Directory(ctx context.Context, tenant, product uuid.UUID) (schema.Directory, error)
}

// Routes 按生效顺序列出所有仍有历史数据的库。
type Routes interface {
	Databases(ctx context.Context, tenant uuid.UUID) ([]route.Database, error)
}

// Store 只提供有界只读查询。每次调用复用一份租户名额。
type Store interface {
	Latest(ctx context.Context, r Origin, dir schema.Directory, now time.Time, pending Pending) (Samples, error)
	Properties(ctx context.Context, r PropertyRead, pending Pending) ([]Record, error)
	Aggregate(ctx context.Context, r AggregateRead, pending Pending) ([]Bucket, error)
	Logs(ctx context.Context, r LogRead, pending Pending) ([]Entry, error)
}

// AggregateGuard 核对普通聚合涉及的所有路径是否跨越不兼容的语义切点。
type AggregateGuard interface {
	CheckAggregate(ctx context.Context, tenant, product uuid.UUID, paths []string, window Range) error
}

// Service 提供 data-api 的查询用例，所有接口共用可见性和并发预算。
type Service struct {
	Clock           clock.Clock
	Visibility      *Visibility
	Routes          Routes
	Catalog         Catalog
	AggregateModels AggregateGuard
	Live            Snapshots
	Store           Store
	Executor        *Executor
	TraceDB         route.Database
	MaxBytes        int
}

// Origin 定位单个租户、设备与档位库。
type Origin struct {
	TenantID uuid.UUID
	Target
	Database route.Database
}

// JSON 表示规范 JSON 文本，区别于普通字符串。
type JSON string

// Range 指定左闭右开时间范围，以 UTC 毫秒存储。
type Range struct{ Start, End time.Time }

// Cursor 是上一页末项的主键。普通属性只用时间，流水在同一时刻还按 mid 排序。
type Cursor struct {
	TS  time.Time
	MID uuid.UUID
}

// Page 指定一次键集分页的方向、位置与最大条数。
type Page struct {
	Range
	After     Cursor
	Ascending bool
	Limit     int
}

// Earliest 返回多个档位中最早仍可查询的时间。
func Earliest(dbs []route.Database, now time.Time) time.Time {
	earliest := now
	for _, db := range dbs {
		if start := db.Since(now); start.Before(earliest) {
			earliest = start
		}
	}
	return earliest.UTC().Truncate(time.Millisecond)
}

func (r Range) validate(dbs []route.Database, now time.Time) error {
	if r.Start.IsZero() || !r.Start.Before(r.End) {
		return invalid("时间范围无效")
	}
	first := Earliest(dbs, now)
	if r.Start.Before(first) {
		return biz.ErrQueryRangeExceeded.WithMetadata("earliest_time", first.Format(time.RFC3339Nano))
	}
	return nil
}

// Databases 解析全部可读库，追踪库不随租户换档。
func (s *Service) Databases(ctx context.Context, tenant uuid.UUID, trace bool) ([]route.Database, error) {
	if trace {
		return []route.Database{s.TraceDB}, nil
	}
	dbs, err := s.Routes.Databases(ctx, tenant)
	if err != nil || len(dbs) == 0 {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	return dbs, nil
}

func invalid(message string) error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, message)
}

func missingProperties(names []string) error {
	return biz.ErrPropertyNotFound.WithMetadata("property_ids", strings.Join(names[:min(len(names), 10)], ","))
}

// ResponseTooLarge 构造非分页响应超限错误。
func (s *Service) ResponseTooLarge() error {
	return biz.ErrResponseSizeExceeded.WithMetadata("limit_bytes", strconv.Itoa(s.MaxBytes))
}

func subset(dir schema.Directory, ids []string) schema.Directory {
	if len(ids) == 0 {
		return dir
	}
	selected := make(schema.Directory, len(ids))
	for _, id := range ids {
		if p, ok := dir[id]; ok {
			selected[id] = p
		}
	}
	return selected
}
