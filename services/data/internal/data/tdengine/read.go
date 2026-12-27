package tdengine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/cmdlog"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Reads 在 writer 的预读、回填、探测之间协调驱动连接。查询发出前先预留一个可能超时的名额，
// 否则一批同时超时的查询会在登记 Pending 前穿过限制。完成通知由 tdx 关闭，无常驻监听协程。
type Reads struct {
	Client tdx.Querier
	mu     sync.Mutex
	slots  [4]readSlot
}

type readSlot struct {
	signal  <-chan struct{}
	pending bool
}

func finished(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (r *Reads) reserve() (func(<-chan struct{}), [4]<-chan struct{}, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var wait [4]<-chan struct{}
	blocked := true
	for i := range r.slots {
		s := &r.slots[i]
		if s.signal == nil || finished(s.signal) {
			ready := make(chan struct{})
			*s = readSlot{signal: ready}
			return func(done <-chan struct{}) {
				r.mu.Lock()
				defer r.mu.Unlock()
				*s = readSlot{signal: done, pending: done != nil}
				close(ready)
			}, wait, false
		}
		wait[i] = s.signal
		blocked = blocked && s.pending
	}
	return nil, wait, blocked
}

// acquire 正常执行的请求占满名额时等待其完成；四个驱动都滞留时直接返回不可用。
func (r *Reads) acquire(ctx context.Context) (func(<-chan struct{}), error) {
	for ctx.Err() == nil {
		release, wait, blocked := r.reserve()
		if release != nil {
			return release, nil
		}
		if blocked {
			return nil, ingest.ErrUnavailable
		}
		select {
		case <-ctx.Done():
		case <-wait[0]:
		case <-wait[1]:
		case <-wait[2]:
		case <-wait[3]:
		}
	}
	return nil, ctx.Err()
}

// Probe 在独立连接上探测可用性，不与业务查询竞争连接。
func (r *Reads) Probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	release, err := r.acquire(ctx)
	if err != nil {
		return err
	}
	done, err := r.Client.ServerStatusWithDone(ctx)
	release(done)
	if err != nil {
		return fmt.Errorf("探测 TDengine: %w", err)
	}
	return nil
}

type revision struct {
	mid     uuid.UUID
	version int64
}

func scanRevision(rows *sql.Rows) (revision, error) {
	var mid string
	var rev int64
	if err := rows.Scan(&mid, &rev); err != nil {
		return revision{}, fmt.Errorf("读取命令版本: %w", err)
	}
	id, err := idgen.FromCompact(mid)
	if err != nil {
		return revision{}, fmt.Errorf("无效命令 ID: %w", err)
	}
	return revision{mid: id, version: rev}, nil
}

func compactAll(ids []uuid.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = idgen.Compact(id)
	}
	return out
}

// Revisions 按租户、设备集合和命令 ID 集合读取批内版本；表尚未建立时由首次写入触发补偿。
func (r *Reads) Revisions(ctx context.Context, req cmdlog.Query) (map[uuid.UUID]int64, error) {
	release, err := r.acquire(ctx)
	if err != nil {
		return nil, err
	}
	q := tdx.NewQuery(req.Database, schema.Commands).Select(tdx.Col("mid"), tdx.Col("revision")).
		Tenant(idgen.Compact(req.TenantID)).Devices(compactAll(req.Devices)...).
		TimeRange(req.Start, req.End).WhereIn("mid", compactAll(req.MIDs)...).Limit(len(req.MIDs))
	rows, done, err := tdx.QueryRows(ctx, r.Client, q, scanRevision)
	release(done)
	if err != nil {
		if errors.Is(err, tdx.ErrTableNotFound) {
			return nil, nil
		}
		if errors.Is(err, tdx.ErrUnavailable) {
			return nil, errors.Join(ingest.ErrUnavailable, err)
		}
		return nil, fmt.Errorf("TDengine 命令预读: %w", err)
	}
	versions := make(map[uuid.UUID]int64, len(rows))
	for _, v := range rows {
		versions[v.mid] = max(v.version, versions[v.mid])
	}
	return versions, nil
}
