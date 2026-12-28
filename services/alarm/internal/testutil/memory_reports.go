package testutil

import (
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Incident 读取事故快照。
func (m *Memory) Incident(_ context.Context, id string, _ biz.Lock) (biz.Incident, error) {
	return lookup(m.Instances, id)
}

// SaveIncident 保留原始证据与处理状态。
func (m *Memory) SaveIncident(_ context.Context, i biz.Incident, _ string) error {
	m.Instances[i.ID] = i
	return nil
}

// AddRecord 追加流水。
func (m *Memory) AddRecord(_ context.Context, r biz.Record) error {
	m.History = append(m.History, r)
	return nil
}

// Record 按时间和编号精确读取流水。
func (m *Memory) Record(_ context.Context, id string, at time.Time) (biz.Record, error) {
	for idx := range m.History {
		v := m.History[idx]
		if v.ID == id && v.CreatedAt.Equal(at) {
			return v, nil
		}
	}
	return biz.Record{}, biz.ErrNotFound
}

// PublishChange 模拟事务内连续变化。实际事件编码由适配器进行。
func (m *Memory) PublishChange(_ context.Context, c biz.Change) error {
	m.Changes = append(m.Changes, []byte(c.Record.Change))
	return nil
}

// IncidentObject 仅返回不可变对象引用。
func (m *Memory) IncidentObject(ctx context.Context, id string) (biz.Object, error) {
	i, err := m.Incident(ctx, id, biz.Unlocked)
	return i.Object, err
}

// Incidents 按对象和平台授权过滤。
func (m *Memory) Incidents(_ context.Context, _ listing.Query, ids []string, platform bool,
) (biz.Page[biz.Incident], error) {
	var p biz.Page[biz.Incident]
	for _, key := range order(m.Instances) {
		v := m.Instances[key]
		if (v.Object.Platform != nil) == platform && (len(ids) == 0 || slices.Contains(ids, v.Object.DeviceID)) {
			p.Rows = append(p.Rows, v)
		}
	}
	p.Total = int64(len(p.Rows))
	return p, nil
}

// ChangeBounds 历史从序号一开始。
func (m *Memory) ChangeBounds(context.Context) (biz.Changes, error) {
	return biz.Changes{Earliest: 1, Last: int64(len(m.Changes))}, nil
}

// ChangeBodies 读取左开右闭变化区间。
func (m *Memory) ChangeBodies(_ context.Context, after, through int64) ([][]byte, error) {
	return m.Changes[after:through], nil
}

// Records 屏蔽密文并筛选历史时刻。
func (m *Memory) Records(_ context.Context, q biz.Query, _ biz.RecordCursor, limit int, _ bool) ([]biz.Record, error) {
	var out []biz.Record
	for idx := range m.History {
		r := m.History[idx]
		if r.CreatedAt.Before(q.Start) || !r.CreatedAt.Before(q.End) || q.AlarmID != "" && q.AlarmID != r.AlarmID {
			continue
		}
		r.NoteCipher = nil
		out = append(out, r)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// Statistics 返回调用者指定的统计口径，实际聚合在真实存储中验证。
func (m *Memory) Statistics(_ context.Context, q biz.Query) (biz.Statistics, error) {
	return biz.Statistics{Query: q, Total: biz.Summary{Instances: int64(len(m.Instances))}}, nil
}

// CreateTask 保存异步任务，返回可触发的提交后动作。
func (m *Memory) CreateTask(_ context.Context, t biz.Task) (biz.Task, func(context.Context), error) {
	t.State = "pending"
	m.Exports[t.ID] = t
	return t, func(context.Context) {}, nil
}

// Task 读取导出任务。
func (m *Memory) Task(_ context.Context, id string) (biz.Task, error) { return lookup(m.Exports, id) }

// Tasks 仅列出该用户有权访问的任务。
func (m *Memory) Tasks(_ context.Context, _ listing.Query, owner string) (biz.Page[biz.Task], error) {
	var p biz.Page[biz.Task]
	for _, id := range order(m.Exports) {
		v := m.Exports[id]
		if owner == "" || v.Creator == owner {
			p.Rows = append(p.Rows, v)
		}
	}
	p.Total = int64(len(p.Rows))
	return p, nil
}

// CancelTask 取消已阅读的任务。
func (m *Memory) CancelTask(_ context.Context, id, _ string) (biz.Task, func(context.Context), error) {
	v := m.Exports[id]
	v.CancelRequested = true
	m.Exports[id] = v
	return v, func(context.Context) {}, nil
}

// Sign 只供签名授权检查测试使用，无任何网络地址。
func (*Memory) Sign(ctx context.Context, t biz.Task, _ time.Duration, verify func(context.Context) error,
) (biz.Link, error) {
	if err := verify(ctx); err != nil {
		return biz.Link{}, err
	}
	return biz.Link{URL: "signed:" + t.ID, Expires: t.Result.Expires}, nil
}
