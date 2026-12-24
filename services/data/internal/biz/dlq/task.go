package dlq

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

const (
	// TaskCollection 与资源名和实时推送的集合名相同。
	TaskCollection = "dlqReplayTasks"
	// TaskKind 用于任务表、步骤事件和执行者。
	TaskKind = "dlq_replay"
)

// Params 在任务创建时保存范围与操作者，后续步骤只读。
type Params struct {
	Consumer     Consumer            `json:"consumer"`
	Start        *time.Time          `json:"message_start_time,omitempty"`
	LastSequence uint64              `json:"last_sequence"`
	Total        int64               `json:"total_count"`
	Creator      principal.Principal `json:"creator"`
}

// Replay 是已提交审计、将要发布的一次重放。原消息保留在流中。
type Replay struct {
	Sequence uint64 `json:"sequence"`
	N        int32  `json:"n"`
}

// Checkpoint 分开记录待发布、待删除的消息。重试时原样重放，不重复累计结果。
type Checkpoint struct {
	Cursor    uint64   `json:"cursor"`
	Planned   []Replay `json:"planned,omitempty"`
	Published []uint64 `json:"published,omitempty"`
}

// Result 是已确认的累计结果。终态尚未确认的条数取自 Checkpoint。
type Result struct {
	Replayed         int64    `json:"replayed_count"`
	Skipped          int64    `json:"skipped_count"`
	Rejected         int64    `json:"rejected_count"`
	RejectedMessages []string `json:"rejected_messages,omitempty"`
}

func (r Result) processed() int64 { return r.Replayed + r.Skipped + r.Rejected }

// Task 是查询和步骤执行使用的重放任务。
type Task struct {
	ID                 uuid.UUID
	CreatedBy, State   string
	CreatedAt          time.Time
	StartTime, EndTime *time.Time
	Progress           int32
	CancelRequested    bool
	Params             Params
	Checkpoint         Checkpoint
	Result             Result
	ErrorStatus        json.RawMessage
}

// TaskName 返回任务资源名。
func TaskName(id uuid.UUID) string { return TaskCollection + "/" + id.String() }

// Tasks 按创建者限制可见性。creator 为空时允许查看所有平台任务，创建和取消在事务中同时写审计。
type Tasks interface {
	Create(ctx context.Context, params Params, by string) (*Task, error)
	GetTask(ctx context.Context, id uuid.UUID, creator string) (*Task, error)
	List(ctx context.Context, q listing.Query, creator string) ([]*Task, int64, error)
	Cancel(ctx context.Context, id uuid.UUID, creator, by string) (*Task, error)
}

// CreateTask 固定重放上界。创建者快照只记审计需要的身份字段，不保存权限与部门列表。
func (u *Usecase) CreateTask(ctx context.Context, c Consumer, start *time.Time) (*Task, error) {
	p, err := u.Operator(ctx)
	if err != nil {
		return nil, err
	}
	if err := c.CheckReplay(); err != nil {
		return nil, err
	}
	stats, err := u.stream.Stats(ctx, c)
	if err != nil {
		return nil, unavailable(err)
	}
	if stats.Counts[c] <= 0 {
		return nil, biz.ErrDLQMessageNotFound.WithMetadata("dlq_consumer", c.Name())
	}
	return u.tasks.Create(ctx, Params{
		Consumer: c, Start: start, LastSequence: stats.LastSequence, Total: stats.Counts[c],
		Creator: principal.Principal{
			Type: p.Type, ID: p.ID, TenantID: p.TenantID, Name: p.Name, SessionID: p.SessionID,
		},
	}, "user:"+p.ID)
}

func owner(p *principal.Principal) string {
	if p.DataScope == principal.ScopeAll {
		return ""
	}
	return "user:" + p.ID
}

// GetTask 查询可见的任务，其余按不存在处理。
func (u *Usecase) GetTask(ctx context.Context, id uuid.UUID) (*Task, error) {
	p, err := u.Operator(ctx)
	if err != nil {
		return nil, err
	}
	return u.tasks.GetTask(ctx, id, owner(p))
}

// ListTasks 分页列出调用者可见的任务。
func (u *Usecase) ListTasks(ctx context.Context, q listing.Query) ([]*Task, int64, error) {
	p, err := u.Operator(ctx)
	if err != nil {
		return nil, 0, err
	}
	return u.tasks.List(ctx, q, owner(p))
}

// CancelTask 请求取消可见的任务。
func (u *Usecase) CancelTask(ctx context.Context, id uuid.UUID) (*Task, error) {
	p, err := u.Operator(ctx)
	if err != nil {
		return nil, err
	}
	return u.tasks.Cancel(ctx, id, owner(p), "user:"+p.ID)
}
