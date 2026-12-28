package biz

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
)

// Config 限制租户的对象、暂存、派发和异步任务资源。
type Config struct {
	Publish, Notify, Export                                 bool
	PolicyLimit, OverrideLimit, GapLimit, WaitingLimit      int
	Storm                                                   Storm
	ActiveExports, DailyExports, MaxRows                    int
	Lease, GapTimeout, ManualAfter, OverdueGrace, Retention time.Duration
	ClaimSize                                               int
}

// Command 固定受权主体、业务对象及幂等内容。不传递用户令牌。
type Command struct {
	TenantID, Actor, Method, ID, RequestID string
	Entity, Action, Permission             string
	Digest                                 []byte
	Sensitive                              bool
}

// Audit 只含审计所需的最少信息。
type Audit struct {
	Command
	alreadyCanceled bool
	Revision        int64
	State, Reason   string
	Count           int64
}

// Request 是 24 小时接口幂等记录。敏感响应只保存不可回放标志。
type Request struct {
	Actor        string
	Digest, Body []byte
	Sensitive    bool
}

// Transactions 仅在当前事务内取得或写入幂等、审计和待办。
type Transactions interface {
	InTx(ctx context.Context, tenant string, fn func(context.Context) error) error
	FindRequest(ctx context.Context, c Command, at time.Time) (*Request, error)
	StartRequest(ctx context.Context, c Command, at time.Time) (*Request, error)
	FinishRequest(ctx context.Context, c Command, body []byte) error
	RecordAudit(ctx context.Context, a Audit) error
}

// Store 由同一业务库的仓储实现，网络端口独立于这个接口。
type Store interface {
	Transactions
	Configs
	Signals
	Dispatches
	Queue
	Reports
}

// Engine 支持多副本并发，所有可变进度在租户事务内持久化。
type Engine struct {
	Gate    rollout.Gate
	Config  Config
	Store   Store
	Peers   Peers
	Clock   clock.Clock
	Notes   Notes
	Push    Push
	Exports Exports
	Repairs Repairs
}

// Push 是提交后的提示端口，失败不改变已提交结果。
type Push interface {
	Committed(ctx context.Context, tenant string, c Change)
}

// Notes 只在业务事务之外调用，用于备注的信封加解密。
type Notes interface {
	Seal(ctx context.Context, tenant, id, body string) ([]byte, int, error)
	Open(ctx context.Context, tenant, id string, cipher []byte, version int) (string, error)
}

func (e *Engine) enabled(tenant string) bool {
	id, err := uuid.Parse(tenant)
	return err == nil && e.Gate.Internal(id)
}

func (e *Engine) now() time.Time { return e.Clock.Now().UTC().Truncate(time.Microsecond) }

// Actor 将授权主体解析成业务记录的操作者。
func Actor(ctx context.Context) string {
	if p, ok := principal.From(ctx); ok {
		return p.Type.String() + ":" + p.ID
	}
	return "system:alarm"
}

// User 对管理配置和长期授权排除代租户、APP 和受限用户。
func User(ctx context.Context) (*principal.Principal, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.DataScope != principal.ScopeAll || p.HomeTenantID != "" ||
		!IsID(p.TenantID) || !IsID(p.ID) {
		return nil, ErrDenied
	}
	return p, nil
}

func (e *Engine) read[T any](ctx context.Context, tenant string, fn func(context.Context) (T, error)) (T, error) {
	var result T
	err := e.Store.InTx(ctx, tenant, func(ctx context.Context) error {
		row, err := fn(ctx)
		if err == nil {
			result = row
		}
		return err
	})
	return result, err
}

// 授权读在数据库返回后复查仍然有效，避免慢查询在撤权后交付结果。
func (e *Engine) checkedRead[T any](ctx context.Context, tenant string, access Scope,
	fn func(context.Context) (T, error),
) (T, error) {
	v, err := e.read(ctx, tenant, fn)
	if err == nil && !access.valid(e.now()) {
		var zero T
		return zero, ErrDenied
	}
	return v, err
}

func (e *Engine) write[T any](ctx context.Context, c Command,
	fn func(context.Context, *Audit) (T, error),
) (T, error) {
	return e.read(ctx, c.TenantID, func(ctx context.Context) (T, error) {
		var zero T
		if c.RequestID != "" {
			replay, err := e.Store.StartRequest(ctx, c, e.now())
			if err != nil {
				return zero, err
			}
			if replay != nil {
				return replayResult[T](c, *replay)
			}
		}
		a := Audit{Command: c}
		value, err := fn(ctx, &a)
		if err != nil {
			return zero, err
		}
		if !a.alreadyCanceled {
			if err := e.Store.RecordAudit(ctx, a); err != nil {
				return zero, err
			}
		}
		if c.RequestID != "" {
			if err := e.saveResponse(ctx, c, value); err != nil {
				return zero, err
			}
		}
		return value, nil
	})
}

func (e *Engine) saveResponse(ctx context.Context, c Command, value any) error {
	var body []byte
	if !c.Sensitive {
		b, err := Snapshot(value)
		if err != nil {
			return fmt.Errorf("alarm: 幂等响应编码: %w", err)
		}
		body = b
	}
	return e.Store.FinishRequest(ctx, c, body)
}

func replayResult[T any](cmd Command, r Request) (T, error) {
	var value T
	if cmd.Actor != r.Actor || !bytes.Equal(cmd.Digest, r.Digest) {
		if cmd.Entity == "signal" {
			return value, ErrSignal
		}
		return value, errorx.InvalidField("request_id", "同一请求 ID 未绑定相同内容和操作者")
	}
	if r.Sensitive || len(r.Body) == 0 {
		return value, ErrConflict
	}
	if err := Restore(r.Body, &value); err != nil {
		return value, fmt.Errorf("alarm: 幂等响应校验: %w", err)
	}
	return value, nil
}

// Digest 对不含敏感内容的业务值生成稳定摘要。与 notify 的跨服务编码分开。
func Digest(value any) ([]byte, error) {
	body, err := Snapshot(value)
	if err != nil {
		return nil, fmt.Errorf("alarm: 计算内容摘要: %w", err)
	}
	sum := sha256.Sum256(body)
	return sum[:], nil
}

func auditCommand(tenant, entity, action, id string) Command {
	return Command{TenantID: tenant, Actor: "system:alarm", ID: id, Entity: entity, Action: action}
}

func newID(at time.Time) string { return idgen.NewV7At(at).String() }

// 外部校验之前预查已提交结果，事务内仍以首次唯一插入为准。
func (e *Engine) replay[T any](ctx context.Context, c Command) (T, bool, error) {
	var zero T
	if c.RequestID == "" {
		return zero, false, nil
	}
	replay, err := e.read(ctx, c.TenantID, func(ctx context.Context) (*Request, error) {
		return e.Store.FindRequest(ctx, c, e.now())
	})
	if err != nil || replay == nil {
		return zero, false, err
	}
	v, err := replayResult[T](c, *replay)
	return v, true, err
}
