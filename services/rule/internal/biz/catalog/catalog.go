package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

var (
	// ErrConflict 用于过期的修订、目录和已被并发请求占用的任务。
	ErrConflict = errorx.Aborted(errorx.ReasonConflict, "规则或许可已变化，请刷新后重试")
	// ErrMissing 对不可见与不存在使用同一错误。
	ErrMissing = errorx.NotFound("RULE_NOT_FOUND", "找不到规则资源")
	// ErrIncomplete 不允许把证据缺失解释为未命中。
	ErrIncomplete = errorx.FailedPrecondition("RULE_SCOPE_INCOMPLETE", "规则适用范围或授权证据不完整")
	// ErrRuntimeUnavailable 要求保留原工作，交由能装载当前目录的副本重试。
	ErrRuntimeUnavailable = errorx.Unavailable("RULE_RUNTIME_UNAVAILABLE", "本副本不能装载当前规则版本")
	// ErrDenied 拒绝代租户持久授权、权限扩大及已撤销授权。
	ErrDenied = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "当前主体无权执行该操作")
	// ErrManaged 拒绝绕过告警服务写入托管规则。
	ErrManaged = errorx.FailedPrecondition("RULE_MANAGED", "请选择托管告警策略入口")
	// ErrUsed 拒绝删除仍有生效、候选或历史运行引用的资源。
	ErrUsed = errorx.FailedPrecondition("RULE_REFERENCE_IN_USE", "目标仍被引用")
	// ErrBudget 拒绝无法证明有界的定义或输入。
	ErrBudget = errorx.InvalidArgument("RULE_BUDGET_EXCEEDED", "规则或输入超出可证明的执行预算")
)

func invalid(message string) error { return errorx.InvalidArgument("RULE_DEFINITION_INVALID", message) }

// Catalog 对发布和求值提供同一组编译与时间线操作。
type Catalog struct {
	store              Store
	access             Access
	runtime            Runtime
	engine             ruleengine.Runtime
	clock              clock.Clock
	replica            string
	metrics            Metrics
	mu                 sync.Mutex
	tenants            map[string]*slot
	internal, external func(string) bool
}

// New 填充所有事务端口，实例 ID 每次进程启动时独立生成。
func New(store Store, access Access, clk clock.Clock, replica string, metrics Metrics) *Catalog {
	return NewWithRuntime(store, access, clk, replica, metrics, ruleengine.Runtime{})
}

// NewWithRuntime 在装载任何目录前固定本进程的规则能力，不随请求或租户资料改变。
func NewWithRuntime(store Store, access Access, clk clock.Clock, replica string, metrics Metrics,
	engine ruleengine.Runtime,
) *Catalog {
	return &Catalog{
		engine:  engine,
		store:   store,
		access:  access,
		clock:   clk,
		replica: replica,
		metrics: metrics,
		tenants: make(map[string]*slot),
	}
}

// Attach 在消费者启动前将流水线接入目录。
func (c *Catalog) Attach(runtime Runtime) { c.runtime = runtime }

func (c *Catalog) now() time.Time { return c.clock.Now().UTC().Truncate(time.Microsecond) }

// Ensure 为尚未注册的租户建立可串行化的目录行。
func (c *Catalog) Ensure(ctx context.Context, tenant string) error {
	return c.store.Ensure(ctx, tenant)
}

// Tenants 只列举已注册的租户键，供各组件分页调度。
func (c *Catalog) Tenants(ctx context.Context, after string, limit int) ([]string, error) {
	if limit <= 0 || limit > 500 {
		return nil, invalid("租户页大小非法")
	}
	return c.store.Tenants(ctx, after, limit)
}

// References 查询指定目标和修订的引用数，修订为零时匹配任意修订。
func (c *Catalog) References(ctx context.Context, tenant, kind, id string, revision int64) (int64, error) {
	return c.store.References(ctx, tenant, kind, id, revision)
}

// Diagnose 由执行事务追加脱敏诊断，名额在数据库条件写入时扣减。
func (c *Catalog) Diagnose(ctx context.Context, e workflow.ExecutionView) error {
	return c.store.Record(ctx, e)
}

// Audit 记录敏感输入的读取或授权复核，不写入原文。
func (c *Catalog) Audit(ctx context.Context, ch Change, id string) error {
	return c.store.Audit(ctx, ch, id)
}

func stamp(actor Actor, now time.Time) Stamp {
	return Stamp{
		ID: idgen.NewString(), TenantID: actor.TenantID, Creator: actor.ID, Updater: actor.ID,
		Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
}

func (s Stamp) edit(c Change, now time.Time) (Stamp, error) {
	if c.Expected == 0 || s.Revision != c.Expected {
		return Stamp{}, ErrConflict
	}
	s.Updater, s.UpdatedAt = c.ID, now
	s.Revision++
	return s, nil
}

func digest(v any) ([32]byte, error) {
	b, err := json.Marshal(v, json.Deterministic(true))
	if err != nil {
		return [32]byte{}, fmt.Errorf("rule: 计算规范化摘要: %w", err)
	}
	return sha256.Sum256(b), nil
}

func one[T any](rows []T, err error) (T, error) {
	var zero T
	if err != nil {
		return zero, err
	}
	if len(rows) != 1 {
		return zero, ErrMissing
	}
	return rows[0], nil
}

// mutate 把幂等登记、业务写入、脱敏首响应和审计绑定到同一个租户事务。
// 每次重试都覆盖结果变量，不能让回滚事务的结果逃逸。
func mutate[T any](
	ctx context.Context,
	c *Catalog,
	ch Change,
	fn func(context.Context) (T, string, error),
) (T, error) {
	var out T
	err := c.store.InTx(ctx, ch.TenantID, func(ctx context.Context) error {
		if err := c.Ensure(ctx, ch.TenantID); err != nil {
			return err
		}
		cached, err := reserveOrReplay(ctx, c.store, ch, &out)
		if err != nil || cached {
			return err
		}
		v, resource, err := fn(ctx)
		if err != nil {
			return err
		}
		out = v
		if ch.RequestID == "" {
			return c.store.Audit(ctx, ch, resource)
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return fmt.Errorf("rule: 固化原响应: %w", err)
		}
		return c.store.Finish(ctx, ch, resource, raw)
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

func reserveOrReplay[T any](ctx context.Context, store Store, ch Change, result *T) (bool, error) {
	if ch.RequestID == "" {
		return false, nil
	}
	raw, err := store.Reserve(ctx, ch)
	if err != nil || len(raw) == 0 {
		return false, err
	}
	if err := json.Unmarshal(raw, result); err != nil {
		return false, fmt.Errorf("rule: 解析原响应: %w", err)
	}
	return true, nil
}

func persistable(a Actor) error {
	if !a.Direct || !a.All || a.Type != "USER" || a.ID == "" || a.TenantID == "" {
		return ErrDenied
	}
	return nil
}

func (c *Catalog) direct(ctx context.Context, a Actor, perms []string) (workflow.Grant, error) {
	if err := persistable(a); err != nil {
		return workflow.Grant{}, err
	}
	grant := workflow.Grant{AuthorizerID: a.ID, PrincipalType: a.Type, Permissions: perms}
	return c.grant(ctx, a.TenantID, Check{Grant: grant, RequireAll: true})
}

func (c *Catalog) grant(ctx context.Context, tenant string, check Check) (workflow.Grant, error) {
	out, lease, err := c.access.Check(ctx, tenant, []Check{check})
	if err != nil {
		return workflow.Grant{}, err
	}
	if len(out) != 1 || lease == nil || !lease.Valid() {
		return workflow.Grant{}, staleLease()
	}
	if check.Grant.ID != "" {
		out[0].ID = check.Grant.ID
	} else {
		out[0].ID = idgen.NewString()
	}
	return out[0], nil
}

func staleLease() error {
	return errorx.Unavailable(errorx.ReasonUnavailable, "授权租约已过期或复核结果不完整，请重新核验")
}

func firstError(err, fallback error) error {
	if err == nil || errors.Is(err, ErrMissing) {
		return fallback
	}
	return err
}

// SetRollout 在启动前安装本进程的租户准入清单。未配置时仅开放查询、试跑和停用。
func (c *Catalog) SetRollout(internal, external func(string) bool) {
	c.internal, c.external = internal, external
}

func (c *Catalog) allowed(tenant string, outbound bool) bool {
	return c.internal != nil && c.internal(tenant) && (!outbound || c.external != nil && c.external(tenant))
}

func externalKind(kind ruleengine.ActionKind) bool {
	return isCommand(kind) || kind == ruleengine.Sink
}
