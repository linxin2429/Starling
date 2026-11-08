package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 事务内设置的会话变量（与 RLS 策略约定一致，见 EnableRLS）。
const (
	// SettingTenantID 为当前租户 ID，租户策略据此过滤（PG-23）。
	SettingTenantID = "app.tenant_id"
	// SettingBypassRLS 为平台模式标记，取值 on 时平台策略放行跨租户访问。
	SettingBypassRLS = "app.bypass_rls" //nolint:gosec // G101 误报：这是会话变量名，不是凭据
	// PlatformTenantID 为没有租户的事务（平台模式未指定租户，或 TenantOptional 且未解析出租户）写入
	// app.tenant_id 的占位值（全零 UUID，不对应任何租户）。租户策略因此稳定地求值为假（读不到、写被拒绝），
	// 而不会因连接是否复用过出现不同的错误；跨租户访问只由平台策略放行。
	PlatformTenantID = "00000000-0000-0000-0000-000000000000"
)

// setScopeSQL 在事务内设置租户与平台模式（set_config 第三个参数 true 等价于 SET LOCAL，PG-24）。
const setScopeSQL = "SELECT set_config('" + SettingTenantID + "', $1, true), set_config('" +
	SettingBypassRLS + "', $2, true)"

// rollbackTimeout 为回滚的超时：即使调用方 ctx 已取消，也尽量把连接干净地归还连接池。
const rollbackTimeout = 5 * time.Second

// 隔离级别（PG-44：默认 READ COMMITTED，确需时使用 SERIALIZABLE 并依赖 InTx 的冲突重试）。
const (
	ReadCommitted  = pgx.ReadCommitted
	RepeatableRead = pgx.RepeatableRead
	Serializable   = pgx.Serializable
)

type (
	txKey       struct{}
	tenantKey   struct{}
	platformKey struct{}
)

// txState 是 ctx 中的事务；parent 指向外层（可能属于其他 DB）的事务，
// 使同一调用链中多个 DB 的事务可以并存。
type txState struct {
	db     *DB
	tx     pgx.Tx
	scope  scope
	opts   pgx.TxOptions
	parent *txState
}

// txFor 返回 ctx 中属于 d 的事务。
func txFor(ctx context.Context, d *DB) (*txState, bool) {
	st, _ := ctx.Value(txKey{}).(*txState)
	for ; st != nil; st = st.parent {
		if st.db == d {
			return st, true
		}
	}
	return nil, false
}

// scope 是事务的数据范围：租户与平台模式。
type scope struct {
	tenant   string
	platform bool
}

// WithTenant 返回显式指定租户的 ctx，优先于认证主体中的租户；用于消息消费者（ce-tenant）、
// 平台管理员代租户操作等场景（MQ-52）。tenantID 为空时不改变 ctx。
func WithTenant(ctx context.Context, tenantID string) context.Context {
	if tenantID == "" {
		return ctx
	}
	return context.WithValue(ctx, tenantKey{}, tenantID)
}

// TenantFrom 返回 InTx 将使用的租户：先取 WithTenant 显式指定的值，再取认证主体的 TenantID。
func TenantFrom(ctx context.Context) (string, bool) {
	if t, ok := ctx.Value(tenantKey{}).(string); ok && t != "" {
		return t, true
	}
	if p, ok := principal.From(ctx); ok && p.TenantID != "" {
		return p.TenantID, true
	}
	return "", false
}

// AsPlatform 返回进入平台模式的 ctx：InTx 会设置 app.bypass_rls = on，供设计文档登记过的
// 跨租户平台任务使用（PG-28）。只有 AllowPlatform 的连接池接受平台模式，调用方负责写业务审计。
func AsPlatform(ctx context.Context) context.Context {
	return context.WithValue(ctx, platformKey{}, true)
}

// IsPlatform 判断 ctx 是否处于平台模式。
func IsPlatform(ctx context.Context) bool {
	v, _ := ctx.Value(platformKey{}).(bool)
	return v
}

// 事务范围相关错误。
var (
	// ErrPlatformNotAllowed 表示在未启用平台模式的连接池上请求了平台模式。
	ErrPlatformNotAllowed = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "当前连接池不允许平台模式")
	// ErrInvalidTenant 表示租户 ID 不是合法的 UUID。
	ErrInvalidTenant = errorx.InvalidArgument(errorx.ReasonInvalidArgument, "租户 ID 非法")
	// ErrTenantMismatch 表示嵌套事务的租户或平台模式与外层事务不一致。
	ErrTenantMismatch = errorx.PermissionDenied(errorx.ReasonTenantMismatch, "嵌套事务的租户与外层事务不一致")
	// ErrTenantRequired 表示 InTx 未能从 ctx 解析出租户，且未通过 TenantOptional 或 AsPlatform 声明无需租户。
	// 这是服务端缺陷（漏传租户），归类为 INTERNAL，使其计入 5xx 错误率并触发告警，而不是被当作客户端错误。
	// 注意 errorx 按 reason 比较，errors.Is 无法把它与其他 INTERNAL 错误区分，测试请比较消息或使用 IsTenantRequired。
	ErrTenantRequired = errorx.Internal(errorx.ReasonInternal, "事务缺少租户上下文")
	// ErrNestedTxOptions 表示嵌套 InTx 要求的隔离级别或只读属性强于已在进行的外层事务，无法满足（INTERNAL，属于编程错误）。
	ErrNestedTxOptions = errorx.Internal(errorx.ReasonInternal, "嵌套事务要求的隔离级别或只读属性强于外层事务")
)

// IsTenantRequired 判断 err 是否为 ErrTenantRequired（按消息区分，见 ErrTenantRequired 的说明）。
func IsTenantRequired(err error) bool {
	return isSentinel(err, ErrTenantRequired)
}

// IsNestedTxOptions 判断 err 是否为 ErrNestedTxOptions。
func IsNestedTxOptions(err error) bool {
	return isSentinel(err, ErrNestedTxOptions)
}

// isSentinel 判断 err 链中的 errorx 错误是否与哨兵的 code、reason、消息都一致。
func isSentinel(err error, sentinel *errorx.Error) bool {
	var xe *errorx.Error
	if !errors.As(err, &xe) {
		return false
	}
	return xe.Code() == sentinel.Code() && xe.Reason() == sentinel.Reason() && xe.Message() == sentinel.Message()
}

// resolveScope 解析 ctx 的数据范围；tenantOptional 为 false 时要求解析出租户（平台模式除外）。
func (d *DB) resolveScope(ctx context.Context, tenantOptional bool) (scope, error) {
	sc := scope{platform: IsPlatform(ctx)}
	if sc.platform && !d.allowPlatform {
		return scope{}, ErrPlatformNotAllowed.WithMetadata("pool", d.name)
	}
	if t, ok := TenantFrom(ctx); ok {
		id, err := uuid.Parse(t)
		if err != nil {
			return scope{}, ErrInvalidTenant.WithCause(err)
		}
		sc.tenant = id.String()
	}
	if sc.tenant == "" {
		if !sc.platform && !tenantOptional {
			// 不写入 metadata：INTERNAL 错误的 metadata 会随 ErrorInfo 返回调用方（ERR-31），上下文只放在错误链中供日志使用。
			return scope{}, fmt.Errorf("db: 连接池 %s: %w", d.name, ErrTenantRequired)
		}
		sc.tenant = PlatformTenantID
	}
	return sc, nil
}

// TxOption 定制单个事务。
type TxOption func(*txConfig)

type txConfig struct {
	opts           pgx.TxOptions
	maxRetries     int
	tenantOptional bool
}

// WithIsolation 指定隔离级别（ReadCommitted / RepeatableRead / Serializable）。
func WithIsolation(level pgx.TxIsoLevel) TxOption {
	return func(c *txConfig) { c.opts.IsoLevel = level }
}

// ReadOnly 以只读事务执行。
func ReadOnly() TxOption {
	return func(c *txConfig) { c.opts.AccessMode = pgx.ReadOnly }
}

// WithMaxRetries 覆盖本次事务遇到 40001 / 40P01 时的最大重试次数（0 表示不重试）。
func WithMaxRetries(n int) TxOption {
	return func(c *txConfig) { c.maxRetries = max(n, 0) }
}

// TenantOptional 声明本事务不要求租户：用于只访问平台级表（无 tenant_id 的字典、配置等）的事务。
// ctx 中有租户时仍照常设置；没有时 app.tenant_id 设为 PlatformTenantID，租户表上的读取为空、写入被 RLS 拒绝。
// 未使用本选项且解析不出租户时，InTx 返回 ErrTenantRequired。
func TenantOptional() TxOption {
	return func(c *txConfig) { c.tenantOptional = true }
}

// InTx 在事务中执行 fn，fn 内通过 ctx 使用本 DB（或 DB.Tx 取出的 pgx.Tx）的语句都加入该事务。
//
//   - 租户：按 TenantFrom(ctx) 设置 app.tenant_id；未解析出租户时返回 ErrTenantRequired（INTERNAL），
//     只访问平台级表的事务用 TenantOptional 豁免，此时 app.tenant_id 设为 PlatformTenantID。
//   - 平台模式：ctx 经 AsPlatform 标记时设置 app.bypass_rls = on，要求连接池 AllowPlatform。
//   - 嵌套：ctx 中已有本 DB 的事务时直接加入外层事务（不重试、不提交），数据范围必须一致，否则返回 ErrTenantMismatch；
//     内层的 WithMaxRetries 不生效，内层要求的隔离级别高于外层或要求只读而外层可写时返回 ErrNestedTxOptions
//     （内层不要求只读而外层只读时照常加入，写语句由数据库拒绝）。
//   - 重试：fn 或提交返回 40001 / 40P01 时回滚并按指数退避整体重试，fn 必须可重复执行（事务外无副作用，PG-43）。
//   - fn 的错误原样返回（已回滚）；开始、提交事务的错误经 MapError 映射。
func (d *DB) InTx(ctx context.Context, fn func(ctx context.Context) error, opts ...TxOption) error {
	cfg := txConfig{maxRetries: d.retry.maxRetries}
	for _, o := range opts {
		o(&cfg)
	}
	sc, err := d.resolveScope(ctx, cfg.tenantOptional)
	if err != nil {
		return err
	}
	if st, ok := txFor(ctx, d); ok {
		if st.scope != sc {
			return ErrTenantMismatch
		}
		if !satisfies(st.opts, cfg.opts) {
			return fmt.Errorf("db: 连接池 %s: 外层 %s/%s，内层 %s/%s: %w", d.name,
				isoName(st.opts.IsoLevel), accessName(st.opts.AccessMode),
				isoName(cfg.opts.IsoLevel), accessName(cfg.opts.AccessMode), ErrNestedTxOptions)
		}
		return fn(ctx)
	}
	start := d.clock.Now()
	if sc.platform {
		d.metrics.platformTx.Inc()
	}
	for attempt := 0; ; attempt++ {
		err = d.runTx(ctx, sc, cfg.opts, fn)
		if err == nil || !IsRetryable(err) || attempt >= cfg.maxRetries {
			break
		}
		d.metrics.retries.WithLabelValues(SQLState(err)).Inc()
		if werr := d.wait(ctx, d.backoff(attempt)); werr != nil {
			err = fmt.Errorf("db: 等待事务重试时退出: %w", errors.Join(err, werr))
			break
		}
	}
	d.metrics.observeTx(ctx, err, d.clock.Since(start))
	return err
}

// isoRank 返回隔离级别的强弱次序。未指定时按 PostgreSQL 默认的 READ COMMITTED（PG-44）；
// PostgreSQL 把 READ UNCOMMITTED 当作 READ COMMITTED 执行。
func isoRank(l pgx.TxIsoLevel) int {
	switch l {
	case pgx.RepeatableRead:
		return 2
	case pgx.Serializable:
		return 3
	default:
		return 1
	}
}

// isoName 返回隔离级别的名称（未指定时为 read committed）。
func isoName(l pgx.TxIsoLevel) string {
	if l == "" {
		return string(pgx.ReadCommitted)
	}
	return string(l)
}

// accessName 返回访问模式的名称（未指定时为 read write）。
func accessName(m pgx.TxAccessMode) string {
	if m == "" {
		return string(pgx.ReadWrite)
	}
	return string(m)
}

// satisfies 判断外层事务的选项能否满足内层的要求：隔离级别不低于内层，且内层要求只读时外层也是只读。
func satisfies(outer, inner pgx.TxOptions) bool {
	if isoRank(inner.IsoLevel) > isoRank(outer.IsoLevel) {
		return false
	}
	return inner.AccessMode != pgx.ReadOnly || outer.AccessMode == pgx.ReadOnly
}

// runTx 执行一次事务尝试。
func (d *DB) runTx(ctx context.Context, sc scope, opts pgx.TxOptions, fn func(ctx context.Context) error) (err error) {
	tx, err := d.pool.BeginTx(ctx, opts)
	if err != nil {
		return fmt.Errorf("db: 开始事务: %w", MapError(err))
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		if p := recover(); p != nil {
			_ = rollback(ctx, tx) // 即将重新 panic，回滚错误无法再返回
			panic(p)
		}
		if rbErr := rollback(ctx, tx); rbErr != nil {
			err = errors.Join(err, fmt.Errorf("db: 回滚事务: %w", rbErr))
		}
	}()
	bypass := "off"
	if sc.platform {
		bypass = "on"
	}
	if _, err := tx.Exec(ctx, setScopeSQL, sc.tenant, bypass); err != nil {
		return fmt.Errorf("db: 设置租户上下文: %w", MapError(err))
	}
	parent, _ := ctx.Value(txKey{}).(*txState)
	st := &txState{db: d, tx: tx, scope: sc, opts: opts, parent: parent}
	if err := fn(context.WithValue(ctx, txKey{}, st)); err != nil {
		return err
	}
	committed = true // 无论提交成功与否，连接都已结束事务，无需再回滚
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: 提交事务: %w", MapError(err))
	}
	return nil
}

// rollback 回滚事务；事务已结束（pgx.ErrTxClosed）不视为错误。
func rollback(ctx context.Context, tx pgx.Tx) error {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	if err := tx.Rollback(rctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return err
	}
	return nil
}

// backoff 返回第 attempt 次重试（从 0 开始）前的等待时长：指数增长、封顶，并在 [d/2, d] 内抖动。
func (d *DB) backoff(attempt int) time.Duration {
	delay := d.retry.baseDelay
	for i := 0; i < attempt && delay < d.retry.maxDelay; i++ {
		delay *= 2
	}
	delay = min(delay, d.retry.maxDelay)
	if delay <= 1 {
		return delay
	}
	half := int64(delay / 2)
	return time.Duration(half + d.jitter(half+1))
}

// wait 等待 delay 或 ctx 结束。
func (d *DB) wait(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	t := d.clock.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}
