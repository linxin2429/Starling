package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现会话吊销、uv 下限与纪元（设计第 5.1、5.6、6.1 节，ADR-0031）：已认证请求的状态判定（Guard，实现 UserGuard，
// 另为 T3 的 AK 路径提供租户段预过滤与 nonce 之后的判定）、吊销事件的应用、纪元的覆盖与 DLQ 后的后台处置。

// 纪元写入原因（iot_apigw_revocation_epoch_resets_total 的 reason）。
const (
	EpochResetMissing     = "missing"
	EpochResetConsumerGap = "consumer_gap"
	EpochResetDLQ         = "dlq"
	EpochResetManual      = "manual"
)

// 吊销事件的种类与结果（iot_apigw_revocation_events_total 的 kind、result）。
const (
	RevocationKindSession     = "session"
	RevocationKindUserVersion = "user_version"

	RevocationApplied = "applied"
	RevocationExpired = "expired"
	RevocationInvalid = "invalid"
	RevocationError   = "error"
)

// unknownWaitShare 是未知租户回源等待占请求剩余截止时间的上限比例（20%，设计第 5.4 节）。
const unknownWaitShare = 5

// ErrEventExpired 表示吊销事件已超过 revocation.entry_ttl（受影响的令牌都已过期），确认并跳过。
var ErrEventExpired = errors.New("apigw: 吊销事件已过期")

// GuardConfig 是状态判定的参数。
type GuardConfig struct {
	// EntryTTL 为吊销条目保留时长与纪元恢复窗口（revocation.entry_ttl）。
	EntryTTL time.Duration
	// EpochSkew 为纪元判定的时钟余量（revocation.epoch_skew）。
	EpochSkew time.Duration
	// SignatureWindow 为 AK/SK 签名时间窗（aksk.window）；nonce 恢复窗口为其 2 倍。
	SignatureWindow time.Duration
	// UnknownWait 为未知租户回源的同步等待上限（tenant_state.unknown_wait）。
	UnknownWait time.Duration
}

// Guard 是已认证请求的状态判定（实现 UserGuard）：会话吊销、租户封禁、纪元与 uv 下限，以及代租户的校验与主体改写。
// 所需状态以一次 StateReader 往返读取；表未同步时触发异步重建并 fail closed。可并发使用。
type Guard struct {
	states  StateReader
	epochs  *Epochs
	tenants *TenantStates
	clock   clock.Clock
	cfg     GuardConfig
}

var _ UserGuard = (*Guard)(nil)

// NewGuard 创建状态判定。
func NewGuard(states StateReader, epochs *Epochs, tenants *TenantStates, clk clock.Clock, cfg GuardConfig,
) (*Guard, error) {
	if states == nil || epochs == nil || tenants == nil || clk == nil {
		return nil, errors.New("apigw: 状态判定需要状态读取、纪元、租户状态表与时钟")
	}
	if cfg.EntryTTL <= 0 || cfg.EpochSkew < 0 || cfg.SignatureWindow <= 0 || cfg.UnknownWait <= 0 {
		return nil, errors.New("apigw: 状态判定参数非法")
	}
	return &Guard{states: states, epochs: epochs, tenants: tenants, clock: clk, cfg: cfg}, nil
}

// Check 实现 UserGuard（设计第 5.1、5.4 节）。判定顺序：代租户头（非 padm → TENANT_MISMATCH，格式 → INVALID_ARGUMENT）
// → 一次读取 → 表未同步（503，触发重建）→ 会话吊销（SESSION_REVOKED）→ 本人租户（未知时回源等待，停用 →
// TENANT_DISABLED）→ 目标租户（确定不存在 → TENANT_NOT_FOUND，停用且不是 GET → TENANT_DISABLED）→ 纪元（缺失时初始化）
// → uv 下限与纪元窗口（TOKEN_REFRESH_REQUIRED）。即吊销优先于封禁、封禁优先于刷新。
func (g *Guard) Check(ctx context.Context, tok UserToken, req UserRequest) (*principal.Principal, error) {
	ref, err := sessionOf(tok)
	if err != nil {
		return nil, err
	}
	target, delegated, err := delegationTarget(tok, ref.TenantID, req.TargetTenant)
	if err != nil {
		return nil, err
	}
	tenants := []uuid.UUID{ref.TenantID}
	if delegated {
		tenants = append(tenants, target)
	}
	snap, err := g.read(ctx, StateQuery{Session: &ref, Epoch: true, Tenants: tenants})
	if err != nil {
		return nil, err
	}
	if snap.SessionRevoked {
		return nil, ErrSessionRevoked
	}
	if err := g.checkTenants(ctx, snap, ref.TenantID, target, delegated, req.Method); err != nil {
		return nil, err
	}
	if err := g.checkFreshness(ctx, snap, tok); err != nil {
		return nil, err
	}
	p := tok.Principal()
	if delegated {
		p = Delegate(p, target)
	}
	return p, nil
}

// checkTenants 判定本人租户与代租户目标租户的封禁状态：本人租户停用 → TENANT_DISABLED；目标租户停用时只放行 GET
// （供平台人员只读调查，设计第 5.4 节）。
func (g *Guard) checkTenants(ctx context.Context, snap StateSnapshot, home, target uuid.UUID, delegated bool,
	method string,
) error {
	h, err := g.tenantEntry(ctx, snap, home, false)
	if err != nil {
		return err
	}
	if h.Status == TenantDisabled {
		return ErrTenantDisabled
	}
	if !delegated {
		return nil
	}
	t, err := g.tenantEntry(ctx, snap, target, true)
	if err != nil {
		return err
	}
	if t.Status == TenantDisabled && method != methodGet {
		return ErrTenantDisabled
	}
	return nil
}

// checkFreshness 判定令牌是否需要刷新：uv 低于下限，或纪元未满 entry_ttl 且 iat 早于纪元加余量（纪元缺失时先初始化）。
func (g *Guard) checkFreshness(ctx context.Context, snap StateSnapshot, tok UserToken) error {
	epoch, err := g.epoch(ctx, snap)
	if err != nil {
		return err
	}
	if tok.UserVersion < snap.MinUserVersion ||
		g.inRecovery(epoch, g.cfg.EntryTTL) && tok.IssuedAt.Before(epoch.Add(g.cfg.EpochSkew)) {
		return ErrTokenRefreshRequired
	}
	return nil
}

// TenantPrecheck 是 AK 缓存未命中、回源之前的租户段预过滤结果（设计第 5.2 节，T3 使用）。
type TenantPrecheck int

// 预过滤结果。
const (
	// PrecheckActive 表示租户在表中且正常，可以回源。
	PrecheckActive TenantPrecheck = iota + 1
	// PrecheckDisabled 表示租户已停用（T3 返回 SIGNATURE_INVALID，不回源）。
	PrecheckDisabled
	// PrecheckUnknown 表示租户不在表中（T3 返回 SIGNATURE_INVALID，不回源，也不触发重建）。
	PrecheckUnknown
)

// PrecheckTenant 读取 AK 租户段的封禁字段（T3 的租户段预过滤）：表未同步时触发异步重建并返回 ErrStateUnavailable，
// Valkey 失败返回 ErrStateUnavailable；认证之前的路径遇到未知租户不触发重建。
func (g *Guard) PrecheckTenant(ctx context.Context, tenant uuid.UUID) (TenantPrecheck, error) {
	snap, err := g.read(ctx, StateQuery{Tenants: []uuid.UUID{tenant}})
	if err != nil {
		return 0, err
	}
	e, ok := snap.Tenants[tenant]
	switch {
	case !ok:
		return PrecheckUnknown, nil
	case e.Status == TenantDisabled:
		return PrecheckDisabled, nil
	default:
		return PrecheckActive, nil
	}
}

// CheckApp 是 AK 路径在 nonce 占用之后的判定（设计第 5.2、6.1 节，T3 使用）：一次读取应用租户的封禁字段与纪元；
// 表未同步 503；租户未知时回源等待（同本人租户）；停用 → TENANT_DISABLED；纪元缺失时初始化；nonce 恢复窗口
// （纪元未满 2 × 签名时间窗）内签名时间戳早于纪元加余量（按秒截断后比较）→ SIGNATURE_EXPIRED。
func (g *Guard) CheckApp(ctx context.Context, tenant uuid.UUID, signedAt time.Time) error {
	snap, err := g.read(ctx, StateQuery{Epoch: true, Tenants: []uuid.UUID{tenant}})
	if err != nil {
		return err
	}
	e, err := g.tenantEntry(ctx, snap, tenant, false)
	if err != nil {
		return err
	}
	if e.Status == TenantDisabled {
		return ErrTenantDisabled
	}
	epoch, err := g.epoch(ctx, snap)
	if err != nil {
		return err
	}
	if g.inRecovery(epoch, 2*g.cfg.SignatureWindow) &&
		signedAt.Truncate(time.Second).Before(epoch.Add(g.cfg.EpochSkew).Truncate(time.Second)) {
		return ErrSignatureExpired
	}
	return nil
}

// read 执行一次状态读取；表未同步时触发异步重建并返回 ErrStateUnavailable。
func (g *Guard) read(ctx context.Context, q StateQuery) (StateSnapshot, error) {
	snap, err := g.states.ReadState(ctx, q)
	if err != nil {
		return StateSnapshot{}, err
	}
	if !snap.Synced {
		g.tenants.Trigger(RebuildUnsynced)
		return StateSnapshot{}, ErrStateUnavailable
	}
	return snap, nil
}

// tenantEntry 返回租户条目；不在表中时按 iam 契约回源（触发重建并等待，时长取 unknown_wait 与请求剩余截止时间的 20%
// 中的较小者）。对账后仍不存在：代租户目标且结论确定时为 TENANT_NOT_FOUND，其余（本人租户、超时、只能复用
// 更早的重建、重建失败）为 ErrTenantUnknown（503）。请求 ctx 已取消或到期时原样返回 ctx 错误。
func (g *Guard) tenantEntry(ctx context.Context, snap StateSnapshot, tenant uuid.UUID, target bool,
) (TenantEntry, error) {
	if e, ok := snap.Tenants[tenant]; ok {
		return e, nil
	}
	l, err := g.tenants.awaitTenant(ctx, tenant, g.unknownWait(ctx))
	switch {
	case ctx.Err() != nil:
		// 客户端断开或请求截止时间到：保留 ctx 错误（errorx.From → CANCELED 499 / TIMEOUT 504，认证结果计 unavailable），不计 tenant_unknown
		return TenantEntry{}, ctx.Err()
	case err != nil:
		return TenantEntry{}, fmt.Errorf("%w: 租户 %s 回源失败: %w", ErrTenantUnknown, tenant, err)
	case l.found:
		return l.entry, nil
	case l.definitive && target:
		return TenantEntry{}, ErrTenantNotFound.WithMetadata(MetadataTenantID, tenant.String())
	default:
		return TenantEntry{}, fmt.Errorf("%w: 租户 %s 回源后仍不在租户状态表中", ErrTenantUnknown, tenant)
	}
}

// unknownWait 返回未知租户回源的等待时长：unknown_wait 与请求剩余截止时间的 20% 中的较小者。
func (g *Guard) unknownWait(ctx context.Context) time.Duration {
	wait := g.cfg.UnknownWait
	if dl, ok := ctx.Deadline(); ok {
		wait = min(wait, g.clock.Until(dl)/unknownWaitShare)
	}
	return max(wait, 0)
}

// epoch 返回快照中的纪元；缺失时以 SET NX 初始化（计 missing）。
func (g *Guard) epoch(ctx context.Context, snap StateSnapshot) (time.Time, error) {
	if snap.EpochPresent {
		return snap.Epoch, nil
	}
	return g.epochs.Init(ctx)
}

// inRecovery 判断纪元是否仍在长度为 window 的恢复窗口内。
func (g *Guard) inRecovery(epoch time.Time, window time.Duration) bool {
	return g.clock.Since(epoch) < window
}

// sessionOf 解析令牌中的租户、会话与用户 ID（iam 签发的都是 UUID）；非法时按 TOKEN_INVALID 拒绝。
func sessionOf(tok UserToken) (SessionRef, error) {
	tid, err1 := uuid.Parse(tok.TenantID)
	sid, err2 := uuid.Parse(tok.SessionID)
	uid, err3 := uuid.Parse(tok.Subject)
	if err := errors.Join(err1, err2, err3); err != nil {
		return SessionRef{}, ErrTokenInvalid.WithCause(err)
	}
	return SessionRef{TenantID: tid, SessionID: sid, UserID: uid}, nil
}

// Epochs 维护吊销表纪元并记录写入原因。可并发使用。
type Epochs struct {
	store   EpochStore
	metrics RevocationMetrics
}

// NewEpochs 创建纪元维护。
func NewEpochs(store EpochStore, metrics RevocationMetrics) (*Epochs, error) {
	if store == nil || metrics == nil {
		return nil, errors.New("apigw: 纪元维护需要存储与指标")
	}
	return &Epochs{store: store, metrics: metrics}, nil
}

// Init 在纪元缺失时初始化（请求路径，SET NX），本次写入生效时计 missing。
func (e *Epochs) Init(ctx context.Context) (time.Time, error) {
	epoch, created, err := e.store.InitEpoch(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if created {
		e.metrics.EpochReset(EpochResetMissing)
	}
	return epoch, nil
}

// Reset 覆盖纪元并等待落盘（reason 为 consumer_gap / dlq / manual），成功后计数。
func (e *Epochs) Reset(ctx context.Context, reason string) (time.Time, error) {
	epoch, err := e.store.ResetEpoch(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("覆盖吊销表纪元（%s）: %w", reason, err)
	}
	e.metrics.EpochReset(reason)
	return epoch, nil
}

// RevocationApplier 应用 dom.iam.token.revoked（设计第 5.6 节）：会话取并集、uv 取最大值，ack 前 WAITAOF。可并发使用。
type RevocationApplier struct {
	writer   RevocationWriter
	metrics  RevocationMetrics
	clock    clock.Clock
	entryTTL time.Duration
}

// NewRevocationApplier 创建吊销事件的应用用例；entryTTL 为 revocation.entry_ttl。
func NewRevocationApplier(writer RevocationWriter, metrics RevocationMetrics, clk clock.Clock, entryTTL time.Duration,
) (*RevocationApplier, error) {
	if writer == nil || metrics == nil || clk == nil || entryTTL <= 0 {
		return nil, errors.New("apigw: 吊销事件应用需要写入端、指标、时钟与条目保留时长")
	}
	return &RevocationApplier{writer: writer, metrics: metrics, clock: clk, entryTTL: entryTTL}, nil
}

// Apply 应用一条吊销事件：非法返回 ErrInvalidEvent（转入 DLQ）；现在 − occur_time ≥ entry_ttl 返回 ErrEventExpired
// （确认并跳过，受影响的令牌都已过期）；写入失败或 WAITAOF 计数不足原样返回（退避重投）；成功后观测生效延迟。
func (a *RevocationApplier) Apply(ctx context.Context, r Revocation) error {
	kind := RevocationKindSession
	if r.RefreshAllowed {
		kind = RevocationKindUserVersion
	}
	if err := validRevocation(r); err != nil {
		a.metrics.RevocationEvent(kind, RevocationInvalid)
		return fmt.Errorf("%w: 吊销事件（用户 %s）: %w", ErrInvalidEvent, r.UserID, err)
	}
	if a.clock.Since(r.OccurTime) >= a.entryTTL {
		a.metrics.RevocationEvent(kind, RevocationExpired)
		return ErrEventExpired
	}
	if err := a.writer.ApplyRevocation(ctx, r, a.entryTTL); err != nil {
		a.metrics.RevocationEvent(kind, RevocationError)
		return fmt.Errorf("写入吊销条目（用户 %s）: %w", r.UserID, err)
	}
	a.metrics.RevocationEvent(kind, RevocationApplied)
	a.metrics.RevocationLag(a.clock.Since(r.OccurTime).Seconds())
	return nil
}

// Reject 记录一条无法解码的吊销事件（计 invalid），返回包装了 ErrInvalidEvent 的错误（转入 DLQ）。
func (a *RevocationApplier) Reject(cause error) error {
	a.metrics.RevocationEvent(RevocationKindSession, RevocationInvalid)
	return fmt.Errorf("%w: 吊销事件: %w", ErrInvalidEvent, cause)
}

// validRevocation 校验吊销事件：refresh_allowed 为 false 时须列出会话，为 true 时须给出正的 uv 下限。
func validRevocation(r Revocation) error {
	switch {
	case r.TenantID == uuid.Nil || r.UserID == uuid.Nil:
		return errors.New("缺少租户或用户 ID")
	case r.OccurTime.IsZero():
		return errors.New("缺少 occur_time")
	case !r.RefreshAllowed && len(r.SessionIDs) == 0:
		return errors.New("refresh_allowed 为 false 时 session_ids 不能为空")
	case r.RefreshAllowed && r.MinUserVersion < 1:
		return errors.New("refresh_allowed 为 true 时 min_user_version 须为正数")
	}
	for _, s := range r.SessionIDs {
		if s == uuid.Nil {
			return errors.New("session_ids 含空 ID")
		}
	}
	return nil
}

// Recovery 是消息转入 DLQ 后的后台处置（设计第 5.6、5.7 节）：OnDeadLetter 只置待处理标记（Trigger，不阻塞消费），
// Run 在后台执行 action，失败按 1s 起、上限 30s 退避重试直到成功；成功后清除标记。标记只在进程内，重启不保留。
// action 自行记录失败原因（每次失败只记一次），Run 只记录完成。
type Recovery struct {
	name    string
	action  func(ctx context.Context) error
	clock   clock.Clock
	logger  *slog.Logger
	backoff Backoff
	pending chan struct{}
}

// Backoff 是 1s 起翻倍、上限 Max 的退避。
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// Delay 返回第 attempt 次（从 1 开始）失败后的等待时长。
func (b Backoff) Delay(attempt int) time.Duration {
	d := b.Base
	for i := 1; i < attempt && d < b.Max; i++ {
		d *= 2
	}
	return min(d, b.Max)
}

// DefaultRecoveryBackoff 是后台处置与启动重建的退避：1s 起、上限 30s（ADR-0031 约定 3、4）。
var DefaultRecoveryBackoff = Backoff{Base: time.Second, Max: 30 * time.Second}

// NewRecovery 创建后台处置；name 用于日志。
func NewRecovery(name string, action func(ctx context.Context) error, clk clock.Clock, logger *slog.Logger,
	backoff Backoff,
) *Recovery {
	return &Recovery{
		name: name, action: action, clock: clk, logger: logger, backoff: backoff, pending: make(chan struct{}, 1),
	}
}

// Trigger 置待处理标记（不阻塞；已有标记时合并）。
func (r *Recovery) Trigger() {
	select {
	case r.pending <- struct{}{}:
	default:
	}
}

// Run 是后台处置组件：等待标记，执行 action 直到成功，阻塞直到 ctx 取消。
func (r *Recovery) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.pending:
		}
		if !RetryUntil(ctx, r.clock, r.backoff, r.action) {
			return nil
		}
		r.logger.InfoContext(ctx, "DLQ 后台处置完成", "recovery", r.name)
	}
}

// RetryUntil 执行 fn 直到成功（返回 true）或 ctx 取消（返回 false），失败按 backoff 等待。
func RetryUntil(ctx context.Context, clk clock.Clock, backoff Backoff, fn func(ctx context.Context) error) bool {
	for attempt := 1; ; attempt++ {
		if err := fn(ctx); err == nil {
			return true
		}
		timer := clk.NewTimer(backoff.Delay(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C():
		}
	}
}
