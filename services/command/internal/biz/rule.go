package biz

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// RuleCreator 只用于已绑定规则动作的命令，不能伪装授权用户。
const RuleCreator = "system:rule"

// RuleGrant 是控制动作的不可变授权依据，始终要求直接用户和 ALL 范围。
type RuleGrant struct {
	AuthorizerID         uuid.UUID `json:"authorizer_id"`
	TenantEpoch          int64     `json:"tenant_epoch"`
	PrincipalEpoch       int64     `json:"principal_epoch"`
	GrantEpoch           int64     `json:"grant_epoch"`
	RequiredPermissions  []string  `json:"required_permissions"`
	MembershipDigest     [32]byte  `json:"membership_digest"`
	TargetPolicyRevision int64     `json:"target_policy_revision"`
	TargetPolicyDigest   [32]byte  `json:"target_policy_digest"`
	ProductID            uuid.UUID `json:"product_id"`
	ModelVersion         int64     `json:"model_version"`
	ScriptVersion        int64     `json:"script_version"`
}

// WriteState 单独保存接入侧是否可能写出的事实，不从指令状态或报文 ID 推断。
type WriteState string

// 写出证据。仅 READY 可发起新尝试，UNKNOWN 只允许补充回执。
const (
	RuleReady   WriteState = "READY"
	RuleSending WriteState = "SENDING"
	RuleWritten WriteState = "WRITTEN"
	RuleUnknown WriteState = "UNKNOWN"
)

// RuleAction 与 command 同事务提交，独立于短期请求缓存，跨月定位原指令。
type RuleAction struct {
	RuleID, VersionID, ActionID uuid.UUID
	RequestID                   uuid.UUID
	RequestHash                 [32]byte
	Grant                       RuleGrant
	RootMID, CausationMID       uuid.UUID
	Hop                         int32
	IssuedAt, ExpireAt          time.Time
	State                       WriteState
	Generation                  int64
	PayloadDigest               [32]byte
	FirstAttemptAt, ReviewAt    time.Time
	ReviewTrigger               string
}

// RuleInput 带原始控制意图和经规范化摘要约束的输入。
type RuleInput struct {
	Input
	TenantID uuid.UUID
	Action   RuleAction
}

// DispatchPermit 绑定一次性规则许可和 IAM 撤权广播的在途失效检查。
type DispatchPermit struct {
	Until       time.Time
	CanDispatch func() bool
}

// RuleAuthority 只执行主库强复核，不使用入站令牌或人工主体的权限缓存。
type RuleAuthority interface {
	Target(context.Context, Key) (Device, error)
	Permit(context.Context, Command) (DispatchPermit, error)
}

// ErrEpochRegression 指示读到了比动作原授权更低的代次，须停止派发并告警。
var ErrEpochRegression = errors.New("command: 授权代次倒退")

func ruleCaller(ctx context.Context, tenant uuid.UUID) (actor, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeService || p.ID != "rule" || tenant == uuid.Nil ||
		(p.TenantID != "" && p.TenantID != tenant.String()) {
		return actor{}, ErrDenied
	}
	return actor{p, tenant}, nil
}

// GetRuleCommand 仅读取同一租户、同一动作、有效映射下的状态。查询不触发派发。
func (u *UseCase) GetRuleCommand(ctx context.Context, tenant, action uuid.UUID) (Command, error) {
	if _, err := ruleCaller(ctx, tenant); err != nil {
		return Command{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	c, err := u.Store.RuleCommand(ctx, tenant, action, uuid.Nil)
	if err != nil {
		return Command{}, err
	}
	if c.Creator != RuleCreator || c.Rule == nil || c.TenantID != tenant || c.Rule.ActionID != action {
		return Command{}, ErrCommandNotFound
	}
	return c, nil
}

func (c Command) matchesRule(in *RuleInput) bool {
	return c.TenantID == in.TenantID && c.Creator == RuleCreator && c.Rule != nil &&
		c.Rule.ActionID == in.Action.ActionID && c.Rule.RequestID == in.ID && c.Rule.RequestHash == in.Hash
}

func (u *UseCase) replayRule(ctx context.Context, in *RuleInput) (Command, bool, error) {
	c, err := u.Store.RuleCommand(ctx, in.TenantID, in.Action.ActionID, in.ID)
	if err != nil {
		return Command{}, false, err
	}
	if c.ID == uuid.Nil {
		existing, err := u.Store.Request(ctx, in.TenantID, in.Request)
		if err != nil {
			return Command{}, false, beforeWrite(err)
		}
		if existing.Resource != uuid.Nil {
			// 并发事务可能刚提交。只再读一次映射，不凭短期缓存重建。
			c, err = u.Store.RuleCommand(ctx, in.TenantID, in.Action.ActionID, in.ID)
			if err != nil {
				return Command{}, false, err
			}
			if c.ID == uuid.Nil {
				return Command{}, true, ErrConflict
			}
		} else {
			return Command{}, false, nil
		}
	}
	if !c.matchesRule(in) {
		u.Metrics.RuleDispatch(RequestTrigger, "hash_mismatch")
		return Command{}, true, ErrConflict
	}
	if !c.State.Final() && (c.Mode == Sync || c.DispatchUntil.After(u.Clock.Now())) {
		return Command{}, true, ErrConflict.WithMetadata("command", c.Name())
	}
	return c, true, nil
}

const (
	ruleAsyncBudget    = 5 * time.Second
	ruleDefaultTimeout = 5 * time.Second
)

func (in *RuleInput) budget() time.Duration {
	if in.Kind != Invoke || in.TTL > 0 {
		return ruleAsyncBudget
	}
	// 未指定 TTL 的服务调用在强读 TSL 前还不能区分同步和异步。模型确定后再收紧期限。
	return min(30*time.Second, cmp.Or(in.Timeout, ruleDefaultTimeout)) + 3*time.Second
}

func (u *UseCase) ruleAllowed(tenant uuid.UUID) bool {
	return u.RuleExternal != nil && tenant != uuid.Nil && u.RuleExternal(tenant)
}

// IssueRuleCommand 在已提交的动作上接管唯一一条命令。已受理时返回原指令，不重复执行构建和派发。
func (u *UseCase) IssueRuleCommand(ctx context.Context, in RuleInput) (Command, error) {
	a, err := ruleCaller(ctx, in.TenantID)
	if err != nil {
		return Command{}, err
	}
	start := u.Clock.Now()
	ctx, cancel := context.WithTimeout(ctx, in.budget())
	defer cancel()
	if original, found, err := u.replayRule(ctx, &in); found || err != nil {
		return original, err
	}
	// 回退仍可核实已接管动作的原结果，但不能为未接管动作创建命令。
	if !u.ruleAllowed(in.TenantID) {
		return Command{}, ErrDenied
	}
	c, p, err := u.prepareRule(ctx, a, &in, start)
	if err != nil {
		return Command{}, err
	}
	if c.Mode == Async {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, ruleAsyncBudget-u.Clock.Since(start))
		defer stop()
	}
	return u.acceptRule(ctx, &in, dispatch{command: c, trigger: RequestTrigger, start: start, product: p})
}

func (u *UseCase) acceptRule(ctx context.Context, in *RuleInput, job dispatch) (Command, error) {
	var slot *occupancy
	var err error
	c := &job.command
	if c.Mode == Sync {
		slot, err = u.reserve(ctx, c.TenantID, job.start, c.Deadline.Sub(c.CreatedAt))
		if err != nil {
			return Command{}, err
		}
		defer slot.done()
	}
	job.session, job.lookupErr = u.Sessions.Lookup(ctx, *c)
	if !u.ruleAllowed(c.TenantID) {
		return Command{}, ErrDenied
	}
	now := u.Clock.Now().Truncate(time.Microsecond)
	if !now.Before(c.Deadline) || (c.Mode == Async && c.Rule.ExpireAt.Sub(now) < 10*time.Second) {
		return Command{}, errorx.InvalidField("expire_time", "规则执行期限不足")
	}
	c.DispatchUntil = now.Add(lease)
	c.Rule.ReviewAt, c.Rule.ReviewTrigger = c.DispatchUntil, SweepTrigger
	if err = u.Store.Create(ctx, *c, in.Request); err != nil {
		return u.ruleCreateError(ctx, in, err)
	}
	var current Command
	if c.Mode == Sync {
		current, err = u.synchronous(ctx, job, slot)
	} else {
		current, err = u.asynchronous(ctx, job)
	}
	// 终态业务错误已落库。返回权威快照，不允许凭可重试 RPC 错误重新构造动作。
	if current.State.Final() && current.Rule != nil {
		return current, nil
	}
	if err != nil {
		return Command{}, err
	}
	return u.GetRuleCommand(ctx, in.TenantID, in.Action.ActionID)
}

func (u *UseCase) ruleCreateError(ctx context.Context, in *RuleInput, err error) (Command, error) {
	if !errors.Is(err, ErrDuplicate) {
		return Command{}, err
	}
	original, found, e := u.replayRule(ctx, in)
	if found || e != nil {
		return original, e
	}
	return Command{}, ErrConflict
}

func (r *RuleAction) validAt(now time.Time) bool {
	return !r.IssuedAt.After(now) && now.Sub(r.IssuedAt) <= 7*24*time.Hour && now.Before(r.ExpireAt) &&
		r.ExpireAt.Sub(r.IssuedAt) <= 24*time.Hour
}

func (u *UseCase) prepareRule(ctx context.Context, a actor, in *RuleInput, now time.Time) (Command, Product, error) {
	r := &in.Action
	if !r.validAt(now) {
		return Command{}, Product{}, errorx.InvalidField("issue_time", "规则签发时间或执行期限无效")
	}
	if !r.Grant.authorizes(in.Kind) || u.Rules == nil {
		return Command{}, Product{}, ErrRuleRevoked
	}
	device := Key{TenantID: in.TenantID, ID: in.DeviceID}
	d, p, err := u.ruleDevice(ctx, device, r.Grant)
	if err != nil {
		return Command{}, Product{}, err
	}
	plan, err := u.validate(ctx, in.Input, p)
	if e, ok := errors.AsType[*tsl.ValueError](err); ok {
		return Command{}, Product{}, ErrParameter.WithMetadata("identifier", e.Identifier)
	}
	if err != nil {
		return Command{}, Product{}, err
	}
	input := in.Input
	if plan.mode == Sync {
		input.Timeout = cmp.Or(input.Timeout, ruleDefaultTimeout)
	} else {
		input.TTL = cmp.Or(input.TTL, 24*time.Hour)
	}
	c, err := u.build(ctx, a, d, plan, input)
	if err != nil {
		return Command{}, Product{}, err
	}
	if c.Deadline.After(r.ExpireAt) {
		c.Deadline = r.ExpireAt.Truncate(time.Microsecond)
	}
	if !c.CreatedAt.Before(c.Deadline) || c.Mode == Async && c.Deadline.Sub(c.CreatedAt) < 10*time.Second {
		return Command{}, Product{}, errorx.InvalidField("expire_time", "规则执行期限不足")
	}
	r.RequestID, r.RequestHash, r.State = in.ID, in.Hash, RuleReady
	c.Rule = r
	if _, err = u.approval(c); err != nil {
		return Command{}, Product{}, err
	}
	return c, p, nil
}

// ControlPermissions 返回 command 可向 IAM 强复核的最低权限集合。其他上游权限由 rule 复核。
func (c Command) ControlPermissions() []string {
	kind, _ := c.selection()
	return controlPermissions(kind)
}

func controlPermissions(kind Kind) []string {
	permission := map[Kind]string{
		Set: "command:property:set", Invoke: "command:service:invoke", Custom: "command:message:send",
	}[kind]
	return []string{permission, "device:device:read", "product:thingModel:read", "rule:rule:publish"}
}

func (g *RuleGrant) authorizes(kind Kind) bool {
	if !slices.IsSorted(g.RequiredPermissions) {
		return false
	}
	for _, required := range controlPermissions(kind) {
		if required == "" || !slices.Contains(g.RequiredPermissions, required) {
			return false
		}
	}
	return true
}

func (u *UseCase) ruleDevice(ctx context.Context, key Key, g RuleGrant) (Device, Product, error) {
	d, err := u.Rules.Target(ctx, key)
	if err != nil {
		return Device{}, Product{}, ruleDependency(err)
	}
	if d.ProductID != g.ProductID || d.Name == "" {
		return Device{}, Product{}, ErrRuleRevoked
	}
	product := Key{TenantID: key.TenantID, ID: d.ProductID}
	p, err := u.Products.Current(ctx, product)
	if err != nil {
		return Device{}, Product{}, ruleDependency(err)
	}
	if p.Key != product || p.ProductKey == "" || p.ModelVersion != g.ModelVersion ||
		p.ScriptVersion != g.ScriptVersion {
		return Device{}, Product{}, ErrRuleRevoked
	}
	return d, p, nil
}

func ruleDependency(err error) error {
	if errors.Is(err, ErrRuleRevoked) || errors.Is(err, ErrDeviceNotFound) || errors.Is(err, ErrProductNotFound) ||
		errors.Is(err, ErrDenied) {
		return ErrRuleRevoked
	}
	return ErrUnavailable.WithCause(err)
}

func (c Command) selection() (Kind, rulecommand.Selection) {
	sel := rulecommand.Selection{
		TenantID: c.TenantID.String(), ProductID: c.ProductID.String(),
		ModelVersion: c.Rule.Grant.ModelVersion, ScriptVersion: c.Rule.Grant.ScriptVersion,
	}
	switch {
	case c.Type == Custom:
		sel.Kind = "message"
		if path, ok := strings.CutPrefix(c.Topic, topic.UserTopic(c.ProductKey, c.DeviceName, "")); ok {
			sel.Identifiers = []string{path}
		}
		return Custom, sel
	case c.Method == setMethod:
		sel.Kind, sel.Identifiers = "set", c.PropertyIDs
		return Set, sel
	default:
		sel.Kind = "invoke"
		if service, ok := strings.CutPrefix(c.Method, "thing.service."); ok {
			sel.Identifiers = []string{service}
		}
		return Invoke, sel
	}
}

func (u *UseCase) approval(c Command) (rulecommand.Approval, error) {
	kind, sel := c.selection()
	approval, err := u.Targets.Check(sel)
	g := c.Rule.Grant
	if err != nil || g.TargetPolicyRevision != u.Targets.Revision() || g.TargetPolicyDigest != approval.Digest {
		return rulecommand.Approval{}, ErrRuleUnsafe
	}
	if !g.authorizes(kind) {
		return rulecommand.Approval{}, ErrRuleRevoked
	}
	if kind == Custom && approval.VerifyKey && !rulecommand.HasBusinessKey(c.Payload, true, c.Rule.ActionID.String()) {
		return rulecommand.Approval{}, ErrRuleUnsafe
	}
	return approval, nil
}
