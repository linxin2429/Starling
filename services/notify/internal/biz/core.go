package biz

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	jsonopts "encoding/json"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Actor 表示已验证的直接用户，所有本人资源仅按 UserID 查询。
type Actor struct {
	TenantID, UserID uuid.UUID
	All              bool
}

// Direct 从内部认证主体中提取真实租户与用户，拒绝代租户、APP、服务和缺失的主体。
func Direct(ctx context.Context, admin bool) (Actor, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.HomeTenantID != "" || p.PlatformAdmin {
		return Actor{}, ErrDenied
	}
	tenant, err := idgen.Parse(p.TenantID)
	if err != nil || tenant == uuid.Nil {
		return Actor{}, ErrDenied
	}
	user, err := idgen.Parse(p.ID)
	if err != nil || user == uuid.Nil || admin && p.DataScope != principal.ScopeAll {
		return Actor{}, ErrDenied
	}
	return Actor{TenantID: tenant, UserID: user, All: p.DataScope == principal.ScopeAll}, nil
}

// Call 将请求幂等键与主体、完整方法、规范请求摘要绑定。内部补偿的用户 ID 为空，以服务名区分。
type Call struct {
	Actor
	Method, Source string
	RequestID      uuid.UUID
	Digest         []byte
}

// Change 是一次本地事务可回放的结果。审计仅记录资源键和前后状态，不得序列化发送材料。
type Change struct {
	Entity, Action, Name string
	Before, After        string
	Resource             *Resource
	Challenge            *Challenge
	Probe                *Probe
	Notification         *Notification
	Inbox                *InboxMessage
	Preference           *Preference
	Announcement         *AnnouncementView
	// 拒绝核验也须提交失败次数，再返回领域错误。
	VerificationFailed bool
	Noop               bool
}

// Journal 在业务写入的同一租户事务中维护幂等、审计与事务边界。
type Journal interface {
	Tx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error
	Previous(ctx context.Context, call *Call, lock bool) (*Change, error)
	Record(ctx context.Context, call *Call, change *Change) error
}

// Repository 只暴露通知服务所需的事务端口。实现禁止在事务中发起外部交付。
type Repository interface {
	Journal
	Catalog
	Personal
	RecipientsForPlan(ctx context.Context, tenant uuid.UUID, lookups []RecipientLookup) ([]LocalRecipient, error)
	Deliveries
	Tasks
}

// Signals 仅用于提交后的实时提示，业务结果从持久库恢复。
type Signals interface {
	Inbox(ctx context.Context, tenant uuid.UUID, message *InboxMessage) error
}

// Metrics 记录有限枚举与耗时，不接受目标、业务键或地址。
type Metrics interface {
	Request(ctx context.Context, source, result string)
	Target(ctx context.Context, channel, state, reason string)
	Inbox(ctx context.Context, result string, d time.Duration)
	Merged(ctx context.Context, channel string, saved int)
	Integrity(ctx context.Context, stage string)
	SLI(ctx context.Context, objective string, good bool)
}

// System 是控制面和后台工作共用的通知用例。
type System struct {
	repo    Repository
	auth    Authority
	clock   clock.Clock
	ids     idgen.Generator
	key     []byte
	queue   dispatch.Queue
	signals Signals
	metrics Metrics
	policy  int64
	gate    rollout.Gate
}

// New 创建服务用例；key 只用于租户及用途隔离的隐私索引，不能与分页签名共用。
func New(repo Repository, auth Authority, clk clock.Clock, ids idgen.Generator, key []byte,
	signals Signals, metrics Metrics, policy int64, gate rollout.Gate,
) *System {
	return &System{
		repo: repo, auth: monitoredAuthority{auth}, clock: clk, ids: ids, key: append([]byte(nil), key...),
		signals: signals, metrics: metrics, policy: policy, gate: gate,
	}
}

// SetQueue 在启动前注入共享事务的外发队列，运行后不再替换。
func (s *System) SetQueue(q dispatch.Queue) { s.queue = q }

func (s *System) now() time.Time { return s.clock.Now().UTC().Truncate(time.Microsecond) }

func (s *System) sign(tenant uuid.UUID, purpose string, parts ...[]byte) []byte {
	mac := hmac.New(sha256.New, s.key)
	mac.Write(tenant[:])
	mac.Write(binary.BigEndian.AppendUint64(nil, uint64(len(purpose))))
	mac.Write([]byte(purpose))
	for _, part := range parts {
		mac.Write(binary.BigEndian.AppendUint64(nil, uint64(len(part))))
		mac.Write(part)
	}
	return mac.Sum(nil)
}

func (s *System) fingerprint(tenant uuid.UUID, kind string, value any) ([]byte, error) {
	data, err := json.Marshal(value, json.Deterministic(true), jsonopts.FormatDurationAsNano(true))
	if err != nil {
		return nil, fmt.Errorf("notify: 编码审批摘要: %w", err)
	}
	defer clear(data)
	return s.sign(tenant, kind, data), nil
}

// NewCall 对应一项用户请求或内部补偿。请求原文不持久化，避免验证码和地址泄露。
func (s *System) NewCall(actor Actor, source, method, requestID string, raw []byte) (Call, error) {
	call := Call{Actor: actor, Source: source, Method: method}
	if requestID == "" {
		return call, nil
	}
	id, err := idgen.Parse(requestID)
	if err != nil || id.Version() != 4 || id.String() != requestID {
		return Call{}, errorx.InvalidField("request_id", "需要标准 UUIDv4")
	}
	call.RequestID = id
	call.Digest = s.sign(actor.TenantID, "request/"+method, raw)
	return call, nil
}

// prepare 在事务外加载授权与快照；commit 只在短事务内做版本复核和本地写入。
type (
	commit  func(context.Context) (*Change, error)
	prepare func(context.Context) (commit, error)
)

func (s *System) mutate(ctx context.Context, call *Call, build prepare) (*Change, error) {
	if call.RequestID != uuid.Nil {
		old, err := s.repo.Previous(ctx, call, false)
		if err != nil || old != nil {
			return old, err
		}
	}
	ctx, checks := beginChecks(ctx)
	write, err := build(ctx)
	if err != nil {
		return nil, err
	}
	var result *Change
	err = s.repo.Tx(ctx, call.TenantID, func(ctx context.Context) error {
		if call.RequestID != uuid.Nil {
			old, readErr := s.repo.Previous(ctx, call, true)
			if readErr != nil || old != nil {
				result = old
				return readErr
			}
		}
		if !checks.valid() {
			return ErrUnavailable
		}
		changed, writeErr := write(ctx)
		if writeErr != nil {
			return writeErr
		}
		if err := s.repo.Record(ctx, call, changed); err != nil {
			return err
		}
		if !checks.valid() {
			return ErrUnavailable
		}
		result = changed
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
