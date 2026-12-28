package biz

import (
	"context"
	"math"
	"time"

	"github.com/google/uuid"
)

// SecurityDelay 是 UTC 分钟结束到封口汇总的最大上报时限。
const SecurityDelay = 30 * time.Second

// SecurityWindow 只记录已确认租户的计数，不包含账号、地址或凭据。
type SecurityWindow struct {
	TenantID, BootID, RequestID uuid.UUID
	Start, End                  time.Time
	AuthFailures, ShortSessions int64
	Complete                    bool
	Retired                     bool `json:",omitzero"`
}

func (w SecurityWindow) validate() error {
	switch {
	case w.TenantID == uuid.Nil || w.BootID == uuid.Nil:
		return InvalidField("boot_id", "须指定租户与启动实例")
	case w.RequestID.Version() != 4 || w.RequestID.Variant() != uuid.RFC4122:
		return InvalidField("request_id", "须为 UUIDv4")
	case w.Start.IsZero() || !w.Start.Equal(w.Start.Truncate(time.Minute)) || !w.Start.Add(time.Minute).Equal(w.End):
		return InvalidField("window_start", "按 UTC 分钟对齐连续的一分钟")
	case w.Retired && (!w.Complete || w.AuthFailures != 0 || w.ShortSessions != 0):
		return InvalidField("retired", "只允许已确认无活动的完整零桶退场")
	case w.AuthFailures < 0 || w.ShortSessions < 0:
		return InvalidField("auth_failures", "计数必须非负")
	default:
		return nil
	}
}

// SecurityKind 是设备服务有权产生的三类规范样本。
type SecurityKind string

// 固定的安全样本类型，与事件中的类型一一对应。
const (
	SecurityAuth  SecurityKind = "AUTH_FAILURE"
	SecurityFlap  SecurityKind = "CONNECTION_FLAP"
	SecurityQuota SecurityKind = "QUOTA_NEAR_LIMIT"
)

// SecuritySample 是按租户与窗口唯一的最终事实。计数缺席表示无法证明，绝不作为零使用。
type SecuritySample struct {
	Kind         SecurityKind
	Start, End   time.Time
	Value, Limit *int64
	Complete     bool
}

// SecurityRepo 位于租户事务内，窗口接收与汇总以租户和窗口键互斥。
type SecurityRepo interface {
	AcceptWindow(ctx context.Context, w SecurityWindow) (duplicate bool, err error)
	RecentWindows(ctx context.Context, tenant uuid.UUID, end time.Time) ([]SecurityWindow, error)
	DeviceUsage(ctx context.Context, tenant uuid.UUID) (value int64, found bool, err error)
	AppendSample(ctx context.Context, tenant uuid.UUID, s SecuritySample) (inserted bool, err error)
	PurgeSamples(ctx context.Context, tenant uuid.UUID, end time.Time) (int64, error)
	PurgeScope(ctx context.Context, tenant uuid.UUID, before time.Time) (int64, error)
}

// SecurityUsecase 接收不可变窗口，聚合安全事实，并负责逐租户清理。
type SecurityUsecase struct{ d SecurityDeps }

// NewSecurityUsecase 绑定设备库与可靠事件端口。
func NewSecurityUsecase(d SecurityDeps) *SecurityUsecase { return &SecurityUsecase{d: d} }

// Report 在验证计数后短事务接管，同一份请求在封口后的重试仍可确认。
func (u *SecurityUsecase) Report(ctx context.Context, w SecurityWindow) (bool, error) {
	if err := w.validate(); err != nil {
		return false, err
	}
	var duplicate bool
	err := u.d.Tx.InTx(ctx, w.TenantID, func(ctx context.Context) error {
		var err error
		duplicate, err = u.d.Repo.AcceptWindow(ctx, w)
		return err
	})
	if err != nil {
		return false, err
	}
	return duplicate, nil
}

// 退场必须有显式证据。长连接也会连续产生零桶，不能靠缺报推断节点停止采集。
type bootCoverage struct {
	current, previous *SecurityWindow
}

func recentCoverage(end time.Time, rows []SecurityWindow) map[uuid.UUID]*bootCoverage {
	boots := make(map[uuid.UUID]*bootCoverage)
	for i := range rows {
		w := &rows[i]
		if w.End.After(end) {
			continue
		}
		b := boots[w.BootID]
		if b == nil {
			b = &bootCoverage{}
			boots[w.BootID] = b
		}
		if w.End.Equal(end) {
			b.current = w
		} else if b.previous == nil || b.previous.End.Before(w.End) {
			b.previous = w
		}
	}
	return boots
}

func (b *bootCoverage) continuous(end time.Time) bool {
	return b.previous != nil && !b.previous.Retired && b.previous.End.Equal(end.Add(-time.Minute))
}

func mqttSamples(end time.Time, rows []SecurityWindow) []SecuritySample {
	var auth, flap int64
	complete, active, observed, overflow := true, false, false, false
	for _, boot := range recentCoverage(end, rows) {
		w := boot.current
		if w == nil && boot.previous != nil && boot.previous.Retired {
			continue
		}
		active = true
		if w == nil {
			complete = false
			continue
		}
		observed = true
		complete = complete && w.Complete && boot.continuous(end)
		if w.AuthFailures > math.MaxInt64-auth || w.ShortSessions > math.MaxInt64-flap {
			overflow = true
			continue
		}
		auth += w.AuthFailures
		flap += w.ShortSessions
	}
	if !active {
		return nil
	}
	a := SecuritySample{Kind: SecurityAuth, Start: end.Add(-time.Minute), End: end, Complete: complete && !overflow}
	b := a
	b.Kind = SecurityFlap
	if observed && !overflow {
		a.Value, b.Value = &auth, &flap
	}
	return []SecuritySample{a, b}
}
