package purge

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// ParticipantOwner 是编排方的内部方法。进程内直接传编排器，远端传服务客户端适配器。
type ParticipantOwner interface {
	ResolvePurge(context.Context, *commonv1.ResolvePurgeRequest) (*commonv1.ResolvePurgeResponse, error)
	ReportPurge(context.Context, *commonv1.ReportPurgeRequest) (*commonv1.ReportPurgeResponse, error)
}

// Job 仅包含编排方核准的范围与本地进度。跨轮标记由服务自己的事务维护。
type Job struct {
	ID, TenantID uuid.UUID
	Scope        commonv1.PurgeScope
	Round        int32
	ProductID    uuid.UUID
	ProductKey   string
	DeviceIDs    []uuid.UUID
	RequestedAt  time.Time
}

// Permit 绑定一次且仅一次实际删除。未知结果必须由持久化终局凭证结清。
type Permit struct {
	ID, Instance  uuid.UUID
	PostgresBatch bool
	Round         int32
	Store         commonv1.PurgeItem_Store
	Object        string
}

// Work 是一个定制步骤的只读探测结果。WaitUntil 与 Delete 互斥，无待处理项时两者均为空。
// Delete 成功必须表示所有底层请求已经结束。失败或崩溃后执行器改用 Settled 核实。
type Work struct {
	WaitUntil    time.Time
	WaitingFence bool
	// Once 仅供应用库一次性状态变更（例如退还用量），与步骤标记同事务。不用于删除。
	Once   func(context.Context) error
	Delete func(context.Context, Permit) (deleted int64, next []string, err error)
}

// ParticipantStep 在通用 PostgreSQL 删除前按顺序执行。Verify 须独立于游标核对全量剩余。
// 对于自定义删除，Settled 只有在后端证明旧请求已结束且不会再次发送时才能返回真。
type ParticipantStep struct {
	Name    string
	Store   commonv1.PurgeItem_Store
	Object  string
	Probe   func(context.Context, Job, []string) (Work, error)
	Verify  func(context.Context, Job) (*commonv1.PurgeItem, error)
	Settled func(context.Context, Job, Permit) (bool, error)
}

// ParticipantConfig 配置一个服务的所有参与范围。应用与清理必须连接同一个主库。
type ParticipantConfig struct {
	App, Deleter *db.DB
	Manifest     Manifest
	Owners       map[commonv1.PurgeScope]ParticipantOwner
	// Steps 提供停任务、对象存储、时序和缓存等服务特有的步骤，按设计第 5.3 节排序。
	Steps                                     map[commonv1.PurgeScope][]ParticipantStep
	FencingToken                              func(context.Context) (uint64, error)
	Audit                                     *audit.Recorder
	Clock                                     clock.Clock
	IDs                                       idgen.Generator
	PollInterval, BatchInterval, RunRetention time.Duration
	BatchRows                                 int
	// Finish 在应用事务中收尾，例如删除任务前给关联墓碑设置过期时间。
	Finish func(context.Context, []Job) error
}

// DefaultParticipantConfig 返回清理设计第 13 节的默认运行参数。
func DefaultParticipantConfig() ParticipantConfig {
	return ParticipantConfig{
		Clock: clock.Real(), IDs: idgen.V7{}, PollInterval: 10 * time.Second,
		BatchInterval: 50 * time.Millisecond, BatchRows: 1000, RunRetention: 90 * 24 * time.Hour,
	}
}

// Participant 是一个应用实例的清理消费者和选主执行器。
type Participant struct {
	cfg        ParticipantConfig
	instance   uuid.UUID
	unverified *prometheus.CounterVec
}

func (c ParticipantConfig) validateLimits() error {
	if c.PollInterval < time.Second || c.PollInterval > 5*time.Minute || c.BatchRows < 100 || c.BatchRows > 1000 ||
		c.BatchInterval < 0 || c.BatchInterval > 5*time.Second || c.RunRetention <= 0 {
		return errors.New("purge: 参与方运行参数越界")
	}
	return nil
}

// NewParticipant 创建参与方。业务服务仅在清理开关开启时绑定消费者并运行选主回调。
func NewParticipant(c ParticipantConfig) (*Participant, error) {
	if c.App == nil || c.Deleter == nil || c.App == c.Deleter || c.Clock == nil || c.IDs == nil ||
		c.Audit == nil || c.FencingToken == nil || len(c.Owners) == 0 {
		return nil, errors.New("purge: 缺少参与方依赖或未分离应用与删除连接池")
	}
	if err := c.validateLimits(); err != nil {
		return nil, err
	}
	for scope, owner := range c.Owners {
		if owner == nil || !jobRoute(scope).allows(c.Manifest.Service) {
			return nil, fmt.Errorf("purge: %s 不能参与范围 %v", c.Manifest.Service, scope)
		}
		if err := checkSteps(c, scope); err != nil {
			return nil, err
		}
	}
	return &Participant{cfg: c, instance: c.IDs.New(), unverified: prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "iot_purge_unverified_total", Help: "清理请求核实失败次数。",
	}, []string{"reason"})}, nil
}

// Unverified 返回需要随服务登记的无效请求计数器。
func (p *Participant) Unverified() prometheus.Collector { return p.unverified }

func (r participantRoute) subject() string {
	return mq.DomainSubject(r.owner, r.entity, "purge_requested")
}

func (p *Participant) routes() []participantRoute {
	var routes []participantRoute
	for scope := range p.cfg.Owners {
		r := jobRoute(scope)
		if r.owner != p.cfg.Manifest.Service {
			routes = append(routes, r)
		}
	}
	return routes
}

// ConsumerSpec 返回非本服务编排的 DOMAIN 消费配置。纯本地参与方没有 durable。
func (p *Participant) ConsumerSpec() (mq.ConsumerSpec, bool) {
	svc := p.cfg.Manifest.Service
	spec := mq.ConsumerSpec{
		Service: svc, Durable: svc + "-dom-purge", Streams: []string{mq.StreamDomain},
		AckWait: 30 * time.Second, MaxAckPending: 32, MaxDeliver: 5,
		Retry: mq.Backoff{Base: 5 * time.Second, Max: 5 * time.Minute},
	}
	for _, r := range p.routes() {
		spec.FilterSubjects = append(spec.FilterSubjects, r.subject())
	}
	slices.Sort(spec.FilterSubjects)
	return spec, len(spec.FilterSubjects) > 0
}
