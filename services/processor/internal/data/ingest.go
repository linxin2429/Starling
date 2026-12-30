package data

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const (
	// IngestPending 是技术连接的在途上限，业务事件、TRACE 不得占用。
	IngestPending  = 640
	receiptPending = 128
	planPending    = IngestPending - receiptPending
)

type planStore interface {
	guardVerifier
	ReadGuard(context.Context, string, int) (ingest.Guard, error)
	IngressProgress(context.Context, ingest.Guard, int64) (int64, bool, error)
	Usage(context.Context, int) (mq.StreamUsage, error)
	Lookup(context.Context, ingest.Guard, int64, string, ...func(int) error) (ingest.Plan, bool, error)
	Select(context.Context, ingest.Guard, int64, string, []byte, ...func(int) error) (ingest.Plan, error)
}

// IngestOptions 只接收部署期核定的来源和副本配置，不从设备消息读取环境参数。
type IngestOptions struct {
	Sources   ingest.ReceiptConfig
	BlockSize int64
	Slot      int
	Gates     []*biz.Gate // 依次放置每个 UPLINK 分区的拉取门，再追加脚本池
	Baseline  ingest.Baseline
	Business  *mq.Conn
	Replicas  int
}

type ingestPartition struct {
	mu     sync.Mutex
	last   ingest.Guard
	space  planSpace
	repair repairWindow
	verify partitionVerifier
}

// Ingest 选择首次完整输出，核对关闭边界，在全部业务发布确认后为实际位置签发凭证。
type Ingest struct {
	identity      connectionIdentity
	checkSources  func(context.Context) error
	delivered     func(context.Context, int) (int64, error)
	invalidSource atomic.Bool
	placeholder   []byte
	cfg           ingest.ReceiptConfig
	block         int64
	store         planStore
	validate      protovalidate.Validator
	builder       *mq.Builder
	pub           *Publisher
	receipts      *receiptPublisher
	metrics       *Metrics
	clock         clock.Clock
	budget        planBudget
	parts         []ingestPartition
	writes        chan struct{}
	baseline      ingest.Baseline
}

// NewIngest 使用独立技术连接，启动前逐个核对分区关闭代、块长和计划空间。
func NewIngest(ctx context.Context, tech *mq.Conn, business *Publisher, opts IngestOptions) (*Ingest, error) {
	if tech == nil || opts.Business == nil || opts.Business == tech || business == nil || opts.Replicas < 1 {
		return nil, ingest.ErrInvalid
	}
	var i *Ingest
	store := ingest.NewProcessorStore(tech, business.clock, business.metrics.observeIO, func() bool {
		return i == nil || i.unavailable()
	})
	i, err := newIngest(store, business, opts)
	if err != nil {
		return nil, err
	}
	i.watchSources(tech, opts)
	if err := i.verifySources(ctx); err != nil {
		i.identity.detach()
		return nil, err
	}
	i.receipts = newReceiptPublisher(mq.NewPublisher(tech, mq.PublisherOptions{Service: "processor"}))
	i.delivered = func(ctx context.Context, p int) (int64, error) {
		return deliveredThrough(ctx, opts.Business.JetStream(), i.baseline.Uplink[p].Name)
	}
	if err := i.check(ctx); err != nil {
		i.identity.detach()
		return nil, err
	}
	if i.unavailable() {
		i.identity.detach()
		return nil, mq.ErrStreamMismatch
	}
	i.receipts.blocked, business.blocked = i.unavailable, i.unavailable
	return i, nil
}

func newIngest(store planStore, business *Publisher, opts IngestOptions) (*Ingest, error) {
	cfg := opts.Sources
	if cfg.Partitions <= 0 || cfg.Partitions > 1024 || opts.Slot < 0 || opts.Slot >= 64 ||
		opts.BlockSize <= 0 || len(opts.Gates) < cfg.Partitions || maxPlanBytes(cfg.Partitions) > exclusiveBudget {
		return nil, ingest.ErrInvalid
	}
	v, err := protovalidate.New(protovalidate.WithMessages(new(eventv1.ProcessingPlan)))
	if err != nil {
		return nil, fmt.Errorf("processor: 初始化规范化计划校验器: %w", err)
	}
	i := &Ingest{
		placeholder: make([]byte, maxEventBytes),
		store:       store, cfg: cfg, block: opts.BlockSize, metrics: business.metrics, clock: business.clock,
		budget:  planBudget{metrics: business.metrics, gates: opts.Gates},
		builder: business.builder, validate: v, pub: business, baseline: opts.Baseline,
		parts: make([]ingestPartition, cfg.Partitions), writes: make(chan struct{}, planPending),
	}
	for p := range i.parts {
		i.parts[p].verify = partitionVerifier{
			store: store, slot: opts.Slot, token: make(chan struct{}, 1), clock: i.clock, metrics: i.metrics,
		}
	}
	return i, nil
}

func (i *Ingest) check(ctx context.Context) error {
	if err := i.baseline.Validate(); err != nil || i.baseline.Epoch != i.cfg.Epoch ||
		i.baseline.BlockSize != i.block || len(i.baseline.Uplink) != i.cfg.Partitions {
		return errors.Join(mq.ErrStreamMismatch, err)
	}
	for p := range i.parts {
		if _, err := i.guard(ctx, p); err != nil {
			return fmt.Errorf("processor: 核对来源分区 %d: %w", p, err)
		}
		if err := i.sample(ctx, p); err != nil {
			return fmt.Errorf("processor: 核对计划空间 %d: %w", p, err)
		}
	}
	i.reportUsage()
	return nil
}

func (i *Ingest) guard(ctx context.Context, p int) (ingest.Guard, error) {
	g, err := i.store.ReadGuard(ctx, i.cfg.Epoch, p)
	if err != nil {
		i.metrics.failIngest("guard")
		return ingest.Guard{}, err
	}
	if i.unavailable() {
		return ingest.Guard{}, biz.ErrProcessing
	}
	part := &i.parts[p]
	part.mu.Lock()
	defer part.mu.Unlock()
	base := part.last
	if base.GuardSeq == 0 {
		base = i.baseline.Guards[p]
	}
	if g.BlockSize != i.block || g.Epoch != i.cfg.Epoch || g.Partition != p ||
		g.GuardSeq < base.GuardSeq || g.RetiredThrough < base.RetiredThrough ||
		(g.GuardSeq == base.GuardSeq) != (g.RetiredThrough == base.RetiredThrough) {
		i.metrics.failIngest("guard")
		return ingest.Guard{}, mq.ErrStreamMismatch
	}
	part.last = g
	return g, nil
}

func (i *Ingest) sample(ctx context.Context, p int) error {
	u, err := i.store.Usage(ctx, p)
	if err != nil || !u.HasLeader || u.MaxBytes == 0 {
		i.parts[p].space.sample(mq.StreamUsage{})
		return errors.Join(biz.ErrProcessing, err)
	}
	i.parts[p].space.sample(u)
	return nil
}

// Check 仅按已核验的来源代报告可用性，不在健康请求中发起整组流查询。
func (i *Ingest) Check(context.Context) error {
	if i.unavailable() {
		i.identity.mu.Lock()
		defer i.identity.mu.Unlock()
		if i.identity.changed != nil {
			return i.identity.changed
		}
		return mq.ErrStreamMismatch
	}
	return nil
}

// revalidate 在运行中核对物理身份，发现同名重建、配置变化或暂时不能查证时暂停拉取。
// 故障期间逐秒重查，不用就绪状态或旧的流名代替证明。
func (i *Ingest) revalidate(ctx context.Context) {
	if i.checkSources == nil {
		return
	}
	call, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if i.verifySources(call) != nil {
		i.metrics.failIngest("guard")
	}
}

// Name 返回容量探针名称。
func (i *Ingest) Name() string { return "processor-ingest" }

// Run 定期更新容量。停新准入后定期释放拉取门，让已选项、转存和最早缺位仍可被处理。
func (i *Ingest) Run(ctx context.Context) error {
	ticker := i.clock.NewTicker(time.Second)
	defer ticker.Stop()
	var ticks uint64
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			ticks++
			if ticks%10 == 0 || i.unavailable() {
				i.revalidate(ctx)
				if i.unavailable() {
					continue
				}
			}
			i.probeCapacity(ctx)
		}
	}
}

func (i *Ingest) probeCapacity(ctx context.Context) {
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for p := range i.parts {
		if err := i.sample(call, p); err != nil {
			i.metrics.failIngest("pressure")
		}
		i.budget.gates[p].Set("plan_pressure", false)
	}
	i.reportUsage()
	for _, g := range i.budget.gates {
		g.Set("ingest_backoff", false)
	}
}

func (i *Ingest) backoff() {
	for _, g := range i.budget.gates {
		g.Set("ingest_backoff", true)
	}
}

// Drain 等待技术连接上已提交的凭证回调，须先于连接关闭。
func (i *Ingest) Drain(ctx context.Context) error {
	if i.identity.detach != nil {
		defer i.identity.detach()
	}
	return i.receipts.drain(ctx)
}
