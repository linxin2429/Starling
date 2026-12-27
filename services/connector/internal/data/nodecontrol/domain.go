package nodecontrol

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Tenants 将租户状态按版本合并，负责缺口和死信的全量对账。
type Tenants interface {
	Apply(ctx context.Context, t biz.Tenant) error
	OnGap(ctx context.Context) error
	OnDeadLetter(ctx context.Context, class string)
	CoveredUntil(ctx context.Context) (time.Time, error)
}

// Generations 对全部槽位改写代标记，要求旧认证上下文下次使用前重新回源。
type Generations interface {
	ResetGenerations(ctx context.Context) error
}

// Domain 负责 connector 的三个 DOMAIN 消费者和设备吊销死信的补偿工作。
// 回调重投执行完整的业务流程，按版本与身份判断，不能使用 inbox 跳过后续踢线。
type Domain struct {
	tenants       Tenants
	receiver      Receiver
	reg           Generations
	clk           clock.Clock
	log           *telemetry.Logger
	consumers     []*mq.Consumer
	started       atomic.Bool
	ready, repair chan struct{}
}

// NewDomain 在控制订阅就绪后装配独立的 DOMAIN 消费流程，先停止消费不影响控制订阅。
func (c *Controller) NewDomain(tenants Tenants, reg Generations) (*Domain, error) {
	r := c.local()
	if r == nil || tenants == nil || reg == nil {
		return nil, errors.New("领域事件消费需要节点控制接收端、租户状态与代标记存储")
	}
	d := &Domain{
		tenants: tenants, receiver: r, reg: reg, clk: c.clk, log: c.log,
		ready: make(chan struct{}), repair: make(chan struct{}, 1),
	}
	specs := d.specs()
	for i := range specs {
		consumer, err := mq.NewConsumer(c.conn, specs[i])
		if err != nil {
			return nil, fmt.Errorf("创建 %s: %w", specs[i].Durable, err)
		}
		d.consumers = append(d.consumers, consumer)
	}
	return d, nil
}

func (d *Domain) specs() []mq.ConsumerSpec {
	common := func(name string, filters []string, routes map[string]mq.Handler) mq.ConsumerSpec {
		return mq.ConsumerSpec{
			Service: service, Durable: "connector-dom-" + name, Streams: []string{mq.StreamDomain},
			FilterSubjects: filters, DeliverPolicy: jetstream.DeliverNewPolicy,
			AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second, MaxDeliver: 20,
			MaxAckPending: 100, BatchSize: 16, Concurrency: 1, Handler: mq.Route(routes),
		}
	}
	device := common("device", []string{mq.DomainSubject("device", "device", "access_revoked")},
		map[string]mq.Handler{deviceRevoked: d.deviceRevoked})
	device.OnGap = d.reg.ResetGenerations
	device.CoveredUntil = func(context.Context) (time.Time, error) {
		// 认证上下文到期与主动复核已覆盖十分钟前的事件。
		return d.clk.Now().Add(-10 * time.Minute), nil
	}
	device.OnDeadLetter = d.onDeviceDeadLetter

	// 吊销不可逆，每个节点的 CRL 周期复核负责修复缺口。
	cert := common("pki", []string{mq.DomainSubject("pki", "certificate", "revoked")},
		map[string]mq.Handler{certificateRevoked: d.certificateRevoked})

	tenant := common("tenant", []string{
		mq.DomainSubject("iam", "tenant", "disabled"), mq.DomainSubject("iam", "tenant", "enabled"),
	}, map[string]mq.Handler{tenantDisabled: d.tenantState, tenantEnabled: d.tenantState})
	tenant.OnGap = d.tenants.OnGap
	tenant.CoveredUntil = d.tenants.CoveredUntil
	tenant.OnDeadLetter = d.tenants.OnDeadLetter
	return []mq.ConsumerSpec{device, cert, tenant}
}

// Ready 在三个 durable 均已确保、缺口回调成功且通告订阅完成后关闭。
func (d *Domain) Ready() <-chan struct{} { return d.ready }

// Run 同时维护三个 durable。ctx 取消后回收补偿任务并等待在途消息处理完毕。
func (d *Domain) Run(ctx context.Context) error {
	if !d.started.CompareAndSwap(false, true) {
		return errors.New("不能重复启动领域事件消费")
	}
	g, run := errgroup.WithContext(ctx)
	for _, c := range d.consumers {
		g.Go(func() error { return c.Run(run) })
	}
	g.Go(func() error { return d.resetLoop(run) })
	for _, c := range d.consumers {
		select {
		case <-c.Ready():
		case <-run.Done():
			return g.Wait()
		}
	}
	if run.Err() == nil {
		close(d.ready)
	}
	return g.Wait()
}

func (d *Domain) onDeviceDeadLetter(context.Context, string) {
	// 合并尚未开始的请求，正在改写时再次到达的死信会保留一次后续改写。
	select {
	case d.repair <- struct{}{}:
	default:
	}
}

func (d *Domain) resetLoop(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-d.repair:
		}
		for delay := time.Second; ctx.Err() == nil; delay = min(delay*2, 30*time.Second) {
			if err := d.reg.ResetGenerations(ctx); err == nil {
				break
			} else if ctx.Err() == nil {
				d.log.Failure(ctx, "device_generations", err)
			}
			timer := d.clk.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C():
			}
		}
	}
}
