package dispatch

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/rollout"

	"golang.org/x/sync/errgroup"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/notify/conf"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Executor 由固定协议实现，调用方只允许在持有一次性许可时进入一次。
type Executor interface {
	Execute(ctx context.Context, m biz.Material) biz.Observation
}

// Worker 是无业务入站端口的隔离出站服务，只经四个内部方法交换短时材料。
type Worker struct {
	gate     rollout.Gate
	client   v1.InternalServiceClient
	adapter  Executor
	clock    clock.Clock
	slots    *slots
	healthy  atomic.Pointer[time.Time]
	disabled bool
}

// NewWorker 构造固定执行槽，禁用全部协议时也会检查控制通路，绝不签领任务。
func NewWorker(c conf.EgressConfig, client v1.InternalServiceClient, exec Executor,
	clk clock.Clock, gate rollout.Gate,
) (*Worker, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if client == nil || exec == nil || clk == nil {
		return nil, errors.New("notify: 隔离出站未完整装配")
	}
	return &Worker{
		gate: gate, client: client, adapter: exec, clock: clk, slots: newSlots(c),
		disabled: len(c.EnabledChannels) == 0,
	}, nil
}

// Name 返回运行单元的固定名称。
func (*Worker) Name() string { return "notify-egress" }

// Check 就绪仅代表近期控制通路正常，不向业务目的地提交探测或模拟投递。
func (w *Worker) Check(context.Context) error {
	last := w.healthy.Load()
	if last == nil || w.clock.Since(*last) > 15*time.Second {
		return errors.New("notify: 派发控制通路不可用")
	}
	return nil
}

// Run 限制总在途任务和各类执行槽。取消时停止领取并等待已持有观测的执行槽有限回报。
func (w *Worker) Run(ctx context.Context) error {
	var group errgroup.Group
	var wait time.Duration
	for ctx.Err() == nil {
		if wait > 0 {
			select {
			case <-ctx.Done():
				return group.Wait()
			case <-w.clock.After(wait):
			}
		}
		if !w.slots.available() {
			wait = 25 * time.Millisecond
			continue
		}
		o, err := w.next(ctx)
		if err != nil {
			wait = min(max(100*time.Millisecond, wait*2), 2*time.Second)
			continue
		}
		if w.disabled {
			wait = 2 * time.Second
			continue
		}
		if o.JobID == "" || !w.slots.take(o) {
			wait = 100 * time.Millisecond
			continue
		}
		wait = 0
		group.Go(func() error {
			defer w.slots.release(o)
			if err := w.runOne(ctx, o); err != nil && ctx.Err() == nil {
				log.From(ctx).WarnContext(ctx, "隔离派发未结算", "job_id", o.JobID)
			}
			return nil
		})
	}
	return group.Wait()
}

func (w *Worker) next(ctx context.Context) (biz.Offer, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	p, err := w.client.GetDispatchOffer(ctx, &v1.GetDispatchOfferRequest{})
	if err != nil {
		return biz.Offer{}, safe(err)
	}
	now := w.clock.Now()
	w.healthy.Store(&now)
	if p.GetJobId() == "" {
		return biz.Offer{}, nil
	}
	if p.GetOfferExpireTime().CheckValid() != nil {
		return biz.Offer{}, invalid()
	}
	o := biz.Offer{
		Lease: biz.Lease{
			TenantID: p.GetTenantId(), JobID: p.GetJobId(), Generation: p.GetGeneration(),
			ExpireTime: p.GetOfferExpireTime().AsTime(),
		},
		Operation: operation(p.GetOperation()), Channel: channel(p.GetChannelType()), TargetKey: p.GetTargetKey(),
	}
	if !o.Operation.AllowedBy(w.gate, o.TenantID) {
		return biz.Offer{}, nil
	}
	if !now.Before(o.ExpireTime) || o.ExpireTime.After(now.Add(biz.WorkLease+time.Second)) {
		return biz.Offer{}, invalid()
	}
	return o, nil
}

func (w *Worker) runOne(ctx context.Context, o biz.Offer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !o.Operation.AllowedBy(w.gate, o.TenantID) {
		return invalid()
	}
	proof := make([]byte, sha256.Size)
	_, _ = rand.Read(proof)
	defer clear(proof)
	hash := sha256.Sum256(proof)
	start := w.clock.Now()
	g, err := w.arm(ctx, o, hash[:])
	if err != nil {
		return err
	}
	if !w.clock.Now().Before(g.StartBefore) || g.StartBefore.After(o.ExpireTime) {
		return invalid()
	}
	token := biz.Token{TenantID: o.TenantID, AttemptID: g.AttemptID, Proof: proof}
	m, err := w.material(ctx, token, o, g)
	if err != nil {
		return err
	}
	// 即使两个进程的时钟存在轻微偏差，本地也不可能从领取许可起算超过一秒。
	if maxStart := start.Add(time.Second); m.StartBefore.After(maxStart) {
		m.StartBefore = maxStart
	}
	result := w.adapter.Execute(ctx, m)
	return w.report(ctx, token, o.Operation, result)
}

func (w *Worker) arm(ctx context.Context, o biz.Offer, proof []byte) (biz.Grant, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	r := &v1.ArmDispatchRequest{
		TenantId: o.TenantID, JobId: o.JobID, Generation: o.Generation,
		OfferExpireTime: stamp(o.ExpireTime), ProofHash: proof, RequestId: uuid.NewV4().String(),
	}
	g, err := w.client.ArmDispatch(ctx, r)
	if err != nil {
		return biz.Grant{}, safe(err)
	}
	if g.GetStartBefore().CheckValid() != nil || g.GetAttemptId() == "" {
		return biz.Grant{}, invalid()
	}
	return biz.Grant{AttemptID: g.GetAttemptId(), StartBefore: g.GetStartBefore().AsTime()}, nil
}

func (w *Worker) material(ctx context.Context, t biz.Token, o biz.Offer, g biz.Grant) (biz.Material, error) {
	ctx, cancel := context.WithTimeout(ctx, min(500*time.Millisecond, w.clock.Until(g.StartBefore)))
	defer cancel()
	r := &v1.GetDispatchMaterialRequest{TenantId: t.TenantID, AttemptId: t.AttemptID, Proof: t.Proof}
	p, err := w.client.GetDispatchMaterial(ctx, r)
	if err != nil {
		return biz.Material{}, safe(err)
	}
	defer clear(p.GetMaterial())
	var m biz.Material
	if err := biz.Decode(p.GetMaterial(), &m); err != nil {
		return biz.Material{}, err
	}
	if p.GetChannelType() != protoChannel(o.Channel) || p.GetOperation() != protoOp(o.Operation) ||
		m.TenantID != t.TenantID || m.AttemptID != g.AttemptID ||
		m.Operation != o.Operation || m.Channel != o.Channel ||
		!m.StartBefore.Equal(g.StartBefore) || !bytes.Equal(m.TargetKey, o.TargetKey) {
		return biz.Material{}, invalid()
	}
	return m, nil
}

func (w *Worker) report(ctx context.Context, t biz.Token, op biz.Operation, o biz.Observation) error {
	data, err := biz.Encode(o.Evidence)
	if err != nil {
		return err
	}
	defer clear(data)
	r := &v1.ReportDispatchRequest{
		TenantId: t.TenantID, AttemptId: t.AttemptID, Proof: t.Proof, RequestId: uuid.NewV4().String(),
		Operation: protoOp(op), Result: protoResult(o.Result), Evidence: data,
		StartTime: stamp(o.StartedAt), ObservedTime: stamp(o.ObservedAt),
	}
	// 退出时允许既有证据短暂回报；不重取材料、不重新进入协议适配器。
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
	defer stop()
	for range 3 {
		call, cancel := context.WithTimeout(ctx, time.Second)
		_, err = w.client.ReportDispatch(call, r)
		cancel()
		if err == nil {
			return nil
		}
	}
	return safe(err)
}
