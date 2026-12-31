package ingress

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"math"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// RecoveryView 包含与离线审批绑定的实测拓扑、实序号和关闭界。禁止从审批文件导入本对象。
type RecoveryView struct {
	Sample                 coverage.Sample
	WriterDigest           [sha256.Size]byte
	Guards                 []proof.Guard
	PlanTails              []uint64
	PlanCreatedAt          []time.Time
	ReceiptTail, GuardTail uint64
}

// Digest 排除查询的墙钟时间，保留每个实际序号和来源、消费拓扑与主节点身份。
func (v RecoveryView) Digest() ([]byte, error) {
	v.Sample.At = time.Time{}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(raw)
	return hash[:], nil
}

// Recovery 用离线只读身份直接读取保护记录。普通 writer 和计划清理身份不能借用本流程。
func (i *Inspector) Recovery(ctx context.Context, action string, w *coverage.ReplayWitness, logs bool,
) (RecoveryView, error) {
	var view RecoveryView
	sample, err := i.Sample(ctx, logs)
	if err != nil {
		return view, err
	}
	view.Sample = sample
	view.WriterDigest, err = i.WriterIdentity(ctx)
	if err != nil {
		return view, err
	}
	b := i.Baseline
	fresh := action == coverage.Activate
	if err := i.verifyQuiet(ctx, &view, fresh); err != nil {
		return view, err
	}
	store := proof.NewStore(i.Conn)
	for p, pos := range b.Plans {
		guard, err := store.ReadGuard(ctx, b.Epoch, p)
		if err != nil {
			return view, err
		}
		if guard.BlockSize != b.BlockSize || (fresh && guard != b.Guards[p]) {
			return view, coverage.ErrIdentity
		}
		n, err := i.planTail(ctx, pos, guard, w, fresh)
		if err != nil {
			return view, err
		}
		view.Guards = append(view.Guards, guard)
		view.PlanTails = append(view.PlanTails, n)
		view.PlanCreatedAt = append(view.PlanCreatedAt, pos.CreatedAt.UTC().Truncate(time.Microsecond))
	}
	stream, err := i.Conn.JetStream().Stream(ctx, b.GuardStream.Name)
	if err != nil {
		return view, err
	}
	info := stream.CachedInfo()
	view.GuardTail = info.State.LastSeq
	if !info.Created.Equal(b.GuardStream.CreatedAt) || info.State.Lost != nil ||
		(fresh && coverage.Sequence(view.GuardTail) != b.GuardStream.LastSeq) {
		return view, coverage.ErrIdentity
	}
	return view, nil
}

func (i *Inspector) verifyQuiet(ctx context.Context, v *RecoveryView, fresh bool) error {
	b := i.Baseline
	sources := i.sources()
	for k := range sources {
		src := &sources[k]
		if k > len(b.Uplink) && k <= 2*len(b.Uplink) {
			src.Consumers = append(src.Consumers, latestConsumer())
		}
		tail, err := i.still(ctx, src, fresh)
		if err != nil {
			return err
		}
		if src.Position.Name == b.Receipts.Name {
			v.ReceiptTail = tail
		} else if v.Sample.Tracks[k].Tail != coverage.Sequence(tail) {
			return coverage.ErrIdentity
		}
	}
	return nil
}

func (i *Inspector) still(ctx context.Context, src *stream, fresh bool) (uint64, error) {
	js := i.Conn.JetStream()
	st, err := js.Stream(ctx, src.Position.Name)
	if err != nil {
		return 0, err
	}
	info := st.CachedInfo()
	if err := checkStream(src, info); err != nil {
		return 0, err
	}
	if fresh && (info.State.LastSeq != 0 || src.Position.LastSeq != 0 || info.State.Msgs != 0) {
		return 0, coverage.ErrIdentity
	}
	for _, c := range src.Consumers {
		sub, err := js.Consumer(ctx, src.Position.Name, c.Name)
		if err != nil {
			return 0, err
		}
		state := sub.CachedInfo()
		if state.NumPending != 0 || state.NumAckPending != 0 || state.NumWaiting != 0 {
			return 0, coverage.ErrEvidence
		}
	}
	return info.State.LastSeq, nil
}

func (i *Inspector) planTail(ctx context.Context, pos proof.Position, g proof.Guard,
	w *coverage.ReplayWitness, fresh bool,
) (uint64, error) {
	st, err := i.Conn.JetStream().Stream(ctx, pos.Name)
	if err != nil {
		return 0, err
	}
	info := st.CachedInfo()
	if !info.Created.Equal(pos.CreatedAt) || info.State.Lost != nil || info.State.LastSeq > math.MaxInt64 ||
		(fresh && info.State.LastSeq != 0) {
		return 0, coverage.ErrIdentity
	}
	if w != nil && w.RequirePlan && w.Partition == g.Partition {
		head, err := proof.IngressHeadSubject(g, w.Uplink)
		if err != nil {
			return 0, err
		}
		filtered, err := st.Info(ctx, jetstream.WithSubjectFilter(head))
		if err != nil {
			return 0, err
		}
		if !filtered.Created.Equal(pos.CreatedAt) || len(filtered.State.Subjects) != 1 ||
			filtered.State.Subjects[head] != 1 {
			return 0, coverage.ErrEvidence
		}
	}
	return info.State.LastSeq, nil
}
