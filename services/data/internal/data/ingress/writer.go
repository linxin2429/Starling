package ingress

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// WriterIdentity 在首次拉取之前以及每个副本的运行周期中确认既有写入链。
// processor 可能尚未启动。仍须核验上行和重试流本身，等待检查点时再检查处理者订阅。
func (i *Inspector) WriterIdentity(ctx context.Context) ([32]byte, error) {
	var digest [32]byte
	if i.Baseline == nil || i.Baseline.Validate() != nil || i.Replicas < 1 {
		return digest, coverage.ErrEvidence
	}
	sources := i.sources()
	p := len(i.Baseline.Uplink)
	for n := 0; n <= p; n++ {
		sources[n].Consumers = nil
	}
	for n := range p {
		e := &sources[n+p+1]
		e.Consumers = append(e.Consumers, latestConsumer())
	}
	rows, err := i.inspect(ctx, sources)
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) {
			return digest, errors.Join(coverage.ErrIdentity, err)
		}
		return digest, err
	}
	h := sha256.New()
	for k := range rows {
		h.Write(rows[k].Track.Digest[:])
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func latestConsumer() consumer {
	return consumer{
		Name: "data-writer-latest", Filters: []string{mq.EventTypeFilter(mq.EventTypeProp)},
		AckWait: int64(30 * time.Second), MaxDeliver: 8, MaxPending: 2560,
	}
}
