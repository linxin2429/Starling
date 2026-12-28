// Package ingress 在 data-writer 内对切换清单登记的 JetStream 物理来源执行实时复核。
package ingress

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// Inspector 分离业务和计划维护的 INFO 权限。维护连接不读取业务流。
type Inspector struct {
	Conn, Maintainer *mq.Conn
	Clock            clock.Clock
	Baseline         *proof.Baseline
	Pools            []string
	Replicas         int
}

type consumer struct {
	Name                   string
	Filters                []string
	AckWait                int64
	MaxDeliver, MaxPending int
	CreatedAt              time.Time
}

type stream struct {
	Position  proof.Position
	Config    jetstream.StreamConfig
	Consumers []consumer
}

func (i *Inspector) sources() []stream {
	b := i.Baseline
	opts := mq.StreamOptions{Replicas: i.Replicas}
	out := make([]stream, 0, 2*len(b.Uplink)+1)
	for p, pos := range b.Uplink {
		out = append(out, stream{Position: pos, Config: mq.UplinkStream(p, opts), Consumers: []consumer{{
			Name: "processor-uplink", Filters: []string{"iot.up.>"}, AckWait: int64(30 * time.Second),
			MaxDeliver: 8, MaxPending: 1024,
		}}})
	}
	retry := stream{Position: b.ScriptRetry, Config: mq.ScriptRetryStream(opts)}
	for _, pool := range slices.Sorted(slices.Values(i.Pools)) {
		retry.Consumers = append(retry.Consumers, consumer{
			Name:    "processor-script-" + pool,
			Filters: []string{mq.ScriptRetrySubject(pool, false), mq.ScriptRetrySubject(pool, true)},
			AckWait: int64(30 * time.Second), MaxDeliver: 20, MaxPending: 4096,
		})
	}
	out = append(out, retry)
	for p, pos := range b.Events {
		out = append(out, stream{Position: pos, Config: mq.EventsStream(p, opts), Consumers: []consumer{{
			Name: "data-writer-tdengine", Filters: []string{mq.EventsFilter()},
			AckWait: int64(60 * time.Second), MaxDeliver: 8, MaxPending: 6512,
		}}})
	}
	out = append(out, stream{Position: b.Receipts, Config: mq.IngestReceiptsStream(opts), Consumers: []consumer{{
		Name: "data-ingest-receipt", Filters: []string{mq.IngestReceiptFilter()},
		AckWait: int64(30 * time.Second), MaxDeliver: 8, MaxPending: 2048,
	}}})
	return out
}

type identity struct {
	Name, Cluster string
	Created       time.Time
	Subjects      []string
	Replicas      int
	MaxBytes      int64
	MaxAge        int64
	Consumers     []consumer
}

type inspection struct {
	Track   coverage.Track
	Leaders []string
}

// Sample 以同一轮开始时间取上界，之后再次向服务端读取并核实各物理流。
// 两次读之间新增的消息不会抬升本次已经取到的目标序号。
func (i *Inspector) Sample(ctx context.Context) (coverage.Sample, error) {
	s := coverage.Sample{At: i.Clock.Now().UTC()}
	if i.Baseline == nil || i.Baseline.Validate() != nil || len(i.Pools) == 0 || i.Replicas <= 0 {
		return s, coverage.ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	sources := i.sources()
	before, err := i.inspect(ctx, sources)
	if err != nil {
		return s, err
	}
	after, err := i.inspect(ctx, sources)
	if err != nil {
		return s, err
	}
	// 计划或控制流已被重建时，即使业务流完全未变也不能提交本次截点。
	if err := i.VerifyMaintenance(ctx); err != nil {
		return s, err
	}
	return i.compose(s, before, after)
}

func (i *Inspector) compose(s coverage.Sample, before, after []inspection) (coverage.Sample, error) {
	s.Tracks = make([]coverage.Track, len(before)-1)
	p := len(i.Baseline.Uplink)
	s.Uplink, s.Events = make([]int64, p), make([]int64, p)
	digest, lead := sha256.New(), sha256.New()
	for k := range before {
		x, y := &before[k], &after[k]
		if !slices.Equal(x.Leaders, y.Leaders) || x.Track.Digest != y.Track.Digest {
			return s, errors.New("两次核实间发生换主或拓扑变化")
		}
		if y.Track.Tail < x.Track.Tail {
			return s, coverage.ErrIdentity
		}
		if k < len(s.Tracks) {
			s.Tracks[k] = x.Track
		}
		_, _ = digest.Write(x.Track.Digest[:])
		for _, leader := range x.Leaders {
			_, _ = lead.Write([]byte(leader + "\x00"))
		}
		switch {
		case k < p:
			s.Uplink[k] = x.Track.Tail
		case k == p:
			s.Retry = x.Track.Tail
		case k == len(s.Tracks):
			paired := append(s.Tracks[p].Digest[:], x.Track.Digest[:]...)
			s.Tracks[p].Digest = sha256.Sum256(paired)
		default:
			s.Events[k-p-1] = x.Track.Tail
		}
	}
	copy(s.Digest[:], digest.Sum(nil))
	copy(s.Leadership[:], lead.Sum(nil))
	err := s.Validate(p, i.Clock.Now())
	return s, err
}

func (i *Inspector) inspect(ctx context.Context, sources []stream) ([]inspection, error) {
	out := make([]inspection, len(sources))
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(16)
	for k := range sources {
		group.Go(func() error {
			v, err := i.check(ctx, &sources[k])
			if err != nil {
				return fmt.Errorf("核实 %s: %w", sources[k].Position.Name, err)
			}
			out[k] = v
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

func (i *Inspector) check(ctx context.Context, source *stream) (inspection, error) {
	var out inspection
	js := i.Conn.JetStream()
	// Stream 和 Consumer 分别向服务端执行一次 INFO，CachedInfo 仅取本次返回对象的响应。
	current, err := js.Stream(ctx, source.Position.Name)
	if err != nil {
		return out, err
	}
	info := current.CachedInfo()
	if err := checkStream(source, info); err != nil {
		return out, err
	}
	leader, err := i.leader(info.TimeStamp, info.Cluster)
	if err != nil {
		return out, err
	}
	out.Leaders = append(out.Leaders, leader)
	actual := slices.Clone(source.Consumers)
	for k := range actual {
		sub, err := js.Consumer(ctx, source.Position.Name, actual[k].Name)
		if err != nil {
			return out, err
		}
		c := sub.CachedInfo()
		if err := checkConsumer(&actual[k], c); err != nil {
			return out, err
		}
		name, err := i.leader(c.TimeStamp, c.Cluster)
		if err != nil {
			return out, err
		}
		out.Leaders = append(out.Leaders, name)
		actual[k].CreatedAt = c.Created.UTC()
	}
	cfg := &info.Config
	raw, err := json.Marshal(identity{
		Name: cfg.Name, Cluster: i.Conn.NATS().ConnectedClusterName(),
		Created: info.Created.UTC(), Subjects: slices.Sorted(slices.Values(cfg.Subjects)), Replicas: cfg.Replicas,
		MaxBytes: cfg.MaxBytes, MaxAge: int64(cfg.MaxAge), Consumers: actual,
	})
	if err != nil {
		return out, err
	}
	out.Track = coverage.Track{
		Stream: cfg.Name, CreatedAt: info.Created, Digest: sha256.Sum256(raw),
		Tail: coverage.Sequence(info.State.LastSeq),
	}
	out.Track.Consumers, err = json.Marshal(actual)
	return out, err
}

func checkStream(want *stream, info *jetstream.StreamInfo) error {
	got, expected := &info.Config, &want.Config
	if got.Name != want.Position.Name || !info.Created.Equal(want.Position.CreatedAt) ||
		info.State.LastSeq > math.MaxInt64 || int64(info.State.LastSeq) < want.Position.LastSeq ||
		info.State.Lost != nil {
		return coverage.ErrIdentity
	}
	return verifyStreamConfig(got, expected)
}

func verifyStreamConfig(got, expected *jetstream.StreamConfig) error {
	if got.Storage != jetstream.FileStorage || got.Replicas != expected.Replicas ||
		got.Retention != expected.Retention ||
		got.Discard != expected.Discard || got.MaxAge != expected.MaxAge || got.Duplicates != expected.Duplicates ||
		got.Sealed || got.Mirror != nil || len(got.Sources) != 0 || got.SubjectTransform != nil ||
		!sameSubjects(got.Subjects, expected.Subjects) {
		return errors.New("流配置与启用的上行规范不匹配")
	}
	return nil
}

func sameSubjects(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

func checkConsumer(want *consumer, info *jetstream.ConsumerInfo) error {
	cfg := &info.Config
	filters := cfg.FilterSubjects
	if cfg.FilterSubject != "" {
		filters = slices.Concat(filters, []string{cfg.FilterSubject})
	}
	if cfg.Durable != want.Name || info.Created.IsZero() || cfg.AckPolicy != jetstream.AckExplicitPolicy ||
		cfg.DeliverPolicy != jetstream.DeliverAllPolicy || int64(cfg.AckWait) != want.AckWait ||
		cfg.MaxAckPending != want.MaxPending ||
		cfg.MaxDeliver != want.MaxDeliver || len(cfg.BackOff) > 0 || cfg.DeliverSubject != "" || cfg.HeadersOnly ||
		!sameSubjects(filters, want.Filters) {
		return fmt.Errorf("持久消费者 %s 参数或过滤范围不一致", want.Name)
	}
	return nil
}

func (i *Inspector) leader(stamp time.Time, cluster *jetstream.ClusterInfo) (string, error) {
	if stamp.IsZero() || i.Clock.Since(stamp).Abs() > 2*time.Second {
		return "", errors.New("INFO 时间戳无法核实")
	}
	nc := i.Conn.NATS()
	if cluster == nil {
		if i.Replicas == 1 && nc.ConnectedServerId() != "" {
			return nc.ConnectedServerId(), nil
		}
		return "", errors.New("缺少集群领导权证明")
	}
	if cluster.Name != nc.ConnectedClusterName() || cluster.Leader == "" || len(cluster.Replicas) != i.Replicas-1 {
		return "", errors.New("集群或流副本与预期不符")
	}
	for _, peer := range cluster.Replicas {
		if peer == nil || peer.Offline || !peer.Current || peer.Pending {
			return "", errors.New("来源流副本尚未同步")
		}
	}
	return cluster.Name + "/" + cluster.Leader, nil
}
