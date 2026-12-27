//go:build e2e

package push

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

type source struct {
	bus    *mq.Conn
	subs   []*mq.Subscription
	status statusTracker
}

func (l *experiment) openSource(ctx context.Context) (s *source, err error) {
	cfg := mq.DefaultConfig()
	endpoint, err := localURL("IOT_NATS_PORT", 4222)
	if err != nil {
		return nil, err
	}
	cfg.Servers = []string{"nats" + strings.TrimPrefix(endpoint, "http")}
	cfg.Name = "push-observer"
	cfg.User, cfg.Password = "iotctl", os.Getenv("IOT_NATS_IOTCTL_PASSWORD")
	bus, err := mq.Connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	src := &source{bus: bus}
	defer func() {
		if err != nil {
			err = errors.Join(err, src.close(ctx))
		}
	}()
	confirm := bus.SubscriptionBarrier()
	for _, alias := range tenants(l.mode) {
		if alias == first && l.mode == "overload" {
			continue
		}
		tenant, err := idgen.Parse(l.fixture.Tenants[alias])
		if err != nil {
			return nil, err
		}
		if err := src.watch(ctx, mq.RealtimeSubject(tenant, mq.EventTypeProp), l.sourceProperty); err != nil {
			return nil, err
		}
		if l.mode == "connector" {
			statuses := func(ctx context.Context, m *mq.Message) {
				if l.measuring.Load() {
					src.status.consume(ctx, m)
				}
			}
			if err := src.watch(ctx, mq.RealtimeSubject(tenant, mq.EventTypeStatus), statuses); err != nil {
				return nil, err
			}
		}
	}
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := confirm(check); err != nil {
		return nil, err
	}
	return src, nil
}

func (s *source) watch(ctx context.Context, subject string, fn mq.CoreHandler) error {
	options := mq.SubscribeOptions{PendingMsgs: 65536, PendingBytes: 96 << 20}
	sub, err := s.bus.Subscribe(ctx, subject, options, fn)
	if err != nil {
		return err
	}
	s.subs = append(s.subs, sub)
	return nil
}

func (s *source) close(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var result error
	for _, sub := range s.subs {
		n, err := sub.Dropped()
		if n > 0 {
			result = errors.Join(result, fmt.Errorf("参考时间源丢弃 %d 条，本次测量无效", n))
		}
		result = errors.Join(result, err, sub.Unsubscribe())
	}
	return errors.Join(result, s.bus.Close(ctx))
}

func (l *experiment) sourceProperty(_ context.Context, m *mq.Message) {
	if !l.measuring.Load() {
		return
	}
	var ev eventv1.DeviceEvent
	if m.Unmarshal(&ev) == nil && ev.GetReceiveTime().IsValid() {
		l.index.source(ev.GetMid(), ev.GetReceiveTime().AsTime(), l.clk.Now())
	}
}

func (s *statusTracker) consume(_ context.Context, m *mq.Message) {
	var ev eventv1.DeviceEvent
	if err := m.Unmarshal(&ev); err == nil {
		s.source(&ev)
	}
}

// overload 在专用租户的实时主题上施压。复制本次场景实际产生的属性结构，重新签发 mid 和平台时间。
func (l *experiment) overload(ctx context.Context) error {
	id, err := idgen.Parse(l.fixture.Tenants[first])
	if err != nil {
		return err
	}
	subject := mq.RealtimeSubject(id, mq.EventTypeProp)
	template := make(chan *eventv1.DeviceEvent, 1)
	sub, err := l.timing.bus.Subscribe(ctx, subject, mq.SubscribeOptions{}, func(_ context.Context, m *mq.Message) {
		v := new(eventv1.DeviceEvent)
		if err := m.Unmarshal(v); err == nil {
			select {
			case template <- v:
			default:
			}
		}
	})
	if err != nil {
		return err
	}
	var sample *eventv1.DeviceEvent
	select {
	case <-ctx.Done():
		return errors.Join(ctx.Err(), sub.Unsubscribe())
	case <-l.clk.After(10 * time.Second):
		return errors.Join(errors.New("没有收到负载样本"), sub.Unsubscribe())
	case sample = <-template:
	}
	if err := sub.Unsubscribe(); err != nil {
		return err
	}
	publisher := mq.NewPublisher(l.timing.bus, mq.PublisherOptions{Service: "processor"})
	group, work := errgroup.WithContext(ctx)
	end := l.clk.Now().Add(time.Minute)
	for range 4 {
		group.Go(func() error {
			payload := proto.CloneOf(sample)
			for l.clk.Now().Before(end) {
				if work.Err() != nil {
					return work.Err()
				}
				mid := idgen.New()
				now := l.clk.Now()
				payload.Mid = mid.String()
				payload.EventTime = timestamppb.New(now)
				payload.ReceiveTime = payload.GetEventTime()
				if err := publisher.PublishCore(work, mq.Event{
					Subject: subject, Type: mq.CETypePropertyReported, ID: mid, Tenant: id, Time: now, Payload: payload,
				}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return group.Wait()
}
