package telemetry

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Owners 在 KV 中分配处理器的分区。它只用来避免重复计算，正确性由写入条件保证，
// 因此按本地观察判断其他副本是否失联，不需要栅栏。
type Owners struct {
	state      *State
	clock      clock.Clock
	me         string
	partitions int
	seen       map[string]beat
}

type beat struct {
	value int64
	at    time.Time
}

type ownersValue struct {
	Epoch   string           `json:"source_epoch"`
	Members map[string]int64 `json:"members"`
	Owner   []string         `json:"owner"`
}

// NewOwners 创建分配器。me 在副本之间必须唯一，每次启动重新生成。
func NewOwners(s *State, clk clock.Clock, me string, partitions int) *Owners {
	return &Owners{state: s, clock: clk, me: me, partitions: partitions, seen: make(map[string]beat)}
}

// Renew 更新心跳并重新分配，返回本副本持有的分区。需要让出的分区先调用 release，等它停止处理后才写入。
// 返回错误时归属未知，调用方可以继续处理现有分区。
func (o *Owners) Renew(ctx context.Context, release func(p int)) ([]int, error) {
	for range 8 {
		v, rev, err := o.load(ctx)
		if err != nil {
			return nil, err
		}
		o.expire(&v)
		v.Members[o.me]++
		want := share(o.partitions, len(v.Members))
		var held []int
		for p, owner := range v.Owner {
			if owner == o.me {
				held = append(held, p)
			}
		}
		for len(held) > want {
			p := held[len(held)-1]
			release(p)
			v.Owner[p], held = "", held[:len(held)-1]
		}
		for p := range v.Owner {
			if len(held) < want && v.Owner[p] == "" {
				v.Owner[p] = o.me
				held = append(held, p)
			}
		}
		if _, err = o.state.save(ctx, keyOwners, v, rev); err == nil {
			slices.Sort(held)
			return held, nil
		}
		if !errors.Is(err, ErrStale) {
			return nil, err
		}
	}
	return nil, ErrStale
}

func (o *Owners) load(ctx context.Context) (ownersValue, uint64, error) {
	var v ownersValue
	rev, err := o.state.load(ctx, keyOwners, &v)
	if err != nil {
		return v, rev, err
	}
	if v.Epoch != o.state.epoch.String() || len(v.Owner) != o.partitions || v.Members == nil {
		v = ownersValue{Epoch: o.state.epoch.String(), Owner: make([]string, o.partitions), Members: map[string]int64{}}
	}
	return v, rev, nil
}

// expire 移除本地观察到心跳停止超过 LeaseTTL 的副本。首次见到的副本从现在开始计时，不依赖各节点时钟一致。
func (o *Owners) expire(v *ownersValue) {
	now := o.clock.Now()
	for name, value := range v.Members {
		last, known := o.seen[name]
		switch {
		case name == o.me:
		case !known || last.value != value:
			o.seen[name] = beat{value: value, at: now}
		case now.Sub(last.at) >= LeaseTTL:
			delete(v.Members, name)
			delete(o.seen, name)
		}
	}
	for p, name := range v.Owner {
		if _, ok := v.Members[name]; name != "" && !ok {
			v.Owner[p] = ""
		}
	}
	for name := range o.seen {
		if _, ok := v.Members[name]; !ok {
			delete(o.seen, name)
		}
	}
}

// Leave 在正常退出时让出全部分区，接管不必等待心跳过期。
func (o *Owners) Leave(ctx context.Context) error {
	for range 8 {
		v, rev, err := o.load(ctx)
		if err != nil {
			return err
		}
		delete(v.Members, o.me)
		for p := range v.Owner {
			if v.Owner[p] == o.me {
				v.Owner[p] = ""
			}
		}
		if _, err = o.state.save(ctx, keyOwners, v, rev); err == nil || !errors.Is(err, ErrStale) {
			return err
		}
	}
	return ErrStale
}
