package scenario

import (
	"errors"
	"fmt"
	"iter"
	"strconv"
	"strings"
	"time"
)

// Shard 是以零开始的静态分片信息。
type Shard struct {
	Index int `json:"index"`
	Count int `json:"count"`
}

// ParseShard 解析 i/n。
func ParseShard(raw string) (Shard, error) {
	l, r, ok := strings.Cut(raw, "/")
	i, e1 := strconv.ParseUint(l, 10, 31)
	n, e2 := strconv.ParseUint(r, 10, 31)
	if !ok || e1 != nil || e2 != nil || i >= n {
		return Shard{}, errors.New("分片须为 0≤i<n 的 i/n")
	}
	return Shard{int(i), int(n)}, nil
}

// String 返回命令行使用的分片写法。
func (s Shard) String() string { return fmt.Sprintf("%d/%d", s.Index, s.Count) }

// Check 核对建连起点和分布式运行的必需参数。
func (s Shard) Check(now, start time.Time, id string) error {
	if s.Count > 1 && (start.IsZero() || id == "") {
		return errors.New("多分片须提供 start-at 和 run-id")
	}
	if !start.IsZero() && !start.After(now) {
		return errors.New("建连起点已过")
	}
	if id != "" && !ValidName(id) {
		return errors.New("run-id 格式非法")
	}
	return nil
}

// Period 是报告中的半开阶段区间。
type Period struct {
	Name    string `json:"name"`
	StartMS int64  `json:"start_ms"`
	EndMS   int64  `json:"end_ms"`
	Measure bool   `json:"measure"`
}

// Timeline 以全量设备数统一计算各阶段起止时刻。
func (s *Scenario) Timeline(start time.Time) []Period {
	d := (s.Count() + s.Connect.Rate - 1) / s.Connect.Rate
	at := start.Add(time.Duration(d) * time.Second).Add(s.Connect.Margin)
	phases := make([]Period, len(s.Phases))
	for i, p := range s.Phases {
		next := at.Add(p.Duration)
		phases[i] = Period{p.Name, at.UnixMilli(), next.UnixMilli(), p.Measure}
		at = next
	}
	return phases
}

// Key 是凭据分配和续建时使用的产品键。
type Key struct {
	Tenant  string `json:"tenant"`
	Product string `json:"product"`
	Auth    string `json:"auth"`
}

// Device 是一个静态分配的设备。Index、Number、Ordinal 分别是组内、全局和产品内下标。
type Device struct {
	Key
	Group   int
	Index   int
	Number  int
	Ordinal int
}

// ConnectAt 返回设备最早开始建连的时刻。
func (s *Scenario) ConnectAt(start time.Time, d Device) time.Time {
	return start.Add(time.Duration(d.Number) * time.Second / time.Duration(s.Connect.Rate))
}

// Demand 是一个租户的一个产品所需的凭据总数。
type Demand struct {
	Key
	Profile string
	Count   int
}

// segments 按分组顺序分配连续的租户区间，前几个租户各多分配一个余数设备。
func (s *Scenario) segments() iter.Seq2[int, Demand] {
	return func(yield func(int, Demand) bool) {
		for i := range s.Groups {
			g := &s.Groups[i]
			tenants := s.Tenants
			if g.Tenant != "" {
				tenants = []string{g.Tenant}
			}
			for j, t := range tenants {
				n := g.tenantCount(t, j, len(tenants))
				if n > 0 && !yield(i, Demand{Key{t, g.Product, g.Auth}, g.Profile, n}) {
					return
				}
			}
		}
	}
}

// Devices 所有分片按相同顺序消耗凭据下标，保证一台设备不会落到两个分片。
func (s *Scenario) Devices(shard Shard) iter.Seq[Device] {
	return func(yield func(Device) bool) {
		used := map[Key]int{}
		group, base, number := 0, 0, 0
		for i, d := range s.segments() {
			if group != i {
				base, group = 0, i
			}
			first := (shard.Index - base%shard.Count + shard.Count) % shard.Count
			for k := first; k < d.Count; k += shard.Count {
				if !yield(Device{Key: d.Key, Group: i, Index: base + k, Number: number + k, Ordinal: used[d.Key] + k}) {
					return
				}
			}
			used[d.Key] += d.Count
			base += d.Count
			number += d.Count
		}
	}
}

// Demands 合并跨分组的相同产品，保持首次出现顺序。
func (s *Scenario) Demands() []Demand {
	var out []Demand
	pos := map[Key]int{}
	for _, d := range s.segments() {
		if i, ok := pos[d.Key]; ok {
			out[i].Count += d.Count
			continue
		}
		pos[d.Key] = len(out)
		out = append(out, d)
	}
	return out
}

func (g *Group) tenantCount(alias string, index, count int) int {
	if g.TenantCounts != nil {
		return g.TenantCounts[alias]
	}
	n := g.Count / count
	if index < g.Count%count {
		n++
	}
	return n
}
