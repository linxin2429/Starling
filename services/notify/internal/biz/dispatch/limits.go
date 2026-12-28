package dispatch

import (
	"slices"
	"time"
)

// Dimension 是一项必须原子预扣的额度。日预算用 UTC，其他窗口按微秒滑动。
type Dimension struct {
	Name         string
	Subject      []byte
	Window       time.Duration
	Limit, Units int
	Daily        bool
}

// Subjects 在租户密钥域内对账号、目标及渠道分开做盲索引。
type Subjects struct {
	Tenant, Channel, Account, Target []byte
}

// TestLimit 在登记时扣减，防止反复提交探测和真实测试绕过限制。
func (s Subjects) TestLimit() Dimension {
	return Dimension{Name: "test", Subject: s.Channel, Window: time.Hour, Limit: 10, Units: 1}
}

// Limits 只在发放许可的事务内使用。跨供应商的短信地址共用同一指纹和额度。
func (s Subjects) Limits(op Operation, c Channel, units, rate int) []Dimension {
	if op == Probe {
		return nil
	}
	if op == Query {
		return []Dimension{{Name: "query", Subject: s.Account, Window: time.Second, Limit: 5, Units: max(1, units)}}
	}
	if rate <= 0 {
		rate = 5
	}
	all := []Dimension{
		{Name: "tenant", Subject: s.Tenant, Window: time.Second, Limit: 20, Units: 1},
		{Name: "channel", Subject: s.Channel, Window: time.Second, Limit: min(5, rate), Units: 1},
	}
	target := func(name string, window time.Duration, n int) {
		all = append(all, Dimension{Name: name, Subject: s.Target, Window: window, Limit: n, Units: 1})
	}
	daily := func(name string, n, cost int) {
		all = append(all, Dimension{
			Name: name, Subject: s.Tenant, Window: 24 * time.Hour, Limit: n, Units: cost, Daily: true,
		})
	}
	switch c {
	case SMTP:
		target("mail", time.Hour, 20)
	case AliSMS, TencentSMS:
		target("sms", time.Hour, 5)
		daily("sms_day", 1000, units)
	case AliVoice:
		target("voice", time.Hour, 3)
		daily("voice_day", 100, 1)
	case DingTalk, Feishu, WeCom:
		target("robot_gap", 4*time.Second, 1)
		target("robot", time.Minute, 15)
		// 即使轮换机器人令牌，渠道本身的间隔与分钟额度也不能刷新。
		all = append(all,
			Dimension{Name: "channel_gap", Subject: s.Channel, Window: 4 * time.Second, Limit: 1, Units: 1},
			Dimension{Name: "channel_minute", Subject: s.Channel, Window: time.Minute, Limit: 15, Units: 1})
	case Webhook:
		target("webhook", time.Second, 5)
	}
	return all
}

// Bucket 只保留当前滑动窗口的计量时刻。日计费只存总量。
type Bucket struct {
	Units int
	Hits  []time.Time
}

// Reserve 试算一项预扣，返回零值表示成功。完整许可绑定全部维度后才能提交。
func (b *Bucket) Reserve(d Dimension, now time.Time) time.Time {
	if d.Daily {
		if d.Units < 1 || b.Units+d.Units > d.Limit {
			return now.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
		}
		b.Units += d.Units
		return time.Time{}
	}
	cut := now.Add(-d.Window)
	b.Hits = slices.DeleteFunc(b.Hits, func(t time.Time) bool { return !t.After(cut) })
	if d.Units < 1 || d.Units > d.Limit {
		return now.Add(d.Window)
	}
	if total := len(b.Hits) + d.Units; total > d.Limit {
		return b.Hits[total-d.Limit-1].Add(d.Window)
	}
	for range d.Units {
		b.Hits = append(b.Hits, now)
	}
	slices.SortFunc(b.Hits, time.Time.Compare)
	return time.Time{}
}

// Sample 是端点最近 60 秒的协议观测，不包括限流等待。
type Sample struct {
	At     time.Time
	Failed bool
}

// Circuit 仅针对同一账号、凭据代次、渠道修订、端点及操作，探测权绑定唯一尝试。
type Circuit struct {
	Hits             []Sample
	Streak, Cooldown int
	OpenUntil        time.Time
	Holder           string
	Blocked          bool
}

// Admit 返回拒绝等待时间；不可自动恢复的阻断单独检查 Blocked。
func (c *Circuit) Admit(now time.Time, attempt string) time.Time {
	if c.Blocked || now.Before(c.OpenUntil) {
		return c.OpenUntil
	}
	if !c.OpenUntil.IsZero() {
		c.Holder, c.OpenUntil = attempt, now.Add(WorkLease)
	}
	return time.Time{}
}

// Complete 只在报告首次落账时统计一次；迟到且代次失效的结果不能关闭新开的熔断窗口。
func (c *Circuit) Complete(attempt string, now time.Time, reason string, retryAfter int) {
	if reason == "IDENTITY" || reason == "POLICY" || reason == "INVALID_MATERIAL" {
		c.Blocked = true
		return
	}
	if reason == "RATE_LIMIT" {
		c.Hold(now.Add(time.Duration(max(1, retryAfter)) * time.Second))
		return
	}
	failed := reason == "TRANSPORT" || reason == "SERVICE" || reason == "LOST"
	if !c.OpenUntil.IsZero() {
		if c.Holder != attempt {
			return
		}
		if failed {
			c.open(now)
		} else {
			*c = Circuit{}
		}
		return
	}
	if reason == "EXPIRED" {
		return
	}
	c.observe(now, failed)
}

func (c *Circuit) observe(now time.Time, failed bool) {
	c.Hits = slices.DeleteFunc(c.Hits, func(s Sample) bool { return !s.At.After(now.Add(-time.Minute)) })
	c.Hits = append(c.Hits, Sample{At: now, Failed: failed})
	if failed {
		c.Streak++
	} else {
		c.Streak = 0
	}
	bad := 0
	for _, s := range c.Hits {
		if s.Failed {
			bad++
		}
	}
	if c.Streak >= 5 || len(c.Hits) >= 20 && bad*2 >= len(c.Hits) {
		c.open(now)
	}
}

// Hold 按受信账户限流时刻停发，额度等待不算传输故障。
func (c *Circuit) Hold(until time.Time) {
	if until.After(c.OpenUntil) {
		c.OpenUntil, c.Holder = until, ""
	}
}

func (c *Circuit) open(now time.Time) {
	c.Cooldown = min(600, max(30, c.Cooldown*2))
	c.OpenUntil, c.Holder = now.Add(time.Duration(c.Cooldown)*time.Second), ""
	c.Hits, c.Streak = nil, 0
}
