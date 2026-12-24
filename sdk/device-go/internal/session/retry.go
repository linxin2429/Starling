// Package session 管理一次设备身份的连接循环和退避状态，包括跨 Run 的接管判定。
package session

import (
	"errors"
	"math/rand/v2"
	"time"

	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

// ErrSubscription 表示服务端拒绝了必需的系统订阅。
var ErrSubscription = errors.New("device: 平台拒绝系统订阅")

// Policy 只由 Run 所在协程访问。
type Policy struct {
	attempts  int
	abandoned time.Time
	random    func() float64
}

// Abandon 标记一条已发出 CONNECT 但没等到 CONNACK 的连接尝试。
func (p *Policy) Abandon() { p.abandoned = time.Now() }

// Decide 根据失败阶段、原因码和在线时长确定下一步。true 表示应用应关注该失败。
func (p *Policy) Decide(d *events.Disconnect, onlineSince time.Time) bool {
	if p.random == nil {
		p.random = rand.Float64
	}
	if !onlineSince.IsZero() && time.Since(onlineSince) >= time.Minute {
		p.attempts = 0
	}
	span := min(120*time.Second, time.Second<<min(p.attempts, 7))
	p.attempts++
	d.Class = p.class(d)
	var floor time.Duration
	switch d.Class {
	case "immediate":
		span = time.Second
	case "drain":
		span = 5 * time.Second
	case "busy":
		floor = 30 * time.Second
	case "throttled":
		floor = time.Minute
	case "long":
		floor = 5 * time.Minute
		span = time.Minute
	case "stop":
		return false
	}
	d.RetryIn = floor + time.Duration(float64(span)*p.random())
	return d.Class == "long" || d.Class == "throttled"
}

func (p *Policy) class(d *events.Disconnect) string {
	if errors.Is(d.Err, transport.ErrPing) {
		return "immediate"
	}
	if errors.Is(d.Err, transport.ErrTLS) || errors.Is(d.Err, ErrSubscription) {
		return "long"
	}
	if refused, ok := errors.AsType[*transport.Refused](d.Err); ok {
		d.By, d.Code = "server", refused.Code
		return connackClass(d.Code)
	}
	if d.By != "server" {
		return "normal"
	}
	switch d.Code {
	case 0x8d:
		return "immediate"
	case 0x8b:
		return "drain"
	case 0x89:
		return "busy"
	case 0x96:
		return "throttled"
	case 0x82, 0x87, 0x95:
		return "long"
	case 0x8e:
		if p.abandoned.IsZero() || time.Since(p.abandoned) > 30*time.Second {
			return "stop"
		}
		p.abandoned = time.Time{}
	}
	return "normal"
}

func connackClass(code byte) string {
	switch code {
	case 0x88, 0x89, 0x9f, 3:
		return "busy"
	case 0x84, 0x85, 0x86, 0x87, 0x8a, 0x8c, 0x97, 0x9a, 1, 2, 4, 5:
		return "long"
	default:
		return "normal"
	}
}
