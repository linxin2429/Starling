package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
)

func (e *experiment) pool(ctx context.Context) ([]replica, error) {
	return e.containers.replicas(ctx, "script-"+e.users["a"].Pool, 2)
}

// hold 记录容器实际停止和恢复的边界。预先停副本时还要完整覆盖计量阶段。
func (e *experiment) hold(
	ctx context.Context, vs []replica, action, name string, start time.Time, d time.Duration,
) error {
	err := e.containers.during(ctx, vs, action, func() error {
		at := e.clk.Now()
		e.r.event(name+"_stopped", at)
		if !start.IsZero() && at.After(start) {
			return invalid("%s 开始前未能停止目标副本", name)
		}
		if at.After(start) {
			start = at
		}
		if err := waitUntil(ctx, e.clk, start.Add(d)); err != nil {
			return err
		}
		if action == "stop" {
			if err := e.containers.stopped(ctx, vs); err != nil {
				return err
			}
		}
		e.r.event(name+"_restore", e.clk.Now())
		return nil
	})
	if err == nil {
		e.r.event(name+"_ready", e.clk.Now())
	}
	return err
}

func (c containers) stopped(ctx context.Context, vs []replica) error {
	for _, v := range vs {
		state, err := c.state(ctx, v)
		if err != nil {
			return err
		}
		if state.Running {
			return invalid("%s 在注入结束前提前恢复", v.service)
		}
	}
	return nil
}

func (e *experiment) stopPool(ctx context.Context) error {
	vs, err := e.pool(ctx)
	if err != nil {
		return err
	}
	if err := e.wait(ctx, "fault"); err != nil {
		return err
	}
	return e.hold(ctx, vs, "stop", "pool", time.Time{}, 10*time.Minute)
}

func (e *experiment) reduce(ctx context.Context) error {
	vs, err := e.containers.replicas(ctx, "processor", 2)
	if err != nil {
		return err
	}
	start, err := e.t.at("one_processor")
	if err != nil {
		return err
	}
	// drain2 的末尾没有 A 流量，给 Docker 的 10 秒优雅停机预留时间。
	if err := waitUntil(ctx, e.clk, start.Add(-12*time.Second)); err != nil {
		return err
	}
	return e.hold(ctx, vs[:1], "stop", "one_processor", start, 5*time.Minute)
}

func (e *experiment) rolling(ctx context.Context) error {
	vs, err := e.containers.replicas(ctx, "processor", 2)
	if err != nil {
		return err
	}
	if err := e.wait(ctx, "backlog"); err != nil {
		return err
	}
	if err := e.hold(ctx, vs, "stop", "backlog", time.Time{}, 2*time.Minute); err != nil {
		return err
	}
	vs, err = e.pool(ctx)
	if err != nil {
		return err
	}
	for i, v := range vs {
		if err := e.wait(ctx, fmt.Sprintf("rolling+%dm", 2*i)); err != nil {
			return err
		}
		if err := e.containers.control(ctx, "restart", v); err != nil {
			return err
		}
		if err := e.containers.waitReady(ctx, v); err != nil {
			return err
		}
	}
	return nil
}

// 相同的池可能同时包含故障租户和被误伤租户。低基数计数器用于确认事件，日志标识具体租户。
type circuit struct {
	Time    time.Time `json:"time"`
	Msg     string    `json:"msg"`
	Tenant  string    `json:"tenant_id"`
	Product string    `json:"product_id"`
	Version int64     `json:"script_version"`
}

func parseCircuits(body []byte, p Product) []circuit {
	var entries []circuit
	for line := range bytes.SplitSeq(body, []byte{'\n'}) {
		if !bytes.Contains(line, []byte(p.ID)) {
			continue
		}
		var event circuit
		if json.Unmarshal(line, &event) != nil || event.Tenant != p.TenantID ||
			event.Product != p.ID || event.Version != p.Version {
			continue
		}
		switch event.Msg {
		case "脚本熔断打开", "脚本版本熔断打开", "脚本版本隔离解除":
			entries = append(entries, event)
		}
	}
	return entries
}

func (c containers) events(ctx context.Context, vs []replica, p Product, since time.Time) ([]circuit, error) {
	var out []circuit
	for _, v := range vs {
		data, err := c.run(ctx, "logs", "--since", since.UTC().Format(time.RFC3339Nano), v.id)
		if err != nil {
			return nil, err
		}
		out = append(out, parseCircuits(data, p)...)
	}
	return out, nil
}

func (e *experiment) current(ctx context.Context, x Product) (Product, error) {
	token, err := e.users[x.Tenant].admin(ctx, e.g)
	if err != nil {
		return x, err
	}
	p := new(productv1.Product)
	if err := e.g.request(ctx, "GET", "products/"+x.ID, token, nil, p); err != nil {
		return x, err
	}
	x.Version = p.GetScriptVersion()
	if x.Version <= 0 {
		return x, invalid("脚本版本为空")
	}
	return x, nil
}

func (e *experiment) pair(ctx context.Context) (Product, error) {
	x, err := e.cat.find("a", "x")
	if err != nil {
		return x, err
	}
	y, err := e.cat.find("a", "y")
	if err != nil {
		return x, err
	}
	x, err = e.current(ctx, x)
	if err != nil {
		return x, err
	}
	y, err = e.current(ctx, y)
	if err != nil {
		return x, err
	}
	if x.Version == y.Version+1 {
		// 前次运行已升级 X，复跑前将 Y 推进到同版本，记录仍按各自 product_id 隔离。
		if err := e.publish(ctx, y); err != nil {
			return x, err
		}
		y, err = e.current(ctx, y)
		if err != nil {
			return x, err
		}
	}
	if x.Version != y.Version || x.ID == y.ID {
		return x, invalid("X、Y 必须是同版本的两个产品")
	}
	return x, nil
}

func (e *experiment) loop(ctx context.Context) error {
	vs, err := e.pool(ctx)
	if err != nil {
		return err
	}
	x, err := e.pair(ctx)
	if err != nil {
		return err
	}
	phase, err := e.t.phase("fault")
	if err != nil {
		return err
	}
	if err := e.wait(ctx, "fault"); err != nil {
		return err
	}
	for e.clk.Now().UnixMilli() < phase.End-30000 {
		events, err := e.containers.events(ctx, vs, x, time.UnixMilli(phase.Start))
		if err != nil {
			return err
		}
		for _, event := range events {
			if event.Msg == "脚本熔断打开" {
				e.r.event("x_circuit_open", event.Time)
				return e.publishAndConfirm(ctx, x)
			}
		}
		if err := waitUntil(ctx, e.clk, e.clk.Now().Add(time.Second)); err != nil {
			return err
		}
	}
	return invalid("未观察到 X 旧版本熔断")
}

func (e *experiment) publishAndConfirm(ctx context.Context, x Product) error {
	if err := e.publish(ctx, x); err != nil {
		return err
	}
	active, err := e.current(ctx, x)
	if err != nil {
		return err
	}
	if active.Version <= x.Version {
		return invalid("发布后 X 的活动脚本版本未推进")
	}
	e.r.event("x_published", e.clk.Now())
	return nil
}
