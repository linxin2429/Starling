package pipeline

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/test/load/scriptproxy"
)

// crashProxy 每个 gRPC 地址对应一个实际服务副本。只改 processor 的目标，保留原来的 round_robin。
type crashProxy struct {
	c          containers
	instances  []*scriptproxy.Proxy
	scripts    []replica
	callers    []replica
	override   string
	replaced   bool
	wg         sync.WaitGroup
	mu         sync.Mutex
	restoreErr error
}

func (p *crashProxy) terminate(ctx context.Context, r replica) error {
	if err := cleanup(ctx, func(ctx context.Context) error { return p.c.control(ctx, "kill", r) }); err != nil {
		return err
	}
	// 让代理立即重置在途连接，容器恢复不能占用原调用的剩余 deadline。
	p.wg.Go(func() {
		err := cleanup(ctx, func(ctx context.Context) error {
			if err := waitUntil(ctx, p.c.clk, p.c.clk.Now().Add(200*time.Millisecond)); err != nil {
				return err
			}
			s, err := p.c.state(ctx, r)
			if err != nil {
				return err
			}
			if !s.Running {
				return p.c.control(ctx, "start", r)
			}
			return nil
		})
		p.mu.Lock()
		defer p.mu.Unlock()
		p.restoreErr = errors.Join(p.restoreErr, err)
	})
	return nil
}

func (p *crashProxy) bind(ctx context.Context, vs []replica) ([]string, string, error) {
	var hosts []string
	port := "0"
	for i, r := range vs {
		ip, gateway, err := p.c.network(ctx, r)
		if err != nil {
			return nil, "", err
		}
		if i == 0 {
			gateway = p.c.l.gateway
		} else if gateway == p.c.l.gateway {
			return nil, "", invalid("模拟器网关与压测网络网关应为不同私网地址")
		}
		listener, err := new(net.ListenConfig).Listen(ctx, "tcp4", net.JoinHostPort(gateway, port))
		if err != nil {
			return nil, "", err
		}

		_, port, err = net.SplitHostPort(listener.Addr().String())
		if err != nil {
			return nil, "", errors.Join(err, listener.Close())
		}
		proxy, err := scriptproxy.Start(listener, net.JoinHostPort(ip, "9000"), func(ctx context.Context) error {
			return p.terminate(ctx, r)
		})
		if err != nil {
			return nil, "", errors.Join(err, listener.Close())
		}
		p.instances = append(p.instances, proxy)
		hosts = append(hosts, "load-script-proxy="+gateway)
	}
	return hosts, port, nil
}

func (j *job) openProxy(ctx context.Context) (*crashProxy, error) {
	pool := j.users["a"].Pool
	vs, err := j.containers.replicas(ctx, "script-"+pool, 2)
	if err != nil {
		return nil, err
	}
	p := &crashProxy{c: j.containers, scripts: vs}
	if err := p.open(ctx, pool); err != nil {
		return nil, errors.Join(err, p.close(ctx))
	}
	return p, nil
}

func (p *crashProxy) open(ctx context.Context, pool string) error {
	hosts, port, err := p.bind(ctx, p.scripts)
	if err != nil {
		return err
	}
	key := "IOT_PROCESSOR_SCRIPT__POOLS__" + strings.ToUpper(pool) + "__TARGET"
	overlay := map[string]any{"services": map[string]any{"processor": map[string]any{
		"extra_hosts": hosts,
		"environment": map[string]string{key: "dns:///load-script-proxy:" + port},
	}}}
	b, err := yaml.Marshal(overlay)
	if err != nil {
		return err
	}
	path := filepath.Join(p.c.l.runDir, "script-proxy.yaml")
	if err := privateWrite(path, b); err != nil {
		return err
	}
	p.override = path
	p.replaced = true
	if err := p.c.processor(ctx, path); err != nil {
		return err
	}
	p.callers, err = p.c.replicas(ctx, "processor", 2)
	return err
}

func (p *crashProxy) disarm() {
	for _, proxy := range p.instances {
		proxy.Disarm()
	}
}

func (p *crashProxy) close(ctx context.Context) error {
	p.disarm()
	var errs []error
	for _, proxy := range p.instances {
		errs = append(errs, proxy.Close())
	}
	p.wg.Wait()
	errs = append(errs, p.restoreErr)
	if p.replaced {
		errs = append(errs, cleanup(ctx, func(ctx context.Context) error {
			return errors.Join(p.c.restore(ctx, p.scripts), p.c.processor(ctx, ""))
		}))
	}
	if p.override != "" {
		errs = append(errs, os.Remove(p.override))
	}
	return errors.Join(errs...)
}

func (p *crashProxy) count(r *record) error {
	var kills, before int
	byCaller := map[string]int{}
	for _, proxy := range p.instances {
		for _, event := range proxy.Events() {
			switch event.Kind {
			case "error":
				return invalid("脚本副本注入失败: %s", event.Error)
			case "interrupted":
				byCaller[event.Caller]++
			case "killed":
				kills++
				if event.Time.UnixMilli() <= r.Events["a_circuit_open"] {
					before++
				}
				r.event("proxy_kill_"+strconv.Itoa(kills), event.Time)
			}
		}
	}
	for ip, n := range byCaller {
		r.observe("proxy.interrupted."+ip, float64(n))
	}
	r.observe("proxy.kills", float64(kills))
	r.observe("proxy.kills_before_open", float64(before))
	if kills == 0 || len(byCaller) == 0 {
		return invalid("没有复现进程退出与在途中断")
	}
	if before > len(p.callers)*(len(p.scripts)+3) {
		return failed("熔断前脚本副本退出次数 %d 超过上界", before)
	}
	return nil
}

func (p *crashProxy) unchanged(ctx context.Context, since time.Time) error {
	for _, v := range p.scripts {
		s, err := p.c.state(ctx, v)
		if err != nil {
			return err
		}
		if !s.Running || s.StartedAt.After(since) {
			return failed("异常脚本使池内服务进程退出")
		}
	}
	return nil
}

func (e *experiment) arm(ctx context.Context, x Product, phase period) error {
	pool := e.users["a"].Pool
	expr := `sum(iot_scriptclient_tenant_circuit_open_total{service="processor",pool="` + pool + `"})`
	initial, err := e.monitor.query(ctx, expr, time.Time{})
	if err != nil {
		return err
	}
	if err := e.wait(ctx, "crash"); err != nil {
		return err
	}
	if err := e.proxy.unchanged(ctx, time.UnixMilli(e.t.Phases[0].Start)); err != nil {
		return err
	}
	start := e.clk.Now()
	e.r.event("proxy_start", start)
	for _, p := range e.proxy.instances {
		p.Arm(x.TenantID)
	}
	defer e.proxy.disarm()
	for e.clk.Now().UnixMilli() < phase.End-60000 {
		entries, err := e.containers.events(ctx, e.proxy.callers, x, start)
		if err != nil {
			return err
		}
		if opened := firstOpen(entries, start); !opened.IsZero() {
			e.proxy.disarm()
			e.r.event("proxy_stop", e.clk.Now())
			e.r.event("a_circuit_open", opened)
			// 立即停注入，避免轮询 Prometheus 时继续终止进程。再等一个抓取周期对照计数器。
			if err := waitUntil(ctx, e.clk, e.clk.Now().Add(16*time.Second)); err != nil {
				return err
			}
			final, err := e.monitor.query(ctx, expr, time.Time{})
			if err != nil {
				return err
			}
			if final <= initial {
				return invalid("A 熔断日志与调用方计数器不一致")
			}
			return e.proxy.count(e.r)
		}
		if err := waitUntil(ctx, e.clk, e.clk.Now().Add(250*time.Millisecond)); err != nil {
			return err
		}
	}
	return invalid("A 调用方侧未打开熔断或恢复验证时间不足")
}

func firstOpen(entries []circuit, start time.Time) time.Time {
	var first time.Time
	for _, event := range entries {
		if event.Msg == "脚本版本熔断打开" && !event.Time.Before(start) && (first.IsZero() || event.Time.Before(first)) {
			first = event.Time
		}
	}
	return first
}

// 5 分钟结束才允许首个探测请求发出。再留一次 2 秒 RPC 和 1 秒排队、日志采集余量。
func resolves(events []circuit) (time.Time, bool) {
	var first, closed time.Time
	for _, event := range events {
		switch event.Msg {
		case "脚本版本熔断打开":
			if !first.IsZero() || !closed.IsZero() || event.Time.IsZero() {
				return closed, false
			}
			first = event.Time
		case "脚本版本隔离解除":
			if first.IsZero() {
				continue
			}
			if event.Time.Before(first) || event.Time.Sub(first) > 5*time.Minute+3*time.Second {
				return closed, false
			}
			closed = event.Time
			first = time.Time{}
		}
	}
	return closed, first.IsZero()
}

func (p *crashProxy) observe(tenant string) {
	for _, proxy := range p.instances {
		proxy.ObserveDecode(tenant)
	}
}

func (e *experiment) crash(ctx context.Context) error {
	x, err := e.cat.find("a", "")
	if err != nil {
		return err
	}
	victim, err := e.cat.find("e", "")
	if err != nil {
		return err
	}
	p, err := e.t.phase("crash")
	if err != nil {
		return err
	}
	if err := waitUntil(ctx, e.clk, time.UnixMilli(p.Start).Add(-3*time.Second)); err != nil {
		return err
	}
	e.proxy.observe(victim.TenantID)
	defer e.proxy.observe("")
	if err := e.arm(ctx, x, p); err != nil {
		return err
	}
	if err := waitUntil(ctx, e.clk, time.UnixMilli(p.End).Add(3*time.Second)); err != nil {
		return err
	}
	e.proxy.observe("")
	e.proxy.recordPressure(e.r, victim.TenantID, p)
	drain, err := e.t.at("drain")
	if err != nil {
		return err
	}
	if err := waitUntil(ctx, e.clk, drain); err != nil {
		return err
	}
	var last time.Time
	for _, v := range e.proxy.callers {
		entries, err := e.containers.events(ctx, []replica{v}, victim, time.UnixMilli(p.Start))
		if err != nil {
			return err
		}
		closed, ok := resolves(entries)
		if !ok {
			return failed("E 的误伤熔断未在首个半开周期内恢复")
		}
		if closed.After(last) {
			last = closed
		}
	}
	if !last.IsZero() {
		e.r.event("e_circuit_closed", last)
	}
	return nil
}
