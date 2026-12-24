package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/test/load/device"
)

func lease(ctx context.Context, node string) (time.Time, error) {
	p, err := port("IOT_VALKEY_PORT", 6379)
	if err != nil {
		return time.Time{}, err
	}
	client := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:" + p, Username: "reader",
		Password: os.Getenv("IOT_VALKEY_READER_PASSWORD"),
	})
	defer client.Close()
	members, err := client.ZRangeWithScores(ctx, session.NodeIndexKey(), 0, -1).Result()
	if err != nil {
		return time.Time{}, err
	}
	return expiry(node, members)
}

func expiry(node string, members []redis.Z) (time.Time, error) {
	valid := regexp.MustCompile("^" + regexp.QuoteMeta(node) + "-[a-z0-9]{6}$")
	var expires int64
	for _, entry := range members {
		name, _ := entry.Member.(string)
		if valid.MatchString(name) {
			expires = max(expires, int64(entry.Score))
		}
	}
	if expires <= 0 {
		return time.Time{}, invalid("未读到被终止节点的租约")
	}
	return time.UnixMilli(expires), nil
}

func (e *experiment) presence(ctx context.Context, at time.Time) error {
	connected, err := e.sim.presence(ctx, at)
	if err != nil {
		return err
	}
	e.r.observe("presence.connected", float64(connected))
	// verify 会等到所有应重连的设备均已恢复，额外等一个抓取周期让 Prometheus 读到稳定快照。
	if err := waitUntil(ctx, e.clk, e.clk.Now().Add(16*time.Second)); err != nil {
		return err
	}
	actual, err := e.monitor.query(ctx, `sum(iot_connector_connections{service="connector"})`, time.Time{})
	if err != nil {
		return err
	}
	e.r.observe("presence.connector", actual)
	if actual != float64(connected) {
		return failed("connector 登记连接 %.0f，模拟器在线 %d", actual, connected)
	}
	return nil
}

func (e *experiment) kill(ctx context.Context) (err error) {
	const node = "connector-load-1"
	v, err := e.containers.replicas(ctx, node, 1)
	if err != nil {
		return err
	}
	if err := e.wait(ctx, "steady+1m"); err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, cleanup(ctx, func(ctx context.Context) error { return e.containers.restore(ctx, v) }))
	}()
	at := e.clk.Now()
	e.r.event("kill", at)
	if err := e.containers.control(ctx, "kill", v...); err != nil {
		return err
	}
	expiry, err := lease(ctx, node)
	if err != nil {
		return err
	}
	if expiry.Before(at) {
		return invalid("读到的租约在注入前已过期")
	}
	e.r.event("lease_expired", expiry)
	if err := e.presence(ctx, expiry.Add(time.Minute)); err != nil {
		return err
	}
	return e.wait(ctx, "drain")
}

func (e *experiment) reconnect(ctx context.Context) error {
	start, err := e.t.at("steady+1m")
	if err != nil {
		return err
	}
	alias := e.l.Tenants[0]
	p, err := e.cat.find(alias, "")
	if err != nil {
		return err
	}
	token, err := e.users[alias].admin(ctx, e.g)
	if err != nil {
		return err
	}
	url, err := postgresURL("iot_device", "iot_monitor", os.Getenv("IOT_PG_MONITOR_PASSWORD"))
	if err != nil {
		return err
	}
	cfg := device.Config{
		PGURL: url, PrometheusURL: e.monitor.prom, BaseURL: e.g.base,
		Token: token, TenantID: p.TenantID, ProductID: p.ID, OutDir: e.l.runDir, Start: start,
	}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return e.bus.arrivals(ctx, e.clk, start, e.r) })
	g.Go(func() error { return device.Observe(ctx, cfg) })
	g.Go(func() error { return e.presence(ctx, start.Add(130*time.Second)) })
	return g.Wait()
}

func (e *experiment) debounce(ctx context.Context) error {
	svc := e.l.fault
	replicas, action, d, deadline := 2, "kill", time.Second, 90*time.Second
	switch svc {
	case "scheduler":
		deadline = 82 * time.Second
	case "valkey":
		replicas, action, d, deadline = 1, "stop", 130*time.Second, 190*time.Second
	}
	vs, err := e.containers.replicas(ctx, svc, replicas)
	if err != nil {
		return err
	}
	if err := e.wait(ctx, "steady+63s"); err != nil {
		return err
	}
	at := e.clk.Now()
	e.r.event("fault", at)
	if err := e.hold(ctx, vs[:1], action, "fault", time.Time{}, d); err != nil {
		return err
	}
	check := at.Add(deadline)
	if svc == "valkey" {
		check = time.UnixMilli(e.r.Events["fault_restore"]).Add(time.Minute)
	}
	if !e.clk.Now().Before(check) {
		return invalid("故障恢复太慢，错过在线核对时刻")
	}
	e.r.event("debounce_check", check)
	// presence 可能继续等待在线集合收敛，不得推迟 OFFLINE 核对。
	var checks errgroup.Group
	checks.Go(func() error { return e.presence(ctx, check) })
	checks.Go(func() error { return e.offline(ctx, at, check) })
	return checks.Wait()
}

func (e *experiment) redeliver(ctx context.Context) error {
	p, err := e.t.phase("steady")
	if err != nil {
		return err
	}
	g, run := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := e.bus.redeliver(run, e.clk, e.g, p, e.r); err != nil {
			return err
		}
		e.r.event("replay_ack", e.clk.Now())
		return nil
	})
	g.Go(func() error {
		return e.beforeReplay(run, time.UnixMilli(p.Start).Add(7*time.Minute))
	})
	g.Go(func() error { return e.pauseTargets(run) })
	if err := g.Wait(); err != nil {
		return err
	}
	return e.afterReplay(ctx)
}

func (e *experiment) pauseTargets(ctx context.Context) error {
	for i := range 5 {
		node := fmt.Sprintf("connector-load-%d", 1+i%4)
		v, err := e.containers.replicas(ctx, node, 1)
		if err != nil {
			return err
		}
		if err := e.wait(ctx, fmt.Sprintf("steady+%dm", i+1)); err != nil {
			return err
		}
		e.r.event(fmt.Sprintf("pause_%d", i+1), e.clk.Now())
		if err := e.containers.hold(ctx, v, "pause", 6*time.Second); err != nil {
			return err
		}
	}
	return nil
}
