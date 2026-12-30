package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sync/errgroup"
)

type observer func(context.Context, time.Time, time.Time) error

type experiment struct {
	*job
	t        timeline
	rows     []backlog
	degraded string
	observe  observer
	proxy    *crashProxy
}

// RunObserved 在压测独立项目中执行完整的 SIM-6 基线或故障场景。
// steady 为零时使用场景文件的稳态时长，只有基线可以另行指定。
// 回调在建连前拿到稳态起止时刻，收到取消时须退出。返回错误将取消本次运行并回滚注入。
func RunObserved(ctx context.Context, name string, steady time.Duration,
	onSteady func(context.Context, time.Time, time.Time) error,
) error {
	if name != baseline && name != singleBaseline && name != smallBaseline && name != killConnector && name != outage {
		return errors.New("联合验收只支持基线、TDengine 停机与 connector 重连场景")
	}
	return execute(ctx, name, "", steady, onSteady)
}

func execute(ctx context.Context, name, fault string, steady time.Duration, observe observer) (err error) {
	l, err := localLayout(name, fault)
	if err != nil {
		return err
	}
	if l.Name == "p2-command" {
		return errors.New("p2-command 仅供指令专项调用 Prepare")
	}
	if err := l.setSteady(steady); err != nil {
		return err
	}
	j, err := prepareJob(ctx, l)
	if err != nil {
		return err
	}
	defer j.close()
	defer func() { err = j.r.finish(filepath.Join(l.runDir, "pipeline.json"), err) }()
	e := &experiment{job: j, observe: observe, degraded: "scheduler=0,quota=0,product_config=0,session_read=0"}
	if l.Name == scriptAlloc {
		e.proxy, err = j.openProxy(ctx)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, e.proxy.close(ctx)) }()
	}
	if err := j.live(ctx, e.inspect); err != nil {
		return err
	}
	return e.check(ctx)
}

func (e *experiment) inspect(ctx context.Context, t timeline) error {
	e.t = t
	group, ctx := errgroup.WithContext(ctx)
	if e.observe != nil {
		group.Go(func() error {
			p, err := t.phase("steady")
			if err != nil {
				return err
			}
			return e.observe(ctx, time.UnixMilli(p.Start), time.UnixMilli(p.End))
		})
	}
	if trackQueues(e.l.Name) {
		group.Go(func() error {
			from := time.UnixMilli(t.Phases[0].Start)
			until, err := t.at("drain")
			if err != nil {
				return err
			}
			e.rows, err = e.bus.track(ctx, e.clk, e.l.Name, from, until)
			return errors.Join(err, writeJSON(filepath.Join(e.l.runDir, "queues.json"), e.rows))
		})
	}
	if e.l.Name == scriptAlloc || e.l.Name == scriptDown {
		group.Go(func() error {
			drain, err := t.phase("drain")
			if err != nil {
				return err
			}
			end := time.UnixMilli(drain.End).Add(-time.Second)
			return e.bus.retryWindow(ctx, e.clk, e.users["a"].Pool, end, e.r)
		})
	}
	group.Go(func() error { return e.inject(ctx) })
	return group.Wait()
}

func (e *experiment) check(ctx context.Context) error {
	if err := e.sim.invoke(ctx, "report", "--run", e.l.runDir); err != nil {
		return err
	}
	var rpt report
	if err := readJSON(filepath.Join(e.l.runDir, "report.json"), &rpt); err != nil {
		return err
	}
	var errs []error
	errs = append(errs, e.scriptEvidence(ctx), e.evaluate(ctx, e.t, e.rows, rpt))
	if err := e.verifyResults(ctx); err != nil {
		errs = append(errs, err)
	} else if e.l.Name == density {
		errs = append(errs, e.densityThroughput(rpt))
	}
	if e.l.Name == redelivery {
		e.r.observe("replayed", float64(rpt.Replayed))
		errs = append(errs, e.repeats())
	}
	if e.l.Name == scriptDown || e.l.Name == scriptAlloc {
		errs = append(errs, e.bus.checkRetry(ctx, e.users["a"].Pool))
	}
	if e.l.Name != smoke {
		errs = append(errs, e.bus.checkDLQ(ctx, dlqFilter(e.l.Name, e.l.fault)))
		if !e.bus.conn.IsConnected() {
			errs = append(errs, invalid("压测期间 NATS 观测连接中断"))
		}
	}
	return errors.Join(errs...)
}

func (e *experiment) wait(ctx context.Context, at string) error {
	t, err := e.t.at(at)
	if err != nil {
		return err
	}
	if e.clk.Since(t) > time.Second {
		return invalid("错过 %s 的故障注入时间", at)
	}
	return waitUntil(ctx, e.clk, t)
}

func (e *experiment) inject(ctx context.Context) error {
	switch e.l.Name {
	case smoke:
		at, err := e.t.at("steady+15s")
		if err != nil {
			return err
		}
		_, err = e.sim.presence(ctx, at)
		return err
	case reconnect:
		return e.reconnect(ctx)
	case killConnector:
		return e.kill(ctx)
	case debounce:
		return e.debounce(ctx)
	case redelivery:
		return e.redeliver(ctx)
	case outage, columnSets:
		return e.tdOutage(ctx)
	case scriptLoop:
		return e.loop(ctx)
	case scriptAlloc:
		return e.crash(ctx)
	case scriptDown:
		return e.stopPool(ctx)
	case scriptMedium:
		return e.reduce(ctx)
	case scriptTenant:
		return e.rolling(ctx)
	}
	return nil
}

func run(ctx context.Context) error {
	switch os.Getenv("IOT_LOAD_ACTION") {
	case "run":
		return execute(ctx, os.Getenv("SCENARIO"), os.Getenv("FAULT"), 0, nil)
	case "revoke":
		l, err := localLayout(smoke, "")
		if err != nil {
			return err
		}
		g, err := openGateway(ctx, l.root)
		if err != nil {
			return err
		}
		defer g.client.CloseIdleConnections()
		return l.revokeSmoke(ctx, g)
	default:
		return errors.New("压测动作未登记，请通过 make load 或 make load-clean 调用")
	}
}
