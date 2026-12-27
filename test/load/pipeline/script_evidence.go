package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"
)

// 15 秒抓取可能恰好越过一次短暂停顿。再用处理进程的熔断转换日志检查同一窗口。
func (e *experiment) scriptEvidence(ctx context.Context) error {
	switch e.l.Name {
	case scriptSlow:
		vs, err := e.containers.replicas(ctx, "processor", 2)
		if err != nil {
			return err
		}
		return errors.Join(e.gateEvents(ctx, vs, "slow"), e.gateEvents(ctx, vs, "large"))
	case scriptAlloc:
		if err := e.versions(ctx); err != nil {
			return err
		}
		return errors.Join(e.gateEvents(ctx, e.proxy.callers, "fault"), e.gateEvents(ctx, e.proxy.callers, "crash"))
	}
	return nil
}

func (e *experiment) versions(ctx context.Context) error {
	for _, alias := range []string{"a", "e"} {
		before, err := e.cat.find(alias, "")
		if err != nil {
			return err
		}
		active, err := e.current(ctx, before)
		if err != nil {
			return err
		}
		if active.Version != before.Version {
			return invalid("崩溃注入过程中 %s 活动脚本版本发生变化", alias)
		}
	}
	return nil
}

func (e *experiment) gateEvents(ctx context.Context, vs []replica, name string) error {
	p, err := e.t.phase(name)
	if err != nil {
		return err
	}
	for _, v := range vs {
		data, err := e.containers.run(ctx, "logs", "--since", time.UnixMilli(p.Start).UTC().Format(time.RFC3339Nano),
			"--until", time.UnixMilli(p.End).UTC().Format(time.RFC3339Nano), v.id)
		if err != nil {
			return err
		}
		if err := checkGates(data, p, e.users["a"].Pool); err != nil {
			return err
		}
	}
	return nil
}

func checkGates(data []byte, p period, pool string) error {
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		if !bytes.Contains(line, []byte("熔断")) {
			continue
		}
		var event struct {
			Time       time.Time `json:"time"`
			Msg        string    `json:"msg"`
			Pool       string    `json:"pool"`
			Dependency string    `json:"dependency"`
		}
		if json.Unmarshal(line, &event) != nil || event.Time.UnixMilli() < p.Start || event.Time.UnixMilli() >= p.End {
			continue
		}
		if event.Msg == "处理依赖熔断打开" && p.Name == "large" &&
			slices.Contains([]string{"events", "product", "script_retry"}, event.Dependency) {
			return failed("64 KiB 阶段 %s 熔断使 processor-uplink 暂停", event.Dependency)
		}
		if event.Pool != pool {
			continue
		}
		switch event.Msg {
		case "脚本池熔断打开":
			if p.Name != "crash" {
				return failed("%s 期间目标脚本池熔断", p.Name)
			}
		case "脚本版本熔断手动重置", "脚本版本熔断手动打开":
			return invalid("%s 期间目标池出现人工干预", p.Name)
		case "脚本版本熔断打开":
			if slices.Contains([]string{"slow", "large"}, p.Name) {
				return invalid("%s 期间慢脚本触发调用方熔断", p.Name)
			}
		}
	}
	return nil
}
