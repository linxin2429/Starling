package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// Product 是 simulator 建立的产品标识，供专项压测定位设备，不包含设备口令。
type Product struct {
	ProductKey string `json:"product_key"`
	Tenant     string `json:"tenant"`
	Alias      string `json:"product"`
	TenantID   string `json:"tenant_id"`
	ID         string `json:"product_id"`
	Version    int64  `json:"script_version"`
}

type catalog struct {
	Complete bool      `json:"complete"`
	Products []Product `json:"products"`
}

func (c catalog) find(tenant, alias string) (Product, error) {
	for _, p := range c.Products {
		if p.Tenant == tenant && (alias == "" || p.Alias == alias) {
			if _, err := idgen.Parse(p.ID); err != nil {
				return Product{}, err
			}
			return p, nil
		}
	}
	return Product{}, fmt.Errorf("产品清单缺少 %s/%s", tenant, alias)
}

type simulator struct {
	l     *layout
	env   []string
	log   io.Writer
	allow []string // 注入必然使其不满足的检查项
}

func (s simulator) command(ctx context.Context, args ...string) *exec.Cmd {
	// 只传模拟器需要的只读口令文件和本租户密钥。子进程不继承管理员、NATS 或容器控制凭据。
	bin := filepath.Join(s.l.root, "bin", "simulator")
	//nolint:gosec // G204 固定仓库 bin/simulator，参数为已校验的场景、数值及本次运行的产物路径。
	cmd := exec.CommandContext(ctx, bin, append([]string{"--config", s.l.configPath()}, args...)...)
	cmd.Dir = s.l.root
	cmd.Env = append([]string{"TMPDIR=" + s.l.work, "GOMAXPROCS=4"}, s.env...)
	cmd.Stdout = s.log
	cmd.Stderr = s.log
	cmd.WaitDelay = 10 * time.Second
	return cmd
}

func (s simulator) invoke(ctx context.Context, args ...string) error {
	if err := s.command(ctx, args...).Run(); err != nil {
		if e, ok := errors.AsType[*exec.ExitError](err); ok {
			switch e.ExitCode() {
			case 3:
				return failed("simulator %s 核对不一致", args[0])
			case 4:
				return invalid("simulator %s 运行无效", args[0])
			}
		}
		return fmt.Errorf("simulator %s: %w", args[0], err)
	}
	return nil
}

func (s simulator) provision(ctx context.Context) (catalog, error) {
	var c catalog
	clk := clock.Real()
	meta := s.l.credentialsPath() + ".meta.json"
	_, statErr := os.Stat(meta)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return c, statErr
	}
	started := clk.Now()
	if err := s.invoke(ctx, "provision", "--scenario", s.l.scenarioPath(), "--tag", s.l.Name); err != nil {
		return c, err
	}
	timing := map[string]any{
		"started_ms": started.UnixMilli(), "elapsed_ms": clk.Since(started).Milliseconds(),
		"scenario": s.l.Name, "devices": s.l.devices(), "fresh": errors.Is(statErr, os.ErrNotExist),
	}
	if err := writeJSON(filepath.Join(s.l.runDir, "provision.json"), timing); err != nil {
		return c, err
	}
	if err := s.invoke(ctx, "validate", "--scenario", s.l.scenarioPath()); err != nil {
		return c, err
	}
	if err := readJSON(meta, &c); err != nil {
		return c, err
	}
	if !c.Complete || len(c.Products) == 0 {
		return c, errors.New("压测产品清单尚未完整建立")
	}
	return c, nil
}

func (s simulator) start(ctx context.Context, loops int) error {
	args := []string{"run", "--scenario", s.l.scenarioPath(), "--run-id", s.l.runID}
	if loops > 0 {
		args = append(args, "--script-loops-per-ms", strconv.Itoa(loops))
	}
	return s.accept(s.invoke(ctx, args...), filepath.Join(s.l.runDir, "shard-0"))
}

func (s simulator) report(ctx context.Context) error {
	return s.accept(s.invoke(ctx, "report", "--run", s.l.runDir), s.l.runDir)
}

// accept 处理运行无效的结论：dir 中的报告只有 allow 列出的检查项不满足时视为完成，否则保留原结论。
func (s simulator) accept(err error, dir string) error {
	if len(s.allow) == 0 || !errors.Is(err, errInvalid) {
		return err
	}
	var r struct {
		Checks map[string]bool `json:"checks"`
	}
	if e := readJSON(filepath.Join(dir, "report.json"), &r); e != nil {
		return errors.Join(err, e)
	}
	var unmet, allowed []string
	for name, ok := range r.Checks {
		switch {
		case ok:
		case slices.Contains(s.allow, name):
			allowed = append(allowed, name)
		default:
			unmet = append(unmet, name)
		}
	}
	if len(unmet) > 0 || len(allowed) == 0 {
		slices.Sort(unmet)
		return fmt.Errorf("%w，未满足 %v", err, unmet)
	}
	return nil
}

func (s simulator) schedule(ctx context.Context, clk clock.Clock) (timeline, error) {
	p := filepath.Join(s.l.runDir, "shard-0", "run.json")
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		var t timeline
		err := readJSON(p, &t)
		if err == nil {
			if t.ID != s.l.runID || t.Scenario != s.l.Name || len(t.Phases) == 0 {
				return timeline{}, errors.New("运行记录与场景或运行编号不符")
			}
			return t, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return timeline{}, err
		}
		select {
		case <-ctx.Done():
			return timeline{}, fmt.Errorf("等待运行记录: %w", ctx.Err())
		case <-clk.After(100 * time.Millisecond):
		}
	}
}

func (s simulator) presence(ctx context.Context, at time.Time) (int, error) {
	if err := s.invoke(ctx, "verify", "presence", "--run", s.l.runDir, "--at",
		at.UTC().Format(time.RFC3339Nano)); err != nil {
		return 0, err
	}
	var status struct {
		Connected *int `json:"connected"`
		Online    *int `json:"online"`
	}
	if err := readJSON(filepath.Join(s.l.runDir, "verify-presence.json"), &status); err != nil {
		return 0, err
	}
	if status.Connected == nil || status.Online == nil {
		return 0, invalid("在线核对未返回设备数")
	}
	if *status.Connected != *status.Online {
		return 0, failed("在线数与实际连接数不等")
	}
	return *status.Connected, nil
}

func verifyKinds(name string) []string {
	switch name {
	case smoke, baseline, singleBaseline, smallBaseline, density:
		return []string{"uplink", "downlink"}
	case redelivery:
		return []string{"uplink", "latest", "downlink"}
	case outage:
		return []string{"uplink", "offline", "downlink"}
	case killConnector, columnSets:
		return []string{"uplink"}
	case debounce:
		return []string{"offline"}
	}
	return nil
}

func (s simulator) verify(ctx context.Context, degraded string) error {
	var errs []error
	wait := "5m"
	if s.l.Name == outage || s.l.Name == columnSets {
		wait = "15m"
	}
	for _, kind := range verifyKinds(s.l.Name) {
		args := []string{"verify", kind, "--run", s.l.runDir, "--wait", wait}
		if kind == "offline" {
			fault := s.l.fault
			if fault == "" {
				fault = "none"
			}
			args = append(args, "--fault", fault, "--degraded", degraded)
		}
		if err := s.invoke(ctx, args...); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", kind, err))
		}
	}
	return errors.Join(errs...)
}
