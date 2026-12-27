package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

type invokeDocker func(context.Context, ...string) ([]byte, error)

func docker(ctx context.Context, args ...string) ([]byte, error) {
	// 不通过 shell 拼接服务名或运行外部配置中的命令，不输出可能含有容器环境的标准错误。
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204 参数均来自命令白名单与校验后的容器 ID。
	cmd.WaitDelay = 5 * time.Second
	return cmd.Output()
}

type containers struct {
	l   *layout
	clk clock.Clock
	run invokeDocker
}

type replica struct {
	id      string
	service string
}

func (c containers) enabled() bool {
	return c.l.Name != smoke && validProject(c.l.project)
}

func mutableService(s string) bool {
	switch s {
	case "device", "device-2", "nats", "nats-2", "nats-3", "processor", "scheduler",
		"script-p0", "script-p1", "tdengine", "tdengine-reader-adapter", "valkey":
		return true
	}
	number, ok := strings.CutPrefix(s, "connector-load-")
	return ok && slices.Contains([]string{"1", "2", "3", "4"}, number)
}

// replicas 只查本项目正在运行的容器。之后所有变更只用其不可变完整 ID，不受同名服务或替换容器影响。
func (c containers) replicas(ctx context.Context, svc string, want int) ([]replica, error) {
	if !c.enabled() || !mutableService(svc) || want < 1 {
		return nil, errors.New("拒绝操作非压测容器")
	}
	raw, err := c.run(ctx, "ps", "--quiet", "--no-trunc",
		"--filter", "label=com.docker.compose.project="+c.l.project,
		"--filter", "label=com.docker.compose.service="+svc)
	if err != nil {
		return nil, fmt.Errorf("查询 %s 的副本: %w", svc, err)
	}
	ids := strings.Fields(string(raw))
	if len(ids) != want {
		return nil, invalid("%s 应有 %d 个运行中的副本，实际为 %d", svc, want, len(ids))
	}
	slices.Sort(ids)
	valid := regexp.MustCompile(`^[0-9a-f]{64}$`)
	var out []replica
	for _, id := range ids {
		if !valid.MatchString(id) {
			return nil, errors.New("容器 ID 格式无效")
		}
		out = append(out, replica{id, svc})
	}
	return out, nil
}

type containerState struct {
	Running   bool      `json:"Running"`
	Paused    bool      `json:"Paused"`
	StartedAt time.Time `json:"StartedAt"`
	Health    *struct {
		Status string `json:"Status"`
	} `json:"Health"`
}

func (c containers) state(ctx context.Context, v replica) (containerState, error) {
	var state containerState
	body, err := c.run(ctx, "inspect", "-f", "{{json .State}}", v.id)
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(body, &state)
	return state, err
}

func (c containers) waitReady(ctx context.Context, v replica) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for {
		s, err := c.state(ctx, v)
		if err != nil {
			return err
		}
		if s.Running && !s.Paused && (s.Health == nil || s.Health.Status == "healthy") {
			return nil
		}
		if err := waitUntil(ctx, c.clk, c.clk.Now().Add(time.Second)); err != nil {
			return fmt.Errorf("等待 %s 恢复: %w", v.service, err)
		}
	}
}

func (c containers) network(ctx context.Context, v replica) (string, string, error) {
	body, err := c.run(ctx, "inspect", "-f", "{{json .NetworkSettings.Networks}}", v.id)
	if err != nil {
		return "", "", err
	}
	var nets map[string]struct{ IPAddress, Gateway string }
	if err := json.Unmarshal(body, &nets); err != nil {
		return "", "", err
	}
	entry := nets[c.l.project+"_default"]
	if !net.ParseIP(entry.IPAddress).IsPrivate() || !net.ParseIP(entry.Gateway).IsPrivate() {
		return "", "", errors.New("压测容器缺少本项目的私网地址")
	}
	return entry.IPAddress, entry.Gateway, nil
}

func (c containers) control(ctx context.Context, action string, vs ...replica) error {
	if !c.enabled() || len(vs) == 0 {
		return errors.New("禁止操作日常环境")
	}
	var args []string
	switch action {
	case "kill":
		args = []string{"kill", "--signal=KILL"}
	case "stop":
		args = []string{"stop", "--time=10"}
	case "restart":
		args = []string{"restart", "--time=10"}
	case "pause", "unpause", "start":
		args = []string{action}
	default:
		return errors.New("未登记的容器动作")
	}
	for _, v := range vs {
		if !mutableService(v.service) {
			return errors.New("非注入目标")
		}
		args = append(args, v.id)
	}
	_, err := c.run(ctx, args...)
	if err != nil {
		return fmt.Errorf("容器 %s 执行 %s: %w", vs[0].service, action, err)
	}
	return nil
}

func (c containers) restore(ctx context.Context, vs []replica) error {
	// 先启动所有已停止的副本，再等待健康状态，避免缺少多数派时相互等待。
	return c.restoreConnectorGroup(ctx, vs)
}

func cleanup(parent context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 4*time.Minute)
	defer cancel()
	return fn(ctx)
}

func (c containers) hold(ctx context.Context, vs []replica, action string, d time.Duration) error {
	return c.during(ctx, vs, action, func() error {
		return waitUntil(ctx, c.clk, c.clk.Now().Add(d))
	})
}

// during 从 Docker 确认操作完成后开始计量。部分副本已停止、上下文已取消时同样回滚。
func (c containers) during(ctx context.Context, vs []replica, action string, measure func() error) (err error) {
	defer func() {
		err = errors.Join(err, cleanup(ctx, func(ctx context.Context) error { return c.restore(ctx, vs) }))
	}()
	if err := c.control(ctx, action, vs...); err != nil {
		return err
	}
	return measure()
}

func (c containers) taos(ctx context.Context, v replica, stop bool) error {
	if !c.enabled() || v.service != "tdengine" {
		return errors.New("拒绝向非压测 taosAdapter 发送信号")
	}
	// 该镜像将 taosd 与读写适配器合并运行。只冻结容器内 taosadapter，保留 taosd 及数据卷。
	cmd := `found=0; for file in /proc/[0-9]*/comm; do
		if [ "$(cat "$file" 2>/dev/null)" = taosadapter ]; then
			pid=${file#/proc/}; pid=${pid%/comm}
			kill -CONT "$pid" || exit 1
			found=1
		fi
	done
	[ "$found" = 1 ]`
	if stop {
		cmd = strings.Replace(cmd, "-CONT", "-STOP", 1)
	}
	_, err := c.run(ctx, "exec", v.id, "sh", "-c", cmd)
	return err
}

// outage 在两个适配器都不可用后开始计时。恢复之前由调用方完成暂停期间的最后一次快照。
func (c containers) outage(ctx context.Context, r *record, observe func(context.Context, time.Time) error) (err error) {
	writers, err := c.replicas(ctx, "tdengine", 1)
	if err != nil {
		return err
	}
	readers, err := c.replicas(ctx, "tdengine-reader-adapter", 1)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, cleanup(ctx, func(ctx context.Context) error {
			r.event("adapter_resume", c.clk.Now())
			return errors.Join(c.taos(ctx, writers[0], false), c.restore(ctx, readers), c.waitReady(ctx, writers[0]))
		}))
	}()
	// 独立读适配器的容器停止可能需数秒。先停读，冻结写端后立刻开始取证。
	if err := c.control(ctx, "stop", readers...); err != nil {
		return err
	}
	r.event("adapter_freeze", c.clk.Now())
	if err := c.taos(ctx, writers[0], true); err != nil {
		return err
	}
	stopped := c.clk.Now()
	r.event("adapter_stop", stopped)
	until := stopped.Add(30 * time.Minute)
	if err := observe(ctx, until); err != nil {
		return err
	}
	return waitUntil(ctx, c.clk, until)
}

// processor 仅在脚本分配异常场景临时覆盖一个池地址，保留项目名、其余服务、ACL 和原有副本数。
func (c containers) processor(ctx context.Context, override string) error {
	if !c.enabled() || c.l.Name != scriptAlloc {
		return errors.New("非代理场景禁止重建 processor")
	}
	dir := filepath.Join(c.l.root, "deploy", "compose")
	args := []string{
		"compose", "-p", c.l.project, "--project-directory", dir,
		"-f", filepath.Join(dir, "docker-compose.yaml"), "-f", filepath.Join(dir, "docker-compose.load.yaml"),
	}
	if override != "" {
		args = append(args, "-f", override)
	}
	args = append(args, "--profile", "infra", "--profile", "demo", "--profile", "observability",
		"up", "-d", "--wait", "--wait-timeout", "120", "--no-deps", "--force-recreate", "processor")
	_, err := c.run(ctx, args...)
	return err
}

func (l *layout) limits(now time.Time) error {
	if l.devices() < 100000 {
		return nil
	}
	data, err := os.ReadFile("/proc/sys/net/netfilter/nf_conntrack_max")
	if err != nil {
		return err
	}
	return l.connectionBudget(now, string(data))
}

func (l *layout) connectionBudget(now time.Time, capacity string) error {
	n, err := strconv.Atoi(strings.TrimSpace(capacity))
	if err != nil || n < 262144 {
		return invalid("nf_conntrack_max 应至少为 262144")
	}
	path := filepath.Join(l.work, "last-large-run")
	stat, err := os.Stat(path) //nolint:gosec // G703 只读取本机的 last-large-run 标记。
	if err == nil && now.Sub(stat.ModTime()) < 2*time.Minute {
		return invalid("两次十万连接场景应间隔至少 2 分钟")
	}
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
