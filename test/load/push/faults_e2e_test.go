//go:build e2e

package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"golang.org/x/sync/errgroup"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	chaos "github.com/linxin2429/Starling/test/chaos/push"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

func (l *experiment) action(ctx context.Context, op string, slot int) error {
	file := filepath.Join(l.root, "test", "load", "push", "instance.sh")
	cmd := exec.CommandContext(ctx, "bash", file, op, strconv.Itoa(slot))
	cmd.Dir = l.root
	cmd.WaitDelay = 5 * time.Second
	if slot < 0 || slot >= len(l.targets.active) {
		return errors.New("无效的推送副本槽位")
	}
	l.targets.active[slot].Store(false)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("push 副本 %d 执行 %s: %w\n%s", slot, op, err, bytes.TrimSpace(out))
	}
	l.targets.active[slot].Store(op == "start" || op == "resume")
	return nil
}

func (l *experiment) inject(ctx context.Context, start time.Time) error {
	if err := l.until(ctx, start.Add(2*time.Minute)); err != nil {
		return err
	}
	switch l.mode {
	case "rolling":
		return chaos.Rolling(ctx, l.action)
	case "interrupt":
		return l.interrupt(ctx)
	case "device":
		return pipeline.WithConnectorFault(ctx, l.scenario, "stop", []string{"device", "device-2"},
			func(ctx context.Context) error { return l.until(ctx, l.clk.Now().Add(10*time.Minute)) })
	case "nats":
		return pipeline.WithConnectorFault(ctx, l.scenario, "stop", []string{"nats", "nats-2", "nats-3"},
			func(ctx context.Context) error { return l.until(ctx, l.clk.Now().Add(10*time.Second)) })
	case "revoke":
		return l.revoke(ctx)
	case "blackhole":
		return l.blackhole(ctx)
	case "overload":
		var g errgroup.Group
		g.Go(func() error { return l.overload(ctx) })
		g.Go(func() error { return l.changePermission(ctx) })
		return g.Wait()
	default:
		return nil
	}
}

// interrupt 先杀死副本 0，恢复后再暂停副本 1。副本 0 恢复后没有客户端，全部连接都在副本 1 上，
// 因此暂停影响全部 1 万个连接。
func (l *experiment) interrupt(ctx context.Context) error {
	for slot, fault := range []struct {
		action string
		took   *int64
	}{{"kill", &l.result.KillDisconnectMS}, {"pause", &l.result.PauseDisconnectMS}} {
		if _, err := l.awaitConnections(ctx, 2, time.Minute); err != nil {
			return err
		}
		err := chaos.Interrupt(ctx, l.action, fault.action, slot, func(ctx context.Context) error {
			start := l.clk.Now()
			elapsed, err := l.awaitConnections(ctx, 1, 3*time.Minute)
			if err != nil {
				return err
			}
			*fault.took = elapsed.Milliseconds()
			return l.until(ctx, start.Add(elapsed+time.Minute))
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// awaitConnections 等待集群内 push 的连接数变为 want，返回所用时间。
func (l *experiment) awaitConnections(ctx context.Context, want int, limit time.Duration) (time.Duration, error) {
	endpoint, err := localURL("IOT_NATS_PORT", 4222)
	if err != nil {
		return 0, err
	}
	nc, err := nats.Connect("nats"+strings.TrimPrefix(endpoint, "http"), nats.Name("push-load-monitor"),
		nats.UserInfo("sys", os.Getenv("IOT_NATS_SYS_PASSWORD")), nats.Timeout(5*time.Second))
	if err != nil {
		return 0, err
	}
	defer nc.Close()
	start := l.clk.Now()
	for {
		n, err := pushConnections(ctx, nc)
		if err != nil {
			return 0, err
		}
		if elapsed := l.clk.Since(start); n == want || elapsed > limit {
			if n != want {
				return 0, fmt.Errorf("%v 后 NATS 上仍有 %d 个 push 连接，预期 %d 个", limit, n, want)
			}
			return elapsed, nil
		}
		if err := l.until(ctx, l.clk.Now().Add(250*time.Millisecond)); err != nil {
			return 0, err
		}
	}
}

// pushConnections 经系统账号汇总三个节点的连接，副本可能连到任一节点。
func pushConnections(ctx context.Context, nc *nats.Conn) (int, error) {
	sub, err := nc.SubscribeSync(nats.NewInbox())
	if err != nil {
		return 0, err
	}
	defer func() { _ = sub.Unsubscribe() }() // 连接随后关闭，退订失败不影响结果
	if err := nc.PublishRequest("$SYS.REQ.SERVER.PING.CONNZ", sub.Subject, []byte(`{"limit":4096}`)); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	n := 0
	for range 3 {
		msg, err := sub.NextMsgWithContext(ctx)
		if err != nil {
			return 0, fmt.Errorf("读取 NATS 节点连接: %w", err)
		}
		var body struct {
			Data struct {
				Connections []struct {
					Name string `json:"name"`
				} `json:"connections"`
			} `json:"data"`
		}
		if err := json.Unmarshal(msg.Data, &body); err != nil {
			return 0, err
		}
		for _, v := range body.Data.Connections {
			if v.Name == "push" {
				n++
			}
		}
	}
	return n, nil
}

func (l *experiment) blackhole(ctx context.Context) error {
	start := l.clk.Now()
	before := l.conns[0].snapshot()
	if err := l.proxy.Blackhole(ctx); err != nil {
		return err
	}
	if err := l.until(ctx, start.Add(120*time.Second)); err != nil {
		return err
	}
	after := l.conns[0].snapshot()
	if after.interruptions <= before.interruptions || after.reconnected.Before(start) ||
		after.reconnected.Sub(start) > 77*time.Second || after.restored.Before(after.reconnected) {
		return errors.New("客户端没有在 75 秒加一次退避内绕过黑洞恢复订阅与推送")
	}
	// 代理继续吃掉新旧连接间的全部字节。服务端必须独立发现已失去对端的旧连接。
	q := `sum(max_over_time(iot_push_closes_total{reason=~"heartbeat|slow_consumer"}[2m])) or vector(0)`
	count, err := l.prom(ctx, q, l.clk.Now())
	if err != nil {
		return err
	}
	if count < 1 {
		return errors.New("服务端在 120 秒内没有关闭黑洞连接")
	}
	return nil
}

func (l *experiment) revoke(ctx context.Context) error {
	admin, err := pipeline.AdminToken(ctx, l.scenario, second)
	if err != nil {
		return err
	}
	for _, alias := range []string{first, second} {
		for i, session := range l.logins[alias] {
			if alias == first || i < 10 {
				session.forbidden.Store(true)
			}
		}
	}
	start := l.clk.Now()
	toggle := func(ctx context.Context, disabled bool) error {
		return pipeline.DisableTenant(ctx, l.scenario, first, disabled)
	}
	return chaos.Disable(ctx, toggle, func(ctx context.Context) error {
		group, work := errgroup.WithContext(ctx)
		for _, u := range l.users[second].Users[:10] {
			group.Go(func() error { return l.gateway.kick(work, admin, u) })
		}
		if err := group.Wait(); err != nil {
			return err
		}
		if err := l.until(ctx, start.Add(5*time.Second)); err != nil {
			return err
		}
		for _, p := range l.pages {
			if !p.revoked() {
				continue
			}
			c := l.conns[p.index].snapshot()
			want := "SESSION_REVOKED"
			if p.tenant == first {
				want = "TENANT_DISABLED"
			}
			if c.terminal != want || c.ended.Before(start) {
				return fmt.Errorf("连接 %d 未收到预期关闭原因 %s", p.index, want)
			}
			l.result.Revoked++
			l.result.MaxRevokeMS = max(l.result.MaxRevokeMS, c.ended.Sub(start).Milliseconds())
		}
		return nil
	})
}

func (l *experiment) changePermission(ctx context.Context) (err error) {
	if err := l.until(ctx, l.clk.Now().Add(15*time.Second)); err != nil {
		return err
	}
	admin, err := pipeline.AdminToken(ctx, l.scenario, second)
	if err != nil {
		return err
	}
	role := new(iamv1.Role)
	name := l.users[second].Roles[0]
	if err := l.gateway.call(ctx, admin, http.MethodGet, name, nil, role); err != nil {
		return err
	}
	// 此场景只订阅属性，暂时收回状态日志读取权。权限版本变化覆盖整个租户。
	perms := slices.Clone(role.GetPermissions())
	i := slices.Index(perms, "data:statusLog:read")
	if i < 0 {
		return errors.New("压测角色缺少预期的状态日志读取权限")
	}
	perms = slices.Delete(perms, i, i+1)
	update := &iamv1.Role{Permissions: perms, Etag: role.GetEtag()}
	changed := new(iamv1.Role)
	start := l.clk.Now()
	path := name + "?updateMask=permissions"
	if err := l.gateway.call(ctx, admin, http.MethodPatch, path, update, changed); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		bearer, loginErr := pipeline.AdminToken(cleanup, l.scenario, second)
		if loginErr != nil {
			err = errors.Join(err, loginErr)
			return
		}
		restore := &iamv1.Role{Permissions: role.GetPermissions(), Etag: changed.GetEtag()}
		err = errors.Join(err, l.gateway.call(cleanup, bearer, http.MethodPatch, path, restore, nil))
	}()
	// 5000 个连接按每秒 200 条通知轮转，预留 10 秒调度和处理时间。
	if err := l.until(ctx, start.Add(35*time.Second)); err != nil {
		return err
	}
	for _, p := range l.pages {
		if p.tenant == second && l.conns[p.index].snapshot().permissionAt.Before(start) {
			return errors.New("过载期间另一租户未及时收到换令牌通知")
		}
	}
	return nil
}
