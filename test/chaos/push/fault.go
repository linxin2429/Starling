// Package push 执行实时订阅的滚动升级、进程中断和单连接黑洞故障。
// 调用方提供独立压测项目内的副本操作与观测函数。
package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Action 操作编号为 0～2 的一个临时副本。启动操作等到副本就绪才返回。
type Action func(context.Context, string, int) error

// Rolling 从副本 0、1 起步。先启新实例，后退出旧实例，同一时间最多增加一个副本。
func Rolling(ctx context.Context, action Action) error {
	for i, slot := range []int{2, 0} {
		if err := action(ctx, "start", slot); err != nil {
			return err
		}
		if err := action(ctx, "stop", i); err != nil {
			return err
		}
	}
	return nil
}

// Interrupt 通过 SIGKILL 或 SIGSTOP 验证推送分支中断不阻塞上行。
// 主流程取消或观测失败时仍执行恢复，清理失败必须报告。
func Interrupt(ctx context.Context, action Action, mode string, slot int,
	during func(context.Context) error,
) (err error) {
	var recoverAction string
	switch mode {
	case "kill":
		recoverAction = "start"
	case "pause":
		recoverAction = "resume"
	default:
		return errors.New("不支持的进程故障")
	}
	if err := action(ctx, mode, slot); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 90*time.Second)
		defer cancel()
		err = errors.Join(err, action(cleanup, recoverAction, slot))
	}()
	return during(ctx)
}

// Disable 在停用目标测试租户后检查所有连接的关闭情况。离开故障窗口时恢复该租户。
func Disable(ctx context.Context, toggle func(context.Context, bool) error,
	during func(context.Context) error,
) (err error) {
	if err := toggle(ctx, true); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		err = errors.Join(err, toggle(cleanup, false))
	}()
	return during(ctx)
}

// Proxy 是独立本机 Toxiproxy 实例的管理客户端。固定只操作本次创建的单条回环映射。
type Proxy struct {
	Client *http.Client
	Ports  Ports
}

func (p Proxy) post(ctx context.Context, path, body string) error {
	endpoint := "http://" + loopback(p.Ports.Control) + "/proxies" + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewBufferString(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := p.Client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("故障代理返回 HTTP %d", res.StatusCode)
	}
	_, err = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	return err
}

// Route 把测试探针首个连接指向 push 副本 0。
func (p Proxy) Route(ctx context.Context) error {
	const route = `{"name":"push","listen":"%s","upstream":"%s"}`
	return p.post(ctx, "", fmt.Sprintf(route, p.Ports.ProxyAddr(), p.Ports.HTTPAddr(0)))
}

// Blackhole 双向无期限丢弃 TCP 数据，保留连接，直至独立代理随测试退出。
func (p Proxy) Blackhole(ctx context.Context) error {
	for _, direction := range []string{"upstream", "downstream"} {
		const toxic = `{"name":"stop_%s","type":"timeout","stream":"%s","attributes":{"timeout":0}}`
		body := fmt.Sprintf(toxic, direction, direction)
		if err := p.post(ctx, "/push/toxics", body); err != nil {
			return err
		}
	}
	return nil
}
