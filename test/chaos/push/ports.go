package push

import (
	"errors"
	"fmt"
	"os"
	"strconv"
)

// Ports 约定三组连续的客户端端口、三组连续的管理端口以及一对故障代理端口。
type Ports struct {
	HTTP, Admin, Control, Proxy int
}

// LoadPorts 从独立压测环境读取端口。所有地址固定在本机，禁止传入 URL 和重叠端口。
func LoadPorts() (Ports, error) {
	httpPort, e1 := port("IOT_LOAD_PUSH_HTTP_PORT", 18083)
	admin, e2 := port("IOT_LOAD_PUSH_ADMIN_PORT", 19096)
	control, e3 := port("IOT_LOAD_TOXIPROXY_PORT", 18474)
	proxy, e4 := port("IOT_LOAD_TOXIPROXY_PROXY_PORT", control+1)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		return Ports{}, err
	}
	used := map[int]bool{}
	for _, n := range []int{httpPort, httpPort + 1, httpPort + 2, admin, admin + 1, admin + 2, control, proxy} {
		if n <= 0 || n > 65535 || used[n] {
			return Ports{}, fmt.Errorf("推送专项端口重复或越界 %d", n)
		}
		used[n] = true
	}
	return Ports{HTTP: httpPort, Admin: admin, Control: control, Proxy: proxy}, nil
}

func port(name string, fallback int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || n == 0 || raw != strconv.FormatUint(n, 10) {
		return 0, fmt.Errorf("%s 必须是 1 到 65535 的十进制端口", name)
	}
	return int(n), nil
}

// HTTPAddr 仅返回对应副本的回环地址。
func (p Ports) HTTPAddr(slot int) string {
	return loopback(p.HTTP + slot)
}

// ProxyAddr 返回黑洞探针专属的回环地址。
func (p Ports) ProxyAddr() string {
	return loopback(p.Proxy)
}

func loopback(n int) string { return "127.0.0.1:" + strconv.Itoa(n) }
