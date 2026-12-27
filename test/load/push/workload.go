// Package push 复用独立的 SIM-6 项目，构造实时订阅验收所需的用户、连接和采样。
package push

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	tenantUsers    = 250
	perLogin       = 20
	total          = 2 * tenantUsers * perLogin
	departmentPool = 500
	first          = "load_a"
	second         = "load_b"
)

// plan 是一种推送场景使用的模拟器负载与副本数。
type plan struct {
	scenario string
	steady   time.Duration // 为零时使用场景文件的稳态时长
	replicas int
	devices  int  // 每个租户的设备数
	verified bool // 同时执行 SIM-6 的完整核对
}

// 小基线的设备数与速率都是十分之一，每台设备的上报频率不变，因此 1 万个连接收到的帧数与满规模相同。
var plans = map[string]plan{
	"baseline":  {"p2-baseline", 0, 1, 50000, true},
	"single":    {"p2-baseline-single", 10 * time.Minute, 1, 100000, true},
	"control":   {"p2-baseline", 10 * time.Minute, 1, 50000, true},
	"slow":      {"p2-baseline", 10 * time.Minute, 1, 50000, true},
	"overload":  {"p2-baseline", 10 * time.Minute, 1, 50000, true},
	"adapter":   {"p2-tdengine-outage", 0, 1, 50000, true},
	"connector": {"p2-connector-kill", 0, 1, 50000, true},
	"interrupt": {"p2-baseline", 15 * time.Minute, 2, 50000, true},
	"rolling":   {"p2-baseline-10k", 10 * time.Minute, 2, 5000, true},
	"blackhole": {"p2-baseline-10k", 10 * time.Minute, 2, 5000, true},
	// 以下注入会主动使上行暂停或使已有账号失效，只核对推送。
	"device": {"p2-baseline-10k", 15 * time.Minute, 1, 5000, false},
	"nats":   {"p2-baseline-10k", 10 * time.Minute, 1, 5000, false},
	"revoke": {"p2-baseline", 10 * time.Minute, 2, 50000, false},
}

// disrupted 列出注入必然使其不满足的模拟器检查项，只用于不执行完整核对的场景。
var disrupted = map[string][]string{
	// 上行不可提交时，接入节点断开 MQTT 3.1.1 设备。恢复后客户端集中重读基线，与指令共用 device 的租户并发上限，
	// 少量指令受到限流。
	"nats": {"disconnects", "downlink"},
	// 停用租户后，该租户的设备全部断开且不能重连，也不再接收指令。
	"revoke": {"disconnects", "downlink", "load"},
}

// 只读取准备清单中的两个标识，设备口令和证书路径不会进入用户或结果文件。
func devices(r io.Reader, productOwners map[string]string) (map[string][]string, error) {
	s := bufio.NewScanner(r)
	pools := make(map[string][]string)
	seen := make(map[string]struct{})
	for s.Scan() {
		var v struct {
			Product string `json:"product_id"`
			Device  string `json:"device_id"`
		}
		if err := json.Unmarshal(s.Bytes(), &v); err != nil {
			return nil, errors.New("设备标识记录格式错误")
		}
		alias := productOwners[v.Product]
		if alias != first && alias != second {
			return nil, errors.New("设备所属产品未登记")
		}
		if _, err := idgen.Parse(v.Device); err != nil {
			return nil, errors.New("设备 ID 非法")
		}
		if _, exists := seen[v.Device]; exists {
			return nil, errors.New("设备清单重复")
		}
		seen[v.Device] = struct{}{}
		pools[alias] = append(pools[alias], "devices/"+v.Device)
	}
	return pools, s.Err()
}

type pace uint8

const (
	normal pace = iota
	limited
	stopped
)

type page struct {
	index  int
	user   int
	tenant string
	pace   pace
	sub    *pushv1.Subscription
}

func (p page) source() *net.TCPAddr {
	return &net.TCPAddr{IP: net.ParseIP("127.0.64." + strconv.Itoa(1+p.index%62))}
}

func (p page) revoked() bool { return p.tenant == first || p.user < 10 }

func tenants(mode string) []string {
	if mode == "single" {
		return []string{first}
	}
	return []string{first, second}
}

func pages(mode string, pools map[string][]string) ([]page, error) {
	result := make([]page, 0, total)
	p, ok := plans[mode]
	if !ok {
		return nil, fmt.Errorf("未知推送场景 %q", mode)
	}
	for _, alias := range tenants(mode) {
		pool := pools[alias]
		if len(pool) != p.devices {
			return nil, fmt.Errorf("租户 %s 需要 %d 台不同设备，实际 %d 台", alias, p.devices, len(pool))
		}
		for user := range tenantUsers {
			available := pool
			if user >= tenantUsers/2 {
				available = pool[:departmentPool]
			}
			for tab := range perLogin {
				index := len(result)
				p := page{index: index, user: user, tenant: alias}
				switch {
				case mode != "slow" || tab >= 2:
				case index%100 == 0:
					p.pace = limited
				default:
					p.pace = stopped
				}
				p.sub = subscription(mode, p, available)
				result = append(result, p)
			}
		}
	}
	return result, nil
}

func subscription(mode string, p page, pool []string) *pushv1.Subscription {
	n := 20
	if p.pace == limited || mode == "control" && p.index%100 == 0 {
		n = 500
	}
	ids := make([]string, n)
	for j := range ids {
		ids[j] = pool[(p.index*20+j)%len(pool)]
	}
	types := []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY}
	switch mode {
	case "adapter":
		types = append(types, pushv1.UpdateType_UPDATE_TYPE_STATUS, pushv1.UpdateType_UPDATE_TYPE_COMMAND)
	case "connector":
		types = append(types, pushv1.UpdateType_UPDATE_TYPE_STATUS)
	}
	return &pushv1.Subscription{SubscriptionId: "monitor", Types: types, Devices: ids}
}
