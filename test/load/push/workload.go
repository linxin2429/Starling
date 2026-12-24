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

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	tenantUsers      = 250
	perLogin         = 20
	total            = 2 * tenantUsers * perLogin
	devicesPerTenant = 50000
	departmentPool   = 500
	first            = "load_a"
	second           = "load_b"
)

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
	want := devicesPerTenant
	if mode == "single" {
		want *= 2
	}
	for _, alias := range tenants(mode) {
		pool := pools[alias]
		if len(pool) != want {
			return nil, fmt.Errorf("租户 %s 需要 %d 台不同设备，实际 %d 台", alias, want, len(pool))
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
