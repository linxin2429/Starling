package connector

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

// Devices 读取 simulator 已预置的设备。按租户轮流取用，避免大批重连只命中一个租户的限流桶。
func Devices(f pipeline.Fixture) ([]Device, error) {
	file, err := os.Open(filepath.Clean(f.CredentialsPath))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	byID := make(map[string]pipeline.Product)
	for _, p := range f.Products {
		byID[p.ID] = p
	}
	tenant := make(map[string][]Device)
	raw := make(map[string][]Device)
	seen := map[string]bool{}
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var c struct {
			Product string `json:"product_id"`
			Name    string `json:"device_name"`
			Secret  string `json:"device_secret"`
		}
		if json.Unmarshal(scanner.Bytes(), &c) != nil {
			return nil, errors.New("压测设备凭据行格式错误")
		}
		p, ok := byID[c.Product]
		d := Device{ProductKey: p.ProductKey, Name: c.Name, secret: c.Secret}
		if !ok || p.Tenant == "" || d.ProductKey == "" || d.Name == "" || d.secret == "" || seen[d.ID()] {
			return nil, errors.New("无效或重复的压测设备")
		}
		seen[d.ID()] = true
		if strings.HasPrefix(p.Alias, "raw") {
			raw[p.Tenant] = append(raw[p.Tenant], d)
		} else {
			tenant[p.Tenant] = append(tenant[p.Tenant], d)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	// 需要上行属性的专项只取前面的 JSON 产品，透传产品仅参与全量会话实验。
	for key, ds := range raw {
		tenant[key] = append(tenant[key], ds...)
	}
	return interleave(tenant, len(seen))
}

func interleave(tenant map[string][]Device, count int) ([]Device, error) {
	if len(tenant) != 2 {
		return nil, errors.New("接入专项需要两个租户")
	}
	keys := slices.Sorted(maps.Keys(tenant))
	groups := [][]Device{tenant[keys[0]], tenant[keys[1]]}
	if len(groups[0]) != len(groups[1]) {
		return nil, errors.New("两个租户设备数须相同")
	}
	out := make([]Device, 0, count)
	for i := range groups[0] {
		out = append(out, groups[0][i], groups[1][i])
	}
	return out, nil
}

// Port 读取本机 Compose 端口，拒绝可重定向到其他主机的环境值。
func Port(key string, fallback int) (string, error) {
	value := os.Getenv(key)
	if value == "" {
		value = strconv.Itoa(fallback)
	}
	n, err := strconv.ParseUint(value, 10, 16)
	if err != nil || n == 0 {
		return "", fmt.Errorf("%s 端口无效", key)
	}
	return strconv.FormatUint(n, 10), nil
}

// Node 是压测环境中的一个 MQTT 节点。
type Node struct {
	Service, Address string
	admin            string
	client           *http.Client
}

// Nodes 读取四个宿主网络接入节点，MQTT 固定回环地址，管理面仅允许本机 Docker 网关。
func Nodes() ([]Node, error) {
	out := make([]Node, 4)
	for i := range out {
		key := fmt.Sprintf("IOT_LOAD_CONNECTOR%d_", i+1)
		mqtt, err := Port(key+"MQTT_PORT", 1883+i*10000)
		if err != nil {
			return nil, err
		}
		admin, err := Port(key+"ADMIN_PORT", 19121+i)
		if err != nil {
			return nil, err
		}
		out[i], err = NewNode(fmt.Sprintf("connector-load-%d", i+1), "127.0.0.1:"+mqtt,
			net.JoinHostPort(os.Getenv("IOT_LOAD_GATEWAY"), admin))
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// NewNode 构造专用压测节点，供临时网络分区实验使用。
func NewNode(service, address, admin string) (Node, error) {
	addr, err := netip.ParseAddrPort(address)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		return Node{}, errors.New("接入节点必须使用回环地址")
	}
	client, err := localClient(admin)
	if err != nil {
		return Node{}, err
	}
	return Node{Service: service, Address: address, admin: admin, client: client}, nil
}

func localClient(address string) (*http.Client, error) {
	target, err := netip.ParseAddrPort(address)
	if err != nil || target.Port() == 0 || (!target.Addr().IsPrivate() && !target.Addr().IsLoopback()) {
		return nil, errors.New("非本机测试地址")
	}
	cfg := egress.DefaultConfig()
	cfg.Policy = egress.PolicyConfig{AllowCIDRs: []string{target.Addr().String()}}
	cfg.MaxRedirects = 0
	cfg.Timeout = 3 * time.Second
	client, err := egress.NewClient(cfg)
	if err != nil {
		return nil, err
	}
	return client.HTTPClient(), nil
}

// Metrics 只保留接入验收所用的低基数指标。读取累计时间按每个成功对账轮次统计。
type Metrics struct {
	Limit, RSS, Connections, Inflight, Pending, Reaped, Restored, LeaseAge, ReconcileAge float64
	Committed, Rejected, ResolveCalls                                                    float64
	IsLeader                                                                             bool
	Rounds, Within10s, Incomplete                                                        uint64
	ReadSeconds                                                                          float64
}

// Metrics 从指定接入节点读取当前绝对值。调用方按故障前后差值判定。
func (n Node) Metrics(ctx context.Context) (Metrics, error) {
	m, err := scrape(ctx, n.client, n.admin)
	if err == nil && m.Limit <= 0 {
		return Metrics{}, errors.New("节点缺少接入上限指标")
	}
	return m, err
}

func scrape(ctx context.Context, client *http.Client, addr string) (Metrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", http.NoBody)
	if err != nil {
		return Metrics{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return Metrics{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Metrics{}, fmt.Errorf("metrics HTTP %d", resp.StatusCode)
	}
	return decodeMetrics(resp.Body)
}

func label(m *dto.Metric, key string) string {
	for _, l := range m.GetLabel() {
		if l.GetName() == key {
			return l.GetValue()
		}
	}
	return ""
}

func decodeMetrics(r io.Reader) (Metrics, error) {
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(r)
	if err != nil {
		return Metrics{}, err
	}
	value := func(name string) float64 {
		var sum float64
		for _, m := range families[name].GetMetric() {
			sum += m.GetGauge().GetValue() + m.GetCounter().GetValue()
		}
		return sum
	}
	const prefix = "iot_connector_"
	out := Metrics{
		Limit: value(prefix + "connection_limit"), RSS: value("process_resident_memory_bytes"),
		Connections: value(prefix + "connections"),
		Inflight:    value(prefix + "uplink_inflight"), Pending: value(prefix + "conn_events_pending"),
		Reaped: value(prefix + "reaped_sessions_total"), LeaseAge: value(prefix + "lease_age_seconds"),
		ReconcileAge: value(prefix + "reconcile_age_seconds"),
		ResolveCalls: value("iot_device_auth_context_lookups_total"),
	}
	for _, m := range families["iot_leader_is_leader"].GetMetric() {
		if label(m, "election") == "reaper.connector" {
			out.IsLeader = m.GetGauge().GetValue() == 1
		}
	}
	for _, m := range families[prefix+"reconcile_sessions_total"].GetMetric() {
		if label(m, "result") == "restored" {
			out.Restored += m.GetCounter().GetValue()
		}
	}
	for _, m := range families[prefix+"uplink_results_total"].GetMetric() {
		if label(m, "result") == "committed" {
			out.Committed += m.GetCounter().GetValue()
		} else {
			out.Rejected += m.GetCounter().GetValue()
		}
	}
	out.reconciliation(families[prefix+"reconcile_duration_seconds"])
	return out, nil
}

func (out *Metrics) reconciliation(family *dto.MetricFamily) {
	for _, m := range family.GetMetric() {
		h := m.GetHistogram()
		if label(m, "result") != "ok" {
			out.Incomplete += h.GetSampleCount()
			continue
		}
		out.Rounds += h.GetSampleCount()
		out.ReadSeconds += h.GetSampleSum()
		for _, b := range h.GetBucket() {
			if b.GetUpperBound() == 10 {
				out.Within10s += b.GetCumulativeCount()
			}
		}
	}
}
