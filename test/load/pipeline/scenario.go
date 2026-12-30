// Package pipeline 编排 SIM-6 的本机压测。日常项目只执行 smoke，其余场景限定在独立的压测项目内。
package pipeline

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	smoke          = "smoke"
	columnSets     = "p2-data-column-sets"
	baseline       = "p2-baseline"
	smallBaseline  = "p2-baseline-10k"
	singleBaseline = "p2-baseline-single"
	density        = "p2-connector-density"
	reconnect      = "p2-reconnect-storm"
	killConnector  = "p2-connector-kill"
	debounce       = "p2-debounce-kill"
	redelivery     = "p2-redelivery"
	outage         = "p2-tdengine-outage"
	scriptLoop     = "p2-script-loop"
	scriptAlloc    = "p2-script-alloc"
	scriptDown     = "p2-script-pool-down"
	scriptSlow     = "p2-script-slow"
	scriptMedium   = "p2-script-medium"
	scriptTenant   = "p2-script-tenant"
)

func supported(name string) bool {
	switch name {
	case "p2-command", smoke, baseline, singleBaseline, smallBaseline, columnSets, density,
		reconnect, killConnector, debounce, redelivery, outage,
		scriptLoop, scriptAlloc, scriptDown, scriptSlow, scriptMedium, scriptTenant:
		return true
	}
	return false
}

type group struct {
	Name    string
	Tenant  string
	Profile string
	Count   int
}

type routing struct {
	Same      [][]string
	Different [][]string
}

// 只读编排需要的字段。完整设备协议、流量和动作校验始终交给 simulator validate。
type scenario struct {
	Name        string
	Tenants     []string
	Targets     []string
	ScriptPools routing `yaml:"script_pools"`
	Groups      []group
	Actions     []struct {
		At    string
		Type  string
		Fault string
		Cost  time.Duration `yaml:"decode_cost"`
	}
}

func (s scenario) needsCalibration() bool {
	for _, a := range s.Actions {
		if a.Fault == "busy" {
			return true
		}
	}
	return false
}

func (s scenario) devices() int {
	n := 0
	for _, g := range s.Groups {
		n += g.Count
	}
	return n
}

// matchesPool 在建立下一租户时即检查与已分配租户的约束，不猜测 IAM 即将分配的 UUID。
func (r routing) matchesPool(alias, name string, assigned map[string]string) bool {
	return compatible(r.Same, alias, name, assigned, true) && compatible(r.Different, alias, name, assigned, false)
}

func compatible(pairs [][]string, alias, name string, assigned map[string]string, same bool) bool {
	for _, pair := range pairs {
		if !slices.Contains(pair, alias) {
			continue
		}
		for _, member := range pair {
			if other, ok := assigned[member]; ok && member != alias && (other == name) != same {
				return false
			}
		}
	}
	return true
}

func (s scenario) validateTenants() error {
	if len(s.Tenants) == 0 || (s.Name == smoke && (!slices.Equal(s.Tenants, []string{"demo"}) ||
		len(s.ScriptPools.Same)+len(s.ScriptPools.Different) != 0)) {
		return errors.New("场景租户与运行环境不匹配")
	}
	valid := regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	for i, alias := range s.Tenants {
		if !valid.MatchString(alias) || slices.Contains(s.Tenants[:i], alias) {
			return errors.New("租户别名重复或格式非法")
		}
	}
	return nil
}

type layout struct {
	root    string
	project string
	gateway string
	work    string
	dir     string
	runID   string
	runDir  string
	fault   string
	steady  time.Duration
	scenario
}

func newLayout(root, project, gateway, name, fault string) (*layout, error) {
	if name == "" {
		name = smoke
	}
	if !supported(name) {
		return nil, fmt.Errorf("不支持的场景 %q", name)
	}
	if name == debounce {
		if fault == "" {
			fault = "processor"
		}
		if !slices.Contains([]string{"processor", "scheduler", "valkey"}, fault) {
			return nil, errors.New("FAULT 必须为 processor、scheduler 或 valkey")
		}
	} else if fault != "" {
		return nil, errors.New("只有 p2-debounce-kill 支持 FAULT")
	}
	if ip := net.ParseIP(gateway); !filepath.IsAbs(root) || ip.To4() == nil || (!ip.IsPrivate() && !ip.IsLoopback()) {
		return nil, errors.New("需要仓库绝对路径和明确的本机网关地址")
	}
	work := filepath.Join(root, "tmp", "load")
	dir := filepath.Join(work, "scenarios", name)
	runID := name + "-" + idgen.Compact(idgen.New())
	return &layout{
		root: root, project: project, gateway: gateway, work: work, dir: dir,
		runID: runID, runDir: filepath.Join(work, runID), fault: fault, scenario: scenario{Name: name},
	}, nil
}

// setSteady 改用较短的稳态。报告按完整分钟核对，因此只接受整分钟。
func (l *layout) setSteady(d time.Duration) error {
	if d == 0 {
		return nil
	}
	if (l.Name != baseline && l.Name != singleBaseline && l.Name != smallBaseline) ||
		d < 5*time.Minute || d > 30*time.Minute || d%time.Minute != 0 {
		return errors.New("只有基线可以指定稳态时长，范围为 5～30 个整分钟")
	}
	l.steady = d
	return nil
}

// port 把环境覆盖限制为有效的单个 TCP 端口。所有宿主机客户端固定使用回环地址。
func port(key string, fallback int) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return strconv.Itoa(fallback), nil
	}
	n, err := strconv.ParseUint(v, 10, 16)
	if err != nil || n == 0 {
		return "", fmt.Errorf("%s 不是有效端口", key)
	}
	return strconv.FormatUint(n, 10), nil
}

func (l *layout) target(i int) (string, error) {
	key := fmt.Sprintf("IOT_LOAD_CONNECTOR%d_MQTT_PORT", i+1)
	if l.Name == smoke {
		key = "IOT_CONNECTOR1_MQTT_PORT"
	}
	p, err := port(key, 1883+10000*i)
	if err != nil {
		return "", err
	}
	return "tcp://127.0.0.1:" + p, nil
}

// prepareScenario 确保每个运行目录持有其实际使用的场景副本。小规模验收只调整速率和数量。
func (l *layout) prepareScenario() error {
	source := l.Name
	if source == singleBaseline || source == smallBaseline || source == columnSets || source == density {
		source = baseline
	}
	path := filepath.Join("configs", "simulator", source+".yaml")
	if source == "p2-command" {
		path = filepath.Join("test", "load", "command", "p2-command.yaml")
	}
	root, err := os.OpenRoot(l.root)
	if err != nil {
		return err
	}
	defer root.Close()
	content, err := root.ReadFile(path)
	if err != nil {
		return err
	}
	var doc map[string]any
	if err := yaml.Unmarshal(content, &doc); err != nil {
		return err
	}
	if doc["name"] != source {
		return errors.New("场景名与文件名不一致")
	}
	return l.persistScenario(root, doc)
}

func (l *layout) persistScenario(root *os.Root, doc map[string]any) error {
	if l.Name == singleBaseline {
		doc["name"] = singleBaseline
		doc["tenants"] = []string{"load_a"}
	}
	if l.Name == smallBaseline {
		if err := scaleBaseline(doc); err != nil {
			return err
		}
	}
	if l.Name == columnSets {
		dataScenario(doc)
	}
	if l.steady > 0 {
		if err := shortenSteady(doc, l.steady); err != nil {
			return err
		}
	}
	if err := l.rewriteTargets(doc); err != nil {
		return err
	}
	if l.Name == density {
		// 四节点均分建连额度，给正常上线与波动保留余量。模拟器按建连速率推算预热起点。
		doc["name"] = density
		doc["connect"] = map[string]int{"rate": 375}
	}
	b, err := yaml.Marshal(doc)
	if err != nil {
		return err
	}
	if err := yaml.Unmarshal(b, &l.scenario); err != nil {
		return err
	}
	if err := l.validateTenants(); err != nil {
		return err
	}
	if err := root.MkdirAll(filepath.Join("tmp", "load", "scenarios", l.Name), 0o700); err != nil {
		return err
	}
	if err := root.MkdirAll(filepath.Join("tmp", "load", l.runID), 0o700); err != nil {
		return err
	}
	return privateWrite(l.scenarioPath(), b)
}

func (l *layout) rewriteTargets(doc map[string]any) error {
	targets, ok := doc["targets"].([]any)
	if !ok || len(targets) == 0 || len(targets) > 4 {
		return errors.New("场景缺少有效的本机节点地址")
	}
	for i := range targets {
		if targets[i] != "tcp://127.0.0.1:"+strconv.Itoa(1883+i*10000) {
			return errors.New("场景只能连接预设的本机节点")
		}
		target, err := l.target(i)
		if err != nil {
			return err
		}
		targets[i] = target
	}
	if l.Name == density {
		doc["targets"] = targets[:1]
	}
	return nil
}

// 每个场景最多 16 租户、16 组。前 12 组覆盖 16×12 个独立产品，末组的 8 台分到 8 个租户，
// 每台按 10 倍权重轮换 5 种属性宽度，补齐最后 8 个产品。总计 10 万台、1 万次/秒。
func dataScenario(doc map[string]any) {
	aliases := make([]string, 16)
	for i := range aliases {
		aliases[i] = fmt.Sprintf("tenant_%02d", i)
	}
	groups := make([]map[string]any, 13)
	for i := range groups {
		count, weight := 8332, 1
		if i < 8 {
			count++
		}
		if i == 12 {
			count, weight = 8, 10
		}
		name := fmt.Sprintf("product-%02d", i)
		groups[i] = map[string]any{
			"name": name, "product": name, "profile": "json8",
			"count": count, "weight": weight, "column_sets": 5,
		}
	}
	doc["name"] = columnSets
	doc["tenants"] = aliases
	doc["groups"] = groups
	doc["load"] = map[string]any{"rate": 10000, "mix": map[string]int{"property": 100}}
	delete(doc, "downlink")
	doc["phases"] = []map[string]any{
		{"name": "warmup", "duration": "3m", "load_ratio": 0.2},
		{"name": "steady", "duration": "30m", "measure": true},
		{"name": "outage", "duration": "30m", "measure": true},
		{"name": "catch-up", "duration": "15m", "measure": true},
		{"name": "drain", "duration": "5m", "load_ratio": 0},
	}
}

func (l *layout) scenarioPath() string    { return filepath.Join(l.runDir, "scenario.yaml") }
func (l *layout) configPath() string      { return filepath.Join(l.dir, "simulator.yaml") }
func (l *layout) credentialsPath() string { return filepath.Join(l.dir, "devices.jsonl") }

func shortenSteady(doc map[string]any, d time.Duration) error {
	phases, _ := doc["phases"].([]any)
	for _, raw := range phases {
		p, _ := raw.(map[string]any)
		if p["name"] == "steady" {
			p["duration"] = d.String()
			return nil
		}
	}
	return errors.New("场景缺少稳态阶段")
}

func scaleBaseline(doc map[string]any) error {
	doc["name"] = smallBaseline
	groups, ok := doc["groups"].([]any)
	if !ok {
		return errors.New("基线缺少设备分组")
	}
	for _, raw := range groups {
		g, _ := raw.(map[string]any)
		n, _ := g["count"].(int)
		if n <= 0 || n%10 != 0 {
			return errors.New("基线分组数量无法按十分之一缩放")
		}
		g["count"] = n / 10
	}
	for _, key := range []string{"load", "downlink"} {
		traffic, _ := doc[key].(map[string]any)
		rate, _ := traffic["rate"].(int)
		if rate <= 0 || rate%10 != 0 {
			return fmt.Errorf("基线 %s 速率不能按十分之一缩放", key)
		}
		traffic["rate"] = rate / 10
	}
	return nil
}

// privateWrite 在同一目录原子替换，写入失败时不暴露半份密钥或配置。
func privateWrite(name string, data []byte) (err error) {
	f, err := os.CreateTemp(filepath.Dir(name), ".load-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.Remove(f.Name())) //nolint:gosec // G703 仅清理当前调用创建的临时文件。
		}
	}()
	_, err = f.Write(data)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), name) //nolint:gosec // G703 固定目标和同一目录的临时文件。
}

type period struct {
	Name    string `json:"name"`
	Start   int64  `json:"start_ms"`
	End     int64  `json:"end_ms"`
	Measure bool   `json:"measure"`
}

type timeline struct {
	ID       string   `json:"run_id"`
	Scenario string   `json:"scenario"`
	Phases   []period `json:"phases"`
}

func (t timeline) phase(name string) (period, error) {
	for _, p := range t.Phases {
		if p.Name == name && p.Start > 0 && p.End > p.Start {
			return p, nil
		}
	}
	return period{}, fmt.Errorf("run.json 缺少阶段 %s", name)
}

// at 只根据 simulator 记录的真实阶段开始时间计算故障时刻，不能从命令启动时刻倒推。
func (t timeline) at(spec string) (time.Time, error) {
	name, offset, hasOffset := strings.Cut(spec, "+")
	p, err := t.phase(name)
	if err != nil {
		return time.Time{}, err
	}
	start := time.UnixMilli(p.Start)
	if !hasOffset {
		return start, nil
	}
	d, err := time.ParseDuration(offset)
	if err != nil || d < 0 || start.Add(d).UnixMilli() >= p.End {
		return time.Time{}, fmt.Errorf("故障时刻不在对应阶段内 %s", spec)
	}
	return start.Add(d), nil
}
