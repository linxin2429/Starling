// Package scenario 校验压测场景，确定全部分片共用的时间线与设备归属。
package scenario

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Scenario 对应设备 SDK 设计第 11.3 节的场景文件。
type Scenario struct {
	Version                int          `yaml:"version"`
	Name                   string       `yaml:"name"`
	Seed                   *uint64      `yaml:"seed"`
	Targets                []string     `yaml:"targets"`
	Tenants                []string     `yaml:"tenants"`
	ExpectServerDisconnect bool         `yaml:"expect_server_disconnect"`
	Groups                 []Group      `yaml:"groups"`
	Connect                Connect      `yaml:"connect"`
	Load                   Load         `yaml:"load"`
	Downlink               Downlink     `yaml:"downlink"`
	Phases                 []Phase      `yaml:"phases"`
	Actions                []Action     `yaml:"actions"`
	ScriptPools            Requirements `yaml:"script_pools"`
	Digest                 string       `yaml:"-"`
}

// Connect 是建连速率及允许重连的余量。
type Connect struct {
	Rate   int           `yaml:"rate"`
	Margin time.Duration `yaml:"margin"`
}

// Group 描述共用产品和负载规则的一组设备。
type Group struct {
	TenantCounts map[string]int `yaml:"tenant_counts"`
	Temperature  *float64       `yaml:"temperature"`
	ColumnSets   *int           `yaml:"column_sets"`
	Name         string         `yaml:"name"`
	Profile      string         `yaml:"profile"`
	Count        int            `yaml:"count"`
	MQTT         string         `yaml:"mqtt"`
	Tenant       string         `yaml:"tenant"`
	Product      string         `yaml:"product"`
	Auth         string         `yaml:"auth"`
	Lost         Lost           `yaml:"on_connection_lost"`
	Weight       *int           `yaml:"weight"`
	Mix          *Mix           `yaml:"mix"`
}

// Lost 是非主动断开时不再重连的比例。
type Lost struct {
	StayOfflineRatio float64 `yaml:"stay_offline_ratio"`
}

// Load 定义总上行负载。
type Load struct {
	SampleInterval time.Duration `yaml:"sample_interval"`
	Rate           int           `yaml:"rate"`
	Mix            Mix           `yaml:"mix"`
	Batch          Batch         `yaml:"batch"`
	Offline        string        `yaml:"offline"`
	ExtRatio       float64       `yaml:"ext_ratio"`
}

// Mix 按整数百分比表示各类上行的占比。
type Mix struct {
	Property int `yaml:"property"`
	Event    int `yaml:"event"`
	Batch    int `yaml:"batch"`
	Reply    int `yaml:"reply"`
}

// Batch 指定批量上报的时间组数和事件点数。
type Batch struct {
	TimeGroups  int `yaml:"time_groups"`
	EventPoints int `yaml:"event_points"`
}

// Downlink 是北向下发配置。
type Downlink struct {
	Rate        int           `yaml:"rate"`
	Mix         CommandMix    `yaml:"mix"`
	TTL         time.Duration `yaml:"ttl"`
	SyncTimeout time.Duration `yaml:"sync_timeout"`
}

// CommandMix 按整数百分比表示各类指令的占比。
type CommandMix struct {
	PropertySet  int `yaml:"property_set"`
	ServiceAsync int `yaml:"service_async"`
	ServiceSync  int `yaml:"service_sync"`
}

// Phase 是连续的一段负载配置。
type Phase struct {
	Name      string        `yaml:"name"`
	Duration  time.Duration `yaml:"duration"`
	LoadRatio *float64      `yaml:"load_ratio"`
	Measure   bool          `yaml:"measure"`
}

// Action 为选定的设备计划动作，Offset 为相对第一个阶段的起点。
type Action struct {
	At          string        `yaml:"at"`
	Type        string        `yaml:"type"`
	Select      Select        `yaml:"select"`
	Mode        string        `yaml:"mode"`
	Over        time.Duration `yaml:"over"`
	Hold        *Hold         `yaml:"hold"`
	Duration    time.Duration `yaml:"duration"`
	Factor      *float64      `yaml:"factor"`
	Fault       string        `yaml:"fault"`
	Probability *float64      `yaml:"probability"`
	DecodeCost  time.Duration `yaml:"decode_cost"`
	EncodeCost  time.Duration `yaml:"encode_cost"`
	FrameBytes  int           `yaml:"frame_bytes"`
	Offset      time.Duration `yaml:"-"`
}

// Select 通过种子决定组内的设备排列，取其前 N 台，在不同分片上保持选择一致。
type Select struct {
	Group                          string   `yaml:"group"`
	Ratio                          *float64 `yaml:"ratio"`
	count, first, stride, selected int
}

// Hold 表示断开后的等待时间区间，或不再重连。
type Hold struct {
	Min   time.Duration
	Max   time.Duration
	Never bool
}

// UnmarshalYAML 支持固定时长、min/max 区间和 never 三种写法。
func (h *Hold) UnmarshalYAML(n *yaml.Node) error {
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Value == "never" {
			h.Never = true
			return nil
		}
		d, err := time.ParseDuration(n.Value)
		if err != nil {
			return fmt.Errorf("hold: %w", err)
		}
		h.Min, h.Max = d, d
	case yaml.MappingNode:
		if len(n.Content) != 4 {
			return errors.New("hold 需要 min、max")
		}
		m := map[string]time.Duration{}
		if err := n.Decode(&m); err != nil {
			return err
		}
		var ok bool
		if h.Min, ok = m["min"]; !ok {
			return errors.New("hold 缺少 min")
		}
		if h.Max, ok = m["max"]; !ok {
			return errors.New("hold 缺少 max")
		}
	default:
		return errors.New("hold 须为时长、区间或 never")
	}
	return nil
}

// Draw 为每台设备独立选取等待时间。
func (h Hold) Draw(seed uint64, number int) time.Duration {
	if h.Max <= h.Min {
		return h.Min
	}
	r := rand.New(rand.NewPCG(seed, uint64(number))) //nolint:gosec // G404：可复现的压测控制，不做安全用途
	return h.Min + time.Duration(r.Int64N(int64(h.Max-h.Min)))
}

// Requirements 为租户别名对在脚本池中的相对位置。
type Requirements struct {
	Same      [][]string `yaml:"same"`
	Different [][]string `yaml:"different"`
}

// 每个场景只包含控制信息，独立限制文件长度，避免误把凭据文件作为场景读入。
const maxFile = 1 << 20

// Read 从文件读取一个完整场景。
func Read(path string) (*Scenario, error) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, maxFile+1))
	if err != nil {
		return nil, err
	}
	return Parse(body)
}

// Parse 严格解析单份 YAML 并返回全部语义错误。
func Parse(data []byte) (*Scenario, error) {
	if len(data) > maxFile {
		return nil, errors.New("场景文件超过 1 MiB")
	}
	s := &Scenario{
		Connect:  Connect{Margin: time.Minute},
		Load:     Load{Offline: "buffer", Batch: Batch{TimeGroups: 3, EventPoints: 2}},
		Downlink: Downlink{TTL: 10 * time.Minute, SyncTimeout: 5 * time.Second},
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(s); err != nil {
		return nil, fmt.Errorf("解析场景: %w", err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("每个场景文件只允许一份文档")
	}
	if err := s.validate(); err != nil {
		return nil, err
	}
	s.Digest = fmt.Sprintf("%x", sha256.Sum256(data))
	return s, nil
}

// 合法名称同时用作目录名和指标标签。
var (
	nameRE  = regexp.MustCompile("^[a-z0-9-]{1,64}$")
	aliasRE = regexp.MustCompile("^[a-z0-9]+(_[a-z0-9]+)*$")
)

// ValidName 判断场景名和运行 ID 是否合法。
func ValidName(name string) bool { return nameRE.MatchString(name) }

// ValidAlias 判断账号别名能否被环境变量单独寻址。
func ValidAlias(name string) bool { return aliasRE.MatchString(name) }

// NeedsCalibration 报告是否需要提供每毫秒循环次数。
func (s *Scenario) NeedsCalibration() bool {
	for i := range s.Actions {
		if s.Actions[i].Fault == "busy" {
			return true
		}
	}
	return false
}

// Count 返回全部分片的设备总数。
func (s *Scenario) Count() int {
	n := 0
	for i := range s.Groups {
		n += s.Groups[i].Count
	}
	return n
}

// splitAt 返回动作所在的阶段名与相对阶段起点的时间偏移。
func splitAt(at string) (string, time.Duration, error) {
	phase, offset, found := strings.Cut(at, "+")
	if !found {
		return phase, 0, nil
	}
	d, err := time.ParseDuration(offset)
	return phase, d, err
}
