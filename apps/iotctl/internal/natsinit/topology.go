package natsinit

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/apps/iotctl/internal/fsutil"
	"github.com/linxin2429/Starling/pkg/mq"
)

// checkNames 由部署身份枚举保留命名空间。避免首次升级时因漏配分区或组而漏看积压。
func (p Plan) checkNames(ctx context.Context, js jetstream.JetStream, streams []jetstream.StreamConfig) error {
	if p.P3.SourceEpoch == "" {
		return nil
	}
	names := make(map[string]bool, len(streams))
	for i := range streams {
		names[streams[i].Name] = true
	}
	list := js.StreamNames(ctx)
	var extra string
	for name := range list.Name() {
		if names[name] {
			continue
		}
		for _, prefix := range []string{
			mq.StreamUplink, mq.StreamTrace, mq.StreamEvents, mq.StreamProcPlan, mq.StreamSink, mq.StreamTelemetry,
		} {
			if strings.HasPrefix(name, prefix+"_") {
				extra = name
			}
		}
		if name == mq.StreamTelemetryState {
			extra = name
		}
	}
	if err := list.Err(); err != nil {
		return fmt.Errorf("natsinit: 枚举受管流: %w", err)
	}
	if extra != "" {
		return fmt.Errorf("%w: 计划外分区或转发组 %s，须先核实积压和退役交接", mq.ErrStreamMismatch, extra)
	}
	return nil
}

// expandable 判断一条流能否在激活之后新增。它们不属于来源基线，新增时必须从未写入过。
func expandable(stream string) bool {
	return strings.HasPrefix(stream, mq.StreamSink+"_") || telemetryStream(stream)
}

// topology 和来源基线分开持久化。转发组和遥测日志可以新增，部署原点不能随之移动。
// 每个键是流名或“流名/持久订阅名”。旧身份始终保留，禁止同名重建后复用。
type topology struct {
	Epoch   string               `json:"source_epoch"`
	Created map[string]time.Time `json:"created"`
}

type topologyMode int

const (
	installTopology topologyMode = iota // 首次交接，基线尚不可见
	beforeExpansion                     // 只读预检，计划新增的流允许尚未创建
	commitExpansion                     // 新增的流为空、对应消费者已建立且未收到首发时才可登记
	verifyTopology                      // 只读检查所有当前登记
)

func (p Plan) loadTopology(mode topologyMode) (topology, error) {
	var state topology
	raw, err := os.ReadFile(filepath.Clean(p.P3.BaselinePath + ".topology"))
	if mode == installTopology && errors.Is(err, os.ErrNotExist) {
		return topology{Epoch: p.P3.SourceEpoch, Created: make(map[string]time.Time)}, nil
	}
	if err != nil {
		return state, fmt.Errorf("natsinit: 读取流与消费者身份: %w", err)
	}
	if json.Unmarshal(raw, &state, json.RejectUnknownMembers(true)) != nil ||
		state.Epoch != p.P3.SourceEpoch || len(state.Created) == 0 {
		return state, errors.New("natsinit: 部署拓扑损坏或来源代不符")
	}
	encoded, err := json.Marshal(state, json.Deterministic(true))
	if err != nil || !bytes.Equal(encoded, raw) {
		return state, errors.New("natsinit: 部署拓扑的格式不符")
	}
	return state, nil
}

func (p Plan) topology(ctx context.Context, js jetstream.JetStream, mode topologyMode) error {
	state, err := p.loadTopology(mode)
	if err != nil {
		return err
	}
	oldSize := len(state.Created)
	rows, err := p.bindings()
	if err != nil {
		return err
	}
	byStream := make(map[string][]string)
	for _, row := range rows {
		byStream[row.stream] = append(byStream[row.stream], row.durable)
	}
	streams := Streams(max(1, p.Replicas), p)
	for i := range streams {
		name := streams[i].Name
		_, known := state.Created[name]
		fresh := !known && expandable(name)
		if fresh && mode == beforeExpansion {
			continue
		}
		canAdd := mode == installTopology && oldSize == 0 || fresh && mode == commitExpansion
		if err := state.check(ctx, js, name, byStream[name], canAdd); err != nil {
			return err
		}
	}
	if len(state.Created) == oldSize {
		return nil
	}
	raw, err := json.Marshal(state, json.Deterministic(true))
	if err != nil {
		return fmt.Errorf("natsinit: 编码部署拓扑: %w", err)
	}
	return fsutil.WriteFile(p.P3.BaselinePath+".topology", raw, fsutil.SecretPerm, oldSize != 0)
}

func (t topology) check(ctx context.Context, js jetstream.JetStream, name string, consumers []string, add bool) error {
	s, err := js.Stream(ctx, name)
	if err != nil {
		return fmt.Errorf("natsinit: 读取已登记的流 %s: %w", name, err)
	}
	info := s.CachedInfo()
	if add && expandable(name) && info.State.LastSeq != 0 {
		return fmt.Errorf("%w: 尚未交接的流 %s 已有发布历史", mq.ErrStreamMismatch, name)
	}
	if err := checkConsumers(ctx, s, consumers); err != nil {
		return err
	}
	if err := t.match(name, info.Created, add); err != nil {
		return err
	}
	for _, durable := range consumers {
		c, err := s.Consumer(ctx, durable)
		if err != nil {
			return fmt.Errorf("natsinit: 核实 %s/%s: %w", name, durable, err)
		}
		if err := t.match(name+"/"+durable, c.CachedInfo().Created, add); err != nil {
			return err
		}
	}
	return nil
}

func (t topology) match(key string, created time.Time, add bool) error {
	before, known := t.Created[key]
	if created.IsZero() || !known && !add || known && !before.Equal(created) {
		return fmt.Errorf("%w: %s 身份缺失或已重建", mq.ErrStreamMismatch, key)
	}
	if !known {
		t.Created[key] = created.UTC()
	}
	return nil
}

// 服务启动时自行创建 P2 的消费位置。预建时允许这些消费者尚未出现，
// 但未登记的消费者会改变 Interest 留存或抢占队列，不能当作已部署。
func checkConsumers(ctx context.Context, s jetstream.Stream, required []string) error {
	info := s.CachedInfo()
	if info.State.Consumers <= len(required) {
		// 必选项的名称、身份和模式另逐个核对。
		return nil
	}
	list := s.ListConsumers(ctx)
	unexpected := ""
	for c := range list.Info() {
		if !slices.Contains(required, c.Name) && !legacyConsumer(info.Config.Name, c.Name) &&
			!orderedReader(info.Config.Name, &c.Config) {
			unexpected = c.Name
		}
	}
	if err := list.Err(); err != nil {
		return fmt.Errorf("natsinit: 枚举消费者: %w", err)
	}
	if unexpected != "" {
		return fmt.Errorf("%w: %s/%s 为未登记消费者", mq.ErrStreamMismatch, info.Config.Name, unexpected)
	}
	return nil
}

func legacyConsumer(stream, durable string) bool {
	switch {
	case strings.HasPrefix(stream, mq.StreamEvents+"_"):
		return slices.Contains([]string{
			"command-reply", "command-delivery", "command-status", "device-status",
			"device-shadow", "device-request", "device-file",
			"data-writer-cmdlog",
		}, durable)
	case strings.HasPrefix(stream, mq.StreamUplink+"_"):
		return durable == "processor-uplink"
	case strings.HasPrefix(stream, mq.StreamTrace+"_"):
		return durable == "data-writer-trace"
	case stream == mq.StreamAudit:
		return durable == "iam-audit"
	case stream == mq.StreamDomain:
		return slices.Contains([]string{
			"apigw-dom-token", "apigw-dom-tenant", "device-dom-product", "connector-dom-device",
			"connector-dom-pki", "connector-dom-tenant", "data-dom-tsl", "data-dom-tenant",
		}, durable)
	case stream == mq.StreamTasks:
		return slices.Contains([]string{"device-task-import", "device-task-export", "data-task-dlq-replay"}, durable)
	case stream == mq.StreamTimers:
		return durable == "processor-timer" || durable == "command-timer"
	case stream == mq.StreamScriptRetry:
		pool, ok := strings.CutPrefix(durable, "processor-script-")
		return ok && pool != "" && pool != "r0"
	default:
		return false
	}
}
