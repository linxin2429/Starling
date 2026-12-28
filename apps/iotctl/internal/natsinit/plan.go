package natsinit

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// P3Plan 将来源代、分区大小、转发租户和基线作为一份部署清单校验。
// 未设置来源代时保留旧版建流路径，不能配置部分新写者。
type P3Plan struct {
	SourceEpoch            string `koanf:"source_epoch"`
	BaselinePath           string `koanf:"baseline_path"`
	BlockSize              int64  `koanf:"block_size"`
	SinkGroups             string `koanf:"sink_groups"`
	ProcPlanMaxBytes       int64  `koanf:"proc_plan_max_bytes"`
	IngestReceiptsMaxBytes int64  `koanf:"ingest_receipts_max_bytes"`
	RuleExecMaxBytes       int64  `koanf:"rule_exec_max_bytes"`
	SinkMaxBytes           int64  `koanf:"sink_max_bytes"`
	NotifyMaxBytes         int64  `koanf:"notify_max_bytes"`
	SubMaxBytes            int64  `koanf:"sub_max_bytes"`
}

// DefaultP3Plan 按开发环境单副本容量初始化，不指定部署代或租户。
func DefaultP3Plan() P3Plan {
	return P3Plan{
		BlockSize: 4096, ProcPlanMaxBytes: 256 << 20, IngestReceiptsMaxBytes: 1 << 30,
		RuleExecMaxBytes: 1 << 30, SinkMaxBytes: 256 << 20, NotifyMaxBytes: 256 << 20, SubMaxBytes: 1 << 30,
	}
}

// SinkGroups 使用 group=tenant,tenant;group=tenant 形式。空字符串表示不创建转发队列。
type sinkGroup struct {
	name    string
	members []uuid.UUID
}

func parseGroups(raw string) ([]sinkGroup, error) {
	if raw == "" {
		return nil, nil
	}
	seen := map[uuid.UUID]bool{}
	names := map[string]bool{}
	var out []sinkGroup
	for spec := range strings.SplitSeq(raw, ";") {
		group, list, ok := strings.Cut(spec, "=")
		if !ok || !mq.ValidSinkGroup(group) || names[group] || list == "" {
			return nil, errors.New("natsinit: 转发组非法、重复或未明确给出租户")
		}
		names[group] = true
		g := sinkGroup{name: group}
		for value := range strings.SplitSeq(list, ",") {
			id, err := canonicalID(value)
			if err != nil || seen[id] {
				return nil, fmt.Errorf("natsinit: 组 %s 的租户无效或跨组重复", group)
			}
			seen[id] = true
			g.members = append(g.members, id)
		}
		out = append(out, g)
	}
	slices.SortFunc(out, func(a, b sinkGroup) int { return strings.Compare(a.name, b.name) })
	return out, nil
}

func canonicalID(raw string) (uuid.UUID, error) {
	id, err := idgen.Parse(raw)
	if err != nil || id.String() != raw || id.Version() != 7 || id.Variant() != uuid.RFC4122 {
		return uuid.Nil, errors.New("natsinit: ID 必须为标准 UUIDv7")
	}
	return id, nil
}

func (p P3Plan) streams(replicas, partitions int) ([]jetstream.StreamConfig, error) {
	if p.SourceEpoch == "" {
		if p.BaselinePath != "" || p.SinkGroups != "" {
			return nil, errors.New("natsinit: 缺少 p3.source_epoch")
		}
		return nil, nil
	}
	epoch, err := canonicalID(p.SourceEpoch)
	if err != nil {
		return nil, fmt.Errorf("natsinit: p3.source_epoch: %w", err)
	}
	if p.BaselinePath == "" || p.BlockSize <= 0 || p.BlockSize > 1<<20 || p.BlockSize&(p.BlockSize-1) != 0 {
		return nil, errors.New("natsinit: P3 缺少基线文件路径或块长不是合法的 2 的幂")
	}
	groups, err := parseGroups(p.SinkGroups)
	if err != nil {
		return nil, err
	}
	opts := func(size int64) mq.StreamOptions { return mq.StreamOptions{Replicas: replicas, MaxBytes: size} }
	// 每分区保留一条关闭边界和全部校验槽。按含头的最坏大小规划，再留同量空间
	// 给文件开销和在途写。常规八分区保持共享契约的 16 MiB 基线。
	guardBytes := max(16<<20, int64(partitions)*(mq.ProcGuardSlots+1)*mq.ProcGuardMaxMsgSize*2)
	cfgs := []jetstream.StreamConfig{
		mq.NotifyStream(opts(p.NotifyMaxBytes)),
		mq.RuleExecStream(opts(p.RuleExecMaxBytes)),
		mq.SubStream(opts(p.SubMaxBytes)),
		mq.IngestReceiptsStream(opts(p.IngestReceiptsMaxBytes)),
		mq.ProcGuardStream(epoch, opts(guardBytes)),
	}
	for part := range partitions {
		cfgs = append(cfgs, mq.ProcPlanStream(epoch, part, opts(p.ProcPlanMaxBytes)))
	}
	for _, g := range groups {
		cfgs = append(cfgs, mq.SinkStream(g.name, g.members, mq.DefaultSinkMaxMsgsPerSubject, opts(p.SinkMaxBytes)))
	}
	return cfgs, nil
}
