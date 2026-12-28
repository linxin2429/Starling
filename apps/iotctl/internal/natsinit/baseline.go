package natsinit

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/apps/iotctl/internal/fsutil"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

// preflight 在任何写操作前验证原部署身份。清单损坏或流丢失时禁止把空流当成新起点。
func (p Plan) preflight(ctx context.Context, js jetstream.JetStream) error {
	if p.P3.SourceEpoch == "" {
		return nil
	}
	b, err := ingest.ReadBaseline(p.P3.BaselinePath)
	if err == nil {
		if err := p.verifyBaseline(ctx, js, b); err != nil {
			return err
		}
		if err := p.topology(ctx, js, beforeExpansion); err != nil {
			return err
		}
		return p.reconcileBindings(ctx, js, false)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("natsinit: 无法确认激活清单: %w", err)
	}
	// 只在新部署或已封上行、排空的旧部署建立原点。没有已归档清单时不能擅自
	// 将现有的处理证据视为新源；部分初始化由同一路径的暂存清单恢复。
	_, pendingErr := os.Stat(p.P3.BaselinePath + ".pending")
	if pendingErr != nil && !errors.Is(pendingErr, os.ErrNotExist) {
		return fmt.Errorf("natsinit: 核实初始化进度: %w", pendingErr)
	}
	if pendingErr == nil {
		if _, err := p.prepareBaseline(ctx, js, false); err != nil {
			return err
		}
	}
	return p.ensureIdle(ctx, js, pendingErr == nil)
}

func (p Plan) ensureIdle(ctx context.Context, js jetstream.JetStream, resume bool) error {
	for _, name := range p.sourceStreams() {
		s, err := js.Stream(ctx, name)
		if errors.Is(err, jetstream.ErrStreamNotFound) && !resume {
			continue
		}
		if err != nil {
			return fmt.Errorf("natsinit: 预检 %s: %w", name, err)
		}
		if err := checkQuiet(s.CachedInfo(), resume); err != nil {
			return err
		}
		if err := checkPending(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

func checkPending(ctx context.Context, s jetstream.Stream) error {
	info := s.CachedInfo()
	if info.State.Consumers == 0 {
		return nil
	}
	// 即使 MaxAge 已移除消息，未结确认也不能作为空闲证据。读完整页后再返回，
	// 避免中途退出使枚举协程悬挂。静默窗口内订阅数量发生变化也要重做检查。
	list := s.ListConsumers(ctx)
	count := 0
	var busy string
	for c := range list.Info() {
		count++
		if c.NumAckPending > 0 || c.NumPending > 0 || c.NumWaiting > 0 {
			busy = c.Name
		}
	}
	if err := list.Err(); err != nil {
		return fmt.Errorf("natsinit: 枚举 %s 消费者: %w", info.Config.Name, err)
	}
	if busy != "" || count != info.State.Consumers {
		return fmt.Errorf("natsinit: %s/%s 存在待处理、拉取请求或订阅发生变化", info.Config.Name, busy)
	}
	return nil
}

func (p Plan) sourceStreams() []string {
	names := make([]string, 0, 3+3*p.Partitions)
	names = append(names, mq.StreamScriptRetry, mq.StreamProcGuard, mq.StreamIngestReceipts)
	for part := range p.Partitions {
		for _, prefix := range []string{mq.StreamUplink, mq.StreamEvents, mq.StreamProcPlan} {
			names = append(names, mq.PartitionStreamName(prefix, part))
		}
	}
	return names
}

func checkQuiet(info *jetstream.StreamInfo, resume bool) error {
	name := info.Config.Name
	switch {
	case info.State.Lost != nil:
		return fmt.Errorf("natsinit: %s 存在未核实的丢失位置", name)
	case name == mq.StreamProcGuard && resume:
		return nil
	case info.State.Msgs != 0:
		return fmt.Errorf("natsinit: %s 未排空，拒绝建立激活基线", name)
	case (name == mq.StreamProcGuard || name == mq.StreamIngestReceipts) && info.State.LastSeq != 0:
		return fmt.Errorf("natsinit: %s 有旧代写入且缺少激活清单", name)
	}
	return nil
}

func position(ctx context.Context, js jetstream.JetStream, name string, quiet bool) (ingest.Position, error) {
	s, err := js.Stream(ctx, name)
	if err != nil {
		return ingest.Position{}, fmt.Errorf("natsinit: 读取 %s 身份: %w", name, err)
	}
	info := s.CachedInfo()
	if info.Created.IsZero() || info.State.Lost != nil || info.State.LastSeq > math.MaxInt64 {
		return ingest.Position{}, fmt.Errorf("natsinit: %s 身份或位序不可信", name)
	}
	if quiet {
		if err := checkQuiet(info, true); err != nil {
			return ingest.Position{}, err
		}
	}
	return ingest.Position{Name: name, CreatedAt: info.Created.UTC(), LastSeq: int64(info.State.LastSeq)}, nil
}

func (p Plan) snapshot(ctx context.Context, js jetstream.JetStream, quiet bool) (ingest.Baseline, error) {
	b := ingest.Baseline{Epoch: p.P3.SourceEpoch, BlockSize: p.P3.BlockSize, CapturedAt: p.now()}
	var err error
	if b.ScriptRetry, err = position(ctx, js, mq.StreamScriptRetry, quiet); err != nil {
		return b, err
	}
	if b.Receipts, err = position(ctx, js, mq.StreamIngestReceipts, quiet); err != nil {
		return b, err
	}
	if b.GuardStream, err = position(ctx, js, mq.StreamProcGuard, quiet); err != nil {
		return b, err
	}
	for part := range p.Partitions {
		for _, item := range []struct {
			prefix string
			target *[]ingest.Position
		}{{mq.StreamUplink, &b.Uplink}, {mq.StreamEvents, &b.Events}, {mq.StreamProcPlan, &b.Plans}} {
			pos, err := position(ctx, js, mq.PartitionStreamName(item.prefix, part), quiet)
			if err != nil {
				return b, err
			}
			if quiet && item.prefix == mq.StreamProcPlan && pos.LastSeq != 0 {
				return b, fmt.Errorf("natsinit: %s 有未核实的计划写入", pos.Name)
			}
			*item.target = append(*item.target, pos)
		}
	}
	return b, nil
}

// sameOrigin 在停流切换期间要求 U、R、E 和计划段均不动。初始化只允许增加 guard。
func sameOrigin(old, cur *ingest.Baseline) bool {
	return old.Epoch == cur.Epoch && old.BlockSize == cur.BlockSize && old.ScriptRetry == cur.ScriptRetry &&
		old.Receipts == cur.Receipts &&
		old.GuardStream.CreatedAt.Equal(cur.GuardStream.CreatedAt) && old.GuardStream.Name == cur.GuardStream.Name &&
		slices.Equal(old.Uplink, cur.Uplink) && slices.Equal(old.Events, cur.Events) &&
		slices.Equal(old.Plans, cur.Plans)
}

func (p Plan) prepareBaseline(ctx context.Context, js jetstream.JetStream, create bool) (ingest.Baseline, error) {
	b, err := p.snapshot(ctx, js, true)
	if err != nil {
		return b, err
	}
	path := p.P3.BaselinePath + ".pending"
	prior, err := os.ReadFile(filepath.Clean(path))
	if err == nil {
		var pending ingest.Baseline
		if json.Unmarshal(prior, &pending, json.RejectUnknownMembers(true)) != nil ||
			!sameOrigin(&pending, &b) || len(pending.Guards) != 0 ||
			pending.GuardStream.LastSeq != 0 || pending.CapturedAt.IsZero() {
			return b, errors.New("natsinit: 暂存的激活依据与当前来源不符")
		}
		encoded, err := json.Marshal(pending)
		if err != nil || !bytes.Equal(encoded, prior) {
			return b, errors.New("natsinit: 暂存清单格式异常或字段缺失")
		}
		return pending, nil
	}
	if !create || !errors.Is(err, os.ErrNotExist) {
		return b, fmt.Errorf("natsinit: 读取暂存的激活依据: %w", err)
	}
	if b.GuardStream.LastSeq != 0 {
		return b, errors.New("natsinit: 关闭边界流非空，缺少原始激活依据")
	}
	if err := fsutil.EnsureDir(filepath.Dir(path)); err != nil {
		return b, err
	}
	return b, writeBaseline(path, b)
}

func writeBaseline(path string, b ingest.Baseline) error {
	raw, err := json.Marshal(b)
	if err != nil {
		return fmt.Errorf("natsinit: 编码激活清单: %w", err)
	}
	if err := fsutil.WriteFile(path, raw, fsutil.SecretPerm, false); err != nil {
		return fmt.Errorf("natsinit: 写激活清单: %w", err)
	}
	return nil
}

// activate 先建兴趣，再记录基线和关闭流序号。服务进程只读取最终文件。
func (p Plan) activate(ctx context.Context, js jetstream.JetStream) error {
	if p.P3.SourceEpoch == "" {
		return nil
	}
	if _, err := os.Stat(p.P3.BaselinePath); err == nil {
		// 正常重启不移动基线，也不重建曾存在的关键消费者。
		if err := p.reconcileBindings(ctx, js, true); err != nil {
			return err
		}
		if err := p.topology(ctx, js, commitExpansion); err != nil {
			return err
		}
		return p.checkActivation(ctx, js)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("natsinit: 核验清单: %w", err)
	}
	return p.firstActivation(ctx, js)
}

func (p Plan) firstActivation(ctx context.Context, js jetstream.JetStream) error {
	b, err := p.prepareBaseline(ctx, js, true)
	if err != nil {
		return err
	}
	if err := p.consumers(ctx, js, true); err != nil {
		return err
	}
	if err := initGuards(ctx, js, &b); err != nil {
		return err
	}
	if err := p.ensureIdle(ctx, js, true); err != nil {
		return err
	}
	current, err := p.snapshot(ctx, js, true)
	if err != nil {
		return err
	}
	if !sameOrigin(&b, &current) || current.GuardStream.LastSeq != int64(p.Partitions) {
		return errors.New("natsinit: 初始化时发现并行写入，拒绝激活")
	}
	b.GuardStream = current.GuardStream
	if err := b.Validate(); err != nil {
		return err
	}
	if err := p.topology(ctx, js, installTopology); err != nil {
		return err
	}
	if err := writeBaseline(p.P3.BaselinePath, b); err != nil {
		return err
	}
	if err := os.Remove(p.P3.BaselinePath + ".pending"); err != nil {
		return fmt.Errorf("natsinit: 清理暂存文件: %w", err)
	}
	return p.checkActivation(ctx, js)
}

func (p Plan) checkActivation(ctx context.Context, js jetstream.JetStream) error {
	if p.P3.SourceEpoch == "" {
		return nil
	}
	b, err := ingest.ReadBaseline(p.P3.BaselinePath)
	if err != nil {
		return fmt.Errorf("natsinit: 读取部署原点: %w", err)
	}
	if err := p.verifyBaseline(ctx, js, b); err != nil {
		return err
	}
	if err := p.topology(ctx, js, verifyTopology); err != nil {
		return err
	}
	return p.consumers(ctx, js, false)
}

func (p Plan) verifyBaseline(ctx context.Context, js jetstream.JetStream, b ingest.Baseline) error {
	if b.Epoch != p.P3.SourceEpoch || b.BlockSize != p.P3.BlockSize || len(b.Guards) != p.Partitions {
		return errors.New("natsinit: 激活清单与来源代、块长或分区数不一致")
	}
	store := ingest.NewStoreFromJS(js)
	for i, initial := range b.Guards {
		current, err := store.ReadGuard(ctx, b.Epoch, i)
		if err != nil {
			return fmt.Errorf("natsinit: 核验分区 %d 边界: %w", i, err)
		}
		u, err := position(ctx, js, b.Uplink[i].Name, false)
		if err != nil {
			return err
		}
		if current.RetiredThrough > u.LastSeq || current.BlockSize != initial.BlockSize ||
			current.GuardSeq < initial.GuardSeq ||
			current.RetiredThrough < initial.RetiredThrough {
			return fmt.Errorf("natsinit: 分区 %d 边界回退或配置不符", i)
		}
	}
	positions := slices.Concat(b.Uplink, b.Events, b.Plans, []ingest.Position{b.ScriptRetry, b.Receipts, b.GuardStream})
	for _, original := range positions {
		pos, err := position(ctx, js, original.Name, false)
		if err != nil {
			return err
		}
		if !original.CreatedAt.Equal(pos.CreatedAt) || pos.LastSeq < original.LastSeq {
			return fmt.Errorf("natsinit: %s 物理流已替换或发生回退", original.Name)
		}
	}
	return nil
}

func initGuards(ctx context.Context, js jetstream.JetStream, b *ingest.Baseline) error {
	store := ingest.NewStoreFromJS(js)
	for part, u := range b.Uplink {
		want := ingest.Guard{Epoch: b.Epoch, BlockSize: b.BlockSize, Partition: part, RetiredThrough: u.LastSeq}
		got, err := store.ReadGuard(ctx, b.Epoch, part)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			got, err = store.InitGuard(ctx, want)
		}
		if err != nil {
			return fmt.Errorf("natsinit: 初始化分区 %d: %w", part, err)
		}
		want.GuardSeq = got.GuardSeq
		if got != want {
			return fmt.Errorf("natsinit: 分区 %d 关闭依据不一致", part)
		}
		b.Guards = append(b.Guards, got)
	}
	return nil
}
