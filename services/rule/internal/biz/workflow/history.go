package workflow

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// MaxHistoryPoints 是一次上行的数据点上限，也划定了同信封事件的派生编号范围。
const MaxHistoryPoints = 500

// Sample 是同一属性路径的另一次采样。
type Sample struct {
	Path    string
	Reading ruleengine.Reading
}

// HistoryBranch 仅给引擎展开的补传根输入标记固定分支。不能从外部事件的因果字段推断。
func (in *Input) HistoryBranch() string {
	if in.historyGroup && in.Envelope.Hop == 0 {
		return in.Envelope.MID
	}
	return ""
}

// commitHistory 无历史候选时直接确认。目录不可用时只能确认已有全部决定的输入。
func (e *Engine) commitHistory(
	ctx context.Context, in Input, bindings []Binding, selectionErr error,
) (CommitResult, error) {
	if selectionErr == nil && len(bindings) == 0 {
		return CommitResult{}, nil
	}
	// 与设备协议和处理计划一样，分组和派生编号按 UTC 毫秒确定。
	groups := make(map[int64]map[string]ruleengine.Reading)
	add := func(path string, r ruleengine.Reading) {
		ms := r.SampleTime.UnixMilli()
		if groups[ms] == nil {
			groups[ms] = make(map[string]ruleengine.Reading)
		}
		groups[ms][path] = r
	}
	for path := range in.Envelope.Fields {
		add(path, in.Envelope.Fields[path])
	}
	for i := range in.ExtraSamples {
		s := &in.ExtraSamples[i]
		add(s.Path, s.Reading)
	}
	in.ExtraSamples = nil
	times := slices.Sorted(maps.Keys(groups))
	root, err := idgen.Parse(in.Envelope.MID)
	if err != nil {
		return CommitResult{}, err
	}
	mids := make([]string, len(times))
	for i := range times {
		mids[i] = idgen.Derive(root, MaxHistoryPoints+uint32(i)).String()
	}
	// 本地 Hold 续期仍是首次投递，不能只依赖 JetStream 的重投次数。
	done, err := e.Store.CommittedHistory(ctx, in, mids)
	if err != nil {
		return CommitResult{}, err
	}
	result := CommitResult{Duplicate: true}
	in.historyGroup = true
	in.Envelope.RootMID = in.Envelope.MID
	for i, at := range times {
		if done[mids[i]] {
			continue
		}
		if selectionErr != nil {
			return CommitResult{}, selectionErr
		}
		in.Envelope.MID, in.Envelope.EventTime, in.Envelope.Fields = mids[i], time.UnixMilli(at).UTC(), groups[at]
		// 整体命中后，即使这一组没有动作，也要保留已决定的证据。
		group, err := e.commitInput(ctx, in, bindings, true, true)
		if err != nil {
			return CommitResult{}, err
		}
		result.Duplicate = result.Duplicate && group.Duplicate
	}
	return result, nil
}
