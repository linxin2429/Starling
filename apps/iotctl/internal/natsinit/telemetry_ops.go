package natsinit

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

// TelemetryPartition 是一个日志分区的进度。落后量以帧计，读者之间互不影响。
type TelemetryPartition struct {
	Partition          int
	Enabled            bool
	RawFirst, RawLast  uint64
	LogFirst, LogLast  uint64
	RawBytes, LogBytes uint64
	Source             telemetry.Source
	Readers            map[string]telemetry.Position
}

// RawPending 返回处理器还没有完成的原始帧数。
func (t *TelemetryPartition) RawPending() uint64 {
	return t.RawLast - min(uint64(max(t.Source.Complete(), 0)), t.RawLast)
}

// ReaderPending 返回一个读者还没有处理的标准化帧数。
func (t *TelemetryPartition) ReaderPending(name string) uint64 {
	return t.LogLast - min(t.Readers[name].Sequence, t.LogLast)
}

// TelemetryReport 是遥测日志的登记、开关与各分区进度。
type TelemetryReport struct {
	Epoch         uuid.UUID
	Readers       []string
	Enabled       []int
	Partitions    []TelemetryPartition
	RetryMessages uint64
	// NotReady 说明还缺什么才能打开开关，nil 表示可以打开。
	NotReady error
}

// Drained 核对两级日志与重试流是否已全部处理。只有返回 nil 才能更换来源代或停用遥测日志。
// 接入节点每 2 s 读取一次开关，须在关闭至少 10 s 之后再核对。
func (r *TelemetryReport) Drained() error {
	var errs []error
	if len(r.Enabled) > 0 {
		errs = append(errs, fmt.Errorf("分区 %v 的开关仍打开", r.Enabled))
	}
	if r.RetryMessages > 0 {
		errs = append(errs, fmt.Errorf("重试流还有 %d 条消息", r.RetryMessages))
	}
	for i := range r.Partitions {
		t := &r.Partitions[i]
		if n := t.RawPending(); n > 0 {
			errs = append(errs, fmt.Errorf("分区 %d 还有 %d 个原始帧没有处理完", t.Partition, n))
		}
		for _, name := range r.Readers {
			if n := t.ReaderPending(name); n > 0 {
				errs = append(errs, fmt.Errorf("读者 %s 在分区 %d 还有 %d 帧没有处理", name, t.Partition, n))
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("natsinit: 遥测日志尚未排空: %w", errors.Join(errs...))
	}
	return nil
}

func (p Plan) telemetryState(js jetstream.JetStream) (*telemetry.State, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if !p.Telemetry.Enabled {
		return nil, errors.New("natsinit: 部署清单没有启用 telemetry.enabled")
	}
	epoch, err := idgen.Parse(p.P3.SourceEpoch)
	if err != nil {
		return nil, fmt.Errorf("natsinit: p3.source_epoch: %w", err)
	}
	return telemetry.NewStateFromJS(js, epoch), nil
}

// switched 返回已打开的分区与开关的版本。开关属于其他来源代时一并返回 ErrEpoch，它在当前来源代不生效。
func (p Plan) switched(ctx context.Context, st *telemetry.State) ([]int, uint64, error) {
	sw, rev, err := st.Switch(ctx)
	if err != nil || rev == 0 {
		return nil, rev, err
	}
	if sw.Epoch != p.P3.SourceEpoch {
		return sw.Partitions, rev, telemetry.ErrEpoch
	}
	return sw.Partitions, rev, nil
}

// TelemetryStatus 读取遥测日志的登记与进度，不修改任何内容。
func TelemetryStatus(ctx context.Context, js jetstream.JetStream, p Plan) (TelemetryReport, error) {
	st, err := p.telemetryState(js)
	if err != nil {
		return TelemetryReport{}, err
	}
	r := TelemetryReport{Epoch: st.Epoch()}
	if r.Readers, err = st.Readers(ctx); err != nil {
		return r, err
	}
	if r.Enabled, _, err = p.switched(ctx, st); err != nil {
		return r, err
	}
	for part := range p.Partitions {
		t, err := telemetryPartition(ctx, js, st, part, r.Readers)
		if err != nil {
			return r, err
		}
		t.Enabled = slices.Contains(r.Enabled, part)
		r.Partitions = append(r.Partitions, t)
	}
	retry, err := streamState(ctx, js, mq.StreamTelemetryRetry)
	if err != nil {
		return r, err
	}
	r.RetryMessages = retry.Msgs
	r.NotReady = st.Ready(ctx, p.Partitions)
	if r.NotReady != nil && !errors.Is(r.NotReady, telemetry.ErrUnregistered) {
		return r, r.NotReady
	}
	return r, nil
}

func telemetryPartition(
	ctx context.Context, js jetstream.JetStream, st *telemetry.State, part int, readers []string,
) (TelemetryPartition, error) {
	t := TelemetryPartition{Partition: part, Readers: make(map[string]telemetry.Position, len(readers))}
	// 先读位置再读流尾。位置只增不减，这样得到的落后量不会偏小。
	mark, err := st.SourcePosition(ctx, part)
	if err != nil {
		return t, err
	}
	t.Source = mark.Source
	for _, name := range readers {
		if t.Readers[name], err = st.ReaderPosition(ctx, name, part); err != nil {
			return t, err
		}
	}
	raw, err := streamState(ctx, js, mq.PartitionStreamName(mq.StreamTelemetryRaw, part))
	if err != nil {
		return t, err
	}
	log, err := streamState(ctx, js, mq.PartitionStreamName(mq.StreamTelemetry, part))
	if err != nil {
		return t, err
	}
	t.RawFirst, t.RawLast, t.RawBytes = raw.FirstSeq, raw.LastSeq, raw.Bytes
	t.LogFirst, t.LogLast, t.LogBytes = log.FirstSeq, log.LastSeq, log.Bytes
	return t, nil
}

func streamState(ctx context.Context, js jetstream.JetStream, name string) (jetstream.StreamState, error) {
	s, err := js.Stream(ctx, name)
	if err != nil {
		return jetstream.StreamState{}, fmt.Errorf("natsinit: 读取 %s: %w", name, err)
	}
	return s.CachedInfo().State, nil
}

// RegisterTelemetry 核对部署身份后把三个读者加入名单，返回本次需要加入的读者。execute 为 false 时只预览。
// 各服务发现自己在名单中后，在自己的数据库中登记起点。首次登记时两级日志必须从未写入过。
func RegisterTelemetry(ctx context.Context, js jetstream.JetStream, p Plan, execute bool) ([]string, error) {
	st, err := p.telemetryState(js)
	if err != nil {
		return nil, err
	}
	if err := p.checkActivation(ctx, js); err != nil {
		return nil, err
	}
	known, err := st.Readers(ctx)
	if err != nil {
		return nil, err
	}
	if len(known) == 0 {
		if err := p.unusedLogs(ctx, js); err != nil {
			return nil, err
		}
	}
	var missing []string
	for _, name := range telemetry.RequiredReaders() {
		if !slices.Contains(known, name) {
			missing = append(missing, name)
		}
		if !execute {
			continue
		}
		// 已在名单中的读者也要执行一次，补上上次中断时没有写完的初始位置。
		if err := st.AddReader(ctx, name, p.Partitions); err != nil {
			return missing, fmt.Errorf("natsinit: 登记读者 %s: %w", name, err)
		}
	}
	return missing, nil
}

// unusedLogs 核对两级日志从未写入过。登记前的数据没有读者位置，也不计入窗口截点。
func (p Plan) unusedLogs(ctx context.Context, js jetstream.JetStream) error {
	for part := range p.Partitions {
		for _, kind := range []string{mq.StreamTelemetryRaw, mq.StreamTelemetry} {
			name := mq.PartitionStreamName(kind, part)
			state, err := streamState(ctx, js, name)
			if err != nil {
				return err
			}
			if state.LastSeq != 0 {
				return fmt.Errorf("%w: %s 在登记之前已有写入", mq.ErrStreamMismatch, name)
			}
		}
	}
	return nil
}

// BootstrapTelemetry 仅为从未设置过开关的部署登记读者并打开全部分区。
// 已经执行过 close 的空列表也有版本，重启和并发引导都不能覆盖它。
func BootstrapTelemetry(ctx context.Context, js jetstream.JetStream, p Plan) ([]int, error) {
	st, err := p.telemetryState(js)
	if err != nil {
		return nil, err
	}
	if current, rev, err := p.switched(ctx, st); err != nil || rev != 0 {
		return current, err
	}
	if _, err := RegisterTelemetry(ctx, js, p, true); err != nil {
		return nil, err
	}
	all := make([]int, p.Partitions)
	for i := range all {
		all[i] = i
	}
	clk := p.Clock
	if clk == nil {
		clk = clock.Real()
	}
	// 登记后读者须先在各自的库里提交位置。只等待明确的未就绪，其他错误立即返回。
	for {
		if current, rev, err := p.switched(ctx, st); err != nil || rev != 0 {
			return current, err
		}
		err := st.SetSwitch(ctx, all, p.Partitions, 0)
		if err == nil {
			return all, nil
		}
		if !errors.Is(err, telemetry.ErrUnregistered) {
			return nil, fmt.Errorf("natsinit: 首次打开遥测日志: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("natsinit: 等待读者和处理器就绪: %w", errors.Join(ctx.Err(), err))
		case <-clk.After(time.Second):
		}
	}
}

// SwitchTelemetry 打开或关闭指定分区，返回修改前后打开的分区。execute 为 false 时只核对条件。
// 打开时核对部署身份与 State.Ready。关闭用于故障处置，不设条件，部署清单不一致时也能执行。
// 开关属于其他来源代时，关闭任何分区都会清空它，before 与 after 如实反映。
func SwitchTelemetry(
	ctx context.Context, js jetstream.JetStream, p Plan, partitions []int, open, execute bool,
) (before, after []int, err error) {
	st, err := p.telemetryState(js)
	if err != nil {
		return nil, nil, err
	}
	if i := slices.IndexFunc(partitions, func(v int) bool { return v < 0 || v >= p.Partitions }); i >= 0 {
		return nil, nil, fmt.Errorf("natsinit: 分区 %d 超出 0～%d", partitions[i], p.Partitions-1)
	}
	before, rev, err := p.switched(ctx, st)
	other := errors.Is(err, telemetry.ErrEpoch)
	if err != nil && (open || !other) {
		return nil, nil, err
	}
	if open {
		after = slices.Compact(slices.Sorted(slices.Values(slices.Concat(before, partitions))))
		err = p.checkActivation(ctx, js)
		if err == nil {
			err = st.Ready(ctx, p.Partitions)
		}
		if err != nil {
			return before, after, err
		}
	} else if !other {
		after = slices.DeleteFunc(slices.Clone(before), func(v int) bool { return slices.Contains(partitions, v) })
	}
	if !execute {
		return before, after, nil
	}
	if err := st.SetSwitch(ctx, after, p.Partitions, rev); err != nil {
		return before, after, fmt.Errorf("natsinit: 更新遥测日志开关: %w", err)
	}
	return before, after, nil
}

// RemoveTelemetryReader 把停用的读者移出名单，使它不再阻止裁剪，返回它没有处理的帧数。
// 调用方须先停止该读者的全部副本。三个必需的读者只有在开关全部关闭后才能移除，否则新上报会缺少一份处理。
func RemoveTelemetryReader(
	ctx context.Context, js jetstream.JetStream, p Plan, name string, execute bool,
) (pending uint64, err error) {
	r, err := TelemetryStatus(ctx, js, p)
	if err != nil {
		return 0, err
	}
	if !slices.Contains(r.Readers, name) {
		return 0, fmt.Errorf("natsinit: 名单中没有读者 %q", name)
	}
	for i := range r.Partitions {
		pending += r.Partitions[i].ReaderPending(name)
	}
	if len(r.Enabled) > 0 && slices.Contains(telemetry.RequiredReaders(), name) {
		return pending, fmt.Errorf("natsinit: 分区 %v 的开关仍打开，不能移除 %s", r.Enabled, name)
	}
	if !execute {
		return pending, nil
	}
	return pending, telemetry.NewStateFromJS(js, r.Epoch).RemoveReader(ctx, name)
}
