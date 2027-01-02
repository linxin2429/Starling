package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 恢复命令对一条封存来源的处理。
const (
	// ReplaceStream 表示流已经更换，登记换成现有流，位置归零。
	ReplaceStream = "REPLACE_STREAM"
	// KeepPosition 表示流没有更换，只解除封存，保留不超过现有流末尾的位置。此前有副本连错过 NATS，
	// 没有重新启动的副本可能还保留着那里的投递，因此须先重新启动全部副本。
	KeepPosition = "KEEP_POSITION"
	// RebuildStream 表示流不存在，或仍在报告无法定位的丢失，须先重建该流，恢复时跳过。
	RebuildStream = "REBUILD_STREAM"
	// ChangeEpoch 表示遥测日志不由恢复命令处理，须更换来源代，恢复时跳过。
	ChangeEpoch = "CHANGE_EPOCH"
)

// SealedSources 是全部封存的来源。
type SealedSources struct {
	Sources []SealedSource `json:"sources"`
	// Digest 覆盖每条登记、现有流的身份和将要做的处理，没有封存的来源时为空。现有流的末尾随时变化，不计入。
	Digest string `json:"digest,omitzero"`
}

// SealedSource 是一条封存的登记、现有的流和将要做的处理。
type SealedSource struct {
	Stream     string     `json:"stream"`
	Durable    string     `json:"durable"`
	Reason     string     `json:"reason"`
	SealedAt   time.Time  `json:"sealed_at"`
	Registered StreamMark `json:"registered"`
	// Completed 是登记的连续处置位置。
	Completed uint64 `json:"completed"`
	// Current 在流不存在或不需要核对时为空。
	Current *StreamMark `json:"current,omitzero"`
	Action  string      `json:"action"`
	// Note 说明恢复之前还要做什么，或者为什么跳过。
	Note string `json:"note,omitzero"`

	row, now sourceRow
}

// StreamMark 是流的创建时间与末尾序号。
type StreamMark struct {
	Created time.Time `json:"created"`
	Last    uint64    `json:"last"`
}

// Sealed 列出封存的来源，不做修改。
func (s *Sources) Sealed(ctx context.Context) (SealedSources, error) {
	out, _, err := s.survey(ctx)
	return out, err
}

// survey 读取封存的登记，再查询现有的流。查询 NATS 在事务之外，不占用行锁和数据库连接。
// 不存在的流不在返回的映射中。
func (s *Sources) survey(ctx context.Context) (SealedSources, map[sourceKey]*sourceRow, error) {
	var out SealedSources
	err := s.transaction(ctx, func(tx *gorm.DB) (err error) {
		out, err = sealedRows(tx, "")
		return err
	}, db.ReadOnly())
	if err != nil {
		return out, nil, err
	}
	found := make(map[sourceKey]*sourceRow, len(out.Sources))
	for i := range out.Sources {
		src := &out.Sources[i]
		if src.telemetry() {
			continue
		}
		now, err := s.sample(ctx, src.Stream, src.Durable)
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			continue
		}
		if err != nil {
			return out, nil, fmt.Errorf("查询 %s: %w", src.Stream, err)
		}
		found[sourceKey{src.Stream, src.Durable}] = &now
	}
	err = out.judge(found)
	return out, found, err
}

// Recover 恢复封存的来源，返回恢复之前的状态。digest 取自 Sealed，登记或现有流变化后拒绝。
// 没有封存的来源时不做修改，重复执行不会再次登记缺口。
func (s *Sources) Recover(ctx context.Context, digest, operator string) (SealedSources, error) {
	out, found, err := s.survey(ctx)
	if err != nil || len(out.Sources) == 0 {
		return out, err
	}
	err = s.transaction(ctx, func(tx *gorm.DB) (err error) {
		if out, err = sealedRows(tx, " FOR UPDATE"); err != nil || len(out.Sources) == 0 {
			return err
		}
		if err := out.judge(found); err != nil {
			return err
		}
		if out.Digest != digest {
			return errors.New("摘要不符，封存的登记或现有流已经变化，须重新核对")
		}
		return s.unseal(ctx, tx, out, operator)
	})
	return out, err
}

// sealedRows 读取封存的登记。按流名加锁，与遥测日志的归档次序相同。
func sealedRows(tx *gorm.DB, lock string) (SealedSources, error) {
	var rows []*struct {
		StreamName, Durable string
		Progress            sourceRow `gorm:"embedded"`
	}
	err := tx.Raw("SELECT stream_name,durable,"+progressColumns+` FROM rule_source_progress
 WHERE tenant_id=? AND gap_reason IN ? ORDER BY stream_name,durable`+lock,
		audit.PlatformTenantID, []string{sourceReplaced, lossUnknown}).Scan(&rows).Error
	out := SealedSources{Sources: make([]SealedSource, len(rows))}
	for i, r := range rows {
		p := r.Progress
		p.PartitionGapEnd = p.resolve()
		out.Sources[i] = SealedSource{
			Stream: r.StreamName, Durable: r.Durable, Reason: p.GapReason, SealedAt: p.CheckedAt.UTC(),
			Registered: StreamMark{p.StreamSince.UTC(), p.TailSeq}, Completed: p.Completed, row: p,
		}
	}
	return out, err
}

// judge 比较登记与现有的流，得出处理方式与摘要。
func (out *SealedSources) judge(found map[sourceKey]*sourceRow) error {
	if len(out.Sources) == 0 {
		return nil
	}
	sum := sha256.New()
	for i := range out.Sources {
		src := &out.Sources[i]
		src.judge(found[sourceKey{src.Stream, src.Durable}])
		var current time.Time
		if src.Current != nil {
			current = src.Current.Created
		}
		raw, err := json.Marshal([]any{
			src.Stream, src.Durable, src.Reason, src.SealedAt, src.Registered, src.Completed, current, src.Action,
		})
		if err != nil {
			return err
		}
		sum.Write(raw)
	}
	out.Digest = hex.EncodeToString(sum.Sum(nil))
	return nil
}

func (s *SealedSource) telemetry() bool { return strings.HasPrefix(s.Stream, mq.StreamTelemetry+"_") }

func (s *SealedSource) judge(now *sourceRow) {
	if s.telemetry() {
		s.Action, s.Note = ChangeEpoch, "遥测日志不在此恢复，已跳过，须更换来源代"
		return
	}
	if now == nil {
		s.Action, s.Note = RebuildStream, "流不存在，已跳过，须先重建"
		return
	}
	s.now, s.Current = *now, &StreamMark{now.StreamSince, now.TailSeq}
	same := s.row.StreamSince.Equal(now.StreamSince)
	switch {
	case now.unlocated, same && s.Reason == lossUnknown:
		// 代理仍在报告丢失，解除之后下一次巡检会再次封存。
		s.Action, s.Note = RebuildStream, "NATS 仍在报告说不出范围的丢失，已跳过，须先重建该流"
	case same:
		s.Action, s.Note = KeepPosition, "此前连错过 NATS。恢复之前，须先改正地址并重新启动全部 rule-eval"
	default:
		s.Action = ReplaceStream
	}
}

// unseal 更新登记并写审计，跳过不能恢复的来源。现有流的末尾先于界限的时刻读取，此前发布的上报都早于界限。
func (s *Sources) unseal(ctx context.Context, tx *gorm.DB, out SealedSources, operator string) error {
	at := s.Store.now()
	var before, after []any
	for i := range out.Sources {
		src := &out.Sources[i]
		switch src.Action {
		case ChangeEpoch, RebuildStream:
			continue
		default:
		}
		before = append(before, src.summary())
		if err := src.row.recover(src.now, at); err != nil {
			return err
		}
		if err := s.save(tx, src.Stream, src.Durable, &src.row, at); err != nil {
			return err
		}
		after = append(after, src.summary())
	}
	if len(after) == 0 {
		return nil
	}
	old, err := structpb.NewStruct(map[string]any{"sources": before})
	if err != nil {
		return err
	}
	// 操作人来自命令行，没有经过平台认证，只作为记录。
	current, err := structpb.NewStruct(map[string]any{"sources": after, "operator": operator, "digest": out.Digest})
	if err != nil {
		return err
	}
	actor := audit.SystemActor("rule")
	return s.Store.Audit.Record(ctx, tx, audit.Entry{
		TenantID: audit.PlatformTenantID, Entity: "source_progress", Action: "recovered",
		ResourceType: "rule.iot/SourceProgress", ResourceName: "sourceProgress",
		Actor: &actor, Method: "RecoverSources", Old: old, New: current,
	})
}

// summary 是写入审计的进度。序号用十进制字符串，避免转成浮点数后丢失精度。
func (s *SealedSource) summary() map[string]any {
	p := &s.row
	return map[string]any{
		"stream": s.Stream, "durable": s.Durable, "reason": p.GapReason,
		"created":   p.StreamSince.UTC().Format(time.RFC3339Nano),
		"completed": strconv.FormatUint(p.Completed, 10), "last": strconv.FormatUint(p.TailSeq, 10),
		"gap_end": p.PartitionGapEnd.UTC().Format(time.RFC3339Nano),
	}
}
