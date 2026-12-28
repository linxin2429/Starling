package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Verify 对同一 guard 下一个有序批次做跨 subject 条件写。每次重新开始发布前必须重做。
// 本轮没有明确确认时禁止改查旧校验槽或重用本轮选中的结果，应从 ReadGuard 开始恢复。
func (s *Store) Verify(ctx context.Context, g Guard, slot int, plans []Plan) error {
	n := len(plans)
	if !g.valid() || slot < 0 || slot >= mq.ProcGuardSlots || n < 1 || n > 512 {
		return ErrInvalid
	}
	key, err := GuardSubject(g.Epoch, g.Partition)
	if err != nil {
		return err
	}
	sum, err := verifyDigest(g, plans)
	if err != nil {
		return err
	}
	if _, err = s.guardStream(ctx, g.Epoch); err != nil {
		return err
	}
	id := s.ids.New().String()
	if !validID(id) {
		return ErrInvalid
	}
	body, err := marshal(&eventv1.IngestVerification{
		FormatVersion: formatVersion, BatchId: id, GuardSeq: g.GuardSeq, ItemCount: int32(n), Digest: sum[:],
	})
	if err != nil {
		return err
	}
	subject := strings.TrimSuffix(key, "guard") + "verify." + strconv.Itoa(slot)
	_, err = s.compareWrite(ctx, mq.StreamProcGuard, subject, key, g.GuardSeq, body)
	if err != nil {
		return fmt.Errorf("ingest: 验证计划批次: %w", err)
	}
	return nil
}

// verifyDigest 的每项编码为大端 8 字节源序号、阶段及 0 字节分隔符、32 字节规范化结果摘要。
func verifyDigest(g Guard, plans []Plan) ([sha256.Size]byte, error) {
	b := make([]byte, 0, len(plans)*48)
	total := 0
	for i := range plans {
		p := &plans[i]
		if p.key.guard != g || p.Sequence <= 0 || p.Sequence != p.key.seq || p.Phase != p.key.phase ||
			p.Digest != p.selected || sha256.Sum256(p.Data) != p.selected {
			return [sha256.Size]byte{}, fmt.Errorf("%w: 未选中、跨边界或内容已改变", ErrInvalid)
		}
		total += len(p.Data)
		if total > 8<<20 && len(plans) > 1 {
			return [sha256.Size]byte{}, fmt.Errorf("%w: 校验批次大于 8 MiB", ErrInvalid)
		}
		b = binary.BigEndian.AppendUint64(b, uint64(p.Sequence))
		b = append(b, p.Phase...)
		b = append(b, 0)
		b = append(b, p.Digest[:]...)
	}
	return sha256.Sum256(b), nil
}
