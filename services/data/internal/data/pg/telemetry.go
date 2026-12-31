package pg

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// errLayout 表示取样之后来源代新登记了遥测日志。它不是身份变化，下一轮按新布局重新取样。
var errLayout = errors.New("来源布局已变化，下一轮重新取样")

// sourceStreams 返回截点向量第 n 个分量对应的来源流与目标流。前 P 个是 UPLINK 与 EVENTS，后 P 个是两级遥测日志。
func sourceStreams(n, partitions int) (source, target string) {
	if n < partitions {
		return mq.PartitionStreamName(mq.StreamUplink, n), mq.PartitionStreamName(mq.StreamEvents, n)
	}
	n -= partitions
	return mq.PartitionStreamName(mq.StreamTelemetryRaw, n), mq.PartitionStreamName(mq.StreamTelemetry, n)
}

func telemetryStream(name string) bool {
	_, _, ok := mq.ParseTelemetryStream(name)
	return ok
}

// layoutChange 区分登记遥测日志与来源身份变化。
func (j *Journal) layoutChange(rows int, s *coverage.Sample) error {
	if rows == 4*j.Partitions+1 && len(s.Processed) == 0 {
		return errLayout
	}
	return coverage.ErrIdentity
}

// processedStreams 按原始日志的流名索引处理器的来源位置。
func processedStreams(s *coverage.Sample) map[string]int64 {
	out := make(map[string]int64, len(s.Processed))
	for p, n := range s.Processed {
		out[mq.PartitionStreamName(mq.StreamTelemetryRaw, p)] = n
	}
	return out
}

const saveProcessed = `UPDATE ingest_progress SET contiguous_seq=?,updated_at=now()
 WHERE source_epoch=? AND stream=? AND frozen_reason IS NULL`

// settledPosition 是一个读者在一个分区上可以证明完成的位置，外层别名 p 提供来源代。
const settledPosition = journal.SettledSQL + ` WHERE r.source_epoch=p.source_epoch AND r.reader=? AND r.log_partition=?`

// settleLogs 用一条语句从时序写入者的位置与未决算出标准化日志的连续前缀。
// 分两次读取时，读者可能恰好在中间登记未决并推进位置，窗口会提前就绪。
const settleLogs = `UPDATE ingest_progress p SET contiguous_seq=q.settled,updated_at=now() FROM (
 SELECT t.id,(` + journal.SettledSQL + ` WHERE r.source_epoch=t.source_epoch AND r.reader=?
 AND 'TELEMETRY_'||r.log_partition=t.stream) AS settled FROM ingest_progress t WHERE t.source_epoch=?) q
 WHERE q.id=p.id AND q.settled>p.contiguous_seq AND p.frozen_reason IS NULL`

func logged(tx *gorm.DB, epoch uuid.UUID, partitions int) (bool, error) {
	var n int
	const query = `SELECT count(id) FROM ingest_progress WHERE source_epoch=? AND stream LIKE 'TELEMETRY%'`
	if err := tx.Raw(query, epoch).Scan(&n).Error; err != nil {
		return false, err
	}
	if n != 0 && n != 2*partitions {
		return false, coverage.ErrIdentity
	}
	return n != 0, nil
}

// Logged 返回当前来源代是否已登记遥测日志。
func (j *Journal) Logged(ctx context.Context) (bool, error) {
	var ok bool
	err := j.transaction(ctx, func(tx *gorm.DB) (err error) {
		ok, err = logged(tx, j.Epoch, j.Partitions)
		return err
	})
	return ok, err
}

// LogStreams 是一个分区两级日志的创建时间，登记后用于发现同名重建。
type LogStreams struct{ Raw, Standard time.Time }

// RegisterLogs 在一个事务中登记两级日志和两个读者的起点，都为 0。只登记一部分时，
// 窗口会缺少新来源的截点，或读者找不到起点。调用方须先确认日志为空，或已经登记过。
func (j *Journal) RegisterLogs(ctx context.Context, lease int64, logs []LogStreams) error {
	if len(logs) != j.Partitions || mq.CheckTelemetryPartitions(len(logs)) != nil {
		return coverage.ErrEvidence
	}
	return j.leased(ctx, lease, func(tx *gorm.DB) error {
		if _, err := logged(tx, j.Epoch, j.Partitions); err != nil {
			return err
		}
		for p, created := range logs {
			raw, standard := sourceStreams(j.Partitions+p, j.Partitions)
			for _, pos := range []proof.Position{
				{Name: raw, CreatedAt: created.Raw}, {Name: standard, CreatedAt: created.Standard},
			} {
				if err := j.initStream(tx, pos); err != nil {
					return err
				}
			}
			for _, reader := range []string{telemetry.ReaderTimeseries, telemetry.ReaderLatest} {
				if err := journal.Register(tx, j.Epoch, reader, p, created.Standard, 0); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// MarkWritten 登记中断之后已有真实记录写入时序库。遥测日志不逐条确认 EVENTS 序号，由写入方单独登记。
func (j *Journal) MarkWritten(ctx context.Context) error {
	return j.transaction(ctx, func(tx *gorm.DB) error { return j.confirmWrite(tx, true) })
}

// Repaired 在死信重放写成功后，把永久缺口改为可以自动核实的写入缺口。
// 之后仍要等固定检查点覆盖该帧才结案，已结案或已确认损失的缺口不受影响。
func (e Evidence) Repaired(ctx context.Context, tenant, incident uuid.UUID) error {
	return e.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const update = `UPDATE coverage_gap SET cause='write',updated_at=clock_timestamp(),updated_by='system:data'
 WHERE tenant_id=? AND incident_id=? AND state='open' AND cause='missing' AND repair_seq IS NULL`
		return tx.Exec(update, tenant, incident).Error
	})
}
