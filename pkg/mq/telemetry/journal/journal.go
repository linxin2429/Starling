// Package journal 用 PostgreSQL 保存遥测日志的读者位置、归属与未决。数据服务与规则服务各在自己的库中登记同样的表。
package journal

import (
	"context"
	"database/sql/driver"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

// ReaderUp 建立读者位置与副本两张表，由使用方的迁移执行。
//
//go:embed schema/reader_up.sql
var ReaderUp string

// ReaderDown 撤销 ReaderUp。
//
//go:embed schema/reader_down.sql
var ReaderDown string

// OpenUp 建立未决表，只有转存失败记录的读者需要。
//
//go:embed schema/open_up.sql
var OpenUp string

// OpenDown 撤销 OpenUp。
//
//go:embed schema/open_down.sql
var OpenDown string

// Journal 实现 telemetry.Journal。并发安全。
type Journal struct {
	DB    *db.DB
	Epoch uuid.UUID
}

var _ telemetry.Journal = (*Journal)(nil)

// sequence 还原表中的序号，约束保证它不为负。
func sequence(v int64) uint64 { return uint64(max(v, 0)) }

// ids 以 uuid[] 文本格式写入，避免 ORM 把切片展开成多个参数。
type ids []uuid.UUID

func (ids) GormDataType() string { return "uuid[]" }

func (v ids) Value() (driver.Value, error) {
	parts := make([]string, len(v))
	for i, id := range v {
		parts[i] = id.String()
	}
	return "{" + strings.Join(parts, ",") + "}", nil
}

func (v *ids) Scan(src any) error {
	var raw string
	switch s := src.(type) {
	case string:
		raw = s
	case []byte:
		raw = string(s)
	default:
		return errors.New("journal: uuid 数组格式非法")
	}
	raw = strings.TrimSuffix(strings.TrimPrefix(raw, "{"), "}")
	*v = nil
	if raw == "" {
		return nil
	}
	for part := range strings.SplitSeq(raw, ",") {
		id, err := idgen.Parse(part)
		if err != nil {
			return fmt.Errorf("journal: uuid 数组格式非法: %w", err)
		}
		*v = append(*v, id)
	}
	return nil
}

func (j *Journal) tx(ctx context.Context, fn func(*gorm.DB) error) error {
	return j.DB.InTx(ctx, func(ctx context.Context) error { return fn(j.DB.Conn(ctx)) }, db.TenantOptional())
}

// lease 与 telemetry.LeaseTTL 相同，时间以数据库时钟为准。
const lease = "interval '10 seconds'"

// Beat 登记副本在线，返回在线副本数。
func (j *Journal) Beat(ctx context.Context, reader string, owner uuid.UUID) (int, error) {
	var live int
	err := j.tx(ctx, func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO telemetry_member(id,reader,seen_at) VALUES (?,?,clock_timestamp())
 ON CONFLICT (id) DO UPDATE SET seen_at=clock_timestamp(),updated_at=now()`, owner, reader).Error; err != nil {
			return err
		}
		return tx.Raw(`SELECT count(id) FROM telemetry_member
 WHERE reader=? AND seen_at>clock_timestamp()-`+lease, reader).Scan(&live).Error
	})
	return live, err
}

// Claim 认领一个分区。由他人有效持有时返回 nil。
func (j *Journal) Claim(ctx context.Context, reader string, partition int, owner uuid.UUID) (*telemetry.Claim, error) {
	var claim *telemetry.Claim
	err := j.tx(ctx, func(tx *gorm.DB) error {
		claim = nil
		var row struct {
			DoneSeq, Revision int64
			StreamSince       time.Time
		}
		res := tx.Raw(`UPDATE telemetry_reader SET holder=?,revision=revision+1,renewed_at=clock_timestamp(),
 updated_at=now() WHERE source_epoch=? AND reader=? AND log_partition=?
 AND (holder IS NULL OR holder=? OR renewed_at<=clock_timestamp()-`+lease+`)
 RETURNING done_seq,revision,stream_since`, owner, j.Epoch, reader, partition, owner).Scan(&row)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 1 {
			claim = &telemetry.Claim{
				Reader: reader, Partition: partition, Owner: owner, Revision: row.Revision,
				Position: sequence(row.DoneSeq), StreamSince: row.StreamSince.UTC(),
			}
			return nil
		}
		// 缺少位置记录时不能默认从头或从末尾读。
		var known bool
		if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM telemetry_reader
 WHERE source_epoch=? AND reader=? AND log_partition=?)`, j.Epoch, reader, partition).Scan(&known).Error; err != nil {
			return err
		}
		if !known {
			return telemetry.ErrUnregistered
		}
		return nil
	})
	return claim, err
}

// Commit 在一个事务中核对归属、推进位置、登记未决并续租。
func (j *Journal) Commit(ctx context.Context, c *telemetry.Claim, position uint64, open []telemetry.Open) error {
	if position > math.MaxInt64 {
		return telemetry.ErrLost
	}
	return j.tx(ctx, func(tx *gorm.DB) error {
		res := tx.Exec(`UPDATE telemetry_reader SET done_seq=?,renewed_at=clock_timestamp(),updated_at=now()
 WHERE source_epoch=? AND reader=? AND log_partition=? AND holder=? AND revision=? AND done_seq<=?`,
			position, j.Epoch, c.Reader, c.Partition, c.Owner, c.Revision, position)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return telemetry.ErrFenced
		}
		for i := range open {
			o := &open[i]
			if o.Frame == 0 || o.Frame > position {
				return fmt.Errorf("journal: 未决 %d 超出位置 %d", o.Frame, position)
			}
			// 重试可能已经开始或完成。开始过的转为未决，已有结论的保持关闭。
			if err := tx.Exec(`INSERT INTO telemetry_open
 (id,source_epoch,reader,log_partition,frame_seq,state,retry_seq,tenants)
 VALUES (?,?,?,?,?,'open',?,?::uuid[])
 ON CONFLICT (source_epoch,reader,log_partition,frame_seq) DO UPDATE SET state='open',
 retry_seq=EXCLUDED.retry_seq,tenants=EXCLUDED.tenants,updated_at=now()
 WHERE telemetry_open.state='trying'`, idgen.New(), j.Epoch, c.Reader, c.Partition, o.Frame,
				o.RetrySeq, ids(o.Tenants)).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// Release 让出分区。归属已变化时没有副作用。
func (j *Journal) Release(ctx context.Context, c *telemetry.Claim) error {
	return j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Exec(`UPDATE telemetry_reader SET holder=NULL,renewed_at=NULL,updated_at=now()
 WHERE source_epoch=? AND reader=? AND log_partition=? AND holder=? AND revision=?`,
			j.Epoch, c.Reader, c.Partition, c.Owner, c.Revision).Error
	})
}

// Begin 把尝试次数加一并返回当前状态。
func (j *Journal) Begin(ctx context.Context, r telemetry.Record) (telemetry.Attempt, error) {
	var a telemetry.Attempt
	err := j.tx(ctx, func(tx *gorm.DB) error {
		var row struct {
			Attempts int
			State    string
		}
		if err := tx.Raw(`INSERT INTO telemetry_open(id,source_epoch,reader,log_partition,frame_seq,state,attempts)
 VALUES (?,?,?,?,?,'trying',1) ON CONFLICT (source_epoch,reader,log_partition,frame_seq)
 DO UPDATE SET attempts=telemetry_open.attempts+1,updated_at=now() RETURNING attempts,state`,
			idgen.New(), j.Epoch, r.Reader, r.Partition, r.Frame).Scan(&row).Error; err != nil {
			return err
		}
		a = telemetry.Attempt{Count: row.Attempts, Closed: row.State == "closed"}
		return nil
	})
	return a, err
}

// Refund 归还一次计数。
func (j *Journal) Refund(ctx context.Context, r telemetry.Record) error {
	return j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Exec(`UPDATE telemetry_open SET attempts=GREATEST(attempts-1,0),updated_at=now()
 WHERE source_epoch=? AND reader=? AND log_partition=? AND frame_seq=? AND state<>'closed'`,
			j.Epoch, r.Reader, r.Partition, r.Frame).Error
	})
}

// Close 关闭未决并留下标记。
func (j *Journal) Close(ctx context.Context, r telemetry.Record) error {
	return j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Exec(`INSERT INTO telemetry_open(id,source_epoch,reader,log_partition,frame_seq,state)
 VALUES (?,?,?,?,?,'closed') ON CONFLICT (source_epoch,reader,log_partition,frame_seq)
 DO UPDATE SET state='closed',updated_at=now()`, idgen.New(), j.Epoch, r.Reader, r.Partition, r.Frame).Error
	})
}

// Unresolved 返回一个分区的未决数。
func (j *Journal) Unresolved(ctx context.Context, reader string, partition int) (int, error) {
	var n int
	err := j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT count(id) FROM telemetry_open WHERE source_epoch=? AND reader=?
 AND log_partition=? AND state='open'`, j.Epoch, reader, partition).Scan(&n).Error
	})
	return n, err
}

// Position 返回读者已提交的位置。不转存的读者没有未决，位置以内的帧都有结论。
func (j *Journal) Position(ctx context.Context, reader string, partition int) (uint64, error) {
	var seq int64
	err := j.tx(ctx, func(tx *gorm.DB) error {
		res := tx.Raw(`SELECT done_seq FROM telemetry_reader WHERE source_epoch=? AND reader=? AND log_partition=?`,
			j.Epoch, reader, partition).Scan(&seq)
		if res.Error == nil && res.RowsAffected != 1 {
			return telemetry.ErrUnregistered
		}
		return res.Error
	})
	return sequence(seq), err
}

// Settled 返回读者在一个分区上可以证明完成的位置：已连续处理，且没有未决。
// 位置与未决必须在同一条语句中读取。分两次读时，读者可能恰好在中间登记未决并推进位置。
func (j *Journal) Settled(ctx context.Context, reader string, partition int) (uint64, error) {
	var seq int64
	err := j.tx(ctx, func(tx *gorm.DB) error {
		res := tx.Raw(SettledSQL+` WHERE r.source_epoch=? AND r.reader=? AND r.log_partition=?`,
			j.Epoch, reader, partition).Scan(&seq)
		if res.Error == nil && res.RowsAffected != 1 {
			return telemetry.ErrUnregistered
		}
		return res.Error
	})
	return sequence(seq), err
}

// SettledSQL 计算可以证明完成的位置，表别名为 r。
const SettledSQL = `SELECT LEAST(r.done_seq,COALESCE((SELECT min(o.frame_seq)-1 FROM telemetry_open o
 WHERE o.source_epoch=r.source_epoch AND o.reader=r.reader AND o.log_partition=r.log_partition
 AND o.state='open'),r.done_seq)) AS settled FROM telemetry_reader r`

// Strays 返回长时间没有结论的未决。
func (j *Journal) Strays(
	ctx context.Context, reader string, age time.Duration, limit int,
) ([]telemetry.Stray, error) {
	var out []telemetry.Stray
	err := j.tx(ctx, func(tx *gorm.DB) error {
		var rows []struct {
			LogPartition       int
			FrameSeq, RetrySeq int64
			Tenants            ids
		}
		if err := tx.Raw(`SELECT log_partition,frame_seq,retry_seq,tenants FROM telemetry_open
 WHERE source_epoch=? AND reader=? AND state='open' AND created_at<clock_timestamp()-?::bigint*interval '1 second'
 ORDER BY created_at LIMIT ?`, j.Epoch, reader, int64(age.Seconds()), limit).Scan(&rows).Error; err != nil {
			return err
		}
		out = make([]telemetry.Stray, len(rows))
		for i, row := range rows {
			out[i] = telemetry.Stray{
				Record: telemetry.Record{Reader: reader, Partition: row.LogPartition, Frame: sequence(row.FrameSeq)},
				Open: telemetry.Open{
					Frame: sequence(row.FrameSeq), RetrySeq: sequence(row.RetrySeq), Tenants: row.Tenants,
				},
			}
		}
		return nil
	})
	return out, err
}

// Sweep 删除过期的标记。每次限量，避免长事务。
func (j *Journal) Sweep(ctx context.Context, reader string, age time.Duration) error {
	return j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Exec(`DELETE FROM telemetry_open WHERE id IN (SELECT id FROM telemetry_open
 WHERE state<>'open' AND reader=? AND updated_at<clock_timestamp()-?::bigint*interval '1 second' LIMIT 1000)`,
			reader, int64(age.Seconds())).Error
	})
}

// Forget 删除长期离线的副本登记。
func (j *Journal) Forget(ctx context.Context, reader string) error {
	return j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Exec(`DELETE FROM telemetry_member WHERE reader=?
 AND seen_at<clock_timestamp()-interval '1 hour'`, reader).Error
	})
}

// Opened 返回未决数和最早的登记时间。
func (j *Journal) Opened(ctx context.Context, reader string) (int64, time.Time, error) {
	var row struct {
		Count  int64
		Oldest *time.Time
	}
	err := j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT count(id) AS count,min(created_at) AS oldest FROM telemetry_open
 WHERE source_epoch=? AND reader=? AND state='open'`, j.Epoch, reader).Scan(&row).Error
	})
	if err != nil || row.Oldest == nil {
		return row.Count, time.Time{}, err
	}
	return row.Count, row.Oldest.UTC(), nil
}

// Register 登记一个读者的起点。已登记且身份相同时没有副作用，身份不同说明日志被重建，返回错误。
func Register(tx *gorm.DB, epoch uuid.UUID, reader string, partition int, since time.Time, start uint64) error {
	since = since.UTC().Truncate(time.Microsecond)
	if err := tx.Exec(`INSERT INTO telemetry_reader
 (id,source_epoch,reader,log_partition,stream_since,start_seq,done_seq)
 VALUES (?,?,?,?,?,?,?) ON CONFLICT (source_epoch,reader,log_partition) DO NOTHING`,
		idgen.New(), epoch, reader, partition, since, start, start).Error; err != nil {
		return err
	}
	var same bool
	if err := tx.Raw(`SELECT stream_since=? FROM telemetry_reader
 WHERE source_epoch=? AND reader=? AND log_partition=?`,
		since, epoch, reader, partition).Scan(&same).Error; err != nil {
		return err
	}
	if !same {
		return fmt.Errorf("%w: 读者 %s 分区 %d 登记的日志已重建", telemetry.ErrLost, reader, partition)
	}
	return nil
}
