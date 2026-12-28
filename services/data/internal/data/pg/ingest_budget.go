package pg

import (
	"errors"

	"gorm.io/gorm"
)

var errBudget = errors.New("本轮计划回收请求预算不足")

type allowance struct {
	guard, plan, remaining, used int
}

func (a *allowance) cost(row *gcRow) int {
	switch {
	case row.Intent != 0:
		return a.guard
	case row.PurgedThrough < row.RetiredThrough:
		return a.plan
	case row.RetiredThrough > 0:
		// 一页 INFO 只有发现残留时才执行 PURGE，预留其最坏开销。
		return a.plan + 1
	default:
		return 0
	}
}

// 预留和新关闭意图同事务提交。预算不足即回滚意图。PG 时间在不同持租者之间连续，
// 未知结果、调用超时、进程退出都不会归还已预留的次数。
func (j *Journal) reserve(tx *gorm.DB, p int, a *allowance, row *gcRow) error {
	a.used = a.cost(row)
	if a.used == 0 {
		return nil
	}
	if a.used > a.remaining {
		return errBudget
	}
	const reserve = `WITH instant AS (SELECT clock_timestamp() AS at),
 budget AS (SELECT h.id,ARRAY(SELECT mark FROM unnest(h.maintenance_times) AS mark
   WHERE mark>instant.at-interval '1 second')||array_fill(instant.at,ARRAY[?::int]) AS used
   FROM ingest_health h CROSS JOIN instant WHERE h.source_epoch=? AND h.source_partition=?)
 UPDATE ingest_health h SET maintenance_times=b.used,updated_at=now() FROM budget b
 WHERE h.id=b.id AND cardinality(b.used)<=10 AND NOT h.frozen`
	res := tx.Exec(reserve, a.used, j.Epoch, p)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return errBudget
	}
	return nil
}
