// Package device 记录重连场景中设备服务的数据库、连接池与北向接口指标（device 设计第 12 节）。
package device

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// pgSnapshot 只读取监控视图与关系大小，不扫描业务表。WAL 为集群级，其他数据限定到 iot_device。
type pgSnapshot struct {
	AtMS             int64   `json:"at_ms"`
	DeviceAppCommits int64   `json:"device_app_commits"`
	CommitTotalMS    float64 `json:"commit_total_ms"`
	WALBytes         int64   `json:"cluster_wal_bytes"`
	TableBytes       int64   `json:"connectivity_table_bytes"`
	IndexBytes       int64   `json:"connectivity_index_bytes"`
	Connections      int64   `json:"connections"`
}

type postgresReport struct {
	Before            pgSnapshot `json:"before"`
	After             pgSnapshot `json:"after"`
	MeanCommitMS      float64    `json:"mean_commit_ms"`
	WALBytesPerSecond float64    `json:"cluster_wal_bytes_per_second"`
}

// pg_stat_statements 按角色区分查询，COMMIT 时延只计设备服务应用账号。监控账号需要 pg_monitor
// 与 public 的 USAGE，读取应用表、修改会话外配置都不在观测权限内。
const snapshotSQL = `WITH commits AS (
  SELECT COALESCE(sum(s.calls), 0)::bigint AS calls,
         COALESCE(sum(s.total_exec_time), 0)::double precision AS total_ms
  FROM public.pg_stat_statements AS s
  JOIN pg_catalog.pg_database AS d ON d.oid = s.dbid
  JOIN pg_catalog.pg_roles AS r ON r.oid = s.userid
  WHERE d.datname = current_database() AND r.rolname = 'device_app'
        AND upper(btrim(s.query, ' ;')) = 'COMMIT'
)
SELECT floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint,
       commits.calls, commits.total_ms, w.wal_bytes::bigint,
       pg_table_size(c.oid), pg_indexes_size(c.oid),
       (SELECT count(*) FROM pg_catalog.pg_stat_activity
        WHERE datname = current_database() AND backend_type = 'client backend')
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
CROSS JOIN pg_catalog.pg_stat_wal AS w
CROSS JOIN commits
WHERE n.nspname = 'public' AND c.relname = 'device_connectivity' AND current_database() = 'iot_device'`

func snapshot(ctx context.Context, conn *pgx.Conn) (pgSnapshot, error) {
	var s pgSnapshot
	err := conn.QueryRow(ctx, snapshotSQL).Scan(&s.AtMS, &s.DeviceAppCommits, &s.CommitTotalMS, &s.WALBytes,
		&s.TableBytes, &s.IndexBytes, &s.Connections)
	if err != nil {
		return pgSnapshot{}, fmt.Errorf("读取设备数据库监控视图: %w", err)
	}
	return s, nil
}

func (p *postgresReport) calculate() error {
	commits := p.After.DeviceAppCommits - p.Before.DeviceAppCommits
	elapsed := p.After.AtMS - p.Before.AtMS
	if elapsed <= 0 || p.After.WALBytes < p.Before.WALBytes || p.After.CommitTotalMS < p.Before.CommitTotalMS {
		return errors.New("数据库观测窗口为空或统计量发生重置")
	}
	p.WALBytesPerSecond = 1000 * float64(p.After.WALBytes-p.Before.WALBytes) / float64(elapsed)
	if commits <= 0 {
		return errors.New("未观测到 device_app 提交，需核实实际流量与 pg_stat_statements.track_utility")
	}
	p.MeanCommitMS = (p.After.CommitTotalMS - p.Before.CommitTotalMS) / float64(commits)
	return nil
}
