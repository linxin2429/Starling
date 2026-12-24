package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/linxin2429/Starling/pkg/clock"
)

// 只读采样固定在本机隔离项目。跨租户的容量读数仅含系统统计或物理行数，不导出业务明细。
type postgres struct {
	command *pgx.Conn
	iam     *pgx.Conn
}

func localAddress(key, defaultPort string) (string, error) {
	value := os.Getenv(key)
	if value == "" {
		value = defaultPort
	}
	port, err := strconv.ParseUint(value, 10, 16)
	if err != nil || port == 0 {
		return "", fmt.Errorf("%s 端口无效", key)
	}
	return net.JoinHostPort("127.0.0.1", value), nil
}

func readOnly(ctx context.Context, db string) (*pgx.Conn, error) {
	addr, err := localAddress("IOT_PG_PORT", "5432")
	if err != nil {
		return nil, err
	}
	cfg, err := pgx.ParseConfig("postgres://postgres@" + addr + "/" + db + "?sslmode=disable")
	if err != nil {
		return nil, errors.New("PG 统计连接配置错误")
	}
	cfg.Password = os.Getenv("IOT_PG_SUPERUSER_PASSWORD")
	cfg.ConnectTimeout = 5 * time.Second
	cfg.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.RuntimeParams["statement_timeout"] = "60s"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("无法建立 %s 的只读采样连接", db)
	}
	return conn, nil
}

func openPG(ctx context.Context) (postgres, error) {
	command, err := readOnly(ctx, "iot_command")
	if err != nil {
		return postgres{}, err
	}
	iam, err := readOnly(ctx, "iot_iam")
	if err != nil {
		return postgres{}, errors.Join(err, command.Close(ctx))
	}
	return postgres{command, iam}, nil
}

func (p postgres) close(ctx context.Context) error {
	return errors.Join(p.command.Close(ctx), p.iam.Close(ctx))
}

const writesSQL = `
WITH activity AS (
 SELECT s.n_tup_ins AS inserted, s.n_tup_upd AS updated
 FROM pg_partition_tree('command') p JOIN pg_stat_user_tables s ON s.relid=p.relid WHERE p.isleaf
)
SELECT (SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()),
       (SELECT sum(inserted) FROM activity), (SELECT sum(updated) FROM activity),
       (SELECT n_tup_ins FROM pg_stat_user_tables WHERE relid='mq_outbox'::regclass)`

type counters struct {
	commits, inserted, updated, outbox int64
	at                                 time.Time
}

type throughput struct {
	Phase    string  `json:"phase"`
	Commits  float64 `json:"db_commits_per_second"`
	Inserted float64 `json:"command_inserts_per_second"`
	Updated  float64 `json:"command_updates_per_second"`
	Outbox   float64 `json:"outbox_inserts_per_second"`
}

func (p postgres) writes(ctx context.Context, clk clock.Clock) (counters, error) {
	var x counters
	err := p.command.QueryRow(ctx, writesSQL).Scan(&x.commits, &x.inserted, &x.updated, &x.outbox)
	x.at = clk.Now()
	return x, err
}

func (x counters) rate(phase string, prev counters) (throughput, error) {
	seconds := x.at.Sub(prev.at).Seconds()
	if seconds <= 0 || x.commits < prev.commits || x.inserted < prev.inserted ||
		x.updated < prev.updated || x.outbox < prev.outbox {
		return throughput{}, errors.New("PG 统计被重置或时间窗无效")
	}
	return throughput{
		Phase:   phase,
		Commits: float64(x.commits-prev.commits) / seconds, Inserted: float64(x.inserted-prev.inserted) / seconds,
		Updated: float64(x.updated-prev.updated) / seconds, Outbox: float64(x.outbox-prev.outbox) / seconds,
	}, nil
}

// 每一阶段各自取前后快照，留一秒让数据库后台统计合并，不把相邻阶段的空闲时间计入分母。
func (p postgres) rates(ctx context.Context, clk clock.Clock, stages []stage) ([]throughput, error) {
	rates := make([]throughput, 0, len(stages))
	for _, s := range stages {
		if err := waitUntil(ctx, clk, s.Start.Add(time.Second)); err != nil {
			return nil, err
		}
		prev, err := p.writes(ctx, clk)
		if err != nil {
			return nil, err
		}
		if err := waitUntil(ctx, clk, s.end().Add(time.Second)); err != nil {
			return nil, err
		}
		current, err := p.writes(ctx, clk)
		if err != nil {
			return nil, err
		}
		rate, err := current.rate(s.Name, prev)
		if err != nil {
			return nil, err
		}
		rates = append(rates, rate)
	}
	return rates, nil
}

const auditSQL = `
SELECT (SELECT count(*) FROM audit_log),
       (SELECT sum(pg_total_relation_size(relid)) FROM pg_partition_tree('audit_log') WHERE isleaf)`

type size struct{ rows, bytes int64 }

func (p postgres) size(ctx context.Context) (size, error) {
	var s size
	err := p.iam.QueryRow(ctx, auditSQL).Scan(&s.rows, &s.bytes)
	return s, err
}

type auditVolume struct {
	Records        int64   `json:"records"`
	Bytes          int64   `json:"bytes_including_indexes"`
	Average        float64 `json:"average_bytes,omitempty"`
	Daily          float64 `json:"daily_bytes_at_10_per_second,omitempty"`
	Annual         float64 `json:"annual_bytes_at_10_per_second,omitempty"`
	CombinedDaily  float64 `json:"combined_daily_bytes_at_15_per_second,omitempty"`
	CombinedAnnual float64 `json:"combined_annual_bytes_at_15_per_second,omitempty"`
	Ratio          float64 `json:"ratio_to_1500_bytes_per_record,omitempty"`
}

func (s size) growth(before size) (auditVolume, error) {
	v := auditVolume{Records: s.rows - before.rows, Bytes: s.bytes - before.bytes}
	if v.Records <= 0 || v.Bytes <= 0 {
		return v, errors.New("审计新增量不足以折算容量")
	}
	v.Average = float64(v.Bytes) / float64(v.Records)
	v.Daily = v.Average * 10 * 86400
	v.Annual = 365 * v.Daily
	v.CombinedDaily = v.Average * 15 * 86400
	v.CombinedAnnual = 365 * v.CombinedDaily
	v.Ratio = v.Average / 1500
	return v, nil
}

type records struct {
	Total          int `json:"total"`
	Successful     int `json:"successful"`
	Timeout        int `json:"timeout_with_late_reply"`
	Audited        int `json:"audited"`
	RepeatedAudits int `json:"repeated_audits"`
}

const terminalSQL = `
SELECT count(*),
       count(*) FILTER (WHERE state='succeeded' AND reply_code=200 AND method<>'thing.service.count'),
       count(*) FILTER (WHERE state='timeout' AND reply_code=200 AND method='thing.service.count')
FROM command WHERE tenant_id::text=ANY($1::text[]) AND product_id::text=ANY($2::text[]) AND created_at >= $3`

func (p postgres) totals(ctx context.Context, d *devices, start time.Time) (records, error) {
	var rec records
	err := p.command.QueryRow(ctx, terminalSQL, d.tenants, d.products, start).
		Scan(&rec.Total, &rec.Successful, &rec.Timeout)
	if err != nil {
		return rec, err
	}
	const sql = `SELECT count(*), count(*)-count(DISTINCT resource_name)
                 FROM audit_log WHERE source='command' AND resource_type='command.iot/Command' AND action='created'
                 AND tenant_id::text=ANY($1::text[]) AND created_at >= $2`
	err = p.iam.QueryRow(ctx, sql, d.tenants, start).Scan(&rec.Audited, &rec.RepeatedAudits)
	return rec, err
}
