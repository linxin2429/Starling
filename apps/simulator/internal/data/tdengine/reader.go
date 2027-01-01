// Package tdengine 在非生产环境通过 TD-54 受控例外只读访问压测记录。
package tdengine

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// Reader 仅持有专用读账号的查询句柄。
type Reader struct {
	db      *tdx.Reader
	timeout time.Duration
}

// Open 在核对开始时打开查询连接。
func Open(ctx context.Context, cfg tdx.Config, clk clock.Clock) (*Reader, error) {
	db, err := tdx.OpenReader(ctx, cfg, tdx.Deps{Clock: clk})
	if err != nil {
		return nil, err
	}
	return &Reader{db: db, timeout: cfg.ReadTimeout}, nil
}

// Close 等待所有未结束的读取。
func (r *Reader) Close() error { return r.db.Close() }

// Databases 只允许探测标准设备库。
func (*Reader) Databases() []string {
	var names []string
	for _, spec := range tdx.DatabaseSpecs() {
		if spec.Tier != "" {
			names = append(names, spec.Name)
		}
	}
	return names
}

// compact 的输入均来自核对引擎已验证的 UUID，构造器仍校验租户和设备格式。
func compact(id string) string { return strings.ReplaceAll(id, "-", "") }

func ids(values []string) []string {
	out := make([]string, len(values))
	for i, id := range values {
		out[i] = compact(id)
	}
	return out
}

func query(s verify.Series, stable string) *tdx.Query {
	return tdx.NewQuery(s.DB, stable).Tenant(compact(s.Tenant)).
		TimeRange(time.UnixMilli(s.Start), time.UnixMilli(s.End)).
		Where("product_id", tdx.OpEq, compact(s.Product))
}

// 抽样与缺口诊断只读指定子表，同时保留设备、产品和租户条件，避免每个样本扫描十万张子表的元数据。
func deviceQuery(s verify.Series, prefix, id string) *tdx.Query {
	return query(s, prefix+"_"+compact(id)).Devices(compact(id))
}

func read[T any](ctx context.Context, r *Reader, q *tdx.Query, scan func(*sql.Rows) (T, error)) ([]T, error) {
	bounded, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, done, err := tdx.QueryRows(bounded, r.db, q, scan)
	<-done
	switch {
	case errors.Is(err, tdx.ErrTableNotFound):
		return nil, nil
	case errors.Is(err, tdx.ErrDatabaseNotFound):
		return nil, verify.ErrDatabaseMissing
	default:
		return rows, err
	}
}

func table(s verify.Series, kind string) (stable, prefix string, err error) {
	switch kind {
	case "property":
		return "prop_" + compact(s.Product), "p_", nil
	case "event":
		return "event", "ev_", nil
	case "ext":
		return "prop_ext", "px_", nil
	default:
		return "", "", errors.New("未知上行类别")
	}
}

// Counts 按设备与自然分钟统计一个产品的行数。LIMIT 多留一台设备的窗口：每台设备在一个窗口最多一行，
// 结果被截断时也一定包含多余的子表，据此发现归属错误。
func (r *Reader) Counts(ctx context.Context, s verify.Series, kind string) ([]verify.Cell, error) {
	stable, prefix, err := table(s, kind)
	if err != nil {
		return nil, err
	}
	const minute = int64(time.Minute / time.Millisecond)
	windows := int((s.End-1)/minute - s.Start/minute + 1)
	q := query(s, stable).Select(tdx.TbName(), tdx.TimeBucket(time.Minute), tdx.Agg(tdx.AggCount, "")).
		GroupByTbname(time.Minute).Limit((s.Devices + 1) * windows)
	result, err := read(ctx, r, q, func(rows *sql.Rows) (verify.Cell, error) {
		var sub string
		var at time.Time
		var n int64
		if err := rows.Scan(&sub, &at, &n); err != nil {
			return verify.Cell{}, err
		}
		id, ok := strings.CutPrefix(sub, prefix)
		if !ok {
			return verify.Cell{}, errors.New("子表前缀不符")
		}
		device, err := idgen.FromCompact(id)
		return verify.Cell{Device: device.String(), MS: at.UnixMilli(), Rows: n}, err
	})
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, cell := range result {
		seen[cell.Device] = true
	}
	if len(seen) > s.Devices {
		return nil, errors.New("子表分组多于压测设备数")
	}
	return result, nil
}

// Points 按时间升序完整读取一台设备的属性序号。使用单设备时间游标，不做 OFFSET 扫描。
func (r *Reader) Points(ctx context.Context, s verify.Series, id string) ([]verify.Point, error) {
	field, err := tsl.ColumnName("seq", "")
	if err != nil {
		return nil, err
	}
	const limit = 4096
	q := deviceQuery(s, "p", id).Select(tdx.Col("ts"), tdx.Col(field)).
		OrderBy(tdx.OrderAsc).Limit(limit)
	var result []verify.Point
	for {
		rows, err := read(ctx, r, q, func(row *sql.Rows) (verify.Point, error) {
			var ts time.Time
			var n int64
			err := row.Scan(&ts, &n)
			return verify.Point{MS: ts.UnixMilli(), Seq: n}, err
		})
		if err != nil {
			return nil, err
		}
		result = append(result, rows...)
		if len(rows) < limit {
			return result, nil
		}
		q.After(tdx.Cursor{TS: time.UnixMilli(rows[len(rows)-1].MS)})
	}
}

// Traces 在固定追踪库按设备与消息标识定位处理结果，消息标识留空时读取指定窗口周边。
func (r *Reader) Traces(ctx context.Context, s verify.Series, id, message string) ([]verify.Trace, error) {
	s.DB = "iot_trace"
	q := deviceQuery(s, "msg", id).Select(tdx.Col("device_message_id"), tdx.Col("mid"),
		tdx.Col("method"), tdx.Col("code"), tdx.Col("event_count"), tdx.Col("duplicate"), tdx.Col("dropped")).
		OrderByKey(tdx.OrderAsc, "mid").Limit(65536)
	if message != "" {
		q.Where("device_message_id", tdx.OpEq, message)
	}
	return read(ctx, r, q, func(row *sql.Rows) (verify.Trace, error) {
		var v verify.Trace
		var mid string
		var method, key, dropped sql.NullString
		if err := row.Scan(&key, &mid, &method, &v.Code, &v.Events, &v.Duplicate, &dropped); err != nil {
			return v, err
		}
		m, err := idgen.FromCompact(mid)
		v.ID = key.String
		v.Mid = m.String()
		v.Method = method.String
		v.Dropped = dropped.String != ""
		return v, err
	})
}

// Events 核对拆分后每个事件的 mid，允许多查一条用于发现重复。
func (r *Reader) Events(ctx context.Context, s verify.Series, id string, mids []string) (map[string]int, error) {
	q := deviceQuery(s, "ev", id).Select(tdx.Col("mid")).WhereIn("mid", ids(mids)...).Limit(len(mids) + 1)
	list, err := read(ctx, r, q, func(row *sql.Rows) (string, error) {
		var mid string
		if err := row.Scan(&mid); err != nil {
			return "", err
		}
		value, err := idgen.FromCompact(mid)
		return value.String(), err
	})
	if err != nil {
		return nil, err
	}
	values := map[string]int{}
	for _, mid := range list {
		values[mid]++
	}
	return values, nil
}

// EventTimes 读取一台设备在报文时间范围内的全部事件时刻，同一时刻有几行就返回几次。
func (r *Reader) EventTimes(ctx context.Context, s verify.Series, id string) ([]int64, error) {
	q := deviceQuery(s, "ev", id).Select(tdx.Col("ts")).OrderByKey(tdx.OrderAsc, "mid").Limit(segmentLimit)
	return read(ctx, r, q, func(row *sql.Rows) (int64, error) {
		var ts time.Time
		err := row.Scan(&ts)
		return ts.UnixMilli(), err
	})
}

// Archive 按产品和短时间段枚举归档，独立于 ListCommands 的分页和 mid 集合。
func (r *Reader) Archive(ctx context.Context, s verify.Series) ([]verify.Command, error) {
	return readSegments(ctx, s, func(part verify.Series) ([]verify.Command, error) {
		q := query(part, "cmd_log").Select(tdx.Col("ts"), tdx.Col("command_mid"), tdx.Col("device_id"),
			tdx.Col("revision"), tdx.Col("state"), tdx.Col("reply_code"), tdx.Col("error_reason")).
			WhereAnyNotNull("command_mid").Limit(segmentLimit + 1)
		return read(ctx, r, q, scanCommand)
	})
}

func scanCommand(row *sql.Rows) (verify.Command, error) {
	var c verify.Command
	var at time.Time
	var mid, id string
	var reason sql.NullString
	var code sql.NullInt32
	if err := row.Scan(&at, &mid, &id, &c.Revision, &c.State, &code, &reason); err != nil {
		return c, err
	}
	m, err := idgen.FromCompact(mid)
	if err != nil {
		return c, err
	}
	device, err := idgen.FromCompact(id)
	c.CreatedMS = at.UnixMilli()
	c.ID = m.String()
	c.Device = device.String()
	c.ReplyCode = int(code.Int32)
	c.ErrorReason = reason.String
	c.State = strings.ToLower(c.State)
	return c, err
}

// Statuses 在停机验收中核对上下线两类状态，防抖试验只枚举离线记录。
func (r *Reader) Statuses(ctx context.Context, s verify.Series, includeOnline bool) ([]verify.Status, error) {
	return readSegments(ctx, s, func(part verify.Series) ([]verify.Status, error) {
		q := query(part, "status_log").
			Select(tdx.Col("mid"), tdx.Col("device_id"), tdx.Col("state")).Limit(segmentLimit + 1)
		if !includeOnline {
			q.Where("state", tdx.OpEq, "offline")
		}
		return read(ctx, r, q, scanStatus)
	})
}

func scanStatus(row *sql.Rows) (verify.Status, error) {
	var v verify.Status
	var key, id string
	if err := row.Scan(&key, &id, &v.State); err != nil {
		return v, err
	}
	device, err := idgen.FromCompact(id)
	if err != nil {
		return v, err
	}
	mid, err := idgen.FromCompact(key)
	v.Mid = mid.String()
	v.Device = device.String()
	return v, err
}
