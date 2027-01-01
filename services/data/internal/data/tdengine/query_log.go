package tdengine

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func logTable(kind query.Kind) (stable, prefix string) {
	switch kind {
	case query.EventLog:
		return schema.Events, "ev_"
	case query.StatusLog:
		return schema.Status, "st_"
	case query.MessageLog:
		return schema.Messages, "msg_"
	case query.ConnectionLog:
		return schema.Connections, "conn_"
	case query.CommandLog:
		return schema.Commands, "cmd_"
	case query.DeviceLog:
		return schema.DeviceLogs, "dlog_"
	case query.JobLog:
		return schema.JobLogs, "job_"
	case query.OTALog:
		return schema.OtaLogs, "ota_"
	default:
		return "", ""
	}
}

// Logs 对已验证的设备直接查询子表，按 mid 定位时只取键与派生计数。
func (q Queries) Logs(ctx context.Context, r query.LogRead, p query.Pending) ([]query.Entry, error) {
	table, prefix := logTable(r.Kind)
	if table == "" || !r.Scoped() {
		return nil, biz.ErrPermissionDenied
	}
	cols := schema.Fixed(table)
	target := schema.Target{Database: r.Database.Name, Stable: table}
	if r.Kind.DeviceArchive() {
		window, err := q.scoped(target).archiveWindow(ctx, r, prefix, p)
		if err != nil || window.Start.IsZero() {
			return nil, q.failure(ctx, err)
		}
		r.Range = window
	}
	stmt := tdx.NewQuery(r.Database.Name, table).Tenant(idgen.Compact(r.TenantID))
	if r.DeviceID != uuid.Nil {
		stmt = deviceQuery(ctx, target, prefix, r.TenantID, r.DeviceID)
	} else if ids := r.VisibleDevices(); len(ids) > 0 {
		values := make([]string, len(ids))
		for i, id := range ids {
			values[i] = idgen.Compact(id)
		}
		stmt.Devices(values...)
	}
	order := selectLog(stmt, cols[2:], r)
	filterLogs(stmt, r.Filter)
	withPage(stmt, r.Page, order)
	rows, err := q.scoped(target).read(ctx, stmt, p, func(rows *sql.Rows) (query.Entry, error) {
		return scanLog(rows, r)
	})
	return rows, q.failure(ctx, err)
}

// selectLog 选出记录键与所需的列，返回同一时刻的排序列。
func selectLog(stmt *tdx.Query, cols []schema.Column, r query.LogRead) (order string) {
	id, order := logKeys(r.Kind)
	stmt.Select(tdx.Col("ts"), tdx.Col(id), tdx.Col("device_id"))
	if r.Kind == query.CommandLog {
		// 旧版写入的行没有指令 ID，无法归并修订。
		stmt.WhereAnyNotNull(id)
	}
	for _, col := range cols {
		if col.Name == id || r.KeysOnly && col.Name != "event_count" {
			continue
		}
		if r.Kind == query.StatusLog && (col.Name == "node" || col.Name == "remote_addr") {
			continue
		}
		stmt.Select(tdx.Col(col.Name))
	}
	return order
}

// logKeys 返回记录 ID 所在的列和同一时刻的排序列。指令的每个修订各占一行，以指令 ID 对外，
// 时刻相同时先返回最新的修订。
func logKeys(kind query.Kind) (id, order string) {
	if kind == query.CommandLog {
		return "command_mid", "revision"
	}
	return "mid", "mid"
}

// TDengine 对 (ts, mid) 排序会读取整个时间范围的正文。先只沿时间索引取本页的边界，
// 再对边界内的记录做复合排序。游标所在毫秒可能还有未返回的行，必须整毫秒保留。
func (q Queries) archiveWindow(
	ctx context.Context, r query.LogRead, prefix string, p query.Pending,
) (query.Range, error) {
	stmt := deviceQuery(ctx, q.target, prefix, r.TenantID, r.DeviceID).Select(tdx.Col("ts"))
	filterLogs(stmt, r.Filter)
	page := r.Page
	page.After.MID = uuid.Nil
	withPage(stmt, page, "")
	times, err := q.read(ctx, stmt, p, func(rows *sql.Rows) (time.Time, error) {
		var at time.Time
		err := rows.Scan(&at)
		return at, err
	})
	if err != nil {
		return query.Range{}, err
	}
	if len(times) == 0 {
		if page.After.TS.IsZero() {
			return query.Range{}, nil
		}
		return query.Range{Start: page.After.TS, End: page.After.TS.Add(time.Millisecond)}, nil
	}
	first, last := times[0], times[len(times)-1]
	if !page.After.TS.IsZero() {
		first = page.After.TS
	}
	if !page.Ascending {
		first, last = last, first
	}
	return query.Range{Start: first, End: last.Add(time.Millisecond)}, nil
}

func filterLogs(stmt *tdx.Query, f query.Filter) {
	if f.EventID != "" {
		stmt.Where("event_id", tdx.OpEq, f.EventID)
	}
	if f.Level != "" {
		if f.Kind == query.DeviceLog {
			stmt.Where("level", tdx.OpEq, f.Level)
		} else {
			stmt.Where("event_type", tdx.OpEq, f.Level)
		}
	}
	if f.Module != "" {
		stmt.Where("module", tdx.OpEq, f.Module)
	}
	if f.Code != "" {
		stmt.Where("code", tdx.OpEq, f.Code)
	}
	if f.JobID != uuid.Nil {
		stmt.Where("job_id", tdx.OpEq, idgen.Compact(f.JobID))
	}
	if f.FailedOnly {
		stmt.Where("code", tdx.OpNe, 200)
	}
	if f.Method != "" {
		stmt.Where("method", tdx.OpEq, f.Method)
	}
	if f.MessageID != "" {
		stmt.Where("device_message_id", tdx.OpEq, f.MessageID)
	}
	if f.Prefix != uuid.Nil {
		prefix := idgen.Compact(f.Prefix)[:12]
		stmt.Where("mid", tdx.OpGe, prefix+strings.Repeat("0", 20)).
			Where("mid", tdx.OpLe, prefix+strings.Repeat("f", 20))
	}
	if len(f.MIDs) > 0 {
		values := make([]string, len(f.MIDs))
		for i, mid := range f.MIDs {
			values[i] = idgen.Compact(mid)
		}
		id, _ := logKeys(f.Kind)
		stmt.WhereIn(id, values...)
	}
}

func scanLog(rows *sql.Rows, r query.LogRead) (query.Entry, error) {
	var mid, device string
	e := query.Entry{Kind: r.Kind}
	args := []any{&e.TS, &mid, &device}
	var latency, keepalive int64
	var dropped sql.NullString
	if r.KeysOnly {
		if r.Kind == query.MessageLog {
			e.Message = &query.Message{}
			args = append(args, &e.Message.EventCount)
		}
	} else {
		args = logDestinations(&e, args, &latency, &keepalive, &dropped)
	}
	if err := rows.Scan(args...); err != nil {
		return e, fmt.Errorf("读取流水: %w", err)
	}
	var err error
	e.TS = e.TS.UTC()
	e.MID, err = idgen.FromCompact(mid)
	if err != nil {
		return e, err
	}
	e.DeviceID, err = logDevice(device, r)
	if err != nil {
		return query.Entry{}, err
	}
	if e.Connection != nil {
		e.Connection.Keepalive = time.Duration(keepalive) * time.Second
	}
	if e.Message != nil {
		e.Message.Latency = time.Duration(latency) * time.Millisecond
		if dropped.Valid && dropped.String != "" {
			if err := decodeDropped(dropped.String, e.Message); err != nil {
				return e, fmt.Errorf("读取丢弃属性: %w", err)
			}
		}
	}
	return e, nil
}

func logDevice(device string, r query.LogRead) (uuid.UUID, error) {
	id, err := idgen.FromCompact(device)
	if err != nil || id == uuid.Nil || r.DeviceID != uuid.Nil && r.DeviceID != id {
		return uuid.Nil, schema.ErrInvalidSchema
	}
	if ids := r.VisibleDevices(); len(ids) > 0 && !slices.Contains(ids, id) {
		return uuid.Nil, biz.ErrPermissionDenied
	}
	return id, nil
}

func logDestinations(e *query.Entry, args []any, latency, keepalive *int64, dropped *sql.NullString) []any {
	switch e.Kind {
	case query.EventLog:
		v := &query.Event{}
		e.Event = v
		return append(args, &v.ID, &v.Level, &v.Params, &v.ReceiveTime, &v.Backfill, &v.Corrected)
	case query.StatusLog:
		v := &query.Status{}
		e.Status = v
		return append(args, &v.Epoch, &v.State, &v.Reason, &v.Protocol)
	case query.MessageLog:
		v := &query.Message{}
		e.Message = v
		return append(args, &v.Topic, &v.Method, &v.MessageID, &v.Code, &v.Reason, &v.PayloadSize, &v.Payload,
			&v.EventCount, latency, &v.Node, &v.Protocol, &v.QoS, &v.Simulated, &v.Duplicate, dropped,
			logID{dest: &v.GatewayID})
	case query.ConnectionLog:
		v := &query.Connection{}
		e.Connection = v
		return append(args, &v.Kind, &v.Epoch, &v.Node, &v.RemoteAddr, &v.Protocol, &v.MQTTVersion, &v.ReasonCode,
			&v.Reason, &v.Detail, &v.OccurrenceCount, &v.AuthMethod, keepalive, logID{dest: &v.GatewayID})
	case query.DeviceLog:
		v := &query.DeviceRecord{}
		e.Log = v
		return append(args, &v.Level, logText{&v.Module}, logText{&v.Code}, logText{&v.TraceID}, &v.Content,
			&v.ReceiveTime, &v.Corrected)
	case query.JobLog:
		v := &query.JobRecord{}
		e.Job = v
		return append(args, logID{&v.JobID, true}, logID{&v.ExecutionID, true}, &v.Attempt, &v.Type, &v.State,
			&v.Progress, logText{&v.ErrorReason}, logID{dest: &v.CommandMID}, &v.Created, optionalTime{&v.Started})
	case query.OTALog:
		v := &query.OTARecord{}
		e.OTA = v
		return append(args, &v.Revision, &v.Kind, &v.Module, logText{&v.PreviousVersion}, &v.Version,
			logText{&v.TargetVersion}, logID{dest: &v.JobID}, logID{dest: &v.ExecutionID}, &v.Attempt,
			logText{&v.State}, logText{&v.ErrorReason})
	case query.CommandLog:
		v := &query.Command{}
		e.Command = v
		return append(args, &v.Revision, &v.Type, &v.Mode, &v.State, &v.Method, &v.Topic, &v.QoS, &v.MessageID,
			&v.Params, &v.Output, &v.ReplyCode, &v.ReplyMessage, &v.ErrorReason, &v.Creator, &v.Attempts,
			optionalTime{&v.SendTime}, optionalTime{&v.DeliverTime}, optionalTime{&v.FinishTime},
			optionalTime{&v.ExpireTime}, &v.UpdateTime)
	}
	return args
}

type optionalTime struct{ dest *time.Time }

type logText struct{ dest *string }

func (s logText) Scan(value any) error {
	var text sql.NullString
	if err := text.Scan(value); err != nil {
		return err
	}
	*s.dest = text.String
	return nil
}

type logID struct {
	dest     *uuid.UUID
	required bool
}

func (s logID) Scan(value any) error {
	if value == nil && !s.required {
		return nil
	}
	var text sql.NullString
	if err := text.Scan(value); err != nil {
		return err
	}
	id, err := idgen.FromCompact(text.String)
	if err != nil || id == uuid.Nil {
		return schema.ErrInvalidSchema
	}
	*s.dest = id
	return nil
}

func (t optionalTime) Scan(value any) error {
	if value == nil {
		return nil
	}
	ts, ok := value.(time.Time)
	if !ok {
		return schema.ErrInvalidSchema
	}
	*t.dest = ts.UTC()
	return nil
}

// decodeDropped 同时接受完整数组与超过列宽后写入的含原始总数的对象。
func decodeDropped(raw string, m *query.Message) error {
	if strings.HasPrefix(raw, "[") {
		if err := json.Unmarshal([]byte(raw), &m.Dropped); err != nil {
			return err
		}
		n := len(m.Dropped)
		if n > 500 {
			return schema.ErrInvalidSchema
		}
		m.DroppedCount = int32(n)
		return nil
	}
	var v struct {
		Truncated bool     `json:"truncated"`
		Count     int32    `json:"count"`
		Items     []string `json:"items"`
	}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return err
	}
	if !v.Truncated || int(v.Count) <= len(v.Items) || v.Count > 500 {
		return schema.ErrInvalidSchema
	}
	m.Dropped, m.DroppedCount = v.Items, v.Count
	return nil
}
