package trace

import (
	"context"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func (s search) associate(ctx context.Context, entry *query.Entry) (Result, error) {
	out := Result{DeviceID: entry.DeviceID}
	switch entry.Kind {
	case query.EventLog:
		msg, err := s.origin(ctx, entry.DeviceID, point(entry.Event.ReceiveTime), entry.MID)
		if err != nil {
			return Result{}, err
		}
		if msg == nil {
			out.Events = []query.Entry{*entry}
			return out, nil
		}
		return s.message(ctx, msg)
	case query.MessageLog:
		return s.message(ctx, entry)
	case query.CommandLog:
		out.Command = entry
		replies, err := s.replies(ctx, entry)
		out.Messages = replies
		return out, err
	case query.ConnectionLog, query.StatusLog:
		return s.connection(ctx, entry)
	}
	return Result{}, notFound(entry.MID)
}

func (s search) connection(ctx context.Context, entry *query.Entry) (Result, error) {
	out := Result{DeviceID: entry.DeviceID}
	kind := query.StatusLog
	if entry.Kind == query.ConnectionLog {
		out.Connection = entry
	} else {
		kind = query.ConnectionLog
		out.Status = entry
	}
	t, _ := idgen.Timestamp(entry.MID)
	f := query.Filter{Kind: kind, MIDs: []uuid.UUID{entry.MID}}
	rows, err := s.lookup(ctx, entry.DeviceID, f, around(t, 120*time.Second, time.Minute), 1, false)
	if err != nil {
		return Result{}, err
	}
	if len(rows) > 0 {
		if kind == query.StatusLog {
			out.Status = &rows[0]
		} else {
			out.Connection = &rows[0]
		}
	}
	return out, nil
}

func (s search) message(ctx context.Context, msg *query.Entry) (Result, error) {
	out := Result{DeviceID: msg.DeviceID, Messages: []query.Entry{*msg}}
	if msg.Message.Simulated {
		return out, nil
	}
	events, err := s.events(ctx, msg)
	if err != nil {
		return Result{}, err
	}
	out.Events = events
	cmd, err := s.command(ctx, msg)
	out.Command = cmd
	return out, err
}

// events 在每个设备库中查完整可读时段，避免漏掉补报的旧事件。每次只构造一批派生 ID。
func (s search) events(ctx context.Context, msg *query.Entry) ([]query.Entry, error) {
	r := query.Range{Start: query.Earliest(s.dbs, s.now), End: msg.TS.Add(5*time.Minute + time.Millisecond)}
	const batch = 256
	byID := make(map[uuid.UUID]query.Entry)
	var out []query.Entry
	for start := 0; start < int(msg.Message.EventCount); start += batch {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		ids := make([]uuid.UUID, min(batch, int(msg.Message.EventCount)-start))
		for i := range ids {
			ids[i] = idgen.Derive(msg.MID, uint32(start+i))
		}
		rows, err := s.lookup(ctx, msg.DeviceID, query.Filter{Kind: query.EventLog, MIDs: ids}, r, len(ids), true)
		if err != nil {
			return nil, err
		}
		for i := range rows {
			byID[rows[i].MID] = rows[i]
		}
		for _, id := range ids {
			if row, ok := byID[id]; ok {
				out = append(out, row)
			}
		}
	}
	return out, nil
}

const maxCommandLife = 7 * 24 * time.Hour

// command 只接受方法一致的应答。数字 ID 由设备控制，必须在已验证的设备与有效期范围内取最新指令。
func (s search) command(ctx context.Context, msg *query.Entry) (*query.Entry, error) {
	method, id := msg.Message.Method, msg.Message.MessageID
	if method == "" || id == "" {
		return nil, nil
	}
	f := query.Filter{Kind: query.CommandLog, Method: method}
	var r query.Range
	if _, err := strconv.ParseUint(id, 10, 64); err == nil {
		f.MessageID = id
		r = around(msg.TS, maxCommandLife, 0)
	} else {
		mid, ok := commandID(id)
		t, valid := idgen.Timestamp(mid)
		if !ok || !valid {
			return nil, nil
		}
		f.MIDs = []uuid.UUID{mid}
		r = around(t, time.Second, time.Second)
	}
	rows, err := s.lookup(ctx, msg.DeviceID, f, r, 1, false)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

func (s search) replies(ctx context.Context, cmd *query.Entry) ([]query.Entry, error) {
	if cmd.Command.Method == "" || cmd.Command.MessageID == "" {
		return nil, nil
	}
	end := cmd.TS.Add(maxCommandLife + 10*time.Minute)
	if end.After(s.now) {
		end = s.now
	}
	f := query.Filter{Kind: query.MessageLog, Method: cmd.Command.Method, MessageID: cmd.Command.MessageID}
	return s.lookup(ctx, cmd.DeviceID, f, query.Range{Start: cmd.TS, End: end.Add(time.Millisecond)}, 10, true)
}

// 设备可自选任意报文 ID。非标准 UUID 不是指令引用。
func commandID(text string) (uuid.UUID, bool) {
	id, err := idgen.Parse(text)
	return id, err == nil && id.String() == text
}
