package service

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/trace"
)

func (s *QueryService) entries[T proto.Message](ctx context.Context, a query.Actor, req queryList,
	kind string, f query.Filter, convert func(*query.Entry) T,
) ([]T, string, error) {
	filters := []string{f.EventID, f.Level, strconv.FormatBool(f.FailedOnly)}
	if f.Kind.DeviceArchive() {
		filters = []string{f.Level, f.Module, f.Code, optionalID(f.JobID)}
	}
	p, err := s.resolvePage(a, req, kind, filters...)
	if err != nil {
		return nil, "", err
	}
	rows, more, err := s.data.Logs(ctx, query.LogRequest{Actor: a, DeviceID: p.device, Page: p.Page, Filter: f})
	if err != nil {
		return nil, "", err
	}
	items := make([]T, len(rows))
	for i := range rows {
		items[i] = convert(&rows[i])
	}
	return p.finish(items, more, s.data.MaxBytes, func(i int) query.Cursor { return rows[i].Cursor })
}

// ListEventLogs 列出指定设备、事件与级别的流水。
func (s *QueryService) ListEventLogs(ctx context.Context, r *datav1.ListEventLogsRequest) (
	*datav1.ListEventLogsResponse, error,
) {
	const kind = "event_log"
	return s.run(ctx, kind, func(ctx context.Context, a query.Actor) (*datav1.ListEventLogsResponse, string, error) {
		f := query.Filter{Kind: query.EventLog, EventID: r.EventId, Level: r.Level}
		rows, next, err := s.entries(ctx, a, r, kind, f, eventLog)
		return &datav1.ListEventLogsResponse{EventLogs: rows, NextPageToken: next}, "", err
	})
}

// ListStatusLogs 列出上下线记录，不返回接入节点和设备来源地址。
func (s *QueryService) ListStatusLogs(ctx context.Context, r *datav1.ListStatusLogsRequest) (
	*datav1.ListStatusLogsResponse, error,
) {
	const kind = "status_log"
	return s.run(ctx, kind, func(ctx context.Context, a query.Actor) (*datav1.ListStatusLogsResponse, string, error) {
		rows, next, err := s.entries(ctx, a, r, kind, query.Filter{Kind: query.StatusLog}, statusLog)
		return &datav1.ListStatusLogsResponse{StatusLogs: rows, NextPageToken: next}, "", err
	})
}

// ListMessageLogs 列出设备报文的处理记录。成功的报文只有在产品开启调试时才有记录。
func (s *QueryService) ListMessageLogs(ctx context.Context, r *datav1.ListMessageLogsRequest) (
	*datav1.ListMessageLogsResponse, error,
) {
	const kind = "message_log"
	return s.run(ctx, kind, func(ctx context.Context, a query.Actor) (*datav1.ListMessageLogsResponse, string, error) {
		f := query.Filter{Kind: query.MessageLog, FailedOnly: r.FailedOnly}
		rows, next, err := s.entries(ctx, a, r, kind, f, messageLog)
		return &datav1.ListMessageLogsResponse{MessageLogs: rows, NextPageToken: next}, "", err
	})
}

// ListConnectionLogs 列出连接与接入拒绝记录。
func (s *QueryService) ListConnectionLogs(ctx context.Context, r *datav1.ListConnectionLogsRequest) (
	*datav1.ListConnectionLogsResponse, error,
) {
	const kind = "connection_log"
	return s.run(ctx, kind, func(ctx context.Context, a query.Actor) (
		*datav1.ListConnectionLogsResponse, string, error,
	) {
		rows, next, err := s.entries(ctx, a, r, kind, query.Filter{Kind: query.ConnectionLog}, connectionLog)
		return &datav1.ListConnectionLogsResponse{ConnectionLogs: rows, NextPageToken: next}, "", err
	})
}

// GetMessageTrace 通过原始或派生 mid 查找设备报文及关联记录。
func (s *QueryService) GetMessageTrace(ctx context.Context, r *datav1.GetMessageTraceRequest,
) (*datav1.MessageTrace, error) {
	return s.run(ctx, "message_trace", func(ctx context.Context, a query.Actor) (*datav1.MessageTrace, string, error) {
		mid, err := queryID(r.Name, "messageTraces/", "")
		if err != nil {
			return nil, "", err
		}
		result, err := trace.Get(ctx, s.data, a, mid)
		if err != nil {
			return nil, "", err
		}
		out := &datav1.MessageTrace{Name: r.Name, Device: "devices/" + result.DeviceID.String()}
		for i := range result.Messages {
			out.MessageLogs = append(out.MessageLogs, messageLog(&result.Messages[i]))
		}
		for i := range result.Events {
			out.EventLogs = append(out.EventLogs, eventLog(&result.Events[i]))
		}
		if result.Connection != nil {
			out.ConnectionLog = connectionLog(result.Connection)
		}
		if result.Status != nil {
			out.StatusLog = statusLog(result.Status)
		}
		if result.Command != nil {
			out.CommandLog = commandLog(result.Command)
		}
		return out, "", nil
	})
}

func eventLog(e *query.Entry) *datav1.EventLog {
	v := e.Event
	return &datav1.EventLog{
		Mid: e.MID.String(), EventId: v.ID, Level: v.Level, ParamsJson: v.Params,
		EventTime: timestamppb.New(e.TS), ReceiveTime: timestamppb.New(v.ReceiveTime),
		EventTimeCorrected: v.Corrected, Backfill: v.Backfill,
	}
}

func statusLog(e *query.Entry) *datav1.StatusLog {
	v := e.Status
	return &datav1.StatusLog{
		Mid: e.MID.String(), Epoch: v.Epoch, Reason: v.Reason, Protocol: v.Protocol, ChangeTime: timestamppb.New(e.TS),
		State: datav1.StatusLog_State(datav1.StatusLog_State_value["STATE_"+strings.ToUpper(v.State)]),
	}
}

func messageLog(e *query.Entry) *datav1.MessageLog {
	v := e.Message
	return &datav1.MessageLog{
		Mid: e.MID.String(), ReceiveTime: timestamppb.New(e.TS), Topic: v.Topic, Method: v.Method,
		Gateway:         gatewayName(v.GatewayID),
		DeviceMessageId: v.MessageID, Code: v.Code, Reason: v.Reason,
		PayloadSizeBytes: v.PayloadSize, Payload: v.Payload,
		EventCount: v.EventCount, ProcessLatency: durationpb.New(v.Latency), Node: v.Node,
		Qos: v.QoS, Protocol: v.Protocol,
		Simulated: v.Simulated, Duplicate: v.Duplicate, Dropped: v.Dropped, DroppedCount: v.DroppedCount,
	}
}

func connectionLog(e *query.Entry) *datav1.ConnectionLog {
	v := e.Connection
	return &datav1.ConnectionLog{
		Mid: e.MID.String(), OccurTime: timestamppb.New(e.TS), Node: v.Node, Epoch: v.Epoch, RemoteAddr: v.RemoteAddr,
		Gateway:  gatewayName(v.GatewayID),
		Protocol: v.Protocol, MqttVersion: v.MQTTVersion, ReasonCode: v.ReasonCode, Reason: v.Reason, Detail: v.Detail,
		OccurrenceCount: v.OccurrenceCount, AuthMethod: v.AuthMethod, Keepalive: durationpb.New(v.Keepalive),
		Kind: datav1.ConnectionLog_Kind(datav1.ConnectionLog_Kind_value["KIND_"+strings.ToUpper(v.Kind)]),
	}
}

func gatewayName(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return "devices/" + id.String()
}

func queryTime(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func commandLog(e *query.Entry) *datav1.CommandLog {
	v := e.Command
	return &datav1.CommandLog{
		Mid: e.MID.String(), Revision: v.Revision, Method: v.Method, Topic: v.Topic, Qos: v.QoS,
		Type:            datav1.CommandLog_Type(datav1.CommandLog_Type_value["TYPE_"+strings.ToUpper(v.Type)]),
		Mode:            datav1.CommandLog_Mode(datav1.CommandLog_Mode_value["MODE_"+strings.ToUpper(v.Mode)]),
		State:           datav1.CommandLog_State(datav1.CommandLog_State_value["STATE_"+strings.ToUpper(v.State)]),
		DeviceMessageId: v.MessageID, ParamsJson: v.Params, ReplyCode: v.ReplyCode, ReplyMessage: v.ReplyMessage,
		OutputJson: v.Output, ErrorReason: v.ErrorReason, Creator: v.Creator, CreateTime: timestamppb.New(e.TS),
		SendTime: queryTime(v.SendTime), DeliverTime: queryTime(v.DeliverTime), FinishTime: queryTime(v.FinishTime),
		ExpireTime: queryTime(v.ExpireTime), AttemptCount: v.Attempts, UpdateTime: queryTime(v.UpdateTime),
	}
}
