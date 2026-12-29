package service

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// ListDeviceLogs 只返回指定设备的日志，原样保留日志内容。
func (s *QueryService) ListDeviceLogs(ctx context.Context, r *datav1.ListDeviceLogsRequest) (
	*datav1.ListDeviceLogsResponse, error,
) {
	const kind = "device_log"
	return s.run(ctx, kind, func(ctx context.Context, a query.Actor) (*datav1.ListDeviceLogsResponse, string, error) {
		// tdx 的字符串字面量会移除 NUL，不能用改写后的值做精确匹配。
		if strings.IndexByte(r.Module, 0) >= 0 || strings.IndexByte(r.Code, 0) >= 0 {
			return nil, "", errorx.InvalidArgument(errorx.ReasonInvalidArgument, "module 和 code 不能包含 NUL")
		}
		f := query.Filter{Kind: query.DeviceLog, Level: strings.ToLower(r.Level), Module: r.Module, Code: r.Code}
		rows, next, err := s.entries(ctx, a, r, kind, f, deviceLog)
		return &datav1.ListDeviceLogsResponse{DeviceLogs: rows, NextPageToken: next}, "", err
	})
}

// ListJobLogs 按尝试的结束时间列出流水。
func (s *QueryService) ListJobLogs(ctx context.Context, r *datav1.ListJobLogsRequest) (
	*datav1.ListJobLogsResponse, error,
) {
	const kind = "job_log"
	return s.run(ctx, kind, func(ctx context.Context, a query.Actor) (*datav1.ListJobLogsResponse, string, error) {
		f := query.Filter{Kind: query.JobLog}
		if r.Job != "" {
			id, err := queryID(r.Job, "jobs/", "")
			if err != nil {
				return nil, "", err
			}
			f.JobID = id
		}
		rows, next, err := s.entries(ctx, a, r, kind, f, jobLog)
		return &datav1.ListJobLogsResponse{JobLogs: rows, NextPageToken: next}, "", err
	})
}

// ListOtaLogs 按发生时间列出模块版本变化和升级结束流水。
func (s *QueryService) ListOtaLogs(ctx context.Context, r *datav1.ListOtaLogsRequest) (
	*datav1.ListOtaLogsResponse, error,
) {
	const kind = "ota_log"
	return s.run(ctx, kind, func(ctx context.Context, a query.Actor) (*datav1.ListOtaLogsResponse, string, error) {
		f := query.Filter{Kind: query.OTALog, Module: r.Module}
		rows, next, err := s.entries(ctx, a, r, kind, f, otaLog)
		return &datav1.ListOtaLogsResponse{OtaLogs: rows, NextPageToken: next}, "", err
	})
}

func deviceLog(e *query.Entry) *datav1.DeviceLog {
	v := e.Log
	return &datav1.DeviceLog{
		Mid: e.MID.String(), Time: timestamppb.New(e.TS), TimeCorrected: v.Corrected,
		ReceiveTime: timestamppb.New(v.ReceiveTime), Level: strings.ToUpper(v.Level),
		Module: v.Module, Code: v.Code, TraceId: v.TraceID, Content: v.Content,
	}
}

func jobNames(job, execution uuid.UUID) (string, string) {
	if job == uuid.Nil {
		return "", ""
	}
	name := "jobs/" + job.String()
	return name, name + "/executions/" + execution.String()
}

func jobLog(e *query.Entry) *datav1.JobLog {
	v := e.Job
	job, execution := jobNames(v.JobID, v.ExecutionID)
	return &datav1.JobLog{
		Mid: e.MID.String(), Job: job, Execution: execution, Attempt: v.Attempt,
		Type:     datav1.JobLog_Type(datav1.JobLog_Type_value["TYPE_"+strings.ToUpper(v.Type)]),
		State:    datav1.JobLog_State(datav1.JobLog_State_value["STATE_"+strings.ToUpper(v.State)]),
		Progress: v.Progress, ErrorReason: v.ErrorReason, CommandMid: optionalID(v.CommandMID),
		CreateTime: queryTime(v.Created), StartTime: queryTime(v.Started), EndTime: queryTime(e.TS),
	}
}

func otaLog(e *query.Entry) *datav1.OtaLog {
	v := e.OTA
	job, execution := jobNames(v.JobID, v.ExecutionID)
	log := &datav1.OtaLog{
		Mid: e.MID.String(), EventTime: timestamppb.New(e.TS), Revision: v.Revision,
		Kind:   datav1.OtaLog_Kind(datav1.OtaLog_Kind_value["KIND_"+strings.ToUpper(v.Kind)]),
		Module: v.Module, PreviousVersion: v.PreviousVersion, Version: v.Version,
		TargetVersion: v.TargetVersion, Job: job, Execution: execution, ErrorReason: v.ErrorReason,
		State: datav1.OtaLog_State(datav1.OtaLog_State_value["STATE_"+strings.ToUpper(v.State)]),
	}
	if v.Attempt != nil {
		log.Attempt = *v.Attempt
	}
	return log
}
