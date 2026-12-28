package workflow

import (
	"context"
	"encoding/json/v2"
	"math"
	"strings"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Read 使用固定版本、同一读取轮和原请求 ID 查已闭合窗口，不接受半页或其他窗口的结果。
func (r *Remote) Read(ctx context.Context, o wf.Occurrence) ([]wf.AggregateValue, error) {
	g := o.Grant
	if o.Correction {
		g = o.Initiator
	}
	req := &datav1.QueryRuleAggregateRequest{
		TenantId: o.TenantID, BindingId: o.BindingID, VersionId: o.VersionID, OccurrenceId: o.ID, ReadId: o.ReadID,
		Correction: o.Correction, RequestId: o.RequestID, Scope: &devicev1.TargetScope{
			DataScope: iamv1.DataScope(g.DataScope), DepartmentIds: g.DepartmentIDs, Creator: g.Creator,
		},
		ExpectedOrgTreeVersion: g.OrgTreeVersion, ExpectedModelVersion: o.ModelVersion, ProductId: o.ProductID,
		DeviceIds: o.Devices, PropertyPath: o.Trigger.Aggregate.PropertyID,
		Function: datav1.AggregateFunction(
			datav1.AggregateFunction_value["AGGREGATE_FUNCTION_"+o.Trigger.Aggregate.Function],
		),
		WindowStart: timestamppb.New(o.Start), WindowEnd: timestamppb.New(o.End),
	}
	res, err := r.Data.QueryRuleAggregate(ctx, req)
	if err != nil {
		return nil, err
	}
	if !res.GetWindowStart().IsValid() || !res.GetWindowEnd().IsValid() ||
		res.GetOccurrenceId() != o.ID || res.GetReadId() != o.ReadID || !res.GetWindowStart().AsTime().Equal(o.Start) ||
		!res.GetWindowEnd().AsTime().Equal(o.End) || !res.GetQueryTime().IsValid() ||
		len(res.GetResults()) != len(o.Devices) {
		return nil, corrupt()
	}
	out := make([]wf.AggregateValue, len(o.Devices))
	for i, v := range res.GetResults() {
		if v.GetDeviceId() != o.Devices[i] {
			return nil, corrupt()
		}
		value, err := aggregateValue(v)
		if err != nil {
			return nil, err
		}
		out[i] = wf.AggregateValue{
			DeviceID: v.GetDeviceId(), Value: value, SampleCount: v.GetSampleCount(),
			QueryTime: res.GetQueryTime().AsTime(),
			Quality:   strings.TrimPrefix(v.GetQuality().String(), "RULE_AGGREGATE_QUALITY_"),
		}
	}
	return out, nil
}

func aggregateValue(v *datav1.RuleAggregateResult) (ruleengine.Value, error) {
	if v.GetQuality() == datav1.RuleAggregateQuality_RULE_AGGREGATE_QUALITY_EMPTY && v.GetValue() == nil &&
		v.GetSampleCount() == 0 {
		return ruleengine.Value{}, nil
	}
	if v.GetQuality() != datav1.RuleAggregateQuality_RULE_AGGREGATE_QUALITY_OK || v.GetSampleCount() < 1 {
		return ruleengine.Value{}, corrupt()
	}
	switch n := v.GetValue().GetValue().(type) {
	case *datav1.PropertyValue_IntValue:
		return ruleengine.Value{Type: ruleengine.Int, Int: n.IntValue}, nil
	case *datav1.PropertyValue_DoubleValue:
		return ruleengine.Value{Type: ruleengine.Double, Double: n.DoubleValue}, nil
	default:
		return ruleengine.Value{}, corrupt()
	}
}

// Check 按原顺序进行归档精确查询，返回项仍须由业务层整批复核。
func (r *Remote) Check(ctx context.Context, rows []wf.ArchiveRecord) ([]wf.CheckResult, error) {
	if len(rows) == 0 || len(rows) > 100 {
		return nil, corrupt()
	}
	first := rows[0]
	req := &datav1.BatchCheckRuleExecutionRecordsRequest{
		TenantId: first.TenantID, RuleId: first.RuleID, RequestId: uuid.NewV4().String(),
	}
	for i := range rows {
		row := &rows[i]
		if row.TenantID != first.TenantID || row.RuleID != first.RuleID ||
			!row.RecordAt.Truncate(24*time.Hour).Equal(first.RecordAt.Truncate(24*time.Hour)) {
			return nil, corrupt()
		}
		req.Records = append(req.Records, &datav1.RuleExecutionCheck{
			CheckId: uint32(i + 1), RecordId: row.ID, RecordTime: timestamppb.New(row.RecordAt),
			ExpectedDigest: row.Digest,
		})
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	result, err := r.Data.BatchCheckRuleExecutionRecords(ctx, req)
	if err != nil {
		return nil, err
	}
	replies := make([]wf.CheckResult, len(result.GetResults()))
	for i, v := range result.GetResults() {
		replies[i] = wf.CheckResult{ID: v.GetCheckId(), Status: strings.TrimPrefix(v.GetStatus().String(),
			"ARCHIVE_STATUS_")}
	}
	return replies, nil
}

// Ready 核对写者存在、过滤范围和实际拉取状态。单键是否仍在流中另由 Absent 查询。
func (r *Remote) Ready(ctx context.Context) (bool, error) {
	consumer, err := r.Bus.JetStream().Consumer(ctx, mq.StreamRuleExec, "data-rule-exec")
	if err != nil {
		return false, err
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return false, err
	}
	return writerReady(info), nil
}

// Send 验证原始路由、头和消息体，唯一可改变的是持久化的传输重放编号。
func (r *Remote) Send(ctx context.Context, p *wf.Replay) error {
	tenant, err := idgen.Parse(p.TenantID)
	if err != nil {
		return err
	}
	var headers nats.Header
	if json.Unmarshal(p.Headers, &headers) != nil || wireDigest(p.Data) != p.Digest ||
		p.Subject != mq.RuleExecSubject(tenant) || headers.Get(mq.HeaderID) != p.ID ||
		headers.Get(mq.HeaderSource) != mq.SourceOf("rule") ||
		headers.Get(mq.HeaderType) != mq.CETypeRuleExecutionRecorded ||
		headers.Get(mq.HeaderTenant) != p.TenantID {
		return corrupt()
	}
	msg, err := mq.ReplayMessage(&nats.Msg{Subject: p.Subject, Header: headers, Data: p.Data}, p.Number)
	if err != nil {
		return err
	}
	msg.Header.Set(jetstream.ExpectedStreamHeader, mq.StreamRuleExec)
	ack, err := r.Publisher.PublishMsg(ctx, msg)
	if err != nil {
		return err
	}
	if ack.Stream != mq.StreamRuleExec || ack.Sequence == 0 || ack.Sequence > math.MaxInt64 {
		return corrupt()
	}
	p.ReplaySequence = int64(ack.Sequence)
	return nil
}
