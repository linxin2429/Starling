package service

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 可信来源的头大小写、个数和传输身份均须匹配，重复或伪造字段不得改变接收端判定。
func trustedEnvelope(d *mq.Message, src string, at time.Time) bool {
	msgID := d.ID()
	if d.Replay() > 0 {
		msgID += "-r" + strconv.Itoa(d.Replay())
	}
	expected := map[string]string{
		mq.HeaderSpecVersion: mq.SpecVersion, mq.HeaderContentType: mq.ContentTypeProto,
		mq.HeaderSource: mq.SourceOf(src), mq.HeaderTime: at.UTC().Format(mq.TimeLayout),
		mq.HeaderTenant: d.Tenant().String(), mq.HeaderID: d.ID(), mq.HeaderType: d.Type(), mq.HeaderMsgID: msgID,
	}
	if d.Replay() > 0 {
		expected[mq.HeaderReplay] = strconv.Itoa(d.Replay())
	}
	for name, value := range expected {
		if len(d.Header[name]) != 1 || d.Header[name][0] != value {
			return false
		}
	}
	for name := range d.Header {
		if _, ok := expected[name]; ok {
			continue
		}
		if strings.EqualFold(name, mq.HeaderReplay) {
			return false
		}
		for field := range expected {
			if strings.EqualFold(name, field) {
				return false
			}
		}
	}
	return true
}

func (c Decoder) ruleExecution(d *mq.Message) (ingest.Message, error) {
	m := ingest.Message{Stable: schema.RuleExec, WireDigest: sha256.Sum256(d.Data)}
	r := new(eventv1.RuleExecutionRecorded)
	if d.Type() != mq.CETypeRuleExecutionRecorded || d.Unmarshal(r) != nil || c.Validator.Validate(r) != nil {
		return m, ingest.ErrInvalid
	}
	m.TenantID = d.Tenant()
	m.At = r.GetRecordTime().AsTime()
	m.Received = m.At
	m.Revision = r.GetRevision()
	if !canonicalV7(m.TenantID, r.GetTenantId()) || d.Subject != mq.RuleExecSubject(m.TenantID) ||
		m.At.Nanosecond()%int(time.Millisecond) != 0 || !trustedEnvelope(d, "rule", m.At) {
		return m, errEnvelope
	}
	if err := archiveIDs(d, r, &m); err != nil {
		return m, err
	}
	var err error
	m.Values, err = executionValues(r)
	m.Values["wire_digest"] = hex.EncodeToString(m.WireDigest[:])
	return m, err
}

func archiveIDs(d *mq.Message, r *eventv1.RuleExecutionRecorded, m *ingest.Message) error {
	var err error
	m.Mid, err = uuid.Parse(r.GetRecordId())
	if err != nil || !canonicalV7(m.Mid, d.ID()) || d.ID() != r.GetRecordId() {
		return errEnvelope
	}
	m.RuleID, err = uuid.Parse(r.GetRuleId())
	if err != nil || !canonicalV7(m.RuleID, r.GetRuleId()) {
		return errEnvelope
	}
	return nil
}

func executionValues(r *eventv1.RuleExecutionRecorded) (map[string]any, error) {
	values := map[string]any{
		"revision": r.GetRevision(), "state": enum(r.GetState().String(), "STATE_"),
		"hop": r.GetHop(), "source_kind": enum(r.GetSourceKind().String(), "SOURCE_KIND_"),
		"duration_ms":  r.GetDuration().GetSeconds()*1000 + int64(r.GetDuration().GetNanos())/1_000_000,
		"action_count": r.GetActionCount(), "failed_count": r.GetFailedCount(),
		"restricted": r.GetRestricted(), "node_id": r.GetNodeId(), "reason": r.GetReason(),
	}
	for key, raw := range map[string]string{
		"execution_id": r.GetExecutionId(), "binding_id": r.GetBindingId(), "version_id": r.GetVersionId(),
		"input_mid": r.GetInputMid(), "root_mid": r.GetRootMid(), "causation_mid": r.GetCausationMid(),
		"device_id": r.GetDeviceId(), "action_id": r.GetActionId(),
	} {
		if raw == "" {
			continue
		}
		id, err := uuid.Parse(raw)
		if err != nil || !canonicalV7(id, raw) {
			return values, ingest.ErrInvalid
		}
		values[key] = idgen.Compact(id)
	}
	return values, nil
}
