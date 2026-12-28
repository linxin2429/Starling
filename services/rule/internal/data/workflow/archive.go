package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func wireDigest(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func record(v wf.ExecutionView, id string, at time.Time) ([]byte, error) {
	source := v.SourceKind
	if source == "CHILD" {
		source = "SCENE"
	}
	state := eventv1.RuleExecutionRecorded_State_value["STATE_"+v.Status]
	kind := eventv1.RuleExecutionRecorded_SourceKind_value["SOURCE_KIND_"+source]
	r := &eventv1.RuleExecutionRecorded{
		TenantId: v.TenantID, RuleId: v.RuleID, RecordId: id, RecordTime: timestamppb.New(at),
		ExecutionId: v.ID, BindingId: v.BindingID, VersionId: v.VersionID, Revision: v.Revision,
		State: eventv1.RuleExecutionRecorded_State(state), SourceKind: eventv1.RuleExecutionRecorded_SourceKind(kind),
		InputMid: v.InputMID, RootMid: v.RootMID, CausationMid: v.CausationMID, Hop: v.Hop,
		Duration: durationpb.New(max(0, v.CompletedAt.Sub(v.CreatedAt))), Restricted: v.Restricted, Reason: v.Reason,
		ActionCount: int64(v.ActionCount), FailedCount: int64(v.FailedCount),
	}
	if v.ObjectType == "DEVICE" {
		r.DeviceId = v.ObjectID
	} else {
		r.Restricted = true
	}
	if err := protovalidate.Validate(r); err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(r)
}

// archive 不重编码消息。原业务修订、消息、核对材料共用当前事务。
func (s *Store) archive(ctx context.Context, tx *gorm.DB, v wf.ExecutionView) error {
	at := s.now().Truncate(time.Millisecond)
	id := s.IDs.New()
	tenant, err := idgen.Parse(v.TenantID)
	if err != nil {
		return err
	}
	data, err := record(v, id.String(), at)
	if err != nil {
		return err
	}
	subject := mq.RuleExecSubject(tenant)
	err = s.Writer.Add(ctx, tx, mq.Event{
		ID: id, Tenant: tenant, Time: at, Subject: subject, Type: mq.CETypeRuleExecutionRecorded,
		Source: mq.SourceOf("rule"), Data: data,
	})
	if err != nil {
		return err
	}
	var n int64
	err = one(tx.Raw(`INSERT INTO rule_archive_pending(id,tenant_id,rule_id,execution_id,execution_revision,
        record_time,
        subject,headers,payload,wire_digest,record_bytes,next_check_at,created_at,updated_at)
        SELECT id,tenant_id,?,?,?, ?,subject,convert_to(headers::text,'UTF8'),payload,?,
            octet_length(headers::text)+octet_length(payload),?,?,? FROM mq_outbox
        WHERE tenant_id=? AND id=? AND subject=? AND payload=? RETURNING record_bytes`,
		v.RuleID, v.ID, v.Revision, at, wireDigest(data),
		at.Add(time.Minute), at, at, tenant, id, subject, data).Scan(&n))
	if err != nil {
		return err
	}
	return s.adjustArchive(tx, v.TenantID, n, 1, at)
}

// ArchiveGuard 在已锁定发件箱的租户事务中核对执行、核销存根与原始字节。
// 未核实的记录只能补记首次 PubAck，不能因七日清理丢失补偿材料。
func ArchiveGuard(ctx context.Context, tx *gorm.DB, item outbox.ArchiveItem) error {
	if item.Subject != mq.RuleExecSubject(item.TenantID) || item.PublishedAt.IsZero() || len(item.Data) == 0 {
		return corrupt()
	}
	var row archiveWitness
	q := tx.WithContext(ctx).Raw(`SELECT p.id,p.wire_digest,p.status,p.payload,p.published_at,
             p.stream_epoch,p.stream_sequence,m.rule_stream_epoch,m.rule_stream_sequence
        FROM rule_archive_pending p JOIN rule_execution e ON e.tenant_id=p.tenant_id AND e.id=p.execution_id
            AND e.revision>=p.execution_revision
        JOIN mq_outbox m ON m.tenant_id=p.tenant_id AND m.id=p.id AND m.subject=p.subject
            AND m.published_at=? AND m.payload=? AND (p.status='MATCH' OR convert_to(m.headers::text,'UTF8')=p.headers)
        WHERE p.tenant_id=? AND p.id=? AND p.subject=? FOR UPDATE OF p,e`,
		item.PublishedAt, item.Data, item.TenantID, item.ID, item.Subject).Scan(&row)
	if q.Error != nil {
		return q.Error
	}
	if row.ID == "" || row.WireDigest != wireDigest(item.Data) {
		return corrupt()
	}
	if row.Status == wf.Match {
		return nil
	}
	if err := row.verify(item); err != nil {
		return err
	}
	if !row.PublishedAt.IsZero() && row.StreamEpoch > 0 {
		return nil
	}
	return one(tx.Exec(`UPDATE rule_archive_pending SET published_at=?,stream_epoch=?,stream_sequence=?,
        next_check_at=CASE WHEN status='CONFLICT' THEN NULL ELSE GREATEST(next_check_at,?) END
        WHERE tenant_id=? AND id=? AND wire_digest=?`, item.PublishedAt, row.RuleStreamEpoch, row.RuleStreamSequence,
		item.PublishedAt.Add(time.Minute), item.TenantID, item.ID, row.WireDigest))
}

type archiveWitness struct {
	ID, WireDigest, Status                                           string
	Payload                                                          []byte
	PublishedAt                                                      time.Time
	StreamEpoch, StreamSequence, RuleStreamEpoch, RuleStreamSequence int64
}

func (row archiveWitness) verify(item outbox.ArchiveItem) error {
	if !bytes.Equal(row.Payload, item.Data) || row.RuleStreamEpoch <= 0 || row.RuleStreamSequence <= 0 ||
		(!row.PublishedAt.IsZero() && !row.PublishedAt.Equal(item.PublishedAt)) {
		return corrupt()
	}
	if row.StreamEpoch != 0 && (row.StreamEpoch != row.RuleStreamEpoch ||
		row.StreamSequence != row.RuleStreamSequence) {
		return corrupt()
	}
	return nil
}
