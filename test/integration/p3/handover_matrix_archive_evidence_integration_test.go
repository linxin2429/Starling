//go:build integration

package p3

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

type archiveEvidence struct {
	ID, RuleID, ExecutionID, ActionID, Subject, WireDigest string
	Body                                                   []byte
	Revision, Attempts, Epoch, Sequence                    int64
	PublishedAt, RecordTime                                time.Time
}

// 从租户侧独立核对已完成执行、实际动作、待核销原文和 PubAck 对应的 outbox 证据。
func (m *archiveMatrix) original(t *testing.T, wire *nats.Msg) archiveEvidence {
	t.Helper()
	const q = `SELECT p.id,p.rule_id,p.execution_id,a.id AS action_id,p.subject,p.wire_digest,p.payload AS body,
	p.execution_revision AS revision,a.attempts,o.rule_stream_epoch AS epoch,o.rule_stream_sequence AS sequence,
	o.published_at,p.record_time FROM rule_archive_pending p
	JOIN mq_outbox o ON o.tenant_id=p.tenant_id AND o.id=p.id AND o.payload=p.payload AND o.subject=p.subject
	JOIN rule_execution e ON e.tenant_id=p.tenant_id AND e.id=p.execution_id AND e.revision=p.execution_revision
	JOIN rule_action a ON a.tenant_id=p.tenant_id AND a.execution_id=p.execution_id
	WHERE p.tenant_id=? AND p.id=? AND p.status='PENDING' AND p.checks=0 AND p.record_bytes>0
	AND convert_to(o.headers::text,'UTF8')=p.headers AND o.published_at IS NOT NULL
	AND e.status='SUCCEEDED' AND a.completed_at IS NOT NULL AND a.kind='MANAGED_SIGNAL'`
	var row archiveEvidence
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		err := m.rules.InTx(db.WithTenant(t.Context(), m.tenant), func(ctx context.Context) error {
			return m.rules.Conn(ctx).Raw(q, m.tenant, wire.Header.Get(mq.HeaderID)).Scan(&row).Error
		}, db.ReadOnly())
		require.NoError(x, err)
		require.Positive(x, row.Sequence)
	}, 15*time.Second, 100*time.Millisecond)
	require.Positive(t, row.Epoch)
	require.NotZero(t, row.PublishedAt)
	require.Equal(t, int64(1), row.Attempts)
	require.Equal(t, row.Subject, wire.Subject)
	require.Equal(t, row.ID, wire.Header.Get(mq.HeaderMsgID))
	require.Empty(t, wire.Header.Get(mq.HeaderReplay))
	require.Equal(t, row.Body, wire.Data)
	sum := sha256.Sum256(wire.Data)
	require.Equal(t, row.WireDigest, hex.EncodeToString(sum[:]))
	var rec eventv1.RuleExecutionRecorded
	require.NoError(t, proto.Unmarshal(wire.Data, &rec))
	require.Equal(t, row.ID, rec.GetRecordId())
	require.Equal(t, row.RuleID, rec.GetRuleId())
	require.Equal(t, row.ExecutionID, rec.GetExecutionId())
	require.Equal(t, m.tenant, rec.GetTenantId())
	require.Equal(t, row.Revision, rec.GetRevision())
	require.True(t, row.RecordTime.Equal(rec.GetRecordTime().AsTime()))
	require.Equal(t, int64(1), rec.GetActionCount())
	require.Equal(t, eventv1.RuleExecutionRecorded_STATE_SUCCEEDED, rec.GetState())
	return row
}

func (m *archiveMatrix) effects(t *testing.T, r *archiveEvidence) {
	t.Helper()
	query := func(sql string, args ...any) int { return signalCount(t, m.rules, m.tenant, sql, args...) }
	require.Equal(t, 1, query("SELECT count(id) FROM rule_execution WHERE tenant_id=?"))
	require.Equal(t, 1, query(`SELECT count(id) FROM rule_execution WHERE tenant_id=? AND id=? AND revision=?
		AND status='SUCCEEDED'`, r.ExecutionID, r.Revision))
	m.decisions(t, m.tenant, 1)
	require.Equal(t, 1, query(`SELECT count(id) FROM rule_action WHERE tenant_id=? AND id=? AND execution_id=?
	AND kind='MANAGED_SIGNAL' AND attempts=?`, r.ActionID, r.ExecutionID, r.Attempts))
	require.Equal(t, 1, query("SELECT count(id) FROM rule_archive_pending WHERE tenant_id=?"))
	require.Equal(t, 1, query("SELECT count(id) FROM mq_outbox WHERE tenant_id=? AND subject=?", r.Subject))
	require.Equal(t, 1, signalCount(t, m.alarms, m.tenant, "SELECT count(id) FROM alarm_signal WHERE tenant_id=?"))
	require.Equal(t, 1, signalCount(t, m.alarms, m.tenant,
		"SELECT count(id) FROM alarm_signal WHERE tenant_id=? AND action_id=?", r.ActionID))
	require.Equal(t, 1, signalCount(t, m.alarms, m.tenant, "SELECT count(id) FROM alarm_instance_change WHERE tenant_id=?"))
	const notify = "SELECT count(id) FROM mq_outbox WHERE tenant_id=? AND subject LIKE 'notify.%'"
	require.Zero(t, query(notify))
	require.Zero(t, signalCount(t, m.alarms, m.tenant, notify))
}

// 非顺序检查编号只与本批绑定。相邻两项为独立不存在的键，摘要冲突对照也只走只读接口。
func (m *archiveMatrix) verifyData(t *testing.T, r *archiveEvidence, want datav1.ArchiveStatus) {
	t.Helper()
	req := &datav1.BatchCheckRuleExecutionRecordsRequest{TenantId: m.tenant, RuleId: r.RuleID, RequestId: uuid.NewString()}
	for _, check := range []uint32{7, 1, 9} {
		id, digest := idgen.NewString(), r.WireDigest
		if check == 1 {
			id = r.ID
			if want == datav1.ArchiveStatus_ARCHIVE_STATUS_CONFLICT {
				digest = strings.Repeat("0", 64)
				require.NotEqual(t, r.WireDigest, digest)
			}
		}
		req.Records = append(req.Records, &datav1.RuleExecutionCheck{
			CheckId: check, RecordTime: timestamppb.New(r.RecordTime), RecordId: id, ExpectedDigest: digest,
		})
	}
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		response, err := m.data.BatchCheckRuleExecutionRecords(t.Context(), req)
		require.NoError(x, err)
		require.Len(x, response.GetResults(), 3)
		for i, item := range response.GetResults() {
			expected := datav1.ArchiveStatus_ARCHIVE_STATUS_MISSING
			if i == 1 {
				expected = want
			}
			require.Equal(x, req.GetRecords()[i].GetCheckId(), item.GetCheckId())
			require.Equal(x, expected, item.GetStatus())
		}
	}, 25*time.Second, 250*time.Millisecond)
}

func (m *archiveMatrix) awaitPending(t *testing.T, r *archiveEvidence, query string, args ...any) {
	t.Helper()
	require.Eventually(t, func() bool {
		return signalCount(t, m.rules, m.tenant, `SELECT count(p.id) FROM rule_archive_pending p
		WHERE p.tenant_id=? AND p.id=? AND `+query, append([]any{r.ID}, args...)...) == 1
	}, 25*time.Second, 100*time.Millisecond, "未观察到核销状态 %s", query)
}
