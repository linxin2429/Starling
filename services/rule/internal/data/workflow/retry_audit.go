package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// auditRetry 使用原授权和目标，以十进制字符串保留完整修订号。自由文本理由只存摘要。
func (s *Store) auditRetry(
	ctx context.Context, tx *gorm.DB, r wf.RetryRequest, p wf.RetryApproval, v wf.ActionView,
) error {
	fields := map[string]any{
		"destination_id": p.DestinationID, "target_revision": strconv.FormatInt(p.TargetRevision, 10),
		"grant_id": p.GrantID, "grant_epoch": strconv.FormatInt(p.GrantEpoch, 10),
		"status": wf.Failed, "revision": strconv.FormatInt(r.ExpectedRevision, 10),
	}
	before, err := structpb.NewStruct(fields)
	if err != nil {
		return err
	}
	why := sha256.Sum256([]byte(r.Reason))
	fields["request_id"], fields["reason_sha256"] = r.RequestID, hex.EncodeToString(why[:])
	fields["status"], fields["revision"] = v.Status, strconv.FormatInt(v.Revision, 10)
	after, err := structpb.NewStruct(fields)
	if err != nil {
		return err
	}
	return s.auditActor(ctx, tx, r.ActorID, audit.Entry{
		TenantID: r.TenantID, Entity: "rule_action", Action: "retried", ResourceType: "rule.iot/RuleAction",
		ResourceName: "ruleExecutions/" + r.ExecutionID + "/actions/" + r.ActionID,
		Old:          before, New: after, ChangedFields: []string{"revision", "status", "request_id", "reason_sha256"},
	})
}
