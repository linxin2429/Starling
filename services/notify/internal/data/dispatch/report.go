package dispatch

import (
	"context"
	"crypto/hmac"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data/adapter"
)

type report struct {
	biz.Report
	hash     []byte
	binding  binding
	signedID string
	outcome  biz.Outcome
}

// Report 按证明绑定尝试，以同一观测重报。只持久化有限结论、时间和租户盲索引。
func (s *Store) Report(ctx context.Context, r biz.Report) (biz.Outcome, error) {
	ctx, span := s.tracer.Start(ctx, "notify.Report")
	defer span.End()
	if err := r.Check(); err != nil {
		return biz.Outcome{}, err
	}
	hash, err := s.digest(r.TenantID, "observation", r.Observation)
	if err != nil {
		return biz.Outcome{}, err
	}
	var out biz.Outcome
	err = s.tx(ctx, r.TenantID, func(ctx context.Context) error {
		if err := s.lock(ctx, r.TenantID); err != nil {
			return err
		}
		x := &report{Report: r, hash: hash}
		if err := s.report(ctx, x); err != nil {
			return err
		}
		out = x.outcome
		return nil
	})
	if err != nil {
		return biz.Outcome{}, err
	}
	return out, nil
}

func (s *Store) report(ctx context.Context, x *report) error {
	a, err := s.authenticate(ctx, x.Token)
	if err != nil {
		return err
	}
	if a.Operation != x.Operation || a.MaterialAt.IsZero() {
		return deny()
	}
	d, err := s.record(ctx, x.TenantID, a.DispatchID)
	if err != nil {
		return err
	}
	if err := s.checkReportID(ctx, x); err != nil {
		return err
	}
	if hmac.Equal(a.ReportDigest, x.hash) {
		x.outcome = biz.Outcome{Result: biz.Result(a.State), Disputed: a.IsDisputed}
		s.measureReceipt(ctx, d, "duplicate")
		return nil
	}
	if !x.timely(a, s.now()) || !hmac.Equal(x.Evidence.TargetKey, d.TargetKey) {
		return deny()
	}
	if err := s.verify(ctx, d, a, x); err != nil {
		return err
	}
	disputed := s.conflicting(x, a, d)
	fresh, err := s.addReceipt(ctx, d, a, x, disputed)
	if err != nil {
		return err
	}
	x.outcome = biz.Outcome{Result: x.Result, Disputed: disputed}
	switch {
	case disputed:
		return s.dispute(ctx, d, a, x, fresh)
	case len(a.ReportDigest) > 0:
		x.outcome.Result = biz.Result(a.State)
		s.measureReceipt(ctx, d, "duplicate")
		return nil
	}
	if !fresh {
		s.measureReceipt(ctx, d, "duplicate")
	} else {
		s.measureReceipt(ctx, d, x.classification())
	}
	return s.apply(ctx, d, a, x)
}

func (x *report) timely(a *attempt, now time.Time) bool {
	if !now.Before(a.ObserveUntil) || x.ObservedAt.Before(a.ArmedAt) ||
		x.ObservedAt.After(now.Add(time.Second)) || !x.ObservedAt.Before(a.ObserveUntil) {
		return false
	}
	if x.StartedAt.IsZero() {
		return true
	}
	return !x.StartedAt.Before(a.ArmedAt) && x.StartedAt.Before(a.StartBefore)
}

func (s *Store) checkReportID(ctx context.Context, x *report) error {
	var prior string
	q := s.db.Conn(ctx).Raw(`SELECT id FROM notify_attempt_key WHERE tenant_id=? AND report_request_id=?`,
		x.TenantID, x.RequestID).Scan(&prior)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if prior != "" && prior != x.AttemptID {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "报告请求标识已绑定其他尝试")
	}
	return nil
}

func (s *Store) verify(ctx context.Context, d *record, a *attempt, x *report) error {
	if x.Operation == biz.Query && (a.SendAttemptID != d.SendAttemptID || !a.SendAttemptAt.Equal(d.SendAttemptAt)) {
		return deny()
	}
	if x.needsBinding(d, a) {
		if err := s.binding(ctx, d, &x.binding, nil); err != nil {
			return err
		}
	}
	if x.Operation == biz.Query && x.binding.Key.ProviderRef == "" && x.Evidence.ProviderRef != "" {
		if err := s.checkReference(ctx, d, x.Evidence.ProviderRef); err != nil {
			return err
		}
		x.binding.Key.ProviderRef = x.Evidence.ProviderRef
	}
	if !x.Binds(d.Channel, x.binding.Key) {
		return deny()
	}
	if d.Channel == biz.Webhook && len(x.binding.Verify) > 0 {
		x.verifyWebhook(d)
	}
	return nil
}

// 明确未发、拒绝及无回证的查询不需要解密地址。只有核对流水、签收或冻结查询材料才打开信封。
func (x *report) needsBinding(d *record, a *attempt) bool {
	switch x.Operation {
	case biz.Query:
		return x.Evidence.ProviderRef != "" || d.Channel == biz.Webhook && len(x.Evidence.ReceiptBody) > 0
	case biz.Send:
		return a.ID == d.SendAttemptID &&
			(x.Result == biz.Accepted || x.Result == biz.Unknown && d.Channel == biz.Webhook)
	default:
		return false
	}
}

func (s *Store) checkReference(ctx context.Context, d *record, ref string) error {
	var row struct{ Value []byte }
	q := s.db.Conn(ctx).Raw(`SELECT provider_ref_hmac AS value FROM notify_attempt_key
		WHERE tenant_id=? AND id=? AND attempt_at=? AND account_hmac=?`,
		d.TenantID, d.SendAttemptID, d.SendAttemptAt, d.AccountKey)
	if err := one(q, &row); err != nil {
		return err
	}
	if !hmac.Equal(row.Value, s.index(d.TenantID, "provider", string(d.AccountKey), ref)) {
		return deny()
	}
	return nil
}

func (x *report) verifyWebhook(d *record) {
	if x.Result != biz.Accepted && (x.Operation != biz.Query || x.Result != biz.Pending) {
		return
	}
	key := x.binding.Key
	if x.Operation == biz.Send {
		key.StartedAt = x.StartedAt
	}
	m := biz.Material{DispatchID: d.DispatchID, Operation: biz.Query, SignedReceipt: true, Lookup: key}
	sum, ok := adapter.VerifyReceipt(m, x.Observation, x.binding.Verify)
	if !ok {
		if x.Result == biz.Accepted || len(x.Evidence.ReceiptBody) > 0 {
			x.Evidence.Reason = "RECEIPT_INVALID"
		}
		return
	}
	x.Result, x.Evidence.Kind, x.Evidence.Reason = biz.Delivered, "WEBHOOK_COMMITTED", ""
	x.signedID = sum
}

func (x *report) classification() string {
	switch {
	case x.Evidence.Reason == "RECEIPT_INVALID":
		return "unverified"
	case x.Result == biz.Delivered:
		return "delivered"
	case x.Result == biz.Failed:
		return "failed"
	case x.Result == biz.Accepted || x.Result == biz.Connected:
		return "confirmed"
	default:
		return "unverified"
	}
}

func (s *Store) conflicting(x *report, a *attempt, d *record) bool {
	if d.Disputed || a.IsDisputed {
		return true
	}
	if x.Operation == biz.Query && (d.State == "DELIVERED" && x.Result == biz.Failed ||
		d.State == "FAILED" && x.Result == biz.Delivered) {
		return true
	}
	if len(a.ReportDigest) == 0 {
		return false
	}
	if ref := x.Evidence.ProviderRef; ref != "" {
		key := s.index(d.TenantID, "provider", string(d.AccountKey), ref)
		if !hmac.Equal(a.ProviderRefKey, key) {
			return true
		}
	}
	// 对同一次尝试的不同结论保留两份摘要。重复同结论不会推动工作或增加尝试。
	return string(x.Result) != a.State || x.Evidence.Kind != a.EvidenceKind || x.Evidence.Reason != a.Reason
}
