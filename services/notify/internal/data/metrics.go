package data

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
)

type totals struct {
	Channel                                                 string
	Attempts, Accepted, Capable, Delivered, Receipts, Reads int64
}

type ready struct {
	Channel                      string
	Pending, Unknown, Recovering int
	Earliest, Resolve            time.Time
}

type measurements struct {
	history map[string]totals
	queue   map[string]ready
}

func (s *Store) prepareMeasurement(ctx context.Context, t uuid.UUID) error {
	if err := s.restoreAnnouncements(ctx, t); err != nil {
		return err
	}
	return s.overdue(ctx, t)
}

func (s *Store) measure(ctx context.Context, page func(int64, error)) error {
	var cursor uuid.UUID
	current := measurements{history: make(map[string]totals), queue: make(map[string]ready)}
	now := s.now()
	for {
		rows, err := s.candidates(ctx, cursor, false, inspectPage)
		page(int64(len(rows)), err)
		if err != nil {
			return err
		}
		for _, row := range rows {
			t := row.TenantID
			if err := s.prepareMeasurement(ctx, t); err != nil {
				return err
			}
			err := s.Tx(ctx, t, func(ctx context.Context) error {
				tx, err := s.tx(ctx, t)
				if err != nil {
					return err
				}
				return current.collect(tx, t, now)
			})
			if err != nil {
				return err
			}
			cursor = t
		}
		if len(rows) < inspectPage {
			break
		}
	}
	if err := s.partitions(ctx, now); err != nil {
		return err
	}
	s.recordBatch(current, now)
	return nil
}

// 先按物理派发去重，再按第一次 SEND 归入已经过完 72 小时观察期的 24 小时批次。
// 未知只是不贡献分子；站内信以入箱时间代表首次发送，阅读以本人标读事实为准。
const completed = `WITH dates AS (SELECT ?::uuid AS tenant,?::timestamptz AS lower_bound,
 ?::timestamptz AS upper_bound), attempts AS (
 SELECT a.dispatch_id,min(a.attempt_at) AS first_send FROM notify_attempt_key a,dates
 WHERE a.tenant_id=dates.tenant AND a.operation='SEND'
 AND a.attempt_at>=dates.lower_bound-interval '1 day' AND a.attempt_at<dates.upper_bound GROUP BY a.dispatch_id
 ), requests AS (
 SELECT DISTINCT ON(d.dispatch_id) d.channel_kind AS channel,d.dispatch_id,d.state,
 d.delivery_capable,d.accepted_at, m.read_at,coalesce(a.first_send,m.created_at) AS first_send
 FROM notification_delivery d JOIN notification n
 ON n.tenant_id=d.tenant_id AND n.id=d.notification_id AND n.created_at=d.created_at
 JOIN dates ON dates.tenant=d.tenant_id
 LEFT JOIN attempts a ON a.dispatch_id=d.dispatch_id
 LEFT JOIN inbox_message m ON m.tenant_id=d.tenant_id AND m.dispatch_id=d.dispatch_id
 AND m.created_at>=dates.lower_bound AND m.created_at<dates.upper_bound
 WHERE d.created_at>=dates.lower_bound-interval '1 day' AND d.created_at<dates.upper_bound
 AND n.source<>'SEND_TEST' AND n.pending_count=0 AND n.receipt_pending=0 AND d.dispatch_id IS NOT NULL
 ORDER BY d.dispatch_id,d.id)
 SELECT r.channel,count(*) AS attempts,count(r.accepted_at) AS accepted,
 count(*) FILTER (WHERE r.delivery_capable) AS capable,
 count(*) FILTER (WHERE r.delivery_capable AND r.state='delivered') AS delivered,
 count(*) FILTER (WHERE r.delivery_capable AND r.state IN ('delivered','failed')) AS receipts,
 count(r.read_at) AS reads FROM requests r,dates
 WHERE r.first_send>=dates.lower_bound AND r.first_send<dates.upper_bound GROUP BY r.channel`

func (m *measurements) collect(tx *gorm.DB, t uuid.UUID, now time.Time) error {
	var results []totals
	err := tx.Raw(completed, t, now.Add(-96*time.Hour), now.Add(-72*time.Hour)).Scan(&results).Error
	if err != nil {
		return err
	}
	var backlog []ready
	err = tx.Raw(`SELECT d.channel_kind AS channel,
 count(*) FILTER(WHERE d.receipt_pending) AS pending,
 count(*) FILTER(WHERE d.state='unknown') AS unknown,
 count(*) FILTER(WHERE w.lease_until<=?) AS recovering,
 min(w.due_at) AS earliest
 FROM notification_delivery d LEFT JOIN notify_work w ON w.tenant_id=d.tenant_id
 AND w.kind='deliver' AND w.object_id=d.dispatch_id AND w.finished_at IS NULL
 WHERE d.tenant_id=? AND d.created_at>=? AND (d.state IN ('processing','unknown') OR d.receipt_pending)
 GROUP BY d.channel_kind`, now, t, now.Add(-retention)).Scan(&backlog).Error
	if err != nil {
		return err
	}
	var waiting ready
	err = one(tx.Raw(`SELECT min(due_at) AS resolve FROM notify_work
 WHERE tenant_id=? AND kind='resolve' AND finished_at IS NULL`, t), &waiting)
	if err != nil {
		return err
	}
	for _, r := range results {
		x := m.history[r.Channel]
		x.Attempts += r.Attempts
		x.Accepted += r.Accepted
		x.Capable += r.Capable
		x.Delivered += r.Delivered
		x.Receipts += r.Receipts
		x.Reads += r.Reads
		m.history[r.Channel] = x
	}
	for _, b := range backlog {
		q := m.queue[b.Channel]
		q.Pending += b.Pending
		q.Unknown += b.Unknown
		q.Recovering += b.Recovering
		q.Earliest = oldest(q.Earliest, b.Earliest)
		m.queue[b.Channel] = q
	}
	q := m.queue["INBOX"]
	q.Resolve = oldest(q.Resolve, waiting.Resolve)
	m.queue["INBOX"] = q
	return nil
}

func oldest(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

func age(now, at time.Time) time.Duration {
	if at.IsZero() || !at.Before(now) {
		return 0
	}
	return now.Sub(at)
}

func (s *Store) recordBatch(m measurements, now time.Time) {
	for _, ch := range strings.Fields("INBOX SMTP ALI_SMS TENCENT_SMS ALI_VOICE DINGTALK FEISHU WECOM WEBHOOK") {
		x := m.history[ch]
		s.metrics.BatchResult(ch, "acceptance", x.Accepted, x.Attempts)
		s.metrics.BatchResult(ch, "delivery", x.Delivered, x.Capable)
		s.metrics.BatchResult(ch, "receipt_coverage", x.Receipts, x.Capable)
		var readable int64
		if ch == "INBOX" {
			readable = x.Attempts
		}
		s.metrics.BatchResult(ch, "read", x.Reads, readable)
		q := m.queue[ch]
		s.metrics.Unresolved(ch, "pending", q.Pending)
		s.metrics.Unresolved(ch, "unknown", q.Unknown)
		s.metrics.Unresolved(ch, "recovering", q.Recovering)
		if ch == "INBOX" {
			s.metrics.Ready("resolve", ch, age(now, q.Resolve))
			s.metrics.Ready("inbox", ch, age(now, q.Earliest))
		} else {
			s.metrics.Ready("dispatch", ch, age(now, q.Earliest))
		}
	}
	s.metrics.BatchScanned(s.now())
}

func (s *Store) partitions(ctx context.Context, now time.Time) error {
	first := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	for month := 1; month <= 3; month++ {
		at := first.AddDate(0, month, 0)
		names := make([]string, 0, 5)
		const parents = "notification notification_delivery inbox_message notify_attempt notify_receipt"
		for _, name := range strings.Fields(parents) {
			names = append(names, db.PartitionName(name, at))
		}
		var count int
		err := s.Tx(ctx, uuid.MustParse(audit.PlatformTenantID), func(ctx context.Context) error {
			return one(s.pool.Conn(ctx).Raw(`SELECT count(*) FROM pg_class WHERE relispartition
 AND relnamespace='public'::regnamespace AND relname IN ?`, names), &count)
		})
		if err != nil {
			return err
		}
		if count != len(names) {
			s.metrics.FuturePartitions(month - 1)
			return nil
		}
	}
	s.metrics.FuturePartitions(3)
	return nil
}
