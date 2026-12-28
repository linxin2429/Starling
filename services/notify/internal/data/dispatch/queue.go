package dispatch

import (
	"context"
	"crypto/hmac"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// record 只加载路由键和结论。内容与查询材料在通过复核后按单个操作读取。
type record struct {
	biz.Progress
	IdentityKey, AccountKey, TargetKey []byte
	SendAttemptID                      string
	SendAttemptAt, EligibleAt          time.Time
	SLIRecorded                        bool
}

func (s *Store) record(ctx context.Context, t, id string) (*record, error) {
	if !validID(id) {
		return nil, deny()
	}
	var d record
	q := s.db.Conn(ctx).Raw(`SELECT tenant_id,id AS dispatch_id,object_id,channel_id,channel_revision,
		policy_revision,protocol AS channel,purpose,member_count,expires_at,eligible_at,
		identity_hmac AS identity_key,account_hmac AS account_key,target_hmac AS target_key,
		state,reason,evidence_kind,accepted_at,delivered_at,retryable,receipt_pending,can_query,
		observe_from,reconcile_until,send_attempt_id,send_attempt_at,attempt_count AS send_count,
		manual_count,query_count,auto_limit,manual_limit,sli_settled_at IS NOT NULL AS sli_recorded,disputed
		FROM notify_dispatch WHERE tenant_id=? AND id=?`, t, id)
	if err := one(q, &d); err != nil {
		return nil, err
	}
	// 已冻结的上限不能由后续配置放大，运行期收紧必须立即生效。
	d.AutoLimit = min(d.AutoLimit, s.limits.AutoLimit)
	d.ManualLimit = min(d.ManualLimit, s.limits.ManualLimit)
	d.Operation = biz.Send
	if d.Purpose == "PROBE" {
		d.Operation = biz.Probe
	}
	return &d, nil
}

func (s *Store) subjects(d *record) biz.Subjects {
	return biz.Subjects{
		Tenant:  s.index(d.TenantID, "tenant"),
		Channel: s.index(d.TenantID, "channel", d.ChannelID),
		Account: d.AccountKey, Target: d.TargetKey,
	}
}

func (s *Store) freeze(j biz.Job) (*record, []byte, error) {
	issuer := j.Endpoint.Identity(j.Channel)
	d := &record{EligibleAt: j.DueAt, IdentityKey: s.index(j.TenantID, "identity", issuer)}
	d.Ref = j.Ref
	d.RetryLimits = s.limits
	if d.Purpose != "BUSINESS" {
		d.RetryLimits = biz.RetryLimits{AutoLimit: 1}
	}
	account := issuer
	switch j.Channel {
	case biz.AliSMS, biz.AliVoice:
		account = "ali/" + j.Endpoint.AccountID
	case biz.TencentSMS:
		account = "tencent/" + j.Endpoint.SDKAppID
	default:
	}
	d.AccountKey = s.index(j.TenantID, "account", account)
	target := j.Content.Destination
	if j.Channel == biz.Webhook {
		target = strings.Replace(j.Endpoint.URL, ":443/", "/", 1)
	}
	if target == "" {
		target = issuer
	}
	d.TargetKey = s.index(j.TenantID, "target", target)
	// 凭据轮换不会改变冻结意图，也不会在工作表留下可恢复的密钥副本。
	j.Endpoint = biz.Endpoint{}
	digest, err := s.digest(j.TenantID, "job", struct {
		Job      biz.Job
		Identity []byte
	}{j, d.IdentityKey})
	return d, digest, err
}

// Enqueue 固定业务身份和最少发送内容，与上层目标登记共用同一租户事务。
func (s *Store) Enqueue(ctx context.Context, j biz.Job) error {
	j.DueAt = j.DueAt.UTC().Truncate(time.Microsecond)
	j.ExpiresAt = j.ExpiresAt.UTC().Truncate(time.Microsecond)
	if err := j.Check(); err != nil {
		return err
	}
	d, sum, err := s.freeze(j)
	if err != nil {
		return err
	}
	return s.tx(ctx, j.TenantID, func(ctx context.Context) error {
		now := s.now()
		if err := s.ensure(ctx, j.TenantID, now); err != nil {
			return err
		}
		seen, err := s.alreadyQueued(ctx, d, sum)
		if seen || err != nil {
			return err
		}
		if !d.Operation.AllowedBy(s.gate, j.TenantID) {
			return deny()
		}
		if !now.Before(j.ExpiresAt) {
			return conflict()
		}
		if err := s.admitQueue(ctx, d, now); err != nil {
			return err
		}
		return s.create(ctx, d, j.Content, sum, now)
	})
}

func (s *Store) alreadyQueued(ctx context.Context, d *record, sum []byte) (bool, error) {
	var row struct{ Digest []byte }
	q := s.db.Conn(ctx).Raw(`SELECT body_hmac AS digest FROM notify_dispatch WHERE tenant_id=? AND id=?`,
		d.TenantID, d.DispatchID).Scan(&row)
	if q.Error != nil {
		return false, db.MapError(q.Error)
	}
	if q.RowsAffected == 0 {
		return false, nil
	}
	if !hmac.Equal(row.Digest, sum) {
		s.metrics.Integrity(ctx, "digest")
		return true, errorx.AlreadyExists(errorx.ReasonAlreadyExists, "同一派发的冻结意图不一致")
	}
	return true, nil
}

func (s *Store) admitQueue(ctx context.Context, d *record, now time.Time) error {
	var usage struct{ Total, Channel int }
	q := s.db.Conn(ctx).Raw(`SELECT COALESCE(sum(member_count),0) AS total,
		COALESCE(sum(member_count) FILTER (WHERE channel_id=?),0) AS channel
		FROM notify_dispatch WHERE tenant_id=? AND state=''`, d.ChannelID, d.TenantID)
	if err := one(q, &usage); err != nil {
		return err
	}
	if usage.Total+d.MemberCount > 10000 || usage.Channel+d.MemberCount > 2000 {
		return capacity()
	}
	if d.Purpose != "SEND_TEST" && d.Purpose != "PROBE" {
		return nil
	}
	dims := []biz.Dimension{s.subjects(d).TestLimit()}
	until, err := s.reserve(ctx, d.TenantID, dims, now)
	if err != nil {
		return err
	}
	if !until.IsZero() {
		return capacity()
	}
	return nil
}

func (s *Store) create(ctx context.Context, d *record, c biz.Content, sum []byte, at time.Time) error {
	body, version, err := s.protect(ctx, contentAAD(d.TenantID, d.DispatchID), c)
	if err != nil {
		return err
	}
	q := s.db.Conn(ctx).Exec(`INSERT INTO notify_dispatch
		(id,tenant_id,object_id,channel_id,channel_revision,policy_revision,protocol,purpose,
		member_count,eligible_at,expires_at,body_hmac,body_cipher,key_version,
		identity_hmac,account_hmac,target_hmac,state,reason,evidence_kind,
		retryable,receipt_pending,can_query,auto_limit,manual_limit,attempt_count,
		query_count,manual_count,retry_ids,sli_due_at,
		disputed,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'','','',false,false,false,?,?,0,0,0,'{}',?,false,
			?,?,'notify','notify')`,
		d.DispatchID, d.TenantID, d.ObjectID, d.ChannelID, d.ChannelRevision, d.PolicyRevision, d.Channel, d.Purpose,
		d.MemberCount, d.EligibleAt, d.ExpiresAt, sum, body, version, d.IdentityKey, d.AccountKey, d.TargetKey,
		d.AutoLimit, d.ManualLimit, d.sliDue(), at, at)
	if err := once(q); err != nil {
		return err
	}
	return s.schedule(ctx, d, biz.Step{Operation: d.Operation, Due: d.EligibleAt, Deadline: d.ExpiresAt})
}

// Lookup 按租户和唯一派发标识读取当前结论，不展开成员或地址。
func (s *Store) Lookup(ctx context.Context, t, id string) (biz.Update, error) {
	var out biz.Update
	err := s.tx(ctx, t, func(ctx context.Context) error {
		d, err := s.record(ctx, t, id)
		if err == nil {
			out = d.Update
		}
		return err
	})
	return out, err
}

// Attempts 仅返回管理接口允许的去敏列，通过映射表和月份精确定位。
func (s *Store) Attempts(ctx context.Context, t, id string) ([]biz.Attempt, error) {
	if !validID(id) {
		return nil, deny()
	}
	var out []biz.Attempt
	err := s.tx(ctx, t, func(ctx context.Context) error {
		now := s.now()
		q := s.db.Conn(ctx).Raw(`SELECT a.id,a.sequence AS number,a.operation,a.state AS result,
			CASE WHEN a.is_disputed THEN 'DISPUTED' ELSE a.evidence_kind END AS evidence_kind,
			a.created_at AS create_time,a.updated_at AS update_time
			FROM notify_attempt_key k JOIN notify_attempt a
			ON a.tenant_id=k.tenant_id AND a.id=k.id AND a.created_at=k.attempt_at
			WHERE k.tenant_id=? AND k.dispatch_id=? AND a.created_at>=? AND a.created_at<=?
			ORDER BY a.created_at,a.id LIMIT 64`, t, id, now.Add(-90*24*time.Hour), now).Scan(&out)
		return db.MapError(q.Error)
	})
	return out, err
}

// Retry 仅能在上游完成授权、审计的事务内复用原意图，重复请求不会增加次数。
func (s *Store) Retry(ctx context.Context, t, id, request string) error {
	if !biz.RequestID(request) || !validID(id) {
		return conflict()
	}
	return s.tx(ctx, t, func(ctx context.Context) error {
		if err := s.lock(ctx, t); err != nil {
			return err
		}
		var done bool
		q := s.db.Conn(ctx).Raw(`SELECT ?::uuid=ANY(retry_ids) FROM notify_dispatch
			WHERE tenant_id=? AND id=?`, request, t, id)
		if err := one(q, &done); err != nil || done {
			return err
		}
		d, err := s.record(ctx, t, id)
		if err != nil {
			return err
		}
		now := s.now()
		if !biz.Send.AllowedBy(s.gate, t) {
			return deny()
		}
		step := d.Retry(now)
		if d.Disputed || step.Operation == "" {
			return conflict()
		}
		if err := s.admitQueue(ctx, d, now); err != nil {
			return err
		}
		if err := once(s.db.Conn(ctx).Exec(`UPDATE notify_dispatch SET retry_ids=array_append(retry_ids,?::uuid),
			updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=?`, request, now, t, id)); err != nil {
			return err
		}
		return s.save(ctx, d, step, false)
	})
}
