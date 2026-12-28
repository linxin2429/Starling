//go:build integration

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

type interruptedRecovery struct{ writer *outbox.Writer }

func (w interruptedRecovery) Add(ctx context.Context, tx *gorm.DB, ev mq.Event) error {
	if ev.Subject == mq.AuditSubject("data", "ingest_recovery", "completed") {
		return errors.New("模拟最终审计同事务失败")
	}
	return w.writer.Add(ctx, tx, ev)
}

// 故障点设在全部租户完成后、最后一笔事务即将提交时。失败后不得切换活动健康表或丢失归档进度。
func (r *recoveryRig) interruptActivation(t *testing.T, raw, approval []byte) {
	t.Helper()
	ctx := t.Context()
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: r.job.Clock})
	recorder, err := audit.NewRecorder("data", interruptedRecovery{writer: writer}, audit.WithClock(r.job.Clock))
	require.NoError(t, err)
	job := *r.job
	job.Audit = recorder
	require.ErrorContains(t, job.Apply(ctx, raw, approval), "模拟最终审计同事务失败")
	var ok bool
	const check = `SELECT EXISTS(SELECT id FROM ingest_retired_epoch
 WHERE source_epoch=? AND activated_at IS NULL AND archive_count=1)
 AND EXISTS (SELECT id FROM ingest_health WHERE source_epoch=? AND frozen AND blocked)
 AND EXISTS (SELECT id FROM ingest_recovery_audit WHERE action='activate' AND finished_at IS NULL)`
	require.NoError(t, r.d.Migrator.Conn(ctx).Raw(check, r.j.Epoch, r.j.Epoch).Scan(&ok).Error)
	require.True(t, ok)
}
