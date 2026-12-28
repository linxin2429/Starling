//go:build integration

package lro_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

type delayedStep struct {
	itemStep
	at time.Time
}

func (s *delayedStep) Apply(_ context.Context, _ *gorm.DB, task *lro.Task, _ any, sc lro.StepContext) error {
	if task.Step == 0 {
		return lro.AdvanceAt(sc, []byte(`{"next":1}`), nil, 30, s.at)
	}
	return sc.Succeed(nil)
}

func TestDelayedStepIntegration(t *testing.T) {
	e := setup(t, mqtest.StartNATS(t), nil)
	at := time.Date(2099, time.May, 15, 4, 0, 0, 0, time.UTC)
	e.startRunner(lro.RunnerOptions{Steps: steps(&delayedStep{at: at})})
	task := e.create(tenantA, "import")
	current := e.waitState(tenantA, task.ID, lro.StateRunning)
	require.Equal(t, int64(1), current.Step)
	require.JSONEq(t, `{"next":1}`, string(current.Checkpoint))
	var scheduled time.Time
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT next_attempt_at FROM mq_outbox
		WHERE tenant_id=$1 AND next_attempt_at IS NOT NULL AND attempts=0 AND published_at IS NULL`, tenantA).Scan(&scheduled))
	require.True(t, at.Equal(scheduled))
	// 模拟时刻到达，验证延后时提交的取消在业务步骤运行前生效。
	_, changed := e.cancel(tenantA, task.ID)
	require.True(t, changed)
	res, err := e.admin.Exec(t.Context(), `UPDATE mq_outbox SET next_attempt_at=NULL WHERE tenant_id=$1
		AND next_attempt_at=$2 AND published_at IS NULL`, tenantA, at)
	require.NoError(t, err)
	require.Equal(t, int64(1), res.RowsAffected())
	e.waitState(tenantA, task.ID, lro.StateCanceled)
}
