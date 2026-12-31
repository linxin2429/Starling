package migrations

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestExecutionPartition(t *testing.T) {
	// 相同毫秒中的随机低位不能使月初任务落到边界以外。
	start := time.Date(2028, time.March, 1, 0, 0, 0, 0, time.UTC)
	bound := monthBound(start)
	require.Equal(t, make([]byte, 10), bound[6:])
	require.Less(t, idgen.NewV7At(start.Add(-time.Millisecond)).String(), bound.String())
	require.Greater(t, idgen.NewV7At(start).String(), bound.String())
	specs := PartitionSpecs(Roles{App: "command_app", Platform: "command_platform"}, 30*24*time.Hour, 0, nil)
	require.Equal(t, "job_execution", specs[2].Table)
	require.Zero(t, specs[2].Retention)
	require.Nil(t, specs[2].BeforeDetach)
}
