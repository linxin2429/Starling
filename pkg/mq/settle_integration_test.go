//go:build integration

package mq

import (
	"testing"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestIntegrationDLQSettlement(t *testing.T) {
	url := mqtest.StartNATS(t)
	for _, tt := range []struct {
		name string
		run  func(*testing.T, *testEnv)
	}{
		{"缺失或冲突的事件头", checkBrokenHeaders},
		{"转存前断线后由其他消费者接管", checkDisconnectBeforeRenewal},
		{"整批死信丢失回执后重启", checkMissingDLQAck},
		{"死信流恢复后补做死信", checkExhaustedDLQ},
		{"处理次数用完后不再调用处理函数", func(t *testing.T, env *testEnv) {
			checkSpentAfterExit(t, env, true, false)
		}},
		{"原地取消服务端次数限制", checkLiftServerLimit},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnvAt(t, url)
			t.Cleanup(func() { deleteStreams(env, StreamTasks, StreamDLQ) })
			tt.run(t, env)
		})
	}
}
