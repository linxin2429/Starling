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
		{"补转核对消费者与目标流", checkAdvisorySource},
		{"转存前断线后由其他消费者接管", checkDisconnectBeforeRenewal},
		{"整批死信丢失回执后重启", checkMissingDLQAck},
		{"最后一投与通告补转均被拒绝", checkExhaustedDLQ},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnvAt(t, url)
			t.Cleanup(func() { deleteStreams(env, StreamTasks, StreamDLQ) })
			tt.run(t, env)
		})
	}
}
