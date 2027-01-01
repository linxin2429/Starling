package verify

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestCommandDecision(t *testing.T) {
	for _, tc := range []struct {
		state             string
		unconfirmed       bool
		reply, code, exec int
		pass              bool
	}{
		{"succeeded", false, 200, 200, 1, true},
		{"succeeded", false, 0, 200, 1, false},
		{"succeeded", false, 400, 400, 0, false},
		{"succeeded", false, 200, 501, 1, false},
		{"failed", true, 400, 400, 0, true},
		{"failed", true, 429, 429, 0, true},
		{"failed", false, 460, 460, 0, true},
		{"failed", false, 501, 501, 0, true},
		{"failed", true, 10001, 10001, 0, true},
		{"failed", false, 501, 501, 1, false},
		{"failed", false, 500, 500, 1, true},
		{"failed", false, 500, 500, 0, false},
		{"failed", true, 0, 0, 1, true},
		{"failed", false, 0, 0, 1, false},
		{"failed", false, 0, 0, 0, true},
		{"canceled", false, 0, 0, 0, true},
		{"canceled", false, 0, 0, 1, false},
		{"expired", false, 0, 0, 1, true},
		{"expired", false, 200, 200, 1, true},
		{"expired", false, 200, 200, 0, false},
		{"canceled", false, 200, 200, 1, true},
		{"timeout", false, 0, 0, 0, true},
		{"sent", false, 0, 0, 1, false},
	} {
		r := &Result{}
		checkCommand(r, Command{State: tc.state, Unconfirmed: tc.unconfirmed, ReplyCode: tc.reply}, ledger.Downlink{Code: tc.code, Executed: tc.exec})
		require.Equal(t, tc.pass, r.Mismatch == 0, "%+v", tc)
	}
}

// 因投递结果未知而失败后，迟到的送达回执会清除未确认标记。设备可能已经执行，不能按未执行判断。
func TestUnknownDeliveryReceipt(t *testing.T) {
	r := &Result{}
	checkCommand(r, Command{State: "failed", ErrorReason: "COMMAND_DELIVERY_UNKNOWN"}, ledger.Downlink{Code: 200, Executed: 1})
	require.Zero(t, r.Mismatch)
}

func TestDownlinkArchive(t *testing.T) {
	o := Options{Kind: "downlink"}
	f := newFixture(t, 2)
	first := Command{ID: idgen.NewString(), Device: f.id(0), State: "succeeded", ReplyCode: 200, Revision: 4, CreatedMS: f.run.StartMS}
	second := Command{ID: idgen.NewString(), Device: f.id(1), State: "failed", ErrorReason: "DEVICE_OFFLINE", Revision: 1, CreatedMS: f.run.StartMS + 100}
	f.list = []Command{first, second, {Device: idgen.NewString()}}
	sent := first
	sent.Revision, sent.State, sent.ReplyCode = 2, "sent", 0
	f.archive = []Command{first, second, sent}
	f.down = []ledger.Downlink{{DeviceID: first.Device, ID: first.ID, Received: 3, Executed: 1, Code: 200}}
	r := f.check(t, o, 0)
	require.Equal(t, 1, r.Repeated)
	require.EqualValues(t, 2, r.Compared)
	require.Equal(t, RowCounts{Expected: 2, Actual: 2}, r.RowsByKind["cmd_log"])
	f.archive = []Command{sent, second}
	require.Equal(t, first.ID, f.check(t, o, 3).Issues[0].Mid, "缺少最新修订时不能以旧修订代替")
	f.archive = []Command{first, second}
	f.check(t, o, 0)
	f.down[0].Method = "thing.property.set"
	f.check(t, o, 0)
	f.down[0].Method = "thing.service.reboot"
	require.Equal(t, "服务调用重复下发", f.check(t, o, 3).Issues[0].Diagnosis)
	f.down[0].Method = ""
	f.down[0].Executed = 2
	require.Equal(t, first.ID, f.check(t, o, 3).Issues[0].Mid)
	f.down[0].Executed = 1
	f.archive[1].Revision++
	r = f.check(t, o, 3)
	require.True(t, r.retry)
	require.Equal(t, second.ID, r.Issues[0].Mid)
	f.archive[1] = second
	f.archive = append(f.archive, second)
	require.EqualValues(t, 1, f.check(t, o, 3).Extra)
	f.archive = f.archive[:1]
	require.EqualValues(t, 1, f.check(t, o, 3).Missing)
	f.archive = []Command{first, second}
	f.down = nil
	r = f.check(t, o, 3)
	require.Equal(t, first.Device, r.Issues[0].Device)
	f.errorTD = errors.New("查询失败")
	_, err := f.engine.Check(t.Context(), o)
	require.ErrorIs(t, err, f.errorTD)
	f.errorAPI = errors.New("平台不可用")
	_, err = f.engine.Check(t.Context(), o)
	require.ErrorIs(t, err, f.errorAPI)
}

func TestDownlinkOldCommand(t *testing.T) {
	f := newFixture(t, 1)
	o := Options{Kind: "downlink"}
	id := idgen.NewString()
	f.down = []ledger.Downlink{{DeviceID: f.id(0), ID: id, Received: 2, Executed: 1}}
	r := f.check(t, o, 3)
	require.EqualValues(t, 1, r.Extra)
	require.Equal(t, id, r.Issues[0].Mid)
	f.previous = &Command{ID: id, Device: f.id(0), CreatedMS: f.run.StartMS}
	f.check(t, o, 3)
	f.previous.CreatedMS--
	f.check(t, o, 0)
	f.down[0].Executed = 2
	f.check(t, o, 3)
	f.down = append(f.down, f.down[0])
	_, err := f.engine.Check(t.Context(), o)
	require.Error(t, err)
}
