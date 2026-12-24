package push

import (
	"errors"
	"sync"
	"time"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/test/internal/pushclient"
)

type epochID struct {
	device string
	epoch  int64
}

type statusTracker struct {
	mu         sync.Mutex
	want, seen *pushclient.State
	offlineAt  map[epochID]time.Time
}

// 以实时事件中的租约到期时间为准，防抖和下行投递都在 60 秒内完成。
func (s *statusTracker) source(ev *eventv1.DeviceEvent) {
	c := ev.GetConnectivity()
	d := "devices/" + ev.GetDeviceId()
	u := &pushv1.StatusUpdate{Device: d, Epoch: c.GetEpoch(), ChangeTime: ev.GetReceiveTime(), Reason: c.GetReason()}
	switch c.GetState() {
	case eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE:
		u.State = devicev1.DeviceConnectivity_STATE_ONLINE
	case eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE:
		u.State = devicev1.DeviceConnectivity_STATE_OFFLINE
	default:
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.want != nil {
		s.want.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Status{Status: u}})
	}
}

func (s *statusTracker) start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.want, s.seen = pushclient.NewState(), pushclient.NewState()
	s.offlineAt = map[epochID]time.Time{}
}

func (s *statusTracker) arrived(f *pushv1.ServerFrame, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen == nil {
		return
	}
	s.seen.Merge(f)
	u := f.GetStatus()
	if u.GetReason() == "node_down" && u.GetState() == devicev1.DeviceConnectivity_STATE_OFFLINE {
		k := epochID{u.GetDevice(), u.GetEpoch()}
		if _, ok := s.offlineAt[k]; !ok {
			s.offlineAt[k] = now
		}
	}
}

func (s *statusTracker) check() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var online, offline int
	for id, want := range s.want.Status {
		got := s.seen.Status[id]
		if got == nil || got.GetEpoch() != want.GetEpoch() || got.GetState() != want.GetState() {
			return errors.New("推送归并后的设备状态与实时事件不符")
		}
		switch {
		case want.GetState() == devicev1.DeviceConnectivity_STATE_ONLINE:
			online++
		case want.GetReason() == "node_down" && got.GetReason() == "node_down":
			deadline := want.GetChangeTime().AsTime().Add(time.Minute)
			if t := s.offlineAt[epochID{id, got.GetEpoch()}]; t.IsZero() || t.After(deadline) {
				return errors.New("未重连设备没有及时收到 node_down 离线更新")
			}
			offline++
		default:
			return errors.New("未重连设备的离线原因不是 node_down")
		}
	}
	if online == 0 || offline == 0 {
		return errors.New("缺少 node_down 离线或异节点重连的状态观测")
	}
	return nil
}
