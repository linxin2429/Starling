package pushclient

import (
	"slices"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
)

// State 归并同一租户内的基线与增量。一个连接的所有回调串行执行，保存的 protobuf 对象只读。
type State struct {
	Properties map[string]map[string]*pushv1.PropertyUpdate_Sample
	Status     map[string]*pushv1.StatusUpdate
	Commands   map[string]*pushv1.CommandUpdate
	Tasks      map[string]*pushv1.TaskUpdate
	Alarms     map[string]*pushv1.AlarmUpdate
	Inbox      map[string]*pushv1.InboxUpdate
}

// NewState 返回空的页面状态。
func NewState() *State {
	return &State{
		Properties: make(map[string]map[string]*pushv1.PropertyUpdate_Sample),
		Status:     make(map[string]*pushv1.StatusUpdate),
		Commands:   make(map[string]*pushv1.CommandUpdate),
		Tasks:      make(map[string]*pushv1.TaskUpdate),
		Alarms:     make(map[string]*pushv1.AlarmUpdate),
		Inbox:      make(map[string]*pushv1.InboxUpdate),
	}
}

// Merge 合并一条消息。基线也转换成对应的更新帧，复用相同的先后判断。
func (s *State) Merge(f *pushv1.ServerFrame) {
	switch v := f.GetFrame().(type) {
	case *pushv1.ServerFrame_Property:
		s.properties(v.Property)
	case *pushv1.ServerFrame_Status:
		u := v.Status
		prev := s.Status[u.GetDevice()]
		if prev == nil || u.GetEpoch() > prev.GetEpoch() ||
			u.GetEpoch() == prev.GetEpoch() && statusOrder(u.GetState()) > statusOrder(prev.GetState()) {
			s.Status[u.GetDevice()] = u
		}
	case *pushv1.ServerFrame_Command:
		mergeRevision(s.Commands, v.Command.GetCommand(), v.Command)
	case *pushv1.ServerFrame_Task:
		u := v.Task
		if prev := s.Tasks[u.GetTask()]; prev == nil || newerTask(u, prev) {
			s.Tasks[u.GetTask()] = u
		}
	case *pushv1.ServerFrame_Alarm:
		mergeRevision(s.Alarms, v.Alarm.GetAlarm(), v.Alarm)
	case *pushv1.ServerFrame_Inbox:
		// 保留删除修订，重连后迟到的旧基线不能复活站内信。
		mergeRevision(s.Inbox, v.Inbox.GetInboxMessage(), v.Inbox)
	}
}

func mergeRevision[T interface{ GetRevision() int64 }](items map[string]T, key string, update T) {
	if previous, ok := items[key]; !ok || update.GetRevision() > previous.GetRevision() {
		items[key] = update
	}
}

func (s *State) properties(p *pushv1.PropertyUpdate) {
	if p.GetSimulated() {
		return
	}
	fields := s.Properties[p.GetDevice()]
	if fields == nil {
		fields = make(map[string]*pushv1.PropertyUpdate_Sample)
		s.Properties[p.GetDevice()] = fields
	}
	for _, v := range p.GetSamples() {
		if old := fields[v.GetPropertyId()]; old == nil || v.GetTs() >= old.GetTs() {
			fields[v.GetPropertyId()] = v
		}
	}
}

func statusOrder(v devicev1.DeviceConnectivity_State) int {
	switch v {
	case devicev1.DeviceConnectivity_STATE_ONLINE:
		return 1
	case devicev1.DeviceConnectivity_STATE_SLEEPING:
		return 2
	case devicev1.DeviceConnectivity_STATE_OFFLINE:
		return 3
	default:
		return 0
	}
}

func newerTask(u, prev *pushv1.TaskUpdate) bool {
	// 批量任务可以从暂停恢复到排队或运行，持续纳入目标时进度也会下降，按同一任务的更新时间取新。
	if u.GetService() == "command" && u.GetKind() == "job" {
		return u.GetUpdateTime().AsTime().After(prev.GetUpdateTime().AsTime())
	}
	switch prev.GetState() {
	case eventv1.TaskUpdate_STATE_RUNNING:
		if u.GetState() == eventv1.TaskUpdate_STATE_RUNNING {
			return u.GetProgressPercent() > prev.GetProgressPercent()
		}
		return u.GetState() > eventv1.TaskUpdate_STATE_RUNNING
	case eventv1.TaskUpdate_STATE_QUEUED, eventv1.TaskUpdate_STATE_UNSPECIFIED:
		return u.GetState() > prev.GetState()
	default:
		return false
	}
}

// Unsupported 列出该版本服务端不支持的类型，调用者仍可定期读基线。
func Unsupported(sub *pushv1.Subscription, ack *pushv1.SubscriptionStatus) []pushv1.UpdateType {
	var missing []pushv1.UpdateType
	for _, typ := range sub.GetTypes() {
		if !slices.Contains(ack.GetActiveTypes(), typ) && !slices.Contains(ack.GetDeniedTypes(), typ) {
			missing = append(missing, typ)
		}
	}
	return missing
}
