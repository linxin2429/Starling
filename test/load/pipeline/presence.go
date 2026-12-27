package pipeline

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

// 第一轮检查覆盖断开和暂停。保留独立结果，第二轮不能复用第一次的文件。
func (e *experiment) beforeReplay(ctx context.Context, at time.Time) error {
	if err := e.presence(ctx, at); err != nil {
		return err
	}
	e.r.event("presence_before_replay", at)
	src := filepath.Join(e.l.runDir, "verify-presence.json")
	return os.Rename(src, filepath.Join(e.l.runDir, "verify-presence-before-replay.json"))
}

// 在所有重放目标确认之后再次从北向、connector 和模拟器核对，排除结束断开后两侧均为零的假阳性。
func (e *experiment) afterReplay(ctx context.Context) error {
	drain, err := e.t.phase("drain")
	if err != nil {
		return err
	}
	at := e.clk.Now()
	if at.Add(16*time.Second).UnixMilli() >= drain.End {
		return invalid("重放确认过晚，设备在线期已不足一次观测")
	}
	e.r.event("presence_after_replay", at)
	if err := e.presence(ctx, at); err != nil {
		return err
	}
	if e.clk.Now().UnixMilli() >= drain.End {
		return invalid("在线核对未能在模拟器断开前完成")
	}
	var status struct {
		Connected int `json:"connected"`
	}
	if err := readJSON(filepath.Join(e.l.runDir, "verify-presence.json"), &status); err != nil {
		return err
	}
	e.r.observe("replay.connected", float64(status.Connected))
	if status.Connected != e.l.devices() {
		return failed("重放确认后应在线 %d 台，实际 %d 台", e.l.devices(), status.Connected)
	}
	return nil
}
