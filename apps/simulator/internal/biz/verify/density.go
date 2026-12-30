package verify

import (
	"errors"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
)

// CommandMinute 按平台的指令创建时间，统计设备执行一次且归档一致的成功指令。
type CommandMinute struct {
	StartMS   int64 `json:"start_ms"`
	Succeeded int64 `json:"succeeded"`
	Replied   int64 `json:"replied"` // 按 SDK 应答入队时刻归属窗口，须最终成功归档。
}

// 每次重查都从零重新对账，预先保留整分钟没有有效指令的窗口。
func (e *Engine) commandWindows(r *Result) error {
	const minutes = 30
	for _, p := range e.phases {
		if p.Name != "steady" {
			continue
		}
		if r.CommandMinutes != nil || !p.Measure || p.StartMS <= 0 ||
			p.StartMS < e.span.Start || p.EndMS > e.span.End ||
			p.EndMS-p.StartMS != minutes*ledger.Window {
			return errors.New("单节点场景的稳态时间范围非法或重复")
		}
		r.CommandMinutes = make([]CommandMinute, minutes)
		for i := range r.CommandMinutes {
			r.CommandMinutes[i].StartMS = p.StartMS + int64(i)*ledger.Window
		}
	}
	if r.CommandMinutes == nil {
		return errors.New("单节点场景缺少稳态时间范围")
	}
	return nil
}

func (r *Result) countCommand(createdMS, repliedMS int64) {
	if len(r.CommandMinutes) == 0 {
		return
	}
	start := r.CommandMinutes[0].StartMS
	end := start + int64(len(r.CommandMinutes))*ledger.Window
	if createdMS >= start && createdMS < end {
		r.CommandMinutes[(createdMS-start)/ledger.Window].Succeeded++
	}
	if repliedMS >= start && repliedMS < end {
		r.CommandMinutes[(repliedMS-start)/ledger.Window].Replied++
	}
}

func (r *Result) checkCommandMinutes() {
	const target = 100 * 60
	for _, m := range r.CommandMinutes {
		if m.Succeeded < target*99/100 || m.Succeeded > target*101/100 {
			r.wrong(Issue{
				Kind: "downlink", At: m.StartMS, Expected: target, Actual: m.Succeeded,
				Diagnosis: "稳态分钟内成功执行且已归档的指令数超出目标的 ±1%",
			})
		}
	}
}
