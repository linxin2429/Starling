package verify

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
)

// Command 是北向指令与时序归档中需要核对的字段。状态使用小写枚举值。
type Command struct {
	ID, Device, State, ErrorReason string
	Revision                       int64
	ReplyCode                      int
	Unconfirmed                    bool
	CreatedMS                      int64
}

func (e *Engine) latest(rows []ledger.Uplink) (checker, error) {
	all, err := e.indexRows(rows)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, r *Result) error {
		for pid, p := range e.products {
			t := all[key{pid, "property"}]
			for ids := range slices.Chunk(p.Devices, 100) {
				got, err := e.API.Latest(ctx, p.TenantID, ids)
				if err != nil {
					return err
				}
				for _, id := range ids {
					u := t[id]
					v := got[id]
					r.Compared++
					if v < u.MaxAckedSeq || v > u.MaxSentSeq {
						r.wrong(Issue{
							Kind: "latest", Device: id,
							Expected: min(max(v, u.MaxAckedSeq), u.MaxSentSeq), Actual: v,
						})
						r.retry = true
					}
				}
			}
		}
		return nil
	}, nil
}

func (e *Engine) downlink() (checker, error) {
	rows, err := e.Records.Downlinks()
	if err != nil {
		return nil, err
	}
	records := map[string]ledger.Downlink{}
	for _, row := range rows {
		if e.devices[row.DeviceID] == nil || !validID(row.ID) || records[row.ID].ID != "" ||
			row.Received < 1 || row.Executed < 0 {
			return nil, errors.New("下行记录中的设备、指令或次数非法")
		}
		records[row.ID] = row
	}
	return func(ctx context.Context, r *Result) error {
		if e.density {
			if err := e.commandWindows(r); err != nil {
				return err
			}
		}
		seen := map[string]bool{}
		for tenant := range e.tenants {
			if err := e.checkCommands(ctx, tenant, r, records, seen); err != nil {
				return err
			}
		}
		if e.baseline || e.outage {
			r.requireRows("cmd_log")
		}
		r.checkCommandMinutes()
		return e.checkReceived(ctx, r, records, seen)
	}, nil
}

// 指令列表以权威数据为准，北向超时而未收到指令标识的调用也需参与。
func (e *Engine) checkCommands(ctx context.Context, tenant string, r *Result,
	records map[string]ledger.Downlink, seen map[string]bool,
) error {
	pages := map[string]bool{}
	byProduct := map[*ledger.Product][]Command{}
	for token := ""; ; {
		if pages[token] {
			return errors.New("指令列表返回重复的分页标识")
		}
		pages[token] = true
		list, next, err := e.API.Commands(ctx, tenant, e.span, token)
		if err != nil {
			return err
		}
		if err := e.indexPage(tenant, r, records, seen, byProduct, list); err != nil {
			return err
		}
		if next == "" {
			break
		}
		token = next
	}
	// 归档独立枚举每个产品，包括 PG 空集。一次对账覆盖全部 REST 页。
	for _, p := range e.products {
		if p.TenantID == tenant {
			if err := e.archive(ctx, p, r, records, byProduct[p]); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkCommand(r *Result, c Command, d ledger.Downlink) {
	issue := Issue{Kind: "downlink", Device: c.Device, Mid: c.ID}
	if !slices.Contains([]string{"succeeded", "failed", "timeout", "expired", "canceled"}, c.State) {
		issue.Diagnosis = "指令尚未终结"
		r.retry = true
		r.wrong(issue)
		return
	}
	if d.ID != "" && d.DeviceID != c.Device {
		issue.Diagnosis = "指令与设备归属不一致"
		r.wrong(issue)
		return
	}
	if c.State == "succeeded" && c.ReplyCode != 200 {
		issue.Expected = 200
		issue.Actual = int64(c.ReplyCode)
		issue.Diagnosis = "成功指令应答码有误"
		r.wrong(issue)
		return
	}
	want := 0
	switch {
	case c.ReplyCode != 0:
		if d.Code != c.ReplyCode {
			issue.Expected = int64(c.ReplyCode)
			issue.Actual = int64(d.Code)
			issue.Diagnosis = "设备应答码不一致"
			r.wrong(issue)
			return
		}
		if !slices.Contains([]int{400, 429, 460, 501, 10001}, c.ReplyCode) {
			want = 1
		}
	case c.Unconfirmed || c.ErrorReason == "COMMAND_DELIVERY_UNKNOWN" || c.State == "timeout" || c.State == "expired":
		return
	}
	if d.Executed != want {
		issue.Expected = int64(want)
		issue.Actual = int64(d.Executed)
		issue.Diagnosis = "执行次数不符"
		r.wrong(issue)
	}
}

func (e *Engine) checkReceived(ctx context.Context, r *Result, records map[string]ledger.Downlink,
	seen map[string]bool,
) error {
	for id, d := range records {
		if d.Received > 1 {
			r.Repeated++
			// 服务调用的写出结果未知后不再重发，设备至多收到一次。透传帧不含方法，无法区分。
			if strings.HasPrefix(d.Method, "thing.service.") {
				r.wrong(Issue{
					Kind: "downlink", Device: d.DeviceID, Mid: id,
					Expected: 1, Actual: int64(d.Received), Diagnosis: "服务调用重复下发",
				})
			}
		}
		if d.Executed > 1 {
			r.wrong(Issue{
				Kind: "downlink", Device: d.DeviceID, Mid: id,
				Expected: 1, Actual: int64(d.Executed), Diagnosis: "重复执行",
			})
		}
		if seen[id] {
			continue
		}
		c, err := e.API.Command(ctx, e.devices[d.DeviceID].TenantID, id)
		if err != nil {
			return err
		}
		if c == nil || c.ID != id || c.Device != d.DeviceID || c.CreatedMS >= e.span.Start || c.CreatedMS <= 0 {
			r.Extra++
			r.issue(Issue{Kind: "downlink", Device: d.DeviceID, Mid: id, Actual: 1, Diagnosis: "设备收到多出的指令"})
		}
	}
	return nil
}

// archive 比较每条指令的最新修订。
func (e *Engine) archive(ctx context.Context, p *ledger.Product, r *Result,
	records map[string]ledger.Downlink, commands []Command,
) error {
	rows, err := e.TD.Archive(ctx, e.series(p, e.span))
	if err != nil {
		return err
	}
	found, repeated := latestRevisions(r, rows)
	r.recordRows("cmd_log", int64(len(commands)), int64(len(found))+repeated)
	r.Expected += int64(len(commands))
	r.Actual += int64(len(found)) + repeated
	for _, c := range commands {
		v, ok := found[c.ID]
		delete(found, c.ID)
		if !ok {
			r.Missing++
			r.retry = true
			r.issue(Issue{Kind: "cmd_log", Mid: c.ID, Device: c.Device, Expected: 1, Diagnosis: "缺少指令归档"})
			continue
		}
		if v != nil {
			e.compareArchive(r, c, v, records[c.ID])
		}
	}
	for mid, row := range found {
		r.Extra++
		issue := Issue{Kind: "cmd_log", Mid: mid, Diagnosis: "没有对应指令的归档"}
		if row != nil {
			issue.Device = row.Device
		}
		r.issue(issue)
	}
	return nil
}

// latestRevisions 返回每条指令的最新修订。归档中每个修订各占一行，同一修订出现两行才算重复，
// 重复归档的指令不计入注入生效样本。
func latestRevisions(r *Result, rows []Command) (found map[string]*Command, repeated int64) {
	type revision struct {
		id     string
		number int64
	}
	found = make(map[string]*Command, len(rows))
	seen := make(map[revision]bool, len(rows))
	bad := make(map[string]bool)
	for i := range rows {
		row := &rows[i]
		key := revision{row.ID, row.Revision}
		if seen[key] {
			repeated++
			bad[row.ID] = true
			r.Extra++
			r.issue(Issue{Kind: "cmd_log", Device: row.Device, Mid: row.ID, Diagnosis: "归档重复"})
			continue
		}
		seen[key] = true
		if prev := found[row.ID]; prev == nil || prev.Revision < row.Revision {
			found[row.ID] = row
		}
	}
	for id := range bad {
		found[id] = nil
	}
	return found, repeated
}

func (e *Engine) compareArchive(r *Result, c Command, v *Command, d ledger.Downlink) {
	if v.Device != c.Device || v.State != c.State || v.ReplyCode != c.ReplyCode ||
		v.ErrorReason != c.ErrorReason || v.Revision != c.Revision || v.CreatedMS != c.CreatedMS {
		r.wrong(Issue{
			Kind: "cmd_log", Mid: c.ID, Device: c.Device, Expected: c.Revision, Actual: v.Revision,
			Diagnosis: "指令设备、创建时间、状态、应答、失败原因或版本不一致",
		})
		r.retry = true
		return
	}
	if c.State == "succeeded" && c.ReplyCode == 200 && d.Code == c.ReplyCode && d.DeviceID == c.Device &&
		d.Executed == 1 {
		if e.span.includesRepeat(d) {
			r.RepeatedExecuted++
		}
		r.countCommand(c.CreatedMS, d.RepliedMS)
	}
}

// SDK 在运行区间结束后仍可能处理收尾流量，第二次收取必须也发生在本轮。
func (s Span) includesRepeat(d ledger.Downlink) bool {
	return d.Received > 1 && d.FirstMS >= s.Start && d.SecondMS >= d.FirstMS && d.SecondMS < s.End
}

func (e *Engine) indexPage(tenant string, r *Result, records map[string]ledger.Downlink,
	seen map[string]bool, byProduct map[*ledger.Product][]Command, list []Command,
) error {
	for _, c := range list {
		p := e.devices[c.Device]
		if p == nil {
			continue
		}
		if p.TenantID != tenant || !validID(c.ID) || seen[c.ID] ||
			c.CreatedMS < e.span.Start || c.CreatedMS >= e.span.End {
			return errors.New("指令列表包含非法或重复指令")
		}
		seen[c.ID] = true
		r.Compared++
		checkCommand(r, c, records[c.ID])
		byProduct[p] = append(byProduct[p], c)
	}
	return nil
}
