// Package ruletest 只供测试导入，按版本装入纯内核、云端存储和独立测试宿主共用的规范样例。
// 期望取自人工列举的状态、逻辑时刻和因果关系，适配器不能使用实际输出更新期望。
package ruletest

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

// Case 是固定版本的一次完整提交序列，Initial 尚未应用首个输入。
type Case struct {
	Name    string
	Plan    *re.Plan
	Initial re.Snapshot
	Steps   []Step
}

// Step 按数组顺序依次提交，包含已冻结的观测和独立给定的完整期望。
type Step struct {
	Frame    re.Frame
	Stimulus re.Stimulus
	Expected re.Decision
}

// Check 逐步核对决定，空集合与经过存储往返的 nil 集合等价。
func (s *Step) Check(t testing.TB, got re.Decision) {
	t.Helper()
	wantBytes, err := json.Marshal(s.Expected, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	gotBytes, err := json.Marshal(got, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("提交 %s 的决定不同\n取得 %s\n期望 %s", s.Stimulus.Envelope.MID, gotBytes, wantBytes)
	}
}

// Load 返回彼此独立的样例，每次调用都重新装入文件并校验版本。
func Load(t testing.TB) []Case {
	t.Helper()
	data, err := readExamples()
	if err != nil {
		t.Fatal(err)
	}
	var set examples
	if err := json.Unmarshal(data, &set, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if set.Encoding != "rstate/1" || set.Definition.FormatVersion != 1 || len(set.Cases) == 0 {
		t.Fatal("非法向量版本")
	}
	all := make([]Case, 0, len(set.Cases))
	for i := range set.Cases {
		all = append(all, set.build(t, &set.Cases[i]))
	}
	return all
}

// 测试宿主分属多个 Go 模块，不能依赖 go.work、源码绝对路径或构建器保存的文件名。
func readExamples() ([]byte, error) {
	dir, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	for {
		data, err := fs.ReadFile(os.DirFS(dir), "pkg/ruleengine/testdata/v1/hold.json")
		if err == nil || !os.IsNotExist(err) {
			return data, err
		}
		if dir == filepath.Dir(dir) {
			return nil, err
		}
		dir = filepath.Dir(dir)
	}
}

type examples struct {
	Encoding   string
	Base       time.Time
	Definition re.Definition
	Cases      []example
}

type example struct {
	ID              int
	Name            string
	Lateness        int64
	InitialRevision int64
	PossiblyActive  bool
	Commits         []commit
}

type commit struct {
	Now                 int64
	Sample              int64
	Temp                float64
	Backfill, Simulated bool
	Fire                int64
	Generation          int64
	Want                expectation
}

type expectation struct {
	Revision, Generation                int64
	Queue                               []int
	Watermark, Deadline, Fire, SignalAt int64
	First, Last, Count                  int
	Active, Possible, Recovering        bool
	Timer, Signal, Reason               string
	Eval                                []re.Truth
	Ignore, Unchanged                   bool
}

func (set *examples) at(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return set.Base.Add(time.Duration(ms) * time.Millisecond)
}

func (ex *example) uuid(seq int) string {
	// 每条向量使用互不相交的租户、绑定和 MID，允许各宿主独立重放。
	return fmt.Sprintf("019bbd03-5400-7000-8000-%06d%06d", ex.ID, seq)
}

func (set *examples) build(t testing.TB, ex *example) Case {
	t.Helper()
	def := set.Definition
	def.Nodes[0].Window.Lateness = new(time.Duration(ex.Lateness) * time.Millisecond)
	p, ds := re.Compile(t.Context(), def, re.Schema{}, re.Capabilities{Managed: true})
	if p == nil || len(ds) != 0 {
		t.Fatal(ds)
	}
	params, ds := p.Bind(nil, nil)
	if len(ds) != 0 {
		t.Fatal(ds)
	}
	initial := re.Snapshot{
		Key: re.StateKey{
			TenantID: ex.uuid(1), BindingID: ex.uuid(2), ObjectType: "DEVICE",
			ObjectID: ex.uuid(3), Epoch: ex.uuid(4), NodeID: def.EntryID,
		},
		ValidFrom: set.Base, Semantic: p.StateDigest(params), Revision: ex.InitialRevision,
		PossiblyActive: ex.PossiblyActive,
	}
	c := Case{Name: ex.Name, Plan: p, Initial: initial, Steps: make([]Step, len(ex.Commits))}
	for i := range ex.Commits {
		step := &c.Steps[i]
		in := &ex.Commits[i]
		step.Frame = re.Frame{Params: params}
		step.Stimulus = set.stimulus(ex, i, in)
		step.Expected = set.expected(&c, i, &in.Want)
	}
	return c
}

func (set *examples) stimulus(ex *example, i int, in *commit) re.Stimulus {
	e := re.Envelope{
		TenantID: ex.uuid(1), BindingID: ex.uuid(2), ObjectID: ex.uuid(3), DeviceID: ex.uuid(3),
		ProductID: ex.uuid(5), MID: ex.uuid(i + 10), ReceiveTime: set.at(in.Now),
		Source: re.Property, Backfill: in.Backfill, Simulated: in.Simulated,
	}
	if in.Fire != 0 {
		e.EventTime = set.at(in.Fire)
		return re.Stimulus{
			Kind: re.Wake, Envelope: e, FireTime: e.EventTime, Now: e.ReceiveTime, Generation: in.Generation,
		}
	}
	e.EventTime = set.at(in.Sample)
	e.Fields = map[string]re.Reading{"temp": {
		Value: re.Value{Type: re.Double, Double: in.Temp}, Unit: "℃", SampleTime: e.EventTime,
		ModelVersion: 1, Eligible: true, Proven: true, Complete: true,
	}}
	return re.Stimulus{Kind: re.Observe, Envelope: e, Now: e.ReceiveTime}
}
