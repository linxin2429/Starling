package ruletest_test

import (
	"bytes"
	"crypto/sha256"
	"os"
	"testing"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/ruleengine/ruletest"
)

func TestGoldenDecisions(t *testing.T) {
	all := ruletest.Load(t)
	for i := range all {
		c := &all[i]
		t.Run(c.Name, func(t *testing.T) {
			state := c.Initial
			for j := range c.Steps {
				step := &c.Steps[j]
				got, err := c.Plan.Step(t.Context(), step.Frame, state, step.Stimulus)
				if err != nil {
					t.Fatalf("第 %d 次提交: %v", j+1, err)
				}
				step.Check(t, got)
				if got.Changed {
					data, err := got.Next.MarshalBinary()
					if err != nil {
						t.Fatal(err)
					}
					want, err := step.Expected.Next.MarshalBinary()
					if err != nil || !bytes.Equal(data, want) {
						t.Fatalf("第 %d 次检查点字节不同: %v", j+1, err)
					}
					if got.Cursor != nil {
						cursor, err := got.Cursor.MarshalBinary()
						if err != nil {
							t.Fatal(err)
						}
						wantCursor, err := step.Expected.Cursor.MarshalBinary()
						if err != nil || !bytes.Equal(cursor, wantCursor) {
							t.Fatalf("第 %d 次游标字节不同: %v", j+1, err)
						}
					}
					var restored re.Snapshot
					if err := restored.UnmarshalBinary(data); err != nil {
						t.Fatal(err)
					}
					state = restored
				}
			}
		})
	}
}

// 留存第一版的规范正文，确保升级后的读取器仍能恢复历史高修订和挂起动作。
// 外层只有固定版本前缀与正文摘要，无需把二进制产物放进仓库。
func TestVersionOneCheckpoint(t *testing.T) {
	c := ruletest.Load(t)[0]
	want := c.Steps[2].Expected
	body, err := os.ReadFile("../testdata/v1/snapshot.json")
	if err != nil {
		t.Fatal(err)
	}
	var snapshot re.Snapshot
	if err := snapshot.UnmarshalBinary(versionOne("rstate/1", body)); err != nil {
		t.Fatal(err)
	}
	stored, err := want.Next.MarshalBinary()
	if err != nil || !bytes.Equal(stored, versionOne("rstate/1", body)) {
		t.Fatal("存档与固定向量不一致", err)
	}
	body, err = os.ReadFile("../testdata/v1/cursor.json")
	if err != nil {
		t.Fatal(err)
	}
	var cursor re.Cursor
	if err := cursor.UnmarshalBinary(versionOne("rcursor/1", body)); err != nil {
		t.Fatal(err)
	}
	stored, err = want.Cursor.MarshalBinary()
	if err != nil || !bytes.Equal(stored, versionOne("rcursor/1", body)) {
		t.Fatal("游标与固定向量不一致", err)
	}
	stale := c.Steps[3]
	got, err := c.Plan.Step(t.Context(), stale.Frame, snapshot, stale.Stimulus)
	if err != nil {
		t.Fatal(err)
	}
	stale.Check(t, got)
	got, err = c.Plan.Resume(t.Context(), cursor, re.Receipt{Path: "hot", Revision: 1, Time: cursor.EventTime, Status: "ACCEPTED"})
	if err != nil || got.Outcome != "SUCCEEDED" || len(got.Actions) > 0 {
		t.Fatal(got, err)
	}
}

func versionOne(header string, body []byte) []byte {
	body = bytes.TrimSpace(body)
	digest := sha256.Sum256(body)
	return append(append([]byte(header), digest[:]...), body...)
}
