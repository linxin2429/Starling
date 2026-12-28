//go:build integration

package p3

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/bbolt"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

// 此宿主仅验证 ADR-0016 的存储边界。无网络、真实动作端口或生产部署入口。
const (
	seen    = "inputs"
	states  = "rstate/1"
	waits   = "waits"
	results = "results"
	actions = "actions"
)

type failure string

func (f failure) Error() string { return string(f) }

const (
	abortBeforeCommit failure = "决议写完但尚未提交"
	lostCommitAck     failure = "已落盘但提交确认丢失"
	staleRevision     failure = "修订冲突"
	divergentValue    failure = "同修订异值"
	conflictingInput  failure = "同输入身份异内容"
	invalidWait       failure = "状态头与登记不一致"
	invalidCheckpoint failure = "状态身份或修订不符"
	missingCapability failure = "宿主不具备该版本所需能力"
)

type localHost struct {
	db     *bbolt.DB
	queue  []scheduled
	active map[re.StateKey]activation
}

type scheduled struct {
	Key   re.StateKey
	Timer re.TimerIntent
}

func openHost(path string) (*localHost, error) {
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	h := &localHost{db: db, active: make(map[re.StateKey]activation)}
	err = db.Update(func(tx *bbolt.Tx) error {
		// 既有库不允许补建空桶，否则未知版本或丢失的状态会被误当成从未处理。
		first, _ := tx.Cursor().First()
		for _, name := range []string{seen, states, waits, results, actions} {
			if first == nil {
				if _, err := tx.CreateBucket([]byte(name)); err != nil {
					return err
				}
			} else if tx.Bucket([]byte(name)) == nil {
				return invalidCheckpoint
			}
		}
		return nil
	})
	if err == nil {
		err = h.restore()
	}
	if err != nil {
		if closeErr := db.Close(); closeErr != nil {
			return nil, fmt.Errorf("恢复失败 %w，关闭失败 %w", err, closeErr)
		}
		return nil, err
	}
	return h, nil
}

// 恢复时独立核对状态与登记的双向引用。bbolt 管理的键和值均在读事务内解码。
func (h *localHost) restore() error {
	var queue []scheduled
	err := h.db.View(func(tx *bbolt.Tx) error {
		pending := tx.Bucket([]byte(waits))
		err := tx.Bucket([]byte(states)).ForEach(func(k, v []byte) error {
			var s re.Snapshot
			if err := s.UnmarshalBinary(v); err != nil {
				return err
			}
			key, err := encode(s.Key)
			if err != nil || !bytes.Equal(k, key) {
				return invalidCheckpoint
			}
			timer, err := readTimer(pending.Get(k), s)
			if err == nil && !timer.FireTime.IsZero() {
				queue = append(queue, scheduled{Key: s.Key, Timer: timer})
			}
			return err
		})
		if err == nil && len(queue) != pending.Stats().KeyN {
			return invalidWait
		}
		return err
	})
	if err != nil {
		return err
	}
	slices.SortFunc(queue, func(a, b scheduled) int {
		x, y := a.Key, b.Key
		return cmp.Or(a.Timer.FireTime.Compare(b.Timer.FireTime),
			cmp.Compare(x.TenantID, y.TenantID), cmp.Compare(x.BindingID, y.BindingID),
			cmp.Compare(x.ObjectType, y.ObjectType), cmp.Compare(x.ObjectID, y.ObjectID),
			cmp.Compare(x.NodeID, y.NodeID), cmp.Compare(x.Epoch, y.Epoch))
	})
	h.queue = queue
	return nil
}

// 同时用于提交前和重开时校验，防止状态已写入而定时登记缺失。
func readTimer(raw []byte, s re.Snapshot) (re.TimerIntent, error) {
	var timer re.TimerIntent
	if s.FireTime.IsZero() {
		if raw != nil {
			return timer, invalidWait
		}
		return timer, nil
	}
	if json.Unmarshal(raw, &timer, json.RejectUnknownMembers(true)) != nil ||
		timer.Cancel || timer.Generation != s.Generation || !s.FireTime.Equal(timer.FireTime) {
		return timer, invalidWait
	}
	return timer, nil
}

// seed 只将测试向量的非零初始检查点写入空库，不允许覆盖已提交的修订。
func (h *localHost) seed(before re.Snapshot) error {
	if before.Revision == 0 {
		return nil
	}
	key, err := encode(before.Key)
	if err != nil {
		return err
	}
	err = h.db.Update(func(tx *bbolt.Tx) error {
		if tx.Bucket([]byte(states)).Get(key) != nil {
			return staleRevision
		}
		if !before.FireTime.IsZero() {
			timer := re.TimerIntent{Generation: before.Generation, FireTime: before.FireTime}
			if err := putRecord(tx, waits, key, timer); err != nil {
				return err
			}
		}
		return putState(tx, key, before)
	})
	if err != nil {
		return err
	}
	return h.restore()
}

func encode(value any) ([]byte, error) {
	return json.Marshal(value, json.Deterministic(true))
}

func putRecord(tx *bbolt.Tx, name string, key []byte, value any) error {
	data, err := encode(value)
	if err != nil {
		return err
	}
	return tx.Bucket([]byte(name)).Put(key, data)
}

func putState(tx *bbolt.Tx, key []byte, state re.Snapshot) error {
	data, err := state.MarshalBinary()
	if err != nil {
		return err
	}
	return tx.Bucket([]byte(states)).Put(key, data)
}

// compareState 先校验完整的 int64 修订，再校验同版本载荷。所有计算以事务内重读的检查点为准。
func compareState(tx *bbolt.Tx, key []byte, expected re.Snapshot) (re.Snapshot, error) {
	data := tx.Bucket([]byte(states)).Get(key)
	if data == nil && expected.Revision == 0 {
		return expected, nil
	}
	if data == nil {
		return re.Snapshot{}, staleRevision
	}
	var stored re.Snapshot
	if err := stored.UnmarshalBinary(data); err != nil {
		return re.Snapshot{}, err
	}
	if stored.Revision != expected.Revision {
		return re.Snapshot{}, staleRevision
	}
	old, err := expected.MarshalBinary()
	if err != nil {
		return re.Snapshot{}, err
	}
	if !bytes.Equal(old, data) {
		return re.Snapshot{}, divergentValue
	}
	return stored, nil
}

// 不把重投时刻或已推进的修订纳入幂等身份。重复 MID 必须对应同一计划和冻结投影。
type delivery struct {
	plan  *re.Plan
	prior re.Snapshot
	frame re.Frame
	input re.Stimulus
}

func (d delivery) inputID() ([]byte, error) {
	return encode(struct {
		Key re.StateKey
		MID string
	}{d.prior.Key, d.input.Envelope.MID})
}

func (d delivery) admit(tx *bbolt.Tx, key []byte) (duplicate bool, err error) {
	d.input.Now = time.Time{}
	raw, err := encode(struct {
		Plan  [32]byte
		Frame re.Frame
		Input re.Stimulus
	}{d.plan.Digest(), d.frame, d.input})
	if err != nil {
		return false, err
	}
	digest := sha256.Sum256(raw)
	index := tx.Bucket([]byte(seen))
	if old := index.Get(key); old != nil {
		if !bytes.Equal(old, digest[:]) {
			return false, conflictingInput
		}
		return true, nil
	}
	return false, index.Put(key, digest[:])
}

// 登记只消费已核实的到期。旧代次即使换 MID 也须经 Step 复核，不得抹除本代待办。
func saveChange(tx *bbolt.Tx, key []byte, before re.Snapshot, kind re.StimulusKind, d re.Decision) error {
	if !d.Changed {
		return nil
	}
	if d.Next.Key != before.Key || d.Next.Revision != before.Revision+1 {
		return invalidCheckpoint
	}
	if err := putState(tx, key, d.Next); err != nil {
		return err
	}
	if kind == re.Wake || d.Timer != nil && d.Timer.Cancel {
		if err := tx.Bucket([]byte(waits)).Delete(key); err != nil {
			return err
		}
	}
	if d.Timer != nil && !d.Timer.Cancel {
		if err := putRecord(tx, waits, key, d.Timer); err != nil {
			return err
		}
	}
	_, err := readTimer(tx.Bucket([]byte(waits)).Get(key), d.Next)
	return err
}

func saveDecision(tx *bbolt.Tx, id []byte, d re.Decision) error {
	if err := putRecord(tx, results, id, d); err != nil {
		return err
	}
	for i := range d.Actions {
		intent := &d.Actions[i]
		key := slices.Concat(id, []byte{0}, []byte(intent.Path))
		if tx.Bucket([]byte(actions)).Get(key) != nil {
			return conflictingInput
		}
		if err := putRecord(tx, actions, key, intent); err != nil {
			return err
		}
	}
	return nil
}

// apply 在一次写事务内接管输入、检查点、待办、决定与输出意图。
// 任一写入失败均回滚。提交确认丢失时，调用方必须重开库并按原身份重投。
func (h *localHost) apply(ctx context.Context, d delivery, inject failure) (re.Decision, bool, error) {
	if !h.active[d.prior.Key].covers(d) {
		return re.Decision{}, false, missingCapability
	}
	id, err := d.inputID()
	if err != nil {
		return re.Decision{}, false, err
	}
	var (
		decision  re.Decision
		duplicate bool
	)
	err = h.db.Update(func(tx *bbolt.Tx) error {
		dup, err := d.admit(tx, id)
		if err != nil || dup {
			duplicate = dup
			return err
		}
		key, err := encode(d.prior.Key)
		if err != nil {
			return err
		}
		before, err := compareState(tx, key, d.prior)
		if err != nil {
			return err
		}
		if _, err := readTimer(tx.Bucket([]byte(waits)).Get(key), before); err != nil {
			return err
		}
		decision, err = d.plan.Step(ctx, d.frame, before, d.input)
		if err != nil {
			return err
		}
		if err := saveChange(tx, key, before, d.input.Kind, decision); err != nil {
			return err
		}
		if err := saveDecision(tx, id, decision); err != nil {
			return err
		}
		if inject == abortBeforeCommit {
			return inject
		}
		return ctx.Err()
	})
	if err != nil || duplicate {
		return re.Decision{}, duplicate, err
	}
	if inject == lostCommitAck {
		return re.Decision{}, false, inject
	}
	if err := h.restore(); err != nil {
		return re.Decision{}, false, err
	}
	return decision, false, nil
}
