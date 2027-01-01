package biz

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

// 单个身份的顺序模型只维护最高版本、结束状态和到期时刻，不调用生产的判定函数。
type reference struct {
	ver         int64
	state       State
	due, ended  time.Time
	body        byte
	fire        uuid.UUID
	supplements []uuid.UUID
}

func (m *reference) change(t *testing.T, x byte, got Result, now time.Time) {
	v := int64(x & 7)
	old := m.ver
	due := now.Add(time.Duration((x>>3)&3) * time.Second)
	body := (x >> 5) & 1
	pending := m.state == Pending
	overdue := pending && !m.due.After(now)
	expected := NotFound
	if x>>6 == 0 {
		switch {
		case v < old || (v == old && (!pending || overdue)):
			expected = Superseded
		case v == old:
			expected = Unchanged
			require.Equal(t, m.fire, got.FireID)
		default:
			expected = Replaced
			if old == -1 {
				expected = Created
			}
			if overdue {
				m.supplements = append(m.supplements, m.fire)
			}
			require.NotEqual(t, m.fire, got.FireID)
			require.NotEqual(t, uuid.Nil, got.FireID)
			m.ver, m.state, m.due, m.body, m.fire = v, Pending, due, body, got.FireID
		}
	} else {
		bounded := x&8 != 0
		switch {
		case pending && bounded && v < old:
			expected = KeptNewer
		case pending:
			expected = CancelSucceeded
			if overdue {
				m.supplements = append(m.supplements, m.fire)
			}
			m.state, m.ended = Canceled, now
		}
		if bounded && v > old {
			m.ver, m.ended = v, now
			if old == -1 {
				m.state = Canceled
			}
		}
	}
	require.Equal(t, expected, got.Outcome)
	require.Equal(t, max(int64(0), m.ver), got.CurrentVersion)
}

func (m *reference) advance(x byte, b *testBook, key identity, c *clock.Fake) {
	switch x & 3 {
	case 0:
		c.Advance(time.Duration(x>>2&15) * time.Second)
	case 1:
		c.Advance(Retention + time.Second)
	case 2:
		if m.state == Pending && !m.due.After(c.Now()) {
			m.state, m.ended = Fired, c.Now()
			b.rows[key].State, b.rows[key].EndedAt = m.state, m.ended
		}
	case 3:
		if m.state != Pending && c.Since(m.ended) > Retention {
			m.ver, m.state = -1, ""
			delete(b.rows, key)
		}
	}
}

func FuzzTimerModel(f *testing.F) {
	f.Add([]byte{1, 2, 66, 3, 130, 131, 67, 129, 131, 5})
	f.Add([]byte{8, 8, 9, 32, 129, 77, 5, 6, 7, 128, 130, 131})
	// 同版本以不同内容、到期后以相同内容再登记。
	f.Add([]byte{9, 49, 9, 132, 1, 49})
	f.Fuzz(func(t *testing.T, actions []byte) {
		if len(actions) > 256 {
			return
		}
		c := clock.NewFake(time.Unix(1700000000, 0))
		b := newBook()
		r := b.registrar(c, 500)
		key := identity{account{"svc", uuid.Max}, Key{"kind", "k"}}
		m := &reference{ver: -1}
		for len(actions) > 0 {
			action := actions[0] >> 6
			if action > 1 {
				m.advance(actions[0], b, key, c)
				actions = actions[1:]
				continue
			}
			n := 1
			for n < len(actions) && actions[n]>>6 == action {
				n++
			}
			results := modelBatch(t, r, key, c.Now(), actions[:n])
			for i, x := range actions[:n] {
				m.change(t, x, results[i], c.Now())
			}
			require.LessOrEqual(t, len(b.rows), 1)
			if m.ver >= 0 {
				row := b.rows[key]
				require.NotNil(t, row)
				require.Equal(t, m.ver, row.Version)
				require.Equal(t, m.state, row.State)
				if row.State == Pending {
					require.Equal(t, m.fire, row.FireID)
					require.True(t, m.due.Equal(row.FireAt))
					require.Equal(t, []byte{m.body}, row.Payload)
				}
			} else {
				require.Empty(t, b.rows)
			}
			require.Len(t, b.supplement, len(m.supplements))
			for i, fire := range m.supplements {
				require.Equal(t, fire, b.supplement[i].FireID)
			}
			actions = actions[n:]
		}
	})
}

func modelBatch(t *testing.T, r *Registrar, k identity, now time.Time, actions []byte) []Result {
	t.Helper()
	var specs []Spec
	var refs []Ref
	for _, x := range actions {
		v := int64(x & 7)
		if x>>6 == 0 {
			specs = append(specs, Spec{
				TenantID: k.tenant, Key: k.Key, Version: v, Payload: []byte{(x >> 5) & 1},
				FireAt: now.Add(time.Duration((x>>3)&3) * time.Second),
			})
		} else {
			ref := Ref{TenantID: k.tenant, Key: k.Key}
			if x&8 != 0 {
				ref.MaxVersion = &v
			}
			refs = append(refs, ref)
		}
	}
	var got []Result
	var err error
	if len(specs) > 0 {
		got, err = r.Schedule(t.Context(), k.owner, specs)
	} else {
		got, err = r.Cancel(t.Context(), k.owner, refs)
	}
	require.NoError(t, err)
	return got
}
