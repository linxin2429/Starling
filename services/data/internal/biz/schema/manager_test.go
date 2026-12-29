package schema

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

type managerState struct {
	actual                                                  map[Target][]Column
	due                                                     []Request
	begin, ddl, end                                         []Plan
	history                                                 []string
	errors                                                  []error
	handled                                                 []int64
	results                                                 []string
	age                                                     time.Duration
	trigger                                                 int
	beginErr, ddlErr, endErr, dueErr, routeErr, describeErr error
}

func (s *managerState) Begin(_ context.Context, p Plan) error {
	s.history = append(s.history, "begin")
	s.begin = append(s.begin, p)
	return s.beginErr
}

func (s *managerState) Complete(_ context.Context, p Plan, r *Request, err error) error {
	s.history = append(s.history, "finish")
	s.end = append(s.end, p)
	s.errors = append(s.errors, err)
	if r != nil {
		s.handled = append(s.handled, r.Sequence)
	}
	return s.endErr
}

func (s *managerState) Due(context.Context) ([]Request, time.Duration, error) {
	return s.due, 2 * time.Second, s.dueErr
}

func (s *managerState) Describe(_ context.Context, t Target) ([]Column, []Column, error) {
	if s.describeErr != nil {
		return nil, nil, s.describeErr
	}
	if cols, ok := s.actual[t]; ok {
		return cols, t.Tags(), nil
	}
	return nil, nil, ErrTableMissing
}

func (s *managerState) Ensure(_ context.Context, p Plan) error {
	s.history = append(s.history, "ddl")
	s.ddl = append(s.ddl, p)
	if s.ddlErr == nil {
		s.actual[p.Target] = p.Columns
	}
	return s.ddlErr
}

func (s *managerState) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return []route.Database{{Name: "iot_d30"}, {Name: "iot_d90"}}, s.routeErr
}

func managerFixture() (*Manager, *managerState, *models) {
	src := modelSource()
	state := &managerState{actual: make(map[Target][]Column)}
	m := &Manager{
		Clock: clock.Real(), Devices: []string{"iot_d30", "iot_d90"}, Store: state, Tables: state, Routes: state,
		Cache:   NewCache(src, Options{Clock: clock.Real()}),
		Guard:   func(ctx context.Context) error { state.trigger++; return ctx.Err() },
		Age:     func(age time.Duration) { state.age = age },
		Observe: func(source, result string) { state.results = append(state.results, source+"-"+result) },
	}
	return m, state, src
}

func TestFixedStartup(t *testing.T) {
	t.Parallel()
	m, s, _ := managerFixture()
	require.NoError(t, m.Initialize(t.Context()))
	require.Len(t, s.ddl, 19)
	for i := range s.ddl {
		p := &s.ddl[i]
		assert.True(t, p.Created)
		assert.Equal(t, Startup, p.Trigger)
		assert.Equal(t, Fixed(p.Stable), p.Columns)
		assert.Len(t, p.Changes, len(p.Columns))
		assert.Equal(t, []string{"begin", "ddl", "finish"}, s.history[3*i:3*i+3])
	}
	s.history = nil
	require.NoError(t, m.Initialize(t.Context()))
	assert.Len(t, s.ddl, 19)
	assert.Len(t, s.end, 19)
	for _, event := range s.history {
		assert.Equal(t, "begin", event)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, m.Initialize(ctx), context.Canceled)
}

func TestEvolveTable(t *testing.T) {
	t.Parallel()
	m, s, src := managerFixture()
	key := productKey()
	targ := ProductTable("iot_d30", key)
	s.actual[targ] = []Column{col("ts", "TIMESTAMP"), col("c_temp", "FLOAT"), text("c_sys__sample__first", 4)}
	require.NoError(t, m.Published(t.Context(), key, src.storage))
	require.Len(t, s.ddl, 4)
	assert.Equal(t, []string{
		"modify_column c_sys__sample__first VARCHAR(32) v1",
		"add_column c_sys__sample__last VARCHAR(64) v3",
	}, s.ddl[0].Changes)
	assert.False(t, s.ddl[0].Created)
	assert.True(t, s.ddl[1].Created)
	assert.Zero(t, src.calls)
	old := &Storage{Version: 1, Columns: src.storage.Columns[:1]}
	require.NoError(t, m.Published(t.Context(), key, old))
	assert.Len(t, s.ddl, 4)
	assert.Equal(t, int64(3), s.begin[2].Version)
	s.due = []Request{{Target: targ, Sequence: 1}}
	require.NoError(t, m.Process(t.Context()))
	assert.Equal(t, []int64{1}, s.handled)
	assert.Equal(t, 1, src.calls)
	assert.Equal(t, 2*time.Second, s.age)
	assert.Equal(t, "write_compensation-succeeded", s.results[8])
	require.NoError(t, m.Published(t.Context(), productKey(), &Storage{Version: 1}))
	assert.Len(t, s.ddl, 4)
}

func TestManagerErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		change func(*managerState)
		want   error
		result string
		ddls   int
	}{
		{func(s *managerState) { s.describeErr = ErrDatabaseMissing }, ErrDatabaseMissing, "DATABASE_MISSING", 0},
		{func(s *managerState) { s.beginErr = ErrConflict }, ErrConflict, "SCHEMA_CONFLICT", 0},
		{func(s *managerState) { s.ddlErr = ErrBudget }, ErrBudget, "ROW_BUDGET_EXCEEDED", 1},
		{func(s *managerState) { s.ddlErr = ErrTDUnavailable }, ErrTDUnavailable, "pending", 1},
		{func(s *managerState) { s.endErr = context.DeadlineExceeded }, context.DeadlineExceeded, "pending", 1},
	} {
		m, s, _ := managerFixture()
		s.due = []Request{{Target: ProductTable("iot_d90", productKey()), Sequence: 7}}
		tc.change(s)
		require.ErrorIs(t, m.Process(t.Context()), tc.want)
		assert.Equal(t, []string{Compensation + "-" + tc.result}, s.results)
		assert.Len(t, s.ddl, tc.ddls)
		assert.Len(t, s.end, 1)
		assert.Equal(t, []int64{7}, s.handled)
		if tc.ddls == 0 {
			assert.Empty(t, s.end[0].Changes)
		}
	}
	m, s, src := managerFixture()
	s.due = []Request{
		{Target: ProductTable("iot_d30", productKey()), Sequence: 11},
		{Target: Target{Database: TraceDatabase, Stable: Messages}, Sequence: 10},
	}
	src.err = ErrProductNotFound
	require.ErrorIs(t, m.Process(t.Context()), ErrProductNotFound)
	assert.Equal(t, []string{Compensation + "-PRODUCT_NOT_FOUND", Compensation + "-succeeded"}, s.results)
	assert.Equal(t, []int64{11, 10}, s.handled)
	assert.Len(t, s.ddl, 1)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, m.Process(ctx), context.Canceled)
}

func TestLeaseLoss(t *testing.T) {
	t.Parallel()
	for n := 1; n <= 3; n++ {
		m, s, _ := managerFixture()
		s.due = []Request{{Target: Target{Database: "iot_d30", Stable: Events}, Sequence: 2}}
		lost := errors.New("lost")
		m.Guard = func(context.Context) error {
			s.trigger++
			if s.trigger >= n {
				return lost
			}
			return nil
		}
		require.ErrorIs(t, m.Process(t.Context()), lost)
		require.Empty(t, s.handled)
		if n == 1 {
			assert.Empty(t, s.begin)
		}
		if n == 3 {
			require.Len(t, s.ddl, 1)
			require.ErrorIs(t, s.errors[0], lost)
		} else {
			assert.Empty(t, s.ddl)
		}
	}
}

func TestSerializedDDL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, _ := managerFixture()
		target := ProductTable("iot_d30", productKey())
		release, err := m.acquire(t.Context(), target)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 2)
		start := func(ctx context.Context) {
			go func() {
				done, err := m.acquire(ctx, target)
				if err == nil {
					done()
				}
				result <- err
			}()
		}
		start(ctx)
		start(t.Context())
		synctest.Wait()
		require.Empty(t, result)
		other, err := m.acquire(ctx, ProductTable("iot_d90", target.Product))
		require.NoError(t, err)
		other()
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		release()
		require.NoError(t, <-result)
		assert.Empty(t, m.active)
		_, err = m.acquire(ctx, target)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestProcessingLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, s, _ := managerFixture()
		s.dueErr = errors.New("pg")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		m.Run(ctx, func(err error) {
			assert.ErrorIs(t, err, s.dueErr)
			cancel()
		})
		assert.Equal(t, 200*time.Millisecond, time.Since(start))
	})
}

func TestDefinitionValidation(t *testing.T) {
	t.Parallel()
	m, s, src := managerFixture()
	require.ErrorIs(t, m.Published(t.Context(), productKey(), nil), ErrInvalidSchema)
	require.ErrorIs(t, m.Published(t.Context(), productKey(), &Storage{Version: 1, Columns: []tsl.Column{{
		Name: "c_bad", Type: tsl.ColumnVarchar, Length: tsl.RowBudgetBytes, FirstVersion: 1,
	}}}), ErrBudget)
	s.routeErr = errors.New("no route")
	require.ErrorIs(t, m.Published(t.Context(), productKey(), src.storage), s.routeErr)
	for _, target := range []Target{
		{Database: "unknown", Stable: Status},
		{Database: "iot_d30", Stable: Connections},
		{Database: "iot_trace", Stable: Messages, Product: productKey()},
		{Database: "iot_d90", Stable: "prop_0", Product: productKey()},
	} {
		require.ErrorIs(t, target.Validate(m.Devices), ErrInvalidSchema)
	}
	for _, typ := range []string{"BINARY", "", "NCHAR(2)", "VARCHAR(", "VARCHAR(-1)", "VARCHAR(X)"} {
		_, err := ParseType("v", typ)
		require.ErrorIs(t, err, ErrInvalidSchema)
	}
	for _, name := range []string{"", "C_Name", "c_", "c_v;", "c_" + strings.Repeat("a", 64)} {
		_, err := (&Storage{Version: 1, Columns: []tsl.Column{{Name: name, Type: tsl.ColumnInt, FirstVersion: 1}}}).start()
		require.ErrorIs(t, err, ErrInvalidSchema, name)
	}
	expected := map[string]string{"a": "VARCHAR(3)", "b": "INT"}
	require.NoError(t, MergeRegistration(expected, []Column{text("a", 2), col("c", "TIMESTAMP")}))
	assert.Equal(t, "VARCHAR(3)", expected["a"])
	require.NoError(t, MergeRegistration(expected, []Column{text("a", 4)}))
	assert.Equal(t, "VARCHAR(4)", expected["a"])
	require.ErrorIs(t, MergeRegistration(expected, []Column{text("b", 4)}), ErrConflict)
}

func TestConflict(t *testing.T) {
	t.Parallel()
	for _, mutate := range []func(cols, tags []Column){
		func(cols, _ []Column) { cols[1].PrimaryKey = false },
		func(cols, _ []Column) { cols[0].Kind = "DOUBLE" },
		func(cols, _ []Column) { cols[3].Kind = "BOOL" },
		func(_, tags []Column) { tags[1].Name = "other" },
	} {
		before := Fixed(Commands)
		tags := Tags()
		mutate(before, tags)
		p := Plan{Columns: Fixed(Commands)}
		require.ErrorIs(t, p.diff(before, tags, false), ErrConflict)
	}
	p := Plan{Columns: Fixed(Commands)}
	require.ErrorIs(t, p.diff(slices.Clone(p.Columns), nil, false), ErrConflict)
}
