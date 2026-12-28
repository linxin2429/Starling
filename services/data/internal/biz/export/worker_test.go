package export

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json/v2"
	"encoding/xml"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type testExport struct {
	Repository
	query.Targets
	api                                            *Service
	clock                                          *clock.Fake
	spec                                           Spec
	task                                           Task
	selection                                      Selection
	grantEpoch                                     int64
	removed, disabled, expired                     bool
	authErr, storeErr                              error
	objects                                        map[uuid.UUID][]byte
	parts                                          map[int][]byte
	result                                         []byte
	writes, aborts, issues, signed, checks, series int
	measure                                        map[string]int64
	seqRows                                        int
}

func newTestExport(t *testing.T, format string) (context.Context, *testExport) {
	t.Helper()
	now := time.Unix(1800000000, 0).UTC()
	f := &testExport{
		clock: clock.NewFake(now), grantEpoch: 3, objects: map[uuid.UUID][]byte{}, parts: map[int][]byte{},
		measure: map[string]int64{},
		selection: Selection{
			Format: format, Source: Raw, ProductID: idgen.New(), Devices: []uuid.UUID{idgen.New()},
			Paths: []string{"seq", "label"},
			Range: query.Range{Start: now.Add(-time.Minute), End: now},
		},
	}
	vis := query.NewVisibility(f, time.Second, f.clock)
	t.Cleanup(vis.Close)
	f.api = &Service{
		Clock: f.clock, Repo: f, Files: f, Source: f, DownloadTTL: 5 * time.Minute,
		Access:  grant.Service{IAM: f, Visibility: vis},
		Enabled: func(uuid.UUID) bool { return !f.disabled },
		Observe: func(_ context.Context, s string, n int64) { f.measure[s] += n },
	}
	p := &principal.Principal{
		Type: principal.TypeApp, ID: idgen.NewString(), TenantID: idgen.NewString(),
		DataScope: principal.ScopeAll, AccessKeyRef: idgen.NewString(), AppRevision: 2,
	}
	return principal.WithPrincipal(t.Context(), p), f
}

func (f *testExport) Check(_ context.Context, g grant.Snapshot) (grant.Snapshot, error) {
	f.checks++
	g.UV, g.PV = 1, 2
	g.Scope = query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true, OrgTreeVersion: 3}
	g.Epochs = grant.Epochs{Tenant: 1, Principal: 2, Grant: f.grantEpoch}
	g.CanDispatch = func() bool { return !f.expired }
	return g, f.authErr
}

func (f *testExport) CurrentTargets(_ context.Context, _ query.Actor, sel query.Selection) (query.TargetPage,
	error,
) {
	out := query.TargetPage{}
	if !f.removed {
		for _, id := range sel.IDs {
			out.Items = append(out.Items, query.Device{Target: query.Target{
				DeviceID:  id,
				ProductID: f.selection.ProductID,
			}})
		}
	}
	return out, nil
}

func (f *testExport) CreateExport(_ context.Context, _ grant.Request, s Spec) (Task, error) {
	f.spec = s
	f.task = Task{
		ID: idgen.New(), State: "queued", Creator: s.Grant.Creator(), Format: s.Format,
		Created: f.clock.Now(),
	}
	return f.task, nil
}

func (f *testExport) LoadSpec(context.Context, uuid.UUID, uuid.UUID) (Spec, error) {
	return f.spec, nil
}

func (f *testExport) GetExport(context.Context, grant.Snapshot, uuid.UUID) (Task, error) {
	return f.task, nil
}

func (f *testExport) CancelExport(context.Context, grant.Snapshot, grant.Request, uuid.UUID) (Task, error) {
	f.task.State = "canceled"
	return f.task, nil
}

func (f *testExport) RecordIssue(context.Context, grant.Request, Task) error {
	f.issues++
	return f.storeErr
}
func (f *testExport) Ready(context.Context, uuid.UUID) error { return f.storeErr }

func (f *testExport) Begin(context.Context, File) (string, error) { return "upload-1", f.storeErr }
func (f *testExport) Put(_ context.Context, _ File, id uuid.UUID, b []byte) error {
	f.writes++
	f.objects[id] = bytes.Clone(b)
	return f.storeErr
}

func (f *testExport) Get(_ context.Context, _ File, id uuid.UUID, _ int) ([]byte, error) {
	return bytes.Clone(f.objects[id]), f.storeErr
}

func (f *testExport) Remove(_ context.Context, _ File, id uuid.UUID) error {
	delete(f.objects, id)
	return f.storeErr
}
func (f *testExport) Abort(context.Context, File, string) error { f.aborts++; return f.storeErr }
func (f *testExport) Upload(_ context.Context, _ File, _ string, n int, b []byte) (string, error) {
	if prior, ok := f.parts[n]; ok && !bytes.Equal(prior, b) {
		return "", ErrCheckpoint
	}
	f.parts[n] = bytes.Clone(b)
	return "tag" + strconv.Itoa(n), f.storeErr
}

func (f *testExport) Complete(_ context.Context, _ File, _ string, parts []Part, size int64) error {
	f.result = nil
	for _, p := range parts {
		if p.ETag != "tag"+strconv.Itoa(p.Number) {
			return ErrCheckpoint
		}
		f.result = append(f.result, f.parts[p.Number]...)
	}
	if int64(len(f.result)) != size {
		return ErrCheckpoint
	}
	return f.storeErr
}

func (f *testExport) Head(_ context.Context, _ File, n int64) error {
	if n != int64(len(f.result)) {
		return ErrCheckpoint
	}
	return nil
}

func (f *testExport) Sign(_ context.Context, _ File, d time.Duration) (Download, error) {
	f.signed++
	return Download{URL: "private", Expires: f.clock.Now().Add(d)}, f.storeErr
}

func (f *testExport) Validate(context.Context, query.Actor, Selection) ([32]byte, error) {
	return [32]byte{5}, nil
}

func (f *testExport) Page(_ context.Context, _ query.Actor, s Selection, pos Position, _ int,
	emit func(query.Cursor, []string) error,
) (bool, error) {
	for i := range 2 {
		ts := s.Start.Add(time.Duration(i) * time.Second)
		if err := emit(query.Cursor{TS: ts}, []string{
			s.device(pos.Device), integer(ts.UnixMilli()),
			"9007199254740993", "\\\" \\n +1",
		}); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (f *testExport) Series(_ context.Context, _ query.Actor, s Selection, pos Position, index int,
	emit func(int64, []string) error,
) error {
	f.series++
	for i := range f.seqRows {
		ts := s.Start.UnixMilli() + int64(i)
		if err := emit(ts, []string{s.device(pos.Device), s.Paths[index], integer(ts)}); err != nil {
			return err
		}
	}
	return nil
}

func (f *testExport) start(ctx context.Context, t *testing.T) Work {
	t.Helper()
	raw, err := json.Marshal(f.selection)
	require.NoError(t, err)
	var q Selection
	require.NoError(t, json.Unmarshal(raw, &q))
	task, err := f.api.Start(ctx, q, uuid.New())
	require.NoError(t, err)
	return Work{
		File:    File{Tenant: f.spec.Grant.TenantID, Task: task.ID, Format: q.Format},
		Creator: task.Creator, Created: task.Created, First: true,
	}
}

func (f *testExport) advance(ctx context.Context, t *testing.T, w *Work) bool {
	t.Helper()
	out, err := f.api.Prepare(ctx, *w)
	require.NoError(t, err)
	require.True(t, out.Lease())
	require.GreaterOrEqual(t, out.Progress, w.Progress)
	if out.Result != nil {
		require.Equal(t, 100, out.Progress)
		require.Equal(t, int64(len(f.result)), out.Result.Size)
		f.task.State = "succeeded"
		f.task.Result = out.Result
		return true
	}
	w.Checkpoint, w.Progress, w.First = out.Checkpoint, out.Progress, false
	return false
}

func TestExportStateMachine(t *testing.T) {
	for _, format := range []string{CSV, XLSX} {
		t.Run(format, func(t *testing.T) {
			ctx, f := newTestExport(t, format)
			w := f.start(ctx, t)
			for range 4 {
				require.False(t, f.advance(ctx, t, &w))
			}
			require.Equal(t, 99, w.Progress)
			require.True(t, f.advance(ctx, t, &w))
			require.True(t, f.advance(ctx, t, &w))
			require.Equal(t, int64(2), f.task.Result.Rows)
			require.Equal(t, f.measure["final"], int64(len(f.result)))
			verifyFile(t, f)
			require.NoError(t, f.api.Cleanup(ctx, w.File, w.Checkpoint, true))
			require.Empty(t, f.objects)
			require.Zero(t, f.aborts)
		})
	}
}

func verifyFile(t *testing.T, f *testExport) {
	t.Helper()
	if f.selection.Format == CSV {
		rows, err := readCSV(f.result)
		require.NoError(t, err)
		require.Equal(t, f.selection.header(), rows[0])
		require.Equal(t, "9007199254740993", rows[2][2])
		require.Equal(t, 3, bytes.Count(f.result, []byte("\r\n")))
		return
	}
	archive, err := zip.NewReader(bytes.NewReader(f.result), int64(len(f.result)))
	require.NoError(t, err)
	require.Len(t, archive.File, 5)
	file, err := archive.Open("xl/worksheets/sheet1.xml")
	require.NoError(t, err)
	data, err := io.ReadAll(io.LimitReader(file, 1<<20))
	require.NoError(t, err)
	require.NoError(t, file.Close())
	var sheet struct {
		Rows []struct {
			N     int      `xml:"r,attr"`
			Cells []string `xml:"c>is>t"`
		} `xml:"sheetData>row"`
	}
	require.NoError(t, xml.Unmarshal(data, &sheet))
	require.Len(t, sheet.Rows, 3)
	require.Equal(t, f.selection.header(), sheet.Rows[0].Cells)
	require.Equal(t, 3, sheet.Rows[2].N)
	require.Equal(t, "9007199254740993", sheet.Rows[2].Cells[2])
}

func TestSanitize(t *testing.T) {
	for _, in := range []string{
		"  =A1", "  \t1", "\r", "  \u0001＠a", "-x", "+cmd", "\\n", "＠a", "＝", "－", "＋",
		"@x", "\\t",
	} {
		actual := sanitize(in)
		if strings.HasPrefix(in, "\\") {
			require.Equal(t, in, actual)
			continue
		}
		require.True(t, strings.HasPrefix(actual, "'"), actual)
	}
	require.Equal(t, `a\u0000b\u000ac\uffff`, sanitize("a\x00b\nc\uffff"))
	b, err := encodeCells(CSV, []string{"x,1", "a\"b"})
	require.NoError(t, err)
	require.Equal(t, "\"x,1\",\"a\"\"b\"\r\n", string(b))
	_, err = encodeCells(XLSX, []string{strings.Repeat("😀", 16384)})
	require.ErrorIs(t, err, biz.ErrExportLimitExceeded)
	_, err = encodeCells(CSV, []string{strings.Repeat("\"", maxRow)})
	require.ErrorIs(t, err, biz.ErrExportLimitExceeded)
}

func TestRecheckEveryStepAndSign(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	w := f.start(ctx, t)
	require.Equal(t, int64(2), f.spec.Grant.AppRevision)
	for range 4 {
		f.grantEpoch++
		_, err := f.api.Prepare(ctx, w)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		f.grantEpoch--
		f.removed = true
		_, err = f.api.Prepare(ctx, w)
		require.ErrorIs(t, err, biz.ErrDeviceNotFound)
		f.removed = false
		require.False(t, f.advance(ctx, t, &w))
	}
	_, err := f.api.Issue(ctx, w.Task, uuid.New())
	require.ErrorIs(t, err, biz.ErrExportFileUnavailable)
	require.True(t, f.advance(ctx, t, &w))
	f.disabled = true
	_, err = f.api.Issue(ctx, w.Task, uuid.New())
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	f.disabled = false
	f.removed = true
	_, err = f.api.Issue(ctx, w.Task, uuid.New())
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	f.removed = false
	f.storeErr = errors.New("审计失败")
	_, err = f.api.Issue(ctx, w.Task, uuid.New())
	require.ErrorIs(t, err, f.storeErr)
	require.Zero(t, f.signed)
	f.storeErr = nil
	url, err := f.api.Issue(ctx, w.Task, uuid.New())
	require.NoError(t, err)
	require.Equal(t, f.clock.Now().Add(5*time.Minute), url.Expires)
	f.clock.Advance(7*24*time.Hour - 2*time.Second)
	url, err = f.api.Issue(ctx, w.Task, uuid.New())
	require.NoError(t, err)
	require.Equal(t, f.task.Result.Expires, url.Expires)
	f.clock.Advance(2 * time.Second)
	_, err = f.api.Issue(ctx, w.Task, uuid.New())
	require.ErrorIs(t, err, biz.ErrExportFileUnavailable)
	f.disabled = true
	_, err = f.api.Start(ctx, f.selection, uuid.New())
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	stopped, err := f.api.Stop(ctx, w.Task, uuid.New())
	require.NoError(t, err)
	require.Equal(t, "canceled", stopped.State)
}

func TestSeriesMergeResume(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	f.selection.Source = Interpolation
	f.selection.StepNanos, f.selection.GapNanos, f.selection.Mode = time.Second.Nanoseconds(),
		time.Minute.Nanoseconds(), analytics.Linear
	f.seqRows = 5001
	w := f.start(ctx, t)
	for range 7 {
		if f.advance(ctx, t, &w) {
			break
		}
	}
	require.Equal(t, 2, f.series)
	rows, err := readCSV(f.result)
	require.NoError(t, err)
	require.Len(t, rows, 10003)
	for i := 1; i < len(rows); i += 2 {
		if !slices.Equal([]string{rows[i][1], rows[i+1][1]}, f.selection.Paths) || rows[i][2] != rows[i+1][2] {
			t.Fatalf("序列顺序错误，行号 %d", i)
		}
	}
}

func TestLimitsAndRetries(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	w := f.start(ctx, t)
	old := w
	w.Created = w.Created.Add(-12 * time.Hour)
	_, err := f.api.Prepare(ctx, w)
	require.True(t, errorx.IsReason(err, "DATA_EXPORT_LIMIT_EXCEEDED"))
	w = old
	require.False(t, f.advance(ctx, t, &w))
	require.False(t, f.advance(ctx, t, &w))
	require.False(t, f.advance(ctx, t, &w))
	w.Retry = true
	original := w
	before := w
	require.False(t, f.advance(ctx, t, &w))
	require.Positive(t, f.measure["retry"])
	require.False(t, f.advance(ctx, t, &before))
	for k := range f.objects {
		f.objects[k][0] ^= 1
	}
	_, err = f.api.Prepare(ctx, original)
	require.Error(t, err)
	require.NoError(t, f.api.Cleanup(ctx, w.File, w.Checkpoint, false))
	require.Equal(t, 1, f.aborts)
}

func readCSV(b []byte) ([][]string, error) {
	r := csv.NewReader(bytes.NewReader(b))
	r.FieldsPerRecord = -1
	return r.ReadAll()
}

func TestStorageAdmission(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	f.storeErr = errors.New("桶连接失败")
	_, err := f.api.Start(ctx, f.selection, uuid.New())
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Empty(t, f.task)
	f.storeErr = nil
	task, err := f.api.Start(ctx, f.selection, uuid.New())
	require.NoError(t, err)
	f.storeErr = errors.New("桶连接再度失败")
	_, err = f.api.Stop(ctx, task.ID, uuid.New())
	require.NoError(t, err)
}

type exportPages struct {
	*testExport
	seen             []Position
	stalled, changed bool
}

func (p *exportPages) Validate(ctx context.Context, a query.Actor, s Selection) ([32]byte, error) {
	if p.changed && len(p.seen) > 0 {
		return [32]byte{7}, nil
	}
	return p.testExport.Validate(ctx, a, s)
}

func (p *exportPages) Page(_ context.Context, _ query.Actor, s Selection, pos Position, _ int,
	emit func(query.Cursor, []string) error,
) (bool, error) {
	p.seen = append(p.seen, pos)
	if p.stalled {
		return true, nil
	}
	ts := s.Start
	first := pos.After.TS.IsZero()
	if !first {
		ts = pos.After.TS.Add(time.Millisecond)
	}
	return first, emit(query.Cursor{TS: ts}, []string{s.device(pos.Device), integer(ts.UnixMilli()), "99", "ok"})
}

func TestCursorPerDevice(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	p := &exportPages{testExport: f}
	f.api.Source = p
	f.selection.Devices = append([]uuid.UUID{idgen.New()}, f.selection.Devices...)
	w := f.start(ctx, t)
	for range 4 {
		require.False(t, f.advance(ctx, t, &w))
	}
	require.True(t, f.advance(ctx, t, &w))
	next := query.Cursor{TS: f.selection.Start}
	require.Equal(t, []Position{{}, {After: next}, {Device: 1}, {Device: 1, After: next}}, p.seen)
	require.Equal(t, int64(4), f.task.Result.Rows)
	rows, err := csv.NewReader(bytes.NewReader(f.result)).ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 5)
	for i, row := range rows[1:] {
		require.Equal(t, f.spec.device(i/2), row[0])
		require.Equal(t, integer(f.selection.Start.UnixMilli()+int64(i%2)), row[1])
	}
}

func TestInvalidSourceAfterRead(t *testing.T) {
	for name, expected := range map[string]error{
		"stalled":         biz.ErrUnavailable,
		"mapping changed": biz.ErrCoverageIncomplete,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, f := newTestExport(t, CSV)
			f.api.Source = &exportPages{testExport: f, stalled: name == "stalled", changed: name == "mapping changed"}
			w := f.start(ctx, t)
			require.False(t, f.advance(ctx, t, &w))
			_, err := f.api.Prepare(ctx, w)
			require.ErrorIs(t, err, expected)
			require.Empty(t, f.objects)
		})
	}
}
